"""Preflight and execute batches of controller commands."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from .compact_gate import _record_compact_gate_completion, _record_compact_gate_inflight
from .processes import terminate_process_tree
from .settings import LAUNCHER_PATH, canonical_agent_key
from .storage import get_state_dir, read_json_safe
from .threads import _parse_external_thread_ref, _validate_adopt_options
from .worktrees import _normalize_worktree_dir, _worktree_requested


VALID_BATCH_ACTIONS = ("spawn", "send", "fork", "adopt", "review")


def _parse_batch_non_negative_int(
    value: Any,
    *,
    field_name: str,
    job_desc: str,
) -> int:
    """Validate integer >= 0 options (such as timeout and diff_max_chars) during batch precheck."""
    if isinstance(value, (bool, float)):
        raise ValueError(f"{job_desc}: {field_name} must be an integer >= 0 (got {value!r})")
    try:
        ival = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{job_desc}: {field_name} must be an integer >= 0 (got {value!r})") from exc
    if ival < 0:
        raise ValueError(f"{job_desc}: {field_name} must be >= 0 (got {ival})")
    return ival


def _validate_batch_prompt_file(
    prompt_file: str,
    *,
    job_desc: str,
    require_non_empty: bool,
) -> str:
    """Read and validate a batch job's prompt_file once during precheck so execution uses an immutable snapshot."""
    pf_path = Path(prompt_file)
    if not pf_path.is_file():
        raise ValueError(f"{job_desc}: prompt_file not found or not a file: {prompt_file}")
    try:
        content = pf_path.read_text(encoding="utf-8")
    except Exception as exc:
        raise ValueError(f"{job_desc}: unable to read prompt_file {prompt_file!r}: {exc}") from exc
    if require_non_empty and not content.strip():
        raise ValueError(f"{job_desc}: prompt_file is empty or whitespace-only: {prompt_file}")
    return content


def _build_batch_child_cmd(
    job: dict[str, Any],
    *,
    state_dir_override: str | None,
    default_diff_max_chars: int | None = None,
) -> tuple[list[str], str | None, str]:
    action = str(job.get("action") or "spawn").strip().lower()
    if action not in VALID_BATCH_ACTIONS:
        raise ValueError(f"unsupported batch job action: {action!r}")

    cmd: list[str] = [sys.executable, str(LAUNCHER_PATH)]
    if state_dir_override:
        cmd.extend(["--state-dir", state_dir_override])
    cmd.append(action)

    prompt_text: str | None = None
    label = ""

    if action == "spawn":
        name = str(job.get("name") or "").strip()
        cwd = str(job.get("cwd") or "").strip()
        if not name or not cwd:
            raise ValueError("batch spawn job requires 'name' and 'cwd'")
        label = name
        cmd.extend(["--name", name, "--cwd", cwd])
        if job.get("role"):
            cmd.extend(["--role", str(job["role"])])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("sandbox"):
            cmd.extend(["--sandbox", str(job["sandbox"])])
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        wt_dir = _normalize_worktree_dir(job.get("worktree_dir"))
        use_wt = _worktree_requested(job.get("worktree"), wt_dir)
        if job.get("oneshot") and use_wt:
            raise ValueError(
                f"batch spawn job {name!r}: oneshot_disallows_worktree (--oneshot cannot be combined with worktree/worktree_dir)"
            )
        if use_wt:
            cmd.append("--worktree")
        if wt_dir:
            cmd.extend(["--worktree-dir", wt_dir])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        if job.get("search"):
            cmd.append("--search")
        for ad in job.get("add_dirs") or []:
            cmd.extend(["--add-dir", str(ad)])
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch spawn job {name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch spawn job {name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        if job.get("oneshot"):
            cmd.append("--oneshot")
        prompt_file = str(job.get("prompt_file") or "").strip()
        if prompt_file:
            prompt_text = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch spawn job {name!r}",
                require_non_empty=True,
            )
            cmd.extend(["--prompt", "-"])
        else:
            prompt_text = str(job.get("prompt") or "")
            if not prompt_text.strip():
                raise ValueError(f"batch spawn job {name!r} requires 'prompt' or 'prompt_file'")
            cmd.extend(["--prompt", "-"])

    elif action == "send":
        name = str(job.get("name") or "").strip()
        if not name:
            raise ValueError("batch send job requires 'name'")
        label = name
        cmd.append(name)
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch send job {name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch send job {name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        if job.get("reclaim_orphan"):
            cmd.append("--reclaim-orphan")
        prompt_file = str(job.get("prompt_file") or "").strip()
        if prompt_file:
            prompt_text = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch send job {name!r}",
                require_non_empty=True,
            )
            cmd.extend(["--prompt", "-"])
        else:
            prompt_text = str(job.get("prompt") or "")
            if not prompt_text.strip():
                raise ValueError(f"batch send job {name!r} requires 'prompt' or 'prompt_file'")
            cmd.extend(["--prompt", "-"])

    elif action == "fork":
        source_name = str(job.get("source_name") or job.get("name") or "").strip()
        from_thread = str(job.get("from_thread") or "").strip()
        new_name = str(job.get("new_name") or "").strip()
        if not new_name or (bool(source_name) == bool(from_thread)):
            raise ValueError(
                "batch fork job requires 'new_name' and exactly one of 'source_name' (or 'name') or 'from_thread'"
            )
        label = new_name
        if source_name:
            cmd.append(source_name)
        else:
            _parse_external_thread_ref(from_thread)
            cmd.extend(["--from-thread", from_thread])
        cmd.extend(["--new-name", new_name])
        if job.get("skip_rollout_check"):
            cmd.append("--skip-rollout-check")
        if job.get("role"):
            cmd.extend(["--role", str(job["role"])])
        if job.get("cwd"):
            cmd.extend(["--cwd", str(job["cwd"])])
        wt_dir = _normalize_worktree_dir(job.get("worktree_dir"))
        use_wt = _worktree_requested(job.get("worktree"), wt_dir)
        if use_wt:
            cmd.append("--worktree")
        if wt_dir:
            cmd.extend(["--worktree-dir", wt_dir])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("sandbox"):
            cmd.extend(["--sandbox", str(job["sandbox"])])
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch fork job {new_name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch fork job {new_name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        prompt_file = str(job.get("prompt_file") or "").strip()
        if prompt_file:
            prompt_text = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch fork job {new_name!r}",
                require_non_empty=True,
            )
            cmd.extend(["--prompt", "-"])
        else:
            prompt_text = str(job.get("prompt") or "")
            if not prompt_text.strip():
                raise ValueError(f"batch fork job {new_name!r} requires 'prompt' or 'prompt_file'")
            cmd.extend(["--prompt", "-"])

    elif action == "adopt":
        thread_ref = str(job.get("thread") or job.get("from_thread") or "").strip()
        name = str(job.get("name") or "").strip()
        if not thread_ref or not name:
            raise ValueError("batch adopt job requires 'thread' and 'name'")
        prompt_file = str(job.get("prompt_file") or "").strip()
        inline_prompt = str(job.get("prompt")) if job.get("prompt") is not None else ""
        if prompt_file:
            resolved_prompt = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch adopt job {name!r}",
                require_non_empty=False,
            )
        else:
            resolved_prompt = inline_prompt
        has_prompt = bool(resolved_prompt.strip())
        mode_val, use_wt, wt_dir, opt_err = _validate_adopt_options(
            name=name,
            mode=job.get("mode"),
            worktree=job.get("worktree"),
            worktree_dir=job.get("worktree_dir"),
            oneshot=job.get("oneshot"),
            has_prompt=has_prompt,
            thread_ref=thread_ref,
            diff_max_chars=job.get("diff_max_chars"),
        )
        if opt_err is not None:
            err_code = opt_err.get("error") or "invalid_adopt_options"
            detail = opt_err.get("detail")
            msg = f"{err_code}: {detail}" if detail else str(err_code)
            raise ValueError(f"batch adopt job {name!r}: {msg}")
        label = name
        cmd.extend(["--thread", thread_ref, "--name", name])
        cmd.extend(["--mode", mode_val])
        if job.get("role"):
            cmd.extend(["--role", str(job["role"])])
        if job.get("cwd"):
            cmd.extend(["--cwd", str(job["cwd"])])
        if use_wt:
            cmd.append("--worktree")
        if wt_dir:
            cmd.extend(["--worktree-dir", wt_dir])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("sandbox"):
            cmd.extend(["--sandbox", str(job["sandbox"])])
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        for ad in job.get("add_dirs") or []:
            cmd.extend(["--add-dir", str(ad)])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        if job.get("skip_rollout_check"):
            cmd.append("--skip-rollout-check")
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch adopt job {name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch adopt job {name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        if job.get("oneshot"):
            cmd.append("--oneshot")
        if has_prompt:
            prompt_text = resolved_prompt
            cmd.extend(["--prompt", "-"])

    elif action == "review":
        cwd = str(job.get("cwd") or "").strip()
        if not cwd:
            raise ValueError("batch review job requires 'cwd'")
        label = str(job.get("name") or f"review:{Path(cwd).name}")
        cmd.extend(["--cwd", cwd])
        if job.get("mode"):
            cmd.extend(["--mode", str(job["mode"])])
        if job.get("uncommitted"):
            cmd.append("--uncommitted")
        if job.get("base"):
            cmd.extend(["--base", str(job["base"])])
        if job.get("commit"):
            cmd.extend(["--commit", str(job["commit"])])
        if job.get("focus"):
            cmd.extend(["--focus", str(job["focus"])])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch review job {label!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])

    return cmd, prompt_text, label


def _parse_child_cli_output(stdout_text: str) -> tuple[str | None, Any]:
    run_id: str | None = None
    body_lines: list[str] = []
    for ln in stdout_text.splitlines():
        if run_id is None and ln.startswith("RUN_ID="):
            run_id = ln.split("=", 1)[1].strip() or None
            continue
        body_lines.append(ln)
    body = "\n".join(body_lines).strip()
    if not body:
        return run_id, None
    try:
        parsed = json.loads(body)
        if run_id is None and isinstance(parsed, dict) and parsed.get("run_id"):
            run_id = str(parsed["run_id"])
        return run_id, parsed
    except Exception:
        return run_id, body


def _run_batch_job(
    index: int,
    job: dict[str, Any],
    *,
    state_dir_override: str | None,
    prepared: tuple[list[str], str | None, str] | None = None,
    deadline_monotonic: float | None = None,
) -> dict[str, Any]:
    action = str(job.get("action") or "spawn").strip().lower()
    t0 = time.monotonic()
    if prepared is not None:
        cmd, prompt_text, label = prepared
    else:
        cmd, prompt_text, label = _build_batch_child_cmd(job, state_dir_override=state_dir_override)
    env = dict(os.environ)
    env["CODEX_SUBAGENT_IN_BATCH"] = "1"
    env.setdefault("PYTHONUTF8", "1")
    if deadline_monotonic is None:
        cp = subprocess.run(
            cmd,
            input=prompt_text,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
        )
        elapsed = round(time.monotonic() - t0, 3)
        run_id, parsed = _parse_child_cli_output(cp.stdout or "")
        entry: dict[str, Any] = {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": int(cp.returncode),
            "ok": cp.returncode == 0,
            "run_id": run_id,
            "elapsed_seconds": elapsed,
            "result": parsed,
        }
        if cp.returncode != 0 and (cp.stderr or "").strip():
            entry["stderr"] = (cp.stderr or "").strip()[-1000:]
        return entry

    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        return {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": 124,
            "ok": False,
            "run_id": None,
            "elapsed_seconds": 0.0,
            "result": None,
            "cleanup_verified": True,
            "error": "batch_timeout_exceeded_before_start",
        }

    # Use Popen so on timeout we can ask the child controller to cancel cooperatively
    # (stopping its managed Codex process group and finalizing state) and then verify cleanup.
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE if prompt_text is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
    )
    try:
        stdout_text, stderr_text = proc.communicate(input=prompt_text, timeout=remaining)
        elapsed = round(time.monotonic() - t0, 3)
        run_id, parsed = _parse_child_cli_output(stdout_text or "")
        entry = {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": int(proc.returncode or 0),
            "ok": proc.returncode == 0,
            "run_id": run_id,
            "elapsed_seconds": elapsed,
            "result": parsed,
        }
        if proc.returncode != 0 and (stderr_text or "").strip():
            entry["stderr"] = (stderr_text or "").strip()[-1000:]
        return entry
    except subprocess.TimeoutExpired as timeout_exc:
        # 1) Ask child controller to cancel gracefully so it tears down its managed Codex process.
        with contextlib.suppress(OSError):
            proc.terminate()
        # communicate() retries return cumulative output. Keep the newest nonempty
        # snapshot of each stream, including partial bytes from a timeout.
        stdout_snapshot = timeout_exc.output
        stderr_snapshot = timeout_exc.stderr
        try:
            tail_out, tail_err = proc.communicate(timeout=6.0)
        except subprocess.TimeoutExpired as kill_exc:
            stdout_snapshot = kill_exc.output or stdout_snapshot
            stderr_snapshot = kill_exc.stderr or stderr_snapshot
            with contextlib.suppress(OSError):
                proc.kill()
            try:
                tail_out, tail_err = proc.communicate(timeout=3.0)
            except subprocess.TimeoutExpired as final_exc:
                tail_out, tail_err = final_exc.output, final_exc.stderr
            except OSError:
                tail_out, tail_err = None, None
        stdout_snapshot = tail_out or stdout_snapshot or ""
        stderr_snapshot = tail_err or stderr_snapshot or ""
        stdout_text = stdout_snapshot.decode("utf-8", "replace") if isinstance(stdout_snapshot, bytes) else stdout_snapshot
        stderr_text = stderr_snapshot.decode("utf-8", "replace") if isinstance(stderr_snapshot, bytes) else stderr_snapshot

        elapsed = round(time.monotonic() - t0, 3)
        run_id, parsed = _parse_child_cli_output(stdout_text or "")

        # 2) Verify managed Codex process cleanup via run journal; terminate directly if still alive.
        cleanup_verified = False
        cleanup_error: str | None = None
        state_dir = get_state_dir(state_dir_override)
        run_data: dict[str, Any] | None = None
        if run_id:
            run_data = read_json_safe(state_dir / "runs" / f"{run_id}.json")
        if proc.poll() is None:
            cleanup_error = "controller_exit_not_verified"
        elif isinstance(run_data, dict) and run_data.get("controller_pid") == proc.pid:
            c_pid = run_data.get("child_pid")
            if run_data.get("child_cleanup_verified") is True:
                cleanup_verified = True
            elif not c_pid:
                cleanup_error = "controller_exited_without_recorded_child"
            else:
                token = run_data.get("child_group_token")
                c_ctime = run_data.get("child_ctime")
                if os.name != "nt" and not token:
                    cleanup_error = "managed_group_identity_unavailable"
                elif os.name == "nt" and not run_data.get("job_object_assigned"):
                    cleanup_error = "child_was_not_assigned_to_job_object"
                else:
                    cleanup_verified = terminate_process_tree(c_pid, c_ctime, group_token=token)
                    if not cleanup_verified:
                        cleanup_error = f"managed_child_exit_not_verified(pid={c_pid})"
        else:
            cleanup_error = "controller_exited_without_verifiable_run"

        entry = {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": 124,
            "ok": False,
            "run_id": run_id,
            "elapsed_seconds": elapsed,
            "result": parsed,
            "cleanup_verified": cleanup_verified,
            "error": f"batch_timeout_after_{elapsed}s",
        }
        if cleanup_error:
            entry["cleanup_error"] = cleanup_error
        if (stderr_text or "").strip():
            entry["stderr"] = (stderr_text or "").strip()[-1000:]
        return entry


def run_batch(args: argparse.Namespace, preflight_parser: argparse.ArgumentParser) -> int:
    spec_arg = args.spec
    if spec_arg == "-":
        raw_spec = sys.stdin.read()
    else:
        spec_path = Path(spec_arg)
        if not spec_path.is_file():
            print(json.dumps({"error": "batch_spec_not_found", "path": str(spec_path)}, ensure_ascii=False))
            return 2
        raw_spec = spec_path.read_text(encoding="utf-8")

    try:
        loaded = json.loads(raw_spec)
    except Exception as exc:
        print(json.dumps({"error": "invalid_batch_spec_json", "detail": str(exc)}, ensure_ascii=False))
        return 2

    if isinstance(loaded, dict):
        jobs = loaded.get("jobs")
    elif isinstance(loaded, list):
        jobs = loaded
    else:
        jobs = None

    if not isinstance(jobs, list) or not jobs or not all(isinstance(j, dict) for j in jobs):
        print(
            json.dumps(
                {"error": "invalid_batch_jobs", "detail": "Batch spec must be a non-empty JSON list or {'jobs': [...]}"},
                ensure_ascii=False,
            )
        )
        return 2

    max_parallel = int(args.max_parallel)
    if max_parallel < 1:
        print(json.dumps({"error": "invalid_max_parallel", "detail": "--max-parallel must be >= 1"}, ensure_ascii=False))
        return 2

    diff_budget = getattr(args, "diff_budget_chars", None)
    per_job_diff_max: int | None = None
    if diff_budget is not None:
        auto_diff_jobs = sum(
            1
            for j in jobs
            if str(j.get("action") or "spawn").strip().lower() in ("spawn", "send", "fork", "adopt")
            and bool(j.get("with_diff"))
            and j.get("diff_max_chars") is None
        )
        if auto_diff_jobs > 0:
            per_job_diff_max = diff_budget // auto_diff_jobs

    # Validate every job upfront and capture immutable command/prompt snapshots before launching any subprocess.
    seen_targets: set[str] = set()
    prepared_jobs: list[tuple[list[str], str | None, str]] = []
    for idx, job in enumerate(jobs):
        try:
            prepared_entry = _build_batch_child_cmd(
                job,
                state_dir_override=args.state_dir,
                default_diff_max_chars=per_job_diff_max,
            )
            child_cmd, _, label = prepared_entry
            preflight_parser.parse_args(child_cmd[2:])  # Skip Python executable and script path.
        except ValueError as exc:
            print(
                json.dumps(
                    {"error": "invalid_batch_job", "index": idx, "detail": str(exc)},
                    ensure_ascii=False,
                )
            )
            return 2
        prepared_jobs.append(prepared_entry)
        action = str(job.get("action") or "spawn").strip().lower()
        if action in ("spawn", "send", "fork", "adopt"):
            key = canonical_agent_key(label)
            if key in seen_targets:
                print(
                    json.dumps(
                        {
                            "error": "duplicate_batch_agent_name",
                            "index": idx,
                            "name": label,
                            "detail": "Multiple jobs in the same batch cannot target the same agent alias.",
                        },
                        ensure_ascii=False,
                    )
                )
                return 2
            seen_targets.add(key)

    state_dir = get_state_dir(args.state_dir)
    batch_inflight_key = f"batch:{uuid.uuid4().hex[:12]}"
    if os.environ.get("CODEX_SUBAGENT_IN_BATCH") != "1":
        with contextlib.suppress(Exception):
            _record_compact_gate_inflight(
                state_dir,
                inflight_key=batch_inflight_key,
                runs=[
                    {
                        "agent_name": str(j.get("name") or j.get("new_name") or f"job-{i}"),
                        "action": str(j.get("action") or "spawn").strip().lower(),
                    }
                    for i, j in enumerate(jobs)
                ],
            )
    t_batch = time.monotonic()
    batch_timeout = getattr(args, "timeout", None)
    deadline_monotonic = (
        t_batch + float(batch_timeout)
        if batch_timeout is not None and int(batch_timeout) > 0
        else None
    )
    results_by_index: dict[int, dict[str, Any]] = {}
    workers = min(max_parallel, len(jobs))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {
            pool.submit(
                _run_batch_job,
                idx,
                job,
                state_dir_override=args.state_dir,
                prepared=prepared_jobs[idx],
                deadline_monotonic=deadline_monotonic,
            ): idx
            for idx, job in enumerate(jobs)
        }
        for fut in as_completed(futs):
            idx = futs[fut]
            try:
                results_by_index[idx] = fut.result()
            except Exception as exc:
                results_by_index[idx] = {
                    "index": idx,
                    "action": str(jobs[idx].get("action") or "spawn"),
                    "name": str(jobs[idx].get("name") or jobs[idx].get("new_name") or f"job-{idx}"),
                    "exit_code": 1,
                    "ok": False,
                    "run_id": None,
                    "elapsed_seconds": 0.0,
                    "result": None,
                    "error": str(exc),
                }

    ordered = [results_by_index[i] for i in range(len(jobs))]
    succeeded = sum(1 for r in ordered if r.get("ok"))
    failed = len(ordered) - succeeded
    batch_elapsed = round(time.monotonic() - t_batch, 3)

    if os.environ.get("CODEX_SUBAGENT_IN_BATCH") != "1":
        with contextlib.suppress(Exception):
            _record_compact_gate_completion(
                state_dir,
                runs=[
                    {
                        "run_id": r.get("run_id"),
                        "agent_name": r.get("name"),
                        "action": r.get("action"),
                        "state": "completed" if r.get("ok") else "failed",
                    }
                    for r in ordered
                ],
                clear_inflight_key=batch_inflight_key,
            )

    summary: dict[str, Any] = {
        "command": "batch",
        "total_jobs": len(ordered),
        "succeeded": succeeded,
        "failed": failed,
        "elapsed_seconds": batch_elapsed,
        "results": ordered,
    }
    if diff_budget is not None:
        summary["diff_budget_chars"] = diff_budget
        summary["per_job_diff_max_chars"] = per_job_diff_max
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if failed == 0 else 1
