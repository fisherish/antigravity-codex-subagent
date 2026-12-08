#!/usr/bin/env python3
"""
Portable regression test suite for Antigravity Codex Subagent Orchestrator.

Covers:
1. --oneshot guardrails & lifecycle (disallows --worktree, auto-archives strictly on done+valid).
2. --with-diff & --diff-max-chars inline diff truncation and completeness.
3. Git auto-sync / update module (`update` CLI + `--hook` SessionStart mode):
   - Up-to-date detection
   - Check-only mode (`--check`)
   - Clean fast-forward sync (`git pull --ff-only`)
   - Cooldown cache skip & `--force` override
   - Dirty worktree refusal (fail-closed, zero clobber)
   - Diverged branch refusal
   - Detached HEAD refusal
   - Hook modes (`auto`, `check`, `off`) and fail-open exit 0 contract
   - Non-git directory handling
"""

from __future__ import annotations

import contextlib
import io
import json
import time
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "skills" / "codex-subagent" / "scripts"
CA_PATH = SCRIPTS_DIR / "codex_agent.py"
sys.path.insert(0, str(SCRIPTS_DIR))

from codex_subagent import batch, cli, codex, compact_gate, execution, gc, processes, registry, storage, threads


def run_cli(argv: list[str], *, stdin_text: str | None = None) -> tuple[int, str]:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        if stdin_text is not None:
            with mock.patch.object(sys, "stdin", io.StringIO(stdin_text)):
                rc = cli.main(argv)
        else:
            rc = cli.main(argv)
    return rc, buf.getvalue()


def parse_spawn_json(raw: str) -> dict:
    lines = [ln for ln in raw.splitlines() if not ln.startswith("RUN_ID=")]
    return json.loads("\n".join(lines))


def git(cwd: pathlib.Path, *args: str) -> str:
    cp = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
    )
    return cp.stdout


def init_git_repo(repo: pathlib.Path, branch: str = "main") -> None:
    repo.mkdir(parents=True, exist_ok=True)
    git(repo, "init", "-b", branch)
    git(repo, "config", "user.email", "test@example.com")
    git(repo, "config", "user.name", "Test User")


def _make_fake_turn(
    *,
    status: str = "done",
    report_valid: bool = True,
    state: str = "completed",
    session_id: str = "01a20000-0000-7000-8000-000000000001",
    mutate_fn=None,
):
    def _fake_exec(**kwargs):
        run_record = kwargs["run_record"]
        run_path = kwargs["run_path"]
        state_dir = kwargs["state_dir"]
        exec_cwd = kwargs["exec_cwd"]
        if mutate_fn is not None:
            mutate_fn(exec_cwd)
        run_record["state"] = state
        run_record["session_id"] = session_id
        run_record["exit_code"] = 0 if state == "completed" else 1
        run_record["tokens_used"] = 1234
        run_record["report_valid"] = report_valid
        run_record["error_reason"] = None if report_valid and state == "completed" else "mock_err"
        run_record["report"] = (
            {
                "status": status,
                "summary": f"mock {status}",
                "files_changed": [],
                "commands_run": [],
                "verification": "ok",
                "questions_for_coordinator": [] if status == "done" else ["clarify?"],
                "suggested_next_step": "none",
            }
            if report_valid
            else None
        )
        run_record["finished_at"] = storage.now_iso()
        storage.atomic_write_json(run_path, run_record)
        with storage.state_lock(state_dir):
            registry.reconcile_state_locked(state_dir)
        return run_record

    return _fake_exec


def test_oneshot_guardrails(tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_oneshot_guard"
    repo = tmp / "repo_oneshot_guard"
    init_git_repo(repo)
    (repo / "a.txt").write_text("hello\n", encoding="utf-8")
    git(repo, "add", "a.txt")
    git(repo, "commit", "-m", "init")

    rc, out = run_cli(
        [
            "--state-dir", str(state_dir),
            "spawn", "--name", "bad-wt", "--cwd", str(repo),
            "--worktree", "--oneshot", "--prompt", "hi",
        ],
    )
    assert rc == 2 and json.loads(out).get("error") == "oneshot_disallows_worktree", out

    rc2, out2 = run_cli(
        [
            "--state-dir", str(state_dir),
            "spawn", "--name", "bad-wtd", "--cwd", str(repo),
            "--worktree-dir", str(tmp / "wt_dir"), "--oneshot", "--prompt", "hi",
        ],
    )
    assert rc2 == 2 and json.loads(out2).get("error") == "oneshot_disallows_worktree", out2

    try:
        run_cli(
            [
                "--state-dir", str(state_dir),
                "spawn", "--name", "bad-neg", "--cwd", str(repo),
                "--with-diff", "--diff-max-chars", "-1", "--prompt", "hi",
            ],
        )
        raise AssertionError("negative --diff-max-chars did not fail")
    except SystemExit as exc:
        assert exc.code == 2

    rc_l, out_l = run_cli(["--state-dir", str(state_dir), "list", "--all"])
    assert rc_l == 0 and json.loads(out_l)["count"] == 0

    # Default turn timeout is 1800s (30 min) across all turn commands, and honors CODEX_SUBAGENT_DEFAULT_TIMEOUT
    clean_timeout_env = {k: v for k, v in os.environ.items() if k != "CODEX_SUBAGENT_DEFAULT_TIMEOUT"}
    with mock.patch.dict(os.environ, clean_timeout_env, clear=True):
        parser_def = cli.build_parser()
        assert parser_def.parse_args(["spawn", "--name", "a", "--cwd", str(repo)]).timeout == 1800
        assert parser_def.parse_args(["send", "a"]).timeout == 1800
        assert parser_def.parse_args(["fork", "a", "--new-name", "b"]).timeout == 1800
        assert parser_def.parse_args(["adopt", "--thread", "01a230a6-269b-76d0-81ac-8cd8f108fddf", "--name", "c"]).timeout == 1800
        assert parser_def.parse_args(["review", "--cwd", str(repo)]).timeout == 1800
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_DEFAULT_TIMEOUT": "2400"}):
        assert cli.build_parser().parse_args(["spawn", "--name", "a", "--cwd", str(repo)]).timeout == 2400
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_DEFAULT_TIMEOUT": "0"}):
        assert cli.build_parser().parse_args(["adopt", "--thread", "01a230a6-269b-76d0-81ac-8cd8f108fddf", "--name", "c"]).timeout == 0

    print("[PASS] T1: --oneshot + --worktree guardrails, --diff-max-chars & 1800s default timeout validation")


def test_oneshot_and_with_diff(tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_oneshot_life"
    work = tmp / "work_oneshot_life"
    work.mkdir(parents=True)
    keep = work / "keep.txt"
    keep.write_text("important\n", encoding="utf-8")

    # 1) status=done + valid -> auto-archived
    fake_done = _make_fake_turn(status="done", report_valid=True)
    orig_popen = subprocess.Popen

    class FakeArchiveProc:
        pid = os.getpid()
        returncode = 0

        def communicate(self, timeout=None):
            return ("ok", "")

        def poll(self):
            return 0

        def wait(self, timeout=None):
            return 0

    def patched_popen(cmd, *a, **kw):
        if isinstance(cmd, (list, tuple)) and len(cmd) >= 2 and str(cmd[1]) == "archive":
            return FakeArchiveProc()
        return orig_popen(cmd, *a, **kw)

    with mock.patch.object(execution, "execute_codex_turn", side_effect=fake_done), \
         mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
         mock.patch.object(codex, "_is_codex_session_already_archived", return_value=False), \
         mock.patch.object(subprocess, "Popen", side_effect=patched_popen), \
         mock.patch.object(processes, "_resume_suspended_process", return_value=True), \
         mock.patch.object(processes.WindowsKillOnCloseJob, "assign", return_value=True):
        rc, out = run_cli(
            [
                "--state-dir", str(state_dir),
                "spawn", "--name", "oneshot-done", "--cwd", str(work),
                "--skip-git-check", "--sandbox", "read-only", "--oneshot", "--prompt", "check",
            ],
        )
    assert rc == 0, out
    j = parse_spawn_json(out)
    assert j["oneshot_closed"] is True and j["oneshot_close"]["status"] == "archived"
    assert keep.exists()

    # 2) status=needs_guidance -> stays open
    fake_ng = _make_fake_turn(status="needs_guidance", report_valid=True)
    with mock.patch.object(execution, "execute_codex_turn", side_effect=fake_ng), \
         mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")):
        rc2, out2 = run_cli(
            [
                "--state-dir", str(state_dir),
                "spawn", "--name", "oneshot-ng", "--cwd", str(work),
                "--skip-git-check", "--sandbox", "read-only", "--oneshot", "--prompt", "check",
            ],
        )
    assert rc2 == 0
    j2 = parse_spawn_json(out2)
    assert j2["oneshot_closed"] is False and j2["oneshot_skip_reason"] == "report_status_needs_guidance"

    # 3) --with-diff inline truncation
    repo = tmp / "repo_diff"
    init_git_repo(repo)
    (repo / "code.py").write_text("x = 1\n", encoding="utf-8")
    git(repo, "add", "code.py")
    git(repo, "commit", "-m", "init")

    def mutate(wt_dir: pathlib.Path):
        (wt_dir / "code.py").write_text("\n".join(f"line_{i} = {i}" for i in range(80)) + "\n", encoding="utf-8")

    fake_wt = _make_fake_turn(status="done", report_valid=True, mutate_fn=mutate)
    with mock.patch.object(execution, "execute_codex_turn", side_effect=fake_wt), \
         mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")):
        rc3, out3 = run_cli(
            [
                "--state-dir", str(state_dir),
                "spawn", "--name", "wt-diff", "--cwd", str(repo),
                "--worktree", "--with-diff", "--diff-max-chars", "120", "--prompt", "edit",
            ],
        )
    assert rc3 == 0, out3
    j3 = parse_spawn_json(out3)
    assert j3["diff_summary"]["attribution_scope"] == "ISOLATED_WORKTREE_AGENT_DIFF"
    assert j3["diff_summary"]["diff_truncated"] is True
    assert "code.py" in j3["diff_summary"]["diff_stat"]
    print("[PASS] T2: --oneshot lifecycle & --with-diff inline bounded diff")


def test_git_update_module(tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_update"
    bare = tmp / "remote.git"
    bare.mkdir(parents=True)
    git(bare, "init", "--bare", "-b", "main")

    upstream_work = tmp / "upstream_work"
    init_git_repo(upstream_work, branch="main")
    (upstream_work / "plugin.json").write_text(json.dumps({"name": "codex-subagent", "version": "1.1.0"}) + "\n", encoding="utf-8")
    (upstream_work / "README.md").write_text("v1\n", encoding="utf-8")
    git(upstream_work, "add", "-A")
    git(upstream_work, "commit", "-m", "initial v1.1.0")
    git(upstream_work, "remote", "add", "origin", str(bare))
    git(upstream_work, "push", "-u", "origin", "main")

    local_clone = tmp / "local_plugin"
    git(tmp, "clone", str(bare), str(local_clone))

    # 1) Already up to date
    rc, out = run_cli(["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    j = json.loads(out)
    assert rc == 0 and j["status"] == "up_to_date" and j["updated"] is False, j

    # Push a new commit upstream (v1.1.1)
    (upstream_work / "plugin.json").write_text(json.dumps({"name": "codex-subagent", "version": "1.1.1"}) + "\n", encoding="utf-8")
    (upstream_work / "README.md").write_text("v2\n", encoding="utf-8")
    git(upstream_work, "add", "-A")
    git(upstream_work, "commit", "-m", "release v1.1.1")
    git(upstream_work, "push", "origin", "main")

    # 2) --check reports update_available without modifying local files
    rc, out = run_cli(["--state-dir", str(state_dir), "update", "--check", "--repo-dir", str(local_clone)])
    j = json.loads(out)
    assert rc == 0 and j["status"] == "update_available" and j["behind_count"] == 1, j
    assert (local_clone / "README.md").read_text(encoding="utf-8").strip() == "v1"

    # 3) Dirty worktree refuses update (exit 4, does not clobber local edit)
    (local_clone / "local_note.txt").write_text("dirty\n", encoding="utf-8")
    rc, out = run_cli(["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    j = json.loads(out)
    assert rc == 4 and j["status"] == "skipped_dirty_worktree" and j["updated"] is False, j
    assert (local_clone / "local_note.txt").read_text(encoding="utf-8").strip() == "dirty"

    # 4) Default mode (CODEX_SUBAGENT_AUTO_UPDATE unset) is manual -> hook returns {} without network/pull
    clean_env = {k: v for k, v in os.environ.items() if k != "CODEX_SUBAGENT_AUTO_UPDATE"}
    with mock.patch.dict(os.environ, clean_env, clear=True):
        rc_def, out_def = run_cli(
            ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
            stdin_text='{"hookEventName":"SessionStart"}',
        )
    assert rc_def == 0 and json.loads(out_def) == {}, out_def
    assert (local_clone / "README.md").read_text(encoding="utf-8").strip() == "v1"

    # 5) Opt-in auto mode on dirty tree returns exit 0 with helpful injectSteps notice
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_AUTO_UPDATE": "auto"}):
        rc_h, out_h = run_cli(
            ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
            stdin_text='{"hookEventName":"SessionStart"}',
        )
    jh = json.loads(out_h)
    assert rc_h == 0 and "injectSteps" in jh and "skipped_dirty_worktree" in jh["injectSteps"][0]["systemMessage"]["systemMessage"], jh

    # Clean up untracked file
    (local_clone / "local_note.txt").unlink()

    # 6) Opt-in auto mode with cooldown skips network immediately and prints {}
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_AUTO_UPDATE": "auto"}):
        rc_cd, out_cd = run_cli(
            ["--state-dir", str(state_dir), "update", "--hook", "--cooldown-hours", "24", "--repo-dir", str(local_clone)],
            stdin_text="{}",
        )
    assert rc_cd == 0 and json.loads(out_cd) == {}, out_cd

    # 7) Opt-in auto mode with --force performs clean fast-forward auto-sync!
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_AUTO_UPDATE": "auto"}):
        rc_sync, out_sync = run_cli(
            ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
            stdin_text="{}",
        )
    js = json.loads(out_sync)
    assert rc_sync == 0 and "injectSteps" in js and "v1.1.1" in js["injectSteps"][0]["systemMessage"]["systemMessage"], js
    assert (local_clone / "README.md").read_text(encoding="utf-8").strip() == "v2"

    # 8) CODEX_SUBAGENT_AUTO_UPDATE=off disables hook completely
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_AUTO_UPDATE": "off"}):
        rc_off, out_off = run_cli(
            ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
            stdin_text="{}",
        )
    assert rc_off == 0 and json.loads(out_off) == {}

    # 9) Manual CLI update still works when CODEX_SUBAGENT_AUTO_UPDATE is unset
    (upstream_work / "plugin.json").write_text(json.dumps({"name": "codex-subagent", "version": "1.1.2"}) + "\n", encoding="utf-8")
    (upstream_work / "README.md").write_text("v2.5\n", encoding="utf-8")
    git(upstream_work, "add", "-A")
    git(upstream_work, "commit", "-m", "release v1.1.2")
    git(upstream_work, "push", "origin", "main")
    with mock.patch.dict(os.environ, clean_env, clear=True):
        rc_man, out_man = run_cli(["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    jman = json.loads(out_man)
    assert rc_man == 0 and jman["status"] == "updated" and jman["version_after"] == "1.1.2", jman

    # 10) Diverged branch refuses update
    (upstream_work / "README.md").write_text("v3-upstream\n", encoding="utf-8")
    git(upstream_work, "add", "README.md")
    git(upstream_work, "commit", "-m", "upstream v3")
    git(upstream_work, "push", "origin", "main")

    (local_clone / "local_only.txt").write_text("local commit\n", encoding="utf-8")
    git(local_clone, "config", "user.email", "test@example.com")
    git(local_clone, "config", "user.name", "Test User")
    git(local_clone, "add", "local_only.txt")
    git(local_clone, "commit", "-m", "local diverged commit")

    rc_div, out_div = run_cli(["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    jdiv = json.loads(out_div)
    assert rc_div == 4 and jdiv["status"] == "skipped_diverged" and jdiv["ahead_count"] == 1 and jdiv["behind_count"] == 1, jdiv

    # 11) Non-git directory returns not_a_git_repo cleanly
    non_git = tmp / "plain_dir"
    non_git.mkdir()
    rc_ng, out_ng = run_cli(["--state-dir", str(state_dir), "update", "--repo-dir", str(non_git)])
    assert rc_ng == 1 and json.loads(out_ng)["status"] == "not_a_git_repo"

    print("[PASS] T3: Git update module (default manual, opt-in auto hook, dirty guard, cooldown, ff-only, diverged, non-git)")


def test_batch_unified_return(tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_batch"
    work = tmp / "work_batch"
    work.mkdir(parents=True)

    # 1) Validation guardrails: duplicate names & empty jobs
    dup_spec = json.dumps({
        "jobs": [
            {"action": "spawn", "name": "dup-a", "cwd": str(work), "prompt": "p1"},
            {"action": "spawn", "name": "dup-a", "cwd": str(work), "prompt": "p2"},
        ]
    })
    rc_dup, out_dup = run_cli(
        ["--state-dir", str(state_dir), "batch", "--spec", "-"], stdin_text=dup_spec
    )
    assert rc_dup == 2 and json.loads(out_dup)["error"] == "duplicate_batch_agent_name", out_dup

    rc_empty, out_empty = run_cli(
        ["--state-dir", str(state_dir), "batch", "--spec", "-"], stdin_text='{"jobs": []}'
    )
    assert rc_empty == 2 and json.loads(out_empty)["error"] == "invalid_batch_jobs", out_empty

    # 2) Parallel execution with unified barrier return & single compact-gate marker
    captured_envs = []

    def fake_subproc_run(cmd, *, input=None, capture_output=False, text=False, encoding=None, errors=None, env=None, **kw):
        captured_envs.append(dict(env or {}))
        # Find --name value
        name = "unknown"
        if "--name" in cmd:
            name = cmd[cmd.index("--name") + 1]
        if name == "worker-fail":
            return subprocess.CompletedProcess(
                cmd, 1, stdout='RUN_ID=run-fail-1\n{"status":"failed","error":"boom"}\n', stderr="mock failure"
            )
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=f'RUN_ID=run-{name}\n' + json.dumps({"agent": name, "status": "done", "summary": f"ok {name}"}) + "\n",
            stderr="",
        )

    spec_ok = json.dumps({
        "jobs": [
            {"action": "spawn", "name": "worker-a", "cwd": str(work), "oneshot": True, "prompt": "task A"},
            {"action": "spawn", "name": "worker-b", "cwd": str(work), "oneshot": True, "prompt": "task B"},
        ]
    })
    with mock.patch.dict(os.environ, {"ANTIGRAVITY_CONVERSATION_ID": "conv-batch-1"}), \
         mock.patch.object(subprocess, "run", side_effect=fake_subproc_run):
        rc_ok, out_ok = run_cli(
            ["--state-dir", str(state_dir), "batch", "--spec", "-", "--max-parallel", "2"], stdin_text=spec_ok
        )
    assert rc_ok == 0, out_ok
    j_ok = json.loads(out_ok)
    assert j_ok["total_jobs"] == 2 and j_ok["succeeded"] == 2 and j_ok["failed"] == 0, j_ok
    assert [r["name"] for r in j_ok["results"]] == ["worker-a", "worker-b"], j_ok
    assert [r["run_id"] for r in j_ok["results"]] == ["run-worker-a", "run-worker-b"], j_ok
    assert all(e.get("CODEX_SUBAGENT_IN_BATCH") == "1" for e in captured_envs)

    # Single compact-gate marker written with both runs
    marker_path = compact_gate._compact_gate_marker_path(state_dir, "conv-batch-1")
    marker = json.loads(marker_path.read_text(encoding="utf-8"))
    assert marker["pending"] is True and len(marker["runs"]) == 2, marker

    # 3) Partial failure returns exit 1 while still returning all structured results
    spec_mix = json.dumps([
        {"action": "spawn", "name": "worker-ok", "cwd": str(work), "prompt": "ok"},
        {"action": "spawn", "name": "worker-fail", "cwd": str(work), "prompt": "fail"},
    ])
    with mock.patch.object(subprocess, "run", side_effect=fake_subproc_run):
        rc_mix, out_mix = run_cli(
            ["--state-dir", str(state_dir), "batch", "--spec", "-"], stdin_text=spec_mix
        )
    assert rc_mix == 1, out_mix
    j_mix = json.loads(out_mix)
    assert j_mix["succeeded"] == 1 and j_mix["failed"] == 1 and j_mix["results"][1]["stderr"] == "mock failure", j_mix

    print("[PASS] T4: Multi-subagent unified batch (validation, parallel barrier, single marker, partial failure)")


@mock.patch.dict(os.environ, {
    "CODEX_SUBAGENT_COMPACT_GATE": "on",
    "CODEX_SUBAGENT_COMPACT_GATE_SECONDS": "180",
    "CODEX_SUBAGENT_COMPACT_GATE_TOKENS": "200000",
})
def test_compact_gate_pre_invocation(tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_gate"
    tr = tmp / "transcript.jsonl"
    conv_id = "conv-gate-test"
    base_epoch = 1764500000.0

    def write_tr(entries: list[dict]) -> None:
        tr.write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")

    def iso_at(ep: float) -> str:
        from datetime import datetime, timezone
        return datetime.fromtimestamp(ep, tz=timezone.utc).isoformat().replace("+00:00", "Z")

    payload = {"conversationId": conv_id, "transcriptPath": str(tr), "hookEventName": "PreInvocation"}

    # 1) Normal chat with no Codex marker -> allow {}
    write_tr([{"step_index": 10, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 300), "input_tokens": 5000, "cache_read_tokens": 250000}])
    assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch) == {}

    # 2) Codex returned in 120s (<= 180s) even with 250k -> allow {}
    write_tr([{"step_index": 11, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 120), "input_tokens": 5000, "cache_read_tokens": 245000}])
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-fast", "agent_name": "a1"}], conversation_id=conv_id, now_epoch=base_epoch - 1)
    assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch) == {}

    # 3) Codex returned in 240s (> 180s) but context is 190k (< 200k) -> allow {}
    write_tr([{"step_index": 12, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 240), "input_tokens": 10000, "cache_read_tokens": 180000}])
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-small", "agent_name": "a2"}], conversation_id=conv_id, now_epoch=base_epoch - 1)
    assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch) == {}

    # 4) Codex returned in 240s (> 180s) AND context is 220k (>= 200k) -> terminate with 1 actionable warning!
    write_tr([{"step_index": 13, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 240), "input_tokens": 15000, "cache_read_tokens": 205000}])
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-heavy-1", "agent_name": "worker-1"}], conversation_id=conv_id, now_epoch=base_epoch - 1)
    res_gate = compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch)
    assert res_gate.get("terminationBehavior") == "terminate" and "injectSteps" in res_gate, res_gate
    msg = res_gate["injectSteps"][0]["errorMessage"]["userMessage"]
    assert "run-heavy-1" in msg and "220k" in msg, msg

    # 5) Multi-subagent deduplication: Worker 2 finishes 10s later on the SAME planner step (13) before user responds
    # -> pauses with compact notice (paired with errorMessage so Antigravity halts invocation reliably) without repeating the long banner!
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-heavy-2", "agent_name": "worker-2"}], conversation_id=conv_id, now_epoch=base_epoch + 9)
    res_dup = compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch + 10)
    assert res_dup.get("terminationBehavior") == "terminate" and "Still paused" in res_dup["injectSteps"][0]["errorMessage"]["userMessage"], res_dup

    # 6) User replies "继续" directly without compacting -> pending is False & USER_INPUT after planner -> allow {}!
    write_tr([
        {"step_index": 13, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 240), "input_tokens": 15000, "cache_read_tokens": 205000},
        {"step_index": 14, "source": "USER_EXPLICIT", "type": "USER_INPUT", "created_at": iso_at(base_epoch + 20)},
    ])
    assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch + 21) == {}

    # Even if a marker arrives right after user explicitly replied on step 14 -> allow {}
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-heavy-3", "agent_name": "worker-3"}], conversation_id=conv_id, now_epoch=base_epoch + 21)
    assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch + 22) == {}

    # 7) After /compact (CHECKPOINT step after planner) -> allow {}
    write_tr([
        {"step_index": 15, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 300), "input_tokens": 250000, "cache_read_tokens": 0},
        {"step_index": 16, "type": "CHECKPOINT", "created_at": iso_at(base_epoch - 5)},
    ])
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-post-cp", "agent_name": "worker-4"}], conversation_id=conv_id, now_epoch=base_epoch - 1)
    assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch) == {}

    # 8) Env overrides: off disables completely; lower custom thresholds trigger
    write_tr([{"step_index": 20, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 90), "input_tokens": 60000, "cache_read_tokens": 0}])
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-env-off", "agent_name": "w5"}], conversation_id=conv_id, now_epoch=base_epoch - 1)
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_COMPACT_GATE": "off"}):
        assert compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch) == {}

    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_COMPACT_GATE": "on", "CODEX_SUBAGENT_COMPACT_GATE_SECONDS": "60", "CODEX_SUBAGENT_COMPACT_GATE_TOKENS": "50000"}):
        res_custom = compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=base_epoch)
        assert res_custom.get("terminationBehavior") == "terminate" and "injectSteps" in res_custom, res_custom

    # 9) Inflight marker survives fast WaitMsBeforeAsync=500 parallel work and catches later NotificationTimeoutSeconds wakeup!
    payload_with_prompt = {**payload, "lastUserInput": "先跑长任务"}
    write_tr([{"step_index": 30, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 5), "input_tokens": 220000, "cache_read_tokens": 0}])
    compact_gate._record_compact_gate_inflight(
        state_dir,
        inflight_key="run:run-long-1",
        runs=[{"run_id": "run-long-1", "agent_name": "long-worker"}],
        conversation_id=conv_id,
        now_epoch=base_epoch - 5,
    )
    # 5s later (parallel work turn): allowed, and inflight remains intact
    assert compact_gate.evaluate_compact_gate(payload_with_prompt, state_dir=state_dir, now_epoch=base_epoch) == {}
    # 300s later (NotificationTimeoutSeconds=300 wakeup while still running): paused by gate!
    res_timeout = compact_gate.evaluate_compact_gate(payload_with_prompt, state_dir=state_dir, now_epoch=base_epoch + 295)
    assert res_timeout.get("terminationBehavior") == "terminate" and "timeout wakeup" in res_timeout["injectSteps"][0]["errorMessage"]["userMessage"], res_timeout
    # Completion clears inflight and deduplicates against same planner step
    compact_gate._record_compact_gate_completion(
        state_dir,
        runs=[{"run_id": "run-long-1", "agent_name": "long-worker"}],
        conversation_id=conv_id,
        now_epoch=base_epoch + 320,
        clear_inflight_key="run:run-long-1",
    )
    res_post_comp = compact_gate.evaluate_compact_gate(payload_with_prompt, state_dir=state_dir, now_epoch=base_epoch + 321)
    assert res_post_comp.get("terminationBehavior") == "terminate" and "Still paused" in res_post_comp["injectSteps"][0]["errorMessage"]["userMessage"], res_post_comp

    # 10) Paused handbrake latch blocks unrelated NON-Codex background wakeups (pending=False, inflight={})
    # until the user explicitly replies or compacts!
    res_non_codex = compact_gate.evaluate_compact_gate(payload_with_prompt, state_dir=state_dir, now_epoch=base_epoch + 340)
    assert res_non_codex.get("terminationBehavior") == "terminate" and "Still paused" in res_non_codex["injectSteps"][0]["errorMessage"]["userMessage"], res_non_codex

    # User sends a new prompt ("继续") -> even before transcript.jsonl flushes USER_INPUT,
    # changed lastUserInput immediately releases the latch and allows invocation!
    payload_user_resume = {**payload, "lastUserInput": "继续"}
    assert compact_gate.evaluate_compact_gate(payload_user_resume, state_dir=state_dir, now_epoch=base_epoch + 345) == {}
    # Latch is now cleared -> normal non-Codex turn passes cleanly
    assert compact_gate.evaluate_compact_gate(payload_user_resume, state_dir=state_dir, now_epoch=base_epoch + 350) == {}

    # 11) >512 KiB tool output appended after pause & unreadable/missing transcript MUST NOT release pause!
    conv_big = "conv-gate-big-tail"
    tr_big = tmp / "transcript_big.jsonl"
    p_big = {"conversationId": conv_big, "transcriptPath": str(tr_big), "hookEventName": "PreInvocation", "lastUserInput": "检查数据"}
    tr_big.write_text(
        json.dumps({"step_index": 40, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 240), "input_tokens": 10000, "cache_read_tokens": 230000}) + "\n",
        encoding="utf-8",
    )
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-big-1", "agent_name": "big-worker"}], conversation_id=conv_big, now_epoch=base_epoch - 1)
    res_big_1 = compact_gate.evaluate_compact_gate(p_big, state_dir=state_dir, now_epoch=base_epoch)
    assert res_big_1.get("terminationBehavior") == "terminate", res_big_1

    # Use a separate latch for the two missing/unreadable-path checks below.
    conv_unreadable = "conv-gate-unreadable"
    compact_gate._record_compact_gate_completion(state_dir, runs=[], conversation_id=conv_unreadable, now_epoch=base_epoch - 1)
    assert compact_gate.evaluate_compact_gate({**p_big, "conversationId": conv_unreadable}, state_dir=state_dir, now_epoch=base_epoch)["terminationBehavior"] == "terminate"

    # Append >600 KiB of GENERIC tool output lines pushing step 40 well past the 512 KiB tail window
    with open(tr_big, "a", encoding="utf-8") as f:
        big_chunk = "X" * 100000
        for idx in range(7):
            f.write(json.dumps({"step_index": 41 + idx, "type": "GENERIC", "source": "MODEL", "content": big_chunk}) + "\n")
    res_big_2 = compact_gate.evaluate_compact_gate(p_big, state_dir=state_dir, now_epoch=base_epoch + 6)
    assert res_big_2.get("terminationBehavior") == "terminate" and "Still paused" in res_big_2["injectSteps"][0]["errorMessage"]["userMessage"], res_big_2

    # Temporarily unreadable / missing transcriptPath (insufficient_evidence) also keeps pause active!
    p_big_missing_path = {"conversationId": conv_unreadable, "hookEventName": "PreInvocation", "lastUserInput": "检查数据"}
    res_big_missing = compact_gate.evaluate_compact_gate(p_big_missing_path, state_dir=state_dir, now_epoch=base_epoch + 10)
    assert res_big_missing.get("terminationBehavior") == "terminate" and "Still paused" in res_big_missing["injectSteps"][0]["errorMessage"]["userMessage"], res_big_missing

    p_big_nonexistent = {**p_big_missing_path, "transcriptPath": str(tmp / "does_not_exist.jsonl")}
    res_big_unreadable = compact_gate.evaluate_compact_gate(p_big_nonexistent, state_dir=state_dir, now_epoch=base_epoch + 16)
    assert res_big_unreadable.get("terminationBehavior") == "terminate" and "Still paused" in res_big_unreadable["injectSteps"][0]["errorMessage"]["userMessage"], res_big_unreadable

    # Explicit user continuation ("继续") still unlocks even if transcript is unreadable
    p_big_user_override = {**p_big_nonexistent, "lastUserInput": "继续"}
    assert compact_gate.evaluate_compact_gate(p_big_user_override, state_dir=state_dir, now_epoch=base_epoch + 17) == {}

    # 12) Missing or unreadable transcriptPath MUST NOT consume pending completion notification!
    conv_nop = "conv-gate-no-path"
    tr_nop = tmp / "transcript_nop.jsonl"
    tr_nop.write_text(
        json.dumps({"step_index": 50, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 250), "input_tokens": 5000, "cache_read_tokens": 240000}) + "\n",
        encoding="utf-8",
    )
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-nop-1", "agent_name": "nop-worker"}], conversation_id=conv_nop, now_epoch=base_epoch - 1)
    # Call 1: missing transcriptPath -> allows {} without consuming pending
    assert compact_gate.evaluate_compact_gate({"conversationId": conv_nop, "hookEventName": "PreInvocation"}, state_dir=state_dir, now_epoch=base_epoch) == {}
    m_nop = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_nop).read_text(encoding="utf-8"))
    assert m_nop["pending"] is True, m_nop
    # Call 2: unreadable / nonexistent transcriptPath -> allows {} without consuming pending
    assert compact_gate.evaluate_compact_gate({"conversationId": conv_nop, "transcriptPath": str(tmp / "missing_tr.jsonl"), "hookEventName": "PreInvocation"}, state_dir=state_dir, now_epoch=base_epoch + 1) == {}
    m_nop2 = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_nop).read_text(encoding="utf-8"))
    assert m_nop2["pending"] is True, m_nop2
    # Call 3: valid transcriptPath meeting threshold -> consumes pending and triggers pause!
    res_nop = compact_gate.evaluate_compact_gate({"conversationId": conv_nop, "transcriptPath": str(tr_nop), "hookEventName": "PreInvocation", "lastUserInput": "跑测试"}, state_dir=state_dir, now_epoch=base_epoch + 2)
    assert res_nop.get("terminationBehavior") == "terminate" and "run-nop-1" in res_nop["injectSteps"][0]["errorMessage"]["userMessage"], res_nop
    m_nop3 = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_nop).read_text(encoding="utf-8"))
    assert m_nop3["pending"] is False and m_nop3["paused_planner_step"] == 50, m_nop3

    # 13) Missing lastUserInput vs same-text new message vs pure background wakeup
    conv_inp = "conv-gate-input-edge"
    tr_inp = tmp / "transcript_inp.jsonl"
    tr_inp.write_text(
        json.dumps({"step_index": 60, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 260), "input_tokens": 5000, "cache_read_tokens": 250000}) + "\n",
        encoding="utf-8",
    )
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-inp-1", "agent_name": "inp-worker"}], conversation_id=conv_inp, now_epoch=base_epoch - 1)
    p_inp_arm = {"conversationId": conv_inp, "transcriptPath": str(tr_inp), "hookEventName": "PreInvocation", "lastUserInput": "继续", "lastUserInputId": "msg-1"}
    res_inp_arm = compact_gate.evaluate_compact_gate(p_inp_arm, state_dir=state_dir, now_epoch=base_epoch)
    assert res_inp_arm.get("terminationBehavior") == "terminate", res_inp_arm

    # Omitted lastUserInput -> MUST NOT falsely trigger user_changed_prompt!
    p_inp_omitted = {"conversationId": conv_inp, "transcriptPath": str(tr_inp), "hookEventName": "PreInvocation"}
    assert compact_gate.evaluate_compact_gate(p_inp_omitted, state_dir=state_dir, now_epoch=base_epoch + 6).get("terminationBehavior") == "terminate"
    # None or empty string replacing non-empty prompt -> MUST NOT release!
    assert compact_gate.evaluate_compact_gate({**p_inp_omitted, "lastUserInput": None}, state_dir=state_dir, now_epoch=base_epoch + 12).get("terminationBehavior") == "terminate"

    # Start a fresh latch so the next two blocks can exercise input handling under the cap.
    conv_inp_second = "conv-gate-input-edge-second"
    compact_gate._record_compact_gate_completion(state_dir, runs=[], conversation_id=conv_inp_second, now_epoch=base_epoch - 1)
    p_inp_arm = {**p_inp_arm, "conversationId": conv_inp_second}
    assert compact_gate.evaluate_compact_gate(p_inp_arm, state_dir=state_dir, now_epoch=base_epoch)["terminationBehavior"] == "terminate"
    p_inp_omitted = {**p_inp_omitted, "conversationId": conv_inp_second}
    assert compact_gate.evaluate_compact_gate({**p_inp_omitted, "lastUserInput": ""}, state_dir=state_dir, now_epoch=base_epoch + 6).get("terminationBehavior") == "terminate"
    # Pure background wakeup with same text & same ID -> MUST stay paused!
    assert compact_gate.evaluate_compact_gate(p_inp_arm, state_dir=state_dir, now_epoch=base_epoch + 12).get("terminationBehavior") == "terminate"
    # Same-text new message ("继续" -> "继续") distinguished by host userMessageId/lastUserInputId -> releases!
    p_inp_same_text_new_id = {**p_inp_arm, "lastUserInputId": "msg-2"}
    assert compact_gate.evaluate_compact_gate(p_inp_same_text_new_id, state_dir=state_dir, now_epoch=base_epoch + 13) == {}

    # Same-text new message ("继续" -> "继续") WITHOUT host ID, distinguished by transcript USER_INPUT -> releases!
    tr_inp.write_text(
        json.dumps({"step_index": 65, "type": "PLANNER_RESPONSE", "created_at": iso_at(base_epoch - 260), "input_tokens": 5000, "cache_read_tokens": 250000}) + "\n",
        encoding="utf-8",
    )
    compact_gate._record_compact_gate_completion(state_dir, runs=[{"run_id": "run-inp-2", "agent_name": "inp-worker-2"}], conversation_id=conv_inp, now_epoch=base_epoch + 9)
    p_inp_noid = {"conversationId": conv_inp, "transcriptPath": str(tr_inp), "hookEventName": "PreInvocation", "lastUserInput": "继续"}
    assert compact_gate.evaluate_compact_gate(p_inp_noid, state_dir=state_dir, now_epoch=base_epoch + 10).get("terminationBehavior") == "terminate"
    with open(tr_inp, "a", encoding="utf-8") as f:
        f.write(json.dumps({"step_index": 66, "source": "USER_EXPLICIT", "type": "USER_INPUT", "created_at": iso_at(base_epoch + 15)}) + "\n")
    assert compact_gate.evaluate_compact_gate(p_inp_noid, state_dir=state_dir, now_epoch=base_epoch + 16) == {}

    # 14) Sanitized real-world hook event sequence replay:
    #     子任务完成 -> 定时器唤醒 -> 用户继续 (pause releases once, pending consumes once)
    conv_replay = "conv-gate-replay"
    tr_replay = tmp / "transcript_replay.jsonl"
    tr_replay.write_text(
        "\n".join([
            json.dumps({"step_index": 79, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": iso_at(base_epoch - 250)}),
            json.dumps({"step_index": 80, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": iso_at(base_epoch - 245), "input_tokens": 3100, "cache_read_tokens": 258000}),
            json.dumps({"step_index": 81, "source": "MODEL", "type": "GENERIC", "status": "DONE", "created_at": iso_at(base_epoch - 240)}),
        ]) + "\n",
        encoding="utf-8",
    )
    compact_gate._record_compact_gate_completion(
        state_dir,
        runs=[{"run_id": "run-replay-1", "agent_name": "replay-worker"}],
        conversation_id=conv_replay,
        now_epoch=base_epoch - 1,
    )
    base_hook_payload = {
        "artifactDirectoryPath": str(tmp / "artifacts"),
        "conversationId": conv_replay,
        "cwd": str(tmp),
        "hookEventName": "PreInvocation",
        "initialNumSteps": 82,
        "invocationNum": 0,
        "lastUserInput": "继续",
        "modelName": "MODEL_PLACEHOLDER",
        "transcriptPath": str(tr_replay),
        "workspacePaths": [str(tmp)],
    }
    # Step A: Subagent completion wakeup -> consumes pending ONCE & arms pause latch
    ev_subagent_done = compact_gate.evaluate_compact_gate(base_hook_payload, state_dir=state_dir, now_epoch=base_epoch)
    assert ev_subagent_done.get("terminationBehavior") == "terminate" and "run-replay-1" in ev_subagent_done["injectSteps"][0]["errorMessage"]["userMessage"], ev_subagent_done
    st_after_a = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_replay).read_text(encoding="utf-8"))
    assert st_after_a["pending"] is False and st_after_a["paused_planner_step"] == 80, st_after_a

    # Step B: Unrelated timer wakeup (same step, no user action, even if lastUserInput omitted) -> still paused
    ev_timer = compact_gate.evaluate_compact_gate(
        {k: v for k, v in base_hook_payload.items() if k != "lastUserInput"} | {"invocationNum": 1},
        state_dir=state_dir,
        now_epoch=base_epoch + 15,
    )
    assert ev_timer.get("terminationBehavior") == "terminate" and "Still paused" in ev_timer["injectSteps"][0]["errorMessage"]["userMessage"], ev_timer
    st_after_b = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_replay).read_text(encoding="utf-8"))
    assert st_after_b["pending"] is False and st_after_b["paused_planner_step"] == 80, st_after_b

    # Step C: User replies "继续" (same text, USER_INPUT written to transcript) -> releases pause ONCE
    with open(tr_replay, "a", encoding="utf-8") as f:
        f.write(json.dumps({"step_index": 82, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "created_at": iso_at(base_epoch + 30)}) + "\n")
    ev_user_continue = compact_gate.evaluate_compact_gate(
        {**base_hook_payload, "initialNumSteps": 83, "invocationNum": 2},
        state_dir=state_dir,
        now_epoch=base_epoch + 31,
    )
    assert ev_user_continue == {}, ev_user_continue
    st_after_c = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_replay).read_text(encoding="utf-8"))
    assert st_after_c["pending"] is False and st_after_c["paused_planner_step"] is None, st_after_c

    # Step D: Normal follow-up after release stays allowed
    assert compact_gate.evaluate_compact_gate({**base_hook_payload, "initialNumSteps": 84, "invocationNum": 3}, state_dir=state_dir, now_epoch=base_epoch + 35) == {}

    # 15) Multi-subagent state preservation across _record_compact_gate_inflight & _record_compact_gate_completion:
    #     (a) pause -> another task starts/finishes -> user repeats identical "继续" with new message ID (before transcript flush)
    #     (b) user releases step -> another task starts/finishes -> same planner step wakes again without re-pausing
    conv_multi = "conv-gate-multi-preserve"
    tr_multi = tmp / "transcript_multi.jsonl"
    tr_multi.write_text(
        json.dumps({"step_index": 90, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": iso_at(base_epoch - 260), "input_tokens": 4000, "cache_read_tokens": 256000}) + "\n",
        encoding="utf-8",
    )
    compact_gate._record_compact_gate_completion(
        state_dir,
        runs=[{"run_id": "run-m1", "agent_name": "m1"}],
        conversation_id=conv_multi,
        now_epoch=base_epoch - 1,
    )
    p_multi_arm = {
        "conversationId": conv_multi,
        "transcriptPath": str(tr_multi),
        "hookEventName": "PreInvocation",
        "lastUserInput": "继续",
        "lastUserInputId": "msg-10",
    }
    res_m_arm = compact_gate.evaluate_compact_gate(p_multi_arm, state_dir=state_dir, now_epoch=base_epoch)
    assert res_m_arm.get("terminationBehavior") == "terminate", res_m_arm

    # Interleave another task starting (inflight) AND another task finishing (completion) while paused:
    compact_gate._record_compact_gate_inflight(
        state_dir,
        inflight_key="run:run-m2",
        runs=[{"run_id": "run-m2", "agent_name": "m2"}],
        conversation_id=conv_multi,
        now_epoch=base_epoch + 2,
    )
    st_m_inflight = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_multi).read_text(encoding="utf-8"))
    assert st_m_inflight["paused_last_user_input_id"] == "msg-10" and st_m_inflight["paused_planner_step"] == 90, st_m_inflight
    assert st_m_inflight["paused_block_count"] == 1 and st_m_inflight["paused_last_block_epoch"] == base_epoch

    compact_gate._record_compact_gate_completion(
        state_dir,
        runs=[{"run_id": "run-m3", "agent_name": "m3"}],
        conversation_id=conv_multi,
        now_epoch=base_epoch + 4,
    )
    st_m_comp = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_multi).read_text(encoding="utf-8"))
    assert st_m_comp["paused_last_user_input_id"] == "msg-10" and st_m_comp["paused_planner_step"] == 90, st_m_comp
    assert st_m_comp["paused_block_count"] == 1 and st_m_comp["paused_last_block_epoch"] == base_epoch

    # User sends identical text "继续" with new message ID BEFORE transcript flushes USER_INPUT -> must release!
    p_multi_user_same_text = {**p_multi_arm, "lastUserInputId": "msg-11"}
    assert compact_gate.evaluate_compact_gate(p_multi_user_same_text, state_dir=state_dir, now_epoch=base_epoch + 6) == {}
    st_m_rel = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_multi).read_text(encoding="utf-8"))
    assert st_m_rel["paused_planner_step"] is None and st_m_rel["user_released_planner_step"] == 90, st_m_rel

    # After user release, another task starts (inflight) AND finishes (completion) before model writes next step:
    compact_gate._record_compact_gate_inflight(
        state_dir,
        inflight_key="run:run-m4",
        runs=[{"run_id": "run-m4", "agent_name": "m4"}],
        conversation_id=conv_multi,
        now_epoch=base_epoch + 8,
    )
    st_m_rel_inf = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_multi).read_text(encoding="utf-8"))
    assert st_m_rel_inf["user_released_planner_step"] == 90, st_m_rel_inf

    compact_gate._record_compact_gate_completion(
        state_dir,
        runs=[{"run_id": "run-m2", "agent_name": "m2"}],
        conversation_id=conv_multi,
        now_epoch=base_epoch + 10,
        clear_inflight_key="run:run-m2",
    )
    st_m_rel_comp = json.loads(compact_gate._compact_gate_marker_path(state_dir, conv_multi).read_text(encoding="utf-8"))
    assert st_m_rel_comp["user_released_planner_step"] == 90, st_m_rel_comp

    # Another wakeup arrives while transcript still shows old step 90 (above threshold) -> must NOT re-pause!
    assert compact_gate.evaluate_compact_gate(p_multi_user_same_text, state_dir=state_dir, now_epoch=base_epoch + 11) == {}

    print("[PASS] T5: Single-layer PreInvocation compact gate (180s+200k, inflight timeout, paused latch, >512KiB tail & unreadable guard, deferred pending consumption, lastUserInput/ID edges, replay, multi-worker state preservation)")


def test_compact_gate_transition() -> None:
    marker = {"pending": True, "completed_epoch": 999, "inflight": {}, "runs": []}
    original = dict(marker)
    transcript = {
        **compact_gate._empty_compact_gate_transcript(),
        "status": "planner_found", "found": True,
        "planner_step": 5, "planner_epoch": 700, "context_tokens": 200000,
    }
    next_marker, response, mutated, reason = compact_gate._decide_compact_gate_transition(
        marker, {"lastUserInputId": "old"}, transcript, 1000, 180, 200000
    )
    assert mutated and reason == "threshold_exceeded"
    assert response["terminationBehavior"] == "terminate"
    assert next_marker["paused_planner_step"] == 5 and not next_marker["pending"]
    assert marker == original

    still_paused, response, mutated, reason = compact_gate._decide_compact_gate_transition(
        next_marker, {}, compact_gate._empty_compact_gate_transcript(), 1006, 180, 200000
    )
    assert mutated and reason == "paused_latch"
    assert still_paused == {**next_marker, "paused_block_count": 2, "paused_last_block_epoch": 1006}
    assert response["terminationBehavior"] == "terminate"

    released, response, mutated, reason = compact_gate._decide_compact_gate_transition(
        next_marker, {"lastUserInputId": "new"}, transcript, 1002, 180, 200000
    )
    assert mutated and response == {} and reason == "observed_user_action"
    assert released["paused_planner_step"] is None and released["user_released_planner_step"] == 5
    assert released["paused_block_count"] == 0 and released["paused_last_block_epoch"] is None
    assert next_marker["paused_planner_step"] == 5


def test_compact_gate_default_and_breaker(tmp: pathlib.Path) -> None:
    hooks = json.loads((REPO_ROOT / "hooks.json").read_text(encoding="utf-8"))
    assert hooks["codex-subagent-compact-gate"]["enabled"] is False
    state_dir = tmp / "breaker-state"
    transcript = tmp / "breaker-transcript.jsonl"
    transcript.write_text(json.dumps({
        "type": "PLANNER_RESPONSE", "step_index": 5,
        "created_at": "1970-01-01T00:11:40Z", "input_tokens": 200000,
    }) + "\n", encoding="utf-8")
    test_env = {
        "CODEX_SUBAGENT_COMPACT_GATE_SECONDS": "180",
        "CODEX_SUBAGENT_COMPACT_GATE_TOKENS": "200000",
        "CODEX_SUBAGENT_COMPACT_GATE_DEBUG": "off",
    }
    gate_var = "CODEX_SUBAGENT_COMPACT_GATE"
    with mock.patch.dict(os.environ, test_env):
        for conv_id, slow_retries, breaker_time in (
            ("rapid-retry", (), 1000.65),
            ("spaced-retries", (1006, 1012), 1018),
        ):
            payload = {
                "conversationId": conv_id, "transcriptPath": str(transcript),
                "lastUserInput": "continue", "lastUserInputId": "message-1",
            }
            runs = [{"run_id": "run-breaker", "agent_name": "worker"}]
            compact_gate._record_compact_gate_completion(state_dir, runs=runs, conversation_id=conv_id, now_epoch=999)
            marker_path = compact_gate._compact_gate_marker_path(state_dir, conv_id)
            before = marker_path.read_bytes()

            def evaluate(now_epoch):
                return compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=now_epoch)

            os.environ.pop(gate_var, None)
            assert evaluate(1000) == {}
            for disabled in ("", "  ", "off", "unexpected"):
                os.environ[gate_var] = disabled
                assert evaluate(1000) == {}
            assert marker_path.read_bytes() == before
            for enabled in ("1", "true", "on", "yes", "enabled", "enable"):
                os.environ[gate_var] = enabled
                assert compact_gate._parse_compact_gate_config()[0] is True
            os.environ[gate_var] = "on"
            assert evaluate(1000)["terminationBehavior"] == "terminate"
            for block_count, retry_time in enumerate(slow_retries, start=2):
                assert evaluate(retry_time)["terminationBehavior"] == "terminate"
                marker = json.loads(marker_path.read_text(encoding="utf-8"))
                assert marker["paused_block_count"] == block_count
                assert marker["paused_last_block_epoch"] == retry_time

            assert evaluate(breaker_time) == {}
            released = json.loads(marker_path.read_text(encoding="utf-8"))
            assert released["user_released_planner_step"] == 5
            assert released["pending"] is False
            assert released["paused_runs"] == [] and released["paused_block_count"] == 0
            for key in ("paused_planner_step", "paused_last_user_input", "paused_last_user_input_id",
                        "paused_last_block_epoch", "last_gated_planner_step"):
                assert released[key] is None
            log = state_dir / "hook_state" / "compact_gate_diag.jsonl"
            last_entry = json.loads(log.read_text(encoding="ascii").splitlines()[-1])
            assert last_entry["conv_key"] == conv_id
            assert last_entry["outcome"] == "breaker_release"
            assert last_entry["reason"] == "spin_loop_breaker"

            compact_gate._record_compact_gate_completion(
                state_dir, runs=runs, conversation_id=conv_id, now_epoch=breaker_time + 1
            )
            assert evaluate(breaker_time + 2) == {}


def test_compact_gate_isolation_and_diagnostics(tmp: pathlib.Path) -> None:
    state_dir = tmp / "isolated-gate-state"
    log = state_dir / "hook_state" / "compact_gate_diag.jsonl"
    test_env = {
        "CODEX_SUBAGENT_COMPACT_GATE": "on",
        "CODEX_SUBAGENT_COMPACT_GATE_SECONDS": "180",
        "CODEX_SUBAGENT_COMPACT_GATE_TOKENS": "200000",
        "CODEX_SUBAGENT_COMPACT_GATE_DEBUG": "off",
    }

    def evaluate(payload, now_epoch=1000):
        return compact_gate.evaluate_compact_gate(payload, state_dir=state_dir, now_epoch=now_epoch)

    def entries():
        return [json.loads(line) for line in log.read_text(encoding="ascii").splitlines()]

    with mock.patch.dict(os.environ, test_env):
        payloads = []
        for conv_id in ("conversation-a", "conversation-b"):
            transcript = tmp / f"{conv_id}-private-path.jsonl"
            transcript.write_text(json.dumps({
                "type": "PLANNER_RESPONSE", "step_index": 5,
                "created_at": "1970-01-01T00:11:40Z", "input_tokens": 200000,
            }) + "\n", encoding="utf-8")
            compact_gate._record_compact_gate_completion(
                state_dir, runs=[], conversation_id=conv_id, now_epoch=999
            )
            payloads.append({
                "conversationId": conv_id, "transcriptPath": str(transcript),
                "lastUserInput": "private-user-text",
            })
        payload_a, payload_b = payloads
        entered_scan = threading.Event()
        release_scan = threading.Event()
        inspect = compact_gate._inspect_transcript_for_compact_gate

        def inspect_with_block(path):
            if path == pathlib.Path(payload_a["transcriptPath"]):
                entered_scan.set()
                if not release_scan.wait(5):
                    raise TimeoutError("test scan was not released")
            return inspect(path)

        with mock.patch.object(compact_gate, "_inspect_transcript_for_compact_gate", inspect_with_block):
            with ThreadPoolExecutor(max_workers=2) as pool:
                future_a = pool.submit(evaluate, payload_a)
                try:
                    assert entered_scan.wait(3), "conversation A did not begin scanning"
                    future_b = pool.submit(evaluate, payload_b)
                    assert future_b.result(timeout=1)["terminationBehavior"] == "terminate"
                    assert not future_a.done()
                finally:
                    release_scan.set()
                assert future_a.result(timeout=3)["terminationBehavior"] == "terminate"

        assert all(entry["outcome"] == "gate_pause" for entry in entries())
        assert len(entries()) == 2
        assert (log.parent / "compact_gate_conversation-a.lock").is_file()
        assert evaluate(payload_b, now_epoch=1006)["terminationBehavior"] == "terminate"
        assert entries()[-1]["outcome"] == "still_paused"

        with compact_gate._hook_state_lock(state_dir, payload_a["conversationId"]):
            assert evaluate(payload_a) == {}
        assert entries()[-1]["reason"] == "lock_busy"

        marker_path = compact_gate._compact_gate_marker_path(state_dir, payload_a["conversationId"])
        marker_path.write_text("{ private-marker-text", encoding="utf-8")
        assert evaluate(payload_a) == {}
        assert entries()[-1]["reason"] == "corrupt_marker"
        for entry in entries()[-2:]:
            assert entry["outcome"] == "fail_open_error" and entry["error_type"]
        raw_log = log.read_text(encoding="ascii")
        for sensitive in ("private-user-text", "private-marker-text", "private-path", "transcriptPath"):
            assert sensitive not in raw_log

        storage.atomic_write_json(marker_path, {"pending": True, "completed_epoch": 999})
        transcript = pathlib.Path(payload_a["transcriptPath"])
        transcript.write_text('{"type":"USER_INPUT","text":"private-transcript-text"}\n', encoding="utf-8")
        assert evaluate(payload_a) == {}
        assert log.read_text(encoding="ascii") == raw_log

        with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_COMPACT_GATE_DEBUG": "true"}):
            storage.atomic_write_json(marker_path, {"pending": True, "completed_epoch": 999})
            assert evaluate(payload_a) == {}
        allowed = entries()[-1]
        assert allowed["outcome"] == "allow" and allowed["reason"] == "observed_user_action"
        assert allowed["scanned_bytes"] == transcript.stat().st_size
        assert allowed["elapsed_ms"] >= 0 and allowed["tr_status"] == "observed_user_action"
        assert "private-transcript-text" not in log.read_text(encoding="ascii")
        assert set(allowed) == {"ts", "conv_key", "outcome", "reason", "elapsed_ms", "scanned_bytes", "tr_status"}

        storage.atomic_write_json(marker_path, {"pending": True, "completed_epoch": 999})
        with mock.patch.object(compact_gate, "_inspect_transcript_for_compact_gate",
                               side_effect=RuntimeError("private-exception-message")):
            rc, out = run_cli(["--state-dir", str(state_dir), "hook", "pre-invocation"],
                              stdin_text=json.dumps(payload_a))
        assert rc == 0 and json.loads(out) == {}
        assert entries()[-1]["reason"] == "unhandled_error"
        assert entries()[-1]["error_type"] == "RuntimeError"
        assert "private-exception-message" not in log.read_text(encoding="ascii")

        # Exercise repeated trimming with the same code path and a smaller byte budget.
        with mock.patch.object(compact_gate, "_COMPACT_GATE_DIAG_MAX_BYTES", 512):
            for index in range(8):
                conv_id = f"rotation-{index}"
                compact_gate._compact_gate_marker_path(state_dir, conv_id).write_text("{", encoding="utf-8")
                assert evaluate({**payload_a, "conversationId": conv_id}) == {}
                assert log.stat().st_size <= 512
                assert entries()[-1]["reason"] == "corrupt_marker"
            assert [entry["conv_key"] for entry in entries()] == ["rotation-6", "rotation-7"]

    print("[PASS] T5 additional: pure transition, cross-conversation locking, fail-open diagnostics and log cap")


def test_adopt_external_thread(tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_adopt"
    codex_home = tmp / "codex_home"
    sess_dir = codex_home / "sessions" / "2026" / "12" / "01"
    arch_dir = codex_home / "archived_sessions"
    sess_dir.mkdir(parents=True)
    arch_dir.mkdir(parents=True)

    repo = tmp / "repo_adopt"
    init_git_repo(repo)
    (repo / "app.py").write_text("x = 1\n", encoding="utf-8")
    git(repo, "add", "app.py")
    git(repo, "commit", "-m", "init")

    tid_active = "01a230a6-269b-76d0-81ac-8cd8f108fddf"
    tid_archived = "01a230a6-269b-76d0-81ac-8cd8f108aaaa"
    tid_missing = "01a230a6-269b-76d0-81ac-8cd8f108bbbb"

    rollout_active = sess_dir / f"rollout-2026-12-01T16-08-44-{tid_active}.jsonl"
    rollout_active.write_text(
        json.dumps(
            {
                "type": "session_meta",
                "payload": {
                    "id": tid_active,
                    "cwd": str(repo),
                    "originator": "Codex Desktop",
                    "source": "vscode",
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    rollout_archived = arch_dir / f"rollout-2026-12-01T10-00-00-{tid_archived}.jsonl"
    rollout_archived.write_text(
        json.dumps({"type": "session_meta", "payload": {"id": tid_archived, "cwd": str(repo)}}) + "\n",
        encoding="utf-8",
    )

    # 1) Thread reference parser accepts codex://threads/<uuid> and bare UUID; rejects bad refs
    assert threads._parse_external_thread_ref(f"codex://threads/{tid_active.upper()}/") == tid_active
    assert threads._parse_external_thread_ref(tid_active) == tid_active
    try:
        threads._parse_external_thread_ref("not-a-uuid")
        raise AssertionError("expected ValueError for invalid thread ref")
    except ValueError:
        pass

    with mock.patch.dict(os.environ, {"CODEX_HOME": str(codex_home)}):
        # 2) Validation guardrails: missing thread, archived thread, fork without prompt, resume with worktree
        rc_miss, out_miss = run_cli(
            ["--state-dir", str(state_dir), "adopt", "--thread", tid_missing, "--name", "ext-miss", "--prompt", "hi"]
        )
        assert rc_miss == 2 and json.loads(out_miss)["error"] == "external_thread_not_found", out_miss

        rc_arch, out_arch = run_cli(
            ["--state-dir", str(state_dir), "adopt", "--thread", tid_archived, "--name", "ext-arch", "--prompt", "hi"]
        )
        assert rc_arch == 2 and json.loads(out_arch)["error"] == "external_thread_archived", out_arch

        rc_np, out_np = run_cli(
            ["--state-dir", str(state_dir), "adopt", "--thread", tid_active, "--name", "ext-np", "--mode", "fork"]
        )
        assert rc_np == 2 and json.loads(out_np)["error"] == "adopt_fork_requires_prompt", out_np

        rc_rwt, out_rwt = run_cli(
            [
                "--state-dir",
                str(state_dir),
                "adopt",
                "--thread",
                tid_active,
                "--name",
                "ext-rwt",
                "--mode",
                "resume",
                "--worktree",
            ],
        )
        assert rc_rwt == 2 and json.loads(out_rwt)["error"] == "adopt_resume_disallows_worktree", out_rwt

        # 3) Safe default mode=fork with codex://threads/<uuid>, --with-diff, --oneshot (inherits rollout cwd!)
        captured_cmds: list[list[str]] = []
        fake_fork_sid = "01a230a6-9999-76d0-81ac-8cd8f108ffff"

        def _make_capturing_turn(ret_sid: str, mutate_file: str | None = None):
            def _turn(
                *,
                state_dir,
                codex_exe,
                run_id,
                run_path,
                run_record,
                cmd,
                exec_cwd,
                stdin_prompt,
                events_path,
                stderr_path,
                report_path,
                schema_kind,
                timeout_s,
            ):
                captured_cmds.append(list(cmd))
                if mutate_file:
                    (pathlib.Path(exec_cwd) / mutate_file).write_text("x = 2\n", encoding="utf-8")
                run_record["state"] = "completed"
                run_record["finished_at"] = storage.now_iso()
                run_record["exit_code"] = 0
                run_record["session_id"] = ret_sid
                run_record["report_exists"] = True
                run_record["report_valid"] = True
                run_record["report"] = {
                    "status": "done",
                    "summary": "adopted run ok",
                    "files_changed": [mutate_file] if mutate_file else [],
                    "verification": [],
                    "open_questions": [],
                    "next_recommended_actions": [],
                }
                with storage.state_lock(state_dir):
                    storage.atomic_write_json(run_path, run_record)
                    registry.reconcile_state_locked(state_dir)
                return run_record

            return _turn

        archive_calls: list[list[str]] = []
        real_popen = subprocess.Popen

        class FakeArchiveProc:
            pid = os.getpid()
            returncode = 0

            def communicate(self, timeout=None):
                return ("ok", "")

            def poll(self):
                return 0

            def wait(self, timeout=None):
                return 0

        def fake_close_popen(cmd, *a, **kw):
            if isinstance(cmd, (list, tuple)) and len(cmd) >= 2 and str(cmd[1]) == "archive":
                archive_calls.append(list(cmd))
                return FakeArchiveProc()
            return real_popen(cmd, *a, **kw)

        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
             mock.patch.object(execution, "execute_codex_turn", side_effect=_make_capturing_turn(fake_fork_sid, "app.py")), \
             mock.patch.object(codex, "_is_codex_session_already_archived", return_value=False), \
             mock.patch.object(subprocess, "Popen", side_effect=fake_close_popen), \
             mock.patch.object(processes, "_resume_suspended_process", return_value=True), \
             mock.patch.object(processes.WindowsKillOnCloseJob, "assign", return_value=True):
            rc_f, out_f = run_cli(
                [
                    "--state-dir",
                    str(state_dir),
                    "adopt",
                    "--thread",
                    f"codex://threads/{tid_active}",
                    "--name",
                    "ext-fork-one",
                    "--with-diff",
                    "--oneshot",
                    "--prompt",
                    "implement fix",
                ],
            )
        assert rc_f == 0, out_f
        jf = parse_spawn_json(out_f)
        assert jf["adopt_mode"] == "fork" and jf["adopted_thread_id"] == tid_active, jf
        assert jf["session_id"] == fake_fork_sid and jf["session_id_distinct"] is True, jf
        assert jf["source_originator"] == "Codex Desktop", jf
        assert jf["oneshot_closed"] is True and " M app.py" in jf["diff_summary"]["status_short"], jf
        assert "fork" in captured_cmds[-1] and tid_active in captured_cmds[-1], captured_cmds[-1]
        # Forked thread (NOT original!) was archived via `codex archive <fake_fork_sid>`
        assert any(fake_fork_sid in c and "archive" in c for c in archive_calls), archive_calls
        assert not any(tid_active in c and "archive" in c for c in archive_calls), archive_calls

        # 4) In-place mode=resume WITHOUT prompt -> 0-turn registration, then `send`, duplicate guard, & protected `close`
        rc_reg, out_reg = run_cli(
            [
                "--state-dir",
                str(state_dir),
                "adopt",
                "--thread",
                f"codex://threads/{tid_active}",
                "--name",
                "ext-desktop",
                "--mode",
                "resume",
            ],
        )
        assert rc_reg == 0, out_reg
        jreg = json.loads(out_reg)
        assert jreg["registered_only"] is True and jreg["session_id"] == tid_active, jreg

        # Duplicate active in-place attach to the same thread is refused (exit 3)
        rc_dup, out_dup = run_cli(
            [
                "--state-dir",
                str(state_dir),
                "adopt",
                "--thread",
                tid_active,
                "--name",
                "ext-desktop-dup",
                "--mode",
                "resume",
            ],
        )
        assert rc_dup == 3 and json.loads(out_dup)["error"] == "external_thread_already_attached", out_dup

        # `send` works immediately on the registered alias via `codex exec resume <tid_active>`
        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
             mock.patch.object(execution, "execute_codex_turn", side_effect=_make_capturing_turn(tid_active)):
            rc_s, out_s = run_cli(
                ["--state-dir", str(state_dir), "send", "ext-desktop", "--prompt", "follow up"],
            )
        assert rc_s == 0, out_s
        js = parse_spawn_json(out_s)
        assert js["turn"] == 1 and js["session_id"] == tid_active, js
        assert "resume" in captured_cmds[-1] and tid_active in captured_cmds[-1], captured_cmds[-1]

        # `close --archive-codex` archives the alias in registry WITHOUT archiving the external Desktop thread!
        archive_calls.clear()
        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
             mock.patch.object(subprocess, "Popen", side_effect=fake_close_popen):
            rc_cl, out_cl = run_cli(
                ["--state-dir", str(state_dir), "close", "ext-desktop", "--archive-codex"],
            )
        assert rc_cl == 0, out_cl
        jcl = json.loads(out_cl)
        assert jcl["status"] == "archived" and jcl["codex_archived"] is False, jcl
        assert jcl["codex_archive_skipped_reason"] == "external_resume_thread_protected", jcl
        assert archive_calls == [], archive_calls

        # 5) `fork --from-thread <uri> --new-name ...` works without a managed source alias
        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
             mock.patch.object(execution, "execute_codex_turn", side_effect=_make_capturing_turn("01a230a6-8888-76d0-81ac-8cd8f108eeee")):
            rc_ft, out_ft = run_cli(
                [
                    "--state-dir",
                    str(state_dir),
                    "fork",
                    "--from-thread",
                    f"codex://threads/{tid_active}",
                    "--new-name",
                    "ext-via-fork",
                    "--prompt",
                    "branch from desktop thread",
                ],
            )
        assert rc_ft == 0, out_ft
        jft = parse_spawn_json(out_ft)
        assert jft["source_session_id"] == tid_active and jft["session_id_distinct"] is True, jft

        # 6) Batch command builder supports action='adopt' and fork with 'from_thread'
        cmd_ba, p_ba, lbl_ba = batch._build_batch_child_cmd(
            {"action": "adopt", "thread": f"codex://threads/{tid_active}", "name": "b-adopt", "mode": "fork", "prompt": "do it"},
            state_dir_override=str(state_dir),
        )
        assert lbl_ba == "b-adopt" and "adopt" in cmd_ba and "--thread" in cmd_ba and p_ba == "do it", cmd_ba
        cmd_bf, p_bf, lbl_bf = batch._build_batch_child_cmd(
            {"action": "fork", "from_thread": tid_active, "new_name": "b-fork", "prompt": "fork it"},
            state_dir_override=str(state_dir),
        )
        assert lbl_bf == "b-fork" and "--from-thread" in cmd_bf and p_bf == "fork it", cmd_bf

        # 7) P2 regression: --worktree-dir alone (without --worktree) enables isolated worktree in CLI and batch
        custom_wt_dir = tmp / "custom_adopt_wt"
        captured_exec_cwds: list[pathlib.Path] = []

        def _capturing_wt_turn(**kw):
            captured_exec_cwds.append(pathlib.Path(kw["exec_cwd"]).resolve())
            return _make_capturing_turn("01a230a6-7777-76d0-81ac-8cd8f108dddd", "wt_only.txt")(**kw)

        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
             mock.patch.object(execution, "execute_codex_turn", side_effect=_capturing_wt_turn):
            rc_wtd, out_wtd = run_cli(
                [
                    "--state-dir",
                    str(state_dir),
                    "adopt",
                    "--thread",
                    f"codex://threads/{tid_active}",
                    "--name",
                    "ext-wt-dir-only",
                    "--mode",
                    "fork",
                    "--worktree-dir",
                    str(custom_wt_dir),
                    "--prompt",
                    "work inside custom worktree dir",
                ],
            )
        assert rc_wtd == 0, out_wtd
        jwtd = parse_spawn_json(out_wtd)
        assert captured_exec_cwds[-1] == custom_wt_dir.resolve(), captured_exec_cwds
        assert pathlib.Path(jwtd["effective_cwd"]).resolve() == custom_wt_dir.resolve(), jwtd
        assert jwtd["worktree_branch"], jwtd
        # Original repo was NOT touched (wt_only.txt exists only in custom_wt_dir, not in repo)
        assert (custom_wt_dir / "wt_only.txt").read_text(encoding="utf-8") == "x = 2\n"
        assert not (repo / "wt_only.txt").exists()

        # Clean up managed worktree created by test
        run_cli(["--state-dir", str(state_dir), "close", "ext-wt-dir-only", "--remove-worktree", "--force-remove-worktree"])

        # Same rule in batch: passing worktree_dir without worktree=True emits both --worktree and --worktree-dir
        cmd_bwt, _, _ = batch._build_batch_child_cmd(
            {
                "action": "adopt",
                "thread": tid_active,
                "name": "b-adopt-wtdir",
                "mode": "fork",
                "worktree_dir": str(custom_wt_dir),
                "prompt": "do it in wt",
            },
            state_dir_override=str(state_dir),
        )
        assert "--worktree" in cmd_bwt and "--worktree-dir" in cmd_bwt, cmd_bwt

        # And resume + worktree_dir alone (without --worktree) is rejected
        rc_rwd, out_rwd = run_cli(
            [
                "--state-dir",
                str(state_dir),
                "adopt",
                "--thread",
                tid_active,
                "--name",
                "ext-rwd",
                "--mode",
                "resume",
                "--worktree-dir",
                str(custom_wt_dir),
            ],
        )
        assert rc_rwd == 2 and json.loads(out_rwd)["error"] == "adopt_resume_disallows_worktree", out_rwd

        # 8) P2 regression: busy managed parent blocks all 3 fork entry points identically (alias, fork --from-thread, adopt --mode fork)
        busy_state_dir = tmp / "state_busy_parent"
        busy_run_id = "20261201-busy-parent-001"
        _, live_ctime = processes.get_process_identity(os.getpid())
        with storage.state_lock(busy_state_dir):
            busy_run = {
                "run_id": busy_run_id,
                "kind": "spawn",
                "schema_kind": "exec",
                "agent_name": "busy-parent",
                "role": "worker",
                "turn": 1,
                "state": "running",
                "started_at": storage.now_iso(),
                "finished_at": None,
                "controller_pid": os.getpid(),
                "controller_ctime": live_ctime,
                "child_pid": None,
                "child_ctime": None,
                "cwd": str(repo),
                "effective_cwd": str(repo),
                "workspace_mode": "shared",
                "model": "gpt-6.2-sol",
                "effort": "low",
                "session_id": tid_active,
                "paths": {},
            }
            storage.atomic_write_json(busy_state_dir / "runs" / f"{busy_run_id}.json", busy_run)
            registry.reconcile_state_locked(busy_state_dir)

        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")):
            rc_b1, out_b1 = run_cli(
                ["--state-dir", str(busy_state_dir), "fork", "busy-parent", "--new-name", "child-alias", "--prompt", "go"],
            )
            rc_b2, out_b2 = run_cli(
                ["--state-dir", str(busy_state_dir), "fork", "--from-thread", tid_active, "--new-name", "child-from-thread", "--prompt", "go"],
            )
            rc_b3, out_b3 = run_cli(
                ["--state-dir", str(busy_state_dir), "adopt", "--thread", f"codex://threads/{tid_active}", "--name", "child-adopt-fork", "--mode", "fork", "--prompt", "go"],
            )
        jb1, jb2, jb3 = json.loads(out_b1), json.loads(out_b2), json.loads(out_b3)
        assert rc_b1 == rc_b2 == rc_b3 == 3, (rc_b1, rc_b2, rc_b3)
        assert jb1["error"] == jb2["error"] == jb3["error"] == "session_busy", (jb1, jb2, jb3)
        assert jb1["active_run_id"] == jb2["active_run_id"] == jb3["active_run_id"] == busy_run_id, (jb1, jb2, jb3)

        # 9) P3 regression: batch pre-validates adopt option combinations and prompt_file content BEFORE launching any job
        blank_prompt_file = tmp / "blank_prompt.txt"
        blank_prompt_file.write_text("   \n\t  \n", encoding="utf-8")
        missing_prompt_file = tmp / "does_not_exist_prompt.txt"
        valid_prompt_file = tmp / "valid_prompt.txt"
        valid_prompt_file.write_text("run unit tests\n", encoding="utf-8")

        # Positive control: readable non-empty prompt_file snapshots text into --prompt - (no TOCTOU re-read)
        cmd_pf_ok, p_pf_ok, lbl_pf_ok = batch._build_batch_child_cmd(
            {
                "action": "adopt",
                "thread": tid_active,
                "name": "ok-pf-adopt",
                "mode": "fork",
                "prompt_file": str(valid_prompt_file),
                "timeout": 0,
            },
            state_dir_override=str(state_dir),
        )
        assert lbl_pf_ok == "ok-pf-adopt" and "--prompt" in cmd_pf_ok and "--prompt-file" not in cmd_pf_ok, cmd_pf_ok
        assert p_pf_ok == "run unit tests\n" and "--timeout" in cmd_pf_ok and cmd_pf_ok[cmd_pf_ok.index("--timeout") + 1] == "0", cmd_pf_ok

        bad_adopt_cases = [
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-resume-wt", "mode": "resume", "worktree": True},
                "adopt_resume_disallows_worktree",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-resume-wtdir", "mode": "resume", "worktree_dir": str(custom_wt_dir)},
                "adopt_resume_disallows_worktree",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-mode", "mode": "teleport", "prompt": "hi"},
                "invalid adopt mode",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-oneshot-noprompt", "mode": "resume", "oneshot": True},
                "oneshot_requires_prompt",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-oneshot-wt", "mode": "fork", "oneshot": True, "worktree_dir": str(custom_wt_dir), "prompt": "hi"},
                "oneshot_disallows_worktree",
            ),
            (
                {"action": "adopt", "thread": "not-a-valid-uuid", "name": "bad-thread", "mode": "fork", "prompt": "hi"},
                "invalid_thread_ref",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-blank-pf-fork", "mode": "fork", "prompt_file": str(blank_prompt_file)},
                "adopt_fork_requires_prompt",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-blank-pf-oneshot", "mode": "resume", "oneshot": True, "prompt_file": str(blank_prompt_file)},
                "oneshot_requires_prompt",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-missing-pf", "mode": "fork", "prompt_file": str(missing_prompt_file)},
                "prompt_file not found",
            ),
            (
                {"action": "spawn", "name": "bad-blank-pf-spawn", "cwd": str(repo), "prompt_file": str(blank_prompt_file)},
                "empty or whitespace-only",
            ),
            # P2 regression: negative/non-integer timeout rejected upfront across all 5 batch actions
            (
                {"action": "spawn", "name": "bad-to-spawn", "cwd": str(repo), "timeout": -1, "prompt": "hi"},
                "timeout must be >= 0",
            ),
            (
                {"action": "send", "name": "bad-to-send", "timeout": -5, "prompt": "hi"},
                "timeout must be >= 0",
            ),
            (
                {"action": "fork", "from_thread": tid_active, "new_name": "bad-to-fork", "timeout": -1, "prompt": "hi"},
                "timeout must be >= 0",
            ),
            (
                {"action": "adopt", "thread": tid_active, "name": "bad-to-adopt", "mode": "fork", "timeout": -1, "prompt": "hi"},
                "timeout must be >= 0",
            ),
            (
                {"action": "review", "cwd": str(repo), "timeout": -1},
                "timeout must be >= 0",
            ),
            (
                {"action": "spawn", "name": "bad-bool-to", "cwd": str(repo), "timeout": True, "prompt": "hi"},
                "timeout must be an integer >= 0",
            ),
            (
                {"action": "spawn", "name": "bad-neg-dmc", "cwd": str(repo), "diff_max_chars": -1, "prompt": "hi"},
                "diff_max_chars must be >= 0",
            ),
        ]
        bad_adopt_cases.extend([
            ({"action": "send", "name": "--help", "prompt": "hi"}, "name"),
            ({"action": "review", "cwd": str(repo), "mode": "typo"}, "--mode"),
            ({"action": "spawn", "name": "bad-effort", "cwd": str(repo), "prompt": "hi", "effort": "typo"}, "--effort"),
        ])
        for bad_job, expected_substr in bad_adopt_cases:
            launched: list[int] = []

            def _should_not_launch(index, job, **kw):
                launched.append(index)
                raise AssertionError("batch must reject invalid job before launching any worker")

            spec = json.dumps(
                {
                    "jobs": [
                        {"action": "spawn", "name": "valid-first-job", "cwd": str(repo), "prompt": "should not start"},
                        bad_job,
                    ]
                }
            )
            with mock.patch.object(batch, "_run_batch_job", side_effect=_should_not_launch):
                rc_bad, out_bad = run_cli(
                    ["--state-dir", str(state_dir), "batch", "--spec", "-"],
                    stdin_text=spec,
                )
            jbad = json.loads(out_bad)
            assert rc_bad == 2 and jbad["error"] == "invalid_batch_job" and jbad["index"] == 1, jbad
            assert expected_substr in jbad["detail"], jbad
            assert launched == [], launched

        # 10) P3 regression: batch snapshots prompt_file during precheck and feeds stdin via --prompt - (immune to edit/delete while queued)
        toctou_pf = tmp / "toctou_queued_prompt.txt"
        toctou_pf.write_text("v1 verified snapshot\n", encoding="utf-8")
        captured_batch_calls: list[tuple[list[str], str | None]] = []

        def _fake_toctou_run(cmd, *, input=None, **kw):
            captured_batch_calls.append((list(cmd), input))
            if "job-first" in cmd and toctou_pf.exists():
                # Simulate prompt_file being edited and then removed while job-second is waiting in queue
                toctou_pf.write_text("v2 tampered prompt\n", encoding="utf-8")
                toctou_pf.unlink()
            name = cmd[cmd.index("--name") + 1] if "--name" in cmd else "unknown"
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f'RUN_ID=run-{name}\n{{"status":"done"}}\n', stderr=""
            )

        spec_toctou = json.dumps(
            {
                "jobs": [
                    {"action": "spawn", "name": "job-first", "cwd": str(repo), "prompt": "first job"},
                    {
                        "action": "adopt",
                        "thread": tid_active,
                        "name": "job-second",
                        "mode": "fork",
                        "prompt_file": str(toctou_pf),
                    },
                ]
            }
        )
        with mock.patch.object(subprocess, "run", side_effect=_fake_toctou_run):
            rc_tct, out_tct = run_cli(
                ["--state-dir", str(state_dir), "batch", "--spec", "-", "--max-parallel", "1"],
                stdin_text=spec_toctou,
            )
        assert rc_tct == 0, out_tct
        assert not toctou_pf.exists()
        assert len(captured_batch_calls) == 2
        second_cmd, second_stdin = captured_batch_calls[1]
        assert "--prompt" in second_cmd and "--prompt-file" not in second_cmd, second_cmd
        assert second_stdin == "v1 verified snapshot\n", repr(second_stdin)

    print("[PASS] T6: External Codex thread adoption (codex://threads URI, rollout discovery, mode=fork/resume, send, protected close, fork --from-thread, busy-parent guard, worktree-dir, batch precheck)")



def test_hardening_batch_budget_and_gc(tmp: pathlib.Path) -> None:
    root = tmp / "t7"
    state_dir = root / "state"
    repo = root / "repo"
    init_git_repo(repo)

    # 1) POSIX state_lock enforces mutual exclusion across separate file descriptors
    if os.name != "nt":
        state_dir.mkdir(parents=True, exist_ok=True)
        with storage.state_lock(state_dir, timeout_s=1.0):
            raised = False
            try:
                with storage.state_lock(state_dir, timeout_s=0.12):
                    pass
            except TimeoutError:
                raised = True
            assert raised, "POSIX state_lock must block concurrent acquisition"

    # 2) Windows resolve_codex_binary falls back from pwsh to powershell.exe
    fake_install = root / "codex_app"
    fake_codex = fake_install / "app" / "resources" / "codex.exe"
    fake_codex.parent.mkdir(parents=True, exist_ok=True)
    fake_codex.write_text("", encoding="utf-8")
    seen_ps_cmds: list[list[str]] = []

    def _fake_which(name: str):
        if name == "powershell.exe":
            return r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"
        return None

    def _fake_ps_run(cmd, **kw):
        seen_ps_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout=str(fake_install) + "\n", stderr="")

    native_path_cls = pathlib.PosixPath if os.name != "nt" else pathlib.WindowsPath
    with (
        mock.patch.dict(os.environ, {}, clear=False),
        mock.patch.object(codex, "Path", native_path_cls),
        mock.patch.object(os, "name", "nt"),
        mock.patch.object(shutil, "which", side_effect=_fake_which),
        mock.patch.object(subprocess, "run", side_effect=_fake_ps_run),
    ):
        os.environ.pop("CODEX_BIN", None)
        resolved = codex.resolve_codex_binary(root / "win_state")
    assert resolved == fake_codex, resolved
    assert len(seen_ps_cmds) == 1 and seen_ps_cmds[0][0].endswith("powershell.exe"), seen_ps_cmds

    # 3) [P1] POSIX terminate_process_tree kills a SIGTERM-ignoring descendant even if leader exits on SIGTERM
    if os.name != "nt":
        child_pid_file = root / "sigterm_ignoring_grandchild.pid"
        leader = subprocess.Popen(
            [
                sys.executable,
                "-c",
                (
                    "import pathlib, signal, subprocess, sys, time; "
                    "c = subprocess.Popen([sys.executable, '-c', "
                    "'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)']); "
                    f"pathlib.Path({str(child_pid_file)!r}).write_text(str(c.pid), encoding='utf-8'); "
                    "signal.signal(signal.SIGTERM, lambda s, f: sys.exit(0)); "
                    "time.sleep(60)"
                ),
            ],
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 5.0
            while not child_pid_file.is_file() and time.monotonic() < deadline:
                time.sleep(0.05)
            assert child_pid_file.is_file(), "grandchild pid file was not created"
            grandchild_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
            # Allow grandchild to register SIG_IGN before terminating the group
            time.sleep(0.15)
            assert processes.terminate_process_tree(leader.pid, None, owned_group=True) is True
            leader.wait(timeout=5)
            assert processes.is_process_confirmed_dead(grandchild_pid), (
                f"SIGTERM-ignoring grandchild pid {grandchild_pid} survived terminate_process_tree"
            )
            assert processes._is_posix_process_group_dead(leader.pid)
        finally:
            with contextlib.suppress(Exception):
                leader.kill()
                leader.wait(timeout=2)

        # A dead controller drops the release pipe; the unregistered executable must never run.
        gated_marker = root / "unregistered_turn_started"
        gated, gate_fd = execution._start_gated_posix_turn(
            [sys.executable, "-c", f"from pathlib import Path; Path({str(gated_marker)!r}).touch()"], {},
        )
        os.close(gate_fd)
        assert gated.wait(timeout=5) == 125 and not gated_marker.exists()

        # Reconcile still sees a live group after its leader has been reaped.
        survivor_token = "test-reconcile-group"
        departed = subprocess.Popen(
            [sys.executable, "-c", "import subprocess,sys; subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'])"],
            start_new_session=True, env={**os.environ, "CODEX_SUBAGENT_GROUP_TOKEN": survivor_token},
        )
        departed.wait(timeout=5)
        try:
            group_state = root / "retained_group"
            group_run_path = group_state / "runs" / "group-test.json"
            group_run = {
                "run_id": "group-test", "state": "termination_failed", "kind": "spawn",
                "agent_name": "group-test", "child_pid": departed.pid, "child_group_token": survivor_token,
            }
            storage.atomic_write_json(group_run_path, group_run)
            registry.reconcile_state_locked(group_state)
            assert storage.read_json_safe(group_run_path)["state"] == "termination_failed"
            assert registry._inspect_run_children({"child_pid": departed.pid})[0] == "dead"
            assert not processes.terminate_process_tree(departed.pid, group_token="different-run")
            assert not processes._is_posix_process_group_dead(departed.pid)
        finally:
            # This process group is owned by the test, even on hosts without Linux /proc.
            with contextlib.suppress(ProcessLookupError):
                os.killpg(departed.pid, signal.SIGKILL)

    # A controller that exits on terminate() gives no proof of worker cleanup.
    interrupted = mock.Mock(pid=1234)
    interrupted.poll.return_value = 1
    for journal in (None, {"controller_pid": 1234, "child_pid": None}):
        interrupted.communicate.side_effect = [
            subprocess.TimeoutExpired(["fake"], 1), ("RUN_ID=unverified\n", "")
        ]
        with mock.patch.object(subprocess, "Popen", return_value=interrupted), \
             mock.patch.object(batch, "read_json_safe", return_value=journal):
            stopped = batch._run_batch_job(
                0, {}, state_dir_override=str(state_dir), prepared=(["fake"], None, "demo"),
                deadline_monotonic=time.monotonic() + 1,
            )
        assert stopped["exit_code"] == 124 and stopped["cleanup_verified"] is False

    # A permission failure while classifying possible members must preserve the group lock.
    hidden_stat = mock.MagicMock()
    hidden_stat.read_bytes.side_effect = PermissionError()
    hidden = mock.MagicMock(name="proc_entry")
    hidden.name = "42"
    hidden.__truediv__.return_value = hidden_stat
    with mock.patch.object(os, "killpg", create=True), mock.patch.object(processes, "Path") as proc_root:
        proc_root.return_value.iterdir.return_value = [hidden]
        assert processes._posix_group_state(42) == ("unknown", False)

    # 4) batch --diff-budget-chars splits evenly across auto with_diff jobs, preserving explicit overrides
    captured_cmds: list[list[str]] = []

    def _fake_budget_run(cmd, *, input=None, **kw):
        captured_cmds.append(list(cmd))
        name = cmd[cmd.index("--name") + 1] if "--name" in cmd else "x"
        return subprocess.CompletedProcess(
            cmd, 0, stdout=f'RUN_ID=run-{name}\n{{"status":"done"}}\n', stderr=""
        )

    spec_budget = json.dumps(
        {
            "jobs": [
                {"action": "spawn", "name": "auto-a", "cwd": str(repo), "with_diff": True, "prompt": "p1"},
                {"action": "spawn", "name": "auto-b", "cwd": str(repo), "with_diff": True, "prompt": "p2"},
                {
                    "action": "spawn",
                    "name": "explicit-c",
                    "cwd": str(repo),
                    "with_diff": True,
                    "diff_max_chars": 9000,
                    "prompt": "p3",
                },
            ]
        }
    )
    with mock.patch.object(subprocess, "run", side_effect=_fake_budget_run):
        rc_b, out_b = run_cli(
            ["--state-dir", str(state_dir), "batch", "--spec", "-", "--diff-budget-chars", "5000"],
            stdin_text=spec_budget,
        )
    assert rc_b == 0, out_b
    jb = json.loads(out_b)
    assert jb["diff_budget_chars"] == 5000 and jb["per_job_diff_max_chars"] == 2500, jb
    by_name = {c[c.index("--name") + 1]: c for c in captured_cmds}
    assert by_name["auto-a"][by_name["auto-a"].index("--diff-max-chars") + 1] == "2500", by_name["auto-a"]
    assert by_name["auto-b"][by_name["auto-b"].index("--diff-max-chars") + 1] == "2500", by_name["auto-b"]
    assert by_name["explicit-c"][by_name["explicit-c"].index("--diff-max-chars") + 1] == "9000", by_name["explicit-c"]

    # 5) [P1] Real subprocess batch --timeout stops managed Codex process tree before returning 124
    if os.name != "nt":
        real_to_state = root / "real_batch_timeout_state"
        real_to_repo = root / "real_batch_timeout_repo"
        init_git_repo(real_to_repo)
        late_marker = real_to_repo / "late_write.txt"
        worker_pid_file = root / "batch_worker_grandchild.pid"
        grandchild_code = (
            "import pathlib, signal, time; "
            "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            f"time.sleep(6); pathlib.Path({str(late_marker)!r}).write_text('LEAKED', encoding='utf-8')"
        )
        spec_real_to = json.dumps(
            {
                "jobs": [
                    {
                        "action": "spawn",
                        "name": "real-slow-worker",
                        "cwd": str(real_to_repo),
                        "prompt": "hang until batch timeout",
                    }
                ]
            }
        )
        # Place executable fake codex script under tests/ so it still runs on systems with noexec /tmp.
        with tempfile.TemporaryDirectory(
            prefix=".codex_exec_test_", dir=str(pathlib.Path(__file__).resolve().parent)
        ) as exec_td:
            fake_codex_bin = pathlib.Path(exec_td) / "fake_slow_codex.py"
            fake_codex_bin.write_text(
                "#!/usr/bin/env python3\n"
                "import pathlib, subprocess, sys, time\n"
                f"c = subprocess.Popen([sys.executable, '-c', {grandchild_code!r}])\n"
                f"pathlib.Path({str(worker_pid_file)!r}).write_text(str(c.pid), encoding='utf-8')\n"
                "time.sleep(60)\n",
                encoding="utf-8",
            )
            fake_codex_bin.chmod(0o755)
            with mock.patch.dict(os.environ, {"CODEX_BIN": str(fake_codex_bin)}, clear=False):
                rc_to, out_to = run_cli(
                    ["--state-dir", str(real_to_state), "batch", "--spec", "-", "--timeout", "3"],
                    stdin_text=spec_real_to,
                )
        jto = json.loads(out_to)
        assert rc_to == 1 and jto["failed"] == 1, jto
        job_res = jto["results"][0]
        assert job_res["exit_code"] == 124, job_res
        assert job_res["cleanup_verified"] is True, job_res
        assert job_res.get("run_id"), job_res
        assert worker_pid_file.is_file(), "managed worker never started before the timeout"
        gc_pid = int(worker_pid_file.read_text(encoding="utf-8").strip())
        assert processes.is_process_confirmed_dead(gc_pid), f"managed descendant {gc_pid} survived batch --timeout"
        assert not late_marker.exists(), "managed Codex child wrote to workspace after batch --timeout returned 124!"

    # 6) [P2] gc --older-than-days rejects non-finite (nan/inf/-inf) and negative values BEFORE reading state
    nan_state = root / "gc_nan_state"
    nan_runs = nan_state / "runs"
    nan_runs.mkdir(parents=True, exist_ok=True)
    old_iso = "2026-01-01T00:00:00+00:00"
    recent_iso = storage.now_iso()
    for rid, ts in (("run-old-rev", old_iso), ("run-fresh-rev", recent_iso)):
        (nan_runs / f"{rid}.json").write_text(
            json.dumps(
                {
                    "run_id": rid,
                    "agent_name": "_reviews",
                    "kind": "review",
                    "state": "completed",
                    "started_at": ts,
                    "finished_at": ts,
                }
            ),
            encoding="utf-8",
        )
    for bad_days in ("nan", "inf", "-inf", "-1"):
        rc_bad, out_bad = run_cli(
            ["--state-dir", str(nan_state), "gc", f"--older-than-days={bad_days}"],
        )
        jbad = json.loads(out_bad)
        assert rc_bad == 2 and jbad["error"] == "invalid_older_than_days", (bad_days, jbad)
    assert (nan_runs / "run-old-rev.json").is_file()
    assert (nan_runs / "run-fresh-rev.json").is_file()
    assert not (nan_state / "registry.json").exists()

    # 7) [P2] gc --dry-run is strictly read-only (does not create registry.json or rewrite dead running runs)
    ro_state = root / "gc_ro_state"
    ro_runs = ro_state / "runs"
    ro_runs.mkdir(parents=True, exist_ok=True)
    (ro_runs / "run-dead-running.json").write_text(
        json.dumps(
            {
                "run_id": "run-dead-running",
                "agent_name": "orphan-agent",
                "kind": "spawn",
                "state": "running",
                "controller_pid": 999999,
                "started_at": old_iso,
            }
        ),
        encoding="utf-8",
    )
    (ro_runs / "run-old-review-ro.json").write_text(
        json.dumps(
            {
                "run_id": "run-old-review-ro",
                "agent_name": "_reviews",
                "kind": "review",
                "state": "completed",
                "started_at": old_iso,
                "finished_at": old_iso,
            }
        ),
        encoding="utf-8",
    )

    def _snapshot_tree(base: pathlib.Path) -> dict[str, bytes]:
        return {
            p.relative_to(base).as_posix(): p.read_bytes()
            for p in sorted(base.rglob("*"))
            if p.is_file()
        }

    before_ro = _snapshot_tree(ro_state)
    rc_ro, out_ro = run_cli(
        ["--state-dir", str(ro_state), "gc", "--older-than-days", "14", "--include-logs", "--dry-run"],
    )
    jro = json.loads(out_ro)
    after_ro = _snapshot_tree(ro_state)
    assert rc_ro == 0 and jro["dry_run"] is True, jro
    assert jro["archived_runs"] == ["run-old-review-ro"], jro
    assert jro["skipped_non_terminal"] == 1, jro
    assert before_ro == after_ro, f"gc --dry-run mutated state! before={list(before_ro)} after={list(after_ro)}"

    # 8) [P2] gc --include-logs archives real logs/_reviews/<run_id>/* and logs/<alias>/turn-* paths,
    #    and remains cleanly retryable after partial log-move failure
    gc_state = root / "gc_state"
    runs_dir = gc_state / "runs"
    logs_dir = gc_state / "logs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    (gc_state / "registry.json").write_text(
        json.dumps(
            {
                "version": 1,
                "sessions": {
                    "archived-agent": {
                        "name": "archived-agent",
                        "archived": True,
                        "archived_at": old_iso,
                    },
                    "active-agent": {"name": "active-agent", "archived": False},
                    "stuck-agent": {"name": "stuck-agent", "archived": False},
                },
            }
        ),
        encoding="utf-8",
    )
    # Real nested log layout matching cmd_spawn (logs/<alias>/turn-001.*) & cmd_review (logs/_reviews/<run_id>/*)
    ag_log_dir = logs_dir / "archived-agent"
    ag_log_dir.mkdir(parents=True, exist_ok=True)
    ag_ev = ag_log_dir / "turn-001.events.jsonl"
    ag_err = ag_log_dir / "turn-001.stderr.log"
    ag_ev.write_text("{}\n", encoding="utf-8")
    ag_err.write_text("err\n", encoding="utf-8")

    rev_log_dir = logs_dir / "_reviews" / "run-old-review"
    rev_log_dir.mkdir(parents=True, exist_ok=True)
    rev_ev = rev_log_dir / "events.jsonl"
    rev_ev.write_text("{}\n", encoding="utf-8")

    fixtures = [
        (
            "run-old-archived",
            "archived-agent",
            "completed",
            old_iso,
            {"events": str(ag_ev), "stderr": str(ag_err)},
        ),
        (
            "run-old-review",
            "_reviews",
            "completed",
            old_iso,
            {"events": str(rev_ev)},
        ),
        ("run-recent-archived", "archived-agent", "completed", recent_iso, {}),
        ("run-old-active", "active-agent", "completed", old_iso, {}),
        ("run-old-stuck", "stuck-agent", "close_needs_recovery", old_iso, {}),
    ]
    for rid, ag, st, ts, paths_map in fixtures:
        (runs_dir / f"{rid}.json").write_text(
            json.dumps(
                {
                    "run_id": rid,
                    "agent_name": ag,
                    "kind": "review" if ag == "_reviews" else "spawn",
                    "state": st,
                    "started_at": ts,
                    "finished_at": ts,
                    "paths": paths_map,
                }
            ),
            encoding="utf-8",
        )

    # Simulate partial failure while moving turn-001.stderr.log; run journal must stay for retry!
    orig_move = gc._gc_move
    fail_once = {"triggered": False}

    def _flaky_move(src_p, dst_p, root_p):
        if not fail_once["triggered"] and str(src_p).endswith("turn-001.stderr.log"):
            fail_once["triggered"] = True
            raise OSError("simulated locked log file")
        return orig_move(src_p, dst_p, root_p)

    with mock.patch.object(gc, "_gc_move", side_effect=_flaky_move):
        rc_part, out_part = run_cli(
            ["--state-dir", str(gc_state), "gc", "--older-than-days", "14", "--include-logs"],
        )
    jpart = json.loads(out_part)
    assert rc_part == 1, jpart
    assert len(jpart["failed_runs"]) == 1 and jpart["failed_runs"][0]["run_id"] == "run-old-archived", jpart
    assert (runs_dir / "run-old-archived.json").is_file(), "run journal must remain intact for retry"
    assert (logs_dir / "_archive" / "archived-agent" / "turn-001.events.jsonl").is_file()
    assert ag_err.is_file()
    assert (runs_dir / "archive" / "run-old-review.json").is_file()
    assert (logs_dir / "_archive" / "_reviews" / "run-old-review" / "events.jsonl").is_file()

    # Retry succeeds and finishes archiving the remaining log + run journal
    rc_retry, out_retry = run_cli(
        ["--state-dir", str(gc_state), "gc", "--older-than-days", "14", "--include-logs"],
    )
    jretry = json.loads(out_retry)
    assert rc_retry == 0 and jretry["archived_runs"] == ["run-old-archived"], jretry
    assert jretry["archived_log_count"] == 1, jretry
    assert jretry["skipped_active_session"] == 1, jretry
    assert jretry["skipped_non_terminal"] == 1, jretry
    assert jretry["skipped_recent"] == 1, jretry
    assert not (runs_dir / "run-old-archived.json").exists()
    assert (runs_dir / "archive" / "run-old-archived.json").is_file()
    assert (logs_dir / "_archive" / "archived-agent" / "turn-001.stderr.log").is_file()
    assert (runs_dir / "run-old-active.json").is_file()
    assert (runs_dir / "run-old-stuck.json").is_file()
    assert (runs_dir / "run-recent-archived.json").is_file()

    # An already archived journal must still locate logs written from a different cwd.
    # The previous archive layout can coexist with a real agent named "archive".
    real_alias = logs_dir / "archive"
    real_alias.mkdir(exist_ok=True)
    old_layout = real_alias / "previous-agent" / "turn-001.events.jsonl"
    old_layout.parent.mkdir()
    old_layout.write_text("historical", encoding="utf-8")
    leftover = real_alias / "turn-003.events.jsonl"
    leftover.write_text("current", encoding="utf-8")
    live_journal = runs_dir / "run-backfill.json"
    old_journal = runs_dir / "archive" / live_journal.name
    live_journal.write_text(json.dumps({
        "run_id": "run-backfill", "agent_name": "archive", "kind": "spawn", "state": "completed",
        "finished_at": old_iso, "paths": {"events": ".old-state/logs/archive/turn-003.events.jsonl"},
    }), encoding="utf-8")
    (runs_dir / "run-close-archive.json").write_text(json.dumps({
        "run_id": "run-close-archive", "agent_name": "archive", "kind": "close", "state": "completed",
        "finished_at": old_iso,
    }), encoding="utf-8")
    old_journal.write_text('{"run_id":"prior-record"}', encoding="utf-8")
    rc_conflict, result = run_cli(["--state-dir", str(gc_state), "gc", "--include-logs"])
    assert rc_conflict == 1 and "archive_journal_conflict" in result
    assert leftover.is_file() and live_journal.is_file()
    assert json.loads(old_journal.read_text())["run_id"] == "prior-record"
    old_journal.unlink()
    rc_journal_only, result = run_cli(["--state-dir", str(gc_state), "gc"])
    assert rc_journal_only == 0 and "run-backfill" in json.loads(result)["archived_runs"]
    assert old_journal.is_file() and leftover.is_file()
    dst = logs_dir / "_archive" / "archive" / leftover.name
    dst.parent.mkdir()
    dst.write_text("existing", encoding="utf-8")
    gc_args = ["--state-dir", str(gc_state), "gc", "--include-logs"]
    rc_collision, result = run_cli(gc_args)
    assert rc_collision == 1 and json.loads(result)["failed_runs"][0]["run_id"] == "run-backfill"
    assert dst.read_text() == "existing" and leftover.read_text() == "current"
    dst.unlink()
    rc_backfill, result = run_cli(gc_args)
    assert rc_backfill == 0 and json.loads(result)["archived_runs"] == []
    assert dst.read_text() == "current" and old_layout.read_text() == "historical"
    assert old_journal.is_file() and not leftover.exists()


    # 9) [P2] batch --timeout preserves RUN_ID from TimeoutExpired.output even if post-terminate communicate() is empty
    part_state = root / "batch_partial_out_state"
    (part_state / "runs").mkdir(parents=True, exist_ok=True)
    (part_state / "runs" / "run-partial-123.json").write_text(
        json.dumps(
            {
                "run_id": "run-partial-123",
                "agent_name": "partial-worker",
                "controller_pid": 424242,
                "child_pid": 424243,
                "child_cleanup_verified": True,
                "state": "failed",
            }
        ),
        encoding="utf-8",
    )

    class _FakePartialTimeoutProc:
        pid = 424242
        returncode = -15

        def __init__(self, replies) -> None:
            self._replies = iter(replies)

        def communicate(self, input=None, timeout=None):
            reply = next(self._replies)
            if isinstance(reply, subprocess.TimeoutExpired):
                raise reply
            return reply

        def terminate(self) -> None:
            pass

        def kill(self) -> None:
            pass

        def poll(self):
            return self.returncode

    spec_partial = json.dumps(
        {"jobs": [{"action": "spawn", "name": "partial-worker", "cwd": str(repo), "prompt": "p"}]}
    )
    prefix = "RUN_ID=run-partial-123\n"
    full = prefix + '{"ok": true}\n'
    first_timeout = subprocess.TimeoutExpired(["codex_agent.py"], 1, output=prefix.encode(), stderr=b"initial stderr\n")
    second_timeout = subprocess.TimeoutExpired(["codex_agent.py"], 6, output=prefix.encode())
    final_timeout = subprocess.TimeoutExpired(["codex_agent.py"], 3, output=full.encode())
    for replies, expected_result, expected_stderr in (
        ([first_timeout, ("", "")], None, "initial stderr"),
        ([first_timeout, (full, "initial stderr\nfinal stderr\n")], {"ok": True}, "initial stderr\nfinal stderr"),
        ([first_timeout, second_timeout, final_timeout], {"ok": True}, "initial stderr"),
    ):
        with mock.patch.object(subprocess, "Popen", return_value=_FakePartialTimeoutProc(replies)):
            rc_po, out_po = run_cli(
                ["--state-dir", str(part_state), "batch", "--spec", "-", "--timeout", "1"],
                stdin_text=spec_partial,
            )
        jpo = json.loads(out_po)
        assert rc_po == 1 and jpo["failed"] == 1, jpo
        res_po = jpo["results"][0]
        assert res_po["exit_code"] == 124 and res_po["run_id"] == "run-partial-123", res_po
        assert res_po["cleanup_verified"] is True and res_po["result"] == expected_result, res_po
        assert res_po["stderr"] == expected_stderr, res_po

    # 10) [P2] gc --include-logs succeeds when state_dir is reached through a symlinked ancestor
    #     (e.g. macOS /var -> /private/var), while still skipping symlinks placed inside logs/
    if os.name != "nt":
        real_parent = root / "real_gc_parent"
        link_parent = root / "link_gc_parent"
        sym_state_real = real_parent / "state"
        (sym_state_real / "runs").mkdir(parents=True, exist_ok=True)
        (sym_state_real / "logs" / "sym-agent").mkdir(parents=True, exist_ok=True)
        os.symlink(real_parent, link_parent)
        sym_state = link_parent / "state"

        (sym_state / "registry.json").write_text(
            json.dumps(
                {
                    "version": 1,
                    "sessions": {"sym-agent": {"name": "sym-agent", "archived": True, "archived_at": old_iso}},
                }
            ),
            encoding="utf-8",
        )
        sym_ev = sym_state / "logs" / "sym-agent" / "turn-001.events.jsonl"
        sym_ev.write_text("{}\n", encoding="utf-8")
        outside_file = root / "outside_secret.txt"
        outside_file.write_text("keep", encoding="utf-8")
        internal_link = sym_state / "logs" / "sym-agent" / "turn-001.stderr.log"
        os.symlink(outside_file, internal_link)
        inside_target = sym_ev.parent / "keep.txt"
        inside_target.write_text("keep", encoding="utf-8")
        inside_link = sym_ev.parent / "turn-001.report.json"
        os.symlink(inside_target, inside_link)

        (sym_state / "runs" / "run-sym-1.json").write_text(
            json.dumps(
                {
                    "run_id": "run-sym-1",
                    "agent_name": "sym-agent",
                    "kind": "spawn",
                    "state": "completed",
                    "started_at": old_iso,
                    "finished_at": old_iso,
                    "paths": {"events": str(sym_ev), "stderr": str(internal_link), "report": str(inside_link)},
                }
            ),
            encoding="utf-8",
        )
        for state_spelling in (sym_state, sym_state_real):
            rc_preview, preview = run_cli(
                ["--state-dir", str(state_spelling), "gc", "--include-logs", "--dry-run"],
            )
            assert rc_preview == 0 and json.loads(preview)["archived_logs"] == ["sym-agent/turn-001.events.jsonl"]
        rc_sym, out_sym = run_cli(
            ["--state-dir", str(sym_state_real), "gc", "--older-than-days", "14", "--include-logs"],
        )
        jsym = json.loads(out_sym)
        assert rc_sym == 0 and jsym["archived_runs"] == ["run-sym-1"], jsym
        assert jsym["archived_logs"] == ["sym-agent/turn-001.events.jsonl"], jsym
        assert (sym_state / "runs" / "archive" / "run-sym-1.json").is_file()
        assert (sym_state / "logs" / "_archive" / "sym-agent" / "turn-001.events.jsonl").is_file()
        assert outside_file.is_file() and internal_link.is_symlink()
        assert inside_target.is_file() and inside_link.is_symlink()

        for linked_name in ("runs", "logs"):
            state = root / f"gc-linked-{linked_name}"
            state.mkdir()
            (state / linked_name).symlink_to(sym_state_real / linked_name, target_is_directory=True)
            for extra in (["--dry-run"], []):
                rc, output = run_cli(["--state-dir", str(state), "gc", "--include-logs", *extra])
                assert rc == 1 and json.loads(output)["error"] == "linked_gc_directory", output

    print("[PASS] T7: Cross-platform state_lock, PowerShell fallback, POSIX pgid+SIGTERM-ignoring cleanup, real batch --timeout, and read-only/retryable gc archival")


def test_script_batch_entrypoint(tmp: pathlib.Path) -> None:
    """Run the public script and its batch child from outside the plugin checkout."""
    thread_id = "01a20000-0000-7000-8000-000000000042"
    job = {
        "action": "adopt",
        "name": "entrypoint-test",
        "mode": "resume",
        "thread": thread_id,
        "cwd": str(tmp),
        "skip_rollout_check": True,
    }
    isolated = subprocess.run(
        [sys.executable, "-I", str(CA_PATH), "--help"],
        cwd=tmp, capture_output=True, text=True, timeout=30,
    )
    assert isolated.returncode == 0, isolated.stderr
    cp = subprocess.run(
        [sys.executable, str(CA_PATH), "--state-dir", str(tmp / "entrypoint-state"), "batch", "--spec", "-"],
        cwd=tmp,
        env={**os.environ, "CODEX_HOME": str(tmp / "entrypoint-home"), "PYTHONPATH": "", "PYTHONSAFEPATH": "1"},
        input=json.dumps({"jobs": [job]}),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    assert cp.returncode == 0, (cp.stdout, cp.stderr)
    result = json.loads(cp.stdout)["results"][0]["result"]
    assert result["registered_only"] and result["session_id"] == thread_id, result
    print("[PASS] Script entrypoint and batch child run outside the checkout")


def test_close_worktree_recovery(tmp: pathlib.Path) -> None:
    def prepare(name: str) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path]:
        repo = tmp / name / "repo"
        state = repo.parent / "state"
        wt = repo.parent / "managed"
        init_git_repo(repo)
        (repo / "tracked.txt").write_text("original\n", encoding="utf-8")
        git(repo, "add", "tracked.txt")
        git(repo, "commit", "-m", "base")
        with mock.patch.object(codex, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
             mock.patch.object(execution, "execute_codex_turn", side_effect=_make_fake_turn()):
            rc, output = run_cli(["--state-dir", str(state), "spawn", "--name", name, "--cwd", str(repo),
                                  "--worktree-dir", str(wt), "--prompt", "test"])
        assert rc == 0, output
        return repo, state, wt

    for name, replace_original in (("restore", False), ("reuse", True)):
        repo, state, original = prepare(name)
        close_args = ["--state-dir", str(state), "close", name, "--remove-worktree"]
        real_popen = subprocess.Popen
        removal_targets = []

        def fail_after_move(command, *args, **kwargs):
            if isinstance(command, list) and command[:3] == ["git", "worktree", "remove"]:
                staged = pathlib.Path(command[-1])
                assert staged != original and not original.exists()
                assert (staged / "tracked.txt").read_text(encoding="utf-8") == "original\n"
                removal_targets.append(staged)
                if replace_original:
                    git(repo, "worktree", "add", "--detach", str(original), "HEAD")
                    (original / "foreign.txt").write_text("must survive", encoding="utf-8")
                # Fail this real Git child after the real move and unlock have finished.
                command = [*command, "--invalid-test-option"]
            return real_popen(command, *args, **kwargs)

        with mock.patch.object(subprocess, "Popen", side_effect=fail_after_move):
            rc, output = run_cli(close_args)
        assert rc == 1 and json.loads(output)["error"] == "worktree_remove_failed", output
        assert len(removal_targets) == 1, removal_targets
        staged, = removal_targets
        journals = [json.loads(p.read_text(encoding="utf-8")) for p in (state / "runs").glob("*.json")]
        failed, = [j for j in journals if j["kind"] == "close"]
        assert failed["tracked_children"] == [] and failed["worktree_remove_attempted"], failed
        assert failed["worktree_intact"] and failed["worktree_relocked"], failed
        owned = staged if replace_original else original
        gitdir = pathlib.Path(git(owned, "rev-parse", "--absolute-git-dir").strip())
        assert (gitdir / "locked").is_file()
        if replace_original:
            assert failed["state"] == "close_needs_recovery" and not failed["rollback_complete"], failed
            assert pathlib.Path(failed["staged_worktree_path"]) == staged and staged.is_dir()
            assert (original / "foreign.txt").read_text(encoding="utf-8") == "must survive"
        else:
            assert failed["state"] == "failed" and failed["rollback_complete"], failed
            assert failed["worktree_restored"] and failed["staged_worktree_path"] is None
            assert not staged.exists() and (original / "tracked.txt").read_text(encoding="utf-8") == "original\n"

        # A fresh invocation must remove only the owned tree, even when its old path is occupied.
        rc, output = run_cli(close_args)
        assert rc == 0, output
        reg = json.loads((state / "registry.json").read_text(encoding="utf-8"))
        assert reg["sessions"][name]["archived"] and not staged.exists() and not gitdir.exists(), reg
        if replace_original:
            assert (original / "foreign.txt").read_text(encoding="utf-8") == "must survive"
            assert pathlib.Path(git(original, "rev-parse", "--show-toplevel").strip()).samefile(original)
            assert git(original, "status", "--porcelain").strip() == "?? foreign.txt"
        else:
            assert not original.exists()

    repo, state, original = prepare("committed")
    cp = subprocess.run(
        [sys.executable, str(CA_PATH), "--state-dir", str(state), "close", "committed", "--remove-worktree"],
        cwd=repo, capture_output=True, text=True, timeout=45,
        env={**os.environ, "CODEX_AGENT_TEST_CRASH_AFTER_CLOSE_COMPLETE_WRITE": "1"},
    )
    assert cp.returncode == 98, (cp.returncode, cp.stdout, cp.stderr)
    close_id = next(line.split("=", 1)[1] for line in cp.stdout.splitlines() if line.startswith("CLOSE_RUN_ID="))
    journal = state / "runs" / (close_id + ".json")
    committed = journal.read_bytes()
    assert json.loads(committed)["state"] == "completed" and not original.exists()
    reg = json.loads((state / "registry.json").read_text(encoding="utf-8"))
    assert not reg["sessions"]["committed"]["archived"]
    rc, output = run_cli(["--state-dir", str(state), "inspect", "committed"])
    assert rc == 0 and json.loads(output)["session"]["archived"], output
    assert journal.read_bytes() == committed
    print("[PASS] Close restores failed removal, protects a replacement worktree, and reconciles a committed close after interruption")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="codex_subagent_tests_") as td:
        tmp = pathlib.Path(td)
        test_oneshot_guardrails(tmp)
        test_oneshot_and_with_diff(tmp)
        test_git_update_module(tmp)
        test_batch_unified_return(tmp)
        test_compact_gate_pre_invocation(tmp)
        test_compact_gate_transition()
        test_compact_gate_default_and_breaker(tmp)
        test_compact_gate_isolation_and_diagnostics(tmp)
        test_adopt_external_thread(tmp)
        test_hardening_batch_budget_and_gc(tmp)
        test_script_batch_entrypoint(tmp)
        test_close_worktree_recovery(tmp)
    print("\nALL TESTS PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
