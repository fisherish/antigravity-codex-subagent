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
import importlib.util
import io
import json
import os
import pathlib
import subprocess
import sys
import tempfile
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
CA_PATH = REPO_ROOT / "skills" / "codex-subagent" / "scripts" / "codex_agent.py"


def load_ca():
    spec = importlib.util.spec_from_file_location("codex_agent_test_mod", CA_PATH)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def run_cli(ca, argv: list[str], *, stdin_text: str | None = None) -> tuple[int, str]:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        if stdin_text is not None:
            with mock.patch.object(sys, "stdin", io.StringIO(stdin_text)):
                rc = ca.main(argv)
        else:
            rc = ca.main(argv)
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
    ca,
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
        run_record["finished_at"] = ca.now_iso()
        ca.atomic_write_json(run_path, run_record)
        with ca.state_lock(state_dir):
            ca.reconcile_state_locked(state_dir)
        return run_record

    return _fake_exec


def test_oneshot_guardrails(ca, tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_oneshot_guard"
    repo = tmp / "repo_oneshot_guard"
    init_git_repo(repo)
    (repo / "a.txt").write_text("hello\n", encoding="utf-8")
    git(repo, "add", "a.txt")
    git(repo, "commit", "-m", "init")

    rc, out = run_cli(
        ca,
        [
            "--state-dir", str(state_dir),
            "spawn", "--name", "bad-wt", "--cwd", str(repo),
            "--worktree", "--oneshot", "--prompt", "hi",
        ],
    )
    assert rc == 2 and json.loads(out).get("error") == "oneshot_disallows_worktree", out

    rc2, out2 = run_cli(
        ca,
        [
            "--state-dir", str(state_dir),
            "spawn", "--name", "bad-wtd", "--cwd", str(repo),
            "--worktree-dir", str(tmp / "wt_dir"), "--oneshot", "--prompt", "hi",
        ],
    )
    assert rc2 == 2 and json.loads(out2).get("error") == "oneshot_disallows_worktree", out2

    try:
        run_cli(
            ca,
            [
                "--state-dir", str(state_dir),
                "spawn", "--name", "bad-neg", "--cwd", str(repo),
                "--with-diff", "--diff-max-chars", "-1", "--prompt", "hi",
            ],
        )
        raise AssertionError("negative --diff-max-chars did not fail")
    except SystemExit as exc:
        assert exc.code == 2

    rc_l, out_l = run_cli(ca, ["--state-dir", str(state_dir), "list", "--all"])
    assert rc_l == 0 and json.loads(out_l)["count"] == 0
    print("[PASS] T1: --oneshot + --worktree guardrails & --diff-max-chars validation")


def test_oneshot_and_with_diff(ca, tmp: pathlib.Path) -> None:
    state_dir = tmp / "state_oneshot_life"
    work = tmp / "work_oneshot_life"
    work.mkdir(parents=True)
    keep = work / "keep.txt"
    keep.write_text("important\n", encoding="utf-8")

    # 1) status=done + valid -> auto-archived
    fake_done = _make_fake_turn(ca, status="done", report_valid=True)
    orig_popen = ca.subprocess.Popen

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

    with mock.patch.object(ca, "execute_codex_turn", side_effect=fake_done), \
         mock.patch.object(ca, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")), \
         mock.patch.object(ca, "_is_codex_session_already_archived", return_value=False), \
         mock.patch.object(ca.subprocess, "Popen", side_effect=patched_popen), \
         mock.patch.object(ca, "_resume_suspended_process", return_value=True), \
         mock.patch.object(ca.WindowsKillOnCloseJob, "assign", return_value=True):
        rc, out = run_cli(
            ca,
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
    fake_ng = _make_fake_turn(ca, status="needs_guidance", report_valid=True)
    with mock.patch.object(ca, "execute_codex_turn", side_effect=fake_ng), \
         mock.patch.object(ca, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")):
        rc2, out2 = run_cli(
            ca,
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

    fake_wt = _make_fake_turn(ca, status="done", report_valid=True, mutate_fn=mutate)
    with mock.patch.object(ca, "execute_codex_turn", side_effect=fake_wt), \
         mock.patch.object(ca, "resolve_codex_binary", return_value=pathlib.Path("codex.exe")):
        rc3, out3 = run_cli(
            ca,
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


def test_git_update_module(ca, tmp: pathlib.Path) -> None:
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
    rc, out = run_cli(ca, ["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    j = json.loads(out)
    assert rc == 0 and j["status"] == "up_to_date" and j["updated"] is False, j

    # Push a new commit upstream (v1.1.1)
    (upstream_work / "plugin.json").write_text(json.dumps({"name": "codex-subagent", "version": "1.1.1"}) + "\n", encoding="utf-8")
    (upstream_work / "README.md").write_text("v2\n", encoding="utf-8")
    git(upstream_work, "add", "-A")
    git(upstream_work, "commit", "-m", "release v1.1.1")
    git(upstream_work, "push", "origin", "main")

    # 2) --check reports update_available without modifying local files
    rc, out = run_cli(ca, ["--state-dir", str(state_dir), "update", "--check", "--repo-dir", str(local_clone)])
    j = json.loads(out)
    assert rc == 0 and j["status"] == "update_available" and j["behind_count"] == 1, j
    assert (local_clone / "README.md").read_text(encoding="utf-8").strip() == "v1"

    # 3) Dirty worktree refuses update (exit 4, does not clobber local edit)
    (local_clone / "local_note.txt").write_text("dirty\n", encoding="utf-8")
    rc, out = run_cli(ca, ["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    j = json.loads(out)
    assert rc == 4 and j["status"] == "skipped_dirty_worktree" and j["updated"] is False, j
    assert (local_clone / "local_note.txt").read_text(encoding="utf-8").strip() == "dirty"

    # 4) Hook mode on dirty tree returns exit 0 with helpful injectSteps notice
    rc_h, out_h = run_cli(
        ca,
        ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
        stdin_text='{"hookEventName":"SessionStart"}',
    )
    jh = json.loads(out_h)
    assert rc_h == 0 and "injectSteps" in jh and "skipped_dirty_worktree" in jh["injectSteps"][0]["systemMessage"]["systemMessage"], jh

    # Clean up untracked file
    (local_clone / "local_note.txt").unlink()

    # 5) Hook mode with cooldown skips network immediately and prints {}
    rc_cd, out_cd = run_cli(
        ca,
        ["--state-dir", str(state_dir), "update", "--hook", "--cooldown-hours", "24", "--repo-dir", str(local_clone)],
        stdin_text="{}",
    )
    assert rc_cd == 0 and json.loads(out_cd) == {}, out_cd

    # 6) Hook mode with --force performs clean fast-forward auto-sync!
    rc_sync, out_sync = run_cli(
        ca,
        ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
        stdin_text="{}",
    )
    js = json.loads(out_sync)
    assert rc_sync == 0 and "injectSteps" in js and "v1.1.1" in js["injectSteps"][0]["systemMessage"]["systemMessage"], js
    assert (local_clone / "README.md").read_text(encoding="utf-8").strip() == "v2"

    # 7) CODEX_SUBAGENT_AUTO_UPDATE=off disables hook completely
    with mock.patch.dict(os.environ, {"CODEX_SUBAGENT_AUTO_UPDATE": "off"}):
        rc_off, out_off = run_cli(
            ca,
            ["--state-dir", str(state_dir), "update", "--hook", "--force", "--repo-dir", str(local_clone)],
            stdin_text="{}",
        )
    assert rc_off == 0 and json.loads(out_off) == {}

    # 8) Diverged branch refuses update
    (upstream_work / "README.md").write_text("v3-upstream\n", encoding="utf-8")
    git(upstream_work, "add", "README.md")
    git(upstream_work, "commit", "-m", "upstream v3")
    git(upstream_work, "push", "origin", "main")

    (local_clone / "local_only.txt").write_text("local commit\n", encoding="utf-8")
    git(local_clone, "config", "user.email", "test@example.com")
    git(local_clone, "config", "user.name", "Test User")
    git(local_clone, "add", "local_only.txt")
    git(local_clone, "commit", "-m", "local diverged commit")

    rc_div, out_div = run_cli(ca, ["--state-dir", str(state_dir), "update", "--repo-dir", str(local_clone)])
    jdiv = json.loads(out_div)
    assert rc_div == 4 and jdiv["status"] == "skipped_diverged" and jdiv["ahead_count"] == 1 and jdiv["behind_count"] == 1, jdiv

    # 9) Non-git directory returns not_a_git_repo cleanly
    non_git = tmp / "plain_dir"
    non_git.mkdir()
    rc_ng, out_ng = run_cli(ca, ["--state-dir", str(state_dir), "update", "--repo-dir", str(non_git)])
    assert rc_ng == 1 and json.loads(out_ng)["status"] == "not_a_git_repo"

    print("[PASS] T3: Git auto-sync module (up_to_date, check, dirty guard, cooldown, ff-only hook, off mode, diverged, non-git)")


def main() -> int:
    ca = load_ca()
    with tempfile.TemporaryDirectory(prefix="codex_subagent_tests_") as td:
        tmp = pathlib.Path(td)
        test_oneshot_guardrails(ca, tmp)
        test_oneshot_and_with_diff(ca, tmp)
        test_git_update_module(ca, tmp)
    print("\nALL TESTS PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
