"""List and inspect managed sessions."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .registry import reconcile_state_locked
from .storage import get_state_dir, read_json_safe, state_lock


def cmd_list(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)

    rows = []
    for name, sess in sorted(reg["sessions"].items()):
        if not args.all and sess.get("archived"):
            continue
        rows.append(
            {
                "name": name,
                "role": sess.get("role"),
                "status": sess.get("status"),
                "active_run_id": sess.get("active_run_id"),
                "last_run_id": sess.get("last_run_id"),
                "turns": sess.get("turns"),
                "model": sess.get("model"),
                "effort": sess.get("effort"),
                "tokens": sess.get("total_tokens"),
                "session_id": sess.get("session_id"),
                "effective_cwd": sess.get("effective_cwd"),
                "updated_at": sess.get("updated_at"),
            }
        )
    print(json.dumps({"count": len(rows), "agents": rows}, ensure_ascii=False, indent=2))
    return 0


def cmd_inspect(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)

    if args.run_id:
        run_path = state_dir / "runs" / f"{args.run_id}.json"
        run = read_json_safe(run_path)
        if not run:
            print(json.dumps({"error": f"run_id not found: {args.run_id}"}, ensure_ascii=False))
            return 2
        if args.stderr_tail and run.get("paths", {}).get("stderr"):
            sp = Path(run["paths"]["stderr"])
            if sp.exists():
                lines = sp.read_text(encoding="utf-8", errors="replace").splitlines()
                run["stderr_tail"] = lines[-args.stderr_tail :]
        print(json.dumps(run, ensure_ascii=False, indent=2))
        return 0

    if not args.name:
        print(json.dumps({"error": "provide agent name or --run-id"}, ensure_ascii=False))
        return 2

    sess = reg["sessions"].get(args.name)
    if not sess:
        print(json.dumps({"error": f"agent not found: {args.name}"}, ensure_ascii=False))
        return 2

    agent_runs = []
    for rp in sorted((state_dir / "runs").glob("*.json")):
        r = read_json_safe(rp)
        if isinstance(r, dict) and r.get("agent_name") == args.name:
            agent_runs.append(r)
    agent_runs.sort(key=lambda r: (int(r.get("turn") or 0), str(r.get("started_at") or "")))

    if args.turn is not None:
        matched = [r for r in agent_runs if int(r.get("turn") or 0) == args.turn]
        if not matched:
            print(json.dumps({"error": f"turn {args.turn} not found for {args.name}"}, ensure_ascii=False))
            return 2
        print(json.dumps(matched[-1], ensure_ascii=False, indent=2))
        return 0

    out = {
        "session": sess,
        "runs": [
            {
                "run_id": r["run_id"],
                "kind": r.get("kind"),
                "turn": r.get("turn"),
                "state": r.get("state"),
                "exit_code": r.get("exit_code"),
                "report_valid": r.get("report_valid"),
                "tokens_used": r.get("tokens_used"),
                "error_reason": r.get("error_reason"),
                "started_at": r.get("started_at"),
                "finished_at": r.get("finished_at"),
            }
            for r in agent_runs
        ],
        "latest_run": agent_runs[-1] if agent_runs else None,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0
