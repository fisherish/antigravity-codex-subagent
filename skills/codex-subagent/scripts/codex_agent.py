#!/usr/bin/env python3
"""Command-line entry point for the Codex subagent controller."""

import sys
from pathlib import Path

# Isolated and safe-path interpreters omit the script directory from sys.path.
scripts_dir = str(Path(__file__).resolve().parent)
if sys.path[:1] != [scripts_dir]:
    sys.path.insert(0, scripts_dir)

from codex_subagent.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
