#!/usr/bin/env bash
set -euo pipefail

REPO_URL="${1:-https://github.com/fisherish/antigravity-codex-subagent.git}"
INSTALL_DIR="${2:-$HOME/.gemini/config/plugins/codex-subagent}"

command -v git >/dev/null 2>&1 || { echo "Error: git is required on PATH." >&2; exit 1; }
PYTHON_BIN="$(command -v python3 || command -v python || true)"
[ -n "$PYTHON_BIN" ] || { echo "Error: python3 (3.10+) is required on PATH." >&2; exit 1; }

mkdir -p "$(dirname "$INSTALL_DIR")"

if [ -d "$INSTALL_DIR/.git" ]; then
  echo "[codex-subagent] Existing Git install detected at $INSTALL_DIR — syncing updates..."
  "$PYTHON_BIN" "$INSTALL_DIR/skills/codex-subagent/scripts/codex_agent.py" update
elif [ -e "$INSTALL_DIR" ]; then
  echo "Error: Target directory '$INSTALL_DIR' already exists and is not a Git repo. Back it up or remove it first." >&2
  exit 1
else
  echo "[codex-subagent] Cloning $REPO_URL -> $INSTALL_DIR ..."
  git clone "$REPO_URL" "$INSTALL_DIR"
fi

echo "[codex-subagent] Verifying controller..."
"$PYTHON_BIN" "$INSTALL_DIR/skills/codex-subagent/scripts/codex_agent.py" list
echo "[codex-subagent] Ready! Antigravity will load the plugin automatically."
