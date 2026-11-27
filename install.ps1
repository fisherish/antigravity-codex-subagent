param(
    [string]$RepoUrl = "https://github.com/fisherish/antigravity-codex-subagent.git",
    [string]$InstallDir = (Join-Path $env:USERPROFILE ".gemini\config\plugins\codex-subagent")
)

$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
    throw "git is required on PATH."
}
if (-not (Get-Command python -ErrorAction SilentlyContinue)) {
    throw "python (3.10+) is required on PATH."
}

$parentDir = Split-Path -Parent $InstallDir
if (-not (Test-Path $parentDir)) {
    New-Item -ItemType Directory -Path $parentDir -Force | Out-Null
}

if (Test-Path (Join-Path $InstallDir ".git")) {
    Write-Host "[codex-subagent] Existing Git install detected at $InstallDir — checking updates..."
    python (Join-Path $InstallDir "skills\codex-subagent\scripts\codex_agent.py") update
} elseif (Test-Path $InstallDir) {
    throw "Target directory '$InstallDir' already exists and is not a Git repository. Back it up or remove it first."
} else {
    Write-Host "[codex-subagent] Cloning $RepoUrl -> $InstallDir ..."
    git clone $RepoUrl $InstallDir
}

Write-Host "[codex-subagent] Verifying controller..."
python (Join-Path $InstallDir "skills\codex-subagent\scripts\codex_agent.py") list
Write-Host "[codex-subagent] Ready! Antigravity will load the plugin automatically."
