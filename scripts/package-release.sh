#!/usr/bin/env bash
# Build per-platform release bundles. The app is stdlib-only Python, so
# every bundle carries the same code; what differs is the launcher /
# service integration for that platform and runner type.
set -euo pipefail
VERSION="${1:?version, e.g. 18.0.0}"
cd "$(dirname "$0")/.."
rm -rf dist && mkdir -p dist
COMMON="app.py mcp_server.py index.html i18n.js lang config.example.env README.md README.fa.md LICENSE"

bundle() {  # name, launcher-file, launcher-content
  local name="$1" launcher="$2" content="$3"
  local dir="dist/self-runner-manager-${VERSION}-${name}"
  mkdir -p "$dir"
  cp -r $COMMON "$dir/"
  printf '%s\n' "$content" > "$dir/$launcher"
  case "$name" in
    linux-*) cp -r systemd install.sh scripts "$dir/" ;;
  esac
  (cd dist && tar czf "self-runner-manager-${VERSION}-${name}.tar.gz" \
      "self-runner-manager-${VERSION}-${name}")
  rm -rf "$dir"
  echo "built $name"
}

LINUX_LAUNCHER='#!/bin/sh
# Linux: systemd socket activation (scale-to-zero) — see install.sh
exec sudo ./install.sh'
MAC_LAUNCHER='#!/bin/sh
# macOS runner: run directly or via launchd (plist in README).
# Set RUNNER_REPO, RUNNER_DIR, RUNNER_DIAG_DIR for your runner first.
export RUNNER_IDLE_EXIT=0 RUNNER_PORT="${RUNNER_PORT:-8080}"
exec python3 "$(dirname "$0")/app.py"'
WIN_LAUNCHER='@echo off
rem Windows runner: set RUNNER_REPO, RUNNER_DIR, RUNNER_DIAG_DIR, then run.
rem For a service, wrap with NSSM: nssm install SelfRunnerManager python app.py
set RUNNER_IDLE_EXIT=0
if "%RUNNER_PORT%"=="" set RUNNER_PORT=8080
python "%~dp0app.py"'

bundle linux-amd64  run.sh  "$LINUX_LAUNCHER"
bundle linux-arm64  run.sh  "$LINUX_LAUNCHER"
bundle macos-arm64  run.sh  "$MAC_LAUNCHER"
bundle macos-x64    run.sh  "$MAC_LAUNCHER"
bundle windows-x64  run.bat "$WIN_LAUNCHER"
(cd dist && sha256sum *.tar.gz > SHA256SUMS.txt && ls -la)
