#!/usr/bin/env bash
# Repo-switch cache cleanup for the rotating Geneva runner.
# Policy (owner): when a repo's work finishes and the next repo comes,
# clean the previous repo's caches once — they are why the 19GB disk
# fills. Keep toolchains. No daily prune timers.
#
# Usage: runner-repo-switch-clean.sh <prev-repo-name> [--yes]
#   dry-run by default: prints exactly what would be removed and sizes.
#   --yes applies. Refuses while a Runner.Worker is active unless
#   FORCE=1 (never clean caches under a running job).
set -euo pipefail
PREV="${1:?prev repo name, e.g. leadgen-crm-platform}"
APPLY="${2:-}"
HOME_DIR="${RUNNER_HOME:-/home/github-runner}"

if pgrep -f "Runner.Worker" >/dev/null && [ "${FORCE:-}" != "1" ]; then
  echo "REFUSED: a job is running (Runner.Worker active). Queue the switch instead." >&2
  exit 2
fi

# Previous-repo caches + always-safe items. Toolchains are never touched.
TARGETS=(
  "$HOME_DIR/.cache/trivy"
  "$HOME_DIR/.cache/${PREV%%-*}-cargo-target"
  "$HOME_DIR/.cache/${PREV%%-*}-npm"
  "$HOME_DIR/actions-runner/_work/$PREV"
  "$HOME_DIR/actions-runner-light/_work/$PREV"
)
total=0
for t in "${TARGETS[@]}"; do
  if [ -e "$t" ]; then
    sz=$(du -sb "$t" 2>/dev/null | cut -f1 || echo 0)
    total=$((total + sz))
    echo "$([ "$APPLY" = "--yes" ] && echo REMOVE || echo WOULD-REMOVE) $t $((sz/1024/1024))MB"
    [ "$APPLY" = "--yes" ] && rm -rf -- "$t"
  fi
done
if [ "$APPLY" = "--yes" ]; then
  apt-get clean >/dev/null 2>&1 || true
  journalctl --vacuum-size=50M >/dev/null 2>&1 || true
  docker image prune -f >/dev/null 2>&1 || true   # dangling only, never volumes
fi
echo "reclaimable: $((total/1024/1024))MB (plus apt/journal/docker-dangling)"
df -h / | tail -1
