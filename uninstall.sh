#!/usr/bin/env bash
set -euo pipefail

BIN="${HOME}/.local/bin/openclaw-job"
SHARE_DIR="${HOME}/.local/share/openclaw-persistent-executor"
PLIST="${HOME}/Library/LaunchAgents/com.openclaw.job-executor.plist"

launchctl unload "${PLIST}" >/dev/null 2>&1 || true

rm -f "${PLIST}"
rm -f "${BIN}"
rm -rf "${SHARE_DIR}"

echo "OK: uninstalled (data left in ~/.openclaw/job-queue unless you remove it)"

