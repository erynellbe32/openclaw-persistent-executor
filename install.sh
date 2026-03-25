#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

BIN_DIR="${HOME}/.local/bin"
SHARE_DIR="${HOME}/.local/share/openclaw-persistent-executor"
LA_DIR="${HOME}/Library/LaunchAgents"

LOG_ROOT="${OPENCLAW_JOB_QUEUE_ROOT:-${HOME}/.openclaw/job-queue}"

mkdir -p "${BIN_DIR}" "${SHARE_DIR}" "${LA_DIR}" "${LOG_ROOT}"

cp -f "${REPO_DIR}/openclaw-jobs.py" "${SHARE_DIR}/openclaw-jobs.py"

cat > "${BIN_DIR}/openclaw-job" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exec python3 "${HOME}/.local/share/openclaw-persistent-executor/openclaw-jobs.py" "$@"
EOF
chmod +x "${BIN_DIR}/openclaw-job"

PLIST_DST="${LA_DIR}/com.openclaw.job-executor.plist"
SCRIPT_PATH="${SHARE_DIR}/openclaw-jobs.py"

sed \
  -e "s|__SCRIPT_PATH__|${SCRIPT_PATH}|g" \
  -e "s|__LOG_ROOT__|${LOG_ROOT}|g" \
  "${REPO_DIR}/launchd/com.openclaw.job-executor.plist.in" > "${PLIST_DST}"

launchctl unload "${PLIST_DST}" >/dev/null 2>&1 || true
launchctl load "${PLIST_DST}"
launchctl kickstart -k "gui/$(id -u)/com.openclaw.job-executor" >/dev/null 2>&1 || true

echo "OK: installed"
echo "- openclaw-job: ${BIN_DIR}/openclaw-job"
echo "- executor script: ${SCRIPT_PATH}"
echo "- launchd: ${PLIST_DST}"
echo "- logs: ${LOG_ROOT}/launchd.out and launchd.err"

