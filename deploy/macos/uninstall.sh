#!/bin/bash
#
# Remove the Mac CPU Worker LaunchAgents, the menu-bar launcher, the token file
# and this Worker's runtime state.  The venv, logs and Hugging Face cache stay
# unless --purge is given.
set -euo pipefail

INSTALL_DIR="${STT_HUB_MAC_INSTALL_DIR:-$HOME/stt-hub-mac-worker}"
APP_DIR="${STT_HUB_MAC_APP_DIR:-$HOME/Applications}"
WORKER_ID="${STT_HUB_MAC_WORKER_ID:-mac-cpu}"
PURGE=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --install-dir) INSTALL_DIR="$2"; shift 2 ;;
        --app-dir) APP_DIR="$2"; shift 2 ;;
        --worker-id) WORKER_ID="$2"; shift 2 ;;
        --purge) PURGE=1; shift ;;
        -h|--help)
            echo "Usage: $0 [--install-dir PATH] [--app-dir PATH] [--worker-id ID] [--purge]"
            exit 0
            ;;
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
done

WORKER_LABEL="com.stt-hub.worker.$WORKER_ID"
TRAY_LABEL="com.stt-hub.worker.tray.$WORKER_ID"
UID_NOW="$(id -u)"

for label in "$WORKER_LABEL" "$TRAY_LABEL"; do
    launchctl bootout "gui/$UID_NOW/$label" 2>/dev/null || true
    rm -f "$HOME/Library/LaunchAgents/$label.plist"
    echo "removed $label"
done

rm -rf "$APP_DIR/stt-hub Tray.app"

# Stop a process started outside launchd, but only one from this install dir.
pkill -f "$INSTALL_DIR/venv/bin/python -m stt_hub.worker" 2>/dev/null || true

# The token must not survive an uninstall.  Runtime state follows it.
rm -f "$INSTALL_DIR/worker.env"
STATE_DIR="$HOME/.local/state/stt-hub"
rm -f "$STATE_DIR/$WORKER_ID".json \
      "$STATE_DIR/$WORKER_ID".lock \
      "$STATE_DIR/$WORKER_ID".lock.pid \
      "$STATE_DIR/$WORKER_ID".sock \
      "$STATE_DIR/$WORKER_ID".gate.json \
      "$STATE_DIR/$WORKER_ID".asleep \
      "$STATE_DIR/$WORKER_ID".paused \
      "$STATE_DIR/$WORKER_ID".tray.lock \
      "$STATE_DIR/$WORKER_ID".tray.log

if [[ $PURGE -eq 1 ]]; then
    rm -rf "$INSTALL_DIR"
    echo "purged $INSTALL_DIR (model caches under $HOME/.cache/huggingface were kept)"
else
    echo "kept $INSTALL_DIR (venv/logs); re-run with --purge to remove it"
fi
