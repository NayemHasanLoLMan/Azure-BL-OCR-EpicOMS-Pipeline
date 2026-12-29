#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
UNIT_NAME="azure-bl-ocr.service"
UNIT_SOURCE="$PROJECT_ROOT/scripts/$UNIT_NAME"
UNIT_DIR="$HOME/.config/systemd/user"
UNIT_DEST="$UNIT_DIR/$UNIT_NAME"

case "${1:-}" in
  install)
    if [[ ! -x "$PROJECT_ROOT/.venv/bin/python" ]]; then
      echo "Missing project virtual environment; run scripts/deploy_ubuntu.sh first." >&2
      exit 1
    fi
    mkdir -p "$UNIT_DIR"
    chmod 600 "$PROJECT_ROOT/.env"
    install -m 644 "$UNIT_SOURCE" "$UNIT_DEST"
    systemctl --user daemon-reload
    systemctl --user enable --now "$UNIT_NAME"
    ;;
  uninstall)
    systemctl --user disable --now "$UNIT_NAME" || true
    rm -f "$UNIT_DEST"
    systemctl --user daemon-reload
    ;;
  start|stop|restart|status)
    systemctl --user "$1" "$UNIT_NAME"
    ;;
  logs)
    journalctl --user -u "$UNIT_NAME" -f
    ;;
  *)
    echo "Usage: $0 {install|uninstall|start|stop|restart|status|logs}" >&2
    exit 2
    ;;
esac
