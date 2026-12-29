#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON_BIN:-$(command -v python3)}"

if [[ ! -f "$PROJECT_ROOT/.env" ]]; then
  echo "Missing $PROJECT_ROOT/.env" >&2
  exit 1
fi

if [[ ! -x "$PROJECT_ROOT/.venv/bin/python" ]] || ! "$PROJECT_ROOT/.venv/bin/python" -m pip --version >/dev/null 2>&1; then
  "$PYTHON_BIN" -m venv --clear "$PROJECT_ROOT/.venv"
fi

"$PROJECT_ROOT/.venv/bin/python" -m pip install --upgrade pip
"$PROJECT_ROOT/.venv/bin/python" -m pip install -r "$PROJECT_ROOT/requirements.txt"
"$PROJECT_ROOT/.venv/bin/python" -m playwright install firefox

chmod 600 "$PROJECT_ROOT/.env"
chmod 755 "$PROJECT_ROOT/scripts/service_ubuntu.sh"
"$PROJECT_ROOT/scripts/service_ubuntu.sh" install
