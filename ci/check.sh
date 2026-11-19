#!/usr/bin/env bash
# Local CI check script: runs ruff lint and pytest on the host or inside Docker.
#
# Usage:
#   ci/check.sh           lint + fast tests on the host
#   ci/check.sh --slow    also run the slow stress lane (tests marked "slow")
#   ci/check.sh --docker  run the same checks inside the container
set -euo pipefail
cd "$(dirname "$0")/.."

# Use the project venv when present, on Windows or Linux.
PY=python
if [ -z "${VIRTUAL_ENV:-}" ]; then
  for p in .venv/Scripts/python .venv/bin/python; do
    if [ -x "$p" ]; then PY="$p"; break; fi
  done
fi

case "${1:-}" in
  --docker)
    docker compose run --rm tests
    exit $?
    ;;
  --slow)
    SELECTED=""
    ;;
  "")
    SELECTED="-m"
    EXTRA="not slow"
    ;;
  *)
    echo "unknown option: $1" >&2
    exit 2
    ;;
esac

"$PY" -m ruff check .
if [ -n "${SELECTED:-}" ]; then
  "$PY" -m pytest tests -q "$SELECTED" "$EXTRA"
else
  "$PY" -m pytest tests -q
fi
