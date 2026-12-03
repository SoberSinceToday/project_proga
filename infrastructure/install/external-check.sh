#!/usr/bin/env bash
# Run from an external monitoring host. A nonzero exit signals host or HTTPS loss.
set -euo pipefail
if [[ $# -ne 1 || ! $1 =~ ^https://[a-zA-Z0-9.-]+(/health|/__ukassa_health)?$ ]]; then
  exit 64
fi
exec curl --fail --silent --show-error --connect-timeout 4 --max-time 8 --proto '=https' "$1" -o /dev/null
