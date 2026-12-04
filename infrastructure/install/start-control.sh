#!/usr/bin/env bash
# Resolve only shipped control processes and bind private APIs to loopback.
set -euo pipefail
case "$1" in
  infrastructure) entry=infrastructure.service:application; port=8091 ;;
  operations) entry=operations.api:application; port=8092 ;;
  orchestrator) entry=orchestrator.api:application; port=8090 ;;
  cabinet) entry=cabinet.api:application; port=${CABINET_UPSTREAM_PORT:-8080} ;;
  *) exit 64 ;;
esac
exec /opt/ukassa/.venv/bin/uvicorn "$entry" --factory --host 127.0.0.1 --port "$port"
