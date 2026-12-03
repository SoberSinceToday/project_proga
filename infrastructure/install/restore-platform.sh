#!/usr/bin/env bash
# Verify a platform archive in a new database, keeping production untouched.
set -euo pipefail
umask 077
if [[ $# -ne 1 || ! $1 =~ ^control-[0-9]{8}T[0-9]{6}Z\.dump$ ]]; then
  echo "Usage: sudo restore-platform.sh control-YYYYMMDDTHHMMSSZ.dump" >&2
  exit 64
fi
archive="/var/lib/ukassa/backups/$1"
test -f "$archive"
cd /opt/ukassa/infrastructure/install
compose=(docker compose --env-file /etc/ukassa/platform.env)
destination="verified_$(date -u +%Y%m%d%H%M%S)_$RANDOM"
"${compose[@]}" exec -T db createdb -U control "$destination"
"${compose[@]}" exec -T db pg_restore --exit-on-error -U control -d "$destination" < "$archive"
"${compose[@]}" exec -T db psql -U control -d "$destination" -v ON_ERROR_STOP=1 -c 'SELECT 1' >/dev/null
printf 'Verified database: %s\n' "$destination"
