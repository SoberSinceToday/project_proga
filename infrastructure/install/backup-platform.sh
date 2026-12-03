#!/usr/bin/env bash
# Back up control-state PostgreSQL and validate the archive before publishing it.
set -euo pipefail
umask 077
root=/var/lib/ukassa/backups
mkdir -p "$root"
cd /opt/ukassa/infrastructure/install
timestamp=$(date -u +%Y%m%dT%H%M%SZ)
partial="$root/control-$timestamp.partial"
trap 'rm -f -- "$partial"' EXIT
compose=(docker compose --env-file /etc/ukassa/platform.env)
"${compose[@]}" exec -T db pg_dump -U control -Fc control > "$partial"
"${compose[@]}" exec -T db pg_restore --list < "$partial" > /dev/null
mv -- "$partial" "$root/control-$timestamp.dump"
