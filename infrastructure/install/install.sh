#!/usr/bin/env bash
# Install on a dedicated Linux host. Existing state and host registration are durable.
set -euo pipefail
umask 077

# Require explicit public domains and validate all values interpolated into configuration.
if [[ $(uname -s) != Linux || $EUID -ne 0 || $# -ne 2 ]]; then
  echo "Usage: sudo bash infrastructure/install/install.sh CABINET_HOST APPS_DOMAIN" >&2
  exit 64
fi
for domain in "$@"; do
  if [[ ! $domain =~ ^[a-zA-Z0-9]([a-zA-Z0-9.-]*[a-zA-Z0-9])?$ || $domain == *..* ]]; then
    echo "Invalid DNS name: $domain" >&2
    exit 64
  fi
done
for command in docker caddy systemctl python3 git curl useradd; do
  command -v "$command" >/dev/null || { echo "Missing prerequisite: $command" >&2; exit 69; }
done
docker compose version >/dev/null
docker info >/dev/null
source_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
install -d -m 0755 /opt/ukassa /etc/ukassa
install -d -m 0700 /var/lib/ukassa /var/lib/ukassa/executor /var/lib/ukassa/repos

# Install only the production packages needed by the control services.
if [[ $source_root != /opt/ukassa ]]; then
  for package in orchestrator infrastructure operations; do
    cp -a -- "$source_root/$package" /opt/ukassa/
  done
fi
(umask 022; python3 -m venv /opt/ukassa/.venv
 /opt/ukassa/.venv/bin/pip install --disable-pip-version-check -r /opt/ukassa/operations/requirements.txt)
chmod 0755 /opt/ukassa/infrastructure/install/*.sh
if [[ ! -f /etc/ukassa/projects.json ]]; then
  printf '[]\n' > /etc/ukassa/projects.json
fi

# Keep the original credentials and volume configuration on repeat installation.
if [[ ! -f /etc/ukassa/platform.env ]]; then
  db=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
  peer=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
  gateway=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
  alerts=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
  grafana=$(python3 -c 'import secrets; print(secrets.token_hex(20))')
  cat > /etc/ukassa/platform.env <<EOF
CONTROL_DB_PASSWORD=$db
CONTROL_DATABASE_URL=postgresql+psycopg://control:$db@127.0.0.1:55432/control
ORCHESTRATOR_DATABASE_URL=postgresql+psycopg://control:$db@127.0.0.1:55432/control
ORCHESTRATOR_GATEWAY_TOKEN=$gateway
ORCHESTRATOR_PEER_TOKEN=$peer
OPERATIONS_ALERT_TOKEN=$alerts
GRAFANA_PASSWORD=$grafana
CABINET_HOST=$1
CABINET_UPSTREAM_PORT=8080
INFRA_APPS_DOMAIN=$2
INFRA_PROJECTS_FILE=/etc/ukassa/projects.json
INFRA_DATA_DIRECTORY=/var/lib/ukassa/executor
INFRA_WORKSPACE_ROOT=/var/lib/ukassa/repos
INFRA_CADDY_CONFIG=/etc/caddy/Caddyfile
ORCHESTRATOR_URL=http://127.0.0.1:8090
ORCHESTRATOR_EXECUTOR_URL=http://127.0.0.1:8091
ORCHESTRATOR_MONITORING_URL=http://127.0.0.1:8092
ORCHESTRATOR_CABINET_URL=http://127.0.0.1:8080/internal
OPERATIONS_OTLP_URL=http://127.0.0.1:4318
OPERATIONS_GRAFANA_URL=http://127.0.0.1:3000
EOF
fi

# Use the existing Caddy systemd service and preserve the platform config after the first install.
install -d -m 0755 /etc/caddy
if [[ ! -e /etc/ukassa/caddy-managed ]]; then
  if [[ -f /etc/caddy/Caddyfile ]]; then
    cp -n -- /etc/caddy/Caddyfile /etc/ukassa/Caddyfile.before
  fi
  printf '{\n    admin 127.0.0.1:2019\n}\n%s {\n    handle /__ukassa_health {\n        rewrite * /health\n        reverse_proxy 127.0.0.1:8092\n    }\n    handle {\n        reverse_proxy 127.0.0.1:8080\n    }\n}\n' "$1" > /etc/caddy/Caddyfile
  chmod 0644 /etc/caddy/Caddyfile
  touch /etc/ukassa/caddy-managed
fi
for unit in ukassa-stack.service ukassa-control@.service ukassa-backup.service ukassa-backup.timer; do
  install -m 0644 "/opt/ukassa/infrastructure/install/$unit" "/etc/systemd/system/$unit"
done
# Model and scheduling processes have no Docker group membership.
if ! id -u ukassa-agent >/dev/null 2>&1; then
  useradd --system --create-home --home-dir /var/lib/ukassa-agent --shell /usr/sbin/nologin ukassa-agent
fi
for unit in orchestrator operations; do
  install -d -m 0755 "/etc/systemd/system/ukassa-control@$unit.service.d"
  printf '[Service]\nUser=ukassa-agent\nNoNewPrivileges=yes\n' > "/etc/systemd/system/ukassa-control@$unit.service.d/10-user.conf"
done
systemctl daemon-reload
systemctl enable --now docker caddy ukassa-stack.service
docker compose --project-directory /opt/ukassa/infrastructure/install --env-file /etc/ukassa/platform.env up -d --wait
systemctl enable --now ukassa-control@infrastructure ukassa-control@operations ukassa-control@orchestrator ukassa-backup.timer
systemctl restart ukassa-control@infrastructure ukassa-control@operations ukassa-control@orchestrator
for port in 8090 8091 8092; do
  curl --fail --silent --show-error --retry 12 --retry-all-errors --retry-delay 2 "http://127.0.0.1:$port/health" >/dev/null
done
cabinet=$(sed -n 's/^CABINET_HOST=//p' /etc/ukassa/platform.env)
printf 'Cabinet URL: https://%s\n' "$cabinet"
if ! curl --fail --silent --connect-timeout 5 --max-time 10 "https://$cabinet" >/dev/null; then
  printf 'Cabinet HTTPS is not ready. Confirm DNS, certificate issuance, and the cabinet upstream.\n' >&2
fi
