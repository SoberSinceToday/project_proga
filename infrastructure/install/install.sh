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
for command in docker caddy systemctl python3 git curl useradd flock; do
  command -v "$command" >/dev/null || { echo "Missing prerequisite: $command" >&2; exit 69; }
done
docker compose version >/dev/null
docker info >/dev/null
source_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
install -d -m 0755 /opt/ukassa /etc/ukassa
install -d -m 0700 /var/lib/ukassa /var/lib/ukassa/executor /var/lib/ukassa/repos
# Serialize installs before changing persistent files or managed services.
exec 9>/etc/ukassa/install.lock
flock -x 9
platform_pending=
caddy_pending=
cleanup() {
  if [[ -n $platform_pending ]]; then rm -f -- "$platform_pending"; fi
  if [[ -n $caddy_pending ]]; then rm -f -- "$caddy_pending"; fi
}
trap cleanup EXIT

# Install only the production packages needed by the control services.
if [[ $source_root != /opt/ukassa ]]; then
  for package in orchestrator infrastructure operations cabinet; do
    cp -a -- "$source_root/$package" /opt/ukassa/
  done
fi
(umask 022; python3 -m venv /opt/ukassa/.venv
 /opt/ukassa/.venv/bin/pip install --disable-pip-version-check -r /opt/ukassa/cabinet/requirements.txt)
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
  platform_pending=$(mktemp /etc/ukassa/.platform.env.XXXXXX)
  cat > "$platform_pending" <<EOF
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
  mv -- "$platform_pending" /etc/ukassa/platform.env
  platform_pending=
fi

# Keep the encryption key in the cabinet service's own root-readable environment file.
cd /opt/ukassa
installer=(/opt/ukassa/.venv/bin/python -B -m infrastructure.install_config /etc/ukassa/platform.env)
"${installer[@]}" cabinet-key /etc/ukassa/cabinet.env
read -r cabinet cabinet_port < <("${installer[@]}" address)

# Use the existing Caddy systemd service and preserve the platform config after the first install.
install -d -m 0755 /etc/caddy
if [[ ! -e /etc/ukassa/caddy-managed ]]; then
  if [[ -f /etc/caddy/Caddyfile ]]; then
    cp -n -- /etc/caddy/Caddyfile /etc/ukassa/Caddyfile.before
  fi
  caddy_pending=$(mktemp /etc/caddy/.ukassa-caddy.XXXXXX)
  "${installer[@]}" caddy > "$caddy_pending"
  caddy validate --config "$caddy_pending" --adapter caddyfile
  chmod 0644 "$caddy_pending"
  mv -- "$caddy_pending" /etc/caddy/Caddyfile
  caddy_pending=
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
# The cabinet has no Docker privileges and does not share the agent's service identity.
if ! id -u ukassa-cabinet >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin ukassa-cabinet
fi
install -d -m 0755 /etc/systemd/system/ukassa-control@cabinet.service.d /etc/systemd/system/ukassa-control@infrastructure.service.d
install -m 0644 /opt/ukassa/infrastructure/install/cabinet-systemd.conf /etc/systemd/system/ukassa-control@cabinet.service.d/10-cabinet.conf
install -m 0644 /opt/ukassa/infrastructure/install/infrastructure-systemd.conf /etc/systemd/system/ukassa-control@infrastructure.service.d/10-caddy.conf
systemctl daemon-reload
systemctl enable --now docker caddy ukassa-stack.service
docker compose --project-directory /opt/ukassa/infrastructure/install --env-file /etc/ukassa/platform.env up -d --wait
systemctl enable ukassa-control@infrastructure ukassa-control@operations ukassa-control@orchestrator ukassa-control@cabinet
ready() {
  curl --fail --silent --show-error --retry 12 --retry-all-errors --retry-delay 2 \
    --connect-timeout 4 --max-time 8 "http://127.0.0.1:$1/health" >/dev/null
}
# Rebuild the managed routes from persisted releases before opening the cabinet service.
systemctl restart ukassa-control@infrastructure
ready 8091
systemctl restart ukassa-control@operations ukassa-control@cabinet ukassa-control@orchestrator
for port in "$cabinet_port" 8090 8092; do ready "$port"; done
curl --fail --silent --show-error --connect-timeout 4 --max-time 8 "http://127.0.0.1:$cabinet_port/" >/dev/null
systemctl enable --now ukassa-backup.timer
printf 'Cabinet URL: https://%s\n' "$cabinet"
if curl --fail --silent --connect-timeout 5 --max-time 10 "https://$cabinet/__ukassa_health" >/dev/null; then
  status=$(curl --silent --show-error --connect-timeout 5 --max-time 10 -o /dev/null -w '%{http_code}' "https://$cabinet/internal/context")
  if [[ $status != 404 ]]; then
    printf 'Cabinet private routes must return HTTP 404 through the public host.\n' >&2
    exit 1
  fi
else
  printf 'Cabinet HTTPS is not ready. Confirm DNS and certificate issuance.\n' >&2
fi
