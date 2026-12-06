#!/usr/bin/env bash
# Fill tmpfs secret dirs from AWS Secrets Manager (secrets named jarvis/<name>).
# Runs at boot (jarvis-secrets.service) using the EC2 instance role - no keys on disk.
#   infra files: owned by uid 999 (postgres & rabbitmq containers)
#   app files:   owned by uid 10001 (jarvis app containers)
set -euo pipefail
umask 077

REGION="${AWS_REGION:?set AWS_REGION}"
BASE=/run/jarvis-secrets
INFRA_UID=999
APP_UID=10001

INFRA=(pg_superuser_password pg_owner_password pg_app_password rabbitmq_admin.conf
       cloudflared_credentials.json)
APP=(pg_owner_password pg_app_password rabbit_admin_password rabbit_webhook_password
     rabbit_scheduler_password rabbit_worker_password rabbit_agent_password
     gcal_channel_hmac_key google_oauth_client.json google_refresh_token anthropic_api_key)

mountpoint -q "$BASE" || mount -t tmpfs -o size=4m,mode=0711 tmpfs "$BASE"
install -d -m 0700 -o "$INFRA_UID" -g "$INFRA_UID" "$BASE/infra"
install -d -m 0700 -o "$APP_UID" -g "$APP_UID" "$BASE/app"

fetch() {  # $1=name $2=dir $3=uid
  local name="$1" dest="$2/$1" tmp
  [[ "$name" =~ ^[a-z0-9_]+(\.json|\.conf)?$ ]] || { echo "bad secret name: $name" >&2; exit 1; }
  tmp="$(mktemp "$2/.tmp.XXXXXX")"
  aws secretsmanager get-secret-value --region "$REGION" --secret-id "jarvis/$name" \
    --query SecretString --output text > "$tmp"
  chown "$3:$3" "$tmp"; chmod 0400 "$tmp"; mv -f "$tmp" "$dest"
}

for n in "${INFRA[@]}"; do fetch "$n" "$BASE/infra" "$INFRA_UID"; done
for n in "${APP[@]}";   do fetch "$n" "$BASE/app"   "$APP_UID";   done
echo "secrets materialised under $BASE"
