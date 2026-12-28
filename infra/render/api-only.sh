#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $(id -u) == 0 ]]; then
  install -d -m 750 -o node -g node /data
  exec gosu node "$0" "$@"
fi

if [[ "${1:-}" != "serve" ]]; then
  pnpm --filter @rakazo/api db:deploy
  exec env -u DATABASE_MIGRATION_URL bash "$0" serve
fi

pnpm --filter @rakazo/api exec node dist/cli/bootstrap-owner.js

unset OWNER_PASSWORD

export SIGNUPS_ENABLED=false
export CONTENT_ENCRYPTION="${CONTENT_ENCRYPTION:-on}"
export TRUSTED_PROXIES="${TRUSTED_PROXIES:-127.0.0.1}"
export CLIENT_IP_HEADER="${CLIENT_IP_HEADER:-true-client-ip}"
export SANDBOX_PROVIDER="${SANDBOX_PROVIDER:-}"

exec pnpm --filter @rakazo/api start
