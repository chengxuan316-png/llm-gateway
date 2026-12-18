#!/bin/sh
# Create a private file without overwriting an existing installation.
set -eu
cd "$(dirname "$0")"
umask 077
if [ -e .env ]; then
  echo "Keeping existing .env"
  exit 0
fi
tmp=$(mktemp ./.env.new.XXXXXX)
trap 'rm -f "$tmp"' EXIT
while IFS= read -r line; do
  case "$line" in
    MYSQL_PASSWORD=|MYSQL_ROOT_PASSWORD=|GRAFANA_ADMIN_PASSWORD=|GATEWAY_ADMIN_TOKEN=)
      value=$(openssl rand -hex 32)
      printf '%s%s\n' "$line" "$value" ;;
    *) printf '%s\n' "$line" ;;
  esac
done < .env.example > "$tmp"
ln "$tmp" .env
echo "Created private .env"
