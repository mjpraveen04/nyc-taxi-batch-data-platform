#!/usr/bin/env bash
# Create .env from .env.example, replacing placeholders with fresh random secrets.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -f .env ]]; then
  echo ".env already exists – delete it first if you really want new secrets." >&2
  exit 1
fi

tmp=$(mktemp)
while IFS= read -r line; do
  while [[ "$line" == *__RANDOM__* ]]; do
    line="${line/__RANDOM__/$(openssl rand -hex 24)}"
  done
  line="${line/__KMS__/lake-key:$(openssl rand -base64 32)}"
  line="${line/__FERNET__/$(openssl rand -base64 32 | tr '+/' '-_')}"
  printf '%s\n' "$line"
done < .env.example > "$tmp"

mv "$tmp" .env
chmod 600 .env
echo "Wrote .env with fresh secrets (mode 600)."
