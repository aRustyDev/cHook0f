#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

image=sha256:57c72fd2a128e416c7fcc499958864df5301e940bca0a56f58fddf30ffc07777
docker image inspect "$image" >/dev/null
scratch="$(mktemp -d "${TMPDIR:-/tmp}/aethersprite-hosted.XXXXXX")"
container=''
cleanup() {
  local code=$?
  trap - EXIT
  if [[ -n "$container" ]]; then
    if ! docker rm -f -v "$container" >/dev/null || docker inspect "$container" >/dev/null 2>&1; then
      code=1
    fi
  fi
  if ! rm -rf -- "$scratch" || [[ -e "$scratch" ]]; then code=1; fi
  if [[ -n "$container" && "$code" = 0 ]]; then
    printf '%s\n' '# Local PostgreSQL container and scratch directory removed'
  fi
  exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=receiver.example.invalid' \
  -addext 'subjectAltName=DNS:receiver.example.invalid,IP:127.0.0.1' \
  -keyout "$scratch/key.pem" -out "$scratch/cert.pem" 2>/dev/null
password="$(openssl rand -hex 20)"
container="$(POSTGRES_PASSWORD="$password" docker run --detach --pull=never \
  --label "org.aethersprite.hosted-smoke=$(basename "$scratch")" --env POSTGRES_PASSWORD \
  --env POSTGRES_USER=fixture --env POSTGRES_DB=origin --tmpfs /var/lib/postgresql/data \
  --publish 127.0.0.1::5432 "$image")"

ready=0
for ((i=0;i<60;i++)); do
  if docker exec "$container" pg_isready -q -h 127.0.0.1 -U fixture -d origin; then ready=1; break; fi
  sleep 0.25
done
test "$ready" = 1
docker exec "$container" psql -X -v ON_ERROR_STOP=1 -U fixture -d origin -c 'CREATE DATABASE receiver' >/dev/null
port="$(docker port "$container" 5432/tcp)"
[[ "$port" =~ ^127\.0\.0\.1:[0-9]+$ ]]
AETHERSPRITE_FIXTURE_PORT="${port##*:}" AETHERSPRITE_FIXTURE_PASSWORD="$password" \
  AETHERSPRITE_FIXTURE_KEY="$scratch/key.pem" AETHERSPRITE_FIXTURE_CERT="$scratch/cert.pem" \
  npm run --silent smoke
