#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

archive="${1:?pass the exact Hook0 source archive from the evaluation}"
pin=a86915abad97eab05f237788589ec094e7d7f23a
archive_sha=f8784fc3f61d1b8d732c41accd02b239106fcee7108a3e4d258b6a621285ec1b
pg_image=sha256:57c72fd2a128e416c7fcc499958864df5301e940bca0a56f58fddf30ffc07777

test "$(shasum -a 256 "$archive" | cut -d ' ' -f 1)" = "$archive_sha"
docker image inspect "$pg_image" >/dev/null
scratch="$(mktemp -d "${TMPDIR:-/tmp}/aethersprite-local.XXXXXX")"
container=''
label="org.aethersprite.local-proof=$(basename "$scratch")"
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
    printf '%s\n' '{"gate":"fixture-teardown","status":"passed","observed":{"ownedContainerRemoved":true,"scratchRemoved":true}}'
  fi
  exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir "$scratch/hook0"
tar -xzf "$archive" --strip-components=1 -C "$scratch/hook0"
cp -R native/. "$scratch/"
./node_modules/.bin/esbuild "$scratch/hook0/clients/typescript/src/index.ts" \
  --bundle --platform=node --format=cjs --outfile="$scratch/hook0-client.cjs" >/dev/null
export CARGO_TARGET_DIR="${AETHERSPRITE_CARGO_TARGET_DIR:-$scratch/target}"
cargo build --locked --manifest-path "$scratch/Cargo.toml" >&2

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=127.0.0.1' \
  -addext 'subjectAltName=IP:127.0.0.1' -keyout "$scratch/key.pem" -out "$scratch/cert.pem" 2>/dev/null
password="$(openssl rand -hex 20)"
container="$(POSTGRES_PASSWORD="$password" docker run --detach --pull=never \
  --label "$label" --env POSTGRES_PASSWORD --env POSTGRES_USER=fixture --env POSTGRES_DB=origin \
  --tmpfs /var/lib/postgresql/data --publish 127.0.0.1::5432 "$pg_image")"

# TCP only. The image initially opens a Unix socket during initialization.
ready=0
for ((i=0;i<60;i++)); do
  if docker exec "$container" pg_isready -q -h 127.0.0.1 -U fixture -d origin; then ready=1; break; fi
  sleep 0.25
done
test "$ready" = 1
docker exec "$container" psql -X -v ON_ERROR_STOP=1 -U fixture -d origin -c 'CREATE DATABASE receiver' >/dev/null
port="$(docker port "$container" 5432/tcp)"
[[ "$port" =~ ^127\.0\.0\.1:[0-9]+$ ]]
printf '{"gate":"source-pin","status":"passed","observed":{"commit":"%s","archiveSha256":"%s"}}\n' "$pin" "$archive_sha"
PGHOST=127.0.0.1 PGPORT="${port##*:}" PGPASSWORD="$password" \
  FIXTURE_KEY="$scratch/key.pem" FIXTURE_CERT="$scratch/cert.pem" HOOK0_TS="$scratch/hook0-client.cjs" \
  HOOK0_RUST="$CARGO_TARGET_DIR/debug/aethersprite-hook0-probe" npm run --silent proof
