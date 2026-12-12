#!/usr/bin/env bash
set -euo pipefail
archive="${1:?provide the pinned Hook0 source archive from the local evaluation}"
expected=f8784fc3f61d1b8d732c41accd02b239106fcee7108a3e4d258b6a621285ec1b
test "$(shasum -a 256 "$archive" | cut -d ' ' -f 1)" = "$expected"
archive="$(cd -- "$(dirname -- "$archive")" && pwd)/$(basename -- "$archive")"
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

scratch="$(mktemp -d "${TMPDIR:-/tmp}/aethersprite-hosted-native.XXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT
mkdir "$scratch/hook0"
tar -xzf "$archive" --strip-components=1 -C "$scratch/hook0"
cp -R ../outbound-local/native/. "$scratch/"
../outbound-local/node_modules/.bin/esbuild "$scratch/hook0/clients/typescript/src/index.ts" \
  --bundle --platform=node --format=cjs --outfile="$scratch/hook0-client.cjs" >/dev/null
export CARGO_TARGET_DIR="${AETHERSPRITE_CARGO_TARGET_DIR:-$scratch/target}"
cargo build --locked --manifest-path "$scratch/Cargo.toml" >&2
HOOK0_TS="$scratch/hook0-client.cjs" HOOK0_RUST="$CARGO_TARGET_DIR/debug/aethersprite-hook0-probe" \
  node --test --test-reporter=tap dispatch.test.mjs
