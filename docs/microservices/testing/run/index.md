# Aethersprite local outbound delivery proof

<a id="app-aethersprite"></a>

Workstream C local execution passed on Aethersprite base `f46843f788a7f61b46a371d8a1e708e8d149458c`. The proof uses the real Hook0 SDKs, local PostgreSQL transactions, a Node.js sender with Web Crypto, and a loopback HTTPS receiver. The receiver writes its own deduplicated effect to a separate database on the same disposable PostgreSQL instance. Bearer credentials, destination allowlists, key resolution, fault injection and time are synthetic. The repair handler is called explicitly with no producer traffic or Queue hints.

The scope is the controlled outbound slice in [T01–T04 and T21](../../../design/tasks.md#tasks-and-direct-dependencies). The [dispatch specification](../../../design/worker-dispatch.md) supplies the separation between durable obligations, attempted HTTP sends and receiver effects.

## Run record

Node.js 26.14.0, Rust 1.100.1 and the PostgreSQL 16 Alpine image `sha256:57c72fd2a128e416c7fcc499958864df5301e940bca0a56f58fddf30ffc07777` were used. [The official annotated API tag](https://github.com/hook0/hook0/tree/api%2Fv3.1.0) resolves to [commit a86915a](https://github.com/hook0/hook0/tree/a86915abad97eab05f237788589ec094e7d7f23a). The runner checks the source archive SHA-256, bundles the unmodified TypeScript source and builds a small driver against the unmodified Rust SDK. Both SDK manifests specify 3.0.0. The receiver calls both verification entry points on the actual POST body. The generated TypeScript route uses its public transport interface with a loopback adapter.

Run from the repository root with Node.js 22 or later, Cargo, OpenSSL, a local Docker engine and the pinned PostgreSQL image already present.

```sh
pin=a86915abad97eab05f237788589ec094e7d7f23a
archive="${TMPDIR:-/tmp}/hook0-${pin}.tar.gz"
curl --fail --location "https://codeload.github.com/hook0/hook0/tar.gz/${pin}" -o "$archive"
npm --prefix experiments/outbound-local ci --ignore-scripts --no-audit --no-fund
bash experiments/outbound-local/run.sh "$archive"
```

The [runner](../../../../experiments/outbound-local/run.sh) exited 0 and emitted [ten redacted results](result.jsonl). It assigned a random loopback port, created two empty databases, minted throwaway credentials and a TLS certificate, and used a deterministic logical clock for lease expiry and retry due times.

## Executed gates

<a id="gate-source-pin"></a>
### Upstream tag and client entry points

**Passed locally, T01.** The API tag and archive resolved to the expected pin. TypeScript `sendEvent`, Rust `send_event`, both native signature verifiers and the generated TypeScript ingest operation were exercised. [Hook0 sources for the API handler](https://github.com/hook0/hook0/blob/a86915abad97eab05f237788589ec094e7d7f23a/api/src/handlers/events.rs) · [Sender signing source](https://github.com/hook0/hook0/blob/a86915abad97eab05f237788589ec094e7d7f23a/output-worker/src/work.rs)

<a id="gate-admission-scope-and-rollback"></a>
<a id="gate-aliases-and-zero-match"></a>
<a id="gate-unmodified-sdk-retries"></a>
### Scoped admission, aliases and retries

**Passed locally, T01/T02/T21.** Both direct POST forms returned 201 after commit. A valid zero-match event persisted without an attempt or outbox row. Unauthorized and foreign-scope requests were denied. Concurrent cross-scope admission of one ID produced one owner. Changed bytes produced a distinct same-owner conflict. A fault after staging a matched event, attempt and outbox rolled back all three. For each pinned SDK, the post-commit response loss was followed by an accepted same-owner retry. A transient foreign response followed by the foreign conflict failed in both SDKs. The original ownership and matching rows remained intact. [Producer API contract](../../../design/worker-producer-api.md)

<a id="gate-native-v1-and-held-key"></a>
<a id="gate-redirect-detail-and-replay"></a>
### Signed transport and held key

**Passed locally, T03/T21.** The controlled HTTPS POST preserved whitespace-bearing UTF-8 JSON and decoded binary. Both native verifiers accepted the same v1 signature and rejected body, signed-header, key and timestamp changes. Unavailable and wrong-version key responses held the authorized version's obligation before send-start. The obligation resumed when its exact synthetic version became available. The receiver's redirect target saw zero requests. The sender capped captured response bytes at 32. [Dispatch and signing contract](../../../design/worker-dispatch.md)

<a id="gate-idle-repair-and-lost-ack"></a>
<a id="gate-retry-successor"></a>
### Independent repair, lost acknowledgment and fenced settlement

**Passed locally, T04/T21.** A marked but dropped wake-up was independently rediscovered from SQL. Two callers raced a claim and one obtained the lease. The receiver committed an effect before its response was lost. The origin retained a leased obligation. After expiry the next lease generation sent the original bytes again. The receiver returned the same effect receipt, and the stale holder could neither settle nor create a successor. A retryable response created one successor and its outbox intent. A claim before its due time failed and an idle scan recovered it at the due time. [Failure and recovery design](../../../design/system-design.md)

<a id="gate-scoped-history-and-drain"></a>
<a id="gate-fixture-teardown"></a>
### History, replay and cleanup

**Passed locally, T01/T21.** The newest-100 scoped summary included zero-match events and excluded payload bytes and foreign events. Scoped detail reproduced exact bytes. A foreign replay was denied, and a replay after changing the match set kept prior history and committed a zero-match run. All fixture attempts reached settled states before teardown. The runner closed both loopback listeners and both pools, removed the owned PostgreSQL container and scratch directory, and verified their absence.

## Remaining gates

<a id="gate-hosted-outbound"></a>
The local proof uses a synthetic signer and an explicit repair tick. Hosted T02/T04 and the hosted T21 join require scoped Hyperdrive, actual Queue and independent scheduled repair, and an approved provider signer with an independent receiver. T03 still needs the selected Workers egress path and a connection-time destination control for hosted addresses. Exact upstream server-side replay and retry conformance beyond the exercised cases, the broader hosted control races and a Deja adapter were outside this packet. [Aethersprite #2](https://github.com/aRustyDev/cHook0f/issues/2) · [Aethersprite #3](https://github.com/aRustyDev/cHook0f/issues/3) · [Aethersprite #4](https://github.com/aRustyDev/cHook0f/issues/4)
