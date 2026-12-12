# Aethersprite hosted trial build and local runtime proof

This evaluation follows the [merged qualification preparation](../hosted-outbound-prep/index.md) at `31fc12fb2298c40de0225a4e637b755150513384`. It adds deployable artifacts for the approved two-scope admission trial and one outbound signing scope. Scope A has two differently filtered subscriptions and one fixed receiver. Scope B can admit an independent event and prove zero-match admission and foreign ownership denial. The two Workers share the original admission and lease SQL. The receiver has its own PostgreSQL database, effect receipt and independently scoped login.

## Build

Run from the repository root with Node 26.14.0 and the checked npm lockfile.

```sh
cd experiments/outbound-hosted
npm ci --ignore-scripts --no-audit --no-fund
npm run build
npm test
bash run-smoke.sh
cd infra
tofu fmt -check
tofu init -backend=false -input=false
tofu validate
```

The dry build produces two Worker files, a receiver package, and SHA-256 manifests under `dist/`. Build the receiver package using `npm ci --omit=dev --ignore-scripts` inside `dist/receiver`. Wrangler is pinned to 4.170.0 and Miniflare is pinned to 5.20261129.0-beta. The shared Worker compatibility date is now **2026-12-06**. The lockfile's workerd 1.20261129.1 rejected the earlier 2026-12-11 pin and reported 2026-12-06 as its maximum. Pin the same verified compatibility date in the generated cloud configuration. Rebuild and repeat the evidence if that date changes.

[Producer entry point](../../../../experiments/outbound-hosted/producer.mjs) · [Background entry point](../../../../experiments/outbound-hosted/background.mjs) · [Receiver entry point](../../../../experiments/outbound-hosted/receiver.mjs) · [Build](../../../../experiments/outbound-hosted/build.mjs)

## Local gates

<a id="gate-hosted-build-local"></a>
### Build, configuration and resource definitions

**Passed locally.** Both Wrangler dry bundles built. The configuration tests cover idle and active deployment definitions and rejection of an incomplete trial record. The renderer checks the artifact digests before writing configuration and deploys the pinned modules without rebundling. OpenTofu formatting, initialization without a backend and validation passed with the locked Cloudflare 5.30.0 provider. The module covers the private PostgreSQL VPC Service, HTTPS-only fixed IPv4 services for the receiver and signer, and the hints Queue. [Build hashes](build-hashes.json) · [Readback and renderer TAP](readback.tap) · [Config](../../../../experiments/outbound-hosted/config.mjs) · [OpenTofu](../../../../experiments/outbound-hosted/infra/main.tf)

<a id="gate-hosted-runtime-local"></a>
### Scoped admission, Queue send and Cron recovery

**Passed locally.** workerd ran the same two Worker bundles. The smoke used an isolated PostgreSQL 16 container with two databases and separate admission, dispatch, receiver and verifier logins. The local Hyperdrive bindings used direct PostgreSQL connections. workerd's fixed loopback HTTPS service binding verified the receiver certificate and hostname. A synthetic versioned signer supplied exact-key success and denial. The local Queue ran the real consumer handler and the test invoked the real scheduled handler.

The tests covered scoped authorization, both POST aliases, concurrent ownership, changed-body collisions, zero matches and rollback of the event, attempt and outbox. The real Queue handler delivered exact signed JSON and a duplicate hint left one effect. Cron found a published attempt whose Queue hint was absent. The HTTPS receiver then closed its socket after committing a binary effect. The first invocation left an ambiguous attempt. Cron later claimed the expired lease and completed delivery with the same receiver receipt. A denied key lookup left the original obligation visible without a send-start until exact-key access recovered. The runner verified that the isolated PostgreSQL container and scratch directory were removed. [Local smoke TAP](runtime.tap) · [Test](../../../../experiments/outbound-hosted/local-smoke.test.mjs) · [Fixture runner](../../../../experiments/outbound-hosted/run-smoke.sh)

## Hosted handoff

<a id="gate-hosted-trial-admission"></a>
**Blocked pending the approved trial account and evidence.** The source issue and SDK pins remain in T01. The proof above adds local runtime evidence for T02–T04 and T21. The corresponding hosted cases require their own provider receipts and independent witness. [Tasks and dependencies](../../../design/tasks.md#tasks-and-direct-dependencies) · [Hosted witness cases](../hosted-outbound-prep/index.md#gate-hosted-witness)

1. Reserve an isolated account and zone, trial name, window, budget, target network and resource custodians. Assign an independent verifier and sign off on the receiver hostname and private IPv4, signer leaf and immutable version, and canonical base64 text key representation. Pre-record the permitted resource names, stop conditions and cleanup ownership.
2. On dedicated PostgreSQL 16 origin and receiver stores, create the named logins via the approved secret channel. Install the origin schema, scope grants, two synthetic filter rows, and receiver schema and grants. Run the seed with psql variables `signing_scope`, `receiver_url`, `key_ref` (the exact signer URL pathname), and `key_version`. Independently verify each configured login's permitted and denied SQL before opening ingress. Give the receiver owner file references for its keyring, TLS material and receiver database URL. The keyring takes one or two objects with `version`, canonical base64 `secret`, and optional ISO timestamp `acceptUntil` for bounded overlap. [Origin schema](../../../../experiments/outbound-local/origin.sql) · [Origin grants](../../../../experiments/outbound-hosted/origin-grants.sql) · [Seed](../../../../experiments/outbound-hosted/seed.sql) · [Receiver schema](../../../../experiments/outbound-hosted/receiver.sql) · [Receiver grants](../../../../experiments/outbound-hosted/receiver-grants.sql)
3. Supply a dedicated, owner-approved Tunnel and database DNS identity, then use the locked OpenTofu module with a scoped state backend for the VPC Services and Queue. Through documented self-service, create two uncached Hyperdrive configurations over the TCP VPC Service using the corresponding SQL logins. Keep their passwords outside this module's state. Record provider-level resource IDs, TLS peer identity, port, cache status and scoped permission readback. [Workers VPC schema](https://developers.cloudflare.com/workers-vpc/configuration/vpc-services/terraform/) · [Private Hyperdrive setup](https://developers.cloudflare.com/hyperdrive/configuration/connect-to-private-database-vpc/)
4. Fill the protected qualification record from actual readbacks. Include a `deployment` object with `producerName`, `backgroundName`, `queueName`, `producerHostname`, `signingScope` and `secondScope`. The two Worker names and Queue name use the reserved `aethersprite-trial-` prefix. Supply the two independent producer tokens and the signer token through Worker secret bindings `PRODUCER_TOKEN_A`, `PRODUCER_TOKEN_B` and `SIGNER_TOKEN`. Use independently random 32-byte, unpadded base64url producer tokens for the approved window.
5. Render an idle configuration using `node config.mjs <approved-readback.json> idle <protected-output-dir>`. Deploy only the reviewed artifact versions into the verified account. Confirm that public previews, consumer, Cron and producer route are disabled, then check bindings and secrets through readback. Render active configuration in a fresh protected directory. Enable and verify the private background Worker first. Open the producer's trial Custom Domain after the receiver and signer are reachable through the approved bindings. Record exact Worker version IDs, route, Queue consumer and Cron. Execute T02 and T03, then T04 and T21 as in the witness matrix.
6. At teardown fence ingress and fixture mutations, drain and reconcile receipts, and stop new sends. Revoke the three Worker secrets, SQL credentials and fixture authority. Remove and independently verify absence of consumer, schedule, route and Workers before deleting Hyperdrive configurations, Queue, VPC Services and the isolated network and database fixtures. Retain the allowed redacted evidence and record any residual provider retention. The scoped module manages its own four resources, so the receiver, Tunnel, databases, Hyperdrive and deployed Workers each require explicit owner readback and disposal. [Teardown scope](../hosted-outbound-prep/index.md#gate-hosted-retirement)

Hosted Queue timing, connection enforcement and cleanup remain open. The local runtime proof uses fixture-owned SQL and receiver controls for failure injection. Those controls need approved equivalents in the hosted window. No hosted resource change was attempted.
