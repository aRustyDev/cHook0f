# Worker specifications

[Design index](index.md) · [Producer API](worker-producer-api.md) · [Private administration](worker-private-admin.md) · [Background dispatch](worker-dispatch.md) · [Flows and state](worker-flows.md) · [Runtime assessment](runtime-analysis.md) · [Reconciled stages](stage-plan.md)

Status: proposed phase 4 contracts, based on the phase 4 plan (local run record `runs/20261209-deja-design/wave1/aethersprite/phase-04-plan.md`) and draft source specification (local run record `runs/20261209-deja-design/wave1/aethersprite/draft-plan/docs/source-spec.md`). No Worker or receipt is implemented here. Draft source descriptions are not independently verified. [W-001](https://github.com/aRustyDev/cHook0f/issues/1), native client/source parity, and hosted qualification remain open. The Worker review (local run record `runs/20261209-deja-design/wave1/aethersprite/phase-04-review-02.md`) accepted exact candidate `e7dde9325b2cfed87820842fa2eae4c1c02c1658`; hosted qualification and current final-corpus review remain open.

```mermaid
flowchart LR
 P[Producer] -->|public HTTPS| API[Producer API Worker]
 O[Operator] -->|private authenticated access| ADM[Administration Worker]
 API -->|restricted uncached Hyperdrive| DB[(PostgreSQL)]
 ADM -->|restricted uncached Hyperdrive| DB
 S[Independent scheduled trigger] --> BG[Background dispatch Worker]
 BG -->|restricted uncached Hyperdrive| DB
 BG -->|attempt ID hint| Q[Queue]
 Q -->|attempt ID hint| BG
 BG -->|signed HTTPS POST| R[Approved receiver]
 R --> RS[(Receiver-owned effects and receipts)]
```

Queue is an external hint service and a distinct failure boundary. The scheduled, publisher/reconciler and consumer/sender handlers share the proposed background Worker deployment; the diagram shows their logical interactions. No service bindings between Workers are required. Background combines publisher, reconciler, sender and separately privileged retention maintenance for the trial; splitting publisher from sender is conditional on measured isolation, scale or key-access needs. PostgreSQL is authoritative; Hyperdrive is connection infrastructure and Queue is a wake-up hint. Role-specific credentials, uncached reads, limits and runtime enforcement require hosted tests.

## Cross-service acceptance and operational readiness

A Deja integration is conditional and not needed for the independent slice. Agree producer/application identity, schema, stable event ID, exact bytes and content type, hash algorithm and input, labels, time, ordering, retention, replay effects and credentials before integration. Deja owns a durable publication receipt, Aethersprite owns a committed admission receipt, and the destination owns an atomic effect receipt. They are three independent records; neither Queue acknowledgment nor HTTP response proves all three. A same-scope duplicate response is insufficient to prove matching bytes: an independently authorized scope-checked read must return stored bytes or a versioned agreed digest, and the producer must compare against its original. Different bytes under one ID are a conflict; foreign collisions reveal no ownership. The read contract and owners are open.

Readiness requires evidence of authorized scope isolation, fixture parity, atomic admission and retry settlement, independent idle repair, safe outbound enforcement, lease fencing, receiver deduplication, credential lifecycle, capacity and alert thresholds, origin durability and restore, resource permissions and deletion readback. Product availability, quotas, delay and trigger bounds, origin provider guarantees and self-service operation are unqualified. If the runtime cannot enforce connection-time destination policy or the provider cannot prove acknowledged-write protection, hold the affected capability closed or narrow the trial; do not assume support intervention. See [platform alternatives](platform-alternatives.md).

## Independent bootstrap and retirement

An authorized operator identifies a self-service account, permissions, state backend, origin and custodians, then provisions an isolated PostgreSQL origin, role-restricted uncached Hyperdrive connections, Queue, three Workers and the independent scheduled trigger. Provision private operator identity, two application scopes with separate producer credentials and filters, a controlled HTTPS receiver and a distinct signing key. Configure approvals and verify bindings and least privilege before synthetic admission. No Deja, shared IAM, Vault or Support action is required. Actual availability, grants, limits, replication and deletion remain qualification gates. Provisioning configuration and operator ownership are decisions, not existing resources.

Before execution establish isolation and a cleanup inventory. During tests record synthetic identifiers and independent receipts without secrets or bodies; monitor outstanding attempts, leases and effects. Afterward fence admission, configuration and new sends, drain transactions and in-flight sends, reconcile attempts and receiver effects, archive nonsecret evidence, revoke all test credentials and signing keys, remove bindings and resources in dependency order, and verify provider and receiver deletion/revocation by readback. Record remaining backups, copies and retention windows; local deletion alone is not disposal evidence. If reconciliation fails, keep dispatch fenced and retain the incident disposition.

<!-- OBS-v1 -->
## Worker observability acceptance

Each active role inherits the stage-specific signal contract and operation proof. Embedded work uses the serving host. Preserve explicitly disabled roles and document their activation gate. See [Aethersprite OBS-v1](observability.md#task-observe).
