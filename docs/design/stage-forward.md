# Forward stage analysis

Status: independent proposed sequence, not evidence of implementation or hosted qualification. Baseline: `4d510fe2251bd8d773fab49e71472beb374d53ce`; see [system design](system-design.md), [Workers](workers.md), [data flows](data-flows.md), [permissions](permissions.md), [platform alternatives](platform-alternatives.md), and [runtime analysis](runtime-analysis.md). The pinned draft issue manifest and phase plans define the existing work graph; the draft's described Hook0 behavior is an expectation pending W-001. Its assessment's source-recheck claim conflicts with the pinned source index's retrieval failure. Source conformance, hosted behavior, account capabilities, limits and thresholds remain open. No stage exit is implied by this document.

## Operating baseline and handoffs

The minimum useful independent slice accepts a scoped synthetic event, commits its immutable bytes and matching snapshot in PostgreSQL, and eventually sends the exact signed bytes to a controlled receiver. The producer calls the separate TypeScript producer API; a private fixture administrator seeds two scopes and filters; one background deployment publishes outbox hints, runs independent scheduled repair and consumes Queue hints. PostgreSQL owns events, matches, attempts, leases, retry lineage and outbox; Queue is a replaceable wake-up hint. The receiver owns verification, deduplication, its effect and receipt. Separate uncached Hyperdrive roles connect the Workers to the origin. The independent slice does not require Deja, shared IAM, Vault or Support.

| Transition | Producer → consumer and prerequisite | Observable handoff and retirement |
| --- | --- | --- |
| PoC → Prototype | W-001 fixtures → API, clients and verifiers; W-002 atomicity → admission; W-003 POST fidelity → sender; W-004 recovery → outbox and dispatch. | Versioned source and hosted results, including an integrated commit-to-effect chain and negative cases. Fixture admin and fault routes remain isolated and temporary; prototype consumes these results only within their tested scope. |
| Prototype → MVP | Scoped API and durable dispatch → private operations and isolated pilot; W-011 supplies actual client and fault evidence. | Reproducible histories, retries, replay and receiver receipts; replace fixture seeding in W-012 and retire fault routes after W-011 evidence acceptance. Active garbage collection remains deferred until W-015. |
| MVP → Production | W-016 pilot and operating envelope → migration, recovery and release owners; W-014/015 feed recovery drills. | Measured limits, thresholds, ownership and recovery requirements, plus both verifiers accepting the rotation fixture and reconciliation of every accepted synthetic event without duplicate durable results or successors; carry this evidence to Production. Pilot data is synthetic and is not migrated as production data. Retire pilot origin after evidence acceptance. |
| Production → guarded operation | W-017 migration protection, W-018 drills and W-019 operational handoff → W-020 release operator. | Independent protection, surviving timeline and receipt reconciliation, security review, runbooks and guarded canary evidence. Replace temporary alert receiver in W-019; retire recovery origin after accepted drill evidence. |

## PoC: prove the serving chain

- **W-001** (no blockers): pin source versions, API behavior, both actual client paths and signature verifiers, outcomes and latest-100 contract as fixtures. Resolve the source retrieval conflict and independently recheck it. Actual SDK sign-off consumes these fixtures without changing the published dependency graph.
- **W-002** (no blockers): prove hosted uncached Hyperdrive transaction atomicity, including zero matches, one concurrent winner, scope-sensitive conflicts and a lost response. This is evidence for the tested origin and configuration, not a general durability guarantee.
- **W-003** (W-001): send exact JSON and binary bytes and headers to the controlled receiver; both verifiers must accept; demonstrate blocked redirects and bounded timeout/response capture.
- **W-004** (W-002): lose hints and prove idle scheduled repair, fenced lease succession, stale claimant rejection and receiver-owned deduplication.

Exit requires the combined admission → durable intent → repair → signed POST → receiver effect chain, including zero-match and interruption cases, not merely isolated probes. Record versions, inputs, three relevant receipts and failure timelines, with no secrets or payloads in telemetry. The draft same-owner duplicate behavior is an ordinary SDK retry contract; it does not prove byte equality for a separate producer integration.

## Prototype: coherent scoped operation

- **W-005** (W-001, W-002): scope authentication, revocation and foreign-ID non-disclosure for ingress and history.
- **W-006** (W-005): ordinary API paths, byte-preserving admission and a commit-consistent match snapshot; show rollback leaves no partial event or intent.
- **W-007** (W-004, W-006): durable outbox and independent due-work rescan, generation controls and no send before admission commit.
- **W-008** (W-003, W-007): separately fence send start, sign and POST exact stored bytes, and reject stale settlement. Already authorized in-flight sends may finish and must be reconciled.
- **W-009** (W-008): database-clock bounded retries; atomically commit outcome, exactly one eligible successor and its outbox intent; terminal or stale settlement creates neither.
- **W-010** (W-006, W-009): scope-limited newest-100 history with 101+ and foreign cases, stable attempts and byte-exact replay as a new run, including expiry and no partial replay.
- **W-011** (W-009, W-010): exercise both actual clients and verifiers through the integrated chain, interruption and fail-once recovery. Retire test fault routes after evidence acceptance.

Private administration remains fixture-seeded; no active GC is claimed. Demonstrate each API and background handoff against the pinned fixtures, including negative scope cases. Keep ordinary same-owner retry semantics distinct from the bilateral authoritative byte comparison below.

## MVP: controlled pilot

- **W-012** (W-005, W-010): replace fixture seeding with private, authorized, retry-safe, audited credential and subscription controls; verify revocation and negative access.
- **W-013** (W-008, W-012): validate destinations at approval and connection, test DNS rebinding and private ranges, caps, generation races and pause/resume. If connection-time enforcement is unproved, keep affected delivery closed or narrow the envelope.
- **W-014** (W-007, W-009): correlate independent receipts and demonstrate actionable failure alerts on an independent receiver.
- **W-015** (W-010): bounded fenced GC protects bytes still owed to delivery or replay, and handles expiry without partial replay.
- **W-016** (W-011–W-015): run an isolated expected-load and 2× burst pilot, including zero-match receipts. Both verifiers must accept the rotation fixture; reconcile every accepted synthetic event without duplicate durable results or successors. Measure capacity, failure and alert thresholds, assign owners and rotation, and specify RPO/RTO requirements. Carry these results to Production. Thresholds and hosted limits are results to establish, not defaults asserted here.

Handoff requires the pilot evidence and explicit dispositions for unqualified platform constraints. No synthetic payload or fixture credential becomes production data.

## Production: protect and operate

- **W-017** (W-016): define and rehearse expand/contract migration and rollback, with synchronous independent acknowledged-write protection plus backup/WAL. Fail closed when protection cannot be proved.
- **W-018** (W-014, W-015, W-017): drill delivery and queue faults, loss of protection and primary loss after externally acknowledged matched and zero-match events. Verify the surviving timeline, receipts and exclusive authority; reconcile external effects before reopening.
- **W-019** (W-016): release pipeline, security, roles, key rotation, runbooks and hold/reopen responsibility. Replace the temporary alert receiver with the operated channel.
- **W-020** (W-017, W-018, W-019): guarded canary and ramp, latest discovery and both verifiers, denial of withdrawn generations, and rollback preserving durable obligations.

RPO zero is a requirement to qualify, not evidence that it has been achieved. If protection, old-primary fencing, completeness or receiver reconciliation is uncertain, hold admission and new send starts closed. Restore cannot undo an external effect.

## Fresh environment, execution and cleanup

For **each stage**, an operator records account/tier, self-service permissions, IaC state location, resource inventory, budgets, origin and credential custodians, and exit/cleanup owners before provisioning. Pin OpenTofu or Terraform and provider versions, SQL migrations, Worker builds and compatibility versions. Provision isolated PostgreSQL and independent protection appropriate to the stage; restrict origin network and identities; create separate role-restricted uncached Hyperdrive connections, Queue, API, private administration, background Worker and independent schedule. Configure fenced routes, controlled receiver and separate signing keys, scopes, filters and scoped producer/operator identities. Verify access denial, revocation, origin protection, binding separation, outbound restrictions and readback before smoke. Pin evidence to the actual deployment and versions.

Use documented self-service provider, API or dashboard operations where provider coverage is absent, with an operator and reproducible recorded configuration. If permissions, capability, quotas, protection or disposal cannot be established, redesign or defer the affected capability; do not submit, draft, escalate or poll Cloudflare Support. Availability and hosted guarantees are open until qualified.

Before each task, inventory preexisting and temporary resources, establish isolation and a cleanup owner, and fence unintended traffic. During execution, monitor authorized sends, leases, outstanding obligations, receiver effects and costs; preserve nonsecret evidence and pause on uncertainty. After each task and at stage exit, review the inventory and hand off resources and obligations needed by the next stage. For inventoried disposable resources, fence admission, configuration and every new send start; drain transactions and all authorized in-flight sends, reconcile pending attempts and receiver effects, and stop schedules. If reconciliation is unresolved, keep the relevant path fenced and retain the resources and evidence needed for a named disposition; do not delete them. Once reconciliation is complete, revoke disposable producer, operator and signer credentials, remove their routes and bindings, then delete disposable Workers, Queue, Hyperdrive and isolated origin in dependency order. Independently read back revocation and removal at each provider and receiver. Inventory retained backups, WAL, telemetry and copies, their custodians, expiry and unknown disposal; a local deletion is not provider disposal proof. If readback fails, retain a named disposition. W-020 hands the operating deployment, credentials, runbooks and all outstanding durable obligations to the release operator; it does not tear down live service. Retire seed controls in W-012, fault routes after W-011, temporary alert receiver in W-019, and pilot/recovery origins after evidence acceptance.

## Conditional Deja and Rust qualification

Deja is optional and requires a bilateral versioned contract covering stable ID, exact serialized bytes, content type and digest definition, scoped credentials and rotation, ordering, replay and retention. Correlate three independent records: Deja publication, Aethersprite committed admission, and receiver effect. A lost 201 is ambiguous: through a separately authorized scoped read compare stored bytes or an agreed versioned digest against the producer's original; mismatch is conflict, and foreign scope reveals nothing. Neither a duplicate response nor a Queue acknowledgement proves all three receipts. Owners, schema, digest input and algorithm, ordering and effect semantics remain open.

TypeScript and host Web Crypto are the reference. A Rust/Wasm candidate is optional and must preserve byte/signature and behavioral parity while demonstrating a measured whole-path benefit in paired isolated tests with predeclared criteria, bounded ABI, cleanup and evidence. Secrets and authorization remain host-side. No Wasm dependency is required for any stage exit.
