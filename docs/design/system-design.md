# Aethersprite: initial system design

[Seam inventory and evidence](index.md). This is a proposed design, not a deployment or a claim of compatibility.

```mermaid
flowchart LR
 P[Scoped producer] -->|event| A[API admission / history / replay]
 O[Private operator] --> M[Administration]
 A -->|transaction| DB[(PostgreSQL authority)]
 M --> DB
 DB -->|outbox and due scan| R[Publisher / reconciler]
 R -->|attempt ID hint| Q[Queue]
 Q --> W[Delivery Worker]
 W -->|claim and fenced settlement| DB
 W -->|approved signed HTTPS POST| X[Receiver]
 X -->|receiver-owned effect and receipt| E[(Receiver store)]
```

All boxes and edges are initial proposals. Producer, operator, Queue, database and receiver are distinct trust or failure boundaries. For the controlled trial, API and administration are separate deployments; publisher/reconciler and delivery share a third deployment. API/admin co-deployment is restricted to isolated fixtures. Split publisher from delivery only when measured privilege, scale or failure isolation needs justify it. PostgreSQL owns application state; Queue is replaceable wake-up transport. Hyperdrive is a connection pool, with query caching disabled for authoritative reads; qualify role-specific pools and origin connection capacity. The receiver owns its effect and receipt. Separating services further is deferred to decomposition review.

## Admission to delivery

1. Authenticate application scope before validation and duplicate lookup. Validate type, labels, bounds, content type and payload. Retain immutable accepted JSON bytes or decoded binary bytes, as attributed to the draft; do not log payloads or credentials. A global ID conflict for the same application has draft `EventAlreadyIngested` behavior; a foreign ID is unavailable without revealing ownership. These API details await W-001.
2. In one PostgreSQL transaction, establish a commit-consistent subscription snapshot, write the event and matches, initial attempts and durable outbox intent. Persist even a zero-match event. Return the admission receipt only after commit. A precommit failure has no partial event or intent; a lost response is ambiguous and must be retried with the same ID and bytes.
3. Publisher sends attempt IDs to Queue after commit; failed or lost enqueue is repaired by bounded, indexed outbox and due-work scans, including work whose publication was marked before a wake-up was lost. Duplicate or delayed messages re-read current origin state. Due times belong to SQL, not Queue timing.
4. Worker atomically claims an eligible due attempt with a lease generation/token and expiry; rechecks subscription and approval generations and dispatch pause. It signs exact stored bytes with the destination's delivery key and sends approved HTTPS POST, with bounded timeout and response capture and no automatic redirects. Approval must constrain destination host and port, validate HTTPS and enforce address policy at connection time against DNS rebinding and private or otherwise prohibited addresses; whether the chosen runtime can enforce this is a trial gate, not an established guarantee. It does not hold a transaction during HTTP.
5. Receiver verifies signature, then atomically deduplicates and commits its own effect and receipt. The Worker conditionally records outcome against the current lease; a failed eligible attempt gets at most one durable successor with its SQL due time. A stale claimant cannot settle or create a successor. An expired lease may be taken over, and a receiver-accepted send whose response was lost may be sent again. Exactly-once network delivery is not promised.

The draft describes retries starting at 3 and 10 seconds, increasing toward a recurring 10-hour base with 24 default retries, jitter and bounded `Retry-After` for 429. Clock fixtures must establish the actual schedule and classification before a compatibility claim. Signature inputs, response status and native clients likewise need [W-001](https://github.com/aRustyDev/cHook0f/issues/1) and [W-003](https://github.com/aRustyDev/cHook0f/issues/3) evidence.

## History, controls and recovery

Scoped history reads origin events directly, including zero-match events, with attempt lineage and stable pagination. The draft specifies newest 100 scoped events and base64 detail, and replay as a new internal run that rematches current subscriptions while preserving event ID, bytes and old history. Replay and retention must share a transaction and enforce ownership. A receiver deduplicating only by event ID may intentionally suppress replay; any different effect semantics require bilateral agreement.

Disable closes a subscription generation and terminally cancels unsent work; re-enable creates a fresh generation. Approval withdrawal cancels work for that approval generation; reapproval cannot revive it. Dispatch-only pause preserves due work and ingress, and bounded reconciliation resumes eligible sends. In-flight sends may finish; their outcomes are recorded without allowing cancelled generations to create successors. Rotation/revocation separates operator access, producer admission credentials and per-destination signing keys; version and overlap policy remains open.

For production, the draft requires each acknowledged origin transaction to survive primary loss using a verified synchronous independent failure-domain copy and recoverable backups/WAL, with admission fenced if protection cannot be proved. Provider guarantee and permissions remain unqualified. Planned restore fences admission, replay, configuration, maintenance, claims and settlements; drains transactions, records a durable WAL boundary, isolates old primary and sender, restores, and reconciles external 201 receipts, bytes, matches, outcomes and outbox through that boundary, including zero-match and post-backup events. Unexpected loss requires fencing the old primary before promoting a qualifying surviving timeline. Reopen only after exclusive authority and completeness are established; otherwise remain closed. Receiver effects must be reconciled because restore cannot undo an external send. Retention and provider-side disposal require explicit policies and readback evidence.

## Independent synthetic slice

A test operator provisions an isolated origin, connection, queue, private admin/API and delivery runtime, two application scopes, two type/label filters and one controlled approved receiver. Issue separate test producer credentials and a receiver signing key. Submit a synthetic event with stable ID and whitespace-bearing bytes to one scope; verify exactly the matching subscription gets an attempt, the other scope cannot read it, and the receiver validates bytes/signature and records one effect. Also submit a zero-match event and observe it in scoped history. These are planned checks, not results.

Inject precommit failure, lost admission acknowledgment, lost queue wake-up, duplicate wake-up, receiver success with lost response, lease expiry/takeover and a stale settlement. Verify one origin event and matching set, eventual repair, one receiver effect under receiver deduplication, and no stale settlement or duplicate successor. Exercise disable, approval withdrawal, pause/resume, scoped replay and credential revocation. Collect versioned synthetic receipts and timelines without secrets or payloads in telemetry. [W-002](https://github.com/aRustyDev/cHook0f/issues/2), [W-004](https://github.com/aRustyDev/cHook0f/issues/4) and [W-011](https://github.com/aRustyDev/cHook0f/issues/12) are relevant draft work; none is represented as complete here.

## Provisional Deja crossing

Deja and Aethersprite owners are unassigned. This crossing is a proposed bilateral contract, not a prerequisite for the independent slice. Agree versioned schema, producer/application identity and authorization, globally stable event ID, exact serialized bytes and content type, payload hash and hash input, timestamps, matching labels, duplicate/conflict policy, ordering scope, replay intent and retention before integration. Deja owns publication intent and its own durable producer receipt; Aethersprite owns its committed admission receipt containing event identity and acceptance time; the destination owns a durable effect receipt. None proves either of the other two.

On timeout Deja retries the same ID and bytes and reconciles admission under the agreed conflict contract; payload mismatch or foreign collision must fail without leaking another scope. Queue or HTTP acknowledgment cannot stand in for effect. Delivery retry and replay may repeat a send; receiver deduplication and whether a replay should create a new effect require explicit agreement. Define scoped key issuance, rotation, revocation and independent signing domains; never pass shared administrator secrets. Bilateral evidence must correlate all three receipts and include lost admission response, lost effect response, duplicates, ordering, replay and credential revocation. Contract version, exact IDs, hash algorithm, ordering guarantee, response schema and owners are open.

## Bootstrap and cleanup qualification

No Deja, shared IAM, Vault, or Cloudflare Support action is a prerequisite for the synthetic slice. An authorized operator must first identify account/tier, self-service permissions, state backend, origin and credential custodians. Proposed order: provision isolated PostgreSQL, configure a Hyperdrive connection, create Queue and bind it to private/API and delivery Workers, bootstrap an operator identity and scoped producer and receiver keys, configure approved receiver and filters, then run the synthetic checks. Self-service provider operations, actual permission scopes, product availability, connectivity, origin durability and supported deletion/readback are **awaiting qualification**; a successful local test does not prove provider guarantees or production durability. If any step needs provider intervention, narrow or defer that capability rather than claiming independent operation.

For cleanup stop admission and new sends, drain in-flight transactions and reconcile leases, pending work and receiver effects; archive synthetic evidence without secrets. Revoke producer, operator and signing credentials, remove bindings and isolated resources in dependency order, then read back revocation and deletion at each provider and receiver. Record unresolved copies, backups and retention windows; empty logs or local deletion do not prove provider-side disposal. Rollback before cleanup leaves dispatch fenced until outstanding work is accounted for.

## Failure and qualification boundaries

| Failure | Required behavior and evidence |
| --- | --- |
| Origin unavailable or protection unproved | Reject or fence admission and mutations; do not acknowledge an uncommitted event. Reopen only after origin authority and required durability are established. |
| Queue unavailable, delayed, duplicated or reordered | Preserve committed SQL intent; scan due and expired work independently of publication status. Measure scan cadence, backlog and oldest due age against the trial envelope. Queue timing alone cannot establish the draft retry schedule. |
| Sender crash or receiver response lost | Expired lease permits fenced takeover; a receiver may see a duplicate and must atomically deduplicate its own effect. Record ambiguous outcomes and reconcile; a stale token cannot settle or create a successor. |
| Revocation or withdrawal during send | Recheck current generation before claim/send; cancellation prevents new successors, but an already in-flight request may finish. Record the outcome and reconcile receiver effect. |
| Restore or retirement | Fence old database and senders, reconcile acknowledged admissions and external effects, and retain a disposition for outstanding attempts. No restore or deletion guarantee follows from a local test. |

Operational alerts should cover oldest due work, outbox lag, expired leases, failures, origin availability and protection status, without event bodies, signing keys or credentials. Thresholds, account quotas, exact recovery objective, owners and deployment rollback remain open. See [platform alternatives](platform-alternatives.md) for dated source scope and support-independent gates.
