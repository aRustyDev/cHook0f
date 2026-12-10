# Worker flows and state

[Data-flow inventory](data-flows.md) · [Permissions](permissions.md) · [Worker index](workers.md) · [Producer](worker-producer-api.md) · [Administration](worker-private-admin.md) · [Dispatch](worker-dispatch.md). All diagrams describe proposed behavior; no observed implementation is implied.

## Overall flow

```mermaid
flowchart LR
 P[Producer] --> A[Authenticate and admit]
 A -->|commit event, matches, attempts, outbox| D[(PostgreSQL)]
 O[Operator] --> C[Scoped configuration and control]
 C --> D
 D --> S[Scheduled repair]
 S --> Q[Queue hints]
 Q --> W[Claim, send, settle]
 W --> D
 W --> R[Receiver effect and receipt]
```

## Admission and duplicate reconciliation

```mermaid
flowchart TD
 A[Authenticate scope] --> B{Validate and authorize}
 B -->|No| X[Reject without writes]
 B -->|Yes| C[Transaction: event, snapshot, attempts, outbox]
 C -->|Commit| E[201 admission receipt]
 C -->|Conflict| F{Same scope?}
 F -->|Yes| G[409 EventAlreadyIngested]
 F -->|No| H[409 EventIdUnavailable]
 G --> I[Authorized read and compare original bytes or agreed digest]
 I -->|Mismatch| J[Conflict, never success]
 I -->|Match| K[Reconciled admission]
```

```mermaid
sequenceDiagram
 participant P as Producer
 participant A as API Worker
 participant D as PostgreSQL
 P->>A: Same stable ID and bytes
 A->>D: Atomic admission and match snapshot
 D-->>A: Commit
 A--xP: 201 lost
 P->>A: Retry same ID and bytes
 A-->>P: Same-scope 409
 P->>A: Authorized reconciliation read
 A->>D: Read accepted bytes or agreed digest
 D-->>A: Scoped value
 A-->>P: Value for independent comparison
```

Admission and replay both match subscriptions in the same application that are enabled, non-deleted, attached to the event type, and whose required label pairs all exactly match event labels; each uses a commit-consistent snapshot, with replay using current configuration. The reconciliation read is a proposed integration requirement, not a verified source route. It must detect same-ID different-byte collisions. Publication, admission and receiver effect receipts belong to their respective owners.

## Replay and operator lifecycle

```mermaid
flowchart TD
 A[Scoped replay request] --> B{Owned and retained?}
 B -->|No| C[Deny without disclosure or partial work]
 B -->|Yes| D[New run and current match snapshot]
 D --> E[Commit attempts and outbox, preserve old history and bytes]
 E --> F[204; receiver may deduplicate original event ID]
```

```mermaid
stateDiagram-v2
 state Subscription {
  [*] --> SubEnabled: new generation
  SubEnabled --> SubClosed: disable
  SubClosed --> SubEnabled: re-enable
 }
 state Approval {
  [*] --> Approved: new approval generation
  Approved --> ApprovalClosed: withdraw
  ApprovalClosed --> Approved: reapprove
 }
 state Dispatch {
  [*] --> Running
  Running --> Paused: pause
  Paused --> Running: resume
 }
```

```mermaid
sequenceDiagram
 participant O as Operator
 participant M as Admin Worker
 participant D as PostgreSQL
 participant W as Dispatcher
 O->>M: Authorized disable or withdrawal
 M->>D: Close generation and cancel unsent work
 D-->>M: Commit and audit
 M-->>O: Outcome
 W->>D: Settle already-started send with lease
 D-->>W: Record outcome and prevent successor for cancelled generation
```

Send-start authorization and controls serialize on the same SQL records. A control response blocks later authorizations but is not a quiescence barrier: earlier authorizations are in flight until settled or reconciled, including an ambiguous crash around HTTP handoff. Pause permits an already authorized eligible failure to commit one successor and outbox at the original computed due time; resume reconciles it without changing that time. The chart shows independent subscription, approval and dispatch axes. Resume changes only dispatch state and never reopens a closed subscription or approval generation. In-flight sends may complete.

## Queue repair and send/settle

```mermaid
flowchart TD
 A[Scheduled bounded scan] --> B[Find outbox, due work, expired leases]
 B --> C[Publish attempt ID hint]
 C --> D[Consumer reloads SQL eligibility]
 D -->|Not due, paused, cancelled or settled| E[No send]
 D -->|Eligible| F[Claim fenced lease]
 F --> G[Serialized durable send-start authorization]
 G -->|Authorized| L[Send outside transaction]
 G -->|Control won| E
 L --> H[Conditional settlement]
 H -->|Eligible nonterminal failure| I[Atomic result, one successor and outbox]
 H -->|Terminal or stale| J[No successor or successor outbox]
 I --> A
```

```mermaid
stateDiagram-v2
 [*] --> Scheduled: admission or successor commit
 Scheduled --> Claimed: due and eligible, lease epoch
 Claimed --> Scheduled: lease expires and takeover
 Claimed --> Succeeded: winning settlement
 Claimed --> Failed: terminal or cancelled
 Claimed --> RetryCreated: winning nonterminal failure
 RetryCreated --> [*]: successor and outbox committed atomically
 Succeeded --> [*]
 Failed --> [*]
```

```mermaid
sequenceDiagram
 participant T as Scheduled repair
 participant D as PostgreSQL
 participant Q as Queue
 participant W as Dispatcher
 participant R as Receiver
 T->>D: Scan due and expired work
 T->>Q: Publish attempt ID
 Q->>W: Hint, possibly duplicate
 W->>D: Claim eligible attempt with lease token
 W->>D: Serialize send-start against controls and commit authorization
 W->>R: Signed exact bytes
 R->>R: Atomically deduplicate and commit effect receipt
 R--xW: Response lost
 W->>D: Conditional settlement or lease expires
 T->>D: Repair expired work
 Note over W,R: Takeover may resend and receiver owns deduplication
 W->>D: Winner records result and atomic successor plus outbox if eligible
```

## Restore and retirement

```mermaid
flowchart TD
 A[Fence admission, replay, admin, maintenance, claims and settlement] --> B[Drain or reconcile authorized sends; isolate old primary and sender]
 B --> C[Establish durable boundary or surviving synchronous timeline]
 C --> D[Restore and reconcile receipts, bytes, attempts, results and outbox]
 D --> E[Reconcile receiver effects]
 E --> F{Exclusive authority and completeness proven?}
 F -->|No| G[Remain fenced and investigate]
 F -->|Yes| H{Disposition}
 H -->|Live service| I[Reopen in controlled order]
 H -->|Disposable retirement| J[Revoke, delete and verify readback]
```

```mermaid
sequenceDiagram
 participant O as Recovery operator
 participant W as All writers and senders
 participant D as Origin
 participant R as Receiver
 O->>W: Fence and drain
 O->>D: Isolate old primary and establish durable boundary
 O->>D: Restore and reconcile independent 201 receipts and owed work
 O->>R: Reconcile external effects and receipts
 O->>W: Reopen only after exclusive authority and completeness proof
```

Production admission requires verified synchronous independent failure-domain protection and recoverable backups/WAL; its provider guarantee is unqualified. An unexpected loss requires old-primary fencing before promotion. If proof is unavailable, remain closed. Retirement also requires credential revocation, resource and copy disposition, and readback, as described in [bootstrap and cleanup](workers.md#independent-bootstrap-and-retirement).
