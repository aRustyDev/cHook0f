# Producer API Worker

[Worker index](workers.md) · [Flows](worker-flows.md) · [Draft source](../../../../runs/20261209-deja-design/wave1/aethersprite/draft-plan/docs/source-spec.md)

This proposed public HTTPS Worker authenticates a scoped producer before validation or lookup. It owns admission, scoped history and replay transactions, not configuration, Queue publication or signing keys. It uses a restricted PostgreSQL role through an uncached Hyperdrive binding; no Queue or inter-Worker service binding. Exact credential issuance, limits, error schemas and database grants are decisions and require hosted proof.

## Draft-attributed contract

| Entry | Proposed behavior and unresolved qualification |
| --- | --- |
| `POST /api/v1/event` and `POST /api/v1/event/` | Both directly invoke the same handler without redirect. Accept application ID, type, payload, content type, occurrence timestamp and labels; event ID and metadata are optional. Validate bounds and quota before transaction. JSON retains original validated bytes; base64 binary is decoded for delivery. Return `201` with `application_id`, `event_id`, `received_at` only after commit. |
| Duplicate admission | Global ID uniqueness; same application receives `409 EventAlreadyIngested`; foreign collision receives proposed non-retryable `409 EventIdUnavailable` without ownership disclosure. A duplicate alone does not prove byte identity; use the separate authorized reconciliation read described in [Worker index](workers.md). Its exact route and response remain undecided. |
| `GET /api/v1/events/?application_id=…` | Draft newest 100 scoped event summaries by `received_at DESC`, including zero-match events; no payload in list. Scoped detail returns base64 payload. Exact detail route, ties and fixtures await verification. |
| Attempt history | Scoped list and detail, with event, subscription, date and type filters; draft `Link` pagination ordered by creation time and attempt ID. Exact paths, status payloads and cursor encoding require fixtures. |
| `POST /api/v1/events/{event_id}/replay` | Scoped application ID; draft `204` on success. Transaction checks retention and ownership, creates a new internal run, rematches current subscriptions, preserves event ID, bytes and prior history. A receiver deduplicating by event ID may suppress the replay effect. Replay concurrency and authorization are open. |

For admission, one transaction commits immutable event bytes, a commit-consistent match snapshot, initial attempts and outbox intents; zero matches still commit the event. No acknowledgment before commit. Unavailable origin, failed validation, unauthorized scope or an unproved required durability condition refuses admission without partial state. A lost response is ambiguous; retry the same ID and bytes and reconcile independently. The proposed Deja crossing and its three independent receipts are described in the [index](workers.md).

Log scoped synthetic correlation IDs, outcome classes, latency and committed versus rejected counts, excluding bodies, credentials and secret material. Alert on origin protection, errors and admission latency; thresholds remain open. Recovery fences writes until authority and completeness are established. Readiness requires direct route and native-client fixtures, same-ID same/different-byte and foreign collision cases, zero-match history, race and precommit failure, scope denial and replay/retention tests. [W-001](https://github.com/aRustyDev/cHook0f/issues/1) and hosted evidence remain open. Bootstrap and cleanup are shared in the [Worker index](workers.md).
