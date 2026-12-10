# Private administration Worker

[Worker index](workers.md) · [Flows](worker-flows.md) · [Draft source](../../../../runs/20261209-deja-design/wave1/aethersprite/draft-plan/docs/source-spec.md)

This proposed private Worker admits only authenticated, authorized operators, scoped to their administrative privileges. It manages application and event-type registries, subscription generations and filters, destination approval generations, producer credential issuance/rotation/revocation, signing-key lifecycle and dispatch controls. Private access mechanism, operator principal, exact routes, request and response schemas, audit retention and approval workflow are decisions; no upstream admin compatibility is claimed. Deny unauthorized changes without disclosing other scopes. Audit actor, action, scope, generation and outcome without secrets or payloads.

Use a restricted PostgreSQL configuration role through uncached Hyperdrive; no Queue binding or direct producer impersonation. Secret storage, delivery-key distribution, version overlap, revocation propagation and database procedure grants require qualification. Producer, operator and destination signing credentials are independent. The dispatcher receives only authorized key material; administration does not obtain producer credentials for use as producers. No inter-Worker service binding is assumed.

| Control | Atomic state change and effect |
| --- | --- |
| Disable subscription | Close its generation and cancel unsent pending and scheduled work with reason. Re-enable creates a fresh generation; old work remains terminal. |
| Withdraw destination approval | Close approval generation and cancel unsent work tied to it. Reapproval creates a fresh generation; stale wake-ups cannot revive old work. |
| Dispatch-only pause | Stop starting new sends while preserving due work, original due times and ingress. Resume uses bounded reconciliation of still-eligible work. |
| Rotate or revoke | Version and revoke scoped credentials or keys; verify old access is rejected and the intended new version works. In-flight sends can finish, with outcomes recorded and no successor for a cancelled generation. |

Each mutation is committed in PostgreSQL with a durable audit event. Fail closed on authorization, database or uncertain approval; retry an ambiguous mutation only with a decided idempotency contract. Operational alerts cover rejected changes, revocation propagation, configuration failures and pause state; thresholds and access ownership remain open. Restore separately fences configuration and all other writers before authority reconciliation. Readiness includes negative scope tests, duplicate changes, disable/withdraw/pause during due and in-flight work, rotation/revocation and audit readback. Provider-side private access and key enforcement remain hosted qualification gates. See [bootstrap and cleanup](workers.md#independent-bootstrap-and-retirement).
