# Daimon Alerts consumer contract

Contract: `daimon-alerts/v1`, revision 1.1. Revision 1.1 is an additive minor
revision of v1: the wire `schema` value stays `daimon-alerts/v1`, every v1 request
remains valid and means the same, and the only new value a
consumer can read is the `withheld` delivery state (see "Revision 1.1: withheld" below). All representations are UTF-8 JSON. The accompanying
JSON schemas freeze closed request/response objects. Unix times are integer
seconds UTC; producer revision is a positive 64-bit integer. The service has no
paid work, goal, model, provider-switch or processing-recovery endpoint.

## Authority and transport

Initially bind authenticated HTTP to loopback. A receiving backend supplies an
Authorization Bearer token from its private credential reference. Never put
credentials in URLs, payloads, browser storage, notices or logs. Local credentials
resolve actor, allowed producer IDs, receiving scope IDs, adapter IDs and operation
grants. Producer scope is enforced on writes; receiving scope on every operation.
Browser clients use the existing authenticated receiving backend. Remote exposure
requires the existing resource-access authority; this local service does not grant
remote access or replace Cluster fences. Configured identifiers are opaque labels,
not being identity proofs. Retain upstream authentication attribution in the private
binding. No client-supplied actor field is accepted.

Grants: `status`, `publish`, `read`, `acknowledge`, `deliver`. Each operation also
requires a matching scope. Delivery credentials need both `deliver` and adapter
association. Auth failures return 401; grant/scope failures 403. Unauthorized
single-object reads return 404 to conceal existence. Collection reads omit other
scopes. Receiving scope and incident provenance cannot change after acceptance.

## Routes

| Method and path | Input | Success |
| --- | --- | --- |
| GET /v1/status | none | Status (200) |
| GET /v1/contract | none | Contract (200; revision 1.1, a pre-1.1 service returns 404) |
| PUT /v1/incidents/{producer_id}/{incident_id} | IncidentInput | Acceptance (201 first, 200 update/replay) |
| GET /v1/incidents | optional producer_id, processing_state, cursor, limit | IncidentPage (200) |
| GET /v1/incidents/{producer_id}/{incident_id} | none | Incident (200) |
| PUT /v1/incidents/{producer_id}/{incident_id}/acknowledgments/{request_id} | empty JSON object | Acknowledgment (201 first, 200 replay) |
| GET /v1/deliveries | optional adapter_id, state, cursor, limit | DeliveryPage (200) |
| POST /v1/deliveries/{delivery_id}/claim | ClaimInput | Claim (200) |
| PUT /v1/deliveries/{delivery_id}/receipt | ReceiptInput | Delivery (200) |

Identifiers match `[A-Za-z0-9_-]{1,128}`. Limits default to 50, maximum 100.
Cursor is an opaque positive row sequence; do not parse or reuse across routes.
Collections are ascending creation order, bounded and not snapshot-isolated.
Concurrent insertion appears on subsequent pages. Retention can remove old resolved
incidents; applications needing archival evidence keep their own safe receipt.
Incident filtering accepts `open` or `resolved`. Delivery filtering accepts `pending`,
`uncertain`, `delivered`, `failed`, `withheld`; absent filter includes all. Adapter filtering
must be within the authenticated adapter association.

Request bodies are limited to 16 KiB. Unknown fields and invalid shapes return 400,
oversized bodies 413, unsupported media types 415. Errors are safe Error objects;
no raw exceptions. Clients use bounded connection/request timeouts (recommended
2/5 seconds). Unavailable connection, timeout, invalid response or HTTP 503 never
means acceptance, health or permission. HTTP 500 is a safe internal-error response.

## Projection and version ordering

IncidentInput carries stable producer/incident/operation IDs, receiving scope,
phase, resource reference, severity, safe problem code, summary/action, source and
update times, processing state and `work_preserved`. Summary (1–280 chars), action
(1–500 chars) are plain text with no control characters. They are never commands.
Resource reference is an opaque catalog identifier, never a private path/endpoint.
Problem codes are a closed allowlist including provider, worker and observation
failures. No HMK source rows, raw provider responses, session history or credentials.
Session association is deliberately absent until a receiver can verify it.

Source times cannot be in the future (60-second clock allowance); updated time
must be at least source time. Service `accepted_at` and `observed_at` report service
acceptance, not external worker liveness. `freshness` evaluates accepted observation
age against configured freshness_seconds; stale never clears producer state.
Producer revisions increase monotonically and only source changes increase them.
Same revision and canonical JSON content returns the original acceptance receipt.
Lower revision returns 409 `stale_revision`; different same-revision content returns
409 `revision_conflict`. Provenance/operation/scope/source time are immutable.
Resolution cannot reopen under the same incident ID. A recurrence uses a new
incident ID (e.g. new producer dispatch ID), retaining the stable operation ID.
Late open updates cannot overwrite resolution. Every acceptance is durable before
response. A lost upsert response can safely be retried with identical content.

## Delivery and acknowledgment are independent

The service creates one intent per incident state transition and configured
scope/adapter, transactionally with acceptance. An open incident that becomes graver
than every open intent it already has for that adapter gets one more, with its own
ID and the projection of that moment, whatever became of the earlier ones: at most
one per severity, so going up and down tells each height once. Other repeated
observations or revision changes within the same processing state create no new
notices. In the same transaction the service withholds the earlier open intent if
nobody claimed it: `withheld` with no request and no receipt means that a graver one
of the same incident replaced it, and at most one open intent per adapter waits. A
claimed one is never changed. Open and resolved
notices have distinct IDs. Receivers render the intent's captured projection so
later revisions cannot turn a queued open notice into an unlabelled resolution.

Every open intent counts as told at its severity, also a withheld one: the service
makes no second one of that severity while the incident stays open. So a receiver
closes an open intent without sending it only when it will never be due: the
incident ended, or its captured severity is not one this receiver tells. When only
the current severity is too low, the receiver leaves the intent pending, silent and
unclaimed. If the incident rises again, that intent is sent then, with the grace
still counted from its creation; it ends withheld if the incident ends, or if a
graver one replaces it.

ClaimInput has `request_id` only. The atomic first claim persists state `uncertain`
and attempt ID BEFORE returning `dispatch_allowed: true`. Every later claim,
including the same request ID, returns `dispatch_allowed: false`. A lost claim
response therefore sacrifices dispatch availability to prevent a duplicate send.
Claim IDs are scoped to a delivery; the first adapter actor owns the attempt.
No lease expiration, restart, read or reconnect grants a second send.

ReceiptInput contains `request_id`, outcome (`delivered`, `uncertain`, `failed`,
`withheld`), optional safe opaque `message_ref` and `destination_ref`. `delivered` requires both
references and represents external API acceptance, never human reading. Only the
claim's authenticated actor/adapter can record its receipt. Exact receipt replay
is idempotent. An uncertain receipt can be reconciled to delivered/failed; a final
receipt cannot change. Failed means definitively not accepted but never authorizes
a retry. A new recovery protocol would require a separately versioned operation.

### Revision 1.1: withheld

`withheld` is a final delivery state for a notice that was deliberately not sent. It
is not a failure: no external send was attempted. It has two origins: the service
replaced an unclaimed open intent with a graver one, with no request and no receipt;
or a receiver decided not to send it (for example a silent resolution, or an incident
resolved within the receiver's grace period) and says so in a receipt. That receipt is
`{"request_id", "outcome": "withheld", "withheld_reason"}`; `withheld_reason` is
required, is a bounded safe code matching `^[a-z][a-z0-9_]{0,63}$` (e.g.
`resolution_silent`, `resolved_within_grace`, `already_resolved`,
`daimon_handles`), never free text, and is the receiver's own vocabulary.
`message_ref`/`destination_ref` are rejected with it, and `withheld_reason` is
rejected on any other outcome (400 `invalid_request`). Like delivered/failed it
can follow `uncertain`, is never re-dispatchable, exact replay is idempotent and
any different receipt returns 409 `receipt_conflict`.

Delivery-health accounting counts only `failed` as a failed delivery; `withheld`
is counted separately and never as a failure.

Discovery: `GET /v1/contract` (grant `status`) returns `Contract` with
`contract_revision` (`"1.1"`), `receipt_outcomes` and `delivery_states`. A
receiver sends `withheld` only after that response lists it. A pre-1.1 service
answers 404 `not_found`; the receiver then keeps the v1 behaviour (`failed` with
no references) and records the real reason locally. Pre-1.1 `failed` receipts
from such receivers remain accepted unchanged and are not backfilled.

Compatibility: Status, Claim and existing responses keep their v1 shape. Only a
delivery that a receiver or the service withheld carries the new state. The service
does it by itself when an incident becomes graver, so every consumer that reads
deliveries or incidents (which embed deliveries) must adopt the revision 1.1 schema,
also where no receiver sends `withheld`. Service storage migrates to SQLite `user_version` 2 on first
start (deliveries table rebuilt to admit `withheld`, rows and sequence
preserved); a pre-1.1 binary refuses version 2, so the service is repaired
forward: an older copy would forget later claims and allow a second send.

Acknowledgment is keyed by authenticated actor and request_id under the incident.
Replay returns its original time, including after resolution. Another actor's same
request_id is independent. Acknowledgment does not assert human reading, delivery,
processing completion or recovery. Incident responses retain independent arrays
of acknowledgments and deliveries; processing remains producer authoritative.

## Health and persistence

Status reports service time, observer records and freshness. No observer means
`unobserved`; a stopped observer becomes `stale`. Each observer observation includes
source state and source time, distinguishing stale/unreadable source from stale
observer. An unavailable service cannot certify itself: independent receiving
supervision must detect connection failure. Production observation uses the safe
HMK boundary and never dispatches source work. Observation ingress is operator
only and documented separately; it is not a browser operation.

Operator lifecycle extension: `POST /v1/observers/{observer_id}/retire` accepts
`ObserverRetirementInput` and returns the unchanged `Status`. It requires the
existing `observe`/`status` grants and exact observer/scope associations. Explicit
idempotent retirement removes only health registration; it does not recover work,
delete incidents or erase acknowledgments/delivery receipts. The observing
supervisor must be stopped first. See the operator runbook for the corresponding
owned observation-incident resolution and retained-state reconciliation.

SQLite transactions, full synchronous commits and migrations preserve acceptance,
acknowledgment and uncertain attempts across process death. Backups use SQLite's
online backup API and integrity verification. Retention never purges open incidents
or pending/uncertain deliveries; admission fails with 503 `capacity_exceeded` when
configured limits are reached, rather than discarding live work. Receivers must
show failures explicitly. Installation is separate from real receiving acceptance.

## Executable fictional development

`python3 scripts/fixture_server.py --port 8791` starts the compiled service with
an isolated temporary database and privately generated development credentials.
The process prints only the directory reference. Source `client.env` there to
load credential references; no credentials are printed. `fixtures/` contains
fictional open/resolved projections and success/denial/stale/conflict/unavailable/
uncertain examples, plus revision 1.1 `contract`, `withheld` (Delivery after a
withheld receipt) and `receipt_conflict` examples. These are protocol examples, not production delivery evidence.
Run `python3 tests/http_contract.py` for executable HTTP/process acceptance.
