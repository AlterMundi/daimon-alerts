# Installation, supervision and recovery

Build `cargo build --release --locked`; retain the exact source commit, executable
SHA256 and Cargo.lock. Select local loopback capacity and operator scope from the
receiving capability map. The core runtime has no Python dependency. HMK projection
observation uses Python's standard library and the existing HMK classifier/API;
Sessions already uses Python. These adapters avoid reimplementing maintained
producer/authentication contracts in another language.

Use an owner-only config/state directory, umask 0077. Service JSON requires
`database`, `listen`, positive `freshness_seconds`, `max_incidents` (at most 100000),
`retention_seconds` (at least freshness), `actors` and `routes`. Actors contain
`actor_id`, SHA256 of a random >=32-byte token in `token_sha256`, `producers`,
`scopes`, `adapters`, `grants`. Routes contain `receiving_scope`, `adapter_id`.
Keep actual values in private overlays; never commit them. Never reuse a producer
credential for a browser or another being. Token revocation/replacement requires
an Alerts-only process restart; it does not affect producer work or Telecodex.

Choose the core `freshness_seconds` for the longest installed observation
cadence, including the probe deadline and scheduler coalescing. For example, a
finite observer scheduled 60 seconds after completion, with a 45-second service
deadline and the default 60-second systemd timer accuracy, needs a window greater
than 165 seconds. A 30-second window falsely reports stale between healthy runs.
The CompAII receiving core uses 180 seconds after the 2026-11-09 reconciliation.
Other installations must inspect their actual cadence rather than copy this value.
An unavailable observer still becomes stale after that bounded window. This
changes heartbeat freshness only: a current heartbeat never resolves pending
producer work, unhealthy source state or a retained delivery outcome. Keep
`retention_seconds >= freshness_seconds`. Restart only the independent Alerts
core after changing its private configuration; retain database, outbox and grants.

Install the selected executable and scripts under an immutable operator release
directory, then atomically select `current`. The provided systemd user units are
examples with resource limits. Install/enable only within the authorized receiving
operation. No global Stop is needed for this independent service. Preserve the
existing Telegram consumer, its SQLite store, native goals and conversations.

Observer JSON selects `base_url`, `token_file`, `state_dir`, `hmk_source`, bound
`inbox`, `inbox_binding`, `worker_state_dir`, `producer_id`, `observer_id`,
`receiving_scope`, `resource_ref`, `source_freshness_seconds`, `stalled_seconds`
and optional `worker_unit`, `interval_seconds`. Grant the observer `publish`,
`observe`, `status` and its exact producer/observer/scope associations. Pin the
HMK source containing `provider_status.safe_projection`. Observation never calls
processing, resolves an HMK incident, changes providers or records Telegram
acceptance in the HMK journal. The read-only Inbox facade refuses missing files
and mismatched bindings. HTTP revisions are persisted in the exporter journal
before ingress; restart/lost acceptance safely republishes the same content.

`PUT /v1/observers/{observer_id}` is an operator-only route. Its strict input is
`receiving_scope`, nullable Unix `source_at`, and `source_state` (`healthy`,
`worker_stopped`, `worker_stalled`, `observation_stale`, `observation_unreadable`).
Authentication supplies the observer producer association and scope. Response is
Status. Observer health is distinct from authoritative processing: a pending
provider incident remains open even with a healthy fresh observation route.
Worker running receipts are not liveness proof. Configure the actual supervised
worker unit to detect absence; without one, only source age/stall is observed.
Finite worker completion is not a failed daemon: choose the unit semantics and
freshness policy for the actual producer launcher.

For `memory_runtime.py` supervised by HMK's finite service, select
`worker_mode: "oneshot"`, `worker_unit: "hmk-memory-worker.service"` and
`worker_systemd_scope: "user"` (or `"system"` for a system manager). The observer
checks LoadState, Type, ActiveState, Result, ExecMainCode and ExecMainStatus.
A finished run that systemd counted as success (`Result=success`) with an
idle/pending receipt is observable whatever its exit status: a unit whose
`SuccessExitStatus` includes 2 (work remains) reports `Result=success` and
`ExecMainStatus=2`. Exit 2 that systemd counts as a failure (`Result=exit-code`)
with a pending receipt also preserves pending work and is observable.
Its provider incident remains open. Systemd may discard successful invocation
metadata after a unit becomes inactive; a fresh idle/pending HMK receipt is then
required, and no invocation is inferred from the unit alone. Exit 1, signal death
or an inactive unit with a running receipt requires attention. Missing/mismatched
supervision is unreadable, and so is a failed, incomplete or timed-out
`systemctl show` reply. A read with a part missing never declares recovery: an
incident that is already open neither closes nor changes on it, and only a
complete healthy read closes it. Nor does it hide a confirmed failure: a failed
run that the unit confirms is reported as worker_stopped even while the receipt
cannot be read.

The receipt is read by one pure function, `read_receipt`. From the raw receipt
and the configuration, it returns either a complete valid reading or
"unreadable", and nothing is written or decided before it returns. Only a valid
reading may update `blocked-phases.json` or close an incident.

- Required: `schema` and `updated_ns`.
- Required: `state`, one of `running`, `idle` or `pending`, the states DMK's
  worker writes.
- Required: `phases`. Each phase is `capture`, `organization` or `index`, with a
  `state` of `idle`, `complete`, `pending` or `deferred`.
- Optional: a phase's `reason_code` and `alert_id`.
- `started_ns` is required when `worker_daily_utc` is set.
- No phase at all is valid only while `running`, at the worker's first checkpoint.

A run in progress is not evidence of recovery, so it never closes an open
incident; the incident it holds stays open. A oneshot worker is judged when its
unit is no longer active and the receipt is finished. A continuous worker is
judged once a phase has finished.

An open incident closes only on a finished valid reading whose `updated_ns` is
later than the incident's `source_at`. `source_at` is in whole seconds on this
host's realtime clock, the one DMK uses for `updated_ns`, so it counts from the
following second. A receipt written before the incident opened therefore never
closes it. A stored incident without a usable `source_at` closes on any
finished valid healthy reading, as before. A `blocked-phases.json` that is not
a list of phase names is unreadable, like the receipt. Receipts may be up to
1 MiB, which leaves room for hundreds of set-aside batches.

An operational outbox that is not created yet makes a healthy observation
unreadable, but never replaces a confirmed failure. Receipt age still detects
overdue observation; an active timer does not certify the last worker invocation. Select freshness
for the actual authorized cadence, including expected maximum runtime and grace.
The observer never starts the worker or retries a request.

An absent first worker receipt is explicitly unobserved, including a valid bound
journal whose operational outbox has not yet been initialized. The observer never
creates either HMK artifact. The existing v1 observation-unreadable projection
has a specific not-started/unobserved summary, nullable source time, and private
observer status `observation_kind: "unobserved"`. A failed loaded service before
the first receipt reports worker_stopped with a launch-failure summary instead.
Malformed bindings/journals remain unreadable; their errors are never projected.

For an authorized daily calendar, select `worker_daily_utc: "00:00"` and a positive
`worker_cadence_grace_seconds` (at most 86400). After that grace window, a worker
receipt whose `started_ns` predates the expected invocation reports stale. Its
summary says what was measured, that no run started at the expected daily time,
and names no cause. Receipt updates alone cannot hide a missing run. A run that
stopped without finishing and also missed the day's start says both. This is the
notice that covers a worker timer that was switched off or lost: the observer
does not read the timer, so a stopped timer shows up at the first expected run
that does not happen, at most a day plus `worker_cadence_grace_seconds` later.
Capture resumes from its cursor, so the delay loses nothing.
These cadence fields join the immutable observer binding. This selects observation
policy only; it installs no HMK timer and initiates no recovery or paid request.

## Retire a completed observation fixture

Stop and disable only its selected observation supervisor, then run
`observer.py --config PRIVATE_CONFIG --retire`. The exclusive state lock refuses
an active writer. The helper resolves only its own observation-liveness incident
with an explicit retirement summary, preserves source work and all delivery/ack
receipts, and removes its health registration. It never declares source recovery.
Retired state refuses ordinary ticks until explicit reconciliation; restart does
not silently reactivate a completed fixture.

The operator-only `POST /v1/observers/{observer_id}/retire` takes the closed
`ObserverRetirementInput` (`receiving_scope`) and returns the existing `Status`.
It requires `observe`, `status`, exact observer producer association and scope.
Repeated retirement is idempotent; incidents and delivery intents remain intact.
If no active observers remain, status is `unobserved`, not certified healthy.
This additive v1 route needs no database-format migration. Older cores refuse it;
retain their accepted state and install the qualified compatible successor first.

## Capture before the HMK journal

`scripts/capture_supervisor.py` wraps the existing selected HMK capture API. Use
it only for already-authorized hook events and source binding, preserving their
admission boundary. It reads the small native event envelope with a bounded input wait and writes
the selected source hash and event in the first private durable intent before
starting a bounded synchronous child; it imports no model or canonical-memory writer. Only the
original capture handler reads the selected transcript and writes its existing
inbox. Payloads, transcript paths, source text, credentials and exception messages
never enter the supervision ledger or public projections.

Initialize the private ledger with `--initialize --state-dir ...
--binding-sha256 ...` before installing the selected wrapper. Initialization
records only the selected binding; it does not certify capture or preserved work.

Supply `--binding`, exact file `--binding-sha256`, pinned `--handler-source`,
private `--state-dir` and `--timeout-seconds`. Timeout must fit the native hook's
deadline including wrapper startup, input wait and durable writes. Codex0.163.0
(and the inspected selected source93e7cf5) caps SessionEnd/Interrupt at3seconds,
default1second, and runs SessionEnd synchronously even when marked async. Stop
has a separate budget. Do not apply Stop's30-second child/45-second outer budget
to SessionEnd: Codex kills the supervisor first, hiding its child outcome.

Configure SessionEnd outer3seconds and child1.5seconds. The supervisor also
recognizes terminal payloads, caps their child at1.5seconds and reduces the
remaining budget by input/intent elapsed time, reserving0.5seconds before Codex's
hard cap for final receipt/cleanup. Stop budgets remain unchanged. This is not a
hard filesystem latency guarantee: startup, lock wait or fsync can still exhaust
the native deadline. Verify a real native SessionEnd, exact source reconstruction
and a deliberately slow child. A zero exit or absence of warnings is insufficient.

The2026-10-14 container observations (outer10seconds for SessionEnd) are historical,
not compatible settings for this selected Codex. They do not establish current
receiving acceptance on other hosts. Native kill leaves a durable started intent
only if that write completed; after its deadline the observer reports uncertainty.
An attempt retains identity, not transcript bytes. Failed capture must remain
visible and recover explicitly through the original bound source and native DMK
APIs; do not claim preservation, silently skip bytes, launch detached recovery or
replay human/model input. Stop capture remains installed and independent.
Failed/unknown attempts are retained. The128-attempt ledger prunes terminal
success/skip entries; resolved failures remain at least24hours. Admission cannot
silently discard unresolved gaps. Missing/unreadable supervision remains explicit.

Configure the observer's optional `capture_state_dir` and
`capture_binding_sha256` for read-only gap projection. These join its immutable
binding; adopt a new private observer state and preserve the existing projection
revisions/accepted receipts when explicitly adding this route. The HTTP schema
is unchanged: capture incidents use closed safe codes, stable attempt IDs and
`work_preserved: false` until explicit evidence-based source recovery.

Stop only the selected observer, retain its private config, and prepare a new
config differing only in `state_dir` and the two capture fields. Run
`observer.py --config NEW --adopt-capture-from PRIOR` before selecting the new
config/release. This helper refuses a live observer lock or any other binding
change, verifies a SQLite backup, preserves revisions and source incident state,
and leaves the original state available for software rollback. Restart the
observer after adoption; neither migration nor rollback dispatches producer work.

`capture_supervisor.py --project --state-dir ... --binding-sha256 ...` reads only
the supervision ledger. A later successful hook does not automatically resolve
older gaps. After explicit source recapture, select the retained failure and
confirmed matching recovery via `--resolve-attempt ID --recovery-attempt ID
--state-dir ...`; the helper requires the same source/event/binding and later
successful capture. This records resolution without invoking processing. It
does not authorize paid retries, source-scope changes or native goal resumption.

If the ledger is full, use `--recover-attempt ID` with the same supervisor
arguments and original selected hook metadata on standard input. This is a
foreground operator command. It verifies the same binding, session and event,
uses the existing capture handler, and allocates one private recovery intent
attached to the existing expired identified gap. The ordinary 128-slot limit
and retention stay in force. A completed capture is committed before resolving
the original incident, preserving both receipts; rerunning after that point
reuses the evidence without calling the handler. A failed or uncertain recovery
intent requires inspection. Verify the original incident becomes resolved at a
higher accepted revision and check the source bytes through the receiving inbox.

When recent resolved attempts still fill the ordinary ledger, run the
foreground control `capture_supervisor.py --archive-accepted --state-dir ...
--observer-config ...`. Use the existing receiving observer configuration. The
command compares the bound observer's accepted projection with the exact local
terminal receipt. Accepted files move unchanged to the private
`accepted-resolutions` directory. Unaccepted and open attempts stay in place.
The archive holds at most 128 accepted files and retains the existing 24-hour
local period. This does not acknowledge or remove Alerts history, perform
capture or modify the observer.

A forward reader can reach end of file after retaining a closed turn with no
verifiable scope. Its bytes remain in the native original, and the source
still has an open capture incident. Later hooks keep reading authorized new
turns. When the reader again reaches end of file with that source's retained
scope gap, supervision links the observation to the existing open incident
without allocating an additional unresolved slot. A linked observation cannot
serve as recovery or exclusion evidence. Other failures and uncertain attempts
retain separate receipts.

A verified scope exclusion is different from recovered source bytes. Reinvoke
the selected capture handler under the unchanged binding; a matching later
`skipped` attempt must retain a closed exclusion reason. Then use
`--exclude-attempt ID --recovery-attempt ID --state-dir ...` explicitly. The same
source, event and binding and later observation are required. Legacy skipped
receipts without an exclusion reason are insufficient. The resolved failure
retains its original reason, recovery reference and `source_excluded` resolution
kind. Its projection states that the source was excluded and keeps
`work_preserved: false`; no inbox, canonical record, paid dispatch or native goal
is created. Deploy the updated projection reader before issuing exclusions so
an older observer cannot mistake them for captured bytes. Runtime rollback must
retain a projection reader capable of rendering existing resolution kinds.

Attempts killed before source/event identity was recorded cannot be matched to
later successful or skipped operations. Keep those incidents open unless
independent operation evidence establishes their identity; this command supplies
no generic dismissal or timing-based guess.

Default behavior remains continuous user-service observation. Changing mode or
manager changes the retained observation binding: select a new private observer
state directory and reconcile any prior observation incident explicitly. Preserve
existing journals, revisions and delivery receipts. No HTTP contract change is
needed for finite-worker support.

Check `systemctl --user status daimon-alerts.service daimon-alerts-observer.service`,
then authenticated GET /v1/status and private observer `status.json`. The observer
is independently supervised, has no dependency that stops it with Alerts, and
records `service_state: unavailable` when HTTP is lost. Receiving adapter likewise
persists independent service and notification-route state. If both observers stop,
a separate receiving health consumer must expose its stale heartbeat; never use
the unavailable service to certify its own health.

## Backup and rollback

`daimon-alerts backup PRIVATE_CONFIG NEW_DESTINATION` uses online SQLite backup and
`PRAGMA integrity_check`. It refuses an existing destination and never migrates the
source: the copy keeps the schema version the database had. Retain checksums and
bounded rolling snapshots (operator policy, e.g. seven daily copies) outside the
service state directory; permission/access follows the existing backup route.
Backup restores must not overwrite later live receipts: stop only the Alerts
service, preserve current DB/WAL/SHM, verify the selected snapshot, restore with
owner-only permissions, start, and inspect known incidents/uncertain attempts.
Reconcile later external sends before any action. Producer journals stay intact.

Releases come only from `alerts-YYYY.MM.DD.N` tags on main. `scripts/alerts_release.py`
builds one immutable directory per tag under the operator releases root (the
tag's `scripts/`, optionally the core executable built from the same tag with
`--cargo`, and `release.json` with the commit and every file's SHA256). When no
core input changed since a built release (only `scripts/`, `tests/`, `docs/`,
`deploy/` or `.github/`), `--core-from TAG` instead copies that release's
verified core executable and records its tag, commit and SHA256 under
`core_from`, so a script-only release needs no new Rust build. Then
`select` moves `current` (keeping `previous`) under a release lock. Each
`--check-unit` runs once (a finite observer) or is restarted (the core) after the
switch, and counts only when that new run succeeded. Selection only goes forward:
when a check fails the new release stays selected, `history.jsonl` says `failed`,
and the repair is a newer release. None is selected after a newer tag, below the
highest `database_version` already selected, or without a core over one that has
it. There is no `rollback`: to return to earlier code, tag it as a new release.
A `started` line with no final one is an installation cut short: its release may be
current with checks unseen. Run those units by hand or select a newer release,
since `select` of the current one answers that it is already current.
`gc` keeps only current and previous (their release.json stays in `retired/`),
`status` reports the tags and whether their files still match. Units and
observer targets name paths under `current/`, so a release switch never changes
an observer binding. Release directories are never edited; a fix is a new tag.

Moving an installed observer onto that layout changes its adapter paths once.
`service_monitor.py --refresh-code-to NEW_CONFIG` accepts only that change: the
same targets in the same order, where each changed `command`/`receiving_command`
differs only in absolute adapter script paths with the same file name that exist
in the new root. Incidents, counters and authority stay byte-for-byte, nothing is
published, and the retained `code_only` relocation receipt lets a lost reply be
resumed. Stop the observer's timer while switching and select the new config in
the unit in the same step.

To return to earlier code, tag it on main as a new release and select that.
Never restore old state merely to return to earlier software. Migration
v1 is transactional; a future unsupported version refuses startup. An online
verified snapshot taken before a migration serves only against loss of the data,
never to return to an earlier release; delete it once the service is confirmed.

Migration 2 (contract revision 1.1) runs transactionally on the first start of a
1.1 core: it rebuilds the deliveries table so its state constraint admits
`withheld`, copying every row with its sequence and the AUTOINCREMENT high-water
mark, and sets `user_version` 2. No receipt is rewritten or backfilled. The core
takes its listening address first, so a start that cannot serve does not migrate.
A pre-1.1 core refuses `user_version` 2, so once migrated the service is repaired
forward, not rolled back. Limit: a new core that fails before it migrates, for a
reason other than its address, also leaves Alerts down until that repair. Do not restore a copy taken before the migration once
the service has run: it forgets the later claims and receipts, and those notices
would be allowed out again. Preserve observer projection revision
state and receipt/reconciliation evidence on software rollback.

Retention prunes old resolved incidents only if no pending/uncertain delivery
remains. It runs on new-incident admission and bounds retained incidents. Live work
is never evicted; admission cap returns 503. Acknowledgments are capped at 100 per
incident; observers at 100. Delivery intents are bounded by incident transitions
and <=100 configured routes. Inspect capacity rather than silently increasing it.
Fictional testing and idle resource measurements do not prove production delivery.


Capture identity atomicity: for a valid selected native envelope, the first
attempt already contains its source hash and event. Killing the wrapper after
that first durable write preserves enough identity for later matching recovery;
there is no empty-attempt → identity-update interval. A missing or unclosed input
pipe times out visibly, without calling the capture handler. This does not claim
observation before Python starts or before the first durable write, and cannot
retroactively identify legacy attempts that lack metadata. The bounded input
failure retains `input_timeout`; deploy the compatible observer reader with the
wrapper. Source text and raw event payload remain absent from the attempt ledger.

## Explicit disposition of an unidentified historical capture

Only after an explicit human decision, `capture_supervisor.py --state-dir PRIVATE
--dismiss-unknown-attempt EXACT_ID --reason 'EXPLICIT REASON'` closes an expired
first intent with no event and no source identifier. It refuses a live or
identified attempt; those require their actual recovery workflow. The retained
attempt becomes dismissed with its previous state/reason/timestamps and disposition.
The same incident projects resolved with work_preserved=false and an explicit
unknown-preservation summary. It does not claim capture, exclusion or success.
Repetition with the same reason is idempotent; a changed reason is refused.

Deploy the compatible capture projection reader in the existing observer before
using this control. Keep source bindings and its projection database unchanged;
verify the same accepted incident reaches a higher resolved revision. Old readers
cannot interpret dismissed. No acknowledgment, raw core database edit, source
replay or new monitor is involved. The existing bounded attempt lifecycle keeps
this terminal disposition for at least24hours before eligible pruning; durable
service history follows its receiving retention contract.

### Compatible Matrix reader recovery

The Matrix probe validates the live native process gate, required reader roster,
credential validity, authority epochs and wire support. A recovered selection
retains its historical view/package fingerprints as provenance. Do not require
those fingerprints to match a compatible replacement: the native startup recovery
already authenticates its local binding and invalidates changed policy/contracts.
A software update alone must not create a false reader outage or demand another
whole-group selection. No inbox read, message retry or model action is involved.

Use the supported compact `runtime.status(view="receiving")` for this readiness
probe. Full retained-history projection is unrelated to current reader health and
must not consume its eight-second deadline. The view is part of the retained
read-only token binding; it replaces one prior read token without growing a log.


## Live DMK embedding observation

For a receiving DMK worker with an explicitly selected embedding profile, the
existing observer accepts an optional `embedding_probe` command array. Use the
same receiving interpreter and DMK runtime/profile as the worker. Run
`scripts/dmk_embedding_probe.py --runtime-scripts <scripts> --profile <profile>`
as the receiving owner. It submits synthetic text in query and passage modes
and checks finite vectors and a matching dimension in the selected index using
read-only SQLite. An empty eligible corpus may have no vectors. This check does
not certify full historical index coverage. Rebind and reverify the command
when the worker's runtime or profile path changes.

The observer samples at most once per five minutes with a 45-second command
deadline. It retains one private sample and uses the existing durable incident
publisher. One missed sample is retained as unhealthy and opens no incident,
because a loaded host can miss a deadline; a second consecutive miss opens it,
dated from the first. Repeated failures keep the same incident. A passing live probe moves
that incident to resolved. The worker's indexing and backup alerts stay separate
and require their own producer evidence. The probe never submits memory text,
runs capture or backfill, or selects a provider. Explicitly bound external
embedding spaces use one synthetic request per mode at this cadence.

Use a bounded transient service for a memory-heavy local encoder. Size it from
the measured peak and enforce a deadline shorter than the enclosing command,
such as `RuntimeMaxSec=40s`, measured while the host is loaded.
Keep the preexisting observer's own memory cap. If a binding is intentionally
retired, retire its observation through the existing owner control before
removing its configuration. Preserve the observer journal, publisher state and
worker cursors on rollback. For approved model replacement, qualify and backfill
the new space alongside the former one, then verify matching worker and retrieval
configuration before declaring restoration.


For offline recovery, use DMK's maintained `embedding_health.py` as the
`embedding_probe` command. It verifies a synthetic ranking and semantic
retrieval, and can rebuild at most 16 stale or missing vectors from current
canonical records per pass. The existing observer owns cadence and incident
identity. Use one replaceable, owner-private receipt and point the existing
restricted Reports projection (`dmk_reports_health.py --embedding <receipt>`)
at that file. Reports carries a bounded state and the actual observation
timestamp, excluding model paths, provider details and record contents. The
selected window is 375 seconds for the five-minute probe, including scheduling
and execution grace. Reports can show an unhealthy embedding service even when
the worker is idle or an unrelated worker alert has resolved.

An operator can select up to two independent manual receivers using
`named_embedding_probes`, a map from stable receiving names to the same
bounded command format. Each name has its own five-minute sample, operation,
and incident. A failure for a named receiver leaves the primary receiver's
sample intact. Give the command only its existing owner-scoped health route.
Use the name consistently: removing a command is not evidence of recovery.

### Daily memory review coverage

A fresh worker receipt distinguishes a source context limit, an unresolved
request and blocked consolidation. The underlying byte counts and request
evidence stay in the owner's worker receipt. If the worker profile selects
sleep triage, a healthy observation requires that cycle to report it caught up.
An idle capture phase alone does not establish memory consolidation.

The existing critical-service observer can select a `dmk_lifecycle` target
per body. Its operator-selected command accepts only a closed
`dm.monitor.dmk-lifecycle/v1` response. The supplied
`scripts/dmk_lifecycle_probe.py` uses the existing preventive SysOps transport,
validates its inventory, and reads only the selected timer, worker, profile
and bounded worker receipt. For paired review it also reads which native
thread the enrolled conversation's latest turn used. It never reads
conversation text or the memory store, starts a worker or invokes a provider. Use the receiving systemd scope
and a private operator-owned SysOps inventory. Extend the current observer
binding through `--extend-to` so existing incident revisions are preserved.

Never edit the selected configuration in place to add a target. Write the new
selection beside it and run `--extend-to`: a selection that does not fit is
refused there, with the reason in `detail`, and the running observer keeps the
earlier one. A refused selection in use stops every check, not only the new one.

A missing review schedule, unreadable or stale evidence, and an incomplete
review are separate observations. Healthy requires a fresh worker receipt
with capture, organization, indexing and backup evidence. The live embedding
probe is still independent. An idle worker does not prove that a particular
conversation was authorized, captured, or has retrievable memories. For
initial adoption, verify the exact selected local conversation, the receiving
body's authorized review and its actual durable read-back separately.

A companion source binding may narrow capture to one explicit native
`selected_session_id`. The supervisor records an unrelated session as excluded
without retaining its source identity or producing a failure notice. Recovery
must still use the original matching binding and event.


For paired-only receivers the same probe follows `dmk-paired-sleep.timer`
and its service when the ordinary DMK worker is unscheduled. It checks the
actual timer trigger against the service start, fresh matching capture and
review receipts, and evidence of an eligible classified page. An enrollment,
a manually prepared receipt, or the first empty scheduled run cannot clear a
review gap. A subsequent quiet cycle may retain an earlier classified packet as
qualification. Having no new dialogue is normal: a caught-up, fully captured
cycle with no eligible input is healthy when the probe can also verify the
paired source. For that, the paired profile's `conversation_db` registry must
show the person's latest turn in the enrolled conversation on a captured native thread:
the bound Codex thread (`binding.json` `selected_session_id`) or a Claude
session the owner explicitly selected with `paired_sleep.py select-claude`
(the session ids in the paired state's `claude-binding.json`). A latest turn on
any other native thread, for example after the general conversation moved to
another harness without a selection, is `dmk_review_source_moved` (error):
paired review reads only captured threads, so new dialogue is not reviewed. It
applies even when earlier packets were classified. A fresh paired or worker
receipt blocked with DMK's `native_source_unselected` reason maps to the same
error. A review that is only slow (`dmk_review_cycle_limited`, warning) never
hides this: the probe looks at the source first.

The probe also compares dates. When a completed turn of the person has waited more than 25
hours since it ended with no capture after it, the state is
`dmk_review_nothing_new` (error). For a worker without a paired profile,
`--conversation-db` names the body's conversation store and all its completed
turns of the person are compared. A comparison that cannot be made is
`dmk_review_source_unreadable` (error), and one that nobody configured is
`dmk_review_source_not_compared` (warning): neither clears a gap, and nothing
reads as healthy or slow without a comparison. An enrolled conversation
that is not in the store is unreadable, not quiet. The one exception is a capture
paused on purpose, whose work was handed over. An answer that the new
core gave and the Gateway only wrote down is not counted, by the mark that the
Gateway leaves with it (`newcore-turn:` in its native messages). A turn is the person's
when the Gateway linked a message to it (`conversation_inputs`, `incoming_updates`, or
an instruction in `interaction_instructions` that no other session wrote): an internal
notice runs on the same account and has none, so a conversation where only notices ran
is quiet. A message added while a notice runs is linked too. The probe asks whether the
link exists and reads no message. A store that keeps none of these tables is unreadable,
and so is one where the author of a linked instruction cannot be told.
A linked message that the capture excludes, or activity of a conversation outside its
selection, can still show this state.

The service delivers once per incident and state. So an error of this review
that begins while another notice is open closes that notice, saying that it is
replaced and nothing recovered, and opens its own incident. It begins when it was
not seen since the last healthy review, nor in the last 25 hours: a state that
repeats, or that shows only while the daily run is in progress, is delivered once.
These gap states belong to the retired capture path and leave with its
worker when the last body moves to the new core; the DMK conversation owns that
retirement.

A profile that names a registry whose source cannot be verified is
`dmk_review_source_unreadable` too, whatever earlier cycles reviewed. A profile that
names none keeps the `dmk_review_no_eligible_input` warning on a quiet cycle.
The probe never creates journal files in the owner store. When that worker selects periodic
backups, its same-cycle receipt must also report current protection and at
least one verified baseline.
The same positive paired evidence is required when an existing supervised
worker configures a separate paired review. Its earlier broad-scope receipts
cannot qualify the newly selected conversation. These operational checks do
not certify a canonical memory write.

### Operator profile renewal

A receiving body renews its own finite operator profiles. Its supervising
parent runs the signed renewal while the runtime is stopped, at start and by a
graceful restart once the renewal window opens. That window is the shorter of
seven days and a quarter of the profile lifetime. The critical-service observer
can select one `profile_renewal` target per body, so a failing renewal is
visible well before the profiles expire. Its command accepts only a closed
`dm.monitor.profile-renewal/v1` response.

`scripts/profile_renewal_probe.py` uses the same preventive SysOps transport as
the daily review probe. On the observed body it reads only the public signed
runtime bundle's profile schedule and the body's renewal backoff state. When a
unit is selected, it also reads the last hour of that unit's journal. Pass
`--scope none` for a body that has no automatic renewal yet. The probe never
reads custody, starts a renewal or restart, or sends anything. Without a state
file, no failed renewal has been recorded.

| State | Severity | Meaning |
|---|---|---|
| `profiles_expired` | error | An active profile is past its end |
| `renewal_failing` | error | Profiles are due and the renewal state records failures |
| `renewal_overdue` | error | The window opened more than 24 hours ago and the profiles are still due |
| `admission_renew_repeated` | error | More than one runtime exit with exhausted admission renewal in the last hour |
| `admission_renew_exhausted` | warning | One such exit in the last hour |

Exhausted admission renewal means an `admission-renew-failed`,
`admission-renew-deadline` or `lease-hard-deadline` runtime exit. Failures
recorded before the window opens are stale and are not reported. A body whose
schedule cannot be read is reported as `observation_unreadable`. Confirm that
the transport works before you select a body. Renewal is the body's own
maintenance: recovery lets its retry schedule run, or restarts it through its
owning unit. Never copy or re-sign another body's profiles, and never replay
messages or turns.


### Gateway silence supervision

DaimonGateway gives every pending human message a visible status and stops a
topic's automatic retries after three same-cause failures within 60 seconds. It writes
an owner-only, text-free projection on each pass. A `gateway_supervision`
target reads it from outside the Gateway through
`scripts/gateway_supervision_probe.py --projection <file>`, so the incident is
also raised when the Gateway itself is down or hung (`gateway_supervision_stale`
after 30 seconds without a pass), or `original_silent` when a human message
still has no visible status. A failure storm itself is reported by the
Gateway's topic turn-failure incident, so an open circuit raises nothing here
and a storm is never reported twice. One target yields one incident: it adds no
publications while its state is unchanged, and resolves when the Gateway
reports healthy again. The probe reads no message text
and never changes a circuit, a message or a turn.

Bodies and permits keep their own targets (`http_health`, `https_health_group`,
`profile_renewal`): each opens its incident on the first failed observation,
so with the 30-second observer timer an unreachable body is reported within a
minute.

### Change a daily DMK observation time

After selecting the worker's intended calendar, prepare a private observer
configuration differing only in `worker_daily_utc` (HH:MM). With only that
observer stopped, use `observer.py --config <current> --change-worker-cadence-to
<successor>`, then run its existing service using the successor. The binding
change preserves the observer's state, incident revisions and other evidence.
If startup fails before it can observe, use the same command with the
configuration order reversed. Never restore an older observer database over new
observations. This control does not start the DMK worker.
