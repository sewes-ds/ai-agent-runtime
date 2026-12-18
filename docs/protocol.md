# Local Runtime protocol v1

Transport is a same-user Unix stream socket with length-delimited JSON frames. Each
request carries `protocol_major`, `protocol_minor`, `action`, and a globally unique
`request_id`. Runtime verifies `SO_PEERCRED`; wrapper registration additionally
requires its claimed PID and UID to match the socket peer.

Every frame read/write has a deadline. Ordinary wrapper commands use a 10-second
response deadline. `verify_started` uses 60 seconds because the qualified Phase B
state correlation may wait up to 45 seconds; the client deadline must always exceed
the daemon's bounded verification window. Heartbeats are best effort and have their
own 2-second outer deadline.

Successful mutating responses are stored durably with a digest of the request. A
retry using the same ID and payload returns the original outcome, including after a
daemon restart. Reusing an ID with a different payload is rejected.
`submit_turn` additionally resolves an exact existing `(binding_id,
idempotency_key)` before checking whether the binding is currently idle.  This
lets a caller recover an acceptance lost after durable reservation or TUI
delivery even while that same managed turn makes the binding busy; the complete
input and metadata digests must still match, and no bytes are delivered twice.
`heartbeat`, `control_plane_heartbeat`, `status`, `binding_status`,
`binding_attestation`, `turn_status`, `channel_input_status`,
`submit_channel_input`, `stop_turn`, `prepare_dispatch`, and `outbox_pull` are dynamic
observations or progress operations and are not response-cached. Replaying a
`stop_turn` request with the same ID therefore re-evaluates a durable stop
intent after exact provider-turn evidence becomes available; it never redelivers
an already sent or ambiguous stop key. Outbox event IDs and CUS receipts provide
durable delivery idempotency; an unacknowledged event remains in the outbox.

Managed Codex turns correlate only after the qualified rollout contains both a
post-baseline `task_started` record and a user-message digest matching the exact
accepted input. Runtime hashes that message in memory and never retains prompt
text from the rollout scanner. A different post-baseline input quarantines the
managed turn as `UNKNOWN` instead of adopting another channel's result. A stop
received before this correlation is durably `STOP_REQUESTED/PENDING_TARGET`;
delivery first records `SENDING`, then `SENT` or `AMBIGUOUS`, and only the exact
provider terminal record changes the turn to `STOPPED`. Qualified Codex
`event_msg.payload.type=turn_aborted` with the same provider turn ID and
`reason=interrupted` is a terminal stop proof. Runtime ignores matching words in
user/tool/harness text and foreign or ID-less abort records. If an older parser
already advanced the durable cursor, Runtime may re-read from that managed
turn's immutable baseline, revalidate the exact byte ranges and rollout
device/inode, and commit `STOPPED` only through a full current-row compare-and-
swap. This reconciliation never rewinds the live cursor, resubmits input, or
redelivers Escape after `SENT`/`AMBIGUOUS`.

`submit_channel_input` is the version-2 single-writer handoff used by a
qualified input-channel adapter after `prepare_dispatch`. It carries the exact
AgentInstance/chat/thread, source event and actor identities plus the normalized
input. Runtime persists the input before returning, reserves the binding through
one cross-channel writer claim, and either delivers it or leaves it `DEFERRED`
in FIFO order behind the current managed/direct owner. An exact source-event
replay returns the same row only when the immutable identity and payload match.
Managed submission and channel submission acquire the same claim transactionally,
so neither preflight order can create two native writers.

Deferred inputs survive daemon and channel-adapter restart. Delivery records
`SENDING` before touching the TUI; restart or an ambiguous transport result makes
that exact input `UNKNOWN` and it is never resent automatically. Qualified rollout
input evidence correlates the provider turn to either the managed owner or channel
owner, never both. Only that row receives the terminal result digest and releases
the claim. Binding/session/spec replacement cancels an undelivered deferred row
instead of rebinding it; disappearance after delivery preserves `UNKNOWN`.
Immediate admission and deferred dispatch use the same durable FIFO head, so a new
event cannot acquire the writer while an older deferred event exists. The enqueue
rollout offset is audit evidence only: Runtime captures a separate post-wait
dispatch offset after acquiring the writer and uses that witness for correlation
and UNKNOWN recovery. Status responses include the exact provider turn once it is
correlated; a provider turn already owned by either managed or channel state cannot
be adopted by the other ledger, even when both prompts have identical text.

### Shared terminal input verification

The Codex and Claude adapters send the prepared UTF-8 input once without
resizing the window. During comparison only, a soft wrap between visible
rows may hide a run of ordinary ASCII spaces or split a word. Match all
rows of the active editor against the entire input in order. Preserve
visible spaces within rows, explicit line breaks, indentation and nonbreaking
spaces. Neither a prefix nor a match in scrollback proves a paste.
Provider-specific checks for compact paste labels still apply.

Require an empty editor before pasting and two consecutive positive
observations with the target and cursor verified before sending Enter once.
The screen cannot prove how many spaces were hidden at a wrap. The original
input digest and subsequent journal evidence remain authoritative for
correlation.

A visual match never authorizes a second paste. Space runs inside the
message remain part of the exact input digest. Do not clear the session,
expire a writer by age or resend an ambiguous input on a timer. Correlate a
completed turn against its journal and the original input before releasing
ownership. If a draft is still visible, investigate its provenance before
any manual intervention.


## Wrapper actions

- `register`: Phase A launch authorization. Inputs include AgentInstance, wrapper
  PID/starttime/UID, cwd, tmux session/pane, and optional resume session ID.
  Runtime independently captures the live `/proc/<pid>/exe` path, device, inode,
  size, mtime and SHA-256; wrapper-supplied data is not trusted for executable
  identity.
- `verify_started`: Phase B verification after the real child starts. Inputs add
  instance/binding IDs and child PID/starttime.
- `child_exited`: terminal wrapper notification with the same composite process and
  tmux identity plus exit code. A missing/mismatched instance is rejected; daemon
  outage cannot change the already determined child exit code.

Unknown binding, unverified resume provenance, config drift, ambiguous identity, and
Codex subprocess mode fail closed.

## Control-plane action

`binding_attestation` accepts an exact binding ID and caller-generated SHA-256
challenge. Runtime re-resolves the sole fully evidenced managed instance and
revalidates its current native session against upstream state before returning
the binding, instance, session, cwd, applied spec, challenge, short expiry and
an attestation-generation digest. It is a fresh server observation, not an OS
identity guarantee for mutually untrusted processes sharing one uid. A session
change after clear/resume changes the generation; stale or ambiguous native
state fails closed.

`prepare_dispatch` is the prompt-free, same-user pre-dispatch barrier used by
the qualified Telegram adapter. It accepts AgentInstance/chat/thread identity
and an optional provider-native session ID already saved for that exact topic,
and returns `ALLOW`, `START_REQUIRED`, `WAIT`, or
`RECYCLE_REQUIRED`. A live process whose applied or launch-authorized digest
differs from current desired state can never receive a new prompt: BUSY waits,
IDLE recycles, and ambiguous or unmanaged state fails closed. Prompt content is
not part of this protocol. Successful decisions include the provider/model
identity the adapter must use when it starts or recycles the local session.
When a saved session ID is supplied, `resume_allowed` is true only when durable
provenance binds that exact session to both the current binding and the current
desired account profile. A missing, foreign, or old-account session therefore
starts fresh; a same-binding, same-account session remains resumable. For managed
Telegram topics, `ALLOW` is not a write lease: the adapter must follow it with
`submit_channel_input` and must not call its legacy direct tmux writer.

`apply_binding` accepts a binding identity and complete DesiredSpec. Before touching
Telegram Agent configuration, Runtime verifies:

- exact AgentInstance and forum chat;
- canonical cwd containment in the configured project roots;
- immutable binding/topic identity and no implicit project relocation;
- provider/account profile safety;
- canonical DesiredSpec digest;
- monotonic revision within the existing generation.

The upstream-created topic key must already exist. Runtime performs a fresh-read
allowlisted patch and publishes it with Linux `renameat2(RENAME_EXCHANGE)`, retaining
the exact displaced file as a private backup. If an independent upstream writer
changed the file between read and exchange, Runtime performs a bounded merge of
new topic keys and unmanaged fields before post-write verification and storing the
local effective spec. A concurrent managed-field change is restored and rejected
as `CONFIG_DRIFT`; it is not retried as an implicit return to Codex. If atomic
exchange is unavailable, the write fails closed. This is still eventual
reconciliation, not a cross-process transaction: sustained contention can exhaust
the bounded attempts. In that case `TopicConfigUnresolvedConflictError` names the
last retained upstream backup, the binding apply fails as `CONFIG_DRIFT`, and CUS
must not retry it as a successful apply from the published candidate; an operator
must inspect the backup and reconcile the upstream topic inventory. A
different generation is rejected from this incremental action and requires
`apply_snapshot`.

The continuous fresh-read watcher records a missing topic key or a changed managed
cwd as `CONFIG_DRIFT`; it never silently recreates the key and managed launch remains
blocked until a successful reconciliation. A non-Codex engine is instead
`UNMANAGED`, while `codex+subprocess` with the correct managed cwd is the distinct
fail-closed `UNSUPPORTED_CODEX_SUBPROCESS` state.

`apply_snapshot` is the only action allowed to introduce a new generation. It
contains the complete AgentInstance desired inventory, one common generation, a
canonical snapshot digest, explicit `unmanaged_bindings`, and explicit
`retired_binding_ids`. Runtime validates all identities, profiles, digests, topic
keys, and inventory coverage before one batched topic-config replacement and one
SQLite transaction. Existing bindings may not be silently omitted. An unmanaged
binding retains its identity and verified local desired profile, but Runtime does not
rewrite its non-Codex engine or authorize a Codex launch. A later observed return to
`codex+tmux` can restore managed operation through fresh Phase A/Phase B verification.
Retirement disables future managed launches and removes the local effective spec,
but preserves binding, instance, and session-provenance history.

An explicit Project path change is carried inside that full snapshot as
`project_relocations`. Each record has a unique relocation ID, immutable Project ID,
old/new canonical paths, and the complete set of configured bindings for that
Project. Runtime accepts it only when every affected binding is stopped and managed,
the target is an allowed existing directory not owned by another Project, and every
binding plus DesiredSpec in the same snapshot adopts the new path. The topic-config
change, effective specs, binding paths, and durable alias/history record commit as
one operation. Omitting this record, relocating only part of a Project, or reusing an
ID with different data fails closed.

This protocol is local execution control, not a public CUS backend API. The CUS
backend remains provider-neutral and talks through its Runtime connector.

`control_plane_heartbeat` carries the exact `agent_instance_id` and refreshes a
durable local sync lease. Successful `apply_binding` and `apply_snapshot` do the
same. If no control-plane contact occurs within the configured bounded window,
`status.control_plane_sync.state` becomes `DEGRADED_CUS_SYNC`; otherwise it is
`IN_SYNC`. The degraded state never blocks a verified LKG launch and never changes
desired state—it prevents a stale control plane from being reported as healthy.

`status` returns sanitized binding source identity, project/cwd, management mode,
desired profile/model/reasoning and revision, exact wrapper/child/tmux identities,
verified applied revision plus allowlisted factual account/CODEX_HOME,
model/reasoning, binary, session and rollout evidence, lifecycle, and derived health.
It never returns credential content, raw prompts, or transcript text. A binding that
would otherwise be `RUNTIME_HEALTHY` is
reported as `DEGRADED_CUS_SYNC` while the control-plane lease is stale; stronger
binding errors and pending states retain precedence. A nominally live instance whose
wrapper heartbeat is absent or older than the bounded ten-second liveness window is
`OUT_OF_SYNC`; stale durable process state can never remain `RUNTIME_HEALTHY`.
`status.topic_discovery` is a read-only, fresh topic-config view containing only
named upstream-created thread IDs that have no Runtime binding, plus the config
digest. CUS uses it to recover an onboarding notice when the independent Bot API
topic-created webhook is absent. A config read error is reported as
`topic_discovery.status=ERROR`, never as an empty successful inventory. Runtime
does not create topic keys or send Telegram notices.

## Durable outbox

`outbox_pull` claims up to 100 due events and advances a bounded exponential retry
lease. `outbox_ack` finalizes an event as `ACKED`, `STALE_OBSERVED`, or
`POLICY_REJECTED`; replaying the same ACK is idempotent, while changing a final ACK
is rejected. Observed proposals carry their base generation/revision/digest so CUS
can reject delayed state rather than overwrite a newer user choice.
For multiple offline observations of one binding, Runtime releases the highest
`observation_sequence` first and keeps older proposals behind its retry lease. This
prevents an older queued observation from overtaking the locally latest proven state;
after the latest event is finalized, older proposals may be delivered only to receive
the normal stale-base acknowledgement. Existing V1 databases backfill this ordering
field only from digest-valid proposal payloads.

Pending proposals also back the Runtime's local last-known-good launch fallback and are visible as
`OBSERVED_PENDING_SYNC`. `POLICY_REJECTED` remains visible as
`OBSERVED_POLICY_REJECTED` while the rejected proven process state is still live;
once that state is retired and the authoritative desired spec is relaunched, the
status clears. Desired IPC payloads preserve `source_kind` and `source_ref` so an
accepted observed revision cannot feed back into a second proposal or cause an
unnecessary retirement.

Runtime also emits sanitized `USER_NOTIFICATION_REQUIRED` events for
`ONBOARDING_REQUIRED`, `RESUME_BINDING_MISMATCH`, and
`UNSUPPORTED_CODEX_SUBPROCESS`. Their immutable identity is binding-scoped and
derived from a stable local event reference, so wrapper retries and daemon restarts
cannot create duplicate notification requests. Payloads contain only the exact
AgentInstance/topic identity and a fixed notification code; CUS owns the user-facing
message text and Telegram delivery.

## Live wrapper resynchronization

After Phase B succeeds, wrapper sends a bounded best-effort heartbeat while the
Codex child is alive. Every heartbeat repeats the exact wrapper/child/tmux identity,
`connection_generation`, and the last observed `daemon_boot_id`. Runtime accepts it
only for the matching non-exited instance, matching captured wrapper executable,
non-regressing connection generation, and exact previously acknowledged daemon boot
ID. On a real daemon restart Runtime re-hashes the wrapper executable before ACK,
persists the new boot epoch, and causes wrapper to advance its connection generation
on the next heartbeat. A stale or fabricated boot handshake fails closed. Socket
outages never terminate an already-running child; startup and Phase B remain fail
closed.
