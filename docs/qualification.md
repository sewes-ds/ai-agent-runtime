# Qualification

Every Runtime and provider release is fail-closed until its exact tuple has current
evidence. A version string alone is not qualification.

## Release tuple

Evidence is bound to:

- Runtime release ID and wheel SHA-256;
- IPC protocol major;
- Telegram Agent commit;
- provider CLI version and executable SHA-256;
- CUS connector version.

Changing any tuple field requires a new qualification manifest.

## Required gates

Qualification must cover:

- immutable side-by-side Runtime installation;
- provider binary origin, archive digest, executable digest, and reported version;
- fresh provider session and same-session resume;
- explicit model and reasoning evidence from version-qualified rollout metadata;
- storage discovery for each configured account profile;
- wrapper registration and exact child-process identity;
- Telegram message-to-tmux-to-provider round trip in an isolated staging topic;
- BUSY/IDLE lifecycle and safe retirement races;
- switch to the candidate Runtime release and rollback to the previous install report;
- absence of secrets, prompt text, and response text in evidence artifacts.

Failure of any gate blocks activation. It does not authorize import-path shadowing,
an unqualified provider fallback, or a direct patch to the Telegram Agent.

## Rollout evidence

The Codex adapter accepts lifecycle evidence only from explicitly qualified CLI
versions. It reads owned regular rollout files by device, inode, and durable offset.
For Codex 0.156.1, 0.171.0, 0.174.0, and 0.177.3 the accepted sequence is:

1. `event_msg.payload.type=task_started` with a turn ID;
2. `turn_context.payload` with the same turn ID, model, and explicit effort;
3. `event_msg.payload.type=task_complete` with the same turn ID.

For a stopped managed turn, the qualified alternative terminal is
`event_msg.payload.type=turn_aborted` with the exact correlated turn ID and
`reason=interrupted`. Qualification must prove that a foreign/missing turn ID,
raw user or tool text, harness context, another reason, replaced rollout inode,
or changed durable row cannot produce `STOPPED`; restart recovery must be
idempotent and must not send a second Escape.

Messages, picker screens, command text, response text, and silence are never evidence.
A missing model, effort, or turn identity fails closed.

## Artifact workflow

Create a staging plan and then a manifest from completed gate artifacts:

```bash
ai-agent-runtime qualification plan \
  --report-id staging-REPORT \
  --release-tuple /srv/evidence/release-tuple.json \
  --runtime-install-report /srv/evidence/install-new.json \
  --upstream-checkout /srv/telegram-agent \
  --evidence-directory /srv/evidence/gates \
  --manifest-output /srv/evidence/qualification.json \
  --report-output /srv/evidence/qualification-report.json \
  --output /srv/evidence/qualification-plan.json

ai-agent-runtime qualification manifest \
  --report-id staging-REPORT \
  --release-tuple /srv/evidence/release-tuple.json \
  --evidence /srv/evidence/gates/GATE.json \
  --output /srv/evidence/qualification.json

ai-agent-runtime qualification verify \
  --manifest /srv/evidence/qualification.json \
  --output /srv/evidence/qualification-verification.json
```

The verifier checks artifact digests, tuple equality, required gate assertions, and
private regular-file boundaries. `accepted=true` is necessary but does not itself
restart a service or activate a release.
