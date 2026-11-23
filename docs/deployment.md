# Deployment

Runtime and provider releases are installed side by side. Installation never
changes an active symlink, instance configuration, service, tmux pane, or provider
process. Activation is a separate operator action backed by exact install reports.

## Runtime release

Build the wheel, record its SHA-256, and install it into a private release root:

```bash
ai-agent-runtime deployment install-release \
  --wheel /srv/releases/ai_agent_runtime.whl \
  --wheel-sha256 sha256:... \
  --releases-root /srv/ai-agent-runtime/releases \
  --release-id runtime-0.1.0-COMMIT \
  --python /usr/bin/python3.12 \
  --output /srv/ai-agent-runtime/evidence/install.json

ai-agent-runtime deployment verify-install \
  --report /srv/ai-agent-runtime/evidence/install.json
```

`INSTALLED_NOT_ACTIVATED` means every installed distribution file and required
entry point is present and digest-bound. It does not authorize activation.

Prepare instance-scoped links without changing the current release:

```bash
ai-agent-runtime deployment prepare-instance-links \
  --install-report /srv/ai-agent-runtime/evidence/install.json \
  --agent-instance-id ta_prod_01 \
  --instance-link /srv/ai-agent-runtime/instances/ta_prod_01/current \
  --runtime-link /srv/ai-agent-runtime/bin/ai-agent-runtime@ta_prod_01 \
  --wrapper-link /srv/ai-agent-runtime/bin/codex-wrapper@ta_prod_01 \
  --claude-wrapper-link /srv/ai-agent-runtime/bin/claude-wrapper@ta_prod_01 \
  --output /srv/ai-agent-runtime/evidence/prepare.json
```

After qualification and an approved maintenance point, switch from one exact
install report to another. The old report remains the rollback target:

```bash
ai-agent-runtime deployment switch-instance-release \
  --old-install-report /srv/ai-agent-runtime/evidence/install-old.json \
  --new-install-report /srv/ai-agent-runtime/evidence/install-new.json \
  --agent-instance-id ta_prod_01 \
  --instance-link /srv/ai-agent-runtime/instances/ta_prod_01/current \
  --runtime-link /srv/ai-agent-runtime/bin/ai-agent-runtime@ta_prod_01 \
  --wrapper-link /srv/ai-agent-runtime/bin/codex-wrapper@ta_prod_01 \
  --intent /srv/ai-agent-runtime/evidence/switch-intent.json \
  --result /srv/ai-agent-runtime/evidence/switch-result.json
```

The switch operation changes only validated links. Service restart and health
acceptance remain explicit operator steps.

## Provider release

Provider binaries belong to provider adapters, not CUS. Stage the official Codex
release into a Runtime-owned private root:

```bash
ai-agent-runtime provider codex stage \
  --releases-root /srv/ai-agent-runtime/provider-releases/codex

ai-agent-runtime provider codex verify \
  --manifest /srv/ai-agent-runtime/provider-releases/codex/VERSION-DIGEST/manifest.json
```

The stage command accepts only the official HTTPS release origin and the complete
supported platform package. It verifies the published archive digest, safely
extracts a bounded file set, requires the Codex, code-mode host, exec server,
resource, and search components, verifies every installed file plus
`codex --version`, and writes an immutable manifest. `STAGED_NOT_ACTIVATED` never
changes a Runtime instance configuration.

## Deployment manifest

A deployment manifest binds the new Runtime install report, a qualification
manifest, the previous Runtime install report used for rollback, and every target
AgentInstance descriptor:

```bash
ai-agent-runtime deployment manifest \
  --target staging \
  --runtime-install-report /srv/evidence/install-new.json \
  --qualification-manifest /srv/evidence/qualification.json \
  --rollback-install-report /srv/evidence/install-old.json \
  --instance /srv/evidence/ta_prod_01.json \
  --output /srv/evidence/deployment.json

ai-agent-runtime deployment audit \
  --manifest /srv/evidence/deployment.json \
  --output /srv/evidence/deployment-audit.json
```

The audit is read-only. It verifies both Runtime releases, the qualification tuple,
service hardening, isolated paths, exact provider binary identity, wrapper links,
Telegram checkout identity, and uniqueness across AgentInstances.
