"""Operator CLI for Runtime lifecycle and diagnostics."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

from ai_agent_runtime.artifacts import ArtifactError as InventoryError
from ai_agent_runtime.artifacts import write_json_artifact
from ai_agent_runtime.config import RuntimeConfig
from ai_agent_runtime.daemon.server import RuntimeServer
from ai_agent_runtime.deployment.audit import (
    audit_deployment_manifest,
    build_deployment_manifest,
)
from ai_agent_runtime.deployment.install import (
    install_runtime_release,
    verify_runtime_install_report,
)
from ai_agent_runtime.deployment.prepare import prepare_instance_links
from ai_agent_runtime.deployment.switch import switch_instance_release
from ai_agent_runtime.health.doctor import collect_doctor_report
from ai_agent_runtime.ipc.client import request
from ai_agent_runtime.ipc.protocol import versioned
from ai_agent_runtime.providers.codex.release import (
    DEFAULT_CODEX_CHANNEL_URL,
    stage_codex_release,
    verify_codex_release,
)
from ai_agent_runtime.qualification.release_gate import (
    build_qualification_manifest,
    verify_qualification_manifest,
)
from ai_agent_runtime.qualification.run_plan import build_staging_run_plan
from ai_agent_runtime.state.store import RuntimeStore


def _load_config(path: str) -> RuntimeConfig:
    config = RuntimeConfig.load(Path(path).expanduser())
    config.validate()
    return config


async def _status(config: RuntimeConfig) -> int:
    response = await request(
        config.socket_path,
        versioned("status", str(uuid.uuid4())),
    )
    print(json.dumps(response, indent=2, sort_keys=True))
    return 0 if response.get("ok") else 1


async def _doctor(config: RuntimeConfig) -> int:
    report = await collect_doctor_report(config)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["healthy"] is True else 1


def _local_summary(config: RuntimeConfig) -> int:
    store = RuntimeStore(config.database_path)
    try:
        print(json.dumps(store.summary(), indent=2, sort_keys=True))
    finally:
        store.close()
    return 0


def _read_release_tuple(path: str) -> dict[str, object]:
    source = Path(path).expanduser()
    try:
        value = json.loads(source.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise InventoryError(f"release tuple is not valid JSON: {source}") from exc
    if not isinstance(value, dict):
        raise InventoryError("release tuple must be a JSON object")
    return value


def _qualification_manifest(
    *, report_id: str, release_tuple: str, evidence: list[str], output: str
) -> int:
    manifest = build_qualification_manifest(
        report_id=report_id,
        release_tuple=_read_release_tuple(release_tuple),
        evidence_paths=[Path(path) for path in evidence],
    )
    target = Path(output).expanduser()
    write_json_artifact(target, manifest)
    print(
        json.dumps(
            {
                "output": str(target),
                "manifest_digest": manifest["manifest_digest"],
                "qualified": False,
            },
            sort_keys=True,
        )
    )
    return 0


def _qualification_plan(
    *,
    report_id: str,
    release_tuple: str,
    runtime_install_report: str,
    upstream_checkout: str,
    evidence_directory: str,
    manifest_output: str,
    report_output: str,
    output: str,
) -> int:
    release_tuple_path = Path(release_tuple).expanduser()
    plan = build_staging_run_plan(
        report_id=report_id,
        release_tuple=_read_release_tuple(release_tuple),
        release_tuple_path=release_tuple_path,
        runtime_install_report=Path(runtime_install_report),
        upstream_checkout=Path(upstream_checkout),
        evidence_directory=Path(evidence_directory),
        qualification_manifest_output=Path(manifest_output),
        qualification_report_output=Path(report_output),
    )
    target = Path(output).expanduser()
    write_json_artifact(target, plan)
    gates = plan["gates"]
    if not isinstance(gates, list):
        raise InventoryError("qualification plan gates are invalid")
    print(
        json.dumps(
            {
                "output": str(target),
                "plan_digest": plan["plan_digest"],
                "gate_count": len(gates),
                "qualification_complete": False,
                "production_cutover_authorized": False,
            },
            sort_keys=True,
        )
    )
    return 0


def _qualification_verify(*, manifest: str, output: str | None) -> int:
    report = verify_qualification_manifest(Path(manifest))
    if output:
        write_json_artifact(Path(output).expanduser(), report)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["accepted"] else 1


def _deployment_audit(*, manifest: str, output: str | None) -> int:
    report = audit_deployment_manifest(Path(manifest))
    if output:
        write_json_artifact(Path(output).expanduser(), report)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["accepted"] else 1


def _deployment_manifest(
    *,
    target: str,
    runtime_install_report: str,
    qualification_manifest: str,
    rollback_install_report: str,
    instances: list[str],
    output: str,
) -> int:
    descriptors = [_read_release_tuple(path) for path in instances]
    manifest = build_deployment_manifest(
        target=target,
        runtime_install_report=Path(runtime_install_report),
        qualification_manifest=Path(qualification_manifest),
        rollback_install_report=Path(rollback_install_report),
        agent_instances=descriptors,
    )
    destination = Path(output).expanduser()
    write_json_artifact(destination, manifest)
    print(
        json.dumps(
            {
                "output": str(destination),
                "target": target,
                "manifest_digest": manifest["manifest_digest"],
                "instances": len(descriptors),
                "mutations_performed": False,
            },
            sort_keys=True,
        )
    )
    return 0


def _deployment_install_release(
    *,
    wheel: str,
    wheel_sha256: str,
    releases_root: str,
    release_id: str,
    python: str,
    output: str,
) -> int:
    report = install_runtime_release(
        wheel=Path(wheel),
        wheel_sha256=wheel_sha256,
        releases_root=Path(releases_root),
        release_id=release_id,
        python=Path(python),
    )
    destination = Path(output).expanduser()
    write_json_artifact(destination, report)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def _deployment_verify_install(*, report: str, output: str | None) -> int:
    verification = verify_runtime_install_report(Path(report))
    if output:
        write_json_artifact(Path(output).expanduser(), verification)
    print(json.dumps(verification, indent=2, sort_keys=True))
    return 0 if verification["accepted"] is True else 1


def _deployment_prepare_instance(
    *,
    install_report: str,
    agent_instance_id: str,
    instance_link: str,
    runtime_link: str,
    wrapper_link: str,
    claude_wrapper_link: str | None,
    output: str,
) -> int:
    report = prepare_instance_links(
        install_report=Path(install_report),
        agent_instance_id=agent_instance_id,
        instance_link=Path(instance_link),
        runtime_link=Path(runtime_link),
        wrapper_link=Path(wrapper_link),
        claude_wrapper_link=(
            Path(claude_wrapper_link) if claude_wrapper_link is not None else None
        ),
    )
    write_json_artifact(Path(output).expanduser(), report)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def _deployment_switch_instance(
    *,
    old_install_report: str,
    new_install_report: str,
    agent_instance_id: str,
    instance_link: str,
    runtime_link: str,
    wrapper_link: str,
    intent: str,
    result: str,
) -> int:
    report = switch_instance_release(
        old_install_report=Path(old_install_report),
        new_install_report=Path(new_install_report),
        agent_instance_id=agent_instance_id,
        instance_link=Path(instance_link),
        runtime_link=Path(runtime_link),
        wrapper_link=Path(wrapper_link),
        intent_path=Path(intent),
        result_path=Path(result),
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def _provider_codex_stage(*, releases_root: str, channel_url: str) -> int:
    report = stage_codex_release(
        releases_root=Path(releases_root),
        channel_url=channel_url,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def _provider_codex_verify(*, manifest: str) -> int:
    report = verify_codex_release(Path(manifest))
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["accepted"] is True else 1


def main() -> None:
    default_config = os.environ.get(
        "AI_AGENT_RUNTIME_CONFIG",
        str(Path.home() / ".config" / "ai-agent-runtime" / "config.toml"),
    )
    parser = argparse.ArgumentParser(prog="ai-agent-runtime")
    parser.add_argument("--config", default=default_config)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    commands.add_parser("status")
    commands.add_parser("local-summary")
    commands.add_parser("doctor")
    provider = commands.add_parser("provider")
    provider_commands = provider.add_subparsers(dest="provider_name", required=True)
    provider_codex = provider_commands.add_parser("codex")
    provider_codex_commands = provider_codex.add_subparsers(
        dest="provider_codex_command", required=True
    )
    provider_codex_stage = provider_codex_commands.add_parser("stage")
    provider_codex_stage.add_argument("--releases-root", required=True)
    provider_codex_stage.add_argument("--channel-url", default=DEFAULT_CODEX_CHANNEL_URL)
    provider_codex_verify = provider_codex_commands.add_parser("verify")
    provider_codex_verify.add_argument("--manifest", required=True)
    qualification = commands.add_parser("qualification")
    qualification_commands = qualification.add_subparsers(
        dest="qualification_command", required=True
    )
    qualification_plan = qualification_commands.add_parser("plan")
    qualification_plan.add_argument("--report-id", required=True)
    qualification_plan.add_argument("--release-tuple", required=True)
    qualification_plan.add_argument("--runtime-install-report", required=True)
    qualification_plan.add_argument("--upstream-checkout", required=True)
    qualification_plan.add_argument("--evidence-directory", required=True)
    qualification_plan.add_argument("--manifest-output", required=True)
    qualification_plan.add_argument("--report-output", required=True)
    qualification_plan.add_argument("--output", required=True)
    qualification_manifest = qualification_commands.add_parser("manifest")
    qualification_manifest.add_argument("--report-id", required=True)
    qualification_manifest.add_argument("--release-tuple", required=True)
    qualification_manifest.add_argument("--evidence", action="append", default=[], required=True)
    qualification_manifest.add_argument("--output", required=True)
    qualification_verify = qualification_commands.add_parser("verify")
    qualification_verify.add_argument("--manifest", required=True)
    qualification_verify.add_argument("--output")
    deployment = commands.add_parser("deployment")
    deployment_commands = deployment.add_subparsers(dest="deployment_command", required=True)
    deployment_manifest = deployment_commands.add_parser("manifest")
    deployment_manifest.add_argument("--target", choices=("staging", "production"), required=True)
    deployment_manifest.add_argument("--runtime-install-report", required=True)
    deployment_manifest.add_argument("--qualification-manifest", required=True)
    deployment_manifest.add_argument("--rollback-install-report", required=True)
    deployment_manifest.add_argument("--instance", action="append", default=[], required=True)
    deployment_manifest.add_argument("--output", required=True)
    deployment_install = deployment_commands.add_parser("install-release")
    deployment_install.add_argument("--wheel", required=True)
    deployment_install.add_argument("--wheel-sha256", required=True)
    deployment_install.add_argument("--releases-root", required=True)
    deployment_install.add_argument("--release-id", required=True)
    deployment_install.add_argument("--python", required=True)
    deployment_install.add_argument("--output", required=True)
    deployment_verify_install = deployment_commands.add_parser("verify-install")
    deployment_verify_install.add_argument("--report", required=True)
    deployment_verify_install.add_argument("--output")
    deployment_prepare = deployment_commands.add_parser("prepare-instance-links")
    deployment_prepare.add_argument("--install-report", required=True)
    deployment_prepare.add_argument("--agent-instance-id", required=True)
    deployment_prepare.add_argument("--instance-link", required=True)
    deployment_prepare.add_argument("--runtime-link", required=True)
    deployment_prepare.add_argument("--wrapper-link", required=True)
    deployment_prepare.add_argument("--claude-wrapper-link")
    deployment_prepare.add_argument("--output", required=True)
    deployment_switch = deployment_commands.add_parser("switch-instance-release")
    deployment_switch.add_argument("--old-install-report", required=True)
    deployment_switch.add_argument("--new-install-report", required=True)
    deployment_switch.add_argument("--agent-instance-id", required=True)
    deployment_switch.add_argument("--instance-link", required=True)
    deployment_switch.add_argument("--runtime-link", required=True)
    deployment_switch.add_argument("--wrapper-link", required=True)
    deployment_switch.add_argument("--intent", required=True)
    deployment_switch.add_argument("--result", required=True)
    deployment_audit = deployment_commands.add_parser("audit")
    deployment_audit.add_argument("--manifest", required=True)
    deployment_audit.add_argument("--output")
    namespace = parser.parse_args()
    try:
        # Artifact-only commands intentionally work on an isolated staging host
        # without a live Runtime configuration or daemon.
        if namespace.command == "provider" and namespace.provider_name == "codex":
            if namespace.provider_codex_command == "stage":
                raise SystemExit(
                    _provider_codex_stage(
                        releases_root=namespace.releases_root,
                        channel_url=namespace.channel_url,
                    )
                )
            if namespace.provider_codex_command == "verify":
                raise SystemExit(_provider_codex_verify(manifest=namespace.manifest))
        if namespace.command == "qualification":
            if namespace.qualification_command == "plan":
                raise SystemExit(
                    _qualification_plan(
                        report_id=namespace.report_id,
                        release_tuple=namespace.release_tuple,
                        runtime_install_report=namespace.runtime_install_report,
                        upstream_checkout=namespace.upstream_checkout,
                        evidence_directory=namespace.evidence_directory,
                        manifest_output=namespace.manifest_output,
                        report_output=namespace.report_output,
                        output=namespace.output,
                    )
                )
            if namespace.qualification_command == "manifest":
                raise SystemExit(
                    _qualification_manifest(
                        report_id=namespace.report_id,
                        release_tuple=namespace.release_tuple,
                        evidence=namespace.evidence,
                        output=namespace.output,
                    )
                )
            if namespace.qualification_command == "verify":
                raise SystemExit(
                    _qualification_verify(
                        manifest=namespace.manifest,
                        output=namespace.output,
                    )
                )
        if namespace.command == "deployment":
            if namespace.deployment_command == "manifest":
                raise SystemExit(
                    _deployment_manifest(
                        target=namespace.target,
                        runtime_install_report=namespace.runtime_install_report,
                        qualification_manifest=namespace.qualification_manifest,
                        rollback_install_report=namespace.rollback_install_report,
                        instances=namespace.instance,
                        output=namespace.output,
                    )
                )
            if namespace.deployment_command == "install-release":
                raise SystemExit(
                    _deployment_install_release(
                        wheel=namespace.wheel,
                        wheel_sha256=namespace.wheel_sha256,
                        releases_root=namespace.releases_root,
                        release_id=namespace.release_id,
                        python=namespace.python,
                        output=namespace.output,
                    )
                )
            if namespace.deployment_command == "verify-install":
                raise SystemExit(
                    _deployment_verify_install(
                        report=namespace.report,
                        output=namespace.output,
                    )
                )
            if namespace.deployment_command == "prepare-instance-links":
                raise SystemExit(
                    _deployment_prepare_instance(
                        install_report=namespace.install_report,
                        agent_instance_id=namespace.agent_instance_id,
                        instance_link=namespace.instance_link,
                        runtime_link=namespace.runtime_link,
                        wrapper_link=namespace.wrapper_link,
                        claude_wrapper_link=namespace.claude_wrapper_link,
                        output=namespace.output,
                    )
                )
            if namespace.deployment_command == "switch-instance-release":
                raise SystemExit(
                    _deployment_switch_instance(
                        old_install_report=namespace.old_install_report,
                        new_install_report=namespace.new_install_report,
                        agent_instance_id=namespace.agent_instance_id,
                        instance_link=namespace.instance_link,
                        runtime_link=namespace.runtime_link,
                        wrapper_link=namespace.wrapper_link,
                        intent=namespace.intent,
                        result=namespace.result,
                    )
                )
            if namespace.deployment_command == "audit":
                raise SystemExit(
                    _deployment_audit(
                        manifest=namespace.manifest,
                        output=namespace.output,
                    )
                )
        config = _load_config(namespace.config)
        if namespace.command == "serve":
            asyncio.run(RuntimeServer(config).serve())
            return
        if namespace.command == "status":
            raise SystemExit(asyncio.run(_status(config)))
        if namespace.command == "local-summary":
            raise SystemExit(_local_summary(config))
        if namespace.command == "doctor":
            raise SystemExit(asyncio.run(_doctor(config)))
    except (InventoryError, OSError, ValueError) as exc:
        print(f"ai-agent-runtime: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc


if __name__ == "__main__":
    main()
