from __future__ import annotations

import hashlib
from collections.abc import Sequence
from pathlib import Path

import pytest

from ai_agent_runtime.artifacts import ArtifactError as InventoryError
from ai_agent_runtime.artifacts import artifact_digest as _digest
from ai_agent_runtime.artifacts import write_json_artifact
from ai_agent_runtime.deployment.install import (
    install_runtime_release,
    verify_runtime_install_report,
)


def _executable(path: Path, content: bytes = b"#!/bin/sh\nexit 0\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    path.chmod(0o700)
    return path


def test_install_release_is_side_by_side_verified_and_not_activated(tmp_path: Path) -> None:
    wheel = tmp_path / "ai_agent_runtime-0.1.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel-content")
    wheel_digest = f"sha256:{hashlib.sha256(wheel.read_bytes()).hexdigest()}"
    python = _executable(tmp_path / "python")
    releases = tmp_path / "releases"
    old_release = releases / "old-release"
    old_release.mkdir(parents=True)
    marker = old_release / "preserve"
    marker.write_text("old", encoding="utf-8")
    commands: list[tuple[str, ...]] = []
    venv_base_python = _executable(tmp_path / "base-python")

    def runner(command: Sequence[str]) -> None:
        normalized = tuple(command)
        commands.append(normalized)
        if normalized[1:3] == ("-m", "venv"):
            target = Path(normalized[-1])
            (target / "bin").mkdir(parents=True)
            (target / "bin" / "python").symlink_to(venv_base_python)
            return
        environment = Path(normalized[0]).parent
        for name in (
            "ai-agent-runtime",
            "codex-wrapper",
            "ai-agent-runtime-qualify-upstream",
            "ai-agent-runtime-qualify-retirement",
        ):
            _executable(environment / name)
        record = (
            environment.parent
            / "lib/python3.12/site-packages/ai_agent_runtime-0.1.0.dist-info/RECORD"
        )
        record.parent.mkdir(parents=True)
        record.write_text(
            "".join(
                f"../../../bin/{name},,\n"
                for name in (
                    "ai-agent-runtime",
                    "codex-wrapper",
                    "ai-agent-runtime-qualify-upstream",
                    "ai-agent-runtime-qualify-retirement",
                )
            )
            + "ai_agent_runtime-0.1.0.dist-info/RECORD,,\n",
            encoding="utf-8",
        )

    report = install_runtime_release(
        wheel=wheel,
        wheel_sha256=wheel_digest,
        releases_root=releases,
        release_id="runtime-0.1.0-test",
        python=python,
        runner=runner,
    )

    release = releases / "runtime-0.1.0-test"
    assert release.is_dir()
    assert (release / "bin" / "ai-agent-runtime").is_file()
    assert (release / "bin" / "codex-wrapper").is_file()
    assert marker.read_text(encoding="utf-8") == "old"
    assert report["status"] == "INSTALLED_NOT_ACTIVATED"
    assert report["activation_performed"] is False
    assert report["services_restarted"] is False
    assert report["production_cutover_authorized"] is False
    assert report["installed_files_digest"] == _digest(report["installed_files"])
    assert report["report_digest"] == _digest(
        {key: value for key, value in report.items() if key != "report_digest"}
    )
    assert len(commands) == 2
    assert Path(commands[0][-1]) == release
    assert commands[1][0] == str(release / "bin" / "python")
    assert commands[1][0] != str(venv_base_python)
    assert not (release / ".installing").exists()

    report_path = tmp_path / "install-report.json"
    write_json_artifact(report_path, report)
    verified = verify_runtime_install_report(report_path)
    assert verified["accepted"] is True
    assert verified["status"] == "VERIFIED_NOT_ACTIVATED"
    assert verified["mutations_performed"] is False

    wheel.write_bytes(b"wheel-content-tampered")
    blocked = verify_runtime_install_report(report_path)
    assert blocked["accepted"] is False
    assert "install_report_wheel_mismatch" in blocked["errors"]

    wheel.write_bytes(b"wheel-content")
    installed_runtime = release / "bin/ai-agent-runtime"
    installed_runtime.write_bytes(b"#!/bin/sh\nexit 23\n")
    installed_runtime.chmod(0o700)
    blocked_install = verify_runtime_install_report(report_path)
    assert blocked_install["accepted"] is False
    assert (
        "install_report_installed_file_mismatch:bin/ai-agent-runtime"
        in blocked_install["errors"]
    )


def test_install_release_rejects_digest_overwrite_and_cleans_failed_stage(
    tmp_path: Path,
) -> None:
    wheel = tmp_path / "runtime.whl"
    wheel.write_bytes(b"wheel")
    digest = f"sha256:{hashlib.sha256(wheel.read_bytes()).hexdigest()}"
    python = _executable(tmp_path / "python")
    releases = tmp_path / "releases"

    with pytest.raises(InventoryError, match="digest"):
        install_runtime_release(
            wheel=wheel,
            wheel_sha256="sha256:" + "0" * 64,
            releases_root=releases,
            release_id="runtime-1",
            python=python,
        )

    def failing_runner(command: Sequence[str]) -> None:
        target = Path(command[-1])
        _executable(target / "bin" / "python")
        raise RuntimeError("simulated install failure")

    with pytest.raises(RuntimeError, match="simulated"):
        install_runtime_release(
            wheel=wheel,
            wheel_sha256=digest,
            releases_root=releases,
            release_id="runtime-1",
            python=python,
            runner=failing_runner,
        )
    assert not (releases / "runtime-1").exists()
    assert not list(releases.glob(".runtime-1.*"))

    existing = releases / "runtime-1"
    existing.mkdir()
    with pytest.raises(InventoryError, match="overwrite"):
        install_runtime_release(
            wheel=wheel,
            wheel_sha256=digest,
            releases_root=releases,
            release_id="runtime-1",
            python=python,
        )
