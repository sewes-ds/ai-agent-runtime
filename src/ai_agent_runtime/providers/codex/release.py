"""Immutable, inactive Codex provider release staging.

This module belongs to the Runtime provider adapter.  It deliberately has no
activation operation: staging a provider binary must not mutate an instance
configuration, a launcher, or a running agent.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import tarfile
import uuid
from collections.abc import Callable
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Final, Protocol, cast
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from ai_agent_runtime.artifacts import ArtifactError as InventoryError
from ai_agent_runtime.artifacts import artifact_digest as _digest
from ai_agent_runtime.process_safety import file_sha256

CODEX_RELEASE_MANIFEST_SCHEMA: Final = "ai-agent-runtime.codex-release.v2"
DEFAULT_CODEX_CHANNEL_URL: Final = "https://releases.openai.com/codex/channels/latest"
_RELEASE_HOST: Final = "releases.openai.com"
_ASSET_NAME: Final = "codex-package-x86_64-unknown-linux-musl.tar.gz"
_PACKAGE_TARGET: Final = "x86_64-unknown-linux-musl"
_REQUIRED_PACKAGE_FILES: Final = frozenset(
    {
        "bin/codex",
        "bin/codex-code-mode-host",
        "bin/codex-exec-server",
        "codex-package.json",
        "codex-path/rg",
        "codex-resources/bwrap",
    }
)
_ALLOWED_PACKAGE_ROOTS: Final = frozenset(
    {"bin", "codex-package.json", "codex-path", "codex-resources"}
)
_ALLOWED_BIN_FILES: Final = frozenset(
    {"bin/codex", "bin/codex-code-mode-host", "bin/codex-exec-server"}
)
_VERSION_RE: Final = re.compile(r"rust-v(?P<version>\d+\.\d+\.\d+)\Z")
_SHA256_RE: Final = re.compile(r"sha256:(?P<digest>[0-9a-f]{64})\Z")
_MAX_METADATA_BYTES: Final = 4 * 1024 * 1024
_MAX_ARCHIVE_BYTES: Final = 256 * 1024 * 1024
_MAX_BINARY_BYTES: Final = 512 * 1024 * 1024
_MAX_PACKAGE_BYTES: Final = 768 * 1024 * 1024
_MAX_PACKAGE_MEMBERS: Final = 128


class _Response(Protocol):
    def read(self, amount: int = -1) -> bytes: ...

    def geturl(self) -> str: ...


OpenUrl = Callable[[Request, float], AbstractContextManager[_Response]]


def _open_url(request: Request, timeout: float) -> AbstractContextManager[_Response]:
    return cast(AbstractContextManager[_Response], urlopen(request, timeout=timeout))


def _validated_https_url(raw_url: object, *, expected_path_prefix: str) -> str:
    if not isinstance(raw_url, str):
        raise InventoryError("Codex release URL is missing")
    parsed = urlparse(raw_url)
    if (
        parsed.scheme != "https"
        or parsed.hostname != _RELEASE_HOST
        or parsed.port is not None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or not parsed.path.startswith(expected_path_prefix)
    ):
        raise InventoryError("Codex release URL is outside the official release origin")
    return raw_url


def _read_bounded_response(
    url: str,
    *,
    limit: int,
    opener: OpenUrl,
) -> bytes:
    request = Request(url, headers={"User-Agent": "ai-agent-runtime/0.1"})
    with opener(request, 30.0) as response:
        final_url = response.geturl()
        _validated_https_url(final_url, expected_path_prefix="/codex/")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = response.read(min(1024 * 1024, limit + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise InventoryError("Codex release response exceeds the size limit")
            chunks.append(chunk)
        return b"".join(chunks)


def _parse_channel(payload: bytes) -> tuple[str, str, str]:
    try:
        raw = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InventoryError("Codex channel metadata is not valid JSON") from exc
    if not isinstance(raw, dict):
        raise InventoryError("Codex channel metadata must be an object")
    tag = raw.get("tag_name")
    match = _VERSION_RE.fullmatch(tag) if isinstance(tag, str) else None
    if match is None:
        raise InventoryError("Codex channel tag is invalid")
    version = match.group("version")
    assets = raw.get("assets")
    if not isinstance(assets, list):
        raise InventoryError("Codex channel assets are missing")
    matches = [
        item for item in assets if isinstance(item, dict) and item.get("name") == _ASSET_NAME
    ]
    if len(matches) != 1:
        raise InventoryError("Codex channel has no unique supported Linux asset")
    asset = matches[0]
    digest_raw = asset.get("digest")
    digest_match = _SHA256_RE.fullmatch(digest_raw) if isinstance(digest_raw, str) else None
    if digest_match is None:
        raise InventoryError("Codex asset digest is invalid")
    asset_url = _validated_https_url(
        asset.get("browser_download_url"),
        expected_path_prefix=f"/codex/releases/{version}/",
    )
    if Path(urlparse(asset_url).path).name != _ASSET_NAME:
        raise InventoryError("Codex asset URL does not match the selected asset")
    return version, digest_match.group("digest"), asset_url


def _safe_releases_root(path: Path) -> Path:
    expanded = path.expanduser()
    if not expanded.is_absolute() or expanded == Path("/") or ".." in expanded.parts:
        raise InventoryError(
            "provider releases root must be absolute, non-root, and traversal-free"
        )
    if expanded.is_symlink():
        raise InventoryError("provider releases root must not be a symlink")
    expanded.mkdir(parents=True, exist_ok=True, mode=0o700)
    metadata = expanded.stat()
    if (
        not stat.S_ISDIR(metadata.st_mode)
        or metadata.st_uid != os.getuid()
        or metadata.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
    ):
        raise InventoryError("provider releases root ownership/type/mode is unsafe")
    os.chmod(expanded, 0o700)
    return expanded.resolve(strict=True)


def _write_download(path: Path, payload: bytes, expected_sha256: str) -> None:
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected_sha256:
        raise InventoryError("Codex archive digest mismatch")
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
    try:
        with os.fdopen(descriptor, "wb", closefd=False) as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        os.close(descriptor)


def _package_member_path(member: tarfile.TarInfo) -> Path:
    member_path = Path(member.name)
    if (
        member_path.is_absolute()
        or not member_path.parts
        or ".." in member_path.parts
        or "." in member_path.parts
        or "\\" in member.name
        or member_path.parts[0] not in _ALLOWED_PACKAGE_ROOTS
        or (member_path.parts[0] == "codex-package.json" and len(member_path.parts) != 1)
        or (
            member_path.parts[0] == "bin"
            and member.isfile()
            and member.name not in _ALLOWED_BIN_FILES
        )
        or (
            member_path.parts[0] == "codex-path"
            and member.isfile()
            and member.name != "codex-path/rg"
        )
    ):
        raise InventoryError("Codex package member path is unsafe")
    return member_path


def _extract_package(archive: Path, destination: Path, *, version: str) -> list[dict[str, object]]:
    with tarfile.open(archive, mode="r:gz") as bundle:
        members = bundle.getmembers()
        if not members or len(members) > _MAX_PACKAGE_MEMBERS:
            raise InventoryError("Codex package member count is invalid")
        seen: set[str] = set()
        regular_names: set[str] = set()
        total_size = 0
        validated: list[tuple[tarfile.TarInfo, Path]] = []
        for member in members:
            member_path = _package_member_path(member)
            normalized = member_path.as_posix()
            if normalized in seen:
                raise InventoryError("Codex package contains duplicate members")
            seen.add(normalized)
            if not member.isdir() and not member.isfile():
                raise InventoryError("Codex package contains a non-regular member")
            if member.isfile():
                if member.size < 1 or member.size > _MAX_BINARY_BYTES:
                    raise InventoryError("Codex package member size is invalid")
                total_size += member.size
                regular_names.add(normalized)
            validated.append((member, member_path))
        if total_size > _MAX_PACKAGE_BYTES:
            raise InventoryError("Codex package exceeds the extracted size limit")
        if not _REQUIRED_PACKAGE_FILES.issubset(regular_names):
            raise InventoryError("Codex package is missing required runtime files")

        inventory: list[dict[str, object]] = []
        for member, member_path in validated:
            target = destination / member_path
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True, mode=0o700)
                os.chmod(target, 0o700)
                continue
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            source = bundle.extractfile(member)
            if source is None:
                raise InventoryError("Codex package member cannot be read")
            mode = 0o500 if member.mode & stat.S_IXUSR else 0o400
            descriptor = os.open(
                target,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC,
                mode,
            )
            copied = 0
            digest = hashlib.sha256()
            try:
                with os.fdopen(descriptor, "wb", closefd=False) as stream:
                    while True:
                        chunk = source.read(1024 * 1024)
                        if not chunk:
                            break
                        copied += len(chunk)
                        if copied > member.size:
                            raise InventoryError("Codex package member exceeds declared size")
                        digest.update(chunk)
                        stream.write(chunk)
                    stream.flush()
                    os.fsync(stream.fileno())
            finally:
                source.close()
                os.close(descriptor)
            if copied != member.size:
                raise InventoryError("Codex package member size mismatch")
            inventory.append(
                {
                    "relative_path": member_path.as_posix(),
                    "sha256": f"sha256:{digest.hexdigest()}",
                    "size": copied,
                    "mode": f"{mode:04o}",
                }
            )

    package_metadata_path = destination / "codex-package.json"
    try:
        package_metadata = json.loads(package_metadata_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InventoryError("Codex package metadata is unreadable") from exc
    expected_metadata = {
        "layoutVersion": 1,
        "version": version,
        "target": _PACKAGE_TARGET,
        "variant": "codex",
        "entrypoint": "bin/codex",
        "execServer": "bin/codex-exec-server",
        "resourcesDir": "codex-resources",
        "pathDir": "codex-path",
    }
    if package_metadata != expected_metadata:
        raise InventoryError("Codex package metadata does not match the selected release")
    return sorted(inventory, key=lambda item: str(item["relative_path"]))


def _binary_version(binary: Path) -> str:
    completed = subprocess.run(
        (str(binary), "--version"),
        check=True,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=30,
        env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"},
    )
    return completed.stdout.strip()


def _write_manifest(path: Path, manifest: dict[str, object]) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o400)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", closefd=False) as stream:
            json.dump(manifest, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        os.close(descriptor)


def stage_codex_release(
    *,
    releases_root: Path,
    channel_url: str = DEFAULT_CODEX_CHANNEL_URL,
    opener: OpenUrl = _open_url,
) -> dict[str, object]:
    """Download and verify one official release without activating it."""

    channel_url = _validated_https_url(channel_url, expected_path_prefix="/codex/channels/")
    channel_payload = _read_bounded_response(
        channel_url,
        limit=_MAX_METADATA_BYTES,
        opener=opener,
    )
    version, archive_sha256, asset_url = _parse_channel(channel_payload)
    release_id = f"{version}-{archive_sha256[:12]}"
    root = _safe_releases_root(releases_root)
    destination = root / release_id
    if destination.exists() or destination.is_symlink():
        raise InventoryError("refusing to overwrite an existing Codex release")
    temporary = root / f".stage-{release_id}-{uuid.uuid4().hex}"
    temporary.mkdir(mode=0o700)
    try:
        archive_payload = _read_bounded_response(
            asset_url,
            limit=_MAX_ARCHIVE_BYTES,
            opener=opener,
        )
        archive = temporary / _ASSET_NAME
        _write_download(archive, archive_payload, archive_sha256)
        files = _extract_package(archive, temporary, version=version)
        archive.unlink()
        binary = temporary / "bin" / "codex"
        binary_sha256 = file_sha256(binary)
        observed_version = _binary_version(binary)
        expected_version = f"codex-cli {version}"
        if observed_version != expected_version:
            raise InventoryError("Codex binary version does not match channel metadata")
        manifest: dict[str, object] = {
            "schema": CODEX_RELEASE_MANIFEST_SCHEMA,
            "provider": "codex",
            "release_id": release_id,
            "version": expected_version,
            "status": "STAGED_NOT_ACTIVATED",
            "activated": False,
            "source": {
                "channel_url": channel_url,
                "asset_name": _ASSET_NAME,
                "asset_url": asset_url,
                "archive_sha256": archive_sha256,
            },
            "binary": {
                "relative_path": "bin/codex",
                "sha256": binary_sha256,
                "mode": "0500",
            },
            "files": files,
        }
        manifest["manifest_digest"] = _digest(manifest)
        _write_manifest(temporary / "manifest.json", manifest)
        os.rename(temporary, destination)
        return {**manifest, "manifest_path": str(destination / "manifest.json")}
    except BaseException:
        if temporary.exists() and not temporary.is_symlink():
            shutil.rmtree(temporary)
        raise


def verify_codex_release(manifest_path: Path) -> dict[str, object]:
    """Verify an inactive Codex release from its immutable manifest."""

    expanded = manifest_path.expanduser()
    errors: list[str] = []
    if expanded.is_symlink() or not expanded.is_file():
        raise InventoryError("Codex release manifest must be a regular non-symlink file")
    manifest_metadata = expanded.stat()
    if manifest_metadata.st_uid != os.getuid():
        raise InventoryError("Codex release manifest is not owned by the current user")
    try:
        manifest = json.loads(expanded.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InventoryError("Codex release manifest is unreadable") from exc
    if not isinstance(manifest, dict):
        raise InventoryError("Codex release manifest must be an object")
    if manifest.get("schema") != CODEX_RELEASE_MANIFEST_SCHEMA:
        errors.append("manifest_schema_invalid")
    if manifest.get("status") != "STAGED_NOT_ACTIVATED" or manifest.get("activated") is not False:
        errors.append("manifest_activation_state_invalid")
    claimed_digest = manifest.get("manifest_digest")
    digest_material = dict(manifest)
    digest_material.pop("manifest_digest", None)
    if claimed_digest != _digest(digest_material):
        errors.append("manifest_digest_mismatch")
    binary_material = manifest.get("binary")
    if not isinstance(binary_material, dict) or binary_material.get("relative_path") != "bin/codex":
        errors.append("manifest_binary_invalid")
        binary = expanded.parent / "invalid"
    else:
        binary = expanded.parent / "bin" / "codex"
    files_material = manifest.get("files")
    expected_files: set[str] = set()
    if not isinstance(files_material, list) or not files_material:
        errors.append("manifest_files_invalid")
    else:
        for item in files_material:
            if not isinstance(item, dict):
                errors.append("manifest_files_invalid")
                continue
            relative = item.get("relative_path")
            mode = item.get("mode")
            digest = item.get("sha256")
            size = item.get("size")
            if (
                not isinstance(relative, str)
                or relative in expected_files
                or Path(relative).as_posix() != relative
                or Path(relative).is_absolute()
                or ".." in Path(relative).parts
                or not isinstance(mode, str)
                or not re.fullmatch(r"0[45]00", mode)
                or not isinstance(digest, str)
                or _SHA256_RE.fullmatch(digest) is None
                or not isinstance(size, int)
                or size < 1
            ):
                errors.append("manifest_files_invalid")
                continue
            expected_files.add(relative)
            target = expanded.parent / relative
            try:
                metadata = target.stat(follow_symlinks=False)
                if (
                    not stat.S_ISREG(metadata.st_mode)
                    or metadata.st_uid != os.getuid()
                    or stat.S_IMODE(metadata.st_mode) != int(mode, 8)
                    or metadata.st_size != size
                    or file_sha256(target) != digest
                ):
                    errors.append("package_file_identity_invalid")
            except OSError:
                errors.append("package_file_unavailable")
        observed_files = {
            path.relative_to(expanded.parent).as_posix()
            for path in expanded.parent.rglob("*")
            if path.is_file() and path != expanded
        }
        if observed_files != expected_files:
            errors.append("package_file_set_mismatch")
    try:
        metadata = binary.stat(follow_symlinks=False)
        if (
            not stat.S_ISREG(metadata.st_mode)
            or metadata.st_uid != os.getuid()
            or stat.S_IMODE(metadata.st_mode) != 0o500
        ):
            errors.append("binary_identity_or_mode_invalid")
        elif not isinstance(binary_material, dict) or file_sha256(binary) != binary_material.get(
            "sha256"
        ):
            errors.append("binary_digest_mismatch")
        elif _binary_version(binary) != manifest.get("version"):
            errors.append("binary_version_mismatch")
    except (OSError, subprocess.SubprocessError):
        errors.append("binary_unavailable")
    return {
        "schema": "ai-agent-runtime.codex-release-verification.v1",
        "manifest_path": str(expanded.resolve(strict=False)),
        "release_id": manifest.get("release_id"),
        "version": manifest.get("version"),
        "accepted": not errors,
        "activated": False,
        "errors": errors,
    }
