"""Shared fail-closed helpers for digest-protected Runtime artifacts."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path


class ArtifactError(ValueError):
    """A Runtime artifact is unsafe, malformed, or inconsistent."""


def artifact_digest(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


def write_json_artifact(path: Path, payload: dict[str, object]) -> None:
    """Create one private JSON artifact atomically and refuse replacement."""

    if not path.is_absolute() or path == Path("/") or ".." in path.parts:
        raise ArtifactError("artifact path must be absolute, non-root, and traversal-free")
    if path.exists() or path.is_symlink():
        raise ArtifactError(f"refusing to overwrite artifact: {path}")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    encoded = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)
        parent_descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent_descriptor)
        finally:
            os.close(parent_descriptor)
    finally:
        temporary.unlink(missing_ok=True)
