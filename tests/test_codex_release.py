import hashlib
import io
import json
import tarfile
from contextlib import AbstractContextManager
from pathlib import Path
from urllib.request import Request

import pytest

from ai_agent_runtime.artifacts import ArtifactError as InventoryError
from ai_agent_runtime.providers.codex.release import stage_codex_release, verify_codex_release


class _FakeResponse(AbstractContextManager["_FakeResponse"]):
    def __init__(self, payload: bytes, url: str) -> None:
        self._stream = io.BytesIO(payload)
        self._url = url

    def read(self, amount: int = -1) -> bytes:
        return self._stream.read(amount)

    def geturl(self) -> str:
        return self._url

    def __exit__(self, *args: object) -> None:
        return None


def _archive(*, name: str = "codex-x86_64-unknown-linux-musl") -> bytes:
    payload = b"#!/bin/sh\nprintf 'codex-cli 0.171.0\\n'\n"
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w:gz") as bundle:
        member = tarfile.TarInfo(name)
        member.mode = 0o755
        member.size = len(payload)
        bundle.addfile(member, io.BytesIO(payload))
    return output.getvalue()


def _opener(archive: bytes, *, digest: str | None = None):
    asset_url = (
        "https://releases.openai.com/codex/releases/0.171.0/"
        "codex-x86_64-unknown-linux-musl.tar.gz"
    )
    metadata = json.dumps(
        {
            "tag_name": "rust-v0.171.0",
            "assets": [
                {
                    "name": "codex-x86_64-unknown-linux-musl.tar.gz",
                    "digest": f"sha256:{digest or hashlib.sha256(archive).hexdigest()}",
                    "browser_download_url": asset_url,
                }
            ],
        }
    ).encode()

    def open_url(request: Request, timeout: float) -> _FakeResponse:
        assert timeout == 30.0
        url = request.full_url
        if url.endswith("/channels/latest"):
            return _FakeResponse(metadata, url)
        assert url == asset_url
        return _FakeResponse(archive, url)

    return open_url


def test_stage_and_verify_codex_release_without_activation(tmp_path: Path) -> None:
    archive = _archive()
    root = tmp_path / "provider-releases"
    manifest = stage_codex_release(releases_root=root, opener=_opener(archive))

    assert manifest["version"] == "codex-cli 0.171.0"
    assert manifest["status"] == "STAGED_NOT_ACTIVATED"
    assert manifest["activated"] is False
    manifest_path = Path(str(manifest["manifest_path"]))
    assert manifest_path.parent.parent == root
    assert (manifest_path.parent / "codex").stat().st_mode & 0o777 == 0o500
    verification = verify_codex_release(manifest_path)
    assert verification["accepted"] is True
    assert verification["activated"] is False

    with pytest.raises(InventoryError, match="overwrite"):
        stage_codex_release(releases_root=root, opener=_opener(archive))


def test_stage_rejects_digest_mismatch_without_leaving_release(tmp_path: Path) -> None:
    archive = _archive()
    root = tmp_path / "provider-releases"
    with pytest.raises(InventoryError, match="digest mismatch"):
        stage_codex_release(
            releases_root=root,
            opener=_opener(archive, digest="0" * 64),
        )
    assert list(root.iterdir()) == []


def test_stage_rejects_unsafe_archive_member(tmp_path: Path) -> None:
    archive = _archive(name="../codex-x86_64-unknown-linux-musl")
    with pytest.raises(InventoryError, match="unsafe"):
        stage_codex_release(
            releases_root=tmp_path / "provider-releases",
            opener=_opener(archive),
        )


def test_stage_rejects_nonofficial_asset_url(tmp_path: Path) -> None:
    archive = _archive()

    def bad_opener(request: Request, timeout: float) -> _FakeResponse:
        del timeout
        metadata = json.dumps(
            {
                "tag_name": "rust-v0.171.0",
                "assets": [
                    {
                        "name": "codex-x86_64-unknown-linux-musl.tar.gz",
                        "digest": f"sha256:{hashlib.sha256(archive).hexdigest()}",
                        "browser_download_url": "https://example.com/codex.tar.gz",
                    }
                ],
            }
        ).encode()
        return _FakeResponse(metadata, request.full_url)

    with pytest.raises(InventoryError, match="official release origin"):
        stage_codex_release(
            releases_root=tmp_path / "provider-releases",
            opener=bad_opener,
        )
