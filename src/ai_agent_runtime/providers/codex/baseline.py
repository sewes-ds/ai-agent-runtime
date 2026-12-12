"""Pin a resumed transcript before granting permission to start its writer."""

import hashlib
import os
import stat
from pathlib import Path
from typing import Any

from ai_agent_runtime.providers.codex.rollout import RolloutContractError


def launch_boundary(
    path: Path, device: int, inode: int, session_id: str, *, offset: int | None = None
) -> dict[str, Any]:
    """Anchor a complete record boundary without reading the whole history."""
    if not path.is_absolute() or not session_id:
        raise RolloutContractError("missing resume provenance")
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or (info.st_dev, info.st_ino) != (device, inode)
        ):
            raise RolloutContractError("resume source identity changed")
        end = info.st_size if offset is None else offset
        if not 0 <= end <= info.st_size:
            raise RolloutContractError("resume source truncated")
        size = min(end, 4096)
        anchor = os.pread(fd, size, end - size)
        if len(anchor) != size or (end and not anchor.endswith(b"\n")):
            raise RolloutContractError("resume source has an incomplete record")
        return {
            "session_id": session_id,
            "path": str(path),
            "device": device,
            "inode": inode,
            "offset": end,
            "anchor": hashlib.sha256(anchor).hexdigest(),
        }
    finally:
        os.close(fd)


def verify_boundary(boundary: object, path: Path, device: int, inode: int, session_id: str) -> int:
    if not isinstance(boundary, dict) or type(boundary.get("offset")) is not int:
        raise RolloutContractError("invalid resume boundary")
    offset = int(boundary["offset"])
    if boundary != launch_boundary(path, device, inode, session_id, offset=offset):
        raise RolloutContractError("resume boundary changed")
    return offset
