"""Bundled snapshot loading and validation.

The snapshot is immutable input data: tile id, origin path and the expiry
moment that was recorded on the old Redis node.  Prewarm may only restore
these values; it never mutates the snapshot.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

_SNAPSHOT_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_TILE_ID_RE = re.compile(r"^[A-Za-z0-9._/-]+$")


class SnapshotError(ValueError):
    pass


def parse_utc(value: object, field: str) -> int:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotError(f"{field} 必须是非空 ISO-8601 字符串")
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise SnapshotError(f"{field} 不是合法 ISO-8601 时间: {value!r}") from exc
    if parsed.tzinfo is None:
        raise SnapshotError(f"{field} 必须带时区（建议 UTC）: {value!r}")
    return int(parsed.astimezone(UTC).timestamp())


@dataclass(frozen=True)
class SnapshotTile:
    tile_id: str
    source_path: str
    original_expiry: int

    @property
    def original_expiry_iso(self) -> str:
        return datetime.fromtimestamp(self.original_expiry, tz=UTC).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: str
    snapshot_at: int
    source_cluster: str
    tiles: tuple[SnapshotTile, ...]

    @property
    def snapshot_at_iso(self) -> str:
        return datetime.fromtimestamp(self.snapshot_at, tz=UTC).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    @property
    def tile_map(self) -> dict[str, SnapshotTile]:
        return {tile.tile_id: tile for tile in self.tiles}


def _validate_tile_id(tile_id: object, index: int) -> str:
    if not isinstance(tile_id, str):
        raise SnapshotError(f"tiles[{index}].tile_id 必须是字符串")
    value = tile_id.strip()
    if (
        not value
        or len(value) > 128
        or not _TILE_ID_RE.fullmatch(value)
        or value.startswith("/")
        or value.endswith("/")
        or ".." in value
        or "//" in value
    ):
        raise SnapshotError(f"tiles[{index}].tile_id 不合法: {tile_id!r}")
    return value


def _validate_source_path(path: object, index: int) -> str:
    if not isinstance(path, str):
        raise SnapshotError(f"tiles[{index}].source_path 必须是字符串")
    value = path.strip()
    if not value or len(value) > 2048:
        raise SnapshotError(f"tiles[{index}].source_path 长度不合法")
    if any(ord(ch) < 32 for ch in value):
        raise SnapshotError(f"tiles[{index}].source_path 含控制字符")
    return value


def parse_snapshot(payload: object) -> Snapshot:
    if not isinstance(payload, dict):
        raise SnapshotError("快照根节点必须是 JSON 对象")

    snapshot_id = payload.get("snapshot_id")
    if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID_RE.fullmatch(
        snapshot_id.strip()
    ):
        raise SnapshotError("snapshot_id 必须匹配 [A-Za-z0-9._-]+")
    snapshot_id = snapshot_id.strip()

    snapshot_at = parse_utc(payload.get("snapshot_at"), "snapshot_at")
    source_cluster = payload.get("source_cluster", "")
    if not isinstance(source_cluster, str):
        raise SnapshotError("source_cluster 必须是字符串")

    raw_tiles = payload.get("tiles")
    if not isinstance(raw_tiles, list) or not raw_tiles:
        raise SnapshotError("tiles 必须是非空数组")

    tiles: list[SnapshotTile] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_tiles):
        if not isinstance(raw, dict):
            raise SnapshotError(f"tiles[{index}] 必须是对象")
        tile_id = _validate_tile_id(raw.get("tile_id"), index)
        if tile_id in seen:
            raise SnapshotError(f"tiles[{index}].tile_id 重复: {tile_id!r}")
        seen.add(tile_id)
        source_path = _validate_source_path(raw.get("source_path"), index)
        original_expiry = parse_utc(
            raw.get("original_expiry"), f"tiles[{index}].original_expiry"
        )
        tiles.append(
            SnapshotTile(
                tile_id=tile_id,
                source_path=source_path,
                original_expiry=original_expiry,
            )
        )

    return Snapshot(
        snapshot_id=snapshot_id,
        snapshot_at=snapshot_at,
        source_cluster=source_cluster.strip(),
        tiles=tuple(tiles),
    )


def load_snapshot(path: str | Path) -> Snapshot:
    file_path = Path(path)
    try:
        with file_path.open("r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except FileNotFoundError as exc:
        raise SnapshotError(f"快照文件不存在: {file_path}") from exc
    except json.JSONDecodeError as exc:
        raise SnapshotError(f"快照文件不是合法 JSON: {file_path}: {exc}") from exc
    snapshot = parse_snapshot(payload)
    return snapshot
