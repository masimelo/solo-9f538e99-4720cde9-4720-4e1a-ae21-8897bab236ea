"""Redis-backed tile cache + prewarm run journal.

Invariants
---------
* A prewarm write is only allowed when the tile key is absent, the tile has
  not been explicitly updated/invalidated since the snapshot, and the
  snapshot expiry is still in the future.  The whole check-and-write is one
  Lua script, so it cannot interleave with an explicit write/invalidate.
* Every explicit write or invalidate marks the tile as ``touched``.  The
  marker is never cleared by prewarm, so a later miss cannot resurrect the
  snapshot's old path.  A newer explicit write simply supplies a new value.
* The journal lives in Redis alongside the tile data, so a retry after a
  process restart or a lost HTTP reply keeps the earlier outcomes.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

import redis

from .snapshot import SnapshotTile

RESULT_LABELS = {
    "recovered": "已恢复",
    "already_present": "已存在，跳过",
    "touched_after_snapshot": "快照后已更新/失效，跳过",
    "expired": "已过期，跳过",
    "error": "写入失败",
}

RESULT_CLASSES = {
    "recovered": "ok",
    "already_present": "muted",
    "touched_after_snapshot": "warn",
    "expired": "muted",
    "error": "danger",
}

LAST_ACTION_LABELS = {
    "write": "页面写入新路径",
    "invalidate": "页面失效",
    "prewarm": "快照预热",
    "reschedule": "到期时刻调期",
}

RESCHEDULE_CONFLICT_LABELS = {
    "missing": "瓦片已不存在（被失效、淘汰或自然过期）",
    "persisted": "瓦片已被改写为无到期时间的键",
    "expiry_changed": "实际到期时刻已被改写或另行调期",
    "already_expired": "生效前已自然过期",
    "target_passed": "目标整分钟在生效时已经过去",
    "generation_changed": "瓦片在计划生成后被改写、失效或另行调期",
}

RUN_STATUS_LABELS = {
    "running": "运行中",
    "completed": "已完成",
    "completed_with_errors": "完成但有错误",
    "interrupted": "已中断",
}

RUN_STATUS_CLASSES = {
    "running": "running",
    "completed": "ok",
    "completed_with_errors": "warn",
    "interrupted": "danger",
}

RUN_KEY_PREFIX = "prewarm:run:"
RUN_INDEX_KEY = "prewarm:runs"
RUN_LOCK_KEY = "prewarm:lock"
RUN_LOCK_TTL_SECONDS = 20
RUN_STALE_AFTER_SECONDS = 15
RUN_HISTORY_LIMIT = 100
RUN_RETENTION_SECONDS = 30 * 24 * 3600

PREWARM_LUA = """
-- KEYS[1] tile key, KEYS[2] metadata key
-- ARGV[1] source path, ARGV[2] original expiry epoch, ARGV[3] now epoch,
-- ARGV[4] snapshot id
local current = redis.call('GET', KEYS[1])
if redis.call('HEXISTS', KEYS[2], 'touched') == 1 then
  return {'touched_after_snapshot', current or ''}
end
if current then
  return {'already_present', current}
end
if tonumber(ARGV[2]) <= tonumber(ARGV[3]) then
  return {'expired', ''}
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('EXPIREAT', KEYS[1], ARGV[2])
redis.call('HSET', KEYS[2],
  'prewarmed', '1',
  'last_action', 'prewarm',
  'last_action_at', ARGV[3],
  'expires_at', ARGV[2],
  'snapshot_id', ARGV[4])
return {'recovered', ''}
"""

WRITE_LUA = """
-- KEYS[1] tile key, KEYS[2] metadata key
-- ARGV[1] new path, ARGV[2] ttl seconds, ARGV[3] now epoch
local expiry = tonumber(ARGV[3]) + tonumber(ARGV[2])
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
redis.call('HINCRBY', KEYS[2], 'generation', 1)
redis.call('HSET', KEYS[2],
  'touched', '1',
  'last_action', 'write',
  'last_action_at', ARGV[3],
  'path', ARGV[1],
  'expires_at', tostring(expiry))
return 1
"""

INVALIDATE_LUA = """
-- KEYS[1] tile key, KEYS[2] metadata key
-- ARGV[1] now epoch
local existed = redis.call('EXISTS', KEYS[1])
redis.call('DEL', KEYS[1])
redis.call('HINCRBY', KEYS[2], 'generation', 1)
redis.call('HSET', KEYS[2],
  'touched', '1',
  'last_action', 'invalidate',
  'last_action_at', ARGV[1])
redis.call('HDEL', KEYS[2], 'expires_at', 'path')
return existed
"""

REFRESH_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

RELEASE_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

RESCHEDULE_LUA = """
-- Atomic whole-batch expiry reschedule. All checks pass for every tile
-- before any tile is touched; otherwise Redis performs no writes at all.
--
-- KEYS: interleaved tile key / metadata key pairs, tile keys first half.
-- ARGV: [1] now-ms, [2] batch id, then per tile (3 args each):
--   expected generation, expected pexpiretime-ms, new pexpireat-ms
local half = #KEYS / 2
local now_ms = tonumber(ARGV[1])
local batch_id = ARGV[2]
local conflicts = {}
for i = 1, half do
  local tile_key = KEYS[i]
  local meta_key = KEYS[half + i]
  local base = 3 + (i - 1) * 3
  local expected_gen = tonumber(ARGV[base])
  local expected_expiry_ms = tonumber(ARGV[base + 1])
  local new_expiry_ms = tonumber(ARGV[base + 2])

  local pttl = redis.call('PTTL', tile_key)
  if pttl < 0 then
    -- -2: key gone (invalidated / evicted / naturally expired),
    -- -1: key exists without an expiry (rewritten to a persistent value).
    conflicts[#conflicts + 1] = {
      KEYS[i], pttl == -1 and 'persisted' or 'missing', '', ''}
  else
    local actual_ms = redis.call('PEXPIRETIME', tile_key)
    if actual_ms ~= expected_expiry_ms then
      conflicts[#conflicts + 1] = {
        KEYS[i], 'expiry_changed', tostring(actual_ms), ''}
    elseif actual_ms <= now_ms then
      conflicts[#conflicts + 1] = {
        KEYS[i], 'already_expired', tostring(actual_ms), ''}
    elseif new_expiry_ms <= now_ms then
      conflicts[#conflicts + 1] = {
        KEYS[i], 'target_passed', tostring(new_expiry_ms), ''}
    else
      local gen = tonumber(redis.call('HGET', meta_key, 'generation') or '0')
      if gen ~= expected_gen then
        conflicts[#conflicts + 1] = {
          KEYS[i], 'generation_changed', tostring(gen), ''}
      end
    end
  end
end

if #conflicts > 0 then
  local flat = {'conflict', tostring(#conflicts)}
  for i = 1, #conflicts do
    flat[#flat + 1] = conflicts[i][1]
    flat[#flat + 1] = conflicts[i][2]
    flat[#flat + 1] = conflicts[i][3]
  end
  return flat
end

for i = 1, half do
  local tile_key = KEYS[i]
  local meta_key = KEYS[half + i]
  local base = 3 + (i - 1) * 3
  local new_expiry_ms = tonumber(ARGV[base + 2])
  local new_expiry_s = math.floor(new_expiry_ms / 1000)
  redis.call('PEXPIREAT', tile_key, new_expiry_ms)
  redis.call('HINCRBY', meta_key, 'generation', 1)
  redis.call('HSET', meta_key,
    'last_action', 'reschedule',
    'last_action_at', tostring(math.floor(now_ms / 1000)),
    'expires_at', tostring(new_expiry_s),
    'reschedule_batch', batch_id)
end
return {'ok', tostring(half)}
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def utc_iso(ts: int | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def _int(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _outcome_for(
    status: str, tile: SnapshotTile, existing_path: str | None
) -> PrewarmOutcome:
    expiry_iso = tile.original_expiry_iso
    if status == "recovered":
        return PrewarmOutcome(status, f"按原到期时刻 {expiry_iso} 写入源站路径", None)
    if status == "already_present":
        if existing_path and existing_path != tile.source_path:
            return PrewarmOutcome(
                status,
                f"新库已有该瓦片（路径与快照不同，保持现状）: {existing_path}",
                existing_path,
            )
        return PrewarmOutcome(status, "新库已有该瓦片，保持现状", existing_path)
    if status == "touched_after_snapshot":
        detail = "快照之后该瓦片已被页面更新或失效，禁止回写旧路径"
        if existing_path:
            detail += f"；当前路径: {existing_path}"
        return PrewarmOutcome(status, detail, existing_path or None)
    if status == "expired":
        return PrewarmOutcome(status, f"原到期时刻 {expiry_iso} 已过，不补写", None)
    return PrewarmOutcome(status, "未知结果", existing_path)


@dataclass
class TileState:
    tile_id: str
    cached: bool
    path: str | None = None
    ttl: int = -2
    expires_at: int | None = None
    touched: bool = False
    last_action: str | None = None
    last_action_at: int | None = None
    generation: int = 0
    prewarmed: bool = False
    snapshot_id: str | None = None

    @property
    def state_label(self) -> str:
        if self.cached:
            return "已缓存"
        if self.touched:
            return "未命中（已更新/失效）"
        return "未命中"

    @property
    def state_class(self) -> str:
        if self.cached:
            return "ok"
        if self.touched:
            return "warn"
        return "muted"


@dataclass
class PrewarmOutcome:
    status: str
    detail: str
    existing_path: str | None = None


@dataclass(frozen=True)
class RescheduleBaseline:
    """Pre-apply truth about one selected tile, read straight from Redis."""

    tile_id: str
    has_ttl: bool
    pexpire_ms: int | None
    generation: int


@dataclass(frozen=True)
class RescheduleAssignment:
    tile_id: str
    new_expires_at: int  # UTC whole minute, seconds


@dataclass(frozen=True)
class RescheduleConflict:
    tile_id: str
    reason: str
    reason_label: str
    actual_expires_at: int | None = None


@dataclass(frozen=True)
class RescheduleResult:
    applied: bool
    conflicts: list[RescheduleConflict]


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


class TileStore:
    def __init__(
        self,
        client: redis.Redis,
        *,
        snapshot_id: str,
        tile_key_prefix: str = "tile:",
        meta_key_prefix: str = "tile-meta:",
        lock_stale_seconds: int = RUN_STALE_AFTER_SECONDS,
    ) -> None:
        self.client = client
        self.snapshot_id = snapshot_id
        self.tile_key_prefix = tile_key_prefix
        self.meta_key_prefix = meta_key_prefix
        self.lock_stale_seconds = lock_stale_seconds
        self._prewarm_script = client.register_script(PREWARM_LUA)
        self._write_script = client.register_script(WRITE_LUA)
        self._invalidate_script = client.register_script(INVALIDATE_LUA)
        self._reschedule_script = client.register_script(RESCHEDULE_LUA)

    # -- keys ---------------------------------------------------------------
    def tile_key(self, tile_id: str) -> str:
        return f"{self.tile_key_prefix}{tile_id}"

    def meta_key(self, tile_id: str) -> str:
        return f"{self.meta_key_prefix}{tile_id}"

    # -- cache operations ---------------------------------------------------
    def prewarm_tile(self, tile: SnapshotTile, now: int) -> PrewarmOutcome:
        raw = self._prewarm_script(
            keys=[self.tile_key(tile.tile_id), self.meta_key(tile.tile_id)],
            args=[tile.source_path, tile.original_expiry, now, self.snapshot_id],
        )
        status = _text(raw[0]) if raw else "error"
        existing = _text(raw[1]) if raw and len(raw) > 1 else None
        return _outcome_for(status, tile, existing or None)

    def write_tile(self, tile_id: str, path: str, ttl_seconds: int, now: int) -> None:
        self._write_script(
            keys=[self.tile_key(tile_id), self.meta_key(tile_id)],
            args=[path, ttl_seconds, now],
        )

    def invalidate_tile(self, tile_id: str, now: int) -> bool:
        existed = self._invalidate_script(
            keys=[self.tile_key(tile_id), self.meta_key(tile_id)],
            args=[now],
        )
        return bool(_int(existed))

    # -- reschedule ----------------------------------------------------------
    def fetch_reschedule_baseline(
        self, tile_ids: list[str]
    ) -> dict[str, "RescheduleBaseline"]:
        """Fresh pre-apply snapshot of each selected tile's real expiry.

        The millisecond PEXPIRETIME and metadata generation captured here
        are the exact values the atomic Lua script re-verifies, so a
        rewrite/invalidate/reschedule/natural expiry between planning and
        application is detected and aborts the whole batch.
        """
        if not tile_ids:
            return {}
        pipe = self.client.pipeline(transaction=False)
        for tile_id in tile_ids:
            pipe.pttl(self.tile_key(tile_id))
            pipe.pexpiretime(self.tile_key(tile_id))
            pipe.hget(self.meta_key(tile_id), "generation")
        raw = pipe.execute()
        baselines: dict[str, RescheduleBaseline] = {}
        for index, tile_id in enumerate(tile_ids):
            pttl, pexpiretime, generation = raw[index * 3 : index * 3 + 3]
            pttl_int = _int(pttl, -2)
            pexpire_int = _int(pexpiretime, -2)
            baselines[tile_id] = RescheduleBaseline(
                tile_id=tile_id,
                has_ttl=pttl_int >= 0,
                pexpire_ms=pexpire_int if pexpire_int >= 0 else None,
                generation=_int(generation, 0),
            )
        return baselines

    def apply_reschedule(
        self,
        assignments: list["RescheduleAssignment"],
        baselines: dict[str, "RescheduleBaseline"],
        *,
        batch_id: str,
        now_ms: int,
    ) -> "RescheduleResult":
        """Apply the whole plan in one atomic Lua execution.

        Either every selected tile gets its new ``PEXPIREAT`` (and a bumped
        generation), or Redis changes nothing and the conflicting tiles are
        returned with reasons.
        """
        tile_ids = [item.tile_id for item in assignments]
        tile_keys = [self.tile_key(tile_id) for tile_id in tile_ids]
        meta_keys = [self.meta_key(tile_id) for tile_id in tile_ids]
        args: list = [now_ms, batch_id]
        for item in assignments:
            baseline = baselines[item.tile_id]
            if baseline.pexpire_ms is None:
                raise ValueError(
                    f"tile {item.tile_id} has no TTL; cannot reschedule"
                )
            args.extend(
                [
                    baseline.generation,
                    baseline.pexpire_ms,
                    int(item.new_expires_at) * 1000,
                ]
            )
        raw = self._reschedule_script(keys=tile_keys + meta_keys, args=args)
        status = _text(raw[0]) if raw else "error"
        if status == "ok":
            return RescheduleResult(applied=True, conflicts=[])
        conflicts: list[RescheduleConflict] = []
        count = _int(raw[1]) if len(raw) > 1 else 0
        for index in range(count):
            offset = 2 + index * 3
            key_text = _text(raw[offset]) or ""
            reason = _text(raw[offset + 1]) or "unknown"
            actual_ms = _int(raw[offset + 2], 0) or None
            tile_id = (
                key_text[len(self.tile_key_prefix) :]
                if key_text.startswith(self.tile_key_prefix)
                else key_text
            )
            conflicts.append(
                RescheduleConflict(
                    tile_id=tile_id,
                    reason=reason,
                    reason_label=RESCHEDULE_CONFLICT_LABELS.get(reason, reason),
                    actual_expires_at=(
                        actual_ms // 1000 if reason == "expiry_changed" and actual_ms
                        else None
                    ),
                )
            )
        return RescheduleResult(applied=False, conflicts=conflicts)

    # -- inspection ---------------------------------------------------------
    def inspect_tile(self, tile_id: str, now: int) -> TileState:
        pipe = self.client.pipeline(transaction=False)
        pipe.get(self.tile_key(tile_id))
        pipe.ttl(self.tile_key(tile_id))
        pipe.hgetall(self.meta_key(tile_id))
        path, ttl, meta = pipe.execute()
        return self._state_from(tile_id, path, ttl, meta, now)

    def inspect_tiles(self, tile_ids: Iterable[str], now: int) -> dict[str, TileState]:
        tile_ids = list(tile_ids)
        if not tile_ids:
            return {}
        pipe = self.client.pipeline(transaction=False)
        for tile_id in tile_ids:
            pipe.get(self.tile_key(tile_id))
            pipe.ttl(self.tile_key(tile_id))
            pipe.hgetall(self.meta_key(tile_id))
        results = pipe.execute()
        states: dict[str, TileState] = {}
        for index, tile_id in enumerate(tile_ids):
            path, ttl, meta = results[index * 3 : index * 3 + 3]
            states[tile_id] = self._state_from(tile_id, path, ttl, meta, now)
        return states

    @staticmethod
    def _state_from(tile_id: str, path, ttl, meta, now: int) -> TileState:
        meta = meta or {}
        path_text = _text(path)
        ttl_int = _int(ttl, -2)
        cached = ttl_int != -2
        expires_at = None
        if cached:
            recorded = meta.get("expires_at")
            expires_at = _int(recorded, 0) or (now + ttl_int if ttl_int > 0 else None)
        last_at = meta.get("last_action_at")
        return TileState(
            tile_id=tile_id,
            cached=cached,
            path=path_text,
            ttl=ttl_int,
            expires_at=expires_at,
            touched=_int(meta.get("touched")) == 1,
            last_action=_text(meta.get("last_action")),
            last_action_at=_int(last_at, 0) or None,
            generation=_int(meta.get("generation")),
            prewarmed=_int(meta.get("prewarmed")) == 1,
            snapshot_id=_text(meta.get("snapshot_id")),
        )

    # -- run lock ------------------------------------------------------------
    def acquire_run_lock(self, holder: str, ttl: int = RUN_LOCK_TTL_SECONDS) -> bool:
        return bool(self.client.set(RUN_LOCK_KEY, holder, nx=True, ex=ttl))

    def refresh_run_lock(self, holder: str, ttl: int = RUN_LOCK_TTL_SECONDS) -> bool:
        return bool(self.client.eval(REFRESH_LOCK_LUA, 1, RUN_LOCK_KEY, holder, ttl))

    def release_run_lock(self, holder: str) -> None:
        self.client.eval(RELEASE_LOCK_LUA, 1, RUN_LOCK_KEY, holder)

    def run_lock_holder(self) -> str | None:
        return _text(self.client.get(RUN_LOCK_KEY))

    def live_lock_holder(
        self, now: int, *, stale_after: int | None = None
    ) -> str | None:
        """Return the holder only if its run is genuinely still running.

        A lock left behind by a dead process must not block a retry until its
        TTL runs out, so staleness is judged by the run heartbeat.
        """
        holder = self.run_lock_holder()
        if not holder:
            return None
        live = self.run_liveness(holder)
        if live is None or live["status"] != "running":
            return None
        window = self.lock_stale_seconds if stale_after is None else stale_after
        if now - live["heartbeat_at"] > window:
            return None
        return holder

    def start_run_lock(
        self,
        run_id: str,
        now: int,
        *,
        ttl: int = RUN_LOCK_TTL_SECONDS,
        stale_after: int | None = None,
    ) -> tuple[bool, str | None]:
        """Acquire the single-flight lock, taking over an abandoned one.

        Returns ``(acquired, previous_holder)``.  A holder is considered
        abandoned when its run does not exist, is no longer running, or has
        not refreshed its heartbeat for ``stale_after`` seconds — the normal
        case after an interrupted prewarm.
        """
        if self.acquire_run_lock(run_id, ttl):
            return True, None
        previous = self.run_lock_holder()
        if not previous:
            return self.acquire_run_lock(run_id, ttl), None
        live = self.run_liveness(previous)
        window = self.lock_stale_seconds if stale_after is None else stale_after
        abandoned = (
            live is None
            or live["status"] != "running"
            or now - live["heartbeat_at"] > window
        )
        if not abandoned:
            return False, previous
        self.release_run_lock(previous)
        if live is not None and live["status"] == "running":
            self._mark_interrupted(previous, now)
        return self.acquire_run_lock(run_id, ttl), previous

    def takeover_hint(
        self, now: int, *, stale_after: int | None = None
    ) -> tuple[str, int] | None:
        """Explain why a retry is currently refused.

        Returns ``(holder, seconds_until_takeover)`` when the lock is held by a
        run whose heartbeat is merely still warm, ``None`` otherwise.
        """
        holder = self.run_lock_holder()
        if not holder:
            return None
        live = self.run_liveness(holder)
        if live is None or live["status"] != "running":
            return None
        window = self.lock_stale_seconds if stale_after is None else stale_after
        remaining = window - (now - live["heartbeat_at"])
        if remaining <= 0:
            return None
        return holder, remaining

    # -- run journal ---------------------------------------------------------
    @staticmethod
    def new_run_id(now: int) -> str:
        stamp = datetime.fromtimestamp(now, tz=UTC).strftime("%Y%m%dT%H%M%SZ")
        return f"{stamp}-{uuid.uuid4().hex[:8]}"

    def create_run(
        self,
        *,
        snapshot_id: str,
        snapshot_at: int,
        total: int,
        now: int,
        run_id: str | None = None,
    ) -> dict:
        run_id = run_id or self.new_run_id(now)
        meta_key = f"{RUN_KEY_PREFIX}{run_id}"
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(
            meta_key,
            mapping={
                "run_id": run_id,
                "snapshot_id": snapshot_id,
                "snapshot_at": snapshot_at,
                "status": "running",
                "started_at": now,
                "heartbeat_at": now,
                "total": total,
                "processed": 0,
                "recovered": 0,
                "skipped": 0,
                "present": 0,
                "touched": 0,
                "expired": 0,
                "errors": 0,
            },
        )
        pipe.expire(meta_key, RUN_RETENTION_SECONDS + 3600)
        pipe.lpush(RUN_INDEX_KEY, run_id)
        pipe.ltrim(RUN_INDEX_KEY, 0, RUN_HISTORY_LIMIT - 1)
        pipe.execute()
        return {
            "run_id": run_id,
            "status": "running",
            "started_at": now,
            "total": total,
        }

    def record_item(self, run_id: str, item: dict, now: int) -> None:
        meta_key = f"{RUN_KEY_PREFIX}{run_id}"
        items_key = f"{meta_key}:items"
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(items_key, item["tile_id"], json.dumps(item, ensure_ascii=False))
        pipe.expire(items_key, RUN_RETENTION_SECONDS)
        pipe.hset(meta_key, mapping={"heartbeat_at": now, "processed": item["seq"] + 1})
        pipe.execute()

    def heartbeat_run(self, run_id: str, now: int) -> None:
        meta_key = f"{RUN_KEY_PREFIX}{run_id}"
        if self.client.exists(meta_key):
            self.client.hset(meta_key, "heartbeat_at", now)

    def finish_run(self, run_id: str, status: str, counts: dict, now: int) -> None:
        meta_key = f"{RUN_KEY_PREFIX}{run_id}"
        mapping = {
            "status": status,
            "finished_at": now,
            "heartbeat_at": now,
            "processed": counts["processed"],
            "recovered": counts["recovered"],
            "skipped": counts["skipped"],
            "present": counts["present"],
            "touched": counts["touched"],
            "expired": counts["expired"],
            "errors": counts["errors"],
        }
        self.client.hset(meta_key, mapping=mapping)
        self.client.expire(meta_key, RUN_RETENTION_SECONDS)

    def run_liveness(self, run_id: str) -> dict | None:
        meta = self.client.hgetall(f"{RUN_KEY_PREFIX}{run_id}")
        if not meta:
            return None
        return {
            "run_id": run_id,
            "status": _text(meta.get("status")) or "running",
            "heartbeat_at": _int(meta.get("heartbeat_at")),
        }

    def abandon_run(self, run_id: str, now: int, reason: str) -> None:
        """Close out a run that lost the single-flight race / never started."""
        self.client.hset(
            f"{RUN_KEY_PREFIX}{run_id}",
            mapping={
                "status": "interrupted",
                "interrupted_at": now,
                "abort_reason": reason,
                "finished_at": now,
            },
        )

    def _mark_interrupted(self, run_id: str, now: int) -> None:
        self.client.hset(
            f"{RUN_KEY_PREFIX}{run_id}",
            mapping={"status": "interrupted", "interrupted_at": now},
        )

    def mark_interrupted_runs(
        self, now: int, *, stale_after: int = 60, scan: int = 40
    ) -> list[str]:
        """Flag abandoned ``running`` runs so history reads honestly.

        The run holding a live single-flight lock is skipped: it is demonstrably
        being executed, even if this page instance does not own its thread.
        """
        run_ids = self.client.lrange(RUN_INDEX_KEY, 0, scan - 1)
        live_holder = self.live_lock_holder(now)
        marked = []
        for run_id in run_ids:
            if live_holder is not None and run_id == live_holder:
                continue
            live = self.run_liveness(run_id)
            if (
                live is not None
                and live["status"] == "running"
                and (
                    now - live["heartbeat_at"] > stale_after
                    or live["heartbeat_at"] <= 0
                )
            ):
                self._mark_interrupted(run_id, now)
                marked.append(run_id)
        return marked

    def get_run(self, run_id: str, now: int | None = None) -> dict | None:
        now = int(now if now is not None else datetime.now(UTC).timestamp())
        meta = self.client.hgetall(f"{RUN_KEY_PREFIX}{run_id}")
        if not meta:
            return None
        raw_items = self.client.hgetall(f"{RUN_KEY_PREFIX}{run_id}:items")
        items = []
        for payload in raw_items.values():
            try:
                items.append(json.loads(payload))
            except (TypeError, ValueError):
                continue
        items.sort(key=lambda item: item.get("seq", 0))
        return self._run_from_meta(meta, items, now)

    def list_runs(self, limit: int = 8, now: int | None = None) -> list[dict]:
        now = int(now if now is not None else datetime.now(UTC).timestamp())
        run_ids = self.client.lrange(RUN_INDEX_KEY, 0, max(limit - 1, 0))
        if not run_ids:
            return []
        pipe = self.client.pipeline(transaction=False)
        for run_id in run_ids:
            pipe.hgetall(f"{RUN_KEY_PREFIX}{run_id}")
        metas = pipe.execute()
        runs = []
        for meta in metas:
            if not meta:
                continue
            runs.append(self._run_from_meta(meta, [], now))
        return runs

    @staticmethod
    def _run_from_meta(meta: dict, items: list[dict], now: int) -> dict:
        run = {
            "run_id": _text(meta.get("run_id")) or "",
            "snapshot_id": _text(meta.get("snapshot_id")) or "",
            "snapshot_at": _int(meta.get("snapshot_at")),
            "status": _text(meta.get("status")) or "running",
            "started_at": _int(meta.get("started_at")),
            "finished_at": _int(meta.get("finished_at")) or None,
            "interrupted_at": _int(meta.get("interrupted_at")) or None,
            "heartbeat_at": _int(meta.get("heartbeat_at")),
            "total": _int(meta.get("total")),
            "processed": _int(meta.get("processed")),
            "recovered": _int(meta.get("recovered")),
            "skipped": _int(meta.get("skipped")),
            "present": _int(meta.get("present")),
            "touched": _int(meta.get("touched")),
            "expired": _int(meta.get("expired")),
            "errors": _int(meta.get("errors")),
            "items": items,
        }
        run["status_label"] = RUN_STATUS_LABELS.get(run["status"], run["status"])
        run["status_class"] = RUN_STATUS_CLASSES.get(run["status"], "muted")
        run["stale"] = run["status"] == "running" and (
            run["heartbeat_at"] <= 0 or now - run["heartbeat_at"] > 60
        )
        run["finished_at_iso"] = utc_iso(run["finished_at"])
        run["started_at_iso"] = utc_iso(run["started_at"])
        return run
