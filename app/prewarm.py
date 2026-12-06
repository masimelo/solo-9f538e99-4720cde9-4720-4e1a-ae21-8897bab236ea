"""Prewarm orchestration: sequential, idempotent, retry-safe."""

from __future__ import annotations

import logging
import threading
import time
from datetime import UTC, datetime

from .snapshot import Snapshot, SnapshotTile
from .store import RESULT_CLASSES, RESULT_LABELS, TileStore

log = logging.getLogger(__name__)


class RunAlreadyActive(RuntimeError):
    """Another prewarm run currently holds the single-flight lock."""

    def __init__(self, holder: str | None):
        super().__init__(holder or "unknown")
        self.holder = holder


def now_epoch(clock=None) -> int:
    if clock is not None:
        return int(clock())
    return int(datetime.now(UTC).timestamp())


def _iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _error_item(tile: SnapshotTile, now: int, exc: Exception) -> dict:
    return {
        "tile_id": tile.tile_id,
        "source_path": tile.source_path,
        "original_expiry": tile.original_expiry,
        "original_expiry_iso": tile.original_expiry_iso,
        "status": "error",
        "status_label": RESULT_LABELS["error"],
        "status_class": RESULT_CLASSES["error"],
        "detail": f"Redis 操作失败: {exc.__class__.__name__}: {exc}",
        "existing_path": None,
        "at": now,
        "at_iso": _iso(now),
    }


def prewarm_one(store: TileStore, tile: SnapshotTile, now: int) -> dict:
    """Decide and execute one tile.

    The decision (present / touched / expired / write) happens atomically in
    the store's Lua script, so a concurrent page write or invalidate can
    never be overwritten by a stale snapshot value.
    """
    outcome = store.prewarm_tile(tile, now)
    return {
        "tile_id": tile.tile_id,
        "source_path": tile.source_path,
        "original_expiry": tile.original_expiry,
        "original_expiry_iso": tile.original_expiry_iso,
        "status": outcome.status,
        "status_label": RESULT_LABELS.get(outcome.status, outcome.status),
        "status_class": RESULT_CLASSES.get(outcome.status, "muted"),
        "detail": outcome.detail,
        "existing_path": outcome.existing_path,
        "at": now,
        "at_iso": _iso(now),
    }


def _new_counts() -> dict:
    return {
        "processed": 0,
        "recovered": 0,
        "skipped": 0,
        "present": 0,
        "touched": 0,
        "expired": 0,
        "errors": 0,
    }


def _tally(counts: dict, status: str) -> None:
    counts["processed"] += 1
    if status == "recovered":
        counts["recovered"] += 1
    elif status == "already_present":
        counts["present"] += 1
        counts["skipped"] += 1
    elif status == "touched_after_snapshot":
        counts["touched"] += 1
        counts["skipped"] += 1
    elif status == "expired":
        counts["expired"] += 1
        counts["skipped"] += 1
    else:
        counts["errors"] += 1


def _final_status(counts: dict) -> str:
    return "completed_with_errors" if counts["errors"] else "completed"


def _counts_from_run(store: TileStore, run_id: str) -> dict:
    """Recompute counts from journaled items (used when a run dies mid-way)."""
    counts = _new_counts()
    run = store.get_run(run_id)
    for item in (run or {}).get("items", []):
        _tally(counts, item.get("status", "error"))
    return counts


def execute_run(
    store: TileStore,
    snapshot: Snapshot,
    run_id: str,
    *,
    clock=None,
    sleep_seconds: float = 0.0,
    lock_holder: str | None = None,
) -> str:
    """Execute an already-created run; returns the run id.

    Every item is journaled to Redis immediately after its decision, so an
    interrupted run (process death, lost HTTP reply) still shows per-item
    outcomes.  Re-running with the same snapshot is safe: items already
    restored report ``already_present``; explicitly touched items are still
    refused.
    """
    counts = _new_counts()
    try:
        for seq, tile in enumerate(snapshot.tiles):
            if sleep_seconds:
                time.sleep(sleep_seconds)
            at = now_epoch(clock)
            # Keep the run heartbeat and the single-flight lock alive so a
            # concurrent retry can tell "still running" from "abandoned".
            store.heartbeat_run(run_id, at)
            if lock_holder is not None:
                refreshed = store.refresh_run_lock(lock_holder)
                if not refreshed:
                    current = store.run_lock_holder()
                    if current is not None and current != run_id:
                        # Another (live) run has taken over after this worker
                        # stalled past the lock TTL. Stop writing immediately.
                        store.abandon_run(run_id, at, f"superseded by {current}")
                        return run_id
            try:
                item = prewarm_one(store, tile, at)
            except Exception as exc:  # noqa: BLE001 - per-item failure is data
                item = _error_item(tile, at, exc)
            item["seq"] = seq
            item["run_id"] = run_id
            store.record_item(run_id, item, at)
            _tally(counts, item["status"])
    except Exception:
        try:
            store.finish_run(
                run_id,
                "completed_with_errors",
                _counts_from_run(store, run_id),
                now_epoch(clock),
            )
        except Exception:
            log.exception("could not close out run %s", run_id)
        raise
    store.finish_run(run_id, _final_status(counts), counts, now_epoch(clock))
    return run_id


def run_prewarm(
    store: TileStore,
    snapshot: Snapshot,
    *,
    clock=None,
    sleep_seconds: float = 0.0,
) -> str:
    """Synchronous single pass used by CLI/tests; returns the run id."""
    start = now_epoch(clock)
    run_id = store.new_run_id(start)
    if not store.acquire_run_lock(run_id):
        raise RunAlreadyActive(store.run_lock_holder())
    run = store.create_run(
        snapshot_id=snapshot.snapshot_id,
        snapshot_at=snapshot.snapshot_at,
        total=len(snapshot.tiles),
        now=start,
        run_id=run_id,
    )
    try:
        return execute_run(
            store,
            snapshot,
            run["run_id"],
            clock=clock,
            sleep_seconds=sleep_seconds,
            lock_holder=run_id,
        )
    finally:
        store.release_run_lock(run_id)


def start_background_prewarm(
    store: TileStore,
    snapshot: Snapshot,
    *,
    clock=None,
    sleep_seconds: float = 0.0,
    on_done=None,
) -> tuple[str, threading.Thread]:
    """Create the run + take the lock, then execute in a daemon thread.

    The run row and lock are established synchronously, so the redirect
    target and polling page are valid immediately.  The lock is refreshed
    before every item and released in the worker's ``finally`` block.
    """
    start = now_epoch(clock)
    run_id = store.new_run_id(start)
    acquired, previous = store.start_run_lock(run_id, start)
    if not acquired:
        raise RunAlreadyActive(previous)
    store.create_run(
        snapshot_id=snapshot.snapshot_id,
        snapshot_at=snapshot.snapshot_at,
        total=len(snapshot.tiles),
        now=start,
        run_id=run_id,
    )

    def worker() -> None:
        try:
            execute_run(
                store,
                snapshot,
                run_id,
                clock=clock,
                sleep_seconds=sleep_seconds,
                lock_holder=run_id,
            )
        except RunAlreadyActive:  # pragma: no cover - defensive
            store.abandon_run(run_id, now_epoch(clock), "lost lock before start")
        except Exception:
            log.exception("prewarm run %s crashed", run_id)
            # Do not overwrite per-item counts that were already journaled;
            # only close the run if it is still marked running.
            try:
                live = store.run_liveness(run_id)
                if live is not None and live["status"] == "running":
                    store.finish_run(
                        run_id,
                        "completed_with_errors",
                        _counts_from_run(store, run_id),
                        now_epoch(clock),
                    )
            except Exception:
                log.exception("could not close out crashed run %s", run_id)
        finally:
            try:
                store.release_run_lock(run_id)
            except Exception:
                log.exception("could not release lock for run %s", run_id)
            if on_done is not None:
                try:
                    on_done(run_id)
                except Exception:
                    log.exception("on_done callback failed for run %s", run_id)

    thread = threading.Thread(target=worker, name=f"prewarm-{run_id}", daemon=True)
    thread.start()
    return run_id, thread
