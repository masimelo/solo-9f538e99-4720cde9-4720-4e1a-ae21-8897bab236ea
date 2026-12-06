"""Behavioural tests for prewarm recovery, skip rules and retry semantics.

These run against a disposable real Redis (see conftest.py) so the Lua
check-and-write scripts and TTL semantics are exercised, not mocked.
"""

from __future__ import annotations

import time

import pytest

from app.prewarm import (
    RunAlreadyActive,
    prewarm_one,
    run_prewarm,
)
from app.snapshot import Snapshot, SnapshotTile
from app.store import TileStore


@pytest.fixture()
def store(redis_server, rclient):
    return TileStore(rclient, snapshot_id="snap-1")


def _tile(tile_id: str, expiry: int, path: str | None = None) -> SnapshotTile:
    return SnapshotTile(
        tile_id=tile_id,
        source_path=path or f"/tiles/v2/{tile_id}.png",
        original_expiry=expiry,
    )


def _snapshot(*tiles: SnapshotTile, snapshot_id: str = "snap-1") -> Snapshot:
    return Snapshot(
        snapshot_id=snapshot_id,
        snapshot_at=int(time.time()) - 3600,
        source_cluster="test",
        tiles=tuple(tiles),
    )


def test_prewarm_restores_missing_tile_with_original_expiry(store):
    now = int(time.time())
    tile = _tile("10/1/1", now + 3600)
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "recovered"
    assert store.client.get(store.tile_key(tile.tile_id)) == tile.source_path
    assert store.client.ttl(store.tile_key(tile.tile_id)) in (3599, 3600)

    # TTL is anchored to the snapshot moment, not to the warn run duration.
    expiry = store.client.hget(store.meta_key(tile.tile_id), "expires_at")
    assert int(expiry) == now + 3600


def test_prewarm_uses_original_expiry_not_run_time(store):
    """EXPIREAT on a value captured earlier still ends at the old moment."""
    now = int(time.time())
    tile = _tile("10/1/9", now + 600)
    store.prewarm_tile(tile, now)
    remaining = store.client.ttl(store.tile_key(tile.tile_id))
    assert 0 < remaining <= 600
    assert store.client.persist(store.tile_key(tile.tile_id)) == 1  # had a TTL


def test_skips_expired_at_snapshot_without_writing(store):
    now = int(time.time())
    tile = _tile("10/1/2", now - 60)
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "expired"
    assert store.client.exists(store.tile_key(tile.tile_id)) == 0
    assert store.client.exists(store.meta_key(tile.tile_id)) == 0


def test_skips_when_newer_value_already_present(store):
    """An untouched pre-existing value counts as present."""
    now = int(time.time())
    tile = _tile("10/1/3", now + 3600)
    store.client.set(store.tile_key(tile.tile_id), "/tiles/v9/10/1/3.avif", ex=600)
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "already_present"
    assert store.client.get(store.tile_key(tile.tile_id)) == "/tiles/v9/10/1/3.avif"
    assert outcome.existing_path == "/tiles/v9/10/1/3.avif"


def test_explicit_write_since_snapshot_is_reported_as_touched(store):
    now = int(time.time())
    tile = _tile("10/1/3b", now + 3600)
    store.write_tile(tile.tile_id, "/tiles/v4/10/1/3b.webp", 600, now)
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "touched_after_snapshot"
    assert store.client.get(store.tile_key(tile.tile_id)) == "/tiles/v4/10/1/3b.webp"


def test_touched_tile_is_never_reverted_after_miss(store):
    """write -> expire -> prewarm must not resurrect the snapshot path."""
    now = int(time.time())
    tile = _tile("10/1/4", now + 3600)
    store.write_tile(tile.tile_id, "/tiles/v4/10/1/4.webp", 600, now)
    # Simulate the new cache entry expiring/being evicted while the touched
    # marker survives in the metadata hash.
    store.client.delete(store.tile_key(tile.tile_id))
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "touched_after_snapshot"
    assert store.client.exists(store.tile_key(tile.tile_id)) == 0


def test_invalidated_tile_is_never_restored_after_miss(store):
    now = int(time.time())
    tile = _tile("10/1/5", now + 3600)
    store.prewarm_tile(tile, now)  # first pass restores it
    store.invalidate_tile(tile.tile_id, now)
    second = store.prewarm_tile(tile, now)
    assert second.status == "touched_after_snapshot"
    assert store.client.exists(store.tile_key(tile.tile_id)) == 0


def test_write_after_touch_uses_new_path(store):
    """A fresh explicit write is a new truth; prewarm never reverts it."""
    now = int(time.time())
    tile = _tile("10/1/6", now + 3600)
    store.write_tile(tile.tile_id, "/tiles/v4/a.webp", 600, now)
    store.client.delete(store.tile_key(tile.tile_id))
    later = store.write_tile(tile.tile_id, "/tiles/v4/b.webp", 900, now)
    assert later is None
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "touched_after_snapshot"
    assert store.client.get(store.tile_key(tile.tile_id)) == "/tiles/v4/b.webp"


def test_retry_after_partial_run_reports_each_outcome(store):
    """Interrupt after 2 of 4 items; a retry journals every item again."""
    now = int(time.time())
    tiles = (
        _tile("10/2/1", now + 3600),
        _tile("10/2/2", now + 7200),
        _tile("10/2/3", now + 1800),
        _tile("10/2/4", now - 60),
    )
    store.write_tile("10/2/2", "/tiles/v4/10/2/2.webp", 1200, now)
    snapshot = _snapshot(*tiles)

    started = store.create_run(
        snapshot_id=snapshot.snapshot_id,
        snapshot_at=snapshot.snapshot_at,
        total=len(snapshot.tiles),
        now=now,
        run_id="interrupted-run",
    )
    assert started["run_id"] == "interrupted-run"
    # Execute only the first two items by hand, then stop (lost response/restart).
    # Item 2 must be skipped: it was explicitly written after the snapshot.
    item0 = prewarm_one(store, tiles[0], now)
    item1 = prewarm_one(store, tiles[1], now)
    assert item0["status"] == "recovered"
    assert item1["status"] == "touched_after_snapshot"
    store.finish_run(
        "interrupted-run",
        "interrupted",
        {
            "processed": 2,
            "recovered": 1,
            "skipped": 1,
            "present": 0,
            "touched": 1,
            "expired": 0,
            "errors": 0,
        },
        now,
    )

    retry_id = run_prewarm(store, snapshot, clock=lambda: now + 30)
    retry = store.get_run(retry_id, now + 30)
    statuses = [item["status"] for item in retry["items"]]
    assert statuses == [
        "already_present",
        "touched_after_snapshot",
        "recovered",
        "expired",
    ]
    assert retry["recovered"] == 1
    assert retry["skipped"] == 3
    assert retry["status"] == "completed"

    first = store.get_run("interrupted-run", now + 30)
    assert first["status"] == "interrupted"
    assert len(first["items"]) == 0  # nothing journaled before the stop


def test_retry_after_interrupted_real_run_journals_partial_items(store):
    """A crash mid-run leaves the items already decided visible in the journal."""
    now = int(time.time())
    snapshot = _snapshot(
        _tile("10/3/1", now + 3600),
        _tile("10/3/2", now + 3600),
        _tile("10/3/3", now + 3600),
    )
    run = store.create_run(
        snapshot_id=snapshot.snapshot_id,
        snapshot_at=snapshot.snapshot_at,
        total=3,
        now=now,
        run_id="crash-run",
    )
    assert run["total"] == 3

    # Journal two items, then "the process dies" (no finish_run call).
    for seq, tile in enumerate(snapshot.tiles[:2]):
        item = prewarm_one(store, tile, now)
        item["seq"] = seq
        item["run_id"] = "crash-run"
        store.record_item("crash-run", item, now)

    store.mark_interrupted_runs(now + 120)
    recovered_run = store.get_run("crash-run", now + 120)
    assert recovered_run["status"] == "interrupted"
    assert recovered_run["processed"] == 2
    assert [i["status"] for i in recovered_run["items"]] == ["recovered", "recovered"]

    # Retry picks up where things stand: restored tiles now report present.
    retry_id = run_prewarm(store, snapshot, clock=lambda: now + 130)
    retry = store.get_run(retry_id, now + 130)
    assert [i["status"] for i in retry["items"]] == [
        "already_present",
        "already_present",
        "recovered",
    ]


def test_single_flight_lock_blocks_overlap(store):
    now = int(time.time())
    first, previous = store.start_run_lock("lock-a", now)
    assert first is True and previous is None
    store.create_run(
        snapshot_id="snap", snapshot_at=now, total=1, now=now, run_id="lock-a"
    )
    second, previous = store.start_run_lock("lock-b", now + 1)
    assert second is False
    assert previous == "lock-a"
    # The overlapping attempt must not leave a phantom "running" row.
    assert store.get_run("lock-b", now + 1) is None


def test_single_flight_takes_over_abandoned_lock(store):
    now = int(time.time())
    store.acquire_run_lock("dead-run")
    store.create_run(
        snapshot_id="snap",
        snapshot_at=now,
        total=1,
        now=now - 120,
        run_id="dead-run",
    )
    acquired, previous = store.start_run_lock("fresh", now)
    assert acquired is True
    assert previous == "dead-run"
    assert store.run_lock_holder() == "fresh"
    dead = store.get_run("dead-run", now)
    assert dead["status"] == "interrupted"


def test_run_already_active_raises(store):
    now = int(time.time())
    snapshot = _snapshot(_tile("10/5/1", now + 3600))
    store.acquire_run_lock("other")
    store.create_run(
        snapshot_id="snap", snapshot_at=now, total=1, now=now, run_id="other"
    )
    with pytest.raises(RunAlreadyActive):
        run_prewarm(store, snapshot, clock=lambda: now)


def test_concurrent_write_during_prewarm_is_not_overwritten(store):
    """An explicit write between collection and fill must win."""
    now = int(time.time())
    tile = _tile("10/6/1", now + 3600)
    store.write_tile(tile.tile_id, "/tiles/v4/10/6/1.webp", 900, now)
    outcome = store.prewarm_tile(tile, now)
    assert outcome.status == "touched_after_snapshot"
    assert store.client.get(store.tile_key(tile.tile_id)) == "/tiles/v4/10/6/1.webp"


def test_prewarm_is_idempotent_across_runs(store):
    now = int(time.time())
    snapshot = _snapshot(_tile("10/7/1", now + 3600), _tile("10/7/2", now + 7200))
    first = run_prewarm(store, snapshot, clock=lambda: now)
    second = run_prewarm(store, snapshot, clock=lambda: now + 5)
    assert store.get_run(first, now + 5)["recovered"] == 2
    assert store.get_run(second, now + 5)["recovered"] == 0
    assert store.get_run(second, now + 5)["present"] == 2
