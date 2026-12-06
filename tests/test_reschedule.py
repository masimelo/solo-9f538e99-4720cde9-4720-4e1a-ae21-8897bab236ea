"""Tests for hot-spot expiry rescheduling.

Covers the whole rule set against a disposable real Redis (see conftest.py):
whole-minute-only targets, never-later / bounded-earlier moves, per-minute
cap counting only this batch, all-or-nothing infeasibility, and atomic
cancellation when a selected tile is rewritten, invalidated, rescheduled
or expires naturally before the batch becomes effective.
"""

from __future__ import annotations

import time

import pytest

from app.reschedule import (
    InfeasibleScheduleError,
    RescheduleError,
    TilePlan,
    build_plan,
    parse_form,
    run_reschedule,
)
from app.store import (
    RescheduleAssignment,
    TileState,
    TileStore,
)


@pytest.fixture()
def store(redis_server, rclient):
    return TileStore(rclient, snapshot_id="snap-1")


def _state(tile_id: str, expires_at: int) -> TileState:
    return TileState(tile_id=tile_id, cached=True, ttl=600, expires_at=expires_at)


def _minute(ts: int) -> int:
    return ts - ts % 60


# ---------------------------------------------------------------------------
# Form parsing
# ---------------------------------------------------------------------------


def test_parse_form_accepts_zero_advance():
    cap, advance = parse_form(["a"], "2", "0")
    assert cap == 2 and advance == 0


@pytest.mark.parametrize(
    "cap,advance",
    [("", "5"), ("3", ""), ("x", "5"), ("3", "x"), ("0", "5"), ("-1", "5"),
     ("3", "-1"), ("3", "43201"), ("10001", "5")],
)
def test_parse_form_rejects_bad_numbers(cap, advance):
    with pytest.raises(RescheduleError):
        parse_form(["a"], cap, advance)


# ---------------------------------------------------------------------------
# Planner: whole minutes, cap, window, latest-fit
# ---------------------------------------------------------------------------


def test_targets_are_future_whole_minutes_and_never_later(store):
    # Anchor to the start of a whole minute so the assertion cannot straddle
    # a real minute boundary while the test runs.
    now = _minute(int(time.time())) + 10
    minute = _minute(now)
    # Expiry 90s in the future, not minute-aligned.
    states = [_state("a", now + 90)]
    plans = build_plan(states, per_minute_cap=1, max_advance_minutes=5, now=now)
    assert plans == [TilePlan("a", now + 90, minute + 60)]
    plan = plans[0]
    assert plan.new_expires_at % 60 == 0
    assert plan.new_expires_at > now
    assert plan.new_expires_at <= plan.old_expires_at


def test_per_minute_cap_spreads_tiles_within_window(store):
    now = int(time.time())
    minute = _minute(now)
    # Five tiles all expire at the same minute, cap 2, 10 minutes of slack.
    deadline = minute + 600
    states = [_state(f"t{i}", deadline + 15) for i in range(5)]
    plans = build_plan(states, per_minute_cap=2, max_advance_minutes=10, now=now)
    by_minute: dict[int, int] = {}
    for plan in plans:
        assert plan.new_expires_at % 60 == 0
        assert plan.new_expires_at > now
        assert plan.new_expires_at <= plan.old_expires_at
        assert plan.old_expires_at - plan.new_expires_at <= 600
        by_minute[plan.new_expires_at] = by_minute.get(plan.new_expires_at, 0) + 1
    assert max(by_minute.values()) <= 2
    # Latest-fit keeps them as late as possible: deadline minute holds 2.
    assert by_minute[deadline] == 2
    assert set(by_minute.values()) == {2, 2, 1}


def test_cap_counts_only_this_batch(store):
    """Tiles outside the selection do not consume capacity."""
    now = int(time.time())
    minute = _minute(now)
    deadline = minute + 300
    # A non-selected tile already expiring at the deadline minute is irrelevant.
    states = [_state("sel-1", deadline), _state("sel-2", deadline)]
    plans = build_plan(states, per_minute_cap=2, max_advance_minutes=5, now=now)
    assert all(plan.new_expires_at == deadline for plan in plans)


def test_zero_advance_keeps_aligned_expiries_but_rejects_overflow(store):
    now = int(time.time())
    minute = _minute(now)
    deadline = minute + 600
    states = [_state("a", deadline), _state("b", deadline)]
    plans = build_plan(states, per_minute_cap=2, max_advance_minutes=0, now=now)
    assert {plan.new_expires_at for plan in plans} == {deadline}

    states = [_state("a", deadline), _state("b", deadline), _state("c", deadline)]
    with pytest.raises(InfeasibleScheduleError) as exc:
        build_plan(states, per_minute_cap=2, max_advance_minutes=0, now=now)
    assert exc.value.blocked and "整批" in exc.value.reason


def test_infeasible_when_window_too_short(store):
    now = int(time.time())
    minute = _minute(now)
    deadline = minute + 600
    # 4 tiles, cap 1, only 3 legal minutes in a 2-minute window incl. deadline.
    states = [_state(f"t{i}", deadline) for i in range(4)]
    with pytest.raises(InfeasibleScheduleError) as exc:
        build_plan(states, per_minute_cap=1, max_advance_minutes=2, now=now)
    assert len(exc.value.blocked) == 1
    assert "上限" in exc.value.blocked[0]["reason"]


def test_tile_expiring_before_next_minute_has_no_target(store):
    now = int(time.time())
    states = [_state("soon", _minute(now) + 20)]  # expires inside current minute
    with pytest.raises(InfeasibleScheduleError) as exc:
        build_plan(states, per_minute_cap=5, max_advance_minutes=10, now=now)
    assert "未来整分钟" in exc.value.blocked[0]["reason"]


def test_latest_fit_prefers_minute_nearest_original_expiry(store):
    now = int(time.time())
    minute = _minute(now)
    states = [
        _state("early", minute + 300),
        _state("late", minute + 600),
        _state("late2", minute + 600),
    ]
    plans = build_plan(states, per_minute_cap=1, max_advance_minutes=10, now=now)
    by_id = {plan.tile_id: plan for plan in plans}
    # The early-deadline tile takes the earlier slot; late tiles keep their
    # own minute and spill only as far as required.
    assert by_id["early"].new_expires_at == minute + 300
    assert by_id["late"].new_expires_at == minute + 600
    assert by_id["late2"].new_expires_at == minute + 540
    total_advance = sum(plan.advance_seconds for plan in plans)
    assert total_advance == 60  # only one tile moved, by exactly one minute


def test_build_plan_rejects_empty_selection(store):
    with pytest.raises(RescheduleError):
        build_plan([], per_minute_cap=1, max_advance_minutes=5, now=int(time.time()))


# ---------------------------------------------------------------------------
# Store: atomic Lua application
# ---------------------------------------------------------------------------


def _seed(store: TileStore, tile_id: str, ttl: int, now: int) -> int:
    store.write_tile(tile_id, f"/tiles/{tile_id}.png", ttl, now)
    baseline = store.fetch_reschedule_baseline([tile_id])[tile_id]
    assert baseline.has_ttl and baseline.pexpire_ms
    return baseline.pexpire_ms


def test_apply_reschedule_sets_whole_minute_expiry_and_bumps_generation(store):
    now = int(time.time())
    pexpire_ms = _seed(store, "10/9/1", 900, now)
    target = _minute(now) + 120
    baseline = store.fetch_reschedule_baseline(["10/9/1"])
    result = store.apply_reschedule(
        [RescheduleAssignment("10/9/1", target)],
        baseline,
        batch_id="b1",
        now_ms=now * 1000,
    )
    assert result.applied and result.conflicts == []
    assert store.client.pexpiretime(store.tile_key("10/9/1")) == target * 1000
    meta = store.client.hgetall(store.meta_key("10/9/1"))
    assert meta["last_action"] == "reschedule"
    assert meta["reschedule_batch"] == "b1"
    assert int(meta["generation"]) == baseline["10/9/1"].generation + 1
    assert int(meta["expires_at"]) == target
    # The value itself is untouched.
    assert store.client.get(store.tile_key("10/9/1")) == "/tiles/10/9/1.png"
    assert pexpire_ms > target * 1000  # only moved earlier


def test_apply_conflict_on_concurrent_write_changes_nothing(store):
    now = int(time.time())
    _seed(store, "10/9/2", 900, now)
    _seed(store, "10/9/3", 900, now)
    baseline = store.fetch_reschedule_baseline(["10/9/2", "10/9/3"])
    original_ttl = store.client.ttl(store.tile_key("10/9/2"))

    # Concurrent page write between baseline capture and apply.
    store.write_tile("10/9/2", "/tiles/v4/10/9/2.webp", 1200, now + 5)

    target = _minute(now) + 120
    result = store.apply_reschedule(
        [
            RescheduleAssignment("10/9/2", target),
            RescheduleAssignment("10/9/3", target),
        ],
        baseline,
        batch_id="b2",
        now_ms=now * 1000,
    )
    assert not result.applied
    assert len(result.conflicts) == 1
    conflict = result.conflicts[0]
    assert conflict.tile_id == "10/9/2"
    # A page write changes both the real expiry and the metadata generation;
    # the Lua script reports the expiry divergence it sees first.
    assert conflict.reason in ("expiry_changed", "generation_changed")
    # Whole batch cancelled: the untouched tile keeps its real expiry.
    assert store.client.ttl(store.tile_key("10/9/3")) in (899, 900)
    # The concurrent write survives with its own TTL.
    assert store.client.get(store.tile_key("10/9/2")) == "/tiles/v4/10/9/2.webp"
    assert 1190 <= store.client.ttl(store.tile_key("10/9/2")) <= 1200
    assert original_ttl > 0


def test_apply_conflict_on_invalidate(store):
    now = int(time.time())
    _seed(store, "10/9/4", 900, now)
    baseline = store.fetch_reschedule_baseline(["10/9/4"])
    store.invalidate_tile("10/9/4", now + 3)
    result = store.apply_reschedule(
        [RescheduleAssignment("10/9/4", _minute(now) + 120)],
        baseline,
        batch_id="b3",
        now_ms=now * 1000,
    )
    assert not result.applied
    assert result.conflicts[0].reason == "missing"
    assert store.client.exists(store.tile_key("10/9/4")) == 0


def test_apply_conflict_on_competing_reschedule(store):
    now = int(time.time())
    _seed(store, "10/9/5", 900, now)
    baseline = store.fetch_reschedule_baseline(["10/9/5"])
    # Another batch moves it first.
    first_target = _minute(now) + 180
    first = store.apply_reschedule(
        [RescheduleAssignment("10/9/5", first_target)],
        baseline,
        batch_id="other-batch",
        now_ms=now * 1000,
    )
    assert first.applied
    # Our stale plan now fails both expiry and generation checks.
    result = store.apply_reschedule(
        [RescheduleAssignment("10/9/5", _minute(now) + 120)],
        baseline,
        batch_id="b4",
        now_ms=now * 1000,
    )
    assert not result.applied
    assert result.conflicts[0].reason == "expiry_changed"
    assert store.client.pexpiretime(store.tile_key("10/9/5")) == first_target * 1000


def test_apply_conflict_on_natural_expiry(store):
    now = int(time.time())
    # Key with a very short life: baseline captured, then it expires on its own.
    store.write_tile("10/9/6", "/tiles/10/9/6.png", 2, now)
    baseline = store.fetch_reschedule_baseline(["10/9/6"])
    time.sleep(2.2)
    result = store.apply_reschedule(
        [RescheduleAssignment("10/9/6", _minute(now) + 120)],
        baseline,
        batch_id="b5",
        now_ms=int(time.time() * 1000),
    )
    assert not result.applied
    assert result.conflicts[0].reason == "missing"


def test_apply_rejects_target_minute_that_already_passed(store):
    now = int(time.time())
    _seed(store, "10/9/7", 900, now)
    baseline = store.fetch_reschedule_baseline(["10/9/7"])
    stale_now = now + 300
    result = store.apply_reschedule(
        [RescheduleAssignment("10/9/7", _minute(now) + 120)],  # now in the past
        baseline,
        batch_id="b6",
        now_ms=stale_now * 1000,
    )
    assert not result.applied
    assert result.conflicts[0].reason == "target_passed"
    assert store.client.ttl(store.tile_key("10/9/7")) > 0


# ---------------------------------------------------------------------------
# End-to-end orchestration
# ---------------------------------------------------------------------------


def _snapshot_tiles(snap_factory, base: int, *offsets):
    specs = [(f"11/{i}/1", offset, f"/tiles/v2/11/{i}/1.png")
             for i, offset in enumerate(offsets)]
    return snap_factory(base, specs)


def test_run_reschedule_success_end_to_end(store, snap_factory):
    now = int(time.time())
    snapshot = _snapshot_tiles(snap_factory, now, 900, 900, 900, 900)
    for tile in snapshot.tiles:
        store.write_tile(tile.tile_id, tile.source_path, 900, now)

    outcome = run_reschedule(
        store,
        snapshot,
        [tile.tile_id for tile in snapshot.tiles],
        per_minute_cap=2,
        max_advance_minutes=10,
        now=now,
    )
    assert outcome.applied, outcome.message
    assert len(outcome.plans) == 4
    minutes = [plan.new_expires_at for plan in outcome.plans]
    assert all(m % 60 == 0 and m > now for m in minutes)
    counts: dict[int, int] = {}
    for minute in minutes:
        counts[minute] = counts.get(minute, 0) + 1
    assert max(counts.values()) <= 2
    # Redis really carries the planned expiries.
    for plan in outcome.plans:
        assert store.client.pexpiretime(store.tile_key(plan.tile_id)) == (
            plan.new_expires_at * 1000
        )
        assert plan.new_expires_at <= plan.old_expires_at


def test_run_reschedule_rejects_unknown_and_uncached_tiles(store, snap_factory):
    now = int(time.time())
    snapshot = _snapshot_tiles(snap_factory, now, 900, 900)
    store.write_tile(snapshot.tiles[0].tile_id, "/x", 900, now)
    # tiles[1] deliberately left uncached

    outcome = run_reschedule(
        store, snapshot, ["not/in/snapshot"],
        per_minute_cap=1, max_advance_minutes=5, now=now,
    )
    assert not outcome.applied and outcome.failure == "invalid_input"

    outcome = run_reschedule(
        store,
        snapshot,
        [snapshot.tiles[0].tile_id, snapshot.tiles[1].tile_id],
        per_minute_cap=1,
        max_advance_minutes=5,
        now=now,
    )
    assert not outcome.applied and outcome.failure == "invalid_input"
    assert "未缓存" in outcome.message or "已过期" in outcome.message
    assert store.client.ttl(store.tile_key(snapshot.tiles[0].tile_id)) > 0


def test_run_reschedule_infeasible_changes_nothing(store, snap_factory):
    now = int(time.time())
    snapshot = _snapshot_tiles(snap_factory, now, 600, 600, 600)
    for tile in snapshot.tiles:
        store.write_tile(tile.tile_id, tile.source_path, 600, now)
    before = {
        tile.tile_id: store.client.pexpiretime(store.tile_key(tile.tile_id))
        for tile in snapshot.tiles
    }
    outcome = run_reschedule(
        store,
        snapshot,
        [tile.tile_id for tile in snapshot.tiles],
        per_minute_cap=1,
        max_advance_minutes=1,  # only two legal minutes for three tiles
        now=now,
    )
    assert not outcome.applied and outcome.failure == "infeasible"
    assert outcome.blocked
    after = {
        tile.tile_id: store.client.pexpiretime(store.tile_key(tile.tile_id))
        for tile in snapshot.tiles
    }
    assert before == after


def test_run_reschedule_concurrent_invalidate_cancels_whole_batch(
    store, snap_factory
):
    now = int(time.time())
    snapshot = _snapshot_tiles(snap_factory, now, 900, 900)
    for tile in snapshot.tiles:
        store.write_tile(tile.tile_id, tile.source_path, 900, now)
    ids = [tile.tile_id for tile in snapshot.tiles]
    states = store.inspect_tiles(ids, now)
    plans = build_plan(
        [states[tile_id] for tile_id in ids],
        per_minute_cap=5,
        max_advance_minutes=10,
        now=now,
    )
    baselines = store.fetch_reschedule_baseline(ids)

    # One tile is invalidated after planning but before apply.
    store.invalidate_tile(ids[1], now + 2)
    result = store.apply_reschedule(
        [RescheduleAssignment(p.tile_id, p.new_expires_at) for p in plans],
        baselines,
        batch_id="race",
        now_ms=now * 1000,
    )
    assert not result.applied
    assert result.conflicts[0].tile_id == ids[1]
    # The other tile must be untouched despite being conflict-free.
    state = store.inspect_tile(ids[0], now)
    assert state.cached and state.last_action != "reschedule"
    assert store.client.exists(store.tile_key(ids[1])) == 0
