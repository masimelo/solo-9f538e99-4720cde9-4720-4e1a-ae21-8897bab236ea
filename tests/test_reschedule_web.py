"""HTTP tests for the reschedule panel: form, result page, conflict path."""

from __future__ import annotations

import time

from werkzeug.datastructures import MultiDict

from app.prewarm import start_background_prewarm


def _wait_run(app, run_id: str, timeout: float = 5.0) -> dict:
    store = app.extensions["tile_store"]
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = store.get_run(run_id)
        if run and run["status"] != "running":
            return run
        time.sleep(0.02)
    raise AssertionError(f"run {run_id} did not finish")


def _minute(ts: int) -> int:
    return ts - ts % 60


def _prewarm(app, client):
    store = app.extensions["tile_store"]
    run_id, _ = start_background_prewarm(store, app.extensions["tile_snapshot"])
    _wait_run(app, run_id)
    return run_id


def test_index_renders_reschedule_panel_and_checkboxes(app, client):
    _prewarm(app, client)
    page = client.get("/").get_data(as_text=True)
    assert "热点瓦片到期错峰调期" in page
    assert 'name="per_minute_cap"' in page
    assert 'name="max_advance_minutes"' in page
    assert 'class="tile-check"' in page
    # Expired snapshot tile (10/1/2) must not offer a checkbox.
    assert 'data-tile-id="10/1/2"' not in page


def test_reschedule_form_validation_flashes_and_changes_nothing(app, client, rclient):
    _prewarm(app, client)
    store = app.extensions["tile_store"]
    before = rclient.pexpiretime(store.tile_key("10/1/1"))

    resp = client.post(
        "/reschedule",
        data={"tile_ids": ["10/1/1"], "per_minute_cap": "", "max_advance_minutes": "5"},
        follow_redirects=True,
    )
    assert "请填写" in resp.get_data(as_text=True)
    assert rclient.pexpiretime(store.tile_key("10/1/1")) == before

    resp = client.post(
        "/reschedule",
        data={"tile_ids": ["10/1/1"], "per_minute_cap": "0", "max_advance_minutes": "5"},
        follow_redirects=True,
    )
    assert "上限" in resp.get_data(as_text=True)
    assert rclient.pexpiretime(store.tile_key("10/1/1")) == before


def test_reschedule_no_selection_rejected(app, client):
    _prewarm(app, client)
    resp = client.post(
        "/reschedule",
        data={"per_minute_cap": "2", "max_advance_minutes": "5"},
        follow_redirects=True,
    )
    assert "未勾选" in resp.get_data(as_text=True)


def test_reschedule_success_via_http_lists_before_after(app, client, rclient):
    _prewarm(app, client)
    store = app.extensions["tile_store"]
    snapshot = app.extensions["tile_snapshot"]
    # Only the three non-expired snapshot tiles are cached after prewarm.
    cached = [t.tile_id for t in snapshot.tiles if t.original_expiry > int(time.time())]
    before = {tile_id: rclient.pexpiretime(store.tile_key(tile_id)) for tile_id in cached}

    resp = client.post(
        "/reschedule",
        data=MultiDict(
            [
                *[("tile_ids", tile_id) for tile_id in cached],
                ("per_minute_cap", "1"),
                ("max_advance_minutes", "30"),
            ]
        ),
    )
    assert resp.status_code == 200
    page = resp.get_data(as_text=True)
    assert "已应用" in page
    assert "逐块调整明细" in page
    assert "调整前到期时刻" in page and "调整后到期时刻" in page

    # Redis carries whole-minute expiries, only moved earlier, cap respected.
    minutes: dict[int, int] = {}
    for tile_id in cached:
        pexp = rclient.pexpiretime(store.tile_key(tile_id))
        assert pexp % 60000 == 0
        assert pexp <= before[tile_id]
        minutes[pexp] = minutes.get(pexp, 0) + 1
        meta = rclient.hgetall(store.meta_key(tile_id))
        assert meta["last_action"] == "reschedule"
    assert max(minutes.values()) == 1


def test_reschedule_infeasible_page_reports_blocked_tiles(app, client, rclient):
    _prewarm(app, client)
    store = app.extensions["tile_store"]
    snapshot = app.extensions["tile_snapshot"]
    cached = [t.tile_id for t in snapshot.tiles if t.original_expiry > int(time.time())]
    before = {tile_id: rclient.pexpiretime(store.tile_key(tile_id)) for tile_id in cached}

    # Force two cached tiles onto the same whole-minute deadline, then ask for
    # a cap of 1 with zero advance: nothing can move, so it must be infeasible.
    aligned = _minute(int(time.time())) + 1200
    for tile_id in cached[:2]:
        rclient.pexpireat(store.tile_key(tile_id), aligned * 1000)
        rclient.hset(store.meta_key(tile_id), "expires_at", aligned)

    resp = client.post(
        "/reschedule",
        data=MultiDict(
            [
                *[("tile_ids", tile_id) for tile_id in cached[:2]],
                ("per_minute_cap", "1"),
                ("max_advance_minutes", "0"),  # cannot move anything
            ]
        ),
    )
    page = resp.get_data(as_text=True)
    assert "整批未改" in page
    assert "排不开的瓦片" in page
    # Nothing moved: the two aligned keys keep the forced expiry, the rest
    # keep exactly what they had before.
    assert rclient.pexpiretime(store.tile_key(cached[0])) == aligned * 1000
    assert rclient.pexpiretime(store.tile_key(cached[1])) == aligned * 1000
    for tile_id in cached[2:]:
        assert rclient.pexpiretime(store.tile_key(tile_id)) == before[tile_id]


def test_reschedule_conflict_when_tile_rewritten_concurrently(app, client, rclient):
    """Concurrent rewrite between planning and apply cancels the whole batch."""
    _prewarm(app, client)
    store = app.extensions["tile_store"]
    snapshot = app.extensions["tile_snapshot"]
    cached = [t.tile_id for t in snapshot.tiles if t.original_expiry > int(time.time())]
    victim, untouched = cached[0], cached[-1]
    before_victim = rclient.pexpiretime(store.tile_key(victim))
    before_untouched = rclient.pexpiretime(store.tile_key(untouched))

    # Monkeypatch the store boundary used right before the atomic apply:
    # simulate another operator rewriting one tile after the plan was built.
    original_fetch = store.fetch_reschedule_baseline

    def fetch_with_race(tile_ids):
        baselines = original_fetch(tile_ids)
        store.write_tile(victim, "/tiles/v4/race.webp", 7200, int(time.time()))
        return baselines

    store.fetch_reschedule_baseline = fetch_with_race
    try:
        resp = client.post(
            "/reschedule",
            data=MultiDict(
                [
                    *[("tile_ids", tile_id) for tile_id in cached],
                    ("per_minute_cap", "2"),
                    ("max_advance_minutes", "30"),
                ]
            ),
        )
    finally:
        store.fetch_reschedule_baseline = original_fetch

    page = resp.get_data(as_text=True)
    assert "整批取消" in page
    assert "冲突瓦片" in page
    assert victim in page
    # The concurrent write survives; no selected tile was rescheduled.
    assert rclient.get(store.tile_key(victim)) == "/tiles/v4/race.webp"
    assert rclient.pexpiretime(store.tile_key(victim)) != before_victim
    assert rclient.pexpiretime(store.tile_key(untouched)) == before_untouched
    assert rclient.hget(store.meta_key(untouched), "last_action") != "reschedule"


def test_reschedule_unknown_tile_rejected(app, client):
    _prewarm(app, client)
    resp = client.post(
        "/reschedule",
        data={"tile_ids": ["99/9/9"], "per_minute_cap": "2", "max_advance_minutes": "5"},
        follow_redirects=True,
    )
    assert "不在内置快照" in resp.get_data(as_text=True)
