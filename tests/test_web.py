"""HTTP/UI tests: prewarm via the page, per-item explanations, write & invalidate."""

from __future__ import annotations

import time


def _wait_run(app, run_id: str, timeout: float = 5.0) -> dict:
    store = app.extensions["tile_store"]
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = store.get_run(run_id)
        if run and run["status"] != "running":
            return run
        time.sleep(0.02)
    raise AssertionError(f"run {run_id} did not finish")


def test_index_lists_snapshot_and_skips(client, rclient):
    page = client.get("/").get_data(as_text=True)
    assert "内置快照" in page
    assert "10/1/1" in page
    assert "未到期缺项" in page


def test_prewarm_from_page_and_view_results(app, client, rclient):
    resp = client.post("/prewarm", follow_redirects=False)
    assert resp.status_code == 302
    assert "/runs/" in resp.headers["Location"]
    # The redirect target is the run page; wait for the background run.
    from urllib.parse import urlparse

    run_id = urlparse(resp.headers["Location"]).path.rsplit("/", 1)[-1]
    run = _wait_run(app, run_id)
    assert run["status"] == "completed"
    assert run["recovered"] == 3  # 10/1/2 is expired at snapshot
    assert run["expired"] == 1
    statuses = {item["tile_id"]: item["status"] for item in run["items"]}
    assert statuses["10/1/1"] == "recovered"
    assert statuses["10/1/2"] == "expired"
    detail = client.get(f"/runs/{run_id}").get_data(as_text=True)
    assert "已过期跳过" in detail
    assert "原到期时刻" in detail


def test_original_expiry_visible_after_prewarm(app, client, rclient):
    client.post("/prewarm")
    runs = app.extensions["tile_store"].list_runs(limit=1)
    _wait_run(app, runs[0]["run_id"])
    store = app.extensions["tile_store"]
    ttl = rclient.ttl(store.tile_key("10/1/1"))
    assert 7000 < ttl <= 7200


def test_write_then_prewarm_skip_after_miss(app, client, rclient):
    from app.prewarm import start_background_prewarm

    store = app.extensions["tile_store"]

    client.post(
        "/tiles/10/1/3/write",
        data={"path": "/tiles/v4/10/1/3.webp", "ttl_seconds": "900"},
    )
    assert rclient.get(store.tile_key("10/1/3")) == "/tiles/v4/10/1/3.webp"

    # Expire the value but keep the touched marker (simulated eviction).
    rclient.delete(store.tile_key("10/1/3"))

    run_id, _ = start_background_prewarm(store, app.extensions["tile_snapshot"])
    run = _wait_run(app, run_id)
    item = next(i for i in run["items"] if i["tile_id"] == "10/1/3")
    assert item["status"] == "touched_after_snapshot"
    assert rclient.exists(store.tile_key("10/1/3")) == 0
    assert "禁止回写旧路径" in item["detail"]


def test_invalidate_then_retry_keeps_tile_empty(app, client, rclient):
    store = app.extensions["tile_store"]
    client.post("/prewarm")
    runs = store.list_runs(limit=1)
    _wait_run(app, runs[0]["run_id"])
    assert rclient.exists(store.tile_key("10/1/1")) == 1

    client.post("/tiles/10/1/1/invalidate")
    assert rclient.exists(store.tile_key("10/1/1")) == 0

    from app.prewarm import start_background_prewarm

    retry_id, _ = start_background_prewarm(store, app.extensions["tile_snapshot"])
    retry = _wait_run(app, retry_id)
    item = next(i for i in retry["items"] if i["tile_id"] == "10/1/1")
    assert item["status"] == "touched_after_snapshot"
    assert rclient.exists(store.tile_key("10/1/1")) == 0


def test_write_validation(client, rclient):
    store = client.application.extensions["tile_store"]
    resp = client.post("/tiles/10/1/1/write", data={"path": "  ", "ttl_seconds": "600"})
    assert resp.status_code == 302
    assert rclient.get(store.tile_key("10/1/1")) is None
    resp = client.post("/tiles/10/1/1/write", data={"path": "/x", "ttl_seconds": "0"})
    assert rclient.get(store.tile_key("10/1/1")) is None


def test_unknown_tile_rejected(client):
    assert client.post("/tiles/99/9/9/write", data={"path": "/x"}).status_code == 404
    assert client.get("/tiles/99/9/9/status").status_code == 404


def test_health_and_status_endpoints(client):
    assert client.get("/healthz").status_code == 200
    payload = client.get("/tiles/10/1/1/status").get_json()
    assert payload["tile_id"] == "10/1/1"


def test_runs_history_page(client, app):
    from app.prewarm import run_prewarm

    run_prewarm(app.extensions["tile_store"], app.extensions["tile_snapshot"])
    page = client.get("/runs").get_data(as_text=True)
    assert "预热记录" in page
    assert "已完成" in page
