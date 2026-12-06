"""HTTP surface for the prewarm panel.

Pages
  /                one row per snapshot tile: current cache state + controls
  /runs            run history
  /runs/<id>       per-item outcome of one (possibly interrupted) run

Actions
  POST /prewarm             start a background warm-up (single-flight)
  POST /tiles/<id>/write    write a new path with a fresh TTL
  POST /tiles/<id>/invalidate
"""

from __future__ import annotations

import re
from datetime import UTC, datetime

import redis as redis_lib
from flask import (
    Blueprint,
    abort,
    current_app,
    flash,
    redirect,
    render_template,
    request,
    url_for,
)

from .prewarm import RunAlreadyActive, start_background_prewarm
from .reschedule import RescheduleError, parse_form, run_reschedule

bp = Blueprint("panel", __name__)

_TILE_ID_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9._:-]+$")


def _store():
    return current_app.extensions["tile_store"]


def _snapshot():
    return current_app.extensions["tile_snapshot"]


def _now() -> int:
    return int(datetime.now(UTC).timestamp())


def _find_snapshot_tile(tile_id: str):
    tile = _snapshot().tile_map.get(tile_id)
    if tile is None:
        abort(404, description=f"快照中没有瓦片 {tile_id}")
    return tile


def _tile_anchor(tile_id: str) -> str:
    return url_for("panel.index") + f"#tile-{tile_id}"


@bp.route("/")
def index():
    store = _store()
    snapshot = _snapshot()
    now = _now()

    try:
        store.mark_interrupted_runs(now)
        states = store.inspect_tiles([t.tile_id for t in snapshot.tiles], now)
        runs = store.list_runs(limit=5, now=now)
        lock_holder = store.live_lock_holder(now)
        redis_error = None
    except redis_lib.RedisError as exc:
        states = {}
        runs = []
        lock_holder = None
        redis_error = f"Redis 不可用: {exc.__class__.__name__}: {exc}"

    rows = [
        {"tile": tile, "state": states.get(tile.tile_id)} for tile in snapshot.tiles
    ]

    def _needs_fill(tile) -> bool:
        state = states.get(tile.tile_id)
        return tile.original_expiry > now and not (state and state.cached)

    summary = {
        "total": len(snapshot.tiles),
        "cached": sum(1 for row in rows if row["state"] and row["state"].cached),
        "expired": sum(1 for tile in snapshot.tiles if tile.original_expiry <= now),
        "active": sum(1 for tile in snapshot.tiles if _needs_fill(tile)),
    }
    return render_template(
        "index.html",
        snapshot=snapshot,
        rows=rows,
        now=now,
        latest_run=runs[0] if runs else None,
        lock_holder=lock_holder,
        summary=summary,
        redis_error=redis_error,
        default_ttl=current_app.config["DEFAULT_WRITE_TTL_SECONDS"],
    )


@bp.post("/prewarm")
def start_prewarm():
    store = _store()
    snapshot = _snapshot()
    try:
        run_id, _thread = start_background_prewarm(store, snapshot)
    except RunAlreadyActive as exc:
        hint = store.takeover_hint(_now())
        if hint is not None:
            flash(
                f"预热任务 {exc.holder} 心跳仍在（可能来自另一个进程），"
                f"约 {hint[1]} 秒无心跳后可直接重试接管；也可先查看其进度",
                "warn",
            )
        else:
            flash(f"已有预热任务在运行（{exc.holder}），请等待结束或查看进度", "warn")
        return redirect(url_for("panel.index"))
    except redis_lib.RedisError as exc:
        flash(f"启动预热失败，Redis 不可用: {exc}", "danger")
        return redirect(url_for("panel.index"))
    flash(f"预热任务已启动: {run_id}", "ok")
    return redirect(url_for("panel.run_detail", run_id=run_id))


@bp.route("/runs")
def runs():
    store = _store()
    now = _now()
    try:
        store.mark_interrupted_runs(now)
        items = store.list_runs(limit=25, now=now)
        error = None
    except redis_lib.RedisError as exc:
        items = []
        error = f"Redis 不可用: {exc}"
    return render_template("runs.html", runs=items, now=now, error=error)


@bp.route("/runs/<run_id>")
def run_detail(run_id: str):
    if not _RUN_ID_RE.fullmatch(run_id):
        abort(404)
    store = _store()
    now = _now()
    try:
        store.mark_interrupted_runs(now)
        run = store.get_run(run_id, now)
    except redis_lib.RedisError as exc:
        abort(503, description=f"Redis 不可用: {exc}")
    if run is None:
        abort(404, description=f"未找到预热任务 {run_id}")
    tiles = _snapshot().tile_map
    rows = [{"item": item, "tile": tiles.get(item["tile_id"])} for item in run["items"]]
    return render_template(
        "run_detail.html",
        run=run,
        rows=rows,
        now=now,
        snapshot=_snapshot(),
    )


@bp.post("/tiles/<path:tile_id>/write")
def write_tile(tile_id: str):
    if not _TILE_ID_RE.fullmatch(tile_id):
        abort(404)
    _find_snapshot_tile(tile_id)
    raw_path = request.form.get("path", "").strip()
    raw_ttl = request.form.get("ttl_seconds", "").strip()
    max_len = current_app.config["MAX_WRITE_PATH_LENGTH"]
    max_ttl = current_app.config["MAX_WRITE_TTL_SECONDS"]

    if not raw_path:
        flash(f"{tile_id}: 新路径不能为空", "danger")
        return redirect(_tile_anchor(tile_id))
    if len(raw_path) > max_len:
        flash(f"{tile_id}: 路径过长（上限 {max_len} 字符）", "danger")
        return redirect(_tile_anchor(tile_id))
    if any(ord(ch) < 32 for ch in raw_path):
        flash(f"{tile_id}: 路径含控制字符", "danger")
        return redirect(_tile_anchor(tile_id))
    try:
        ttl_seconds = (
            int(raw_ttl) if raw_ttl else current_app.config["DEFAULT_WRITE_TTL_SECONDS"]
        )
    except ValueError:
        flash(f"{tile_id}: TTL 必须是整数秒", "danger")
        return redirect(_tile_anchor(tile_id))
    if ttl_seconds < 1 or ttl_seconds > max_ttl:
        flash(f"{tile_id}: TTL 须在 1 到 {max_ttl} 秒之间", "danger")
        return redirect(_tile_anchor(tile_id))

    try:
        _store().write_tile(tile_id, raw_path, ttl_seconds, _now())
    except redis_lib.RedisError as exc:
        flash(f"{tile_id}: 写入失败: {exc}", "danger")
        return redirect(_tile_anchor(tile_id))
    flash(
        f"{tile_id}: 已写入新路径，TTL {ttl_seconds} 秒；该瓦片后续预热不会回写旧路径",
        "ok",
    )
    return redirect(_tile_anchor(tile_id))


@bp.post("/tiles/<path:tile_id>/invalidate")
def invalidate_tile(tile_id: str):
    if not _TILE_ID_RE.fullmatch(tile_id):
        abort(404)
    _find_snapshot_tile(tile_id)
    try:
        existed = _store().invalidate_tile(tile_id, _now())
    except redis_lib.RedisError as exc:
        flash(f"{tile_id}: 失效失败: {exc}", "danger")
        return redirect(_tile_anchor(tile_id))
    if existed:
        flash(f"{tile_id}: 已失效；后续预热不会回写旧路径", "ok")
    else:
        flash(f"{tile_id}: 原未缓存，已标记失效；后续预热不会回写旧路径", "warn")
    return redirect(_tile_anchor(tile_id))


@bp.post("/reschedule")
def reschedule_expiries():
    """Spread selected tiles' expiries earlier under a per-minute cap."""
    store = _store()
    snapshot = _snapshot()
    now = _now()
    now_ms = now * 1000
    form = request.form
    selected = form.getlist("tile_ids")
    try:
        per_minute_cap, max_advance_minutes = _parse_reschedule_form(form)
    except RescheduleError as exc:
        flash(str(exc), "danger")
        return redirect(url_for("panel.index") + "#reschedule")

    try:
        outcome = run_reschedule(
            store,
            snapshot,
            selected,
            per_minute_cap=per_minute_cap,
            max_advance_minutes=max_advance_minutes,
            now=now,
            now_ms=now_ms,
        )
    except redis_lib.RedisError as exc:
        flash(f"调期失败，Redis 不可用: {exc}", "danger")
        return redirect(url_for("panel.index") + "#reschedule")

    if outcome.failure == "invalid_input":
        flash(outcome.message, "danger")
        return redirect(url_for("panel.index") + "#reschedule")
    return render_template("reschedule_result.html", outcome=outcome, now=now)


def _parse_reschedule_form(form):
    return parse_form(
        form.getlist("tile_ids"),
        form.get("per_minute_cap", ""),
        form.get("max_advance_minutes", ""),
    )


@bp.get("/tiles/<path:tile_id>/status")
def tile_status(tile_id: str):
    """JSON snapshot of one tile, used by the run page poller."""
    if not _TILE_ID_RE.fullmatch(tile_id):
        abort(404)
    _find_snapshot_tile(tile_id)
    state = _store().inspect_tile(tile_id, _now())
    return {
        "tile_id": tile_id,
        "cached": state.cached,
        "path": state.path,
        "ttl": state.ttl,
        "expires_at": state.expires_at,
        "expires_at_iso": state.expires_at
        and datetime.fromtimestamp(state.expires_at, tz=UTC).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "touched": state.touched,
        "last_action": state.last_action,
        "state_label": state.state_label,
    }


@bp.get("/healthz")
def healthz():
    try:
        _store().client.ping()
    except redis_lib.RedisError as exc:
        return {"ok": False, "error": str(exc)}, 503
    return {"ok": True}
