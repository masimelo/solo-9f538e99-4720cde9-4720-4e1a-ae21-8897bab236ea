"""Hot-spot expiry rescheduling: spread clustered expiries into a rate cap.

Operator flow (see README / panel page):
  1. pick cached tiles that currently carry an expiry,
  2. give the maximum number of tiles that may expire per UTC minute,
  3. give how many minutes early any single tile may be moved,
  4. apply once.

Hard rules enforced here and in :class:`~app.store.TileStore`:

* The new expiry is a UTC whole minute that has not yet arrived at the
  moment the plan becomes effective.
* A tile's expiry can only be moved *earlier*, never later than the
  expiry actually recorded in Redis.
* It may not be moved earlier than ``max_advance_minutes``.
* The per-minute cap counts *this batch only*; tiles not selected are
  irrelevant even if they expire in the same minute.
* If the constraints cannot be satisfied, nothing is changed and the
  reason is reported.
* At apply time every selected tile is re-checked atomically in Redis
  (generation + actual pexpiretime).  If any tile was rewritten,
  invalidated, rescheduled elsewhere or expired naturally, the whole
  batch is cancelled and nothing is touched.

The assignment uses a latest-fit greedy: process the tiles with the
earliest current expiry first and place each one in the fullest still
legal minute (scanning backwards from its deadline).  This is the
classic interval/capacity scheduling greedy, so it finds a feasible
assignment whenever one exists, and as a side effect keeps every tile
as close as possible to its original expiry.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from .store import RescheduleAssignment

if TYPE_CHECKING:
    from .snapshot import Snapshot
    from .store import RescheduleConflict, TileState, TileStore

# Bounds mirror the panel's input validation; they keep a single request
# cheap and rule out obviously bogus operator input.
MAX_ADVANCE_MINUTES_LIMIT = 30 * 24 * 60  # one month
PER_MINUTE_CAP_LIMIT = 10_000


class RescheduleError(ValueError):
    """Operator input was invalid (bad ids, empty form, out-of-range)."""


class InfeasibleScheduleError(Exception):
    """The constraints cannot be satisfied; the whole batch stays untouched."""

    def __init__(self, reason: str, *, blocked: list[dict] | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.blocked = blocked or []


@dataclass(frozen=True)
class TilePlan:
    tile_id: str
    old_expires_at: int  # seconds, the real Redis expiry captured before planning
    new_expires_at: int  # seconds, always a UTC whole minute

    @property
    def old_expiry_minute(self) -> int:
        """Whole minute containing the real Redis expiry."""
        return _floor_minute(self.old_expires_at)

    @property
    def advance_seconds(self) -> int:
        return self.old_expires_at - self.new_expires_at

    @property
    def moved_to_earlier_minute(self) -> bool:
        """True only when the whole-minute slot itself changed."""
        return self.new_expires_at < self.old_expiry_minute

    @property
    def old_expires_at_iso(self) -> str:
        return _iso(self.old_expires_at)

    @property
    def new_expires_at_iso(self) -> str:
        return _iso(self.new_expires_at)


def _iso(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_form(selected: list[str], raw_cap: str, raw_advance: str) -> tuple[int, int]:
    """Validate the two numeric form fields; ids are checked by the caller."""
    raw_cap = (raw_cap or "").strip()
    raw_advance = (raw_advance or "").strip()
    if not raw_cap or not raw_advance:
        raise RescheduleError("请填写“每分钟到期数量上限”和“每块最多提前分钟数”。")
    try:
        per_minute_cap = int(raw_cap)
    except ValueError as exc:
        raise RescheduleError("每分钟到期数量上限必须是整数。") from exc
    try:
        max_advance_minutes = int(raw_advance)
    except ValueError as exc:
        raise RescheduleError("每块最多提前分钟数必须是整数。") from exc
    if per_minute_cap < 1 or per_minute_cap > PER_MINUTE_CAP_LIMIT:
        raise RescheduleError(
            f"每分钟到期数量上限须在 1 到 {PER_MINUTE_CAP_LIMIT} 之间。"
        )
    if max_advance_minutes < 0 or max_advance_minutes > MAX_ADVANCE_MINUTES_LIMIT:
        raise RescheduleError(
            "每块最多提前分钟数须在 0 到 "
            f"{MAX_ADVANCE_MINUTES_LIMIT}（30 天）之间。"
        )
    return per_minute_cap, max_advance_minutes


def _floor_minute(ts: int) -> int:
    return ts - (ts % 60)


def build_plan(
    states: list["TileState"],
    *,
    per_minute_cap: int,
    max_advance_minutes: int,
    now: int,
) -> list[TilePlan]:
    """Compute new whole-minute expiries under the rate cap.

    ``states`` must already be filtered to tiles the operator selected
    that are currently cached *with* a TTL.  Raises
    :class:`InfeasibleScheduleError` (without changing anything) when the
    cap/advance window cannot accommodate the batch.
    """
    if not states:
        raise RescheduleError(
            "没有可参与调期的瓦片：请勾选当前“已缓存且带到期时间”的瓦片。"
        )

    # Minutes that have already arrived (or are the current, partial minute)
    # are never legal targets.
    first_legal_minute = _floor_minute(now) + 60
    window_seconds = max_advance_minutes * 60
    # minute epoch -> tiles already assigned to it
    usage: dict[int, list[TilePlan]] = {}

    # Earliest-deadline-first is the standard ordering for capacity-limited
    # interval assignment.
    ordered = sorted(states, key=lambda s: (s.expires_at, s.tile_id))
    plans: list[TilePlan] = []
    blocked: list[dict] = []

    for state in ordered:
        old_expiry = int(state.expires_at)
        # Never later than the real Redis expiry; align down to the minute so
        # the deadline itself is a reachable whole minute.
        deadline_minute = _floor_minute(old_expiry)
        earliest_minute = max(first_legal_minute, deadline_minute - window_seconds)

        if deadline_minute < first_legal_minute:
            blocked.append(
                {
                    "tile_id": state.tile_id,
                    "reason": (
                        f"实际到期时刻 {_iso(old_expiry)} 早于下一个 UTC 整分钟 "
                        f"{_iso(first_legal_minute)}，没有可提前到的未来整分钟"
                    ),
                }
            )
            continue

        # Latest fit: take the fullest legal minute nearest the deadline.
        target: int | None = None
        for minute in range(deadline_minute, earliest_minute - 60, -60):
            if len(usage.get(minute, ())) < per_minute_cap:
                target = minute
                break

        if target is None:
            window = (
                f"{_iso(earliest_minute)} 至 {_iso(deadline_minute)}"
            )
            blocked.append(
                {
                    "tile_id": state.tile_id,
                    "reason": (
                        f"可调窗口 {window} 内每分钟都已达到上限 "
                        f"{per_minute_cap} 块（本批计数）"
                    ),
                }
            )
            continue

        plan = TilePlan(
            tile_id=state.tile_id,
            old_expires_at=old_expiry,
            new_expires_at=target,
        )
        usage.setdefault(target, []).append(plan)
        plans.append(plan)

    if blocked:
        raise InfeasibleScheduleError(
            "按给定上限/提前分钟数排不开，整批未做任何修改。",
            blocked=blocked,
        )
    return plans


# ---------------------------------------------------------------------------
# Orchestration: validate -> plan against real Redis expiries -> atomic apply
# ---------------------------------------------------------------------------


@dataclass
class RescheduleOutcome:
    """Result rendered by the panel's reschedule result page."""

    applied: bool
    batch_id: str
    per_minute_cap: int
    max_advance_minutes: int
    selected_ids: list[str]
    plans: list[TilePlan] = field(default_factory=list)
    # Failure mode: invalid_input | infeasible | conflict | redis_error
    failure: str | None = None
    message: str = ""
    blocked: list[dict] = field(default_factory=list)
    conflicts: list["RescheduleConflict"] = field(default_factory=list)
    now: int = 0

    @property
    def moved(self) -> list[TilePlan]:
        return [plan for plan in self.plans if plan.moved_to_earlier_minute]

    @property
    def unchanged(self) -> list[TilePlan]:
        return [
            plan for plan in self.plans if not plan.moved_to_earlier_minute
        ]


def new_batch_id(now: int) -> str:
    stamp = datetime.fromtimestamp(now, tz=UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{uuid.uuid4().hex[:8]}"


def run_reschedule(
    store: "TileStore",
    snapshot: "Snapshot",
    selected_ids: list[str],
    *,
    per_minute_cap: int,
    max_advance_minutes: int,
    now: int,
    now_ms: int | None = None,
) -> RescheduleOutcome:
    """Full request path. Never partially applies: all-or-nothing."""
    now_ms = now_ms if now_ms is not None else now * 1000
    batch_id = new_batch_id(now)
    base = RescheduleOutcome(
        applied=False,
        batch_id=batch_id,
        per_minute_cap=per_minute_cap,
        max_advance_minutes=max_advance_minutes,
        selected_ids=list(selected_ids),
        now=now,
    )

    # 1) ids must belong to the immutable snapshot and be unique.
    deduped: list[str] = []
    seen: set[str] = set()
    for tile_id in selected_ids:
        if tile_id and tile_id not in seen:
            seen.add(tile_id)
            deduped.append(tile_id)
    unknown = [tile_id for tile_id in deduped if tile_id not in snapshot.tile_map]
    if unknown:
        base.failure = "invalid_input"
        base.message = f"以下瓦片不在内置快照中，已拒绝整批：{', '.join(unknown)}"
        return base
    if not deduped:
        base.failure = "invalid_input"
        base.message = "未勾选任何瓦片。"
        return base

    # 2) read the *actual* Redis state of every selected tile.
    states = store.inspect_tiles(deduped, now)
    eligible: list[TileState] = []
    not_cached: list[str] = []
    for tile_id in deduped:
        state = states[tile_id]
        if not state.cached:
            not_cached.append(tile_id)
        elif state.ttl == -1:
            not_cached.append(tile_id)  # persistent key: no expiry to move
        elif not state.expires_at or state.expires_at <= now:
            not_cached.append(tile_id)
        else:
            eligible.append(state)
    if not_cached:
        base.failure = "invalid_input"
        base.message = (
            "以下瓦片当前未缓存、无到期时间或已过期，不能参与调期，整批未改："
            + ", ".join(not_cached)
        )
        return base

    # 3) compute the schedule from real expiries; infeasible => nothing changes.
    try:
        plans = build_plan(
            eligible,
            per_minute_cap=per_minute_cap,
            max_advance_minutes=max_advance_minutes,
            now=now,
        )
    except InfeasibleScheduleError as exc:
        base.failure = "infeasible"
        base.message = exc.reason
        base.blocked = exc.blocked
        base.plans = []
        return base
    base.plans = plans

    # 4) re-read the authoritative millisecond expiry + generation and let a
    #    single Lua script verify-and-apply the whole batch atomically.
    baselines = store.fetch_reschedule_baseline([plan.tile_id for plan in plans])
    assignments = [
        RescheduleAssignment(tile_id=plan.tile_id, new_expires_at=plan.new_expires_at)
        for plan in plans
    ]
    result = store.apply_reschedule(
        assignments, baselines, batch_id=batch_id, now_ms=now_ms
    )
    if not result.applied:
        base.failure = "conflict"
        base.conflicts = result.conflicts
        labels = "；".join(
            f"{c.tile_id}: {c.reason_label}" for c in result.conflicts
        )
        base.message = (
            "生效前检测到瓦片状态变化，已取消整批，Redis 未做任何修改：" + labels
        )
        return base

    base.applied = True
    base.message = (
        f"调期成功：{len(base.moved)} 块提前，"
        f"{len(base.unchanged)} 块无需移动；每分钟上限 {per_minute_cap} 块。"
    )
    return base
