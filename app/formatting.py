"""Small formatting helpers exposed to Jinja templates."""

from __future__ import annotations

from datetime import UTC, datetime

from flask import Flask

from .store import LAST_ACTION_LABELS, utc_iso


def _fmt_utc(ts) -> str:
    if not ts:
        return "—"
    try:
        return utc_iso(int(ts))
    except (TypeError, ValueError):
        return "—"


def _fmt_age(ts) -> str:
    if not ts:
        return "—"
    delta = int(datetime.now(UTC).timestamp()) - int(ts)
    if delta < 0:
        return "刚刚"
    if delta < 60:
        return f"{delta} 秒前"
    if delta < 3600:
        return f"{delta // 60} 分钟前"
    if delta < 86400:
        return f"{delta // 3600} 小时前"
    return f"{delta // 86400} 天前"


def _fmt_ttl(ttl) -> str:
    try:
        ttl = int(ttl)
    except (TypeError, ValueError):
        return "—"
    if ttl == -2:
        return "不存在"
    if ttl == -1:
        return "无到期时间"
    if ttl < 60:
        return f"{ttl} 秒"
    if ttl < 3600:
        return f"{ttl // 60} 分 {ttl % 60} 秒"
    if ttl < 86400:
        return f"{ttl // 3600} 时 {(ttl % 3600) // 60} 分"
    return f"{ttl // 86400} 天 {(ttl % 86400) // 3600} 时"


def register_template_helpers(app: Flask) -> None:
    app.jinja_env.filters["utc"] = _fmt_utc
    app.jinja_env.filters["age"] = _fmt_age
    app.jinja_env.filters["ttl"] = _fmt_ttl
    app.jinja_env.globals["last_action_label"] = lambda value: LAST_ACTION_LABELS.get(
        value, value or "—"
    )
