"""Application factory for the tile-cache prewarm panel."""

from __future__ import annotations

import os
from pathlib import Path

import redis
from flask import Flask

from .snapshot import Snapshot, load_snapshot
from .store import TileStore

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_SNAPSHOT_PATH = BASE_DIR / "data" / "snapshot.json"


def create_app(
    test_config: dict | None = None,
    *,
    snapshot: Snapshot | None = None,
    redis_client: redis.Redis | None = None,
) -> Flask:
    app = Flask(__name__)
    app.config.from_mapping(
        REDIS_URL=os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
        SNAPSHOT_PATH=str(DEFAULT_SNAPSHOT_PATH),
        TILE_KEY_PREFIX=os.environ.get("TILE_KEY_PREFIX", "tile:"),
        DEFAULT_WRITE_TTL_SECONDS=int(
            os.environ.get("DEFAULT_WRITE_TTL_SECONDS", "3600")
        ),
        SECRET_KEY=os.environ.get("SECRET_KEY", "prewarm-panel-local-secret"),
        MAX_WRITE_PATH_LENGTH=2048,
        MAX_WRITE_TTL_SECONDS=30 * 24 * 3600,
        REDIS_SOCKET_TIMEOUT_SECONDS=5,
        PREWARM_LOCK_STALE_SECONDS=int(
            os.environ.get("PREWARM_LOCK_STALE_SECONDS", "15")
        ),
    )
    if test_config:
        app.config.update(test_config)

    if snapshot is None:
        snapshot = load_snapshot(app.config["SNAPSHOT_PATH"])

    if redis_client is None:
        redis_client = redis.Redis.from_url(
            app.config["REDIS_URL"],
            decode_responses=True,
            socket_timeout=app.config["REDIS_SOCKET_TIMEOUT_SECONDS"],
            socket_connect_timeout=app.config["REDIS_SOCKET_TIMEOUT_SECONDS"],
        )

    store = TileStore(
        redis_client,
        snapshot_id=snapshot.snapshot_id,
        tile_key_prefix=app.config["TILE_KEY_PREFIX"],
        lock_stale_seconds=app.config["PREWARM_LOCK_STALE_SECONDS"],
    )
    app.extensions["tile_snapshot"] = snapshot
    app.extensions["tile_redis"] = redis_client
    app.extensions["tile_store"] = store

    from .routes import bp

    app.register_blueprint(bp)

    from .formatting import register_template_helpers

    register_template_helpers(app)
    return app
