"""Pytest fixtures: spin up a disposable real Redis instance."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time

import pytest
import redis

from app import create_app
from app.snapshot import Snapshot, SnapshotTile


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _redis_binary() -> str:
    candidate = os.environ.get("REDIS_SERVER_BIN") or shutil.which("redis-server")
    if not candidate:
        pytest.skip("redis-server not found; set REDIS_SERVER_BIN")
    return candidate


@pytest.fixture(scope="session")
def redis_server():
    port = _free_port()
    workdir = f"/tmp/tile-prewarm-redis-{os.getpid()}"
    os.makedirs(workdir, exist_ok=True)
    proc = subprocess.Popen(
        [
            _redis_binary(),
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            workdir,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    for _ in range(100):
        try:
            if client.ping():
                break
        except redis.RedisError:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.skip("could not start redis-server")
    yield {"url": f"redis://127.0.0.1:{port}/0", "client": client}
    client.shutdown(nosave=True)
    proc.terminate()
    proc.wait(timeout=5)
    shutil.rmtree(workdir, ignore_errors=True)


@pytest.fixture()
def rclient(redis_server):
    client = redis.Redis.from_url(redis_server["url"], decode_responses=True)
    client.flushdb()
    yield client
    client.close()


@pytest.fixture()
def snap_factory():
    def build(base_now: int, specs):
        tiles = []
        for tile_id, offset, path in specs:
            tiles.append(
                SnapshotTile(
                    tile_id=tile_id,
                    source_path=path or f"/tiles/v2/{tile_id}.png",
                    original_expiry=base_now + offset,
                )
            )
        return Snapshot(
            snapshot_id=f"test-snap-{base_now}",
            snapshot_at=base_now - 3600,
            source_cluster="test",
            tiles=tuple(tiles),
        )

    return build


@pytest.fixture()
def app(redis_server, snap_factory, rclient):
    import time as _time

    base = int(_time.time())
    snapshot = snap_factory(
        base,
        [
            ("10/1/1", 7200, "/tiles/v2/10/1/1.png"),
            ("10/1/2", -60, "/tiles/v2/10/1/2.png"),
            ("10/1/3", 3600, "/tiles/v2/10/1/3.png"),
            ("10/1/4", 18000, "/tiles/v2/10/1/4.png"),
        ],
    )
    application = create_app(
        {
            "TESTING": True,
            "REDIS_URL": redis_server["url"],
            "DEFAULT_WRITE_TTL_SECONDS": 600,
            "PREWARM_LOCK_STALE_SECONDS": 15,
        },
        snapshot=snapshot,
        redis_client=rclient,
    )
    return application


@pytest.fixture()
def client(app):
    return app.test_client()
