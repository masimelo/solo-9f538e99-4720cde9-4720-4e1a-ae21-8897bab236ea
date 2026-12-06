"""Compatibility entrypoint so ``app.wsgi:app`` matches the Dockerfile."""

from __future__ import annotations

from . import create_app

app = create_app()
