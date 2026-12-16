"""Attach a Prometheus endpoint to the existing MCP and A2A applications."""

import os
from importlib import import_module

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest


def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


def create_app():
    app = import_module(os.environ["CP6_APP_MODULE"]).app
    if not any(getattr(route, "path", None) == "/metrics" for route in app.routes):
        app.add_api_route("/metrics", metrics, methods=["GET"], include_in_schema=False)
    return app
