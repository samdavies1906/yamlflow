"""Engine versions: which ones the designer offers, and the proxy to the others.

The page always calls /e/<label>/api/...; this process answers for its own labels and
forwards the rest to other `yamlflow designer` processes (the image at other tags).
"""

from __future__ import annotations

import logging
import os
import re
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response

from yamlflow import __version__

log = logging.getLogger("yamlflow.designer")


def parse_engines(spec: str) -> dict[str, str | None]:
    """``"1.5.0=self,1.4.0=http://engine-1-4:8000"`` -> ``{label: url or None}``.

    Each entry is an engine the designer offers in its version picker. ``self`` (or no
    url) is this process; anything else is the base url of another ``yamlflow designer``,
    typically the same image at another tag, reached through this server's /e/ proxy.
    """
    engines: dict[str, str | None] = {}
    for item in filter(None, (x.strip() for x in spec.split(","))):
        label, _, url = item.partition("=")
        label, url = label.strip(), url.strip()
        if not label or "/" in label:
            raise ValueError(f"bad engine entry {item!r}: write LABEL=URL or LABEL=self")
        engines[label] = None if url in ("", "self") else url.rstrip("/")
    return engines


def _version_key(label: str) -> tuple:
    """Newest first: 1.10.0 sorts after 1.9.0; non-numeric parts break ties."""
    return tuple(int(p) if p.isdigit() else -1 for p in re.split(r"[.\-+]", label.lstrip("v")))


def resolve_engines(
    engines: dict[str, str | None] | None, default_engine: str | None
) -> tuple[dict[str, str | None], str]:
    """The engines to offer (default: $YAMLFLOW_ENGINES, else just this process) and the
    one the picker starts on (default: $YAMLFLOW_DEFAULT_ENGINE, else the newest)."""
    if engines is None:
        engines = parse_engines(os.environ.get("YAMLFLOW_ENGINES", ""))
    engines = engines or {__version__: None}
    default_engine = default_engine or os.environ.get("YAMLFLOW_DEFAULT_ENGINE") or None
    labels = sorted(engines, key=_version_key, reverse=True)
    if default_engine not in engines:
        if default_engine:
            log.warning("YAMLFLOW_DEFAULT_ENGINE %s is not one of the engines", default_engine)
        default_engine = labels[0]

    return engines, default_engine


def add_engine_routes(
    app: FastAPI,
    engines: dict[str, str | None],
    default_engine: str,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """GET /api/engines, and the /e/<label>/... proxy to engines in other processes.
    (This process's own labels are routed by the app before this catch-all.)"""
    labels = sorted(engines, key=_version_key, reverse=True)

    @app.get("/api/engines")
    def list_engines() -> dict[str, Any]:
        """Engine versions this designer offers, newest first (their urls stay private)."""
        return {
            "engines": [{"label": k, "local": engines[k] is None} for k in labels],
            "default": default_engine,
        }

    remote = {k: v for k, v in engines.items() if v is not None}

    @app.api_route("/e/{label}/{path:path}", methods=["GET", "POST"], include_in_schema=False)
    async def engine_proxy(label: str, path: str, request: Request) -> Response:
        base = remote.get(label)
        if base is None:
            raise HTTPException(404, f"this designer has no engine {label!r}")
        try:
            async with httpx.AsyncClient(transport=transport, timeout=60) as client:
                resp = await client.request(
                    request.method,
                    f"{base}/{path}",
                    params=request.query_params,
                    content=await request.body(),
                    headers={"content-type": request.headers.get("content-type", "")},
                )
        except httpx.HTTPError as exc:
            log.warning("engine %s at %s: %s", label, base, exc)
            return JSONResponse({"detail": f"engine {label} is not reachable"}, status_code=502)
        keep = ("content-type", "cache-control", "location", "etag", "last-modified")
        headers = {k: resp.headers[k] for k in keep if k in resp.headers}
        return Response(resp.content, status_code=resp.status_code, headers=headers)
