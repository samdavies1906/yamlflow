"""FastAPI backend for the workflow designer.

GET  /api/catalog   every stage type, option schema and docs (from the registry)
POST /api/render    designer JSON -> YAML text, plus validation of the result
POST /api/validate  YAML text -> validation errors + job graph (no Spark needed)
POST /api/parse     YAML text -> designer JSON, to edit an existing file
GET  /docs/         the docs site, built from the same catalog
GET  /api/engines   engine versions on offer; /e/<label>/... reaches each (engines.py)

The YAML handling lives in document.py, the version picker's backend in engines.py.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import httpx
from fastapi import APIRouter, FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from yamlflow.designer.document import dump_yaml, normalize, to_document, validate_text
from yamlflow.designer.engines import add_engine_routes, resolve_engines
from yamlflow.designer.site import DOCS_ASSETS, STATIC, catalog_script
from yamlflow.errors import YamlflowError
from yamlflow.model.catalog import designer_catalog
from yamlflow.model.loader import load_yaml


# ----------------------------------------------------------------- app
def _page(name: str, prefix: str) -> HTMLResponse:
    html = (STATIC / name).read_text()
    for asset in ("common.js", "app.js", "style.css", "docs.js", "docs.css"):
        html = html.replace(f'"{prefix}{asset}"', f'"{prefix}{asset}?v={_asset_hash(asset)}"')
    return HTMLResponse(html, headers={"Cache-Control": "no-cache"})


def _asset_hash(name: str) -> str:
    return hashlib.sha256((STATIC / name).read_bytes()).hexdigest()[:12]


class _NoCacheStatic(StaticFiles):
    """Static files the browser must revalidate (cheap, via ETag) before reusing."""

    async def get_response(self, path, scope):
        response = await super().get_response(path, scope)
        response.headers["Cache-Control"] = "no-cache"
        return response


class RenderRequest(BaseModel):
    workflow: dict[str, Any]
    variables: dict[str, Any] | None = None


class TextRequest(BaseModel):
    yaml: str
    variables: dict[str, Any] | None = None


def _engine_routes() -> APIRouter:
    """This process's engine: the API and docs site. Served at the root and at /e/<label>/."""
    r = APIRouter()

    @r.get("/api/catalog")
    def catalog() -> dict[str, Any]:
        # Built per request from the live registry: new stages appear on the next load.
        return designer_catalog()

    @r.post("/api/render")
    def render(req: RenderRequest) -> dict[str, Any]:
        text = dump_yaml(to_document(req.workflow))
        return {"yaml": text, **validate_text(text, req.variables)}

    @r.post("/api/validate")
    def validate(req: TextRequest) -> dict[str, Any]:
        return validate_text(req.yaml, req.variables)

    @r.post("/api/parse")
    def parse(req: TextRequest) -> dict[str, Any]:
        try:
            return {"ok": True, "workflow": normalize(load_yaml(req.yaml)), "errors": []}
        except YamlflowError as exc:
            return {"ok": False, "workflow": None, "errors": [str(exc)]}

    # The docs site: the same page `yamlflow docs --out DIR` exports, with the catalog
    # built live from this engine's registry. Links are relative, so it works under any
    # prefix, including through another designer's proxy.
    @r.get("/docs", include_in_schema=False)
    def docs_redirect() -> RedirectResponse:
        return RedirectResponse("docs/")

    @r.get("/docs/", include_in_schema=False)
    def docs_index() -> HTMLResponse:
        return _page("docs.html", "")

    @r.get("/docs/catalog.json", include_in_schema=False)
    def docs_catalog() -> JSONResponse:
        return JSONResponse(designer_catalog(), headers={"Cache-Control": "no-cache"})

    @r.get("/docs/catalog.js", include_in_schema=False)
    def docs_catalog_script() -> Response:
        script = catalog_script(json.dumps(designer_catalog()))
        return Response(script, media_type="text/javascript", headers={"Cache-Control": "no-cache"})

    @r.get("/docs/{name:path}", include_in_schema=False)
    def docs_asset(name: str) -> FileResponse:
        if name not in DOCS_ASSETS:
            raise HTTPException(404)
        return FileResponse(STATIC / name, headers={"Cache-Control": "no-cache"})

    return r


def create_app(
    engines: dict[str, str | None] | None = None,
    default_engine: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """The designer.

    One front end, any number of engine versions. ``engines`` (default: the
    YAMLFLOW_ENGINES environment variable, see
    :func:`~yamlflow.designer.engines.parse_engines`; if unset, just this process) are
    offered in the version picker. The page always talks to ``/e/<label>/api/...``: this
    process answers for its own labels and proxies the others, so each version validates
    and documents with its own code.
    """
    engines, default_engine = resolve_engines(engines, default_engine)
    app = FastAPI(title="yamlflow designer", docs_url="/api/docs", openapi_url="/api/openapi.json")
    routes = _engine_routes()
    app.include_router(routes)
    for label, url in engines.items():
        if url is None:
            app.include_router(routes, prefix=f"/e/{label}")

    add_engine_routes(app, engines, default_engine, transport)

    app.mount("/static", _NoCacheStatic(directory=STATIC), name="static")

    @app.get("/")
    def index() -> HTMLResponse:
        # Asset URLs carry a hash of their content, so a browser never runs an old app.js
        # against a newer engine (e.g. after an upgrade).
        return _page("index.html", "/static/")

    return app


__all__ = ["create_app"]
