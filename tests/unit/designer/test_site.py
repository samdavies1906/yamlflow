"""The designer and docs pages: built from the registry, served fresh."""

import re

import pytest

pytest.importorskip("fastapi")

from yamlflow import Stage, StageOptions, register_stage  # noqa: E402
from yamlflow.stages.registry import _REGISTRY  # noqa: E402


def test_catalog_lists_every_stage_with_schema_and_docs(client):
    cat = client.get("/api/catalog").json()
    assert {e["type"] for e in cat["stages"]["load"]} >= {"s3", "database", "iceberg", "temp"}
    s3 = next(e for e in cat["stages"]["load"] if e["type"] == "s3")
    assert s3["aliases"] == []
    assert s3["title"].startswith("Write files")
    props = s3["schema"]["properties"]
    assert "file_name" in props and props["file_name"]["description"]
    db = next(e for e in cat["stages"]["extract"] if e["type"] == "database")["schema"]
    assert "postgres" in db["$defs"]["Connection"]["properties"]["adapter"]["enum"]
    join = next(e for e in cat["stages"]["transform"] if e["type"] == "join")
    assert join["schema"]["properties"]["right"]["x-ref"] == "stage"


def test_new_stage_appears_without_touching_the_designer(client):
    class PivotOptions(StageOptions):
        index: str
        """Row key column."""
        column: str
        """Column whose values become new columns."""

    @register_stage("transform", "pivot_test")
    class Pivot(Stage):
        """Pivot rows into columns."""

        Options = PivotOptions

    try:
        cat = client.get("/api/catalog").json()
        pivot = next(e for e in cat["stages"]["transform"] if e["type"] == "pivot_test")
        assert pivot["title"] == "Pivot rows into columns."
        assert pivot["schema"]["properties"]["index"]["description"] == "Row key column."
        assert set(pivot["schema"]["required"]) == {"index", "column"}
    finally:
        _REGISTRY.pop(("transform", "pivot_test"))


def test_index_and_static_served(client):
    assert "yamlflow" in client.get("/").text
    assert "analyze" in client.get("/static/app.js").text


def test_assets_are_cache_busted(client):
    """After an upgrade the browser must never run an old app.js against the new engine."""
    page = client.get("/")
    assert page.headers["cache-control"] == "no-cache"
    assert re.search(r'/static/app\.js\?v=[0-9a-f]{12}"', page.text)
    assert re.search(r'/static/style\.css\?v=[0-9a-f]{12}"', page.text)
    assert client.get("/static/app.js").headers["cache-control"] == "no-cache"


def test_docs_site_is_served(client):
    page = client.get("/docs/")
    assert page.status_code == 200
    assert re.search(r'src="docs\.js\?v=[0-9a-f]{12}"', page.text)
    assert client.get("/docs", follow_redirects=False).status_code in (307, 308)
    catalog = client.get("/docs/catalog.json").json()
    assert set(catalog["structure"]) == {"workflow", "parallel", "job", "stage"}
    assert catalog["stages"] == client.get("/api/catalog").json()["stages"]
    assert client.get("/docs/catalog.js").text.startswith("window.YAMLFLOW_CATALOG = {")
    for asset in (
        "common.js",
        "docs.js",
        "docs.css",
        "fonts/jetbrains-mono-latin-wght-normal.woff2",
    ):
        assert client.get(f"/docs/{asset}").status_code == 200
    assert client.get("/docs/fonts/../app.py").status_code == 404
    assert client.get("/docs/app.py").status_code == 404  # only the site's own files


def test_docs_export_writes_a_static_site(tmp_path):
    import json

    from yamlflow.cli import main

    assert main(["docs", "--out", str(tmp_path / "site")]) == 0
    site = tmp_path / "site"
    assert sorted(p.name for p in site.iterdir()) == [
        "catalog.js",
        "catalog.json",
        "common.js",
        "docs.css",
        "docs.js",
        "fonts",
        "index.html",
    ]
    assert (site / "fonts" / "instrument-sans-latin-wght-normal.woff2").stat().st_size > 1000
    html = (site / "index.html").read_text()
    assert 'src="docs.js"' in html and 'src="common.js"' in html  # relative: works from any folder
    assert "transform" in json.loads((site / "catalog.json").read_text())["stages"]
