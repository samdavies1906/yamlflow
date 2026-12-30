"""Static files of the designer and the docs site, and the docs export.

Needs no web framework, so ``yamlflow docs --out DIR`` works without the designer extra.
"""

from __future__ import annotations

import json
from pathlib import Path

from yamlflow.model.catalog import designer_catalog

STATIC = Path(__file__).parent / "static"

# Files of the docs site, served under /docs/ and written by ``yamlflow docs --out``.
# The fonts are shared with the designer; their licences go wherever they go.
DOCS_ASSETS = (
    "common.js",
    "docs.js",
    "docs.css",
    "fonts/instrument-sans-latin-wght-normal.woff2",
    "fonts/jetbrains-mono-latin-wght-normal.woff2",
    "fonts/LICENSE-instrument-sans.txt",
    "fonts/LICENSE-jetbrains-mono.txt",
)


def export_docs(out: Path) -> list[Path]:
    """Write the docs site as static files: open index.html, or host the folder anywhere.

    The pages are the same ones the designer serves at /docs/; catalog.json is this engine
    version's catalog, so each exported site documents exactly one version.
    """
    out.mkdir(parents=True, exist_ok=True)
    (out / "index.html").write_text((STATIC / "docs.html").read_text())
    catalog = json.dumps(designer_catalog(), indent=1)
    (out / "catalog.json").write_text(catalog)
    (out / "catalog.js").write_text(catalog_script(catalog))
    for asset in DOCS_ASSETS:
        (out / asset).parent.mkdir(exist_ok=True)
        (out / asset).write_bytes((STATIC / asset).read_bytes())
    return [
        out / "index.html",
        out / "catalog.json",
        out / "catalog.js",
        *(out / a for a in DOCS_ASSETS),
    ]


def catalog_script(catalog_json: str) -> str:
    """The catalog as a script. Browsers won't fetch() JSON from a file:// page."""
    return f"window.YAMLFLOW_CATALOG = {catalog_json};\n"
