"""Web UI for building workflow YAML, plus the docs site. Install with the ``designer``
extra and run ``yamlflow designer``. Every form and docs page is generated from
:func:`yamlflow.model.catalog.designer_catalog`, so new stages, plugins included, show up without
changing this package."""

from __future__ import annotations

from typing import Any

__all__ = ["create_app"]


def __getattr__(name: str) -> Any:
    # Lazy, so the docs export (yamlflow.designer.site) works without FastAPI installed.
    if name == "create_app":
        from yamlflow.designer.app import create_app

        return create_app
    raise AttributeError(name)
