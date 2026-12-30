"""Registry mapping ``(section, type)`` in YAML to Stage classes.

The same ``type`` can mean different things per section: ``type: s3`` under
``extract`` reads files, under ``load`` it writes them.

Built-in stages register themselves on import. Extra stages can be added by:

* decorating a class with :func:`register_stage` before calling ``start_workflow``, or
* publishing an entry point in the ``yamlflow.stages`` group from another package,
  named ``<section>.<type>``::

      [project.entry-points."yamlflow.stages"]
      "transform.pivot" = "my_pkg.stages:Pivot"
"""

from __future__ import annotations

import logging
from importlib.metadata import entry_points
from typing import TYPE_CHECKING

from yamlflow.errors import ConfigError
from yamlflow.model.workflow import CATEGORIES

if TYPE_CHECKING:
    from yamlflow.model.workflow import Category
    from yamlflow.stages.base import Stage


log = logging.getLogger(__name__)


_REGISTRY: dict[tuple[str, str], type[Stage]] = {}


_plugins_loaded = False


def register_stage(category: Category, type_name: str, *aliases: str):
    """Class decorator: ``@register_stage("transform", "pivot")``."""
    if category not in CATEGORIES:
        raise ValueError(f"category must be one of {CATEGORIES}, got {category!r}")

    def deco(cls: type[Stage]) -> type[Stage]:
        for name in (type_name, *aliases):
            key = (category, name)
            existing = _REGISTRY.get(key)
            if existing is not None and existing is not cls:
                raise ValueError(f"{category} type {name!r} already registered by {existing!r}")
            _REGISTRY[key] = cls
        cls.category = category
        cls.type_name = type_name
        return cls

    return deco


def _load_plugins() -> None:
    global _plugins_loaded
    if _plugins_loaded:
        return
    _plugins_loaded = True
    import yamlflow.stages  # noqa: F401  (registers built-ins)

    for ep in entry_points(group="yamlflow.stages"):
        category, _, type_name = ep.name.partition(".")
        if category not in CATEGORIES or not type_name:
            log.error("stage plugin %r must be named '<extract|transform|load>.<type>'", ep.name)
            continue
        try:
            cls = ep.load()
        except Exception:  # a broken plugin must not take the framework down
            log.exception("failed to load stage plugin %s", ep.name)
            continue
        _REGISTRY.setdefault((category, type_name), cls)
        cls.category = category
        cls.type_name = getattr(cls, "type_name", "") or type_name


def get_stage_class(category: str, type_name: str) -> type[Stage]:
    _load_plugins()
    try:
        return _REGISTRY[(category, type_name)]
    except KeyError:
        known = ", ".join(sorted(t for c, t in _REGISTRY if c == category))
        elsewhere = [c for c, t in _REGISTRY if t == type_name]
        hint = f" ('{type_name}' exists under {', '.join(elsewhere)})" if elsewhere else ""
        raise ConfigError(
            f"unknown {category} type {type_name!r}{hint}. Known {category} types: {known}"
        ) from None


def available_stages() -> dict[str, dict[str, type[Stage]]]:
    """``{"extract": {"s3": cls, ...}, "transform": {...}, "load": {...}}``"""
    _load_plugins()
    out: dict[str, dict[str, type[Stage]]] = {c: {} for c in CATEGORIES}
    for (c, t), cls in sorted(_REGISTRY.items()):
        out[c][t] = cls
    return out
