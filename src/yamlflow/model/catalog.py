"""Machine-readable description of everything a workflow file can contain.

Built from the stage registry at call time, so any stage registered with
``@register_stage`` or a ``yamlflow.stages`` entry point appears automatically. The
designer web app renders its forms from this, and nothing in the app is stage-specific.

Schema extensions the UI understands:
    ``x-ref``: the value names something else in the workflow: ``stage`` (an earlier
              stage in the same job), ``connection``, or ``temp_table``.
    ``x-ui``:  a rendering hint: ``sql`` for an SQL editor, ``code`` for other code (scripts).
"""

from __future__ import annotations

import inspect
from typing import Any

from yamlflow import __version__
from yamlflow.model.workflow import (
    _STAGE_KEYS,
    JobConfig,
    ParallelJobs,
    StageConfig,
    WorkflowConfig,
)
from yamlflow.stages.registry import available_stages


def _doc(cls: type) -> tuple[str, str]:
    # Only the class's own docstring: the Extract/Transform/Load base docs say nothing.
    own = cls.__dict__.get("__doc__")
    doc = inspect.cleandoc(own) if own else ""
    title, _, rest = doc.partition("\n")
    return title.strip(), rest.strip()


def _fields(model: type, exclude: set[str] = frozenset()) -> dict[str, Any]:
    """JSON Schema of a model, minus some properties."""
    schema = model.model_json_schema()
    for name in exclude:
        schema.get("properties", {}).pop(name, None)
        if name in schema.get("required", []):
            schema["required"].remove(name)
    return schema


def stage_catalog() -> dict[str, list[dict[str, Any]]]:
    """``{category: [{type, aliases, title, description, inputs, schema}, ...]}``."""
    out: dict[str, list[dict[str, Any]]] = {}
    for category, stages in available_stages().items():
        by_class: dict[type, list[str]] = {}
        for type_name, cls in stages.items():
            by_class.setdefault(cls, []).append(type_name)
        entries = []
        for cls, names in by_class.items():
            primary = cls.type_name if cls.type_name in names else names[0]
            title, description = _doc(cls)
            entries.append(
                {
                    "type": primary,
                    "aliases": sorted(n for n in names if n != primary),
                    "title": title or primary,
                    "description": description,
                    "inputs": {
                        "min": cls.min_inputs,
                        "max": cls.max_inputs,
                        "text": cls.describe_inputs(),
                    },
                    "schema": cls.Options.model_json_schema(by_alias=True),
                }
            )
        out[category] = sorted(entries, key=lambda e: e["type"])
    return out


def option_key_clashes() -> list[str]:
    """Stage option names that would clash with the common stage keys (name, type, ...)."""
    clashes = []
    for category, entries in stage_catalog().items():
        for e in entries:
            for prop in e["schema"].get("properties", {}):
                if prop in _STAGE_KEYS:
                    clashes.append(f"{category}.{e['type']}.{prop}")
    return clashes


CATALOG_FORMAT = 1


def designer_catalog() -> dict[str, Any]:
    """Everything the designer needs, in one document."""
    return {
        "version": __version__,
        # Bumped when the catalog's shape changes, so a designer front end can tell
        # whether it can drive an engine of another version.
        "format": CATALOG_FORMAT,
        "stages": stage_catalog(),
        "stage_fields": _fields(StageConfig, exclude={"name", "type", "options"}),
        "job_fields": _fields(JobConfig, exclude={"name", "extract", "transform", "load"}),
        "workflow_fields": _fields(WorkflowConfig, exclude={"jobs"}),
        # The whole file structure, for the docs site. Each key is also the docs anchor
        # of that model, so references to it become links.
        "structure": {
            "workflow": WorkflowConfig.model_json_schema(by_alias=True),
            "parallel": ParallelJobs.model_json_schema(by_alias=True),
            "job": JobConfig.model_json_schema(by_alias=True),
            "stage": StageConfig.model_json_schema(by_alias=True),
        },
    }
