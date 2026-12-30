"""Escape hatch: your own Python functions as extract, transform or load stages."""

from __future__ import annotations

import importlib
from contextvars import ContextVar
from typing import Any

from pydantic import Field, field_validator

from yamlflow.errors import ConfigError, StageError
from yamlflow.stages.base import Extract, Load, StageOptions, Transform
from yamlflow.stages.registry import register_stage


def import_callable(path: str):
    """``"my_pkg.module:func"`` (or ``my_pkg.module.func``) -> the function."""
    module_name, sep, attr = path.partition(":")
    if not sep:
        module_name, _, attr = path.rpartition(".")
    if not module_name or not attr:
        raise ConfigError(f"callable must look like 'package.module:function', got {path!r}")
    try:
        obj = importlib.import_module(module_name)
        for part in attr.split("."):
            obj = getattr(obj, part)
    except (ImportError, AttributeError) as exc:
        raise ConfigError(f"cannot import {path!r}: {exc}") from exc
    if not callable(obj):
        raise ConfigError(f"{path!r} is not callable")
    return obj


# The designer validates workflows on a server where the user's code isn't installed.
CHECK_IMPORTS: ContextVar[bool] = ContextVar("yamlflow_check_imports", default=True)


class PythonOptions(StageOptions):
    callable: str
    """
    The function, as package.module:function. Its package must be installed where the
    workflow runs.
    """
    kwargs: dict[str, Any] = Field(default_factory=dict)
    """Keyword arguments passed to the function."""

    @field_validator("callable")
    @classmethod
    def _importable(cls, v: str) -> str:
        if CHECK_IMPORTS.get():
            import_callable(v)
        elif ":" not in v and "." not in v:
            raise ValueError(f"callable must look like 'package.module:function', got {v!r}")
        return v


def _check_df(stage, result):
    from pyspark.sql import DataFrame

    if not isinstance(result, DataFrame):
        raise StageError(
            stage.name,
            f"{stage.options.callable} returned {type(result).__name__}, not DataFrame",
        )
    return result


@register_stage("extract", "python")
class PythonExtract(Extract):
    """Your own Python function as a source.

    Called as fn(ctx, **kwargs); it must return a Spark DataFrame. Use it for sources no
    built-in stage covers.
    """

    Options = PythonOptions

    def run(self, ctx, inputs):
        fn = import_callable(self.options.callable)
        return _check_df(self, fn(ctx, **self.options.kwargs))


@register_stage("transform", "python")
class PythonTransform(Transform):
    """Your own Python function as a transform.

    Called as fn(df, ctx, **kwargs) with one input, or fn([df1, df2, ...], ctx,
    **kwargs) with several; it must return a Spark DataFrame.
    """

    Options = PythonOptions
    max_inputs = None

    def run(self, ctx, inputs):
        fn = import_callable(self.options.callable)
        arg = inputs[0] if len(inputs) == 1 else inputs
        return _check_df(self, fn(arg, ctx, **self.options.kwargs))


@register_stage("load", "python")
class PythonLoad(Load):
    """Your own Python function as a destination.

    Called as fn(df, ctx, **kwargs); anything it returns is ignored.
    """

    Options = PythonOptions

    def destination(self, ctx):
        return f"{self.options.callable}()"

    def run(self, ctx, inputs):
        fn = import_callable(self.options.callable)
        fn(inputs[0], ctx, **self.options.kwargs)
        return inputs[0]
