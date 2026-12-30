"""Importing this package registers every built-in stage type."""

from yamlflow.stages import (  # noqa: F401
    api,
    database,
    files,
    iceberg,
    python,
    quality,
    sql,
    temp,
    transform,
)
