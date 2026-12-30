"""Data-quality checks that pass the DataFrame through unchanged (or fail the run)."""

from __future__ import annotations

import logging
from typing import Annotated, Literal

from pydantic import Field

from yamlflow.errors import ValidationFailed
from yamlflow.rules import AnyOf
from yamlflow.stages.base import StageOptions, Transform
from yamlflow.stages.registry import register_stage

log = logging.getLogger(__name__)


class NotNull(StageOptions):
    """These columns are never null."""

    type: Literal["not_null"]
    columns: list[str]
    """Columns that must always have a value."""


class Unique(StageOptions):
    """No two rows share the same values in these columns."""

    type: Literal["unique"]
    columns: list[str]
    """Columns that together must be unique, e.g. [order_id]."""


class Expression(StageOptions):
    """Every row meets a SQL condition."""

    type: Literal["expression"]
    condition: str
    """
    Must be true for every row, e.g. amount >= 0. A row where it is null counts as
    failing.
    """


class RowCount(StageOptions):
    """The number of rows is within limits."""

    type: Literal["row_count"]
    min: int | None = None
    """At least this many rows."""
    max: int | None = None
    """At most this many rows."""

    rules = (AnyOf("min", "max"),)


class AcceptedValues(StageOptions):
    """A column only holds allowed values."""

    type: Literal["accepted_values"]
    column: str
    """Column to check."""
    values: list
    """
    Allowed values, e.g. [completed, cancelled]. Nulls pass; add a not_null check to
    forbid them.
    """


Check = Annotated[
    NotNull | Unique | Expression | RowCount | AcceptedValues, Field(discriminator="type")
]


class ValidateOptions(StageOptions):
    checks: list[Check]
    """Checks to run. All of them are run, and every failure is reported together."""
    on_failure: Literal["fail", "warn"] = "fail"
    """fail stops the job. warn logs the failures and passes the data on."""


@register_stage("transform", "validate")
class Validate(Transform):
    """Data-quality checks.

    Passes the data on unchanged when every check holds. Otherwise fails the job, or
    only logs a warning.
    """

    Options = ValidateOptions

    def run(self, ctx, inputs):
        from pyspark.sql import functions as F

        o: ValidateOptions = self.options
        df = inputs[0]
        failures: list[str] = []
        for check in o.checks:
            if isinstance(check, NotNull):
                for c in check.columns:
                    n = df.where(F.col(c).isNull()).count()
                    if n:
                        failures.append(f"not_null({c}): {n} null rows")
            elif isinstance(check, Unique):
                n = df.groupBy(*check.columns).count().where("count > 1").count()
                if n:
                    failures.append(f"unique({', '.join(check.columns)}): {n} duplicated keys")
            elif isinstance(check, Expression):
                n = df.where(f"NOT ({check.condition}) OR ({check.condition}) IS NULL").count()
                if n:
                    failures.append(f"expression({check.condition}): {n} failing rows")
            elif isinstance(check, RowCount):
                n = df.count()
                if check.min is not None and n < check.min:
                    failures.append(f"row_count: {n} < min {check.min}")
                if check.max is not None and n > check.max:
                    failures.append(f"row_count: {n} > max {check.max}")
            elif isinstance(check, AcceptedValues):
                n = df.where(~F.col(check.column).isin(check.values)).count()
                if n:
                    failures.append(f"accepted_values({check.column}): {n} rows outside set")

        if failures:
            msg = f"{len(failures)} check(s) failed in {self.name!r}:\n  " + "\n  ".join(failures)
            if o.on_failure == "fail":
                raise ValidationFailed(msg)
            log.warning(msg)
        return df
