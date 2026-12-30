"""Built-in DataFrame transformations."""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from yamlflow.errors import ConfigError, StageError
from yamlflow.rules import GIVEN, AnyOf, OneOf, OnlyWhen
from yamlflow.stages.base import Names, StageOptions, Transform
from yamlflow.stages.registry import register_stage


class SelectOptions(StageOptions):
    columns: list[str]
    """
    Columns or SQL expressions, e.g. [id, "upper(name) AS name"]. Use * to keep every
    column.
    """


@register_stage("transform", "select")
class Select(Transform):
    """Choose and compute columns.

    Keeps only the listed columns, which can be SQL expressions.
    """

    Options = SelectOptions

    def run(self, ctx, inputs):
        return inputs[0].selectExpr(*self.options.columns)


class FilterOptions(StageOptions):
    condition: str = Field(json_schema_extra={"x-ui": "sql"})
    """SQL condition; rows where it is true are kept, e.g. status = 'completed'."""


@register_stage("transform", "filter")
class Filter(Transform):
    """Keep only the rows that match a condition."""

    Options = FilterOptions

    def run(self, ctx, inputs):
        return inputs[0].where(self.options.condition)


class WithColumnsOptions(StageOptions):
    columns: dict[str, str]
    """
    Column name -> SQL expression, e.g. {total: "quantity * unit_price"}. A column that
    already exists is replaced. Every expression reads the input's columns, so to use a
    column made here, add another with_columns after this one.
    """


@register_stage("transform", "with_columns")
class WithColumns(Transform):
    """Add or replace columns using SQL expressions."""

    Options = WithColumnsOptions

    def run(self, ctx, inputs):
        from pyspark.sql import functions as F

        return inputs[0].withColumns({k: F.expr(v) for k, v in self.options.columns.items()})


class RenameOptions(StageOptions):
    columns: dict[str, str]
    """Old name -> new name, e.g. {cust_id: customer_id}."""


@register_stage("transform", "rename")
class Rename(Transform):
    """Rename columns."""

    Options = RenameOptions

    def run(self, ctx, inputs):
        _check_columns(self, ctx, inputs[0], self.options.columns)
        return inputs[0].withColumnsRenamed(self.options.columns)


class DropOptions(StageOptions):
    columns: Names
    """Columns to remove."""


def _check_columns(stage: Transform, ctx, df, columns) -> None:
    """Fail on names the input lacks, matched the way Spark matches them.

    Spark's drop and rename skip unknown names without a word, which hides typos.
    """
    sensitive = ctx.spark.conf.get("spark.sql.caseSensitive", "false") == "true"
    have = set(df.columns) if sensitive else {c.lower() for c in df.columns}
    missing = [c for c in columns if (c if sensitive else c.lower()) not in have]
    if missing:
        raise StageError(
            stage.name, f"no column(s) {', '.join(missing)}; the input has {', '.join(df.columns)}"
        )


@register_stage("transform", "drop_columns", "drop")
class DropColumns(Transform):
    """Remove the listed columns and keep the rest.

    Good for leaving out a few columns. Naming a column the input does not have fails,
    so a typo is caught rather than ignored.
    """

    Options = DropOptions

    def run(self, ctx, inputs):
        _check_columns(self, ctx, inputs[0], self.options.columns)
        return inputs[0].drop(*self.options.columns)


class KeepOptions(StageOptions):
    columns: Names
    """Columns to keep, in this order, e.g. [id, name, types]. Every other column goes."""


@register_stage("transform", "keep_columns")
class KeepColumns(Transform):
    """Keep only the listed columns and drop all others.

    Good when you want a small subset of a wide input, such as an API response. A
    column keeps everything nested in it. To compute or rename columns, use select.
    """

    Options = KeepOptions

    def run(self, ctx, inputs):
        _check_columns(self, ctx, inputs[0], self.options.columns)
        return inputs[0].select(*[f"`{c}`" for c in self.options.columns])


class CastOptions(StageOptions):
    columns: dict[str, str]
    """Column -> Spark SQL type, e.g. {amount: "decimal(10,2)", order_date: date}."""


@register_stage("transform", "cast")
class Cast(Transform):
    """Change column types."""

    Options = CastOptions

    def run(self, ctx, inputs):
        from pyspark.sql import functions as F

        return inputs[0].withColumns({c: F.col(c).cast(t) for c, t in self.options.columns.items()})


class JoinOptions(StageOptions):
    right: str = Field(json_schema_extra={"x-ref": "stage"})
    """The earlier stage to join with (the right side)."""
    on: list[str] | str
    """
    Columns both sides share, e.g. [customer_id], or a SQL condition using l. and r.,
    e.g. l.customer_id = r.id.
    """
    how: Literal["inner", "left", "right", "full", "outer", "left_semi", "left_anti", "cross"] = (
        "inner"
    )
    """
    Join type. left_semi keeps left rows that have a match; left_anti keeps those that
    don't.
    """
    broadcast: bool = False
    """
    Copy the right side to every executor. Much faster when it is small, such as a
    lookup table.
    """


@register_stage("transform", "join")
class Join(Transform):
    """Join this stage's input with another stage.

    The input is the left side, and right names an earlier stage of this job.
    """

    Options = JoinOptions

    def run(self, ctx, inputs):
        from pyspark.sql import functions as F

        o: JoinOptions = self.options
        left = inputs[0]
        right = ctx.get(o.right)
        if o.broadcast:
            right = F.broadcast(right)
        if isinstance(o.on, str):
            return left.alias("l").join(right.alias("r"), F.expr(o.on), o.how)
        return left.join(right, o.on, o.how)


class UnionOptions(StageOptions):
    by_name: bool = True
    """Match columns by name. Turn off to match them by position."""
    allow_missing_columns: bool = False
    """With by_name: fill columns that a side lacks with nulls instead of failing."""

    rules = (OnlyWhen("allow_missing_columns", when={"by_name": [True]}),)
    distinct: bool = False
    """Remove duplicate rows afterwards."""


@register_stage("transform", "union")
class Union(Transform):
    """Stack the rows of several stages.

    List the stages in input (two or more).
    """

    Options = UnionOptions
    min_inputs = 2
    max_inputs = None

    def run(self, ctx, inputs):
        o: UnionOptions = self.options
        out = inputs[0]
        for df in inputs[1:]:
            out = (
                out.unionByName(df, allowMissingColumns=o.allow_missing_columns)
                if o.by_name
                else out.union(df)
            )
        return out.distinct() if o.distinct else out

    @classmethod
    def from_config(cls, config, workflow):
        if not config.inputs or len(config.inputs) < 2:
            raise ConfigError(f"union stage {config.name!r} needs `input:` with 2+ stage names")
        return super().from_config(config, workflow)


class DeduplicateOptions(StageOptions):
    keys: Names | None = None
    """Columns that identify a duplicate. Leave empty to compare whole rows."""
    order_by: Names = Field(default_factory=list)
    """
    Which row to keep for each key: the first in this order, e.g. ["updated_at desc"].
    Leave empty to keep any one.
    """


@register_stage("transform", "deduplicate", "dedupe")
class Deduplicate(Transform):
    """Remove duplicate rows.

    Optionally keep a chosen row per key, such as the latest.
    """

    Options = DeduplicateOptions

    def run(self, ctx, inputs):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        o: DeduplicateOptions = self.options
        df = inputs[0]
        if not o.order_by:
            return df.dropDuplicates(o.keys) if o.keys else df.dropDuplicates()
        keys = o.keys or df.columns
        w = Window.partitionBy(*keys).orderBy(*[_sort_col(s) for s in o.order_by])
        rn = "__yamlflow_rn"
        return df.withColumn(rn, F.row_number().over(w)).where(F.col(rn) == 1).drop(rn)


def _sort_col(spec: str):
    from pyspark.sql import functions as F

    parts = spec.strip().rsplit(" ", 1)
    if len(parts) == 2 and parts[1].lower() in ("asc", "desc"):
        col = F.expr(parts[0])
        return col.desc_nulls_last() if parts[1].lower() == "desc" else col.asc_nulls_last()
    return F.expr(spec).asc_nulls_last()


class AggregateOptions(StageOptions):
    group_by: Names = Field(default_factory=list)
    """Columns or SQL expressions to group by. Leave empty for one row over all the data."""
    aggregations: dict[str, str]
    """Output column -> SQL aggregate, e.g. {total: "sum(amount)", orders: "count(*)"}."""


@register_stage("transform", "aggregate")
class Aggregate(Transform):
    """Group rows and compute totals, counts and other aggregates."""

    Options = AggregateOptions

    def run(self, ctx, inputs):
        from pyspark.sql import functions as F

        o: AggregateOptions = self.options
        aggs = [F.expr(e).alias(a) for a, e in o.aggregations.items()]
        df = inputs[0]
        return (
            df.groupBy(*[F.expr(g) for g in o.group_by]).agg(*aggs) if o.group_by else df.agg(*aggs)
        )


class SortOptions(StageOptions):
    by: Names
    """Columns, each optionally followed by asc or desc, e.g. ["amount desc", id]."""


@register_stage("transform", "sort")
class Sort(Transform):
    """Sort rows."""

    Options = SortOptions

    def run(self, ctx, inputs):
        return inputs[0].orderBy(*[_sort_col(s) for s in self.options.by])


class LimitOptions(StageOptions):
    n: int
    """Number of rows to keep."""


@register_stage("transform", "limit")
class Limit(Transform):
    """Keep only the first n rows."""

    Options = LimitOptions

    def run(self, ctx, inputs):
        return inputs[0].limit(self.options.n)


class RepartitionOptions(StageOptions):
    num_partitions: int | None = None
    """Number of partitions to end up with."""
    columns: list[str] = Field(default_factory=list)
    """Group rows with the same values in these columns into the same partition."""
    coalesce: bool = False
    """
    Reduce to num_partitions without reshuffling the data. Only lowers the count, and
    can't be combined with columns.
    """

    rules = (
        AnyOf("num_partitions", "columns"),
        OnlyWhen("coalesce", when={"num_partitions": GIVEN}),
        OneOf("coalesce", "columns"),
    )


@register_stage("transform", "repartition")
class Repartition(Transform):
    """Change how the data is split into partitions.

    Useful before an expensive step or a write, to balance the work.
    """

    Options = RepartitionOptions

    def run(self, ctx, inputs):
        o: RepartitionOptions = self.options
        df = inputs[0]
        if o.coalesce and o.num_partitions:
            return df.coalesce(o.num_partitions)
        if o.num_partitions and o.columns:
            return df.repartition(o.num_partitions, *o.columns)
        if o.columns:
            return df.repartition(*o.columns)
        return df.repartition(o.num_partitions) if o.num_partitions else df
