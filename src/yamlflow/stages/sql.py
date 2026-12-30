"""SQL stages: a query as an extract, and a query over earlier stages as a transform."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pydantic import Field

from yamlflow.errors import StageError
from yamlflow.stages.base import Extract, StageOptions, Transform
from yamlflow.stages.registry import register_stage

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from yamlflow.engine.context import PipelineContext


class SqlOptions(StageOptions):
    query: str = Field(
        json_schema_extra={"x-ui": "sql"}, examples=["SELECT * FROM __THIS__ WHERE amount > 0"]
    )
    """
    Spark SQL. __THIS__ is the stage's input, and earlier stages of this job are views
    under their names.
    """


class SqlExtractOptions(StageOptions):
    query: str = Field(
        json_schema_extra={"x-ui": "sql"}, examples=["SELECT * FROM glue.analytics.orders"]
    )
    """
    Spark SQL over tables the session knows, e.g. Iceberg tables, or VALUES / range().
    Earlier extracts of this job are views under their names. There is no __THIS__: an
    extract has no input.
    """


def run_sql(ctx: PipelineContext, stage_name: str, query: str, this: DataFrame | None):
    """Run ``query``; ``__THIS__`` stands for the stage's input DataFrame."""
    if "__THIS__" not in query:
        return ctx.spark.sql(query)
    if this is None:
        raise StageError(stage_name, "query uses __THIS__ but the stage has no input")
    view = f"__yamlflow_this_{stage_name}"
    this.createOrReplaceTempView(view)
    return ctx.spark.sql(query.replace("__THIS__", view))


@register_stage("extract", "sql")
class SqlExtract(Extract):
    """A Spark SQL query as a source.

    Read tables the Spark session knows (for example Iceberg tables such as
    glue.analytics.orders) or make data with VALUES or range(). Earlier extracts of this
    job are views under their names.
    """

    Options = SqlExtractOptions

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        return run_sql(ctx, self.name, self.options.query, None)


@register_stage("transform", "sql")
class Sql(Transform):
    """A Spark SQL query over earlier stages.

    Each earlier stage of this job is a view under its own name, and __THIS__ is this
    stage's input. To use another job's data, read its temp table with a temp extract
    first.
    """

    Options = SqlOptions
    min_inputs = 0
    max_inputs = None

    takes_previous = True  # so __THIS__ works without `input:`

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        return run_sql(ctx, self.name, self.options.query, inputs[0] if inputs else None)
