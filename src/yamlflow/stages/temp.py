"""Temp tables: how one job hands data to others within a workflow run.

``load: {type: temp, table: x}`` publishes the job's data as a Spark global temp view,
cached by default so reader jobs don't recompute it. ``extract: {type: temp, table: x}``
reads it in another job, which then waits for the writer. Temp tables last only for the
run (one SparkSession); to pass data between separate runs, load to S3 or Iceberg.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field, field_validator

from yamlflow.model.workflow import _check_identifier
from yamlflow.stages.base import Extract, Load, StageOptions
from yamlflow.stages.registry import register_stage


def _global_db(spark) -> str:
    return spark.conf.get("spark.sql.globalTempDatabase", "global_temp")


class TempOptions(StageOptions):
    table: str = Field(json_schema_extra={"x-ref": "temp_table"})
    """The temp table to read, as named by the temp load that writes it."""

    @field_validator("table")
    @classmethod
    def _ident(cls, v: str) -> str:
        return _check_identifier(v, "temp table")


class TempLoadOptions(TempOptions):
    table: str = Field(json_schema_extra={"x-ref": "temp_table"})
    """
    Name for the temp table (letters, digits and underscores). Each temp table is loaded
    by one job only.
    """
    persist: bool = True
    """
    Keep the data in Spark's cache (memory, spilling to disk) so reader jobs don't
    recompute it. Released once every reader job has finished.
    """


@register_stage("load", "temp")
class TempLoad(Load):
    """Publish this job's data as a temp table.

    Jobs in later steps can read it with a temp extract. It lasts for this run only; to
    keep data, write it to files, Iceberg or a database.
    """

    Options = TempLoadOptions

    def destination(self, ctx):
        return f"temp table {self.options.table}" + (" (cached)" if self.options.persist else "")

    def run(self, ctx, inputs):
        df = inputs[0]
        if self.options.persist and not df.is_cached:  # the job may have cached it already
            df = df.cache()
        df.createOrReplaceGlobalTempView(self.options.table)
        ctx.publish_temp(self.options.table, df)
        return df


@register_stage("extract", "temp")
class TempExtract(Extract):
    """A temp table loaded by a job in an earlier step.

    Temp tables pass data between the jobs of one run. They are not kept after it.
    """

    Options = TempOptions

    def run(self, ctx, inputs: Any):
        return ctx.spark.table(f"{_global_db(ctx.spark)}.{self.options.table}")
