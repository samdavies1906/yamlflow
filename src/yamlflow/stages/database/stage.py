"""Read from and write to relational databases through JDBC adapters."""

from __future__ import annotations

import logging
import uuid
from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field, field_validator

from yamlflow.engine.session import conf_value
from yamlflow.errors import StageError
from yamlflow.rules import GIVEN, OneOf, OnlyWhen, RequiredWhen
from yamlflow.stages.base import Extract, Load, Names, StageOptions
from yamlflow.stages.database.adapters import Connection
from yamlflow.stages.registry import register_stage
from yamlflow.stages.sql_blocks import (
    BlockFailed,
    RunsSqlBlocks,
    jdbc_execute,
    no_this,
    post_sql,
    pre_sql,
)

log = logging.getLogger("yamlflow")

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from yamlflow.engine.context import PipelineContext


class _DbOptions(StageOptions):
    connection: Connection
    """Where the database is and how to log in."""
    jdbc_options: dict[str, Any] = Field(default_factory=dict)
    """Extra Spark JDBC options, e.g. {fetchsize: 10000, queryTimeout: 60}."""

    def jdbc(self) -> dict[str, str]:
        extra = {k: conf_value(v) for k, v in self.jdbc_options.items()}
        return {**self.connection.jdbc_options(), **extra}


_BOUNDS = ("lower_bound", "upper_bound", "num_partitions")


class DatabaseReadOptions(_DbOptions):
    table: str | None = None
    """Table to read, e.g. public.customers. Use this or query."""
    query: str | None = Field(default=None, json_schema_extra={"x-ui": "sql"})
    """SQL to run on the database, in its own SQL dialect. Use this or table."""
    partition_column: str | None = None
    """
    Read in parallel by splitting this numeric, date or timestamp column into ranges.
    Needs lower_bound, upper_bound and num_partitions.
    """
    lower_bound: str | int | None = None
    """Start of the first range. Rows below it are still read, in the first range."""
    upper_bound: str | int | None = None
    """End of the last range. Rows above it are still read, in the last range."""
    num_partitions: int | None = None
    """How many ranges to read at once; each one opens its own database connection."""

    rules = (
        OneOf("table", "query", required=True),
        OnlyWhen(_BOUNDS, when={"partition_column": GIVEN}),
        RequiredWhen(_BOUNDS, when={"partition_column": GIVEN}),
    )


@register_stage("extract", "database", "db", "jdbc")
class DatabaseRead(Extract):
    """A table or SQL query from a database.

    Works with Postgres, MySQL/MariaDB, SQL Server, Oracle, Redshift or any database
    with a JDBC driver.
    """

    Options = DatabaseReadOptions

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        o: DatabaseReadOptions = self.options
        opts = o.jdbc()
        if o.table:
            opts["dbtable"] = o.table
        else:
            opts["query"] = o.query  # type: ignore[assignment]
        if o.partition_column:
            opts.update(
                partitionColumn=o.partition_column,
                lowerBound=str(o.lower_bound),
                upperBound=str(o.upper_bound),
                numPartitions=str(o.num_partitions),
            )
        return ctx.spark.read.format("jdbc").options(**opts).load()


class DatabaseWriteOptions(_DbOptions):
    table: str
    """Table to write, e.g. reporting.daily_revenue. Created if it does not exist."""
    mode: Literal["append", "overwrite", "merge", "ignore", "error", "errorifexists"] = "append"
    """
    If the table already exists: append adds the rows, overwrite replaces its contents,
    merge updates the rows that match on merge_keys and inserts the others (an upsert),
    ignore skips the write, error (or errorifexists) fails.
    """
    merge_keys: Names = Field(default_factory=list)
    """
    Columns that identify a row, for mode merge, e.g. [order_id]. A row whose keys
    match an existing row replaces its other columns; any other row is inserted. The
    table must already exist. The rows are first written to a staging table next to
    it, which is dropped afterwards, then merged in one transaction. Postgres needs
    version 15 or later.
    """
    truncate: bool = True
    """
    With mode overwrite: empty the table with TRUNCATE instead of dropping and
    recreating it, so its column types, indexes and grants are kept.
    """
    batch_size: int | None = None
    """Rows sent per insert batch (Spark's default is 1000)."""
    num_partitions: int | None = None
    """Most connections used to write at the same time."""
    pre_sql: Names = pre_sql(
        "TRUNCATE TABLE sales.daily or DROP TABLE IF EXISTS sales.daily",
        " They run in the database, which can't see the load's input: no __THIS__.",
    )
    post_sql: Names = post_sql(
        "CREATE INDEX IF NOT EXISTS daily_day ON sales.daily (day)",
        " They run in the database, which can't see the load's input: no __THIS__.",
    )

    _no_this = field_validator("pre_sql", "post_sql")(classmethod(lambda cls, v: no_this(v)))

    rules = (
        OnlyWhen("truncate", when={"mode": ["overwrite"]}),
        RequiredWhen("merge_keys", when={"mode": ["merge"]}),
        OnlyWhen("merge_keys", when={"mode": ["merge"]}),
    )


@register_stage("load", "database", "db", "jdbc")
class DatabaseWrite(RunsSqlBlocks, Load):
    """Write to a database table.

    Works with Postgres, MySQL/MariaDB, SQL Server, Oracle, Redshift or any database
    with a JDBC driver.
    """

    Options = DatabaseWriteOptions

    def run_blocks(self, ctx: PipelineContext, blocks: list[str], df: DataFrame) -> None:
        jdbc_execute(ctx.spark, self.options.connection.jdbc_options(), blocks)

    def destination(self, ctx: PipelineContext) -> str:
        o: DatabaseWriteOptions = self.options
        c = o.connection
        server = f"{c.host}:{c.impl.port}/{c.database}" if c.host else c.adapter
        keys = f" on {', '.join(o.merge_keys)}" if o.mode == "merge" else ""
        return f"{c.adapter} table {o.table} on {server} (mode {o.mode}{keys})"

    def counts_rows(self) -> bool:
        return self.options.mode != "ignore"

    def write(self, ctx: PipelineContext, df: DataFrame) -> None:
        o: DatabaseWriteOptions = self.options
        if o.mode == "merge":
            self._merge(ctx, df)
            return
        self._save(df, o.table, o.mode)

    def _save(self, df: DataFrame, table: str, mode: str) -> None:
        o: DatabaseWriteOptions = self.options
        opts = {**o.jdbc(), "dbtable": table}
        if mode == "overwrite":
            opts["truncate"] = str(o.truncate).lower()
        if o.batch_size:
            opts["batchsize"] = str(o.batch_size)
        if o.num_partitions:
            opts["numPartitions"] = str(o.num_partitions)
        df.write.format("jdbc").options(**opts).mode(mode).save()

    def _merge(self, ctx: PipelineContext, df: DataFrame) -> None:
        o: DatabaseWriteOptions = self.options
        missing = [k for k in o.merge_keys if k not in df.columns]
        if missing:
            raise StageError(
                self.name,
                f"merge_keys {', '.join(missing)} not in the input; its columns are "
                + ", ".join(df.columns),
            )
        staging = staging_name(o.table)
        adapter = o.connection.impl
        conn = o.connection.jdbc_options()
        log.info("  %s: staging the rows in %s", self.name, staging)
        self._save(df, staging, "overwrite")
        try:
            jdbc_execute(
                ctx.spark,
                conn,
                adapter.merge_sql(o.table, staging, df.columns, o.merge_keys),
                transaction=True,
            )
        except BlockFailed as exc:
            raise StageError(self.name, f"merge into {o.table} failed: {exc.reason}") from None
        finally:
            try:
                jdbc_execute(ctx.spark, conn, [f"DROP TABLE {staging}"])
            except BlockFailed as exc:
                log.warning("%s: could not drop %s: %s", self.name, staging, exc.reason)


def staging_name(table: str) -> str:
    """A fresh staging table in the target's schema, short enough for any database."""
    schema, _, name = table.rpartition(".")
    prefix = f"{schema}." if schema else ""
    return f"{prefix}{name[:40]}_stg_{uuid.uuid4().hex[:8]}"
