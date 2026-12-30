"""SQL blocks a load runs around its write: ``pre_sql`` before, ``post_sql`` after.

For DDL and upkeep that belongs with the write: TRUNCATE or DROP TABLE before it,
CREATE TABLE IF NOT EXISTS, CREATE INDEX or Iceberg's CALL ... procedures after it.
Iceberg loads run their blocks with Spark SQL; database loads on their own connection.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from pydantic import Field

from yamlflow.errors import StageError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from yamlflow.engine.context import PipelineContext

log = logging.getLogger("yamlflow")


def pre_sql(example: str, note: str = "") -> Any:
    """The ``pre_sql`` option; declare it last: ``pre_sql: Names = pre_sql(...)``."""
    return Field(
        default_factory=list,
        json_schema_extra={"x-ui": "sql"},
        description=(
            f"SQL blocks run in order before the write, e.g. {example}. One statement per "
            "block. A failing block stops the load before anything is written." + note
        ),
    )


def post_sql(example: str, note: str = "") -> Any:
    """The ``post_sql`` option: ``post_sql: Names = post_sql(...)``."""
    return Field(
        default_factory=list,
        json_schema_extra={"x-ui": "sql"},
        description=(
            f"SQL blocks run in order after the write, e.g. {example}. One statement per block."
            + note
        ),
    )


class RunsSqlBlocks:
    """Mixin for a Load: its run is pre_sql, then write(), then post_sql.

    The load defines write() (what would otherwise be its run) and run_blocks().
    """

    def write(self, ctx: PipelineContext, df: DataFrame) -> None:
        raise NotImplementedError

    def run_blocks(self, ctx: PipelineContext, blocks: list[str], df: DataFrame) -> None:
        """Run the blocks of one phase, in order; ``df`` is the load's input."""
        raise NotImplementedError

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        self._phase(ctx, "pre_sql", inputs[0])
        self.write(ctx, inputs[0])
        self._phase(ctx, "post_sql", inputs[0])
        return inputs[0]

    def _phase(self, ctx: PipelineContext, when: str, df: DataFrame) -> None:
        blocks = getattr(self.options, when)
        if not blocks:
            return
        for i, sql in enumerate(blocks, 1):
            log.info("  %s %s %d/%d: %s", self.name, when, i, len(blocks), _summary(sql))
        try:
            self.run_blocks(ctx, blocks, df)
        except BlockFailed as exc:
            raise StageError(self.name, f"{when} block {exc.index}: {exc.reason}") from exc.cause


class BlockFailed(Exception):
    def __init__(self, index: int, cause: Exception):
        super().__init__(index)
        self.index, self.cause = index, cause
        java = getattr(cause, "java_exception", None)  # a JDBC error, raised through py4j
        text = java.toString() if java is not None else f"{type(cause).__name__}: {cause}"
        self.reason = text.strip().splitlines()[0]


def each_block(blocks: list[str], execute) -> None:
    """Call ``execute(sql)`` for each block, naming the block that fails."""
    for i, sql in enumerate(blocks, 1):
        try:
            execute(sql)
        except Exception as exc:  # reported by the stage, with the block number
            raise BlockFailed(i, exc) from exc


def spark_execute(spark: Any, stage_name: str, blocks: list[str], df: DataFrame) -> None:
    """Run SQL blocks with Spark SQL; ``__THIS__`` stands for the load's input."""
    view = f"__yamlflow_this_{stage_name}"
    uses_this = any("__THIS__" in b for b in blocks)
    if uses_this:
        df.createOrReplaceTempView(view)
    try:
        each_block([b.replace("__THIS__", view) for b in blocks], spark.sql)
    finally:
        if uses_this:
            spark.catalog.dropTempView(view)


def no_this(blocks: list[str]) -> list[str]:
    """Validator for loads whose blocks run outside Spark, where there is no input."""
    if any("__THIS__" in b for b in blocks):
        raise ValueError(
            "__THIS__ only works in Spark SQL blocks; these run in the database, which "
            "can't see the load's input. Write it first (e.g. to a staging table) instead."
        )
    return blocks


def _summary(sql: str) -> str:
    line = " ".join(sql.split())
    return line if len(line) <= 100 else line[:97] + "..."


def jdbc_execute(
    spark: Any, options: dict[str, str], blocks: list[str], *, transaction: bool = False
) -> None:
    """Run SQL blocks on one JDBC connection, with the driver Spark already has.

    Spark's JDBC source only reads and writes rows, so statements go to the driver
    directly (through the JVM), on a connection that auto-commits each one. With
    ``transaction``, they commit together, or not at all if one fails.
    """
    jvm = spark._jvm
    # How Spark itself loads JDBC drivers, so jars added to the session are found.
    driver = jvm.org.apache.spark.util.Utils.classForName(options["driver"], True, False)
    props = jvm.java.util.Properties()
    for k, v in options.items():
        if k not in ("url", "driver"):
            props.setProperty(k, v)
    conn = driver.newInstance().connect(options["url"], props)
    if conn is None:
        raise StageError("jdbc", f"driver {options['driver']} does not accept this url")
    try:
        if transaction:
            conn.setAutoCommit(False)
        stmt = conn.createStatement()
        try:
            each_block(blocks, stmt.execute)
        except BaseException:
            if transaction:
                conn.rollback()
            raise
        if transaction:
            conn.commit()
    finally:
        conn.close()
