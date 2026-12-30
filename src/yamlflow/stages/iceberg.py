"""Read and write Apache Iceberg tables (Glue catalog in production)."""

from __future__ import annotations

import os
import re
from typing import TYPE_CHECKING, Any, Literal

from pydantic import ConfigDict, Field

from yamlflow.engine.session import conf_value
from yamlflow.errors import ConfigError
from yamlflow.rules import GIVEN, OneOf, OnlyWhen, RequiredWhen, RuledModel
from yamlflow.stages.base import Extract, Load, Names, StageOptions
from yamlflow.stages.registry import register_stage
from yamlflow.stages.sql_blocks import RunsSqlBlocks, post_sql, pre_sql, spark_execute

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from yamlflow.engine.context import PipelineContext


ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"


class CatalogConfig(RuledModel):
    """An Iceberg catalog.

    It is registered under the name in the first part of the stage's table. Stages that
    name the same catalog must define it the same way.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    type: Literal["glue", "hadoop", "rest", "jdbc", "hive"] = "glue"
    """
    glue: the AWS Glue Data Catalog. hadoop: tables kept in a folder. rest, jdbc and
    hive: a catalog service at uri.
    """
    warehouse: str | None = None
    """Where table data is stored, e.g. s3://lake/iceberg. Required for glue and hadoop."""
    uri: str | None = None
    """Address of the catalog service. Required for rest, jdbc and hive."""
    glue_endpoint: str | None = None
    """
    A different Glue endpoint, e.g. a local mock. Leave empty for AWS (or
    $AWS_ENDPOINT_URL when it is set).
    """
    s3_endpoint: str | None = None
    """
    A different S3 endpoint for table files, e.g. a local mock. Leave empty for AWS (or
    $AWS_ENDPOINT_URL when it is set).
    """
    properties: dict[str, Any] = Field(default_factory=dict)
    """Any other catalog setting, passed to Spark as spark.sql.catalog.<name>.<key>."""

    rules = (
        OnlyWhen(("glue_endpoint", "s3_endpoint"), when={"type": ["glue"]}),
        RequiredWhen("warehouse", when={"type": ["glue", "hadoop"]}),
        RequiredWhen("uri", when={"type": ["rest", "jdbc", "hive"]}),
        OnlyWhen("uri", when={"type": ["rest", "jdbc", "hive"]}),
    )


def catalog_conf(name: str, cat: CatalogConfig) -> dict[str, str]:
    """Spark settings that register one Iceberg catalog."""
    p = f"spark.sql.catalog.{name}"
    conf: dict[str, str] = {p: "org.apache.iceberg.spark.SparkCatalog"}
    if cat.type == "glue":
        conf[f"{p}.catalog-impl"] = "org.apache.iceberg.aws.glue.GlueCatalog"
        conf[f"{p}.io-impl"] = "org.apache.iceberg.aws.s3.S3FileIO"
        env_endpoint = os.environ.get("AWS_ENDPOINT_URL")
        glue_ep = cat.glue_endpoint or env_endpoint
        s3_ep = cat.s3_endpoint or env_endpoint
        if glue_ep:
            conf[f"{p}.glue.endpoint"] = glue_ep
        if s3_ep:
            conf[f"{p}.s3.endpoint"] = s3_ep
            conf[f"{p}.s3.path-style-access"] = "true"
        if region := os.environ.get("AWS_REGION"):
            conf[f"{p}.client.region"] = region
    else:
        conf[f"{p}.type"] = cat.type
        if cat.type == "jdbc":
            conf[f"{p}.catalog-impl"] = "org.apache.iceberg.jdbc.JdbcCatalog"
            conf.pop(f"{p}.type")
    if cat.warehouse:
        warehouse = cat.warehouse
        if cat.type == "glue":  # Iceberg's S3FileIO expects s3:// URIs
            warehouse = warehouse.replace("s3a://", "s3://", 1)
        conf[f"{p}.warehouse"] = warehouse
    if cat.uri:
        conf[f"{p}.uri"] = cat.uri
    conf.update({f"{p}.{k}": conf_value(v) for k, v in cat.properties.items()})
    return conf


def _check_table(table: str) -> None:
    if len(table.split(".")) < 3:
        raise ConfigError(
            f"iceberg table {table!r} must be fully qualified as <catalog>.<namespace>.<table>"
        )


class _IcebergOptions(StageOptions):
    table: str
    """Full table name as catalog.namespace.table, e.g. glue.analytics.orders."""
    catalog: CatalogConfig | None = None
    """
    Defines the catalog named by the first part of table (glue in
    glue.analytics.orders). Leave empty if the catalog is configured when the job is
    submitted.
    """


class _IcebergStage:
    """Shared by the iceberg extract and load."""

    @classmethod
    def prepare_options(cls, raw, workflow):
        if isinstance(raw.get("table"), str):
            _check_table(raw["table"])
        return raw

    def session_conf(self) -> dict[str, str]:
        conf = {"spark.sql.extensions": ICEBERG_EXTENSIONS}
        if self.options.catalog is not None:
            conf.update(catalog_conf(self.options.table.split(".")[0], self.options.catalog))
        return conf


_TRANSFORM = re.compile(r"^\s*(\w+)\s*\(\s*(?:(\d+)\s*,\s*)?([\w.`]+)\s*\)\s*$")


def partition_transform(spec: str):
    """``order_date`` | ``days(ts)`` | ``months(ts)`` | ``years(ts)`` | ``hours(ts)`` |
    ``bucket(16, id)`` -> a Column usable in ``DataFrameWriterV2.partitionedBy``."""
    from pyspark.sql import functions as F
    from pyspark.sql.functions import partitioning as P

    m = _TRANSFORM.match(spec)
    if not m:
        return F.col(spec.strip())
    fn, n, col = m.group(1).lower(), m.group(2), m.group(3)
    if fn == "bucket":
        if n is None:
            raise ConfigError(f"bucket transform needs a bucket count: {spec!r}")
        return P.bucket(int(n), F.col(col))
    simple = {"years": P.years, "months": P.months, "days": P.days, "hours": P.hours}
    if fn not in simple:
        raise ConfigError(
            f"unsupported partition transform {spec!r}; use years/months/days/hours/bucket"
        )
    return simple[fn](F.col(col))


class IcebergReadOptions(_IcebergOptions):
    snapshot_id: int | None = None
    """Read the table as of this snapshot."""
    as_of_timestamp: int | None = None
    """Read the table as it was at this time, in milliseconds since 1970-01-01 UTC."""
    branch: str | None = None
    """Read this branch instead of main."""
    tag: str | None = None
    """Read the snapshot this tag points to."""
    start_snapshot_id: int | None = None
    """Incremental read: only the rows appended after this snapshot."""
    end_snapshot_id: int | None = None
    """Last snapshot of an incremental read. Leave empty to read up to the latest one."""
    filter: str | None = None
    """
    SQL condition applied while reading, so Iceberg can skip whole files, e.g.
    order_date >= '2024-01-01'.
    """
    columns: list[str] | None = None
    """Read only these columns. Leave empty for all."""

    rules = (
        # One way to pick what to read: a point in time, a ref, or an incremental range.
        OneOf(
            "snapshot_id",
            "as_of_timestamp",
            "branch",
            "tag",
            ("start_snapshot_id", "end_snapshot_id"),
        ),
        RequiredWhen("start_snapshot_id", when={"end_snapshot_id": GIVEN}),
    )


@register_stage("extract", "iceberg")
class IcebergRead(_IcebergStage, Extract):
    """An Iceberg table.

    Reads the current data, or an earlier version (a snapshot, a time, a branch or a
    tag), or only the rows appended between two snapshots.
    """

    Options = IcebergReadOptions

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        o: IcebergReadOptions = self.options
        reader = ctx.spark.read.format("iceberg")
        for key, val in {
            "snapshot-id": o.snapshot_id,
            "as-of-timestamp": o.as_of_timestamp,
            "branch": o.branch,
            "tag": o.tag,
            "start-snapshot-id": o.start_snapshot_id,
            "end-snapshot-id": o.end_snapshot_id,
        }.items():
            if val is not None:
                reader = reader.option(key, str(val))
        df = reader.load(o.table)
        if o.filter:
            df = df.where(o.filter)
        if o.columns:
            df = df.select(*o.columns)
        return df


_MERGE = ("merge_keys", "merge_update_condition", "merge_delete_condition")


class IcebergWriteOptions(_IcebergOptions):
    mode: Literal[
        "append", "overwrite", "overwrite_partitions", "merge", "create", "create_or_replace"
    ] = "append"
    """
    append adds rows. overwrite replaces every row. overwrite_partitions replaces only
    the partitions the new data falls in. merge updates rows that match on merge_keys
    and inserts the rest. create makes a new table (fails if it exists).
    create_or_replace replaces the table's definition and data.
    """
    merge_keys: Names = Field(default_factory=list)
    """Columns that identify a row when merging, e.g. [order_id]."""
    merge_update_condition: str | None = None
    """
    Update a matching row only when this holds. s is the new data and t the table, e.g.
    s.updated_at > t.updated_at.
    """
    merge_delete_condition: str | None = None
    """Delete matching rows when this holds, e.g. s.is_deleted = true."""
    partition_by: Names = Field(default_factory=list)
    """
    How a new table is partitioned: columns, or days(col), months(col), years(col),
    hours(col), bucket(16, col). Only used when the table is created.
    """
    table_properties: dict[str, Any] = Field(default_factory=dict)
    """Iceberg table properties set when the table is created, e.g. {format-version: 2}."""
    location: str | None = None
    """Where to store a new table's files. Leave empty for the catalog's warehouse."""
    pre_sql: Names = pre_sql(
        "DELETE FROM glue.sales.daily WHERE day IN (SELECT DISTINCT day FROM __THIS__)",
        " __THIS__ is the load's input.",
    )
    post_sql: Names = post_sql(
        "CALL glue.system.expire_snapshots(table => 'sales.daily', retain_last => 10)",
        " __THIS__ is the load's input.",
    )

    rules = (
        RequiredWhen("merge_keys", when={"mode": ["merge"]}),
        OnlyWhen(_MERGE, when={"mode": ["merge"]}),
    )


@register_stage("load", "iceberg")
class IcebergWrite(RunsSqlBlocks, _IcebergStage, Load):
    """Write to an Iceberg table.

    Append, overwrite, or merge (update matching rows and insert new ones). The table is
    created on the first write.
    """

    Options = IcebergWriteOptions

    def run_blocks(self, ctx: PipelineContext, blocks: list[str], df: DataFrame) -> None:
        spark_execute(ctx.spark, self.name, blocks, df)  # DDL runs at once, no action needed

    def destination(self, ctx: PipelineContext) -> str:
        o: IcebergWriteOptions = self.options
        keys = f" on {', '.join(o.merge_keys)}" if o.mode == "merge" else ""
        return f"iceberg table {o.table} (mode {o.mode}{keys})"

    def _ensure_namespace(self, ctx: PipelineContext) -> None:
        namespace = self.options.table.rsplit(".", 1)[0]
        ctx.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    def _create(self, df: DataFrame, *, replace: bool) -> None:
        o: IcebergWriteOptions = self.options
        w = df.writeTo(o.table).using("iceberg")
        if o.partition_by:
            w = w.partitionedBy(*[partition_transform(p) for p in o.partition_by])
        for k, v in o.table_properties.items():
            w = w.tableProperty(k, conf_value(v))
        if o.location:
            w = w.tableProperty("location", o.location)
        if replace:
            w.createOrReplace()
        else:
            w.create()

    def _merge(self, ctx: PipelineContext, df: DataFrame) -> None:
        o: IcebergWriteOptions = self.options
        view = f"__yamlflow_merge_{self.name}"
        df.createOrReplaceTempView(view)
        on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in o.merge_keys)
        clauses = []
        if o.merge_delete_condition:
            clauses.append(f"WHEN MATCHED AND ({o.merge_delete_condition}) THEN DELETE")
        update_cond = f" AND ({o.merge_update_condition})" if o.merge_update_condition else ""
        clauses.append(f"WHEN MATCHED{update_cond} THEN UPDATE SET *")
        clauses.append("WHEN NOT MATCHED THEN INSERT *")
        try:
            ctx.spark.sql(f"MERGE INTO {o.table} t USING {view} s ON {on} " + " ".join(clauses))
        finally:
            ctx.spark.catalog.dropTempView(view)

    def write(self, ctx: PipelineContext, df: DataFrame) -> None:
        o: IcebergWriteOptions = self.options
        self._ensure_namespace(ctx)
        exists = ctx.spark.catalog.tableExists(o.table)

        if o.mode == "create":
            self._create(df, replace=False)
        elif o.mode == "create_or_replace":
            self._create(df, replace=True)
        elif not exists:
            # append / overwrite / overwrite_partitions / merge on a new table == create.
            self._create(df, replace=False)
        elif o.mode == "append":
            df.writeTo(o.table).append()
        elif o.mode == "overwrite":
            from pyspark.sql import functions as F

            df.writeTo(o.table).overwrite(F.lit(True))
        elif o.mode == "overwrite_partitions":
            df.writeTo(o.table).overwritePartitions()
        elif o.mode == "merge":
            self._merge(ctx, df)
