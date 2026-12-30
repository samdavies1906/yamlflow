"""Read and write files: on S3 (type: s3) or on this machine (type: local).

Both types share their options and code; they differ only in which paths they take.
s3 takes URIs (s3://, s3a://, or another Hadoop file system such as hdfs://), local
takes paths on the machine running Spark, so a file meant for S3 can never be written
to a local disk by mistake, or the other way round.
"""

from __future__ import annotations

import logging
import os
import re
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import Field, field_validator, model_validator

from yamlflow.engine.session import conf_value
from yamlflow.errors import StageError
from yamlflow.rules import OneOf, OnlyWhen, RequiredWhen
from yamlflow.stages import excel
from yamlflow.stages.base import Extract, Load, Names, StageOptions
from yamlflow.stages.registry import register_stage

log = logging.getLogger("yamlflow")

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from yamlflow.engine.context import PipelineContext

FileFormat = Literal["csv", "json", "parquet", "orc", "avro", "text", "excel"]
# Formats Spark reads and writes itself; excel is handled by yamlflow (stages/excel.py).
SPARK_FORMATS = ["csv", "json", "parquet", "orc", "avro", "text"]

# Sensible per-format defaults; anything in `spark_options:` overrides them.
_READ_DEFAULTS: dict[str, dict[str, Any]] = {
    "csv": {"header": True, "inferSchema": True},
    "json": {"multiLine": False},
}
_WRITE_DEFAULTS: dict[str, dict[str, Any]] = {"csv": {"header": True}}


def render(template: str, *, ts: datetime, stage: str, workflow: str, index: int | None = None):
    """Fill output placeholders.

    ``{ts}`` / ``{ts:%Y%m%d_%H%M%S}``  run timestamp (UTC), any strftime format
    ``{date}``                          run date, YYYY-MM-DD
    ``{index}`` / ``{index:03d}``       file number within its directory (file_name only)
    ``{stage}``, ``{workflow}``         names
    Use ``{{`` / ``}}`` for literal braces.
    """
    values: dict[str, Any] = {
        "ts": ts,
        "date": ts.date().isoformat(),
        "stage": stage,
        "workflow": workflow,
    }
    if index is not None:
        values["index"] = index
    try:
        return template.format(**values)
    except KeyError as exc:
        allowed = ", ".join(sorted(values))
        raise ValueError(
            f"unknown placeholder {{{exc.args[0]}}} in {template!r}; use {allowed}"
        ) from None
    except (IndexError, ValueError) as exc:
        raise ValueError(f"bad placeholder in {template!r}: {exc}") from exc


def _check_template(v: str, *, with_index: bool) -> str:
    render(v, ts=datetime.now(UTC), stage="s", workflow="w", index=0 if with_index else None)
    return v


def to_s3a(path: str) -> str:
    """Spark talks to S3 through S3A; accept s3:// paths for convenience."""
    for scheme in ("s3://", "s3n://"):
        if path.startswith(scheme):
            return "s3a://" + path[len(scheme) :]
    return path


_URI = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")


def to_local(path: str) -> str:
    """A machine path as a file: URI. Relative paths are from the current directory (the
    project root in Docker); ~ is the home directory. The explicit scheme stops Spark
    resolving the path against its default file system (HDFS or S3 on a cluster)."""
    if path.startswith("file:"):
        return path
    return "file://" + os.path.abspath(os.path.expanduser(path))


def _check_s3_path(path: str) -> str:
    if not _URI.match(path) or path.startswith("file:"):
        raise ValueError(
            f"{path!r} is not an s3:// path; use type: local for files on this machine"
        )
    return path


def _check_local_path(path: str) -> str:
    if _URI.match(path) and not path.startswith("file:"):
        raise ValueError(
            f"{path!r} is a URI, not a path on this machine; use type: s3 for s3:// paths"
        )
    return path


def _opts(options: dict[str, Any]) -> dict[str, str]:
    return {k: conf_value(v) for k, v in options.items()}


class FileReadOptions(StageOptions):
    """Options of an s3 extract."""

    check_path: ClassVar = staticmethod(_check_s3_path)

    format: FileFormat
    """
    File format. excel reads .xlsx and .xlsm workbooks (not the older .xls); they are
    read on the driver, so it suits spreadsheets rather than large data sets.
    """
    path: str | list[str]
    """
    A path or a list of paths. Folders and wildcards work, e.g. s3://bucket/raw/orders/
    or s3://bucket/raw/*.csv.
    """
    spark_options: dict[str, Any] = Field(default_factory=dict)
    """
    Spark reader options, e.g. {delimiter: '|', multiLine: true}. csv files default to
    header: true and inferSchema: true, so columns get their types from the data; set a
    type exactly with a cast transform. Not used for excel.
    """
    source_file_column: str | None = None
    """Add a column with this name that holds each row's source file path."""
    sheet: str | None = None
    """
    Excel only: the name of the sheet to read, e.g. Orders. The first sheet is read if
    this is not set.
    """
    header: bool = True
    """
    Excel only: whether the first row holds the column names. If not, the columns are
    named _c0, _c1 and so on.
    """
    cell_range: str | None = None
    """
    Excel only: the cells to read, e.g. B3:F200 for that block, or B3 to read from that
    cell to the end of the data. The whole sheet is read if this is not set. Blank rows
    are skipped either way. Columns get their types from the cells: whole numbers,
    decimals, TRUE/FALSE, dates and date-times; a column with mixed cells is text.
    Formulas give the value Excel last saved for them.
    """

    rules = (
        OnlyWhen(("sheet", "header", "cell_range"), when={"format": ["excel"]}),
        OnlyWhen(("spark_options",), when={"format": SPARK_FORMATS}),
    )

    @field_validator("sheet")
    @classmethod
    def _sheet_name(cls, v: str | None) -> str | None:
        return excel.check_sheet_name(v)

    @field_validator("cell_range")
    @classmethod
    def _cells(cls, v: str | None) -> str | None:
        return excel.check_cell_range(v)

    @field_validator("path")
    @classmethod
    def _paths(cls, v: str | list[str]) -> str | list[str]:
        for p in [v] if isinstance(v, str) else v:
            cls.check_path(p)
        return v


class LocalReadOptions(FileReadOptions):
    """Options of a local extract."""

    check_path: ClassVar = staticmethod(_check_local_path)

    path: str | list[str]
    """
    A path or a list of paths on this machine. Folders and wildcards work, e.g.
    data/orders/ or ~/exports/*.csv. Relative paths start from the current directory:
    the project folder when run in Docker.
    """


@register_stage("extract", "s3")
class FileRead(Extract):
    """Files from S3.

    Reads csv, json, parquet, orc, avro, text or Excel from s3:// or s3a:// paths, or
    another Hadoop file system such as hdfs://. For files on this machine use local.
    """

    Options = FileReadOptions
    resolve = staticmethod(to_s3a)

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        o: FileReadOptions = self.options
        paths = [o.path] if isinstance(o.path, str) else o.path
        if o.format == "excel":
            return excel.read_excel(
                ctx.spark,
                [self.resolve(p) for p in paths],
                sheet=o.sheet,
                header=o.header,
                cell_range=o.cell_range,
                source_file_column=o.source_file_column,
                stage=self.name,
            )
        reader = ctx.spark.read.format(o.format).options(
            **_opts({**_READ_DEFAULTS.get(o.format, {}), **o.spark_options})
        )
        df = reader.load([self.resolve(p) for p in paths])
        if o.source_file_column:
            from pyspark.sql import functions as F

            df = df.withColumn(o.source_file_column, F.col("_metadata.file_path"))
        return df


class FileWriteOptions(StageOptions):
    """Options of an s3 load."""

    check_path: ClassVar = staticmethod(_check_s3_path)

    format: FileFormat
    """
    File format. excel writes one .xlsx workbook, built on the driver, so it suits
    reports and exports of up to about a million rows. It needs file_name.
    """
    path: str
    """
    Folder to write to. It may contain {ts:<strftime>} (run time, UTC), {date}, {stage}
    or {workflow}, e.g. s3://bucket/exports/{ts:%Y/%m/%d}/.
    """
    mode: Literal["overwrite", "append", "ignore", "error", "errorifexists"] = "error"
    """
    If the folder already has data: error fails, overwrite replaces it, append adds
    files next to it, ignore skips the write.
    """
    partition_by: Names = Field(default_factory=list)
    """Write a sub-folder for each value of these columns (col=value/)."""
    spark_options: dict[str, Any] = Field(default_factory=dict)
    """Spark writer options, e.g. {compression: gzip}. Not used for excel."""
    coalesce: int | None = None
    """
    Write at most this many files, without reshuffling the data. Use this or
    repartition.
    """
    repartition: int | None = None
    """
    Write exactly this many files (in each partition folder), reshuffling the data to do
    so. Use this or coalesce.
    """
    file_name: str | None = None
    """
    Name the files yourself. A plain name, e.g. orders_{ts:%Y%m%d}.csv, writes one file
    per folder. Add {index}, e.g. orders_{index:03d}.parquet, to allow several. Same
    placeholders as path. For excel, give one name, e.g. orders_{date}.xlsx.
    """
    sheet: str = "Sheet1"
    """Excel only: the name of the sheet the data goes in."""
    header: bool = True
    """Excel only: whether to write the column names as the first row."""

    rules = (
        OneOf("coalesce", "repartition"),
        OnlyWhen(
            ("spark_options", "partition_by", "coalesce", "repartition"),
            when={"format": SPARK_FORMATS},
        ),
        OnlyWhen(("sheet", "header"), when={"format": ["excel"]}),
        RequiredWhen(("file_name",), when={"format": ["excel"]}),
    )

    @field_validator("sheet")
    @classmethod
    def _sheet_name(cls, v: str) -> str:
        return excel.check_sheet_name(v)

    @model_validator(mode="after")
    def _one_excel_file(self):
        if self.format == "excel" and self.file_name and not self.single_file:
            raise ValueError("an excel load writes one file, so file_name cannot use {index}")
        return self

    @field_validator("path")
    @classmethod
    def _path_template(cls, v: str) -> str:
        return cls.check_path(_check_template(v, with_index=False))

    @field_validator("file_name")
    @classmethod
    def _name_template(cls, v: str | None) -> str | None:
        if v is not None:
            if not v.strip():
                raise ValueError("file_name must not be empty")
            sample = render(v, ts=datetime.now(UTC), stage="s", workflow="w", index=0)
            if "/" in sample:
                raise ValueError("file_name must render to a bare file name; put folders in `path`")
        return v

    @property
    def single_file(self) -> bool:
        return self.file_name is not None and "{index" not in self.file_name


class LocalWriteOptions(FileWriteOptions):
    """Options of a local load."""

    check_path: ClassVar = staticmethod(_check_local_path)

    path: str
    """
    Folder on this machine to write to, e.g. out/orders/. It may contain {ts:<strftime>}
    (run time, UTC), {date}, {stage} or {workflow}, e.g. out/{ts:%Y%m%d}/. Relative paths
    start from the current directory: the project folder when run in Docker.
    """


@register_stage("load", "s3")
class FileWrite(Load):
    """Write files to S3.

    Writes csv, json, parquet, orc, avro, text or Excel to s3:// (or another Hadoop file
    system), and can give the files names of your choosing instead of Spark's
    part-00000-<uuid> names. For files on this machine use local.
    """

    Options = FileWriteOptions
    resolve = staticmethod(to_s3a)

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        o: FileWriteOptions = self.options
        df = inputs[0]
        out = df
        if o.repartition:
            out = out.repartition(o.repartition)
        elif o.coalesce:
            out = out.coalesce(o.coalesce)
        elif o.single_file:
            # One file per output directory: one task overall, or one per partition value.
            out = out.repartition(*o.partition_by) if o.partition_by else out.coalesce(1)

        names = self._names(ctx)
        target = self.resolve(render(o.path, **names)).rstrip("/")
        if o.format == "excel":
            excel.write_excel(
                ctx.spark,
                df,
                target,
                render(o.file_name, **names),
                mode=o.mode,
                sheet=o.sheet,
                header=o.header,
                stage=self.name,
            )
        elif o.file_name is None:
            self._write(out, target, o.mode)
        else:
            rename_outputs(
                ctx.spark,
                self,
                out,
                target,
                name_for=lambda i: render(o.file_name, index=i, **names),
            )
        return df

    def _names(self, ctx: PipelineContext) -> dict[str, Any]:
        return {"ts": ctx.run_ts, "stage": self.name, "workflow": ctx.workflow.name}

    def destination(self, ctx: PipelineContext) -> str:
        o: FileWriteOptions = self.options
        names = self._names(ctx)
        where = render(o.path, **names).rstrip("/") + "/"
        if o.file_name:
            # {index} differs per file, so it stays a pattern.
            where += render(o.file_name, **names) if o.single_file else o.file_name
        parts = f", partitioned by {', '.join(o.partition_by)}" if o.partition_by else ""
        return f"{o.format} {where} (mode {o.mode}{parts})"

    def counts_rows(self) -> bool:
        return self.options.mode != "ignore"  # ignore may write nothing

    def _write(self, df: DataFrame, path: str, mode: str) -> None:
        o: FileWriteOptions = self.options
        writer = (
            df.write.format(o.format)
            .mode(mode)
            .options(**_opts({**_WRITE_DEFAULTS.get(o.format, {}), **o.spark_options}))
        )
        if o.partition_by:
            writer = writer.partitionBy(*o.partition_by)
        writer.save(path)


def _is_data_file(name: str) -> bool:
    return not (name.startswith("_") or name.startswith("."))


def rename_outputs(spark, stage: FileWrite, df: DataFrame, target: str, name_for) -> None:
    """Write to a staging dir next to ``target``, then move files in under chosen names.

    Uses the Hadoop FileSystem API so it works for s3a://, file:// and hdfs://.
    On S3 a rename is a copy + delete, so this suits curated/export outputs rather
    than very large datasets.
    """
    o: FileWriteOptions = stage.options
    jvm = spark._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    conf = spark._jsc.hadoopConfiguration()
    target_path = Path(target)
    fs = target_path.getFileSystem(conf)

    if fs.exists(target_path):
        if o.mode in ("error", "errorifexists"):
            raise StageError(stage.name, f"output {target} already exists (mode={o.mode})")
        if o.mode == "ignore":
            return

    staging = f"{target}_yamlflow_staging_{uuid.uuid4().hex[:12]}"
    staging_path = Path(staging)
    try:
        stage._write(df, staging, "overwrite")

        # Group data files by their directory relative to staging (partition dirs).
        groups: dict[str, list[str]] = {}
        root = fs.makeQualified(staging_path).toString().rstrip("/")
        it = fs.listFiles(staging_path, True)
        while it.hasNext():
            p = it.next().getPath()
            if not _is_data_file(p.getName()):
                continue
            full = p.toString()
            rel_dir = full[len(root) : -len(p.getName())].strip("/")
            groups.setdefault(rel_dir, []).append(full)

        moves: list[tuple[str, str]] = []
        for rel_dir, files in sorted(groups.items()):
            if o.single_file and len(files) > 1:
                raise StageError(
                    stage.name,
                    f"file_name {o.file_name!r} names a single file but Spark produced "
                    f"{len(files)} in {rel_dir or '.'}; add {{index}} to the name or set coalesce",
                )
            dest_dir = f"{target}/{rel_dir}" if rel_dir else target
            for i, src in enumerate(sorted(files)):
                moves.append((src, f"{dest_dir}/{name_for(i)}"))

        if o.mode == "overwrite" and fs.exists(target_path):
            fs.delete(target_path, True)
        for _, dest in moves:
            if fs.exists(Path(dest)):
                raise StageError(stage.name, f"{dest} already exists (mode={o.mode})")
        for src, dest in moves:
            dest_path = Path(dest)
            fs.mkdirs(dest_path.getParent())
            if not fs.rename(Path(src), dest_path):
                raise StageError(stage.name, f"could not rename {src} -> {dest}")
    finally:
        if fs.exists(staging_path):
            fs.delete(staging_path, True)


# --------------------------------------------------------------------------- local files
def _warn_if_cluster(ctx: PipelineContext, stage: str) -> None:
    master = ctx.spark.sparkContext.master
    if not master.startswith("local"):
        log.warning(
            "%s: local files on a %s cluster are read from or written to each executor's "
            "own disk; local is meant for local runs and tests",
            stage,
            master,
        )


class _Local:
    """What the local types add to s3: paths on this machine, and a cluster warning."""

    resolve = staticmethod(to_local)

    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        _warn_if_cluster(ctx, self.name)
        return super().run(ctx, inputs)


@register_stage("extract", "local", "file")
class LocalRead(_Local, FileRead):
    """Files on this machine.

    For local runs and tests: reads csv, json, parquet, orc, avro, text or Excel from a folder
    or file on the machine running Spark, with the same options as s3. In Docker, that
    is the project folder.
    """

    Options = LocalReadOptions


@register_stage("load", "local", "file")
class LocalWrite(_Local, FileWrite):
    """Write files on this machine.

    For local runs and tests: writes csv, json, parquet, orc, avro, text or Excel to a folder on
    the machine running Spark, with the same options as s3, file names and timestamped
    folders included. In Docker, that is the project folder.
    """

    Options = LocalWriteOptions
