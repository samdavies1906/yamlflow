"""Excel workbooks (.xlsx, .xlsm) for the s3 and local file stages (format: excel).

Spark has no Excel reader, so Spark only moves the bytes: it lists and reads the files
(any Hadoop file system, with the session's S3 settings) and yamlflow parses or builds
the workbook with openpyxl on the driver. A worksheet holds at most 1,048,576 rows, so
the data always fits there.

The parsing and building functions take and return plain Python values, so they are
tested without Spark.
"""

from __future__ import annotations

import io
import json
import re
from collections.abc import Iterable
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from yamlflow.errors import StageError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

MAX_ROWS = 1_048_576  # rows in a worksheet, header included
_CELL = r"[A-Za-z]{1,3}[1-9][0-9]*"
CELL_RANGE = re.compile(rf"^{_CELL}(:{_CELL})?$")
_BAD_SHEET_CHARS = set("[]:*?/\\")


def check_cell_range(v: str | None) -> str | None:
    if v is not None and not CELL_RANGE.match(v):
        raise ValueError(
            f"cell_range {v!r} must be a block such as A1:D100, or a first cell such as B3"
        )
    return v.upper() if v else v


def check_sheet_name(v: str | None) -> str | None:
    if v is None:
        return v
    if not v.strip() or len(v) > 31 or _BAD_SHEET_CHARS & set(v):
        raise ValueError(
            f"sheet {v!r} is not a valid sheet name: use 1 to 31 characters, "
            "none of them [ ] : * ? / or \\"
        )
    return v


# ----------------------------------------------------------------------------- reading
def _bounds(cell_range: str | None) -> dict[str, int | None]:
    if not cell_range:
        return {}
    from openpyxl.utils.cell import range_boundaries

    if ":" in cell_range:
        min_col, min_row, max_col, max_row = range_boundaries(cell_range)
        return {"min_col": min_col, "min_row": min_row, "max_col": max_col, "max_row": max_row}
    min_col, min_row, _, _ = range_boundaries(cell_range)
    return {"min_col": min_col, "min_row": min_row}


def parse_workbook(
    data: bytes,
    *,
    sheet: str | None = None,
    header: bool = True,
    cell_range: str | None = None,
    source: str = "workbook",
) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Column names and rows of one worksheet. Blank rows are skipped, and trailing
    columns that are blank everywhere are dropped. Formulas give the value Excel last
    saved for them."""
    from openpyxl import load_workbook

    try:
        wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    except Exception as exc:  # BadZipFile, InvalidFileException, ...
        raise ValueError(
            f"{source} is not an Excel .xlsx or .xlsm workbook ({exc}); older .xls files "
            "must be saved as .xlsx first"
        ) from None
    try:
        if sheet is None:
            ws = wb.worksheets[0]
        elif sheet in wb.sheetnames:
            ws = wb[sheet]
        else:
            raise ValueError(
                f"{source} has no sheet {sheet!r}; its sheets are {', '.join(wb.sheetnames)}"
            )
        if not hasattr(ws, "iter_rows"):  # a chart sheet
            raise ValueError(f"sheet {ws.title!r} in {source} holds no cells")
        ws.reset_dimensions()  # saved dimensions can be wrong; read every row there is
        rows = [
            r
            for r in ws.iter_rows(values_only=True, **_bounds(cell_range))
            if any(v is not None and v != "" for v in r)
        ]
    finally:
        wb.close()

    width = max(
        (i + 1 for r in rows for i, v in enumerate(r) if v is not None and v != ""), default=0
    )
    rows = [tuple(r[:width]) + (None,) * (width - len(r)) for r in rows]
    if header and rows:
        names = _column_names(rows[0])
        rows = rows[1:]
    else:
        names = [f"_c{i}" for i in range(width)]
    return names, rows


def _column_names(cells: Iterable[Any]) -> list[str]:
    """Header cells as names: blanks become _c<n>, repeats get their position added,
    as Spark does for csv headers."""
    raw = [
        f"_c{i}" if v is None or str(v).strip() == "" else str(v).strip()
        for i, v in enumerate(cells)
    ]
    seen = {n: raw.count(n) for n in raw}
    return [f"{n}{i}" if seen[n] > 1 else n for i, n in enumerate(raw)]


def _kind(v: Any) -> str:
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "bigint"
    if isinstance(v, float | Decimal):
        return "double"
    if isinstance(v, datetime):
        return "date" if v.time() == time() else "timestamp"
    if isinstance(v, date):
        return "date"
    return "string"


def infer_types(columns: list[str], rows: list[tuple[Any, ...]]) -> list[str]:
    """A Spark type for each column, from the cell values: whole numbers bigint, other
    numbers double, TRUE/FALSE boolean, dates (midnight) date, other date-times
    timestamp. Mixed or other cells make the column a string."""
    out = []
    for i in range(len(columns)):
        kinds = {_kind(r[i]) for r in rows if r[i] is not None}
        if kinds <= {"bigint", "double"} and kinds:
            out.append("double" if "double" in kinds else "bigint")
        elif kinds <= {"date", "timestamp"} and kinds:
            out.append("timestamp" if "timestamp" in kinds else "date")
        elif len(kinds) == 1:
            out.append(kinds.pop())
        else:
            out.append("string")
    return out


def _as_string(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, date | time):
        return v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))  # Excel stores 12 as 12.0
    return str(v)


def _coerce(v: Any, kind: str) -> Any:
    if v is None:
        return None
    if kind == "string":
        return _as_string(v)
    if kind == "double":
        return float(v)
    if kind == "date" and isinstance(v, datetime):
        return v.date()
    if kind == "timestamp" and not isinstance(v, datetime):
        return datetime.combine(v, time())
    return v


def combine(
    tables: list[tuple[list[str], list[tuple[Any, ...]], str]],
    source_file_column: str | None,
) -> tuple[list[str], list[str], list[list[Any]]]:
    """Merge (columns, rows, path) of several files by column name, then type the
    columns. A column missing from a file is null in its rows."""
    columns: list[str] = []
    for names, _, _ in tables:
        columns += [n for n in names if n not in columns]
    merged: list[tuple[Any, ...]] = []
    for names, rows, _ in tables:
        pos = [names.index(c) if c in names else None for c in columns]
        merged += [tuple(None if p is None else r[p] for p in pos) for r in rows]
    types = infer_types(columns, merged)
    data = [[_coerce(v, t) for v, t in zip(r, types, strict=True)] for r in merged]
    if source_file_column:
        paths = [path for _, rows, path in tables for _ in rows]
        columns, types = [*columns, source_file_column], [*types, "string"]
        data = [[*r, p] for r, p in zip(data, paths, strict=True)]
    return columns, types, data


def read_excel(
    spark: SparkSession,
    paths: list[str],
    *,
    sheet: str | None,
    header: bool,
    cell_range: str | None,
    source_file_column: str | None,
    stage: str,
) -> DataFrame:
    from pyspark.sql.types import StructField, StructType, _parse_datatype_string

    files = spark.read.format("binaryFile").load(paths).select("path", "content").collect()
    if not files:
        raise StageError(stage, f"no Excel files found at {', '.join(paths)}")
    tables = []
    for f in sorted(files, key=lambda f: f.path):
        try:
            names, rows = parse_workbook(
                bytes(f.content),
                sheet=sheet,
                header=header,
                cell_range=cell_range,
                source=f.path,
            )
        except ValueError as exc:
            raise StageError(stage, str(exc)) from None
        tables.append((names, rows, f.path))
    columns, types, data = combine(tables, source_file_column)
    if source_file_column and source_file_column in columns[:-1]:
        raise StageError(stage, f"source_file_column {source_file_column!r} is already a column")
    schema = StructType(
        [
            StructField(c, _parse_datatype_string(t), True)
            for c, t in zip(columns, types, strict=True)
        ]
    )
    return spark.createDataFrame(data, schema)


# ----------------------------------------------------------------------------- writing
def _cell(v: Any) -> Any:
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

    if v is None or isinstance(v, bool | int | float | Decimal | date | time | timedelta):
        if isinstance(v, datetime) and v.tzinfo is not None:
            return v.replace(tzinfo=None)
        return v
    if isinstance(v, str):
        return ILLEGAL_CHARACTERS_RE.sub("", v)
    if isinstance(v, bytes | bytearray):
        return v.hex()
    if hasattr(v, "asDict"):  # a struct
        v = v.asDict(recursive=True)
    return json.dumps(v, default=str)


def build_workbook(
    columns: list[str], rows: Iterable[Iterable[Any]], *, sheet: str, header: bool
) -> bytes:
    """One worksheet as .xlsx bytes. Arrays, maps and structs are written as JSON text."""
    from openpyxl import Workbook

    wb = Workbook(write_only=True)
    ws = wb.create_sheet(title=sheet)
    count = 0
    if header:
        ws.append(columns)
        count += 1
    for row in rows:
        count += 1
        if count > MAX_ROWS:
            raise ValueError(
                f"a worksheet holds at most {MAX_ROWS:,} rows; filter or split the data, "
                "or write csv or parquet instead"
            )
        ws.append([_cell(v) for v in row])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _rows(df: DataFrame) -> list[tuple[Any, ...]]:
    # collect, not toLocalIterator: the engine counts written rows with an Observation,
    # which toLocalIterator never completes. A sheet's row limit bounds the size.
    rows = df.limit(MAX_ROWS + 1).collect()
    return [tuple(r) for r in rows]


def write_excel(
    spark: SparkSession,
    df: DataFrame,
    target: str,
    file_name: str,
    *,
    mode: str,
    sheet: str,
    header: bool,
    stage: str,
) -> None:
    """Write ``df`` as ``target/file_name``. mode works as for other formats: on the
    folder, and append adds the file next to the ones there."""
    jvm = spark._jvm
    Path = jvm.org.apache.hadoop.fs.Path
    target_path = Path(target)
    fs = target_path.getFileSystem(spark._jsc.hadoopConfiguration())
    if jvm.org.apache.hadoop.fs.ChecksumFileSystem._java_lang_class.isInstance(fs):
        fs = fs.getRawFileSystem()  # local disk: no .crc file next to the workbook
    dest = f"{target}/{file_name}"

    if fs.exists(target_path):
        if mode in ("error", "errorifexists"):
            raise StageError(stage, f"output {target} already exists (mode={mode})")
        if mode == "ignore":
            return
        if mode == "append" and fs.exists(Path(dest)):
            raise StageError(stage, f"{dest} already exists (mode={mode})")

    try:
        data = build_workbook(df.columns, _rows(df), sheet=sheet, header=header)
    except ValueError as exc:
        raise StageError(stage, str(exc)) from None

    if mode == "overwrite" and fs.exists(target_path):
        fs.delete(target_path, True)
    fs.mkdirs(target_path)
    out = fs.create(Path(dest), False)
    try:
        chunk = 1 << 20
        for i in range(0, len(data), chunk):
            out.write(bytearray(data[i : i + chunk]))
    finally:
        out.close()
