"""Excel files (format: excel): parsing and config checks without Spark, then round trips
on a real local SparkSession."""

import io
from datetime import date, datetime

import pytest
from openpyxl import Workbook, load_workbook

from yamlflow import start_workflow, validate_workflow
from yamlflow.errors import ConfigError
from yamlflow.stages.excel import build_workbook, combine, parse_workbook


def _xlsx(sheets: dict[str, list[list]]) -> bytes:
    wb = Workbook()
    wb.remove(wb.active)
    for title, rows in sheets.items():
        ws = wb.create_sheet(title)
        for r in rows:
            ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


ORDERS = [
    ["id", "amount", "paid", "ordered", "note"],
    [1, 9.5, True, datetime(2024, 7, 3), "a"],
    [],  # blank rows are skipped
    [2, 12, False, datetime(2024, 7, 4), 7],
]


# ------------------------------------------------------------------- parsing (no Spark)
def test_parse_types_and_skips_blank_rows():
    names, rows = parse_workbook(_xlsx({"Orders": ORDERS}))
    assert names == ["id", "amount", "paid", "ordered", "note"]
    cols, types, data = combine([(names, rows, "f.xlsx")], None)
    assert types == ["bigint", "double", "boolean", "date", "string"]
    assert data == [
        [1, 9.5, True, date(2024, 7, 3), "a"],
        [2, 12.0, False, date(2024, 7, 4), "7"],
    ]


def test_parse_sheet_and_cell_range():
    data = _xlsx(
        {
            "Cover": [["report"]],
            "Data": [["title row"], [], [None, "x", "y", "ignored"], [None, 1, 2, "z"]],
        }
    )
    names, rows = parse_workbook(data, sheet="Data", cell_range="B3:C4")
    assert (names, rows) == (["x", "y"], [(1, 2)])
    names, rows = parse_workbook(data, sheet="Data", cell_range="B3")
    assert names == ["x", "y", "ignored"]
    names, rows = parse_workbook(data, sheet="Data", cell_range="B3", header=False)
    assert names == ["_c0", "_c1", "_c2"] and len(rows) == 2


def test_parse_header_blanks_and_repeats():
    names, _ = parse_workbook(_xlsx({"S": [["a", None, "a", "b"], [1, 2, 3, 4]]}))
    assert names == ["a0", "_c1", "a2", "b"]


@pytest.mark.parametrize(
    ("data", "kwargs", "match"),
    [
        (b"id,name\n1,x\n", {}, "not an Excel .xlsx or .xlsm workbook"),
        (_xlsx({"A": [[1]], "B": [[2]]}), {"sheet": "C"}, "no sheet 'C'; its sheets are A, B"),
    ],
    ids=["not-a-workbook", "missing-sheet"],
)
def test_parse_errors_are_clear(data, kwargs, match):
    with pytest.raises(ValueError, match=match):
        parse_workbook(data, source="in.xlsx", **kwargs)


def test_combine_merges_files_by_column_name():
    cols, types, data = combine(
        [(["id", "a"], [(1, "x")], "one.xlsx"), (["id", "b"], [(2.5, True)], "two.xlsx")],
        "source",
    )
    assert cols == ["id", "a", "b", "source"]
    assert types == ["double", "string", "boolean", "string"]
    assert data == [[1.0, "x", None, "one.xlsx"], [2.5, None, True, "two.xlsx"]]


def test_build_workbook_writes_values_and_json_for_nested():
    data = build_workbook(
        ["id", "tags", "when"],
        [(1, ["a", "b"], datetime(2024, 1, 2, 3, 4)), (2, None, None)],
        sheet="Out",
        header=True,
    )
    ws = load_workbook(io.BytesIO(data))["Out"]
    assert list(ws.iter_rows(values_only=True)) == [
        ("id", "tags", "when"),
        (1, '["a", "b"]', datetime(2024, 1, 2, 3, 4)),
        (2, None, None),
    ]


# ---------------------------------------------------------------- config checks (no Spark)
@pytest.mark.parametrize(
    ("extract", "load", "match"),
    [
        (
            "{name: a, type: local, format: excel, path: in.xlsx}",
            "{type: local, format: excel, path: out/}",
            "file_name.* is required when .format. is excel",
        ),
        (
            "{name: a, type: local, format: excel, path: in.xlsx}",
            "{type: local, format: excel, path: out/, file_name: 'x_{index}.xlsx'}",
            "cannot use {index}",
        ),
        (
            "{name: a, type: local, format: csv, path: in.csv, sheet: S}",
            "{type: local, format: csv, path: out/}",
            "sheet.* only applies when .format. is excel",
        ),
        (
            "{name: a, type: local, format: excel, path: in.xlsx, spark_options: {x: 1}}",
            "{type: local, format: csv, path: out/}",
            "spark_options.* only applies when",
        ),
        (
            "{name: a, type: local, format: excel, path: in.xlsx}",
            "{type: local, format: excel, path: out/, file_name: x.xlsx, partition_by: [a]}",
            "partition_by.* only applies when",
        ),
        (
            "{name: a, type: local, format: excel, path: in.xlsx, cell_range: 'A1-B2'}",
            "{type: local, format: csv, path: out/}",
            "must be a block such as A1:D100",
        ),
        (
            "{name: a, type: local, format: excel, path: in.xlsx}",
            "{type: local, format: excel, path: out/, file_name: x.xlsx, sheet: 'a/b'}",
            "not a valid sheet name",
        ),
    ],
    ids=[
        "load-needs-file-name",
        "no-index",
        "sheet-only-for-excel",
        "no-spark-options",
        "no-partition-by",
        "bad-cell-range",
        "bad-sheet-name",
    ],
)
def test_excel_options_are_checked(write_yaml, extract, load, match):
    with pytest.raises(ConfigError, match=match):
        validate_workflow(write_yaml(f"name: wf\nextract: [{extract}]\nload: [{load}]"))


def test_excel_config_validates(write_yaml):
    validate_workflow(
        write_yaml(
            """
name: wf
extract:
  - {name: a, type: s3, format: excel, path: s3://b/in/, sheet: Orders, cell_range: b3}
load:
  - {type: s3, format: excel, path: "s3://b/out/{date}/", file_name: "orders_{date}.xlsx"}
"""
        )
    )


# ------------------------------------------------------------------- Spark round trips
def test_excel_read_folder_with_source_column(spark, write_yaml, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    (src / "a.xlsx").write_bytes(_xlsx({"Orders": ORDERS}))
    (src / "b.xlsx").write_bytes(_xlsx({"Orders": [["id", "amount"], [3, 1.25]]}))
    wf = write_yaml(f"""
name: t
extract: [{{name: a, type: local, format: excel, path: "{src}", sheet: Orders,
           source_file_column: file}}]
load: [{{type: local, format: parquet, path: "{tmp_path}/out"}}]
""")
    df = start_workflow(wf, spark=spark).final
    assert dict(df.dtypes) == {
        "id": "bigint",
        "amount": "double",
        "paid": "boolean",
        "ordered": "date",
        "note": "string",
        "file": "string",
    }
    rows = sorted((r.id, r.amount, r.file.rsplit("/", 1)[-1]) for r in df.collect())
    assert rows == [(1, 9.5, "a.xlsx"), (2, 12.0, "a.xlsx"), (3, 1.25, "b.xlsx")]


def test_excel_write_then_read_back(spark, write_yaml, tmp_path):
    out = tmp_path / "out"
    wf = write_yaml(f"""
name: t
extract:
  - name: a
    type: sql
    query: >
      SELECT id, id * 1.5 AS amount, DATE'2024-07-03' AS day, array('x', 'y') AS tags
      FROM range(3)
load:
  - {{type: local, format: excel, path: "{out}", file_name: "{{workflow}}.xlsx",
     sheet: Orders, mode: overwrite}}
""")
    start_workflow(wf, spark=spark)
    assert [p.name for p in out.iterdir()] == ["t.xlsx"]
    ws = load_workbook(out / "t.xlsx")["Orders"]
    assert ws.max_row == 4
    start_workflow(wf, spark=spark)  # overwrite replaces it

    back = write_yaml(f"""
name: back
extract: [{{name: a, type: local, format: excel, path: "{out}/t.xlsx", sheet: Orders}}]
load: [{{type: local, format: parquet, path: "{tmp_path}/back"}}]
""")
    df = start_workflow(back, spark=spark).final
    assert dict(df.dtypes) == {"id": "bigint", "amount": "double", "day": "date", "tags": "string"}
    assert [r.tags for r in df.collect()] == ['["x", "y"]'] * 3


def test_excel_write_mode_error_when_folder_exists(spark, write_yaml, tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    wf = write_yaml(f"""
name: t
extract: [{{name: a, type: sql, query: "SELECT 1 AS id"}}]
load: [{{type: local, format: excel, path: "{out}", file_name: x.xlsx}}]
""")
    with pytest.raises(Exception, match="already exists"):
        start_workflow(wf, spark=spark)
