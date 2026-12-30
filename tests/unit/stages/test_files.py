"""S3/file loads on a real local SparkSession."""

from yamlflow import start_workflow


# --------------------------------------------------------------------- files / iceberg
def test_file_write_custom_names(spark, write_yaml, tmp_path):
    out = tmp_path / "export"
    wf = write_yaml(f"""
name: t
extract: [{{name: a, type: sql, query: "SELECT id, id % 2 AS part FROM range(10)"}}]
load:
  - {{type: local, format: csv, path: "{out}/single", mode: overwrite, file_name: orders.csv}}
  - {{type: local, format: parquet, path: "{out}/many", mode: overwrite, repartition: 3,
     file_name: "orders_{{index:02d}}.parquet"}}
  - {{type: local, format: json, path: "{out}/parted", mode: overwrite, partition_by: [part],
     file_name: data.json}}
""")
    start_workflow(wf, spark=spark)

    def names(d):
        return sorted(p.name for p in d.iterdir() if not p.name.startswith("."))

    assert names(out / "single") == ["orders.csv"]
    assert names(out / "many") == ["orders_00.parquet", "orders_01.parquet", "orders_02.parquet"]
    assert spark.read.parquet(str(out / "many")).count() == 10
    assert names(out / "parted" / "part=0") == names(out / "parted" / "part=1") == ["data.json"]
    assert not list(tmp_path.glob("**/*_yamlflow_staging_*"))
    # a second run with mode=overwrite replaces, rather than failing on name clashes
    start_workflow(wf, spark=spark)
    assert spark.read.csv(str(out / "single"), header=True).count() == 10


def test_file_write_timestamp_placeholders(spark, write_yaml, tmp_path):
    from datetime import datetime

    wf = write_yaml(f"""
name: orders
extract: [{{name: a, type: sql, query: "SELECT 1 AS id"}}]
load:
  - type: local
    format: csv
    path: "{tmp_path}/exports/{{ts:%Y/%m/%d}}"
    file_name: "{{workflow}}_{{ts:%Y%m%dT%H%M%S}}.csv"
""")
    start_workflow(wf, spark=spark)
    (f,) = list((tmp_path / "exports").rglob("*.csv"))
    ts = datetime.strptime(f.stem.split("_", 1)[1], "%Y%m%dT%H%M%S")
    assert f.parent == tmp_path / "exports" / ts.strftime("%Y/%m/%d")
