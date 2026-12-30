"""Excel round trip on (mock) S3: the write and read go through S3A, not the local disk."""

import os
import uuid

import pytest

pytestmark = pytest.mark.integration

if not os.environ.get("AWS_ENDPOINT_URL"):
    pytest.skip("integration tests need the docker-compose stack", allow_module_level=True)


def test_excel_round_trip_on_s3(tmp_path):
    import boto3

    from yamlflow import start_workflow

    bucket = "yamlflow-data"
    boto3.client("s3").create_bucket(Bucket=bucket)  # no-op if seeded already
    prefix = f"excel-test/{uuid.uuid4().hex[:8]}"
    out = tmp_path / "wf.yaml"
    out.write_text(f"""
name: excel_s3
jobs:
  - name: write_report
    extract: [{{name: a, type: sql, query: "SELECT id, id * 2.5 AS amount FROM range(5)"}}]
    load:
      - {{type: s3, format: excel, path: "s3://{bucket}/{prefix}/", file_name: report.xlsx,
         sheet: Report}}
  - name: read_report
    extract:
      - {{name: b, type: s3, format: excel, path: "s3://{bucket}/{prefix}/report.xlsx",
         sheet: Report, source_file_column: file}}
    load: [{{type: s3, format: parquet, path: "s3://{bucket}/{prefix}/back/"}}]
""")
    res = start_workflow(out)
    try:
        df = res.output("read_report")
        assert sorted((r.id, r.amount) for r in df.collect()) == [(i, i * 2.5) for i in range(5)]
        assert df.first().file.endswith(f"{prefix}/report.xlsx")
        keys = boto3.client("s3").list_objects_v2(Bucket=bucket, Prefix=prefix)["Contents"]
        assert f"{prefix}/report.xlsx" in {k["Key"] for k in keys}
    finally:
        res.spark.stop()
