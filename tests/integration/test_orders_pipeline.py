"""End-to-end run of examples/orders_pipeline.yaml against the docker-compose mocks.

Run with `make test-integration` (it seeds S3 first). These tests build their own
SparkSession, so run them in a separate pytest process from the unit tests.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]

if not os.environ.get("AWS_ENDPOINT_URL"):
    pytest.skip("integration tests need the docker-compose stack", allow_module_level=True)


@pytest.fixture(scope="module")
def result():
    subprocess.run([sys.executable, str(ROOT / "local" / "mocks" / "seed.py")], check=True)
    from yamlflow import start_workflow

    # Config is loaded from (mock) S3 to exercise the s3:// entry point.
    res = start_workflow("s3://yamlflow-config/workflows/orders_pipeline.yaml")
    yield res
    res.spark.stop()


def test_all_jobs_succeeded(result):
    assert {n: j.status for n, j in result.jobs.items()} == dict.fromkeys(
        ["orders_etl", "customers_etl", "enrich_orders", "daily_revenue", "customer_summary"],
        "succeeded",
    )
    # 10 raw rows, 1 duplicate, 2 not completed -> 7 completed orders
    assert result["enriched_orders"].count() == 7  # the temp table handed to two jobs


def test_api_rates_applied(result):
    rows = {r.currency: r.rate_to_usd for r in result["customers_etl.fx_rates"].collect()}
    assert rows == {"GBP": 1.27, "USD": 1.0, "EUR": 1.08}
    gbp = result["enriched_orders"].where("order_id = 1001").first()
    assert float(gbp.amount_usd) == round(2 * 19.99 / 1.27, 2)


def test_parquet_written_to_s3(result):
    df = result.spark.read.parquet("s3a://yamlflow-data/curated/orders/")
    assert df.count() == 7
    assert "order_date" in df.columns


def test_iceberg_tables_in_glue(result):
    spark = result.spark
    assert spark.table("glue.analytics.orders").count() == 7
    summary = spark.table("glue.analytics.customer_summary")
    assert summary.agg({"orders": "sum"}).first()[0] == 7
    # Re-running the merge must not duplicate rows.
    from yamlflow import start_workflow

    start_workflow("s3://yamlflow-config/workflows/orders_pipeline.yaml", spark=spark)
    assert spark.table("glue.analytics.orders").count() == 7

    import boto3

    table = boto3.client("glue").get_table(DatabaseName="analytics", Name="orders")["Table"]
    assert table["Parameters"]["table_type"].upper() == "ICEBERG"


def test_postgres_reporting_table(result):
    df = (
        result.spark.read.format("jdbc")
        .options(
            url="jdbc:postgresql://postgres:5432/shop",
            dbtable="reporting.daily_revenue",
            user="yamlflow",
            password="yamlflow",
            driver="org.postgresql.Driver",
        )
        .load()
    )
    assert df.agg({"orders": "sum"}).first()[0] == 7


def test_timestamped_csv_export(result):
    import boto3

    keys = [
        o["Key"]
        for o in boto3.client("s3")
        .list_objects_v2(Bucket="yamlflow-data", Prefix="exports/daily_revenue/")
        .get("Contents", [])
    ]
    csvs = [k for k in keys if k.endswith(".csv")]
    assert csvs, keys
    assert all(k.rsplit("/", 1)[1].startswith("daily_revenue_2") for k in csvs)
    assert not [k for k in keys if "part-" in k or "_yamlflow_staging_" in k]
