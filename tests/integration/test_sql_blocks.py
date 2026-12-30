"""pre_sql / post_sql on a database load, against the docker-compose Postgres."""

import os

import pytest

from yamlflow import start_workflow
from yamlflow.errors import StageError

pytestmark = pytest.mark.integration

if not os.environ.get("PG_HOST"):
    pytest.skip("integration tests need the docker-compose stack", allow_module_level=True)

CONN = "{adapter: postgres, host: postgres, database: shop, user: yamlflow, password: yamlflow}"


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    from yamlflow.engine.session import build_conf

    builder = SparkSession.builder.appName("sql-blocks")
    for k, v in build_conf().items():  # the engine's own settings: JDBC driver jars etc.
        builder = builder.config(k, v)
    s = builder.getOrCreate()
    yield s
    s.stop()


def _read(spark, query):
    return (
        spark.read.format("jdbc")
        .options(
            url="jdbc:postgresql://postgres:5432/shop",
            query=query,
            user="yamlflow",
            password="yamlflow",
            driver="org.postgresql.Driver",
        )
        .load()
    )


def test_blocks_run_around_the_write(spark, tmp_path):
    wf = tmp_path / "w.yaml"
    wf.write_text(f"""
name: blocks
extract: [{{name: a, type: sql, query: "SELECT id, id * 10 AS v FROM range(3)"}}]
load:
  - type: database
    connection: {CONN}
    table: scratch.blocks
    mode: append
    pre_sql:
      - CREATE SCHEMA IF NOT EXISTS scratch
      - DROP TABLE IF EXISTS scratch.blocks
      - |
        CREATE TABLE scratch.blocks (
          id bigint PRIMARY KEY,
          v  bigint NOT NULL
        )
    post_sql:
      - CREATE INDEX blocks_v ON scratch.blocks (v)
""")
    for _ in range(2):  # the drop + create make a rerun start clean: no duplicate keys
        start_workflow(wf, spark=spark)
    assert _read(spark, "SELECT count(*) AS n FROM scratch.blocks").first().n == 3
    idx = "SELECT count(*) AS n FROM pg_indexes WHERE indexname = 'blocks_v'"
    assert _read(spark, idx).first().n == 1


def test_a_failing_block_names_itself_and_writes_nothing(spark, tmp_path):
    wf = tmp_path / "w.yaml"
    wf.write_text(f"""
name: blocks
extract: [{{name: a, type: sql, query: "SELECT 1 AS id"}}]
load:
  - type: database
    connection: {CONN}
    table: scratch.never
    pre_sql: [CREATE SCHEMA IF NOT EXISTS scratch, TRUNCATE TABLE scratch.no_such_table]
""")
    with pytest.raises(StageError, match=r"pre_sql block 2: .*no_such_table"):
        start_workflow(wf, spark=spark)
    exists = "SELECT count(*) AS n FROM pg_tables WHERE tablename = 'never'"
    assert _read(spark, exists).first().n == 0
