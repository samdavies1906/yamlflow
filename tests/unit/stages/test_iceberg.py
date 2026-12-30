"""Iceberg loads and extracts on a real local SparkSession, with a filesystem catalog.

Each workflow runs once per module (a fixture); each test checks one thing about it.
"""

import pytest

from yamlflow import start_workflow
from yamlflow.errors import StageError


def _run(spark, folder, text):
    path = folder / "workflow.yaml"
    path.write_text(text)
    return start_workflow(path, spark=spark)


def _rows(spark, table):
    return sorted(tuple(r) for r in spark.table(table).collect())


# ------------------------------------------------------------------ write modes


@pytest.fixture(scope="module")
def items(iceberg_spark, tmp_path_factory):
    """Create by appending, merge a second batch, then read the table back."""
    return _run(
        iceberg_spark,
        tmp_path_factory.mktemp("items"),
        """
name: t
jobs:
  - name: first
    extract: [{name: v1, type: sql, query: "SELECT * FROM VALUES (1,'a'),(2,'b') AS t(id, v)"}]
    load: [{type: iceberg, table: local.db.items, mode: append, partition_by: ["bucket(4, id)"]}]
  - name: second
    extract: [{name: v2, type: sql, query: "SELECT * FROM VALUES (2,'B'),(3,'c') AS t(id, v)"}]
    load: [{type: iceberg, table: local.db.items, mode: merge, merge_keys: [id]}]
  - name: check
    extract: [{name: r, type: iceberg, table: local.db.items}]
    transform: [{type: sort, by: id}]
    load: [{type: temp, table: final_items}]
""",
    )


def test_append_to_a_new_table_creates_it_partitioned(items, iceberg_spark):
    partitions = iceberg_spark.sql("SHOW CREATE TABLE local.db.items").first()[0]
    assert "bucket(4, id)" in partitions


def test_merge_updates_matching_rows_and_inserts_new_ones(items, iceberg_spark):
    assert _rows(iceberg_spark, "local.db.items") == [(1, "a"), (2, "B"), (3, "c")]


def test_an_iceberg_extract_reads_the_table(items):
    assert [tuple(r) for r in items.final.collect()] == [(1, "a"), (2, "B"), (3, "c")]


# ------------------------------------------------------------------ pre_sql / post_sql


@pytest.fixture(scope="module")
def reloaded(iceberg_spark, tmp_path_factory):
    """Day 1 is reloaded: pre_sql deletes it (read from __THIS__), post_sql expires snapshots."""
    _run(
        iceberg_spark,
        tmp_path_factory.mktemp("daily"),
        """
name: t
jobs:
  - name: first
    extract: [{name: a, type: sql, query: "SELECT * FROM VALUES (1, 'old'), (2, 'keep') AS t(day, v)"}]
    load: [{type: iceberg, table: local.db.daily, mode: append}]
  - name: reload_day_1
    extract: [{name: b, type: sql, query: "SELECT * FROM VALUES (1, 'new') AS t(day, v)"}]
    load:
      - type: iceberg
        table: local.db.daily
        mode: append
        pre_sql: ["DELETE FROM local.db.daily WHERE day IN (SELECT day FROM __THIS__)"]
        post_sql:
          - "CALL local.system.expire_snapshots(table => 'db.daily', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)"
""",
    )
    return iceberg_spark


def test_pre_sql_runs_before_the_write_and_can_read_this(reloaded):
    assert _rows(reloaded, "local.db.daily") == [(1, "new"), (2, "keep")]


def test_post_sql_runs_after_the_write(reloaded):
    assert reloaded.table("local.db.daily.snapshots").count() == 1  # the rest expired


def test_this_view_is_dropped_afterwards(reloaded):
    assert not any(t.name.startswith("__yamlflow_this_") for t in reloaded.catalog.listTables())


@pytest.fixture(scope="module")
def failed_block(iceberg_spark, tmp_path_factory):
    with pytest.raises(StageError) as exc:
        _run(
            iceberg_spark,
            tmp_path_factory.mktemp("never"),
            """
name: t
extract: [{name: a, type: sql, query: "SELECT 1 AS id"}]
load: [{type: iceberg, table: local.db.never, pre_sql: ["SELECT 1", "SELECT nope FROM nowhere"]}]
""",
        )
    return exc.value


def test_a_failing_block_is_named_with_its_error(failed_block):
    assert "pre_sql block 2:" in str(failed_block) and "nowhere" in str(failed_block)


def test_a_failing_pre_sql_block_stops_the_write(failed_block, iceberg_spark):
    assert not iceberg_spark.catalog.tableExists("local.db.never")
