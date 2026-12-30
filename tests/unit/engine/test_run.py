"""Running workflows on a real local SparkSession (runs in the docker image).

Each workflow below runs once per module (a fixture), and each test checks one thing
about that run.
"""

import logging
from pathlib import Path

import pytest

from yamlflow import start_workflow
from yamlflow.errors import StageError


def _run(spark, folder: Path, text: str, **kwargs):
    path = folder / "workflow.yaml"
    path.write_text(text)
    return start_workflow(path, spark=spark, **kwargs)


# --------------------------------------------------------------------- one job, end to end


@pytest.fixture(scope="module")
def etl(spark, tmp_path_factory):
    folder = tmp_path_factory.mktemp("etl")
    (folder / "orders.csv").write_text(
        "order_id,customer_id,amount,updated_at\n"
        "1,10,5.0,2024-01-01\n"
        "1,10,7.5,2024-01-02\n"
        "2,20,3.0,2024-01-01\n"
        "3,30,-1.0,2024-01-01\n"
    )
    result = _run(
        spark,
        folder,
        f"""
name: t
extract:
  - {{name: raw, type: local, format: csv, path: "{folder}/orders.csv"}}
transform:
  - {{type: deduplicate, keys: [order_id], order_by: ["updated_at desc"]}}
  - {{type: filter, condition: "amount > 0"}}
  - {{name: enriched, type: with_columns, columns: {{amount_x2: "amount * 2"}}}}
load:
  - {{type: local, format: parquet, path: "{folder}/out", mode: overwrite}}
""",
    )
    return result, folder


def test_stages_run_in_order_on_each_others_output(etl):
    result, _ = etl
    rows = sorted((r.order_id, r.amount, r.amount_x2) for r in result.final.collect())
    assert rows == [(1, 7.5, 15.0), (2, 3.0, 6.0)]


def test_the_load_writes_the_job_output(etl, spark):
    _, folder = etl
    assert spark.read.parquet(str(folder / "out")).count() == 2


def test_unnamed_stages_get_numbered_names(etl):
    result, _ = etl
    assert [(r.category, r.name) for r in result.runs] == [
        ("extract", "raw"),
        ("transform", "transform_1"),
        ("transform", "transform_2"),
        ("transform", "enriched"),
        ("load", "load_1"),
    ]


def test_a_finished_job_is_succeeded(etl):
    result, _ = etl
    assert result.jobs["main"].status == "succeeded"


# --------------------------------------------------------------------- parallel jobs
FAN_OUT = """
name: fan
jobs:
  - name: prepare
    extract: [{name: src, type: sql, query: "SELECT id FROM range(5)"}]
    transform: [{type: with_columns, columns: {sq: "id * id"}}]
    load: [{type: temp, table: prepared}]
  - parallel:
      - name: evens
        extract: [{name: src, type: temp, table: prepared}]
        transform: [{type: filter, condition: "id % 2 = 0"}]
        load: [{type: python, callable: "helpers.custom_stages:record_load", kwargs: {sink: evens}}]
      - name: odds
        extract: [{name: src, type: temp, table: prepared}]
        transform: [{type: filter, condition: "id % 2 = 1"}]
        load:
          - {type: python, callable: "helpers.custom_stages:record_load", kwargs: {sink: odds_a}}
          - {type: python, callable: "helpers.custom_stages:record_load", kwargs: {sink: odds_b}}
"""


@pytest.fixture(scope="module")
def fan_out(spark, tmp_path_factory):
    from helpers import RECORDED

    RECORDED.clear()
    result = _run(spark, tmp_path_factory.mktemp("fan"), FAN_OUT)
    return result, dict(RECORDED)


def _overlap(seen, a, b):
    return seen[a]["start"] < seen[b]["end"] and seen[b]["start"] < seen[a]["end"]


def test_two_jobs_read_the_same_temp_table(fan_out):
    _, seen = fan_out
    assert seen["evens"]["rows"] == [(0, 0), (2, 4), (4, 16)]
    assert seen["odds_a"]["rows"] == seen["odds_b"]["rows"] == [(1, 1), (3, 9)]


def test_every_job_succeeds(fan_out):
    result, _ = fan_out
    assert {n: j.status for n, j in result.jobs.items()} == dict.fromkeys(
        ["prepare", "evens", "odds"], "succeeded"
    )


def test_jobs_of_a_parallel_step_run_at_the_same_time(fan_out):
    _, seen = fan_out
    assert _overlap(seen, "evens", "odds_a") or _overlap(seen, "evens", "odds_b")
    assert seen["evens"]["thread"] != seen["odds_a"]["thread"]


def test_a_jobs_loads_run_at_the_same_time(fan_out):
    _, seen = fan_out
    assert _overlap(seen, "odds_a", "odds_b")


def test_a_temp_table_is_released_once_its_readers_finish(fan_out):
    result, _ = fan_out
    assert not result["prepared"].is_cached


def test_output_with_two_loads_is_cached_for_them_then_released(fan_out):
    result, seen = fan_out
    assert seen["odds_a"]["cached"] and not result.output("odds").is_cached


def test_jobs_have_separate_views(spark, tmp_path):
    """The same stage name in two parallel jobs must not collide."""
    r = _run(
        spark,
        tmp_path,
        """
name: t
jobs:
  - parallel:
      - name: one
        extract: [{name: src, type: sql, query: "SELECT 1 AS v"}]
        transform: [{type: sql, query: "SELECT v FROM src"}]
        load: [{type: temp, table: one_out}]
      - name: two
        extract: [{name: src, type: sql, query: "SELECT 2 AS v"}]
        transform: [{type: sql, query: "SELECT v FROM src"}]
        load: [{type: temp, table: two_out}]
""",
    )
    assert (r["one_out"].first().v, r["two_out"].first().v, r["one.src"].first().v) == (1, 2, 1)


def test_run_selected_job_runs_its_upstream_only(spark, tmp_path):
    from helpers import RECORDED

    RECORDED.clear()
    result = _run(spark, tmp_path, FAN_OUT, jobs=["evens"])
    assert set(result.jobs) == {"prepare", "evens"} and set(RECORDED) == {"evens"}


# --------------------------------------------------------------------- failures


@pytest.fixture(scope="module")
def failed(spark, tmp_path_factory):
    with pytest.raises(StageError, match="boom") as info:
        _run(
            spark,
            tmp_path_factory.mktemp("failed"),
            """
name: t
jobs:
  - parallel:
      - name: bad
        extract: [{name: s, type: sql, query: "SELECT 1 AS x"}]
        transform: [{type: python, callable: "helpers.custom_stages:explode"}]
        load: [{type: temp, table: bad_out}]
      - name: same_step
        extract: [{name: u, type: sql, query: "SELECT 2 AS x"}]
        load: [{type: temp, table: ind_out}]
  - name: after_bad
    extract: [{name: t, type: temp, table: bad_out}]
    load: [{type: temp, table: after_out}]
  - name: unrelated_later
    extract: [{name: v, type: sql, query: "SELECT 3 AS x"}]
    load: [{type: temp, table: later_out}]
""",
        )
    return {n: j.status for n, j in info.value.result.jobs.items()}


def test_a_failing_job_is_failed(failed):
    assert failed["bad"] == "failed"


def test_the_rest_of_its_step_still_finishes(failed):
    assert failed["same_step"] == "succeeded"


def test_later_steps_are_skipped(failed):
    assert failed["after_bad"] == failed["unrelated_later"] == "skipped"


# --------------------------------------------------------------------- logging


@pytest.fixture(scope="module")
def logged(spark, tmp_path_factory):
    folder = tmp_path_factory.mktemp("logged")
    records: list[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = records.append
    logger = logging.getLogger("yamlflow")
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        _run(
            spark,
            folder,
            f"""
name: t
extract: [{{name: a, type: sql, query: "SELECT id, 'p' AS name FROM range(7)", log_schema: true}}]
transform: [{{type: with_columns, columns: {{y: "id * 2"}}}}]
load:
  - {{type: temp, table: nums}}
  - {{type: local, format: csv, path: "{folder}/out/", file_name: nums.csv, mode: overwrite}}
""",
        )
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
    return [r.getMessage() for r in records], folder / "out"


def test_log_schema_logs_the_ticked_stage_only(logged):
    msgs, _ = logged
    schemas = [m for m in msgs if " schema:" in m]
    assert len(schemas) == 1 and "main.extract.a schema:" in schemas[0]


def test_log_schema_shows_columns_and_types(logged):
    msgs, _ = logged
    schema = next(m for m in msgs if " schema:" in m)
    assert "|-- id: long" in schema and "|-- name: string" in schema


@pytest.mark.parametrize(
    "line",
    ["(temp) -> temp table nums (cached) ...", "-> csv {out}/nums.csv (mode overwrite) ..."],
    ids=["temp", "file"],
)
def test_loads_log_where_they_write(logged, line):
    msgs, out = logged
    assert any(line.format(out=out) in m for m in msgs)


def test_loads_log_how_many_rows_they_wrote(logged):
    msgs, out = logged
    assert any(f"wrote 7 rows to csv {out}/nums.csv" in m for m in msgs)


def test_a_load_that_writes_nothing_does_not_wait_for_a_count(spark, tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    (out / "existing.csv").write_text("id\n1\n")
    r = _run(
        spark,
        tmp_path,
        f"""
name: t
extract: [{{name: a, type: sql, query: "SELECT 1 AS id"}}]
load: [{{type: local, format: csv, path: "{out}/", mode: ignore}}]
""",
    )
    assert r.runs[-1].rows is None and (out / "existing.csv").exists()  # ignore: no write
