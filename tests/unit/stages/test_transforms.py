"""Transform stages, one behaviour per test, on a real local SparkSession.

Each test builds one stage and runs it on DataFrames directly (the `transform` fixture),
so no workflow is needed; wiring and job runs are covered in tests/unit/engine.
"""

import logging

import pytest

from yamlflow.engine.context import PipelineContext, RunState
from yamlflow.errors import ConfigError, StageError, ValidationFailed
from yamlflow.model.workflow import StageConfig, WorkflowConfig
from yamlflow.stages.registry import get_stage_class

WF = WorkflowConfig.model_validate(
    {
        "name": "t",
        "extract": [{"name": "a", "type": "sql", "query": "SELECT 1"}],
        "load": [{"type": "temp", "table": "t"}],
    }
)


@pytest.fixture
def df(spark):
    """A DataFrame from SQL, e.g. df("SELECT * FROM VALUES (1, 'a') AS t(id, v)")."""
    return spark.sql


@pytest.fixture
def transform(spark):
    """Run one transform stage: transform(type, options, *inputs, views={name: df})."""

    def run(type_, options, *inputs, views=None, input=None):
        cfg = StageConfig(name="t", type=type_, input=input, options=options)
        stage = get_stage_class("transform", type_).from_config(cfg, WF)
        ctx = PipelineContext(spark=spark, run=RunState(workflow=WF), outputs=dict(views or {}))
        return stage.run(ctx, list(inputs))

    return run


def rows(frame):
    return [tuple(r) for r in frame.collect()]


# ------------------------------------------------------------------ select / filter / columns


def test_select_keeps_and_computes_columns(transform, df):
    out = transform("select", {"columns": ["id", "v * 2 AS doubled"]}, df("SELECT 1 AS id, 3 AS v"))
    assert out.columns == ["id", "doubled"] and rows(out) == [(1, 6)]


def test_select_star_keeps_every_column(transform, df):
    out = transform("select", {"columns": ["*", "id + 1 AS next"]}, df("SELECT 1 AS id, 2 AS v"))
    assert out.columns == ["id", "v", "next"]


def test_filter_keeps_rows_where_the_condition_holds(transform, df):
    out = transform("filter", {"condition": "id > 1"}, df("SELECT id FROM range(4)"))
    assert rows(out) == [(2,), (3,)]


def test_with_columns_adds_and_replaces_columns(transform, df):
    out = transform("with_columns", {"columns": {"v": "v + 1", "w": "v * 10"}}, df("SELECT 5 AS v"))
    assert out.columns == ["v", "w"]
    assert rows(out) == [(6, 50)]  # every expression reads the input's columns, not each other's


def test_rename_renames_columns(transform, df):
    out = transform("rename", {"columns": {"v": "value"}}, df("SELECT 1 AS id, 2 AS v"))
    assert out.columns == ["id", "value"]


def test_cast_changes_column_types(transform, df):
    out = transform(
        "cast",
        {"columns": {"v": "double", "d": "date"}},
        df("SELECT '1.5' AS v, '2024-01-02' AS d"),
    )
    assert out.schema["v"].dataType.simpleString() == "double"
    assert out.schema["d"].dataType.simpleString() == "date"


@pytest.mark.parametrize("kind", ["drop_columns", "drop"])  # drop is the older name
def test_drop_columns_removes_the_listed_columns(transform, df, kind):
    out = transform(kind, {"columns": ["v"]}, df("SELECT 1 AS id, 2 AS v"))
    assert out.columns == ["id"]


def test_keep_columns_keeps_only_the_listed_columns_in_order(transform, df):
    data = df("SELECT 1 AS id, 'x' AS name, 2 AS big")
    assert transform("keep_columns", {"columns": ["name", "id"]}, data).columns == ["name", "id"]


def test_keep_columns_keeps_everything_nested_in_a_column(transform, df):
    data = df("SELECT 1 AS id, named_struct('k', 3, 'j', 4) AS nested")
    out = transform("keep_columns", {"columns": "nested"}, data)  # one name on its own works
    assert out.columns == ["nested"] and out.first().nested.asDict() == {"k": 3, "j": 4}


@pytest.mark.parametrize(
    ("kind", "columns"),
    [
        ("keep_columns", ["idd"]),
        ("drop_columns", ["idd"]),
        ("drop", ["idd"]),
        ("rename", {"idd": "x"}),
    ],
)
def test_column_typos_fail_and_name_the_columns(transform, df, kind, columns):
    with pytest.raises(StageError, match=r"no column\(s\) idd; the input has id"):
        transform(kind, {"columns": columns}, df("SELECT 1 AS id"))


def test_column_names_match_ignoring_case_like_spark(transform, df):
    out = transform("drop_columns", {"columns": ["OTHER"]}, df("SELECT 1 AS id, 2 AS other"))
    assert out.columns == ["id"]


# ------------------------------------------------------------------ join / union


@pytest.fixture
def people(df):
    return df("SELECT * FROM VALUES (1, 'ann'), (2, 'bob') AS t(id, name)")


@pytest.fixture
def scores(df):
    return df("SELECT * FROM VALUES (1, 90), (3, 70) AS t(id, score)")


@pytest.mark.parametrize(
    ("how", "expected"),
    [
        ("inner", [(1, "ann", 90)]),
        ("left", [(1, "ann", 90), (2, "bob", None)]),
        ("left_anti", [(2, "bob")]),
    ],
)
def test_join_on_columns(transform, people, scores, how, expected):
    out = transform("join", {"right": "s", "on": ["id"], "how": how}, people, views={"s": scores})
    assert sorted(rows(out)) == expected


def test_join_on_an_expression(transform, people, scores):
    out = transform(
        "join", {"right": "s", "on": "l.id = r.id AND r.score > 80"}, people, views={"s": scores}
    )
    assert rows(out.select("name", "score")) == [("ann", 90)]


def test_join_broadcast_gives_the_same_rows(transform, people, scores):
    out = transform(
        "join", {"right": "s", "on": ["id"], "broadcast": True}, people, views={"s": scores}
    )
    assert rows(out) == [(1, "ann", 90)]


def test_union_matches_columns_by_name(transform, df):
    out = transform(
        "union", {}, df("SELECT 1 AS a, 2 AS b"), df("SELECT 4 AS b, 3 AS a"), input=["x", "y"]
    )
    assert sorted(rows(out)) == [(1, 2), (3, 4)]


def test_union_by_position(transform, df):
    out = transform(
        "union",
        {"by_name": False},
        df("SELECT 1 AS a, 2 AS b"),
        df("SELECT 4 AS b, 3 AS a"),
        input=["x", "y"],
    )
    assert sorted(rows(out)) == [(1, 2), (4, 3)]


def test_union_allows_missing_columns_when_asked(transform, df):
    out = transform(
        "union",
        {"allow_missing_columns": True},
        df("SELECT 1 AS a, 2 AS b"),
        df("SELECT 3 AS a"),
        input=["x", "y"],
    )
    assert sorted(rows(out)) == [(1, 2), (3, None)]


def test_union_distinct_drops_duplicate_rows(transform, df):
    same = df("SELECT 1 AS a")
    assert rows(transform("union", {"distinct": True}, same, same, input=["x", "y"])) == [(1,)]


def test_union_needs_two_inputs():
    cfg = StageConfig(name="t", type="union", input="x")
    with pytest.raises(ConfigError, match="needs `input:` with 2\\+ stage names"):
        get_stage_class("transform", "union").from_config(cfg, WF)


# ------------------------------------------------------------------ deduplicate / aggregate


@pytest.fixture
def updates(df):
    return df(
        "SELECT * FROM VALUES (1, 'old', 1), (1, 'new', 2), (2, 'only', 1), (2, 'only', 1)"
        " AS t(id, v, version)"
    )


def test_deduplicate_whole_rows(transform, updates):
    assert len(rows(transform("deduplicate", {}, updates))) == 3


def test_deduplicate_by_keys_keeps_one_row_per_key(transform, updates):
    assert sorted(r[0] for r in rows(transform("deduplicate", {"keys": ["id"]}, updates))) == [1, 2]


def test_deduplicate_order_by_keeps_the_first_row_in_that_order(transform, updates):
    out = transform("dedupe", {"keys": "id", "order_by": "version desc"}, updates)
    assert sorted(rows(out.select("id", "v"))) == [(1, "new"), (2, "only")]


def test_aggregate_by_group(transform, updates):
    out = transform(
        "aggregate",
        {"group_by": "id", "aggregations": {"n": "count(*)", "top": "max(version)"}},
        updates,
    )
    assert sorted(rows(out)) == [(1, 2, 2), (2, 2, 1)]


def test_aggregate_without_groups_is_one_row(transform, updates):
    assert rows(transform("aggregate", {"aggregations": {"n": "count(*)"}}, updates)) == [(4,)]


# ------------------------------------------------------------------ sort / limit / partitions


def test_sort_ascending_by_default_with_nulls_last(transform, df):
    out = transform("sort", {"by": "v"}, df("SELECT * FROM VALUES (2), (NULL), (1) AS t(v)"))
    assert rows(out) == [(1,), (2,), (None,)]


def test_sort_desc_keeps_nulls_last(transform, df):
    out = transform("sort", {"by": ["v desc"]}, df("SELECT * FROM VALUES (2), (NULL), (1) AS t(v)"))
    assert rows(out) == [(2,), (1,), (None,)]


def test_limit_keeps_the_first_n_rows(transform, df):
    assert transform("limit", {"n": 3}, df("SELECT id FROM range(10)")).count() == 3


@pytest.mark.parametrize(
    ("options", "partitions"),
    [({"num_partitions": 3}, 3), ({"num_partitions": 1, "coalesce": True}, 1)],
)
def test_repartition(transform, df, options, partitions):
    out = transform("repartition", options, df("SELECT id FROM range(20)"))
    assert out.rdd.getNumPartitions() == partitions


def test_repartition_by_count_and_columns(transform, df):
    data = df("SELECT id, id % 3 AS k FROM range(9)")
    out = transform("repartition", {"num_partitions": 2, "columns": ["k"]}, data)
    assert out.rdd.getNumPartitions() == 2 and out.count() == 9


def test_repartition_by_columns_keeps_every_row(transform, df):
    out = transform("repartition", {"columns": ["k"]}, df("SELECT id, id % 3 AS k FROM range(9)"))
    assert out.count() == 9


# ------------------------------------------------------------------ sql


def test_sql_this_is_the_stage_input(transform, df):
    out = transform("sql", {"query": "SELECT id * 10 AS x FROM __THIS__"}, df("SELECT 2 AS id"))
    assert rows(out) == [(20,)]


def test_sql_reads_earlier_stages_as_views(transform, df, spark):
    df("SELECT 7 AS n").createOrReplaceTempView("earlier")
    assert rows(transform("sql", {"query": "SELECT n FROM earlier"})) == [(7,)]


def test_sql_this_without_an_input_fails(transform):
    with pytest.raises(StageError, match="uses __THIS__ but the stage has no input"):
        transform("sql", {"query": "SELECT * FROM __THIS__"})


# ------------------------------------------------------------------ validate


@pytest.fixture
def ids(df):
    return df("SELECT * FROM VALUES (1, 'a'), (1, 'b'), (NULL, 'z') AS t(id, code)")


@pytest.mark.parametrize(
    ("check", "message"),
    [
        ({"type": "not_null", "columns": ["id"]}, "not_null(id): 1 null rows"),
        ({"type": "unique", "columns": ["id"]}, "unique(id): 1 duplicated keys"),
        ({"type": "expression", "condition": "id > 0"}, "expression(id > 0): 1 failing rows"),
        ({"type": "row_count", "min": 5}, "row_count: 3 < min 5"),
        ({"type": "row_count", "max": 2}, "row_count: 3 > max 2"),
        (
            {"type": "accepted_values", "column": "code", "values": ["a", "b"]},
            "accepted_values(code): 1 rows outside set",
        ),
    ],
    ids=["not_null", "unique", "expression", "row_count-min", "row_count-max", "accepted_values"],
)
def test_validate_check_fails_with_its_reason(transform, ids, check, message):
    with pytest.raises(ValidationFailed) as exc:
        transform("validate", {"checks": [check]}, ids)
    assert message in str(exc.value)


def test_validate_passes_the_data_on_when_every_check_holds(transform, ids):
    out = transform("validate", {"checks": [{"type": "row_count", "min": 1, "max": 3}]}, ids)
    assert out.count() == 3


def test_validate_warn_logs_and_passes_the_data_on(transform, ids, caplog):
    with caplog.at_level(logging.WARNING, logger="yamlflow"):
        out = transform(
            "validate", {"on_failure": "warn", "checks": [{"type": "row_count", "min": 5}]}, ids
        )
    assert out.count() == 3 and "row_count: 3 < min 5" in caplog.text


def test_validate_reports_every_failing_check_at_once(transform, ids):
    checks = [{"type": "not_null", "columns": ["id"]}, {"type": "row_count", "min": 5}]
    with pytest.raises(ValidationFailed, match="2 check"):
        transform("validate", {"checks": checks}, ids)


# ------------------------------------------------------------------ reading other stages


def test_reading_a_stage_that_has_not_run_names_the_ones_that_have(transform, df):
    from yamlflow.errors import YamlflowError

    with pytest.raises(YamlflowError, match=r"no output for stage 'missing' \(completed: s\)"):
        transform("join", {"right": "missing", "on": ["id"]}, df("SELECT 1 AS id"), views={"s": 1})
