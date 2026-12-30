"""Cross-field rules: enforced by the engine and published to the designer as x-rules."""

import pytest

from yamlflow.errors import ConfigError
from yamlflow.model.catalog import designer_catalog
from yamlflow.model.loader import parse_workflow
from yamlflow.rules import GIVEN, OneOf, OnlyWhen, RequiredWhen
from yamlflow.stages.base import StageOptions
from yamlflow.stages.database.adapters import Connection
from yamlflow.stages.iceberg import CatalogConfig


def _stage_error(section: str, stage: str) -> str:
    """Validate a one-job workflow whose `section` holds `stage`; return the problems."""
    from yamlflow.engine.build import build_jobs

    extract = "- {name: src, type: sql, query: SELECT 1}"
    load = "- {type: temp, table: out}"
    body = {"extract": extract, "load": load}
    body[section] = f"- {stage}" if section != "extract" else f"- {{name: x, {stage[1:]}"
    text = f"""
name: t
jobs:
  - name: j
    extract:
      {body["extract"]}
    load:
      {body["load"]}
"""
    with pytest.raises(ConfigError) as exc:
        build_jobs(parse_workflow(text, {}))
    return "\n".join(exc.value.problems)


# ---------------------------------------------------------------- connection


@pytest.mark.parametrize(
    "fields",
    [
        {"url": "jdbc:postgresql://h/d", "host": "h"},
        {"url": "jdbc:postgresql://h/d", "database": "d"},
    ],
    ids=["url-and-host", "url-and-database"],
)
def test_connection_url_and_host_are_mutually_exclusive(fields):
    with pytest.raises(ValueError, match="either `url` or `host`/`port`/`database`, not more"):
        Connection(adapter="postgres", **fields)


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"user": "u"}, "give `url` or `host`/`port`/`database`"),
        ({"database": "d"}, "`host` is required when `database` is set"),
    ],
    ids=["neither", "database-without-host"],
)
def test_connection_needs_url_or_host(fields, message):
    with pytest.raises(ValueError, match=message):
        Connection(adapter="postgres", **fields)


@pytest.mark.parametrize(
    "fields",
    [{"url": "jdbc:postgresql://h/d"}, {"host": "h", "port": 5432, "database": "d"}],
    ids=["url", "host-port-database"],
)
def test_connection_accepts_url_or_host(fields):
    Connection(adapter="postgres", **fields)


def test_generic_jdbc_needs_a_driver():
    with pytest.raises(ValueError, match="`driver` is required when `adapter` is jdbc"):
        Connection(adapter="jdbc", url="jdbc:x://h")


def test_generic_jdbc_with_url_and_driver():
    Connection(adapter="jdbc", url="jdbc:x://h", driver="x.Driver")


# ---------------------------------------------------------------- stages


@pytest.mark.parametrize(
    "stage, message",
    [
        (
            "{type: database, connection: {adapter: postgres, host: h, database: d}, table: t, query: SELECT 1}",
            "give either `table` or `query`, not more than one",
        ),
        (
            "{type: database, connection: {adapter: postgres, host: h, database: d}}",
            "give `table` or `query`",
        ),
        (
            "{type: database, connection: {adapter: postgres, host: h, database: d}, table: t, lower_bound: 1}",
            "`lower_bound` only applies when `partition_column` is set",
        ),
        (
            "{type: database, connection: {adapter: postgres, host: h, database: d}, table: t, partition_column: id}",
            "`lower_bound`/`upper_bound`/`num_partitions` is required when `partition_column` is set",
        ),
        ("{type: iceberg, table: c.n.t, snapshot_id: 1, branch: b}", "give either"),
        ("{type: iceberg, table: c.n.t, snapshot_id: 1, start_snapshot_id: 2}", "give either"),
        (
            "{type: iceberg, table: c.n.t, end_snapshot_id: 2}",
            "`start_snapshot_id` is required when `end_snapshot_id` is set",
        ),
        (
            "{type: api, url: 'http://x', auth: {type: basic, token: t, user: u}}",
            "auth: `token` only applies when `type` is bearer or header",
        ),
        (
            "{type: api, url: 'http://x', auth: {type: bearer}}",
            "give `token` or `token_secret` when `type` is bearer or header",
        ),
        (
            "{type: api, url: 'http://x', pagination: {type: cursor}}",
            "`next_path` is required when `type` is cursor or next_url",
        ),
        (
            "{type: api, url: 'http://x', pagination: {type: page, next_path: a.b}}",
            "`next_path` only applies",
        ),
    ],
)
def test_extract_rules(stage, message):
    assert message in _stage_error("extract", stage)


@pytest.mark.parametrize(
    "stage, message",
    [
        (
            "{type: local, format: csv, path: /tmp/x, coalesce: 1, repartition: 2}",
            "give either `coalesce` or `repartition`",
        ),
        (
            "{type: database, connection: {adapter: postgres, host: h, database: d}, table: t, mode: append, truncate: true}",
            "`truncate` only applies when `mode` is overwrite",
        ),
        (
            "{type: iceberg, table: c.n.t, mode: merge}",
            "`merge_keys` is required when `mode` is merge",
        ),
        (
            "{type: iceberg, table: c.n.t, mode: append, merge_keys: [id]}",
            "`merge_keys` only applies when `mode` is merge",
        ),
    ],
)
def test_load_rules(stage, message):
    assert message in _stage_error("load", stage)


def test_transform_rules():
    from yamlflow.engine.build import build_jobs

    def problems(transform):
        text = f"""
name: t
jobs:
  - name: j
    extract: [{{name: a, type: sql, query: SELECT 1}}]
    transform: [{transform}]
    load: [{{type: temp, table: out}}]
"""
        with pytest.raises(ConfigError) as exc:
            build_jobs(parse_workflow(text, {}))
        return "\n".join(exc.value.problems)

    assert "at least one of `num_partitions`/`columns`" in problems("{type: repartition}")
    assert "`coalesce` only applies" in problems(
        "{type: repartition, columns: [a], coalesce: true}"
    )
    assert "`allow_missing_columns` only applies when `by_name` is True" in problems(
        "{type: union, input: [a, a], by_name: false, allow_missing_columns: true}"
    )
    assert "at least one of `min`/`max`" in problems(
        "{type: validate, checks: [{type: row_count}]}"
    )


def test_catalog_rules():
    with pytest.raises(ValueError, match="`uri` is required when `type` is rest"):
        CatalogConfig(type="rest")
    with pytest.raises(ValueError, match="`glue_endpoint` only applies when `type` is glue"):
        CatalogConfig(type="hadoop", warehouse="/w", glue_endpoint="http://x")
    with pytest.raises(ValueError, match="`warehouse` is required"):
        CatalogConfig(type="glue")


def test_defaults_do_not_count_as_given():
    """Fields with defaults (auth.header, pagination.param) aren't 'set' unless written."""
    from yamlflow.stages.api import Auth, Pagination

    Auth(type="bearer", token="t")
    Pagination(type="next_url", next_path="links.next")


# ---------------------------------------------------------------- schema / designer


def test_rules_are_published_with_yaml_names():
    stages = {(c, e["type"]): e for c, es in designer_catalog()["stages"].items() for e in es}
    db = stages[("extract", "database")]["schema"]
    assert {"kind": "one_of", "groups": [["table"], ["query"]], "required": True} in db["x-rules"]
    conn = db["$defs"]["Connection"]["x-rules"]
    assert conn[0]["groups"] == [["url"], ["host", "port", "database"]]
    assert {
        "kind": "one_of",
        "groups": [["user", "password"], ["secret"]],
        "required": False,
    } in conn
    when = next(r for r in db["x-rules"] if r["kind"] == "only_when")["when"]
    assert when == {"partition_column": {"given": True}}


def test_aliases_used_in_published_rules():
    from pydantic import Field

    class Opts(StageOptions):
        schema_: str | None = Field(default=None, alias="schema")
        """Schema."""
        query: str | None = None
        """Query."""
        rules = (OneOf("schema_", "query"),)

    rule = Opts.model_json_schema()["x-rules"][0]
    assert rule["groups"] == [["schema"], ["query"]]


def test_rule_typos_fail_at_import_time():
    with pytest.raises(TypeError, match="unknown field"):

        class Bad(StageOptions):
            a: int | None = None
            rules = (OnlyWhen("a", when={"mode": ["x"]}),)

    with pytest.raises(TypeError, match="unknown field"):

        class Bad2(StageOptions):
            a: int | None = None
            rules = (RequiredWhen("b", when={"a": GIVEN}),)


def test_not_given_condition_is_enforced_and_published():
    from typing import ClassVar

    from yamlflow.rules import NOT_GIVEN, OnlyWhen, RuledModel

    class M(RuledModel):
        a: str | None = None
        b: str | None = None
        rules: ClassVar = (OnlyWhen("b", when={"a": NOT_GIVEN}),)

    M(b="x")  # a not set: b allowed
    with pytest.raises(ValueError, match="`b` only applies when `a` is not set"):
        M(a="y", b="x")
    assert M.model_json_schema()["x-rules"] == [
        {"kind": "only_when", "fields": ["b"], "when": {"a": {"given": False}}}
    ]
