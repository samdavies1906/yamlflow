"""The run plan's DAG: a node per stage, an edge for everything each stage reads."""

from pathlib import Path

import pytest

pytest.importorskip("fastapi")

from yamlflow.designer.document import graph  # noqa: E402
from yamlflow.model.loader import parse_workflow  # noqa: E402

EXAMPLE = Path(__file__).resolve().parents[3] / "examples" / "orders_pipeline.yaml"


@pytest.fixture(scope="module")
def orders():
    return graph(parse_workflow(EXAMPLE.read_text()))["dag"]


def _edges(dag, kind):
    return {(e["from"], e["to"]) for e in dag["edges"] if e["kind"] == kind}


def _dag(text):
    return graph(parse_workflow(text))["dag"]


def test_steps_group_jobs_in_run_order(orders):
    assert [[j["name"] for j in s["jobs"]] for s in orders["steps"]] == [
        ["orders_etl", "customers_etl"],
        ["enrich_orders"],
        ["daily_revenue", "customer_summary"],
    ]


def test_every_stage_is_a_node_with_its_category_and_type(orders):
    job = orders["steps"][1]["jobs"][0]
    assert [(n["name"], n["category"], n["type"]) for n in job["nodes"]][:3] == [
        ("orders", "extract", "temp"),
        ("customers", "extract", "temp"),
        ("enriched", "transform", "sql"),
    ]


def test_a_node_says_what_it_touches(orders):
    node = orders["steps"][0]["jobs"][0]["nodes"][0]
    assert node["detail"] == "s3://yamlflow-data/raw/orders/"


def test_input_edges_follow_the_engines_wiring(orders):
    assert ("enrich_orders.transform_2", "enrich_orders.orders_iceberg") in _edges(orders, "input")


def test_temp_tables_link_the_writing_load_to_the_reading_extracts(orders):
    temp = _edges(orders, "temp")
    assert ("enrich_orders.load_3", "daily_revenue.enriched") in temp
    assert ("enrich_orders.load_3", "customer_summary.enriched") in temp


def test_stages_named_in_sql_are_view_edges(orders):
    assert ("orders_etl.products", "orders_etl.transform_4") in _edges(orders, "view")


def test_a_join_reads_its_right_side():
    dag = _dag("""
name: w
extract:
  - {name: a, type: sql, query: "SELECT 1 AS id"}
  - {name: b, type: sql, query: "SELECT 1 AS id"}
transform: [{name: j, type: join, input: a, right: b, on: [id]}]
load: [{type: temp, table: t}]
""")
    assert ("main.b", "main.j") in _edges(dag, "join")
    assert ("main.a", "main.j") in _edges(dag, "input")


def test_a_name_inside_another_identifier_is_not_a_view_edge():
    dag = _dag("""
name: w
extract:
  - {name: a, type: sql, query: "SELECT 1 AS x"}
  - {name: other, type: sql, query: "SELECT 1 AS x"}
transform: [{name: q, type: sql, query: "SELECT a.x FROM a JOIN db.other_table ON true"}]
load: [{type: temp, table: t}]
""")
    assert _edges(dag, "view") == {("main.a", "main.q")}


def test_jobs_of_the_same_step_are_not_linked_by_a_temp_table():
    dag = _dag("""
name: w
jobs:
  - parallel:
      - name: writer
        extract: [{name: a, type: sql, query: "SELECT 1"}]
        load: [{type: temp, table: t}]
      - name: other
        extract: [{name: b, type: sql, query: "SELECT 1"}]
        load: [{type: temp, table: u}]
  - name: reader
    extract: [{name: c, type: temp, table: t}]
    load: [{type: temp, table: v}]
""")
    assert _edges(dag, "temp") == {("writer.load_1", "reader.c")}
