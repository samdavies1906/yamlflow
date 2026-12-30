"""Designer YAML handling: parse, render and validate with the engine's code."""

from pathlib import Path

import pytest

pytest.importorskip("fastapi")


EXAMPLE = Path(__file__).resolve().parents[3] / "examples" / "orders_pipeline.yaml"


def test_example_round_trips(client):
    parsed = client.post("/api/parse", json={"yaml": EXAMPLE.read_text()}).json()
    assert parsed["ok"]
    wf = parsed["workflow"]
    assert [j["name"] for j in wf["jobs"][0]["parallel"]] == ["orders_etl", "customers_etl"]
    out = client.post("/api/render", json={"workflow": wf}).json()
    assert out["ok"], out["errors"]
    assert out["graph"]["waves"] == [
        ["orders_etl", "customers_etl"],
        ["enrich_orders"],
        ["daily_revenue", "customer_summary"],
    ]
    assert "  - parallel:\n      - name: orders_etl" in out["yaml"]
    assert out["graph"]["temp_tables"]["enriched_orders"]["readers"] == [
        "daily_revenue",
        "customer_summary",
    ]
    # Rendering the rendered file again is stable.
    again = client.post("/api/parse", json={"yaml": out["yaml"]}).json()["workflow"]
    assert client.post("/api/render", json={"workflow": again}).json()["yaml"] == out["yaml"]


def test_render_orders_keys_prunes_empties_and_flattens_options(client):
    wf = {
        "jobs": [
            {
                "load": [{"table": "t", "type": "temp", "cache": True}],
                "extract": [
                    {"type": "sql", "query": "select 1\nfrom x", "name": "a", "description": ""}
                ],
                "name": "j",
                "transform": [],
            }
        ],
        "name": "w",
    }
    out = client.post("/api/render", json={"workflow": wf}).json()
    assert out["ok"], out["errors"]
    assert out["yaml"] == (
        "name: w\n"
        "jobs:\n"
        "  - name: j\n"
        "    extract:\n"
        "      - name: a\n"
        "        type: sql\n"
        "        query: |\n"
        "          select 1\n"
        "          from x\n"
        "    load:\n"
        "      - type: temp\n"
        "        table: t\n"
        "        cache: true\n"
    )


def test_validation_reports_engine_errors(client):
    bad = "name: w\njobs:\n  - name: j\n    extract: [{name: a, type: temp, table: nope}]\n    load: [{type: temp, table: t}]\n"
    out = client.post("/api/validate", json={"yaml": bad}).json()
    assert not out["ok"]
    assert "no job loads it" in out["errors"][0]


def test_validation_without_env_or_user_code(client, monkeypatch):
    """The designer doesn't have the runtime env vars or the user's Python packages."""
    monkeypatch.delenv("PG_PASSWORD", raising=False)
    text = """
name: w
extract:
  - {name: a, type: python, callable: "not_installed.module:fn"}
  - {name: b, type: database, connection: {adapter: postgres, host: h, password: "${PG_PASSWORD}"}, table: t}
transform: [{type: union, input: [a, b]}]
load: [{type: temp, table: t}]
"""
    out = client.post("/api/validate", json={"yaml": text}).json()
    assert out["ok"], out["errors"]


def test_render_reports_actual_default_inputs(client):
    """The designer shows which stage a stage really reads, computed by the engine."""
    wf = {
        "name": "w",
        "jobs": [
            {
                "name": "j",
                "extract": [
                    {"name": "a", "type": "sql", "query": "SELECT 1"},
                    {"name": "b", "type": "sql", "query": "SELECT 2"},
                ],
                "transform": [
                    {"type": "filter", "condition": "x"},  # no default: two extracts
                    {"type": "join", "input": "a", "right": "b", "on": ["id"]},
                    {"type": "filter", "condition": "y"},  # previous transform
                    {"type": "sql", "query": "SELECT 3"},  # sql: previous stage, for __THIS__
                ],
                "load": [{"type": "temp", "table": "t"}],
            }
        ],
    }
    out = client.post("/api/render", json={"workflow": wf}).json()
    plan = out["inputs"][0]
    assert plan["transform"] == [[], ["a"], ["transform_2"], ["transform_3"]]
    assert plan["load"] == [["transform_4"]]
    assert not out["ok"]  # the first filter has no input; the plan is still reported
