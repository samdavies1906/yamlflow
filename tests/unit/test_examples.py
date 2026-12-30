"""Every example workflow validates, and runs its jobs in the steps it describes."""

from pathlib import Path

import pytest

from yamlflow import validate_workflow

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"

STEPS = {
    "earthquakes_pipeline.yaml": [["quakes"], ["daily_summary", "strongest"]],
    "orders_pipeline.yaml": [
        ["orders_etl", "customers_etl"],
        ["enrich_orders"],
        ["daily_revenue", "customer_summary"],
    ],
    "local_pipeline.yaml": [["clean_orders"], ["daily_revenue", "revenue_by_country"]],
    "pokemon_pipeline.yaml": [["pokedex"], ["type_summary"]],
}


def test_every_example_is_listed():
    assert sorted(p.name for p in EXAMPLES.glob("*.yaml")) == sorted(STEPS)


@pytest.mark.parametrize("name", sorted(STEPS))
def test_example_validates_into_its_steps(name):
    wf = validate_workflow(EXAMPLES / name)  # every stage's options too, before Spark
    assert [[j.name for j in step] for step in wf.step_jobs()] == STEPS[name]
