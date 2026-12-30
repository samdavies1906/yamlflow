"""Building jobs before Spark starts: every problem found, all at once."""

import pytest

from yamlflow import validate_workflow
from yamlflow.errors import ConfigError
from yamlflow.model.loader import parse_workflow
from yamlflow.stages.registry import available_stages


def test_builtin_stages_registered():
    stages = available_stages()
    assert {"s3", "database", "iceberg", "api", "sql", "python", "temp"} <= set(stages["extract"])
    assert {"sql", "join", "validate", "python", "aggregate"} <= set(stages["transform"])
    assert {"s3", "database", "iceberg", "python", "temp"} <= set(stages["load"])


def test_unknown_stage_type_hints_other_section(write_yaml):
    p = write_yaml("name: wf\nextract: [{name: a, type: teleport}]\nload: [{type: temp, table: t}]")
    with pytest.raises(ConfigError, match="unknown extract type 'teleport'"):
        validate_workflow(p)
    p = write_yaml(
        "name: wf\nextract: [{name: a, type: join}]\nload: [{type: temp, table: t}]", "w2.yaml"
    )
    with pytest.raises(ConfigError, match="exists under transform"):
        validate_workflow(p)


def test_option_typo_is_caught_before_spark(write_yaml):
    p = write_yaml(
        "name: wf\nextract: [{name: a, type: s3, format: csv, pth: x}]\nload: [{type: temp, table: t}]"
    )
    with pytest.raises(ConfigError, match="path"):
        validate_workflow(p)


def test_wiring_errors_caught_before_spark(write_yaml):
    p = write_yaml(
        """
name: wf
extract:
  - {name: a, type: sql, query: "select 1"}
  - {name: b, type: sql, query: "select 2"}
transform: [{type: filter, condition: "true"}]
load: [{type: temp, table: t}]
"""
    )
    with pytest.raises(ConfigError, match="set `input:` to pick one"):
        validate_workflow(p)


def test_load_needs_input_when_several_extracts_and_no_transforms(write_yaml):
    p = write_yaml(
        """
name: wf
extract:
  - {name: a, type: sql, query: "select 1"}
  - {name: b, type: sql, query: "select 2"}
load: [{type: temp, table: t}]
"""
    )
    with pytest.raises(ConfigError, match="so set `input:`"):
        validate_workflow(p)


def test_all_problems_reported_and_no_bogus_wiring_error(tmp_path):
    """Bad options don't hide input-count errors, and don't cause bogus wiring errors."""
    from yamlflow.engine.build import build_jobs
    from yamlflow.errors import ConfigError

    text = """
name: w
jobs:
  - name: j
    extract:
      - {name: api_1, type: api}
      - {name: database_1, type: database}
    transform:
      - {type: rename, input: [api_1, database_1]}
    load:
      - {type: local, input: [api_1, database_1, transform_1], format: csv, path: /tmp/x}
"""
    with pytest.raises(ConfigError) as exc:
        build_jobs(parse_workflow(text, {}))
    problems = exc.value.problems
    assert "job 'j': extract 'api_1' (api): url: Field required" in problems
    assert any("(rename): takes exactly 1 input, got 2; to combine" in p for p in problems)
    assert any("(rename): columns: Field required" in p for p in problems)
    assert any("(local): takes exactly 1 input, got 3; a load writes one" in p for p in problems)
