"""Job/stage structure: shorthand, inline options, naming, temp-table dependency graph."""

import re

import pytest

from yamlflow.errors import ConfigError
from yamlflow.model.loader import parse_workflow

TEMP = "{type: temp, table: out}"


def test_shorthand_is_one_job_named_main():
    wf = parse_workflow(
        """
name: wf
extract: [{name: a, type: sql, query: "select 1"}]
transform: [{type: filter, condition: "true"}]
load: [{type: local, format: csv, path: /tmp/x}]
"""
    )
    (job,) = wf.jobs
    assert job.name == "main"
    assert job.transform[0].name == "transform_1"
    assert job.load[0].name == "load_1"
    assert job.output_stage == "transform_1"


@pytest.mark.parametrize("missing", ["extract", "load"])
def test_a_job_is_a_full_pipeline(missing):
    sections = {
        "extract": 'extract: [{name: a, type: sql, query: "select 1"}]',
        "load": f"load: [{TEMP}]",
    }
    body = "\n".join(v for k, v in sections.items() if k != missing)
    with pytest.raises(ConfigError, match=missing):
        parse_workflow(f"name: wf\n{body}")


def test_inline_and_nested_options_merge_but_cannot_clash():
    wf = parse_workflow(
        f"name: wf\nextract: [{{name: a, type: local, format: csv, options: {{path: /x}}}}]\n"
        f"load: [{TEMP}]"
    )
    assert wf.jobs[0].extract[0].options == {"format": "csv", "path": "/x"}
    with pytest.raises(ConfigError, match="both inline and under"):
        parse_workflow(
            f"name: wf\nextract: [{{name: a, type: local, path: /y, options: {{path: /x}}}}]\n"
            f"load: [{TEMP}]"
        )


def test_extract_needs_a_name():
    with pytest.raises(ConfigError, match="needs a `name`"):
        parse_workflow(f'name: wf\nextract: [{{type: sql, query: "select 1"}}]\nload: [{TEMP}]')


def test_shorthand_and_jobs_are_exclusive():
    with pytest.raises(ConfigError, match="not both"):
        parse_workflow(
            "name: wf\nextract: [{name: a, type: sql}]\n"
            "jobs: [{name: j, extract: [{name: b, type: sql}], load: [{type: temp, table: t}]}]"
        )


JOBS = """
name: wf
jobs:
  - name: a
    extract: [{name: src, type: sql, query: "select 1 id"}]
    load: [{type: temp, table: a_out}]
  - parallel:
      - name: b
        extract: [{name: src, type: temp, table: a_out}]
        load: [{type: temp, table: b_out}]
      - name: c
        extract: [{name: src, type: iceberg, table: cat.db.written_by_a}]
        load: [{type: temp, table: c_out}]
  - name: d
    extract:
      - {name: from_b, type: temp, table: b_out}
      - {name: from_c, type: temp, table: c_out}
    transform: [{type: union, input: [from_b, from_c]}]
    load: [{type: local, format: parquet, path: /tmp/d}]
"""


def test_steps_run_in_file_order_and_parallel_groups_together():
    wf = parse_workflow(JOBS)
    assert [[j.name for j in step] for step in wf.step_jobs()] == [["a"], ["b", "c"], ["d"]]
    assert [j.name for j in wf.jobs] == ["a", "b", "c", "d"]
    assert wf.step_of("c") == 1
    # --job d also needs the jobs whose temp tables it reads, transitively.
    assert wf.upstream(["d"]) == ["a", "b", "c", "d"]
    assert wf.upstream(["b"]) == ["a", "b"]
    assert wf.upstream(["c"]) == ["c"]  # reads Iceberg, not a temp table
    assert wf.temp_readers("a_out") == ["b"]


@pytest.mark.parametrize(
    ("steps", "message"),
    [
        # reader in the same parallel step as its writer
        (
            """
  - parallel:
      - {name: w, extract: [{name: s, type: sql, query: "select 1"}], load: [{type: temp, table: t}]}
      - {name: r, extract: [{name: s, type: temp, table: t}], load: [{type: temp, table: u}]}
""",
            "'w' (which loads it) is in the same step as 'r'; move 'w' to an earlier step",
        ),
        # reader before its writer
        (
            """
  - {name: r, extract: [{name: s, type: temp, table: t}], load: [{type: temp, table: u}]}
  - {name: w, extract: [{name: s, type: sql, query: "select 1"}], load: [{type: temp, table: t}]}
""",
            "'w' (which loads it) is in a later step than 'r'",
        ),
    ],
)
def test_temp_tables_must_come_from_an_earlier_step(steps, message):
    with pytest.raises(ConfigError, match=re.escape(message)):
        parse_workflow(f"name: wf\njobs:{steps}")


def test_empty_parallel_step_rejected():
    with pytest.raises(ConfigError, match="parallel"):
        parse_workflow("name: wf\njobs:\n  - parallel: []\n")


def test_stage_names_only_need_to_be_unique_within_a_job():
    wf = parse_workflow(JOBS)  # every job has a stage called `src`
    assert all(j.extract[0].name in ("src", "from_b") for j in wf.jobs)
    with pytest.raises(ConfigError, match="used twice"):
        parse_workflow(
            """
name: wf
extract:
  - {name: a, type: sql, query: "select 1"}
  - {name: a, type: sql, query: "select 2"}
load: [{type: temp, table: t}]
"""
        )


def test_unknown_temp_table():
    with pytest.raises(ConfigError, match="no job loads it"):
        parse_workflow(
            """
name: wf
jobs:
  - {name: x, extract: [{name: s, type: temp, table: nope}], load: [{type: temp, table: t}]}
"""
        )


def test_one_writer_per_temp_table():
    with pytest.raises(ConfigError, match="exactly one writer"):
        parse_workflow(
            """
name: wf
jobs:
  - {name: x, extract: [{name: s, type: sql, query: "select 1"}], load: [{type: temp, table: t}]}
  - {name: y, extract: [{name: s, type: sql, query: "select 1"}], load: [{type: temp, table: t}]}
"""
        )


def test_inputs_must_point_backwards_within_the_job():
    with pytest.raises(ConfigError, match="comes later"):
        parse_workflow(
            """
name: wf
extract: [{name: s, type: sql, query: "select 1"}]
transform:
  - {name: t1, type: filter, input: t2, condition: "true"}
  - {name: t2, type: filter, condition: "true"}
load: [{type: temp, table: t}]
"""
        )


def test_cannot_input_another_jobs_stage():
    with pytest.raises(ConfigError, match="not a stage of this job"):
        parse_workflow(
            """
name: wf
jobs:
  - {name: a, extract: [{name: s, type: sql, query: "select 1"}], load: [{type: temp, table: t}]}
  - name: b
    extract: [{name: x, type: temp, table: t}]
    transform: [{type: union, input: [x, s]}]
    load: [{type: temp, table: t2}]
"""
        )


def test_extract_cannot_take_input():
    with pytest.raises(ConfigError, match="cannot have `input:`"):
        parse_workflow(
            """
name: wf
extract:
  - {name: s, type: sql, query: "select 1"}
  - {name: t, type: sql, input: s, query: "select 1"}
load: [{type: temp, table: x}]
"""
        )


def test_engine_stamp_warns_only_on_a_different_version():
    from yamlflow import __version__
    from yamlflow.model.loader import parse_workflow

    base = """
name: w
jobs:
  - name: j
    extract: [{ name: a, type: s3, format: csv, path: "s3://bucket/in/" }]
    load: [{ type: temp, table: y }]
"""
    assert parse_workflow(base).engine_warning() is None
    assert parse_workflow(base + f"engine: {__version__}\n").engine_warning() is None
    assert parse_workflow(base + f"engine: v{__version__}\n").engine_warning() is None
    warning = parse_workflow(base + "engine: 0.0.1\n").engine_warning()
    assert "0.0.1" in warning and __version__ in warning


STAGE = '{name: a, type: sql, query: "SELECT 1"}'
REMOVED = {
    **{
        k: (f"name: w\nextract: [{STAGE}]\nload: [{TEMP}]\n{k}: {{}}", k)
        for k in ["variables", "spark", "connections", "catalogs", "max_parallel_jobs"]
    },
    "depends_on": (
        f"name: w\njobs:\n  - {{name: j, depends_on: [x], extract: [{STAGE}], load: [{TEMP}]}}",
        "depends_on",
    ),
    "job-enabled": (
        f"name: w\njobs:\n  - {{name: j, enabled: false, extract: [{STAGE}], load: [{TEMP}]}}",
        "enabled",
    ),
    "stage-enabled": (
        f'name: w\nextract: [{{name: a, type: sql, query: "SELECT 1", enabled: false}}]\n'
        f"load: [{TEMP}]",
        "enabled",
    ),
    "api-schema": (
        f"name: w\nextract: [{{name: a, type: api, url: 'http://h', schema: 'id INT'}}]\n"
        f"load: [{TEMP}]",
        "schema",
    ),
    "s3-schema": (
        "name: w\nextract: [{name: a, type: s3, format: csv, path: 's3://b/x', schema: 'id INT'}]"
        f"\nload: [{TEMP}]",
        "schema",
    ),
}


@pytest.mark.parametrize(("snippet", "key"), REMOVED.values(), ids=REMOVED.keys())
def test_removed_options_are_rejected_by_name(write_yaml, snippet, key):
    """Options that were removed fail loudly, naming the option, rather than being ignored."""
    from yamlflow import validate_workflow

    with pytest.raises(ConfigError, match=key):
        validate_workflow(write_yaml(snippet))
