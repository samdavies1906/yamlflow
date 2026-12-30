"""WorkflowResult: the summary, and looking up outputs (no Spark: outputs are stand-ins)."""

import pytest

from yamlflow.engine.results import JobRun, StageRun, WorkflowResult
from yamlflow.model.workflow import WorkflowConfig

WF = WorkflowConfig.model_validate(
    {
        "name": "w",
        "jobs": [
            {
                "name": "first",
                "extract": [{"name": "src", "type": "sql", "query": "SELECT 1"}],
                "load": [{"type": "temp", "table": "shared"}],
            },
            {
                "name": "second",
                "extract": [
                    {"name": "a", "type": "temp", "table": "shared"},
                    {"name": "b", "type": "sql", "query": "SELECT 2"},
                ],  # two extracts, no transform: no single output
                "load": [{"type": "temp", "table": "out"}],
            },
        ],
    }
)


def result(**statuses):
    return WorkflowResult(
        workflow=WF,
        outputs={"first.src": "first-output", "second.a": "a", "second.b": "b"},
        temp_tables={"shared": "shared-table"},
        runs=[
            StageRun("first", "src", "extract", "sql", 1.25, rows=1234),
            StageRun("first", "load_1", "load", "temp", 0.5),
        ],
        jobs={n: JobRun(n, s, seconds=2.0) for n, s in statuses.items()},
    )


def test_summary_has_a_line_per_job_and_stage():
    lines = result(first="succeeded").summary().splitlines()
    assert lines[0] == "first  [succeeded]  2.00s"
    assert lines[1].split() == ["extract", "src", "sql", "1,234", "1.25s"]
    assert lines[2].split() == ["load", "load_1", "temp", "0.50s"]  # no row count


def test_summary_leaves_out_jobs_that_did_not_run():
    assert "second" not in result(first="succeeded").summary()


def test_output_is_the_jobs_last_stage():
    assert result().output("first") == "first-output"


def test_output_of_a_job_without_one_output_stage_is_an_error():
    with pytest.raises(KeyError, match="has no single output stage"):
        result().output("second")


def test_final_is_the_last_succeeded_jobs_output():
    assert result(first="succeeded", second="failed").final == "first-output"


def test_final_is_none_when_the_last_job_has_no_single_output():
    assert result(first="succeeded", second="succeeded").final is None


def test_final_is_none_when_nothing_succeeded():
    assert result(first="failed").final is None


@pytest.mark.parametrize(
    ("key", "expected"), [("first.src", "first-output"), ("shared", "shared-table")]
)
def test_lookup_by_stage_or_temp_table(key, expected):
    assert result()[key] == expected


def test_lookup_of_an_unknown_name_says_how_to_name_a_stage():
    with pytest.raises(KeyError, match="use 'job.stage' for stages"):
        result()["src"]
