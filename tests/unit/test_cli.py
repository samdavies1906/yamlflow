"""The `yamlflow` command: each subcommand, without Spark or a server.

`run` gets a stand-in start_workflow and `designer` a stand-in uvicorn, so these tests
check what the command does with its arguments, not the engine (tested elsewhere).
"""

import json
import sys
import types
from pathlib import Path

import pytest

from yamlflow import __version__
from yamlflow.cli import main

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"

WORKFLOW = """
name: wf
jobs:
  - name: one
    extract: [{name: a, type: sql, query: "SELECT 1"}]
    load: [{type: temp, table: t}]
  - parallel:
      - name: two
        extract: [{name: b, type: temp, table: t}]
        load: [{type: temp, table: u}]
      - name: three
        extract: [{name: c, type: temp, table: t}]
        transform: [{type: limit, n: 1}]
        load: [{type: temp, table: v}]
"""


@pytest.fixture
def workflow(write_yaml):
    return write_yaml(WORKFLOW)


# ------------------------------------------------------------------ validate


def test_validate_prints_the_steps_and_ok(workflow, capsys):
    assert main(["validate", str(workflow)]) == 0
    out = capsys.readouterr().out
    assert "step 1:\n    job one: 1 extract, 0 transform, 1 load" in out
    assert "step 2 (in parallel):" in out and "job three: 1 extract, 1 transform, 1 load" in out
    assert out.strip().endswith("OK: wf (3 jobs in 2 steps)")


def test_validate_fills_variables(write_yaml, capsys):
    wf = write_yaml(WORKFLOW.replace("name: wf", "name: ${NAME}"))
    assert main(["validate", str(wf), "--var", "NAME=from_cli"]) == 0
    assert "OK: from_cli" in capsys.readouterr().out


def test_validate_warns_about_a_different_engine_stamp(write_yaml, capsys):
    assert main(["validate", str(write_yaml(WORKFLOW + "engine: 0.0.1\n"))]) == 0
    err = capsys.readouterr().err
    assert err.startswith("warning:") and "0.0.1" in err and __version__ in err


def test_validate_reports_errors_and_fails(write_yaml, capsys):
    bad = write_yaml(WORKFLOW.replace("type: limit, n: 1", "type: limit"))
    assert main(["validate", str(bad)]) == 1
    assert "error:" in capsys.readouterr().err


def test_a_var_without_equals_is_refused(workflow):
    with pytest.raises(SystemExit, match="--var expects KEY=VALUE, got 'NAME'"):
        main(["validate", str(workflow), "--var", "NAME"])


@pytest.mark.parametrize("example", sorted(p.name for p in EXAMPLES.glob("*.yaml")))
def test_every_example_validates_from_the_command_line(example, capsys):
    assert main(["validate", str(EXAMPLES / example)]) == 0


# ------------------------------------------------------------------ run


class FakeResult:
    def __init__(self):
        self.final = types.SimpleNamespace(show=self._show)
        self.spark = types.SimpleNamespace(stop=self._stop)
        self.shown = self.stopped = None

    def _show(self, n, truncate):
        self.shown = n

    def _stop(self):
        self.stopped = True

    def summary(self):
        return "one  [succeeded]  0.10s"


@pytest.fixture
def fake_run(monkeypatch):
    calls = {}
    result = FakeResult()

    def start_workflow(config, variables, jobs=None, spark_conf=None, post_actions=True):
        calls.update(
            config=config,
            variables=variables,
            jobs=jobs,
            spark_conf=spark_conf,
            post_actions=post_actions,
        )
        if calls.get("raise"):
            raise calls["raise"]
        return result

    monkeypatch.setattr("yamlflow.engine.run.start_workflow", start_workflow)
    return calls, result


def test_run_passes_vars_jobs_and_spark_conf(fake_run, workflow):
    calls, _ = fake_run
    args = ["run", str(workflow), "--var", "A=1", "--job", "two", "--job", "three"]
    assert main([*args, "--conf", "spark.sql.shuffle.partitions=8"]) == 0
    assert calls == {
        "config": str(workflow),
        "variables": {"A": "1"},
        "jobs": ["two", "three"],
        "spark_conf": {"spark.sql.shuffle.partitions": "8"},
        "post_actions": True,
    }


def test_run_can_skip_post_actions(fake_run, workflow):
    calls, _ = fake_run
    main(["run", str(workflow), "--skip-post-actions"])
    assert calls["post_actions"] is False


@pytest.mark.parametrize("from_env", [False, True], ids=["flag", "env"])
def test_run_sends_a_failure_alert_then_fails(fake_run, workflow, monkeypatch, from_env):
    from yamlflow.errors import StageError

    calls, _ = fake_run
    calls["raise"] = StageError("load", "boom")
    sent = []
    monkeypatch.setattr(
        "yamlflow.actions.notify_failure",
        lambda topic, exc, workflow=None: sent.append((topic, exc, workflow)),
    )
    topic = "arn:aws:sns:eu-west-1:123456789012:ops"
    args = ["run", str(workflow)]
    if from_env:
        monkeypatch.setenv("YAMLFLOW_ALERT_TOPIC", topic)
    else:
        args += ["--alert-topic", topic]
    assert main(args) == 1
    assert sent == [(topic, calls["raise"], workflow.stem)]


def test_run_runs_every_job_by_default(fake_run, workflow):
    calls, _ = fake_run
    main(["run", str(workflow)])
    assert calls["jobs"] is None


def test_run_prints_the_summary_and_stops_spark(fake_run, workflow, capsys):
    _, result = fake_run
    main(["run", str(workflow)])
    assert "one  [succeeded]" in capsys.readouterr().out and result.stopped


def test_run_show_prints_rows_of_the_result(fake_run, workflow):
    _, result = fake_run
    main(["run", str(workflow), "--show", "5"])
    assert result.shown == 5


def test_a_bad_conf_is_refused(fake_run, workflow):
    with pytest.raises(SystemExit, match="--conf expects KEY=VALUE"):
        main(["run", str(workflow), "--conf", "spark.x"])


# ------------------------------------------------------------------ stages / schema / docs


def test_stages_lists_every_category_and_type(capsys):
    assert main(["stages"]) == 0
    out = capsys.readouterr().out
    assert all(f"{c}:" in out for c in ("extract", "transform", "load"))
    assert "  keep_columns     Keep only the listed columns and drop all others." in out


def test_schema_prints_the_catalog_as_json(capsys):
    assert main(["schema"]) == 0
    catalog = json.loads(capsys.readouterr().out)
    assert catalog["version"] == __version__ and set(catalog["stages"]) >= {"extract", "load"}


def test_docs_writes_the_site(tmp_path, capsys):
    assert main(["docs", "--out", str(tmp_path / "site")]) == 0
    assert (tmp_path / "site" / "index.html").exists()
    assert "files to" in capsys.readouterr().out


# ------------------------------------------------------------------ designer


@pytest.fixture
def fake_uvicorn(monkeypatch):
    calls = {}
    monkeypatch.setitem(
        sys.modules, "uvicorn", types.SimpleNamespace(run=lambda *a, **k: calls.update(k, app=a[0]))
    )
    monkeypatch.delenv("YAMLFLOW_ENGINES", raising=False)
    monkeypatch.delenv("YAMLFLOW_DEFAULT_ENGINE", raising=False)
    return calls


def test_designer_serves_the_app(fake_uvicorn):
    assert main(["designer", "--port", "9001"]) == 0
    assert fake_uvicorn["app"] == "yamlflow.designer.app:create_app"
    assert (fake_uvicorn["port"], fake_uvicorn["reload"], fake_uvicorn["factory"]) == (
        9001,
        False,
        True,
    )


def test_designer_engines_reach_the_app_through_the_environment(fake_uvicorn):
    import os

    main(
        [
            "designer",
            "--engine",
            "1.5.0=self",
            "--engine",
            "1.4.0=http://old:8000",
            "--default-engine",
            "1.4.0",
        ]
    )
    assert os.environ["YAMLFLOW_ENGINES"] == "1.5.0=self,1.4.0=http://old:8000"
    assert os.environ["YAMLFLOW_DEFAULT_ENGINE"] == "1.4.0"


def test_designer_rejects_a_bad_engine_list_before_starting(fake_uvicorn):
    with pytest.raises(ValueError, match="write LABEL=URL"):
        main(["designer", "--engine", "http://old:8000"])
    assert not fake_uvicorn


def test_designer_without_its_extra_says_how_to_install_it(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "uvicorn", None)  # import fails
    assert main(["designer"]) == 1
    assert "uv sync --extra designer" in capsys.readouterr().err
