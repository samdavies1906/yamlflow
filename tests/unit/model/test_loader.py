import pytest

from yamlflow.errors import ConfigError
from yamlflow.model.loader import interpolate, load_workflow, parse_workflow

MINIMAL = """
name: wf
extract:
  - name: src
    type: sql
    query: "SELECT '${BUCKET:-default-bucket}/raw' AS p"
load: [{type: temp, table: out}]
"""


def _query(wf):
    return wf.jobs[0].extract[0].options["query"]


def test_env_references_resolve_with_defaults(monkeypatch):
    monkeypatch.delenv("BUCKET", raising=False)
    assert _query(parse_workflow(MINIMAL)) == "SELECT 'default-bucket/raw' AS p"


def test_env_beats_default_and_override_beats_env(monkeypatch):
    monkeypatch.setenv("BUCKET", "from-env")
    assert _query(parse_workflow(MINIMAL)) == "SELECT 'from-env/raw' AS p"
    assert _query(parse_workflow(MINIMAL, {"BUCKET": "from-cli"})) == "SELECT 'from-cli/raw' AS p"


def test_undefined_variable_is_an_error():
    with pytest.raises(ConfigError, match=r"undefined variable \$\{NOPE\}"):
        interpolate({"a": "${NOPE}"}, {})


def test_escape_and_type_preservation():
    out = interpolate({"n": "${n}", "s": "x-${n}", "lit": "$${spark_var}"}, {"n": 4})
    assert out == {"n": 4, "s": "x-4", "lit": "${spark_var}"}


def test_unknown_input_reference_rejected():
    with pytest.raises(ConfigError, match="'zzz', which is not a stage of this job"):
        parse_workflow(
            """
name: wf
extract: [{name: a, type: sql, query: "select 1"}]
transform: [{type: filter, input: zzz, condition: "true"}]
load: [{type: temp, table: out}]
"""
        )


def test_bad_stage_name_rejected():
    with pytest.raises(ConfigError, match="valid identifier"):
        parse_workflow('name: wf\nextract: [{name: "bad-name", type: sql}]')


def test_missing_file():
    with pytest.raises(ConfigError, match="not found"):
        load_workflow("/no/such/file.yaml")


def test_load_from_local_path(write_yaml):
    assert load_workflow(write_yaml(MINIMAL)).name == "wf"


def test_load_from_s3(monkeypatch):
    calls = {}

    class Body:
        def read(self):
            return MINIMAL.encode()

    class Client:
        def get_object(self, Bucket, Key):
            calls.update(bucket=Bucket, key=Key)
            return {"Body": Body()}

    import boto3

    monkeypatch.setattr(boto3, "client", lambda service: Client())
    wf = load_workflow("s3://cfg-bucket/path/to/wf.yaml")
    assert wf.name == "wf"
    assert calls == {"bucket": "cfg-bucket", "key": "path/to/wf.yaml"}


def test_yaml12_booleans():
    wf = parse_workflow(
        """
name: wf
description: NO
extract: [{name: x, type: sql, query: "select 1 id"}]
transform: [{type: join, on: [id], right: x}]
load: [{type: temp, table: out}]
"""
    )
    assert wf.description == "NO"
    assert "on" in wf.jobs[0].transform[0].options
