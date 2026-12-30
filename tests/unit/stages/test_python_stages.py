"""Python stages on a real local SparkSession."""

import pytest

from yamlflow import start_workflow
from yamlflow.errors import StageError


def test_python_extract_transform_load(spark, write_yaml):
    from helpers import RECORDED

    wf = write_yaml("""
name: t
extract: [{name: nums, type: python, callable: "helpers.custom_stages:make_numbers", kwargs: {n: 3}}]
transform: [{type: python, callable: "helpers.custom_stages:add_flag", kwargs: {value: 7}}]
load: [{type: python, callable: "helpers.custom_stages:record_load", kwargs: {sink: py}}]
""")
    start_workflow(wf, spark=spark)
    assert RECORDED["py"]["rows"] == [(0, 7), (1, 7), (2, 7)]


def test_python_stage_must_return_dataframe(spark, write_yaml):
    wf = write_yaml("""
name: t
extract: [{name: a, type: sql, query: "SELECT 1 AS x"}]
transform: [{type: python, callable: "helpers.custom_stages:not_a_dataframe"}]
load: [{type: temp, table: out}]
""")
    with pytest.raises(StageError, match="not DataFrame"):
        start_workflow(wf, spark=spark)


# ------------------------------------------------------------------ finding the function (no Spark)


@pytest.mark.parametrize("path", ["os.path:join", "os.path.join"], ids=[":", "."])
def test_callable_can_be_written_with_a_colon_or_a_dot(path):
    import os.path

    from yamlflow.stages.python import import_callable

    assert import_callable(path) is os.path.join


@pytest.mark.parametrize(
    ("path", "message"),
    [
        ("add_flag", "must look like 'package.module:function'"),
        ("no_such_module:f", "cannot import 'no_such_module:f'"),
        ("os.path:no_such_function", "cannot import"),
        ("os:sep", "'os:sep' is not callable"),
    ],
    ids=["no-module", "missing-module", "missing-function", "not-callable"],
)
def test_a_callable_that_cannot_be_used_is_an_error(path, message):
    from yamlflow.errors import ConfigError
    from yamlflow.stages.python import import_callable

    with pytest.raises(ConfigError, match=message):
        import_callable(path)


def test_without_import_checks_only_the_shape_is_checked():
    """The designer validates on a server where the user's packages aren't installed."""
    from yamlflow.stages.python import CHECK_IMPORTS, PythonOptions

    token = CHECK_IMPORTS.set(False)
    try:
        assert PythonOptions(callable="not_installed.mod:f").callable == "not_installed.mod:f"
        with pytest.raises(ValueError, match="must look like"):
            PythonOptions(callable="bare")
    finally:
        CHECK_IMPORTS.reset(token)
