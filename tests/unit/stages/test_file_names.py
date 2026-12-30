"""Output path and file name placeholders (no Spark)."""

import pytest

from yamlflow import validate_workflow
from yamlflow.errors import ConfigError


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        ("s3://b/out/{ts:%Y/%m/%d}/", "s3://b/out/2024/07/03/"),
        ("{workflow}_{date}.csv", "orders_2024-07-03.csv"),
        ("{ts:%H%M%S}_{stage}", "140509_export"),
        ("part_{index:03d}.csv", "part_007.csv"),
        ("{{literal}}.csv", "{literal}.csv"),
    ],
    ids=["ts-format", "workflow-date", "time-stage", "index", "escaped-braces"],
)
def test_output_placeholders(template, expected):
    from datetime import UTC, datetime

    from yamlflow.stages.files import render

    ts = datetime(2024, 7, 3, 14, 5, 9, tzinfo=UTC)
    assert render(template, ts=ts, stage="export", workflow="orders", index=7) == expected


def test_unknown_placeholder_is_an_error():
    from datetime import UTC, datetime

    from yamlflow.stages.files import render

    with pytest.raises(ValueError, match="unknown placeholder"):
        render("{nope}.csv", ts=datetime.now(UTC), stage="s", workflow="w")


def test_placeholder_errors_caught_at_validation(write_yaml):
    p = write_yaml(
        """
name: wf
extract: [{name: a, type: sql, query: "select 1"}]
load: [{type: local, format: csv, path: "/tmp/{index}", file_name: x.csv}]
"""
    )
    with pytest.raises(ConfigError, match="index"):
        validate_workflow(p)


def _paths(write_yaml, extract, load):
    validate_workflow(write_yaml(f"name: wf\nextract: [{extract}]\nload: [{load}]"))


@pytest.mark.parametrize(
    ("extract", "load"),
    [
        (
            "{name: a, type: s3, format: csv, path: s3://b/in/}",
            "{type: s3, format: csv, path: s3a://b/o/}",
        ),
        (
            "{name: a, type: local, format: csv, path: ~/in.csv}",
            "{type: local, format: csv, path: out/}",
        ),
        (
            "{name: a, type: file, format: csv, path: file:///tmp/in.csv}",
            "{type: file, format: csv, path: o/}",
        ),
    ],
    ids=["s3-uris", "local-paths", "file-alias-and-file-uri"],
)
def test_each_type_accepts_its_own_paths(write_yaml, extract, load):
    _paths(write_yaml, extract, load)


@pytest.mark.parametrize(
    ("extract", "load", "hint"),
    [
        (
            "{name: a, type: s3, format: csv, path: /data/in.csv}",
            "{type: local, format: csv, path: o/}",
            "use type: local for files on this machine",
        ),
        (
            "{name: a, type: local, format: csv, path: in.csv}",
            "{type: local, format: csv, path: s3://b/o/}",
            "use type: s3 for s3:// paths",
        ),
    ],
    ids=["machine-path-on-s3", "s3-uri-on-local"],
)
def test_each_type_rejects_the_others_paths_with_a_hint(write_yaml, extract, load, hint):
    with pytest.raises(ConfigError, match=hint):
        _paths(write_yaml, extract, load)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("data/x.csv", "file://{cwd}/data/x.csv"),
        ("~/x/*.csv", "file:///home/me/x/*.csv"),  # ~ expanded, wildcards kept
        ("file:///abs/y", "file:///abs/y"),  # already a URI: unchanged
    ],
    ids=["relative", "home-and-wildcard", "file-uri"],
)
def test_local_paths_become_file_uris(monkeypatch, tmp_path, path, expected):
    from yamlflow.stages.files import to_local

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", "/home/me")
    assert to_local(path) == expected.format(cwd=tmp_path)
