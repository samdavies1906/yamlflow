"""Spark session settings."""

from yamlflow.engine.session import build_conf


def test_build_conf_extra_wins(monkeypatch, tmp_path):
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    (tmp_path / "a.jar").write_text("")
    monkeypatch.setenv("YAMLFLOW_JARS_DIR", str(tmp_path))
    conf = build_conf({"spark.hadoop.fs.s3.impl": "custom", "x.flag": True})
    assert conf["spark.hadoop.fs.s3.impl"] == "custom"
    assert conf["x.flag"] == "true"
    assert conf["spark.jars"].endswith("a.jar")
    assert conf["spark.scheduler.mode"] == "FAIR"
