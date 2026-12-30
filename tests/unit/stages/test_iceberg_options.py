"""Iceberg options and inline catalogs (no Spark)."""

import pytest

from yamlflow import validate_workflow
from yamlflow.errors import ConfigError
from yamlflow.model.loader import parse_workflow
from yamlflow.stages.iceberg import CatalogConfig, catalog_conf


def test_iceberg_table_must_be_fully_qualified(write_yaml):
    p = write_yaml(
        """
name: wf
extract: [{name: a, type: iceberg, table: db.t}]
load: [{type: temp, table: t}]
"""
    )
    with pytest.raises(ConfigError, match="<catalog>.<namespace>.<table>"):
        validate_workflow(p)


def test_inline_catalogs_feed_the_session_and_must_agree():
    from yamlflow.engine.build import build_jobs, stage_conf

    def jobs(second_warehouse):
        return build_jobs(
            parse_workflow(
                f"""
name: wf
extract:
  - {{name: a, type: iceberg, table: lake.db.t, catalog: {{type: hadoop, warehouse: /w}}}}
load:
  - {{type: iceberg, table: lake.db.u, catalog: {{type: hadoop, warehouse: {second_warehouse}}}}}
"""
            )
        )

    conf = stage_conf(jobs("/w"))
    assert conf["spark.sql.catalog.lake.type"] == "hadoop"
    assert conf["spark.sql.catalog.lake.warehouse"] == "/w"
    assert "IcebergSparkSessionExtensions" in conf["spark.sql.extensions"]
    with pytest.raises(ConfigError, match="spark.sql.catalog.lake.warehouse"):
        stage_conf(jobs("/other"))


def test_merge_requires_keys(write_yaml):
    p = write_yaml(
        """
name: wf
extract: [{name: a, type: sql, query: "select 1 id"}]
load: [{type: iceberg, table: c.db.t, mode: merge}]
"""
    )
    with pytest.raises(ConfigError, match="merge_keys"):
        validate_workflow(p)


def test_glue_catalog_conf_uses_mock_endpoint(monkeypatch):
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://moto:5000")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    conf = catalog_conf("glue", CatalogConfig(type="glue", warehouse="s3a://wh/ice"))
    assert conf["spark.sql.catalog.glue.catalog-impl"] == "org.apache.iceberg.aws.glue.GlueCatalog"
    assert conf["spark.sql.catalog.glue.glue.endpoint"] == "http://moto:5000"
    assert conf["spark.sql.catalog.glue.s3.endpoint"] == "http://moto:5000"
    assert conf["spark.sql.catalog.glue.warehouse"] == "s3://wh/ice"
