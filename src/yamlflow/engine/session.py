"""Build (or adjust) the SparkSession a workflow runs on.

Workflow files hold no Spark settings: those are given at submit time, through
``spark-defaults.conf`` (``$SPARK_CONF_DIR``), ``yamlflow run --conf k=v`` /
``start_workflow(spark_conf=...)``, or by passing a session you built. Stages add what
they need themselves (``Stage.session_conf``, e.g. an inline Iceberg catalog).

Environment variables used (all optional):

``SPARK_MASTER``              master URL (otherwise spark-submit's default, ``local[*]``)
``YAMLFLOW_JARS_DIR``         every ``*.jar`` in this directory is added to ``spark.jars``
``AWS_ENDPOINT_URL``          point S3A / Glue / Iceberg S3FileIO at a mock (moto, LocalStack)
``AWS_REGION``                region for Glue and S3
``AWS_ACCESS_KEY_ID`` / ``AWS_SECRET_ACCESS_KEY``  static credentials (local mocks)

On EMR / Glue / Databricks you usually pass an existing session to
``start_workflow(spark=...)`` instead; the stages' own settings (an inline Iceberg
catalog, for example) are then applied to it at runtime.
"""

from __future__ import annotations

import contextlib
import glob
import os
from typing import TYPE_CHECKING, Any

from yamlflow.model.workflow import WorkflowConfig

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def conf_value(v: Any) -> str:
    return str(v).lower() if isinstance(v, bool) else str(v)


def s3a_conf() -> dict[str, str]:
    """S3A settings: map s3:// to S3A and honour a custom endpoint for local mocks."""
    conf = {
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3n.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    }
    endpoint = os.environ.get("AWS_ENDPOINT_URL")
    if endpoint:
        conf.update(
            {
                "spark.hadoop.fs.s3a.endpoint": endpoint,
                "spark.hadoop.fs.s3a.path.style.access": "true",
                "spark.hadoop.fs.s3a.connection.ssl.enabled": conf_value(
                    endpoint.startswith("https")
                ),
                "spark.hadoop.fs.s3a.aws.credentials.provider": (
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
                ),
                # Mock S3 servers don't implement the newer S3 checksum headers.
                "spark.hadoop.fs.s3a.checksum.validation": "false",
                "spark.hadoop.fs.s3a.change.detection.mode": "none",
            }
        )
        if region := os.environ.get("AWS_REGION"):
            conf["spark.hadoop.fs.s3a.endpoint.region"] = region
        if key := os.environ.get("AWS_ACCESS_KEY_ID"):
            conf["spark.hadoop.fs.s3a.access.key"] = key
        if secret := os.environ.get("AWS_SECRET_ACCESS_KEY"):
            conf["spark.hadoop.fs.s3a.secret.key"] = secret
    return conf


def build_conf(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Settings for a session yamlflow builds: S3A, FAIR scheduling, bundled jars, then
    ``extra`` (stage needs, then submit-time ``--conf``, which wins)."""
    conf = s3a_conf()
    # Parallel jobs/loads submit Spark actions from several threads; FAIR shares the
    # executors between them instead of running them first-come-first-served.
    conf["spark.scheduler.mode"] = "FAIR"
    if jars_dir := os.environ.get("YAMLFLOW_JARS_DIR"):
        jars = sorted(glob.glob(os.path.join(jars_dir, "*.jar")))
        if jars:
            conf["spark.jars"] = ",".join(jars)
    conf.update({k: conf_value(v) for k, v in (extra or {}).items()})
    return conf


def get_spark(workflow: WorkflowConfig, conf: dict[str, str] | None = None) -> SparkSession:
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(workflow.name)
    if master := os.environ.get("SPARK_MASTER"):
        builder = builder.master(master)
    for k, v in build_conf(conf).items():
        builder = builder.config(k, v)
    return builder.getOrCreate()


def apply_runtime_conf(spark: SparkSession, conf: dict[str, str]) -> None:
    """For a session we did not build: set what can be set at runtime.

    Catalogs can be registered on a live session; jars, packages and SQL
    extensions cannot, so those must already be configured on the cluster.
    """
    for k, v in conf.items():
        # Static configs raise on a live session; those are the cluster's job.
        with contextlib.suppress(Exception):
            if spark.conf.get(k, None) != v:
                spark.conf.set(k, v)
