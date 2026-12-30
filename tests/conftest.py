import os
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))  # so `helpers.*` is importable by python stages


def _have_spark() -> bool:
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return False
    return bool(os.environ.get("JAVA_HOME") or shutil.which("java"))


requires_spark = pytest.mark.skipif(
    not _have_spark(), reason="needs pyspark + Java (run in docker)"
)


@pytest.fixture(scope="session")
def spark():
    if not _have_spark():
        pytest.skip("needs pyspark + Java (run in docker)")
    from pyspark.sql import SparkSession

    from yamlflow.engine.session import build_conf
    from yamlflow.stages.iceberg import ICEBERG_EXTENSIONS, CatalogConfig, catalog_conf

    # Same conf the framework would build (S3A endpoint, jars) + Iceberg with a local catalog.
    builder = SparkSession.builder.master("local[2]").appName("yamlflow-tests")
    conf = build_conf(
        {
            "spark.sql.extensions": ICEBERG_EXTENSIONS,
            "spark.eventLog.enabled": "false",  # keep test sessions out of the history server
            **catalog_conf("local", CatalogConfig(type="hadoop", warehouse=str(_WAREHOUSE))),
        }
    )
    if not _iceberg_jar_available():
        conf = {k: v for k, v in conf.items() if "iceberg" not in v.lower() and "catalog" not in k}
    conf.update(
        {
            "spark.sql.shuffle.partitions": "2",
            "spark.ui.enabled": "false",
            "spark.sql.session.timeZone": "UTC",
        }
    )
    for k, v in conf.items():
        builder = builder.config(k, v)
    session = builder.getOrCreate()
    yield session
    session.stop()


_WAREHOUSE = Path(os.environ.get("TMPDIR", "/tmp")) / "yamlflow-test-warehouse"


def _iceberg_jar_available() -> bool:
    jars_dir = os.environ.get("YAMLFLOW_JARS_DIR")
    return bool(jars_dir) and any(Path(jars_dir).glob("iceberg-spark-runtime-*.jar"))


@pytest.fixture(scope="module")
def iceberg_spark(spark):
    """The session with a fresh, empty local Iceberg warehouse for each test module."""
    if not _iceberg_jar_available():
        pytest.skip("iceberg runtime jar not available (run in docker)")
    try:  # drop the last module's tables, so Spark forgets them too
        for t in spark.sql("SHOW TABLES IN local.db").collect():
            spark.sql(f"DROP TABLE IF EXISTS local.db.{t.tableName}")
    except Exception:  # no warehouse yet: nothing to drop
        pass
    shutil.rmtree(_WAREHOUSE, ignore_errors=True)
    return spark


@pytest.fixture
def write_yaml(tmp_path):
    def _write(text: str, name: str = "workflow.yaml") -> Path:
        p = tmp_path / name
        p.write_text(text)
        return p

    return _write
