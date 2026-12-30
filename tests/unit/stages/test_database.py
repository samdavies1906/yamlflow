"""Database stages: inline connections and adapters."""

import pytest

from yamlflow import validate_workflow
from yamlflow.errors import ConfigError
from yamlflow.stages.database.adapters import Connection


def test_connections_are_inline_only(write_yaml):
    p = write_yaml(
        """
name: wf
extract: [{name: a, type: database, connection: shop_db, table: t}]
load: [{type: temp, table: t}]
"""
    )
    with pytest.raises(ConfigError, match="connection: Input should be a valid dictionary"):
        validate_workflow(p)


@pytest.mark.parametrize(
    ("adapter", "url", "driver"),
    [
        ("postgres", "jdbc:postgresql://h:5432/d", "org.postgresql.Driver"),
        ("mysql", "jdbc:mysql://h:3306/d", "com.mysql.cj.jdbc.Driver"),
        (
            "sqlserver",
            "jdbc:sqlserver://h:1433;databaseName=d",
            "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        ),
        ("oracle", "jdbc:oracle:thin:@//h:1521/d", "oracle.jdbc.OracleDriver"),
    ],
)
def test_adapters_build_urls(adapter, url, driver):
    c = Connection(adapter=adapter, host="h", database="d", user="u", password="s3cret")
    opts = c.jdbc_options()
    assert opts["url"] == url and opts["driver"] == driver and opts["password"] == "s3cret"
    assert "s3cret" not in repr(c)  # passwords are masked in logs/errors


def test_unknown_adapter():
    with pytest.raises(ValueError, match="unknown database adapter"):
        Connection(adapter="excel", host="h")


def test_database_sql_blocks_cannot_use_this(write_yaml):
    p = write_yaml("""
name: wf
extract: [{name: a, type: sql, query: "SELECT 1 AS id"}]
load:
  - type: database
    connection: {adapter: postgres, host: h, database: d}
    table: t
    pre_sql: ["DELETE FROM t WHERE id IN (SELECT id FROM __THIS__)"]
""")
    with pytest.raises(ConfigError, match="__THIS__ only works in Spark SQL"):
        validate_workflow(p)


# ------------------------------------------------------------------ mode: merge
@pytest.mark.parametrize(
    ("adapter", "expected"),
    [
        (
            "postgres",
            [
                'MERGE INTO s.t AS t USING s.stg AS s ON (t."id" = s."id") '
                'WHEN MATCHED THEN UPDATE SET "v" = s."v" '
                'WHEN NOT MATCHED THEN INSERT ("id", "v") VALUES (s."id", s."v")'
            ],
        ),
        (
            "oracle",
            [
                'MERGE INTO s.t t USING s.stg s ON (t."id" = s."id") '
                'WHEN MATCHED THEN UPDATE SET "v" = s."v" '
                'WHEN NOT MATCHED THEN INSERT ("id", "v") VALUES (s."id", s."v")'
            ],
        ),
        (
            "mysql",
            [
                "UPDATE s.t t JOIN s.stg s ON t.`id` = s.`id` SET t.`v` = s.`v`",
                "INSERT INTO s.t (`id`, `v`) SELECT s.`id`, s.`v` FROM s.stg s "
                "LEFT JOIN s.t t ON t.`id` = s.`id` WHERE t.`id` IS NULL",
            ],
        ),
    ],
)
def test_merge_sql_per_adapter(adapter, expected):
    from yamlflow.stages.database.adapters import Connection

    impl = Connection(adapter=adapter, host="h", database="d").impl
    assert impl.merge_sql("s.t", "s.stg", ["id", "v"], ["id"]) == expected


def test_sqlserver_merge_ends_with_a_semicolon_and_keys_only_skip_update():
    from yamlflow.stages.database.adapters import Connection

    impl = Connection(adapter="sqlserver", host="h").impl
    (sql,) = impl.merge_sql("t", "stg", ["id"], ["id"])
    assert sql.endswith(";") and "WHEN MATCHED" not in sql


def test_staging_table_sits_next_to_the_target():
    from yamlflow.stages.database.stage import staging_name

    a, b = staging_name("reporting.daily_revenue"), staging_name("reporting.daily_revenue")
    assert a.startswith("reporting.daily_revenue_stg_") and a != b
    assert len(staging_name("x" * 100)) <= 53


@pytest.mark.parametrize(
    ("load", "match"),
    [
        ("mode: merge", "merge_keys.* is required when .mode. is merge"),
        ("mode: append, merge_keys: [id]", "merge_keys.* only applies when .mode. is merge"),
    ],
    ids=["merge-needs-keys", "keys-only-with-merge"],
)
def test_merge_options_are_checked(write_yaml, load, match):
    from yamlflow import validate_workflow
    from yamlflow.errors import ConfigError

    conn = "connection: {adapter: postgres, host: h, database: d}"
    p = write_yaml(
        "name: wf\nextract: [{name: a, type: sql, query: 'select 1'}]\n"
        f"load: [{{type: database, table: t, {conn}, {load}}}]"
    )
    with pytest.raises(ConfigError, match=match):
        validate_workflow(p)
