"""Database adapters: turn a friendly connection block into JDBC url/driver/properties.

Add an adapter by subclassing :class:`DatabaseAdapter` and decorating it with
:func:`register_adapter`. The JDBC driver jar must be on Spark's classpath
(the Docker image ships Postgres, MySQL and SQL Server drivers).
"""

from __future__ import annotations

from typing import Any, ClassVar

from pydantic import ConfigDict, Field, SecretStr, model_validator

from yamlflow.aws_secret import AwsSecret
from yamlflow.errors import ConfigError
from yamlflow.rules import GIVEN, OneOf, RequiredWhen, RuledModel

_ADAPTERS: dict[str, type[DatabaseAdapter]] = {}


def register_adapter(*names: str):
    def deco(cls: type[DatabaseAdapter]) -> type[DatabaseAdapter]:
        for n in names:
            _ADAPTERS[n] = cls
        return cls

    return deco


def get_adapter(name: str) -> type[DatabaseAdapter]:
    try:
        return _ADAPTERS[name]
    except KeyError:
        known = ", ".join(sorted(_ADAPTERS))
        raise ConfigError(f"unknown database adapter {name!r}. Known adapters: {known}") from None


def available_adapters() -> list[str]:
    return sorted(_ADAPTERS)


class Connection(RuledModel):
    """Where the database is and how to log in.

    Give either url, or host with port and database. For the login give user and
    password, or secret to read them from AWS Secrets Manager.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)
    rules = (
        OneOf(("url",), ("host", "port", "database"), required=True),
        OneOf(("user", "password"), ("secret",)),
        RequiredWhen("host", when={"port": GIVEN}),
        RequiredWhen("host", when={"database": GIVEN}),
        # The generic adapter can't build a URL or guess a driver.
        RequiredWhen(("url", "driver"), when={"adapter": ["jdbc", "generic"]}),
    )

    adapter: str = Field(
        json_schema_extra=lambda s: s.update(enum=available_adapters())  # type: ignore[arg-type]
    )
    """Database type. Picks the JDBC driver and how the URL is built."""
    url: str | None = None
    """
    A complete JDBC URL, e.g. jdbc:postgresql://db:5432/shop. Use this or
    host/port/database.
    """
    host: str | None = None
    """Database server name or address."""
    port: int | None = None
    """Leave empty for the adapter's default port."""
    database: str | None = None
    """Database name (for Oracle, the service name)."""
    user: str | None = None
    """User to log in as."""
    password: SecretStr | None = None
    """Password for the user. Write ${ENV_VAR} to keep it out of the file. Never logged."""
    secret: AwsSecret | None = None
    """Read the user and password from AWS Secrets Manager instead of writing them here."""
    driver: str | None = None
    """JDBC driver class. Leave empty for the adapter's default."""
    properties: dict[str, Any] = {}
    """Extra JDBC connection properties, e.g. {sslmode: require}."""

    @model_validator(mode="after")
    def _check(self) -> Connection:
        if self.adapter not in _ADAPTERS:  # fail fast on typos
            raise ValueError(
                f"unknown database adapter {self.adapter!r}. "
                f"Known adapters: {', '.join(available_adapters())}"
            )
        return self

    @property
    def impl(self) -> DatabaseAdapter:
        return get_adapter(self.adapter)(self)

    def jdbc_url(self) -> str:
        return self.impl.jdbc_url()

    def credentials(self) -> tuple[str | None, SecretStr | None]:
        """User and password, from Secrets Manager when ``secret`` is set (at run time)."""
        if self.secret is not None:
            return self.secret.user(), self.secret.password()
        return self.user, self.password

    def jdbc_options(self) -> dict[str, str]:
        return self.impl.jdbc_options()


class DatabaseAdapter:
    driver: ClassVar[str]
    default_port: ClassVar[int | None] = None
    # How names are quoted, and how this database writes MERGE (mode: merge).
    quote_char: ClassVar[str] = '"'
    merge_alias: ClassVar[str] = " AS "
    merge_end: ClassVar[str] = ""

    def __init__(self, conn: Connection):
        self.conn = conn

    @property
    def port(self) -> int | None:
        return self.conn.port or self.default_port

    def build_url(self) -> str:
        raise NotImplementedError

    def jdbc_url(self) -> str:
        return self.conn.url or self.build_url()

    def jdbc_options(self) -> dict[str, str]:
        opts: dict[str, str] = {
            "url": self.jdbc_url(),
            "driver": self.conn.driver or self.driver,
        }
        user, password = self.conn.credentials()
        if user is not None:
            opts["user"] = user
        if password is not None:
            opts["password"] = password.get_secret_value()
        opts.update({k: str(v) for k, v in self.conn.properties.items()})
        return opts

    def quote(self, name: str) -> str:
        q = self.quote_char
        return q + name.replace(q, q + q) + q

    def merge_sql(
        self, target: str, staging: str, columns: list[str], keys: list[str]
    ) -> list[str]:
        """Statements that upsert ``staging`` into ``target`` on ``keys``. They run in one
        transaction. The default is SQL-standard MERGE."""
        q, a = self.quote, self.merge_alias
        on = " AND ".join(f"t.{q(k)} = s.{q(k)}" for k in keys)
        sql = f"MERGE INTO {target}{a}t USING {staging}{a}s ON ({on})"
        others = [c for c in columns if c not in keys]
        if others:
            sets = ", ".join(f"{q(c)} = s.{q(c)}" for c in others)
            sql += f" WHEN MATCHED THEN UPDATE SET {sets}"
        cols = ", ".join(q(c) for c in columns)
        vals = ", ".join(f"s.{q(c)}" for c in columns)
        sql += f" WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"
        return [sql + self.merge_end]


@register_adapter("postgres", "postgresql", "redshift-postgres")
class PostgresAdapter(DatabaseAdapter):
    """MERGE needs Postgres 15 or later."""

    driver = "org.postgresql.Driver"
    default_port = 5432

    def build_url(self) -> str:
        return f"jdbc:postgresql://{self.conn.host}:{self.port}/{self.conn.database or ''}"


@register_adapter("mysql", "mariadb")
class MySQLAdapter(DatabaseAdapter):
    driver = "com.mysql.cj.jdbc.Driver"
    default_port = 3306
    quote_char = "`"

    def merge_sql(
        self, target: str, staging: str, columns: list[str], keys: list[str]
    ) -> list[str]:
        """MySQL has no MERGE: update the matching rows, then insert the rest. Unlike
        INSERT ... ON DUPLICATE KEY UPDATE, this matches on the keys given, with no
        unique index needed."""
        q = self.quote
        on = " AND ".join(f"t.{q(k)} = s.{q(k)}" for k in keys)
        out = []
        others = [c for c in columns if c not in keys]
        if others:
            sets = ", ".join(f"t.{q(c)} = s.{q(c)}" for c in others)
            out.append(f"UPDATE {target} t JOIN {staging} s ON {on} SET {sets}")
        cols = ", ".join(q(c) for c in columns)
        vals = ", ".join(f"s.{q(c)}" for c in columns)
        out.append(
            f"INSERT INTO {target} ({cols}) SELECT {vals} FROM {staging} s "
            f"LEFT JOIN {target} t ON {on} WHERE t.{q(keys[0])} IS NULL"
        )
        return out

    def build_url(self) -> str:
        return f"jdbc:mysql://{self.conn.host}:{self.port}/{self.conn.database or ''}"


@register_adapter("sqlserver", "mssql")
class SQLServerAdapter(DatabaseAdapter):
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    default_port = 1433
    merge_end = ";"  # SQL Server requires MERGE to end with a semicolon

    def build_url(self) -> str:
        url = f"jdbc:sqlserver://{self.conn.host}:{self.port}"
        if self.conn.database:
            url += f";databaseName={self.conn.database}"
        return url


@register_adapter("oracle")
class OracleAdapter(DatabaseAdapter):
    """Needs the ojdbc jar on the classpath (not bundled for licensing reasons)."""

    driver = "oracle.jdbc.OracleDriver"
    default_port = 1521
    merge_alias = " "  # Oracle doesn't accept AS before a table alias

    def build_url(self) -> str:
        return f"jdbc:oracle:thin:@//{self.conn.host}:{self.port}/{self.conn.database or ''}"


@register_adapter("redshift")
class RedshiftAdapter(DatabaseAdapter):
    """Needs the Redshift JDBC jar on the classpath."""

    driver = "com.amazon.redshift.jdbc42.Driver"
    default_port = 5439

    def build_url(self) -> str:
        return f"jdbc:redshift://{self.conn.host}:{self.port}/{self.conn.database or ''}"


@register_adapter("jdbc", "generic")
class GenericJdbcAdapter(DatabaseAdapter):
    """Any JDBC database: supply ``url`` and ``driver`` yourself."""

    driver = ""

    def build_url(self) -> str:
        raise ConfigError("the generic `jdbc` adapter needs an explicit `url`")

    def jdbc_options(self) -> dict[str, str]:
        if not self.conn.driver:
            raise ConfigError("the generic `jdbc` adapter needs an explicit `driver`")
        return super().jdbc_options()
