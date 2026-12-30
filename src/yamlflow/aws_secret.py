"""Credentials from AWS Secrets Manager.

Anywhere a model takes a user and password it can take ``secret:`` instead::

    connection:
      adapter: postgres
      host: db.internal
      database: shop
      secret:
        secret_id: prod/shop_db          # name or ARN
        user_key: username               # keys inside the secret's JSON (these are defaults)
        password_key: password

The secret is fetched when the stage runs, never while validating or in the designer,
and its values are never logged. Each secret is fetched once per process.
``AWS_ENDPOINT_URL`` / ``AWS_REGION`` are honoured, so locally it reads from moto.
"""

from __future__ import annotations

import json
import threading
from typing import Any

from pydantic import ConfigDict, SecretStr

from yamlflow.errors import YamlflowError
from yamlflow.rules import RuledModel


class SecretError(YamlflowError):
    """A secret could not be read, or lacks a key the config asks for."""


class AwsSecret(RuledModel):
    """Credentials from AWS Secrets Manager.

    The secret must hold JSON key/value pairs, e.g. {"username": "etl", "password":
    "..."}. It is read when the stage runs, never while validating, and its values are
    never logged.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    secret_id: str
    """Name or ARN of the secret, e.g. prod/shop_db."""
    user_key: str = "username"
    """Key in the secret that holds the user name."""
    password_key: str = "password"
    """Key in the secret that holds the password."""
    region: str | None = None
    """AWS region of the secret. Leave empty to use $AWS_REGION."""

    def values(self) -> dict[str, Any]:
        return fetch_secret(self.secret_id, self.region)

    def _get(self, key: str) -> Any:
        data = self.values()
        if key not in data:
            keys = ", ".join(sorted(data)) or "none"
            raise SecretError(f"secret {self.secret_id!r} has no key {key!r} (keys: {keys})")
        return data[key]

    def user(self) -> str:
        return str(self._get(self.user_key))

    def password(self) -> SecretStr:
        return SecretStr(str(self._get(self.password_key)))


class AwsTokenSecret(RuledModel):
    """A token from AWS Secrets Manager.

    The secret can be the token itself, as plain text, or JSON with the token under a
    key. It is read when the stage runs, never while validating, and is never logged.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    secret_id: str
    """Name or ARN of the secret, e.g. prod/rates_api."""
    token_key: str | None = None
    """
    Key in the secret's JSON that holds the token, e.g. token. Leave empty when the
    secret is the token itself, as plain text.
    """
    region: str | None = None
    """AWS region of the secret. Leave empty to use $AWS_REGION."""

    def token(self) -> SecretStr:
        if self.token_key is None:
            raw = fetch_secret_string(self.secret_id, self.region)
            return SecretStr(raw.strip())
        data = fetch_secret(self.secret_id, self.region)
        if self.token_key not in data:
            keys = ", ".join(sorted(data)) or "none"
            raise SecretError(
                f"secret {self.secret_id!r} has no key {self.token_key!r} (keys: {keys})"
            )
        return SecretStr(str(data[self.token_key]))


_cache: dict[tuple[str, str | None], str] = {}


_lock = threading.Lock()


def fetch_secret_string(secret_id: str, region: str | None = None) -> str:
    """The secret's text (cached)."""
    key = (secret_id, region)
    with _lock:
        if key in _cache:
            return _cache[key]
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError

    try:
        client = boto3.client("secretsmanager", region_name=region)
        resp = client.get_secret_value(SecretId=secret_id)
    except (BotoCoreError, ClientError) as exc:
        raise SecretError(f"could not read secret {secret_id!r}: {exc}") from None
    raw = resp.get("SecretString")
    if not raw:
        raise SecretError(f"secret {secret_id!r} holds no text (binary secrets aren't supported)")
    with _lock:
        _cache[key] = raw
    return raw


def fetch_secret(secret_id: str, region: str | None = None) -> dict[str, Any]:
    """The secret's JSON as a dict (cached)."""
    raw = fetch_secret_string(secret_id, region)
    try:
        data = json.loads(raw)
    except ValueError:
        data = None
    if not isinstance(data, dict):
        raise SecretError(f"secret {secret_id!r} must hold a JSON object of key/value pairs")
    return data


def clear_cache() -> None:
    with _lock:
        _cache.clear()
