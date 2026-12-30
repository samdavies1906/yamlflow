"""user/password can come from AWS Secrets Manager instead (`secret:`)."""

import json
import re

import pytest

from yamlflow.aws_secret import SecretError, clear_cache
from yamlflow.engine.build import build_jobs
from yamlflow.errors import ConfigError
from yamlflow.model.loader import parse_workflow
from yamlflow.stages.database.adapters import Connection


@pytest.fixture
def secrets(monkeypatch):
    """Fake Secrets Manager: {secret_id: value}; records every lookup."""
    store: dict[str, object] = {}
    calls: list[str] = []

    class Client:
        def get_secret_value(self, SecretId):
            calls.append(SecretId)
            from botocore.exceptions import ClientError

            if SecretId not in store:
                raise ClientError(
                    {"Error": {"Code": "ResourceNotFoundException"}}, "GetSecretValue"
                )
            v = store[SecretId]
            return {"SecretString": v if isinstance(v, str) else json.dumps(v)}

    import boto3

    monkeypatch.setattr(boto3, "client", lambda service, region_name=None: Client())
    clear_cache()
    yield store, calls
    clear_cache()


def test_connection_reads_user_and_password_from_secret(secrets):
    store, calls = secrets
    store["prod/db"] = {"username": "etl", "password": "pa55", "host": "ignored"}
    c = Connection(adapter="postgres", host="h", database="d", secret={"secret_id": "prod/db"})
    opts = c.jdbc_options()
    assert (opts["user"], opts["password"]) == ("etl", "pa55")
    c.jdbc_options()
    assert calls == ["prod/db"]  # fetched once, then cached


def test_custom_keys(secrets):
    store, _ = secrets
    store["s"] = {"login": "u", "pw": "p"}
    c = Connection(
        adapter="postgres",
        host="h",
        secret={"secret_id": "s", "user_key": "login", "password_key": "pw"},
    )
    assert c.credentials()[0] == "u"
    assert c.credentials()[1].get_secret_value() == "p"


def test_missing_key_names_keys_but_not_values(secrets):
    store, _ = secrets
    store["s"] = {"user": "u", "password": "topsecret"}
    c = Connection(adapter="postgres", host="h", secret={"secret_id": "s"})
    with pytest.raises(SecretError, match=r"no key 'username' \(keys: password, user\)") as exc:
        c.jdbc_options()
    assert "topsecret" not in str(exc.value)


def test_unreadable_or_non_json_secret(secrets):
    store, _ = secrets
    store["plain"] = "not json"
    with pytest.raises(SecretError, match="JSON object"):
        Connection(adapter="postgres", host="h", secret={"secret_id": "plain"}).jdbc_options()
    with pytest.raises(SecretError, match="could not read secret 'nope'"):
        Connection(adapter="postgres", host="h", secret={"secret_id": "nope"}).jdbc_options()


def test_secret_and_user_password_are_mutually_exclusive():
    with pytest.raises(ValueError, match="either `user`/`password` or `secret`"):
        Connection(adapter="postgres", host="h", user="u", secret={"secret_id": "s"})


def test_validation_never_fetches_secrets(secrets):
    _, calls = secrets
    build_jobs(
        parse_workflow(
            """
name: wf
extract:
  - name: a
    type: database
    table: t
    connection: {adapter: postgres, host: h, secret: {secret_id: prod/db}}
load: [{type: temp, table: t}]
"""
        )
    )
    assert calls == []


def _api(auth: str):
    return parse_workflow(
        f"""
name: wf
extract: [{{name: a, type: api, url: "http://x", auth: {auth}}}]
load: [{{type: temp, table: t}}]
"""
    )


@pytest.mark.parametrize(
    "auth",
    ["{type: basic, user: u, password: p}", "{type: basic, secret: {secret_id: api/creds}}"],
    ids=["user-password", "secret"],
)
def test_api_basic_auth_takes_user_password_or_secret(auth):
    build_jobs(_api(auth))


@pytest.mark.parametrize(
    ("auth", "message"),
    [
        ("{type: basic}", "give `user`/`password` or `secret` when `type` is basic"),
        ("{type: basic, user: u, secret: {secret_id: s}}", "either `user`/`password` or `secret`"),
        (
            "{type: bearer, token: t, secret: {secret_id: s}}",
            "`secret` only applies when `type` is basic",
        ),
    ],
    ids=["neither", "both", "secret-on-bearer"],
)
def test_api_basic_auth_rules(auth, message):
    with pytest.raises(ConfigError, match=re.escape(message)):
        build_jobs(_api(auth))


def test_api_basic_auth_uses_secret(secrets):
    from yamlflow.stages.api import ApiRead

    store, _ = secrets
    store["api/creds"] = {"username": "svc", "password": "pw"}
    stage = build_jobs(_api("{type: basic, secret: {secret_id: api/creds}}"))[0].extract[0]
    assert isinstance(stage, ApiRead)
    assert stage._session().auth == ("svc", "pw")


# ------------------------------------------------------------------ API tokens
def _api_session(auth):
    from yamlflow.stages.api import ApiRead, ApiReadOptions

    opts = ApiReadOptions.model_validate({"url": "http://x", "auth": auth})
    return ApiRead(None, opts)._session()


@pytest.mark.parametrize(
    ("value", "token_key"),
    [("  plain-t0k\n", None), ({"token": "json-t0k", "other": 1}, "token")],
    ids=["plain-text", "json-key"],
)
def test_api_bearer_token_from_secret(secrets, value, token_key):
    store, _ = secrets
    store["prod/api"] = value
    secret = {"secret_id": "prod/api", **({"token_key": token_key} if token_key else {})}
    s = _api_session({"type": "bearer", "token_secret": secret})
    expected = "plain-t0k" if token_key is None else "json-t0k"
    assert s.headers["Authorization"] == f"Bearer {expected}"


def test_api_header_token_from_secret(secrets):
    store, _ = secrets
    store["k"] = {"api_key": "abc"}
    s = _api_session(
        {
            "type": "header",
            "header": "X-Key",
            "token_secret": {"secret_id": "k", "token_key": "api_key"},
        }
    )
    assert s.headers["X-Key"] == "abc"


def test_api_token_secret_missing_key_names_keys(secrets):
    store, _ = secrets
    store["k"] = {"api_key": "abc"}
    with pytest.raises(SecretError, match=re.escape("has no key 'token' (keys: api_key)")):
        _api_session({"type": "bearer", "token_secret": {"secret_id": "k", "token_key": "token"}})


@pytest.mark.parametrize(
    ("auth", "match"),
    [
        ({"type": "bearer", "token": "t", "token_secret": {"secret_id": "s"}}, "not more than one"),
        (
            {"type": "basic", "secret": {"secret_id": "s"}, "token_secret": {"secret_id": "s"}},
            "only applies",
        ),
    ],
    ids=["token-and-secret", "token-secret-on-basic"],
)
def test_api_token_secret_rules(auth, match):
    from pydantic import ValidationError

    from yamlflow.stages.api import Auth

    with pytest.raises(ValidationError, match=match):
        Auth.model_validate(auth)
