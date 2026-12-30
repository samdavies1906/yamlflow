"""Pull JSON records from an HTTP API into a DataFrame (small/medium volumes)."""

from __future__ import annotations

import json
import logging
from typing import Any, Literal

from pydantic import Field, SecretStr

from yamlflow.aws_secret import AwsSecret, AwsTokenSecret
from yamlflow.errors import StageError
from yamlflow.rules import GIVEN, OneOf, OnlyWhen, RequiredWhen
from yamlflow.stages.base import Extract, StageOptions
from yamlflow.stages.registry import register_stage

log = logging.getLogger("yamlflow")


def dig(data: Any, path: str | None) -> Any:
    """Follow a dotted path (``data.items``) into parsed JSON."""
    if not path:
        return data
    for part in path.split("."):
        if isinstance(data, list):
            data = data[int(part)]
        elif isinstance(data, dict):
            data = data.get(part)
        else:
            return None
        if data is None:
            return None
    return data


class Pagination(StageOptions):
    """How to fetch further pages."""

    type: Literal["page", "offset", "cursor", "next_url"]
    """
    page: sends a page number (1, 2, 3 ...) until a page comes back empty. offset: sends
    a row offset, moving on by page_size each time. cursor: sends the cursor found at
    next_path in each response. next_url: follows the URL found at next_path in each
    response.
    """
    param: str = "page"
    """Query parameter that carries the page number, offset or cursor."""
    start: int = 1
    """First page number or offset."""
    page_size: int | None = None
    """
    Records per page. With offset paging this is how far each request moves on; it is
    sent to the API only if page_size_param is set.
    """
    page_size_param: str | None = None
    """Query parameter that tells the API the page size, e.g. limit."""
    next_path: str | None = None
    """
    Dotted path to the next cursor or URL in each response, e.g. links.next. Paging
    stops when it is missing or empty.
    """
    max_pages: int = 1000
    """Stop after this many requests, as a safety limit."""

    rules = (
        OnlyWhen("start", when={"type": ["page", "offset"]}),
        OnlyWhen("param", when={"type": ["page", "offset", "cursor"]}),
        RequiredWhen("next_path", when={"type": ["cursor", "next_url"]}),
        OnlyWhen("next_path", when={"type": ["cursor", "next_url"]}),
        OnlyWhen("page_size_param", when={"page_size": GIVEN}),
    )


class Auth(StageOptions):
    """How to authenticate with the API."""

    type: Literal["bearer", "basic", "header"]
    """
    bearer: sends "Authorization: Bearer <token>". basic: HTTP basic auth with a user
    and password. header: sends the token in a header you name.
    """
    token: SecretStr | None = None
    """
    The token, for bearer or header auth. Write ${ENV_VAR} to keep it out of the file,
    or use token_secret.
    """
    token_secret: AwsTokenSecret | None = None
    """Read the token for bearer or header auth from AWS Secrets Manager instead."""
    user: str | None = None
    """User name for basic auth."""
    password: SecretStr | None = None
    """Password for basic auth. Write ${ENV_VAR} to keep it out of the file."""
    secret: AwsSecret | None = None
    """Read the basic auth user and password from AWS Secrets Manager instead."""
    header: str = "X-API-Key"
    """Name of the header that carries the token, for header auth."""

    rules = (
        OneOf(("token",), ("token_secret",), required=True, when={"type": ["bearer", "header"]}),
        OnlyWhen(("token", "token_secret"), when={"type": ["bearer", "header"]}),
        OneOf(("user", "password"), ("secret",), required=True, when={"type": ["basic"]}),
        OnlyWhen(("user", "password", "secret"), when={"type": ["basic"]}),
        OnlyWhen("header", when={"type": ["header"]}),
    )


class Follow(StageOptions):
    """Fetch each listed record's own URL, and use that response as the record.

    For list endpoints that return links rather than the data, e.g. PokeAPI's
    {results: [{name, url}]}. Requests run a few at a time, with the stage's headers,
    auth, timeout and retries.
    """

    url_field: str
    """Field of each listed record that holds its URL, as a dotted path, e.g. url."""
    records_path: str | None = None
    """
    Where the record is in each response, as a dotted path. Leave empty when the
    response is the record itself.
    """
    concurrency: int = Field(default=4, ge=1, le=32)
    """How many of these requests run at once. Keep it low for public APIs."""


class ApiReadOptions(StageOptions):
    url: str
    """
    Endpoint URL. ${NAME} reads an environment variable, e.g. ${API_BASE_URL}/v1/rates.
    """
    auth: Auth | None = None
    """How to authenticate. Leave empty for a public API."""
    method: Literal["GET", "POST"] = "GET"
    """HTTP method."""
    headers: dict[str, str] = Field(default_factory=dict)
    """Extra request headers, e.g. {Accept: application/json}."""
    params: dict[str, Any] = Field(default_factory=dict)
    """Query string parameters sent with every request, e.g. {status: active}."""
    body: dict[str, Any] | None = None
    """JSON body to send with a POST request."""
    records_path: str | None = None
    """
    Where the records are in the response, as a dotted path, e.g. data.items. Leave
    empty when the response is the list itself.
    """
    pagination: Pagination | None = None
    """How to fetch further pages. Leave empty to make a single request."""
    follow: Follow | None = None
    """
    For APIs that list links: fetch each record's own URL and use that response
    instead, e.g. url_field: url.
    """
    timeout: float = 30
    """Seconds to wait for each response."""
    retries: int = 3
    """
    How many times to retry a request after a connection error or an HTTP 429 / 5xx
    response, waiting longer each time.
    """


@register_stage("extract", "api")
class ApiRead(Extract):
    """JSON records from an HTTP API.

    Handles authentication, paging and retries. Records are collected on the driver, so
    this suits reference data and moderate volumes; for anything larger or unusual write
    a python extract.
    """

    Options = ApiReadOptions

    def _session(self):
        import requests
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        s = requests.Session()
        retry = Retry(
            total=self.options.retries,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=None,
            raise_on_status=False,  # hand back the last response; _request reports it
        )
        # Enough pooled connections for every follow thread, so none reconnects.
        follow = self.options.follow
        adapter = HTTPAdapter(
            max_retries=retry, pool_maxsize=max(10, follow.concurrency if follow else 1)
        )
        for scheme in ("http://", "https://"):
            s.mount(scheme, adapter)
        s.headers.update(self.options.headers)
        auth = self.options.auth
        if auth:
            secret = lambda v: v.get_secret_value() if v else ""  # noqa: E731
            token = auth.token_secret.token() if auth.token_secret else auth.token
            if auth.type == "bearer":
                s.headers["Authorization"] = f"Bearer {secret(token)}"
            elif auth.type == "basic":
                if auth.secret is not None:
                    s.auth = (auth.secret.user(), secret(auth.secret.password()))
                else:
                    s.auth = (auth.user or "", secret(auth.password))
            else:
                s.headers[auth.header] = secret(token)
        return s

    def _request(self, session, method: str, url: str, **kwargs):
        """One request, retried by the session; any failure is a StageError naming it."""
        import requests

        try:
            resp = session.request(method, url, timeout=self.options.timeout, **kwargs)
        except requests.RequestException as exc:
            raise StageError(self.name, f"{method} {url} failed: {exc.__class__.__name__}") from exc
        if resp.status_code >= 400:
            raise StageError(self.name, f"{method} {resp.url} -> HTTP {resp.status_code}")
        try:
            return resp.json()
        except ValueError as exc:
            raise StageError(self.name, f"{method} {resp.url} did not return JSON") from exc

    def fetch(self) -> list[dict[str, Any]]:
        o: ApiReadOptions = self.options
        session = self._session()
        p = o.pagination
        params = dict(o.params)
        url: str | None = o.url
        records: list[dict[str, Any]] = []
        if p and p.page_size_param:  # a rule makes page_size_param need page_size
            params[p.page_size_param] = p.page_size
        counter = p.start if p else 0

        for _ in range(p.max_pages if p else 1):
            if p and p.type in ("page", "offset"):
                params[p.param] = counter
            payload = self._request(session, o.method, url, params=params, json=o.body)
            page = dig(payload, o.records_path)
            if page is None:
                page = []
            if isinstance(page, dict):
                page = [page]
            records.extend(page)
            if not p or not page:
                break
            if p.type == "page":
                counter += 1
            elif p.type == "offset":
                counter += p.page_size or len(page)
            elif p.type == "cursor":
                cursor = dig(payload, p.next_path)
                if not cursor:
                    break
                params[p.param] = cursor
            elif p.type == "next_url":
                url = dig(payload, p.next_path)
                params = {}
                if not url:
                    break
        if o.follow:
            records = self._follow(session, records)
        return records

    def _follow(self, session, listed: list[dict[str, Any]]) -> list[dict[str, Any]]:
        from concurrent.futures import ThreadPoolExecutor

        f: Follow = self.options.follow
        urls = []
        for i, r in enumerate(listed):
            u = dig(r, f.url_field)
            if not isinstance(u, str) or not u:
                raise StageError(self.name, f"record {i} has no URL at {f.url_field!r}: {r!r:.200}")
            urls.append(u)

        def get(u: str) -> dict[str, Any]:
            return dig(self._request(session, "GET", u), f.records_path)

        with ThreadPoolExecutor(max_workers=f.concurrency) as pool:
            return [r for r in pool.map(get, urls) if r is not None]  # keeps the list order

    def run(self, ctx, inputs):
        records = self.fetch()
        spark = ctx.spark
        if not records:
            log.warning("%s: the API returned no records", self.name)
            return spark.createDataFrame([], "_empty STRING").drop("_empty")
        # Spark's JSON reader infers every column, nested ones included, from all the
        # records: a field missing or null in some of them still gets its real type.
        lines = [json.dumps(r) for r in records]
        del records  # the JSON lines are all Spark needs
        # Spread the records over small tasks: Spark warns about tasks over 1 MB, and a
        # record takes a few times its JSON length once serialized for a task.
        size = sum(len(line) for line in lines)
        slices = max(spark.sparkContext.defaultParallelism, -(-size // 200_000))
        slices = min(len(lines), slices)
        return spark.read.json(spark.sparkContext.parallelize(lines, slices))
