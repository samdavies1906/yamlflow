"""api_read pagination/auth against a throwaway local HTTP server (no Spark)."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import pytest

from yamlflow.errors import StageError
from yamlflow.model.workflow import StageConfig, WorkflowConfig
from yamlflow.stages.api import ApiRead, dig

PAGES = {1: [{"id": 1}, {"id": 2}], 2: [{"id": 3}]}
BASE = [""]  # the server's base URL, for links in responses


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if self.headers.get("Authorization") != "Bearer t0k":
            return self._send(401, {"error": "nope"})
        if u.path == "/paged":
            return self._send(200, {"data": {"items": PAGES.get(int(q["page"]), [])}})
        if u.path == "/list":  # PokeAPI-style: links to the details
            items = [
                {"name": n, "url": f"{BASE[0]}/item/{i}"} for i, n in enumerate(["a", "b", "c"])
            ]
            return self._send(200, {"results": items + ([{"name": "x"}] if "extra" in q else [])})
        if u.path.startswith("/item/"):
            i = int(u.path.rsplit("/", 1)[1])
            if i == 99:
                return self._send(500, {})
            detail = {
                "id": i,
                "name": "abc"[i],
                "types": [{"type": {"name": f"t{i}"}}],
                "big": [1] * 50,
                # Null in the first record, an object later: inference must still find it.
                "evolves": None if i == 0 else {"to": f"next{i}", "level": 10 * i},
            }
            return self._send(200, {"data": detail})
        if u.path == "/cursor":
            cur = q.get("cursor")
            if cur is None:
                return self._send(200, {"items": [{"id": 1}], "next": "abc"})
            return self._send(200, {"items": [{"id": 2}], "next": None})
        self._send(404, {})

    def _send(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@pytest.fixture(scope="module")
def base_url():
    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    BASE[0] = f"http://127.0.0.1:{server.server_port}"
    yield BASE[0]
    server.shutdown()


def _stage(options):
    wf = WorkflowConfig.model_validate(
        {
            "name": "w",
            "extract": [{"name": "a", "type": "sql"}],
            "load": [{"type": "temp", "table": "t"}],
        }
    )
    return ApiRead.from_config(StageConfig(name="a", type="api", options=options), wf)


def test_page_pagination(base_url):
    s = _stage(
        {
            "url": f"{base_url}/paged",
            "auth": {"type": "bearer", "token": "t0k"},
            "records_path": "data.items",
            "pagination": {"type": "page"},
        }
    )
    assert s.fetch() == [{"id": 1}, {"id": 2}, {"id": 3}]


def test_cursor_pagination(base_url):
    s = _stage(
        {
            "url": f"{base_url}/cursor",
            "auth": {"type": "bearer", "token": "t0k"},
            "records_path": "items",
            "pagination": {"type": "cursor", "param": "cursor", "next_path": "next"},
        }
    )
    assert s.fetch() == [{"id": 1}, {"id": 2}]


def test_http_error_raises(base_url):
    s = _stage({"url": f"{base_url}/paged", "retries": 0})
    with pytest.raises(StageError, match="HTTP 401"):
        s.fetch()


@pytest.mark.parametrize(
    ("data", "path", "expected"),
    [({"a": [{"b": 5}]}, "a.0.b", 5), ({"a": None}, "a.b", None), ({"a": 1}, "", {"a": 1})],
    ids=["through-lists", "stops-at-null", "empty-path"],
)
def test_dig(data, path, expected):
    assert dig(data, path) == expected


AUTH = {"type": "bearer", "token": "t0k"}


@pytest.fixture(scope="module")
def followed(base_url):
    stage = _stage(
        {
            "url": f"{base_url}/list",
            "auth": AUTH,
            "records_path": "results",
            "follow": {"url_field": "url", "records_path": "data", "concurrency": 3},
        }
    )
    return stage.fetch()


def test_follow_keeps_the_list_order(followed):
    assert [r["id"] for r in followed] == [0, 1, 2]


def test_follow_uses_each_detail_response_as_the_record(followed):
    assert followed[1]["types"][0]["type"]["name"] == "t1"


def test_follow_names_a_record_without_a_url(base_url):
    stage = _stage(
        {
            "url": f"{base_url}/list",
            "auth": AUTH,
            "records_path": "results",
            "params": {"extra": 1},  # adds a record with no url
            "follow": {"url_field": "url"},
        }
    )
    with pytest.raises(StageError, match="record 3 has no URL at 'url'"):
        stage.fetch()


def test_follow_names_the_url_that_failed(base_url):
    links = [{"url": f"{base_url}/item/0"}, {"url": f"{base_url}/item/99"}]
    stage = _stage(
        {"url": "http://unused", "follow": {"url_field": "url"}, "auth": AUTH, "retries": 0}
    )
    with pytest.raises(StageError, match=r"GET .*/item/99 -> HTTP 500"):
        stage._follow(stage._session(), links)


def test_follow_options_are_checked():
    from yamlflow.errors import ConfigError

    with pytest.raises(ConfigError, match="concurrency"):
        _stage({"url": "http://x", "follow": {"url_field": "url", "concurrency": 0}})


@pytest.fixture(scope="module")
def api_df(spark, base_url):
    from types import SimpleNamespace

    stage = _stage(
        {
            "url": f"{base_url}/list",
            "auth": AUTH,
            "records_path": "results",
            "follow": {"url_field": "url", "records_path": "data"},
        }
    )
    return stage.run(SimpleNamespace(spark=spark), [])


def test_every_response_field_becomes_a_column(api_df):
    assert set(api_df.columns) == {"id", "name", "types", "big", "evolves"}


def test_nested_fields_keep_their_structure(api_df):
    rows = api_df.selectExpr("id", "types[0].type.name AS t").orderBy("id").collect()
    assert [tuple(r) for r in rows] == [(0, "t0"), (1, "t1"), (2, "t2")]


def test_types_are_inferred_from_every_record(api_df):
    """Null in the first record, an object in later ones: still read as an object."""
    assert api_df.schema["evolves"].dataType.simpleString() == "struct<level:bigint,to:string>"
    rows = api_df.selectExpr("id", "evolves.level AS lv").orderBy("id").collect()
    assert [tuple(r) for r in rows] == [(0, None), (1, 10), (2, 20)]


def test_an_empty_response_is_an_empty_table(spark, base_url):
    from types import SimpleNamespace

    stage = _stage({"url": f"{base_url}/list", "auth": AUTH, "records_path": "none"})
    assert stage.run(SimpleNamespace(spark=spark), []).count() == 0
