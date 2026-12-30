"""Engine versions: the picker's list, the proxy and the version stamp."""

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from yamlflow.designer import create_app  # noqa: E402

MINI = """
name: mini
jobs:
  - name: copy
    extract:
      - { name: src, type: s3, format: csv, path: "s3://bucket/in/" }
    load:
      - { type: temp, table: b }
"""


def test_parse_engines():
    from yamlflow.designer.engines import parse_engines

    assert parse_engines("1.5.0=self, 1.4.0=http://e14:8000/ ,") == {
        "1.5.0": None,
        "1.4.0": "http://e14:8000",
    }
    assert parse_engines("") == {}
    with pytest.raises(ValueError):
        parse_engines("=http://x")


def test_single_engine_is_offered_and_served_under_its_label(client):
    from yamlflow import __version__

    listed = client.get("/api/engines").json()
    assert listed == {"engines": [{"label": __version__, "local": True}], "default": __version__}
    assert client.get(f"/e/{__version__}/api/catalog").json()["version"] == __version__
    assert client.get(f"/e/{__version__}/docs/").status_code == 200
    assert client.get("/e/9.9.9/api/catalog").status_code == 404


def test_other_versions_are_proxied():
    """The picker's other versions are separate designers; this one forwards to them."""
    import httpx

    old = httpx.ASGITransport(app=create_app())  # stands in for another image tag
    app = create_app({"2.0.0": None, "1.4.0": "http://engine-1-4:8000"}, transport=old)
    c = TestClient(app)
    listed = c.get("/api/engines").json()
    assert [e["label"] for e in listed["engines"]] == ["2.0.0", "1.4.0"]  # newest first
    assert listed["default"] == "2.0.0"
    assert "engine-1-4" not in str(listed)  # backend urls stay private

    assert "transform" in c.get("/e/1.4.0/api/catalog").json()["stages"]
    out = c.post("/e/1.4.0/api/validate", json={"yaml": MINI}).json()
    assert out["ok"], out["errors"]
    assert 'src="docs.js?v=' in c.get("/e/1.4.0/docs/").text
    redirect = c.get("/e/1.4.0/docs", follow_redirects=False)
    assert redirect.headers["location"] == "docs/"  # relative: stays under /e/1.4.0/


def test_unreachable_engine_is_a_502():
    import httpx

    def down(request):
        raise httpx.ConnectError("refused", request=request)

    app = create_app({"1.4.0": "http://gone:8000"}, transport=httpx.MockTransport(down))
    r = TestClient(app).get("/e/1.4.0/api/catalog")
    assert r.status_code == 502 and "not reachable" in r.json()["detail"]


def test_default_engine_and_catalog_format():
    app = create_app({"1.4.0": None, "1.5.0": None}, default_engine="1.4.0")
    c = TestClient(app)
    assert c.get("/api/engines").json()["default"] == "1.4.0"
    assert c.get("/e/1.4.0/api/catalog").json()["format"] == 1


def test_files_are_stamped_and_a_different_stamp_warns(client):
    from yamlflow import __version__

    wf = client.post("/api/parse", json={"yaml": MINI}).json()["workflow"]
    wf["engine"] = __version__
    out = client.post("/api/render", json={"workflow": wf}).json()
    lines = out["yaml"].splitlines()
    assert lines[:2] == ["name: mini", f"engine: {__version__}"]  # near the top, before jobs
    assert out["ok"] and out["warnings"] == []

    out = client.post("/api/validate", json={"yaml": MINI + "engine: 0.0.1\n"}).json()
    assert out["ok"]  # a warning, never an error
    assert out["warnings"] and "written for yamlflow 0.0.1" in out["warnings"][0]
