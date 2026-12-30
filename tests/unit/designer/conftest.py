import pytest


@pytest.fixture
def client():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from yamlflow.designer import create_app

    return TestClient(create_app())
