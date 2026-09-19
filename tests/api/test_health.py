from fastapi.testclient import TestClient

from amazingdata_service.core.config import Settings
from amazingdata_service.main import create_app


def test_liveness_does_not_require_sdk_credentials() -> None:
    client = TestClient(create_app(Settings(_env_file=None)))

    response = client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_service_defaults_to_loopback_and_one_worker() -> None:
    settings = Settings(_env_file=None)

    assert settings.http_host == "127.0.0.1"
    assert settings.http_workers == 1
