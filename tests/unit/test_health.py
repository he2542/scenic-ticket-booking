from unittest.mock import create_autospec

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.core.exceptions import AppError
from app.main import create_app
from app.repositories.database import DatabaseGateway


def test_health():
    settings = Settings(app_name="test-service", app_env="test")
    gateway = create_autospec(DatabaseGateway, instance=True)
    gateway.ping.return_value = True
    with TestClient(create_app(settings, gateway)) as client:
        response = client.get("/health")

    gateway.ping.assert_awaited_once()
    gateway.dispose.assert_awaited_once()
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "test-service",
        "env": "test",
        "database": "ok",
    }


@pytest.mark.parametrize("result", [False, ConnectionError("连接失败")])
def test_database_unavailable(result):
    gateway = create_autospec(DatabaseGateway, instance=True)
    gateway.ping.side_effect = [result]
    with TestClient(create_app(db_gateway=gateway)) as client:
        response = client.get("/health")

    assert response.status_code == 503
    assert response.json() == {"code": "DB_UNAVAILABLE", "message": "数据库连接不可用"}


def test_database_not_configured():
    with TestClient(create_app(Settings(database_url=None))) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["database"] == "not_configured"


def test_not_found():
    response = TestClient(create_app()).get("/missing")

    assert response.status_code == 404
    assert response.json() == {"code": "HTTP_ERROR", "message": "Not Found"}


def test_app_error():
    app = create_app()

    @app.get("/error")
    def fail():
        raise AppError(409, "CONFLICT", "状态冲突")

    response = TestClient(app).get("/error")
    assert response.status_code == 409
    assert response.json() == {"code": "CONFLICT", "message": "状态冲突"}


def test_validation_error():
    app = create_app()

    @app.get("/validate")
    def validate(value: int):
        return value

    response = TestClient(app).get("/validate", params={"value": "abc"})
    assert response.status_code == 422
    assert response.json() == {"code": "VALIDATION_ERROR", "message": "请求参数校验失败"}


def test_internal_error():
    app = create_app()

    @app.get("/error")
    def fail():
        raise RuntimeError("内部异常详情")

    # 让客户端接收错误响应，便于检查是否泄漏异常详情。
    client = TestClient(app, raise_server_exceptions=False)
    response = client.get("/error")
    assert response.status_code == 500
    assert response.json() == {"code": "INTERNAL_ERROR", "message": "服务器内部错误"}
