from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from main import app


def test_unconfigured_gateway_and_excluded_routes(monkeypatch):
    monkeypatch.delenv("WEALTH_AI_UPSTREAM_ORIGIN", raising=False)
    with TestClient(app) as browser:
        response = browser.get("/api/deriv/status")
        assert response.status_code == 503
        assert response.headers["cache-control"] == "no-store"
        assert browser.post("/api/demo-test/execute").status_code == 404
        assert browser.post("/api/signals/scan").status_code == 404
        assert browser.post("/api/deriv/snapshot").status_code == 503
        assert browser.get("/api/deriv/snapshot").status_code == 404
        assert browser.get("/api/deriv/status").status_code == 503
        assert browser.post("/api/training/settings", json={"setting": "stake", "amount": 8}).status_code == 404
        assert browser.post("/api/telegram/report").status_code == 404
        assert browser.get("/api/dashboard/summary").status_code == 404
        assert browser.get("/api/stream").status_code == 404
        assert browser.get("/api/training/settings").status_code == 404
        assert browser.get("/api/auth/login").status_code == 404


def test_session_and_deriv_status_forwarding(monkeypatch):
    origin = "https://training.example.invalid"
    monkeypatch.setenv("WEALTH_AI_UPSTREAM_ORIGIN", origin)
    requests = []

    def upstream(request):
        requests.append(request)
        if request.url.path == "/api/auth/login":
            assert request.method == "POST"
            assert request.content == b'{"password":"test-value"}'
            return httpx.Response(200, json={"role": "viewer"}, headers=[
                ("set-cookie", "wealth_ai_session=fixture; Secure; HttpOnly; SameSite=Strict"),
                ("set-cookie", "another=fixture; Secure; HttpOnly"),
                ("cache-control", "public"),
            ])
        return httpx.Response(200, json={"snapshot": None})

    mock_backend = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
    with patch("main.httpx.AsyncClient", return_value=mock_backend):
        with TestClient(app) as browser:
            login = browser.post("/api/auth/login", json={"password": "test-value"})
            assert login.status_code == 200
            assert len(login.headers.get_list("set-cookie")) == 2
            assert login.headers["cache-control"] == "no-store"

    mock_backend = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
    with patch("main.httpx.AsyncClient", return_value=mock_backend):
        with TestClient(app) as browser:
            status = browser.get("/api/deriv/status?client=web%20dashboard", headers={
                "cookie": "wealth_ai_session=fixture",
                "x-forwarded-for": "192.0.2.1",
            })
            assert status.headers["content-type"] == "application/json"
            assert status.json() == {"snapshot": None}

    assert str(requests[1].url) == f"{origin}/api/deriv/status?client=web%20dashboard"
    assert requests[1].headers["cookie"] == "wealth_ai_session=fixture"
    assert "x-forwarded-for" not in requests[1].headers


def test_feed_credential_is_forwarded_only_to_the_snapshot_route(monkeypatch):
    monkeypatch.setenv("WEALTH_AI_UPSTREAM_ORIGIN", "https://training.example.invalid")
    requests = []

    def upstream(request):
        requests.append(request)
        return httpx.Response(204)

    for method, path in (("POST", "/api/deriv/snapshot"), ("GET", "/api/deriv/status")):
        mock_backend = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        with patch("main.httpx.AsyncClient", return_value=mock_backend), TestClient(app) as browser:
            assert browser.request(method, path, headers={"authorization": "Bearer test-feed"}).status_code == 204
    assert requests[0].headers["authorization"] == "Bearer test-feed"
    assert "authorization" not in requests[1].headers
