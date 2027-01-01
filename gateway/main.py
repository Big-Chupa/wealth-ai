import os

import httpx
from fastapi import FastAPI, Request
from starlette.background import BackgroundTask
from starlette.responses import JSONResponse, StreamingResponse

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

# Match the existing Caddy allowlist. Authorization still belongs to FastAPI.
READ_ROUTES = frozenset({
    "health", "dashboard/summary", "signals/latest", "training/slots",
    "trades", "telegram/status", "stream", "deriv/status", "deriv/telegram",
})
WRITE_ROUTES = frozenset({
    "auth/login", "auth/logout", "training/stop", "training/stop/clear", "training/settings",
    "market-data/check", "demo-test/verify", "telegram/report", "deriv/snapshot", "deriv/telegram/report",
})
REQUEST_HEADERS = {
    "accept", "content-type", "cookie", "origin", "last-event-id", "x-wealth-ai-web",
}
RESPONSE_HEADERS = {"content-type", "set-cookie", "retry-after", "www-authenticate"}


def error(status: int, detail: str) -> JSONResponse:
    return JSONResponse({"detail": detail}, status_code=status,
                        headers={"Cache-Control": "no-store"})


def upstream_origin() -> httpx.URL | None:
    try:
        origin = httpx.URL(os.environ.get("WEALTH_AI_UPSTREAM_ORIGIN", ""))
    except httpx.InvalidURL:
        return None
    if (origin.scheme != "https" or not origin.host or origin.userinfo
            or origin.path != "/" or origin.query or origin.fragment):
        return None
    return origin


@app.api_route("/api", methods=["GET", "HEAD", "POST"])
@app.api_route("/api/{route:path}", methods=["GET", "HEAD", "POST"])
async def forward(request: Request, route: str = ""):
    allowed = WRITE_ROUTES if request.method == "POST" else READ_ROUTES
    if route not in allowed:
        return error(404, "API route not available.")

    origin = upstream_origin()
    if origin is None:
        return error(503, "The Wealth AI backend connection is not configured.")

    target = origin.copy_with(path=f"/api/{route}", query=request.scope["query_string"])
    headers = [(key, value) for key, value in request.headers.items() if key in REQUEST_HEADERS]
    if route == "deriv/snapshot" and (authorization := request.headers.get("authorization")):
        headers.append(("authorization", authorization))
    client = httpx.AsyncClient(timeout=httpx.Timeout(65, connect=5), follow_redirects=False)
    try:
        upstream_request = client.build_request(
            request.method, target, headers=headers,
            content=await request.body() if request.method == "POST" else None,
        )
        upstream = await client.send(upstream_request, stream=True)
    except httpx.HTTPError:
        await client.aclose()
        return error(502, "The Wealth AI backend could not be reached.")

    async def close_upstream() -> None:
        await upstream.aclose()
        await client.aclose()

    if upstream.is_redirect:
        await close_upstream()
        return error(502, "The Wealth AI backend returned an unexpected redirect.")

    response = StreamingResponse(
        upstream.aiter_bytes(), status_code=upstream.status_code,
        headers={"Cache-Control": "no-store"}, background=BackgroundTask(close_upstream),
    )
    for key, value in upstream.headers.raw:
        if key.decode("ascii").lower() in RESPONSE_HEADERS:
            response.raw_headers.append((key.lower(), value))
    return response
