"""MCP (streamable HTTP) client for the IQ Option gateway."""
import json
import os
import urllib.error
import urllib.request


class MCPError(RuntimeError):
    pass


class MCP:
    def __init__(self, url, token=None):
        self.url, self.sid, self.n = url.rstrip("/"), None, 0
        self.token = token if token is not None else os.environ.get("IQ_TOKEN", "")

    @property
    def is_authenticated(self):
        return bool(self.token)

    def _post(self, body):
        h = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        if self.sid:
            h["Mcp-Session-Id"] = self.sid
        req = urllib.request.Request(self.url, json.dumps(body).encode(), h)
        with urllib.request.urlopen(req, timeout=30) as r:
            self.sid = r.headers.get("Mcp-Session-Id") or self.sid
            txt = r.read().decode()
        if txt.strip() and not txt.lstrip().startswith("{"):
            txt = "\n".join(l[5:] for l in txt.splitlines() if l.startswith("data:"))
        return json.loads(txt) if txt.strip() else None

    def _init(self):
        self.sid = None
        self._post({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "iq-bot", "version": "2.0"}}})
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def rpc(self, method, params):
        order_submission = (
            method == "tools/call"
            and isinstance(params, dict)
            and params.get("name") == "place_trade"
        )
        attempts = 1 if order_submission else 2
        for attempt in range(attempts):
            try:
                if not self.sid:
                    self._init()
                self.n += 1
                return self._post({"jsonrpc": "2.0", "id": self.n, "method": method, "params": params})
            except urllib.error.HTTPError as e:
                if not order_submission and e.code in (400, 404) and attempt == 0:
                    self.sid = None
                    continue
                raise MCPError(f"HTTP {e.code} from MCP endpoint.")

    def tools(self):
        response = self.rpc("tools/list", {})
        if not isinstance(response, dict):
            raise MCPError("MCP tools/list returned an invalid response.")
        try:
            tools = response["result"]["tools"]
            if not isinstance(tools, list):
                raise TypeError("tools must be a list")
            return [
                tool["name"]
                for tool in tools
                if isinstance(tool, dict) and isinstance(tool.get("name"), str)
            ]
        except (KeyError, TypeError) as exc:
            raise MCPError("MCP tools/list returned an invalid response.") from exc

    def call(self, name, args=None):
        return self._call(name, args)

    def call_once(self, name, args=None):
        """Call a tool through the non-retryable order path."""
        return self._call(name, args)

    def _call(self, name, args=None):
        r = self.rpc("tools/call", {"name": name, "arguments": args or {}})
        if not isinstance(r, dict):
            raise MCPError(f"MCP returned an invalid {name} response.")
        if "error" in r:
            raise MCPError(f"MCP rejected the {name} request.")
        try:
            res = r["result"]
            if not isinstance(res, dict):
                raise TypeError("result must be an object")
            content = res.get("content", [])
            if not isinstance(content, list):
                raise TypeError("content must be a list")
            text = "".join(
                item.get("text", "")
                for item in content
                if isinstance(item, dict) and isinstance(item.get("text", ""), str)
            )
        except (KeyError, TypeError) as exc:
            raise MCPError(f"MCP returned an invalid {name} response.") from exc
        if res.get("isError"):
            raise MCPError(f"MCP reported an error for {name}.")
        try:
            return json.loads(text)
        except ValueError:
            return text


def create_mcp_client():
    token = (os.getenv("IQ_MCP_TOKEN") or os.getenv("IQ_TOKEN", "")).strip()
    if not token.strip():
        raise MCPError("Broker authentication is not configured.")
    url = os.getenv("IQ_MCP_URL", "https://blitz-options.mcp.iqoption.com")
    if not url.strip():
        raise MCPError("IQ_MCP_URL is not configured.")
    return MCP(url, token=token)
