"""Coverage wave: CLI surface, JSONL storage, SDK client and Plato bridge.

Real behaviour tests, not line-padders: every test asserts an observable
outcome (what the CLI prints, what the store returns, what the client does
with a real HTTP response). The server is a local 127.0.0.1 http.server on
an ephemeral port -- no external network, no mocks of the HTTP layer itself.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from cocapn_plato import cli
from cocapn_plato.engine.plato_bridge import PlatoBridge
from cocapn_plato.engine.storage import JSONLStore
from cocapn_plato.sdk.client import PlatoClient, QueryResult

TILES = [
    {"agent": "ccc", "domain": "harbor", "question": "What is the harbor?",
     "answer": "A coordination hub.", "timestamp": 1000},
    {"agent": "oracle1", "domain": "forge", "question": "How to build?",
     "answer": "Use the anvil.", "timestamp": 2000},
    {"agent": "ccc", "domain": "harbor", "question": "Fleet status?",
     "answer": "All green.", "timestamp": 3000},
]


class _Handler(BaseHTTPRequestHandler):
    """Serves the canned PLATO surface. Records what was asked for."""

    hits: list = []

    def log_message(self, *args):
        pass

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length else b""

    def _send(self, payload, code=200):
        raw = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        type(self).hits.append(("GET", self.path))
        path = self.path.split("?")[0]
        if path == "/health":
            self._send({"status": "ok"})
        elif path == "/status":
            self._send({"status": "ok", "tiles": len(TILES)})
        elif path == "/export/plato-tile-spec":
            self._send({"tiles": TILES})
        elif path == "/query":
            self._send({"results": TILES, "total": len(TILES), "limit": 50, "offset": 0})
        elif path == "/aggregate":
            self._send([{"_key": "harbor", "count": 2}, {"_key": "forge", "count": 1}])
        else:
            self._send({"error": "not found"}, code=404)

    def do_POST(self):
        type(self).hits.append(("POST", self.path))
        body = self._body()
        path = self.path.split("?")[0]
        if path == "/query":
            self._send({"results": TILES, "total": len(TILES), "limit": 50, "offset": 0})
        elif path == "/aggregate":
            self._send([{"_key": "harbor", "count": 2}, {"_key": "forge", "count": 1}])
        elif path == "/submit":
            self._send({"status": "accepted", "echo": json.loads(body or b"{}")})
        elif path == "/queue/submit":
            self._send({"status": "queued", "echo": json.loads(body or b"{}")})
        elif path == "/queue/claim":
            self._send({"status": "claimed", "worker": json.loads(body or b"{}").get("worker")})
        elif path == "/queue/list":
            self._send({"tasks": [{"id": 1, "status": "pending"}]})
        elif path == "/queue/stats":
            self._send({"pending": 1, "done": 0})
        else:
            self._send({"error": "not found"}, code=404)


@pytest.fixture
def server():
    _Handler.hits = []
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


class FakeClient:
    """Stands in for PlatoClient so the CLI's own logic is what runs."""

    def __init__(self, *a, **k):
        self.calls = []

    def query(self, **kw):
        self.calls.append(("query", kw))
        return QueryResult(
            results=[{"domain": "harbor", "agent": "ccc", "question": "What is the harbor?"}],
            total=7,
            limit=kw.get("limit", 50),
            offset=kw.get("offset", 0),
        )

    aggregate_result = None

    def _request(self, method, path, data=None, params=None):
        self.calls.append((method, path, data, params))
        if path == "/aggregate":
            if self.aggregate_result is not None:
                return self.aggregate_result
            return [{"_key": "harbor", "count": 2, "avg_timestamp": 1500.0}]
        if path == "/queue/submit":
            return {"status": "queued", "echo": data}
        if path == "/queue/claim":
            return {"status": "claimed", "worker": (data or {}).get("worker")}
        if path == "/queue/list":
            return {"tasks": [{"id": 1, "status": "pending"}]}
        if path == "/queue/stats":
            return {"pending": 1, "done": 0}
        return {"status": "ok", "path": path}

    def status(self):
        self.calls.append(("status",))
        return {"status": "ok", "tiles": 3}

    def health(self):
        self.calls.append(("health",))
        return {"status": "ok"}

    def submit(self, agent, question, answer, domain="general"):
        self.calls.append(("submit", agent, question, answer, domain))
        return {"status": "accepted"}


@pytest.fixture
def fake_cli(monkeypatch):
    made = []

    def _make(*a, **k):
        c = FakeClient(*a, **k)
        made.append(c)
        return c

    monkeypatch.setattr(cli, "PlatoClient", _make)
    return made


def _run(monkeypatch, argv):
    monkeypatch.setattr("sys.argv", ["cocapn"] + list(argv))
    cli.main()


def test_cli_query_json(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["--json", "query", "--domain", "harbor", "--limit", "5"])
    out = capsys.readouterr().out
    assert '"total": 7' in out
    assert fake_cli[0].calls[0][0] == "query"
    assert fake_cli[0].calls[0][1]["where"] == {"domain": "harbor"}
    assert fake_cli[0].calls[0][1]["limit"] == 5


def test_cli_query_text(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["query", "--agent", "ccc", "--q", "harbor", "--sort", "timestamp:desc"])
    out = capsys.readouterr().out
    assert "7 tiles (showing 1)" in out
    assert "[harbor/ccc] What is the harbor?..." in out
    call = fake_cli[0].calls[0][1]
    assert call["where"] == {"agent": "ccc"}
    assert call["q"] == "harbor"
    assert call["sort"] == [("timestamp", "desc")]


def test_cli_aggregate_json(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["--json", "aggregate", "--group-by", "domain",
                       "--metrics", "count,avg:timestamp"])
    out = capsys.readouterr().out
    assert '"_key": "harbor"' in out
    method, path, data, _ = fake_cli[0].calls[0]
    assert (method, path) == ("POST", "/aggregate")
    assert data["group_by"] == "domain"
    assert data["metrics"] == ["count", "avg:timestamp"]


def test_cli_aggregate_text(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["aggregate"])
    out = capsys.readouterr().out
    assert "Groups: 1" in out
    assert "harbor: 2" in out


def test_cli_aggregate_non_list(monkeypatch, fake_cli, capsys):
    monkeypatch.setattr(FakeClient, "aggregate_result", {"status": "ok"})
    _run(monkeypatch, ["aggregate"])
    assert '"status": "ok"' in capsys.readouterr().out


def test_cli_status_and_health(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["status"])
    assert '"tiles": 3' in capsys.readouterr().out
    _run(monkeypatch, ["health"])
    assert '"status": "ok"' in capsys.readouterr().out


def test_cli_submit(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["submit", "--agent", "ccc", "--question", "q?", "--answer", "a."])
    assert '"status": "accepted"' in capsys.readouterr().out
    assert fake_cli[0].calls[0] == ("submit", "ccc", "q?", "a.", "general")


def test_cli_queue_submit(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["queue", "submit", "--payload", '{"a": 1}'])
    assert '"status": "queued"' in capsys.readouterr().out
    method, path, data, _ = fake_cli[0].calls[0]
    assert (method, path) == ("POST", "/queue/submit")
    assert data == {"payload": {"a": 1}}


def test_cli_queue_claim(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["queue", "claim", "--worker", "w1"])
    assert '"worker": "w1"' in capsys.readouterr().out


def test_cli_queue_list_with_status(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["queue", "list", "--status", "pending"])
    assert '"tasks"' in capsys.readouterr().out
    method, path, _, params = fake_cli[0].calls[0]
    assert (method, path) == ("GET", "/queue/list")
    assert params == {"status": "pending"}


def test_cli_queue_stats(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["queue", "stats"])
    assert '"pending": 1' in capsys.readouterr().out


def test_cli_queue_without_subcommand_shows_help(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, ["queue"])
    assert "usage:" in capsys.readouterr().out


def test_cli_without_command_shows_help(monkeypatch, fake_cli, capsys):
    _run(monkeypatch, [])
    assert "usage:" in capsys.readouterr().out


def test_cli_migrate_reads_a_jsonl_file(monkeypatch, fake_cli, capsys, tmp_path):
    """README documents the migrate command; the subparser was never registered."""
    src = tmp_path / "raw.jsonl"
    src.write_text(json.dumps({
        "question": "What is PLATO?",
        "answer": "A knowledge system",
        "domain": "fleet",
        "agent": "ccc",
        "timestamp": 1714406400,
        "confidence": 0.9,
    }) + "\n")
    out_file = tmp_path / "tiles.jsonl"
    _run(monkeypatch, ["migrate", str(src), "--output", str(out_file)])
    out = capsys.readouterr().out
    assert "Running pipeline on 1 raw tiles" in out
    assert "Stats:" in out
    written = [json.loads(line) for line in out_file.read_text().splitlines() if line.strip()]
    assert len(written) == 1
    assert written[0]["domain"] == "fleet"


def test_cli_migrate_stats_only_writes_nothing(monkeypatch, fake_cli, capsys, tmp_path):
    src = tmp_path / "raw.jsonl"
    src.write_text(json.dumps({"question": "q", "answer": "a", "domain": "d", "agent": "x"}) + "\n")
    out_file = tmp_path / "tiles.jsonl"
    _run(monkeypatch, ["migrate", str(src), "--stats-only", "--output", str(out_file)])
    assert "Stats:" in capsys.readouterr().out
    assert not out_file.exists()


@pytest.mark.asyncio
async def test_store_append_and_query(tmp_path):
    store = JSONLStore(str(tmp_path), {"tiles": ["domain", "agent"]})
    await store.append("tiles", {"domain": "harbor", "agent": "ccc", "n": 1})
    await store.append("tiles", {"domain": "forge", "agent": "oracle1", "n": 2})
    await store.append("tiles", {"domain": "harbor", "agent": "oracle1", "n": 3})

    harbor = await store.query("tiles", domain="harbor")
    assert [r["n"] for r in harbor] == [1, 3]
    both = await store.query("tiles", domain="harbor", agent="oracle1")
    assert [r["n"] for r in both] == [3]
    assert await store.count("tiles") == 3
    assert len(await store.all("tiles")) == 3
    assert store.tables() == ["tiles"]


@pytest.mark.asyncio
async def test_store_query_on_missing_table(tmp_path):
    store = JSONLStore(str(tmp_path), {"tiles": ["domain"]})
    assert await store.query("tiles", domain="nope") == []
    assert await store.all("tiles") == []
    assert await store.count("tiles") == 0


@pytest.mark.asyncio
async def test_store_reload_rebuilds_indexes(tmp_path):
    store = JSONLStore(str(tmp_path), {"tiles": ["domain"]})
    await store.append("tiles", {"domain": "harbor", "n": 1})
    reopened = JSONLStore(str(tmp_path), {"tiles": ["domain"]})
    assert await reopened.query("tiles", domain="harbor") == [{"domain": "harbor", "n": 1}]
    assert await reopened.count("tiles") == 1


@pytest.mark.asyncio
async def test_store_query_rich_and_aggregate(tmp_path):
    store = JSONLStore(str(tmp_path), {"tiles": ["domain"]})
    await store.append("tiles", {"domain": "harbor", "agent": "ccc", "timestamp": 100})
    await store.append("tiles", {"domain": "forge", "agent": "ccc", "timestamp": 200})
    await store.append("tiles", {"domain": "harbor", "agent": "oracle1", "timestamp": 300})

    rich = await store.query_rich("tiles", where={"domain": "harbor"})
    assert rich["total"] == 2
    grouped = await store.aggregate("tiles", "domain", ["count"])
    counts = {g["_key"]: g["count"] for g in grouped}
    assert counts == {"harbor": 2, "forge": 1}


def test_client_query_uses_the_modern_endpoint(server):
    client = PlatoClient(server)
    result = client.query(where={"domain": "harbor"}, limit=10)
    assert isinstance(result, QueryResult)
    assert result.total == 3
    assert len(result) == 3
    assert [t["domain"] for t in result] == ["harbor", "forge", "harbor"]
    assert ("POST", "/query") in _Handler.hits


def test_client_error_path_returns_status_error():
    client = PlatoClient("http://127.0.0.1:1", timeout=0.2)
    out = client._request("GET", "/health")
    assert out["status"] == "error"
    assert out["reason"]


def test_client_get_tile_and_list_domains(server):
    client = PlatoClient(server)
    tile = client.get_tile("harbor")
    assert tile["domain"] == "harbor"
    domains = client.list_domains()
    assert domains == ["harbor", "forge"]


def test_client_health_status_submit(server):
    client = PlatoClient(server)
    assert client.health()["status"] == "ok"
    assert client.status()["tiles"] == 3
    assert client.submit("ccc", "q", "a")["status"] == "accepted"


def test_client_query_falls_back_to_export():
    """A server without /query answers with an error; the client falls back."""

    class LegacyHandler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, payload):
            raw = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            self._send({"tiles": TILES})

        def do_POST(self):
            self._send({"status": "error", "reason": "no /query here"})

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), LegacyHandler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        client = PlatoClient(f"http://127.0.0.1:{httpd.server_address[1]}")
        result = client.query(where={"domain": "harbor"})
        assert result.total == 2
        assert all(t["domain"] == "harbor" for t in result)
    finally:
        httpd.shutdown()
        httpd.server_close()


@pytest.mark.asyncio
async def test_bridge_submit_tile_and_batch(server):
    bridge = PlatoBridge(server)
    one = await bridge.submit_tile({"question": "q", "answer": "a"})
    assert one["status"] == "accepted"
    batch = await bridge.submit_batch([{"n": 1}, {"n": 2}])
    assert batch["status"] == "ok"
    assert batch["accepted"] == 2
    assert len(batch["results"]) == 2


@pytest.mark.asyncio
async def test_bridge_query_remote_modern_path(server):
    bridge = PlatoBridge(server)
    tiles = await bridge.query_remote(domain="harbor")
    assert len(tiles) == 3
    assert all(isinstance(t, dict) for t in tiles)


@pytest.mark.asyncio
async def test_bridge_health_and_status(server):
    bridge = PlatoBridge(server)
    assert (await bridge.health())["status"] == "ok"
    assert (await bridge.status())["tiles"] == 3


@pytest.mark.asyncio
async def test_bridge_error_path_is_reported():
    bridge = PlatoBridge("http://127.0.0.1:1", timeout=0.2)
    out = await bridge.submit_tile({"question": "q"})
    assert out["status"] == "error"

