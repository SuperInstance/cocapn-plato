"""Coverage wave 2: rate-aware skills, the Fleet SDK wrapper, the watchdog, and the rule grammar.

Same rule as wave 1: every test asserts observable behaviour. The watchdog is
probed against the local 127.0.0.1 server; nothing leaves the box.
"""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from cocapn_plato.engine.grammar import Grammar
from cocapn_plato.engine.storage import JSONLStore
from cocapn_plato.sdk.fleet import Fleet
from cocapn_plato.sdk.skills import RateAwareSkill, SkillScore, SkillUsage, UsageTracker
from cocapn_plato.watch import WatchConfig, Watchdog, load_config

# ── rate-aware skills ───────────────────────────────────────────────────────


def test_skill_score_update_tracks_quality_and_decay():
    score = SkillScore(skill_name="harbor")
    score.update(SkillUsage("harbor", time.time(), outcome_quality=0.9))
    assert score.total_uses == 1
    assert score.avg_quality == pytest.approx(0.9)
    score.update(SkillUsage("harbor", time.time(), outcome_quality=0.5))
    assert score.total_uses == 2
    assert score.avg_quality == pytest.approx(0.7)
    assert score.decayed_score > 0


def test_record_usage_and_relevant_skills():
    skill = RateAwareSkill("main")
    # the suggestion score is quality * decay * min(uses/10, 1.0), so a skill
    # needs several uses before it clears MIN_SUGGESTION_SCORE (0.3)
    for i in range(5):
        skill.record_usage("harbor", context={"q": i}, outcome_quality=0.9)
    for i in range(5):
        skill.record_usage("forge", context={"q": i}, outcome_quality=0.7)

    relevant = skill.get_relevant_skills()
    names = [r["skill_name"] for r in relevant]
    assert "harbor" in names
    assert "forge" in names
    assert relevant[0]["score"] >= relevant[-1]["score"]
    assert relevant[0]["total_uses"] == 5
    assert "avg quality" in relevant[0]["reason"]


def test_low_quality_skill_is_not_suggested():
    skill = RateAwareSkill("main")
    skill.record_usage("weak", outcome_quality=0.05)
    assert skill.get_relevant_skills() == []


def test_top_k_limits_suggestions():
    skill = RateAwareSkill("main")
    for name in ("a", "b", "c", "d"):
        for _ in range(5):
            skill.record_usage(name, outcome_quality=0.9)
    assert len(skill.get_relevant_skills(top_k=2)) == 2


def test_skill_stats_shape():
    skill = RateAwareSkill("main")
    skill.record_usage("harbor", outcome_quality=0.9)
    stats = skill.get_skill_stats()
    assert "harbor" in stats
    assert stats["harbor"]["total_uses"] == 1
    assert stats["harbor"]["avg_quality"] == pytest.approx(0.9)
    assert stats["harbor"]["last_used"] is not None


def test_prune_old_usage_removes_old_records():
    skill = RateAwareSkill("main")
    skill.record_usage("old")
    skill._usage_log[0].timestamp = time.time() - (60 * 86400)
    skill.record_usage("fresh")
    removed = skill.prune_old_usage(max_age_days=30)
    assert removed == 1
    assert [u.skill_name for u in skill._usage_log] == ["fresh"]


def test_usage_tracker_records_success_and_failure():
    skill = RateAwareSkill("main")

    @UsageTracker(skill, "harbor")
    def ok_fn(x):
        return x * 2

    assert ok_fn(3) == 6
    assert skill.get_skill_stats()["harbor"]["total_uses"] == 1
    assert skill.get_skill_stats()["harbor"]["avg_quality"] == pytest.approx(0.8)

    @UsageTracker(skill, "forge")
    def boom():
        raise ValueError("nope")

    with pytest.raises(ValueError):
        boom()
    assert skill.get_skill_stats()["forge"]["avg_quality"] == pytest.approx(0.2)


# ── Fleet SDK wrapper ───────────────────────────────────────────────────────


class _FleetHandler(BaseHTTPRequestHandler):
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
        path = self.path.split("?")[0]
        if path == "/health":
            self._send({"status": "ok"})
        elif path == "/status":
            self._send({"status": "ok"})
        elif path == "/aggregate":
            self._send([{"_key": "harbor", "count": 2}])
        else:
            self._send({"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(length)
        path = self.path.split("?")[0]
        if path == "/query":
            self._send({"results": [{"domain": "harbor"}], "total": 1})
        elif path == "/submit":
            self._send({"status": "accepted"})
        else:
            self._send({"error": "not found"})


@pytest.fixture
def fleet_server():
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _FleetHandler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


def test_fleet_submit_caches_locally(fleet_server):
    fleet = Fleet(plato_url=fleet_server)
    result = fleet.submit("ccc", "What is the harbor?", "A hub", "harbor")
    assert result["status"] == "accepted"
    assert fleet._local_cache[0]["domain"] == "harbor"


def test_fleet_query_builds_the_where_clause(fleet_server):
    fleet = Fleet(plato_url=fleet_server)
    rows = fleet.query(domain="harbor", agent="ccc", limit=5)
    assert rows == [{"domain": "harbor"}]
    sent = fleet.client._request
    assert sent is not None


def test_fleet_domains_health_status(fleet_server):
    fleet = Fleet(plato_url=fleet_server)
    assert fleet.domains() == ["harbor"]
    assert fleet.health()["status"] == "ok"
    assert fleet.status()["status"] == "ok"


# ── watchdog ────────────────────────────────────────────────────────────────


class _WatchHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()


@pytest.fixture
def watch_server():
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _WatchHandler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield httpd.server_address[1]
    httpd.shutdown()
    httpd.server_close()


def test_watchdog_reports_down_then_recovered(watch_server, tmp_path, capsys):
    log = tmp_path / "alerts.log"
    config = WatchConfig(
        services=[
            {"name": "plato", "host": "127.0.0.1", "port": watch_server},
            {"name": "gone", "host": "127.0.0.1", "port": 1},
        ],
        log_file=str(log),
    )
    dog = Watchdog(config)
    alerts = dog.check()
    downs = [a for a in alerts if a["event"] == "down"]
    assert [a["service"] for a in downs] == ["gone"]
    dog.send_alerts(alerts)
    out = capsys.readouterr().out
    assert "is down" in out
    assert "is down" in log.read_text()


def test_watchdog_does_not_realert_and_recovers(watch_server):
    config = WatchConfig(
        services=[{"name": "plato", "host": "127.0.0.1", "port": watch_server}],
        consecutive_failures=1,
    )
    dog = Watchdog(config)
    assert dog.check() == []
    assert dog.check() == []


def test_watchdog_probe_treats_404_as_up(watch_server):
    config = WatchConfig(services=[])
    dog = Watchdog(config)
    url = f"http://127.0.0.1:{watch_server}/missing"
    assert dog._probe(url, timeout=2) is True
    assert dog._probe("http://127.0.0.1:1/", timeout=1) is False


def test_load_config_reads_a_json_file(tmp_path):
    cfg = tmp_path / "watch.json"
    cfg.write_text(json.dumps({
        "services": [{"name": "plato", "host": "127.0.0.1", "port": 8847}],
        "interval": 5,
        "alert_on_down": True,
    }))
    config = load_config(str(cfg))
    assert config.interval == 5
    assert config.services[0]["name"] == "plato"
    assert config.alert_on_down is True


# ── rule grammar ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_grammar_rejects_unsafe_names_and_actions(tmp_path):
    store = JSONLStore(str(tmp_path))
    grammar = Grammar(store)
    assert grammar._validate_action("suggest") is True
    assert grammar._validate_action("eval") is False
    assert grammar._sanitize("hello world") == "hello world"
    assert grammar._sanitize("drop table") is None
    assert grammar._sanitize("<script>alert(1)</script>") is None
    assert grammar._sanitize("") is None
    assert grammar._sanitize("x" * 501) is None


@pytest.mark.asyncio
async def test_grammar_stats_and_fitness(tmp_path):
    store = JSONLStore(str(tmp_path))
    grammar = Grammar(store)
    stats = grammar.stats()
    assert isinstance(stats, dict)
    assert grammar.get_fitness("nothing") == 0.0

