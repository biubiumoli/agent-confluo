import contextlib
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from agent_confluo.aggregator import _build_time_grid, build_live_snapshot
from agent_confluo.cache import TelemetryStore
from agent_confluo.demo_data import build_demo_snapshot
from agent_confluo.parsers import parse_cursor_vscdb, parse_t3_grok_build_db
from agent_confluo.pricing import ModelRate, compute_cost_and_savings, format_model_label, lookup_rate


class GrokBuildTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.t3 = root / "statev2.sqlite"
        self.cursor = root / "state.vscdb"
        self.store = TelemetryStore(
            cache_dir=root / "cache", codex_root=root / "codex", agy_root=root / "agy",
            claude_root=root / "claude", pi_root=root / "pi", t3_db_paths=[self.t3],
            cursor_vscdb_paths=[self.cursor],
        )
        self.addCleanup(self.store.close)
        self.now = int(time.time()) - 200
        self.usage = {"inputTokens": 1000, "cachedInputTokens": 650, "cacheCreationTokens": 100,
                      "outputTokens": 120, "reasoningTokens": 150}
        with contextlib.closing(sqlite3.connect(self.t3)) as db:
            db.executescript("""
                CREATE TABLE orchestration_v2_projection_threads(thread_id PRIMARY KEY,title);
                CREATE TABLE orchestration_v2_projection_provider_threads(
                    provider_thread_id PRIMARY KEY,thread_id,provider,driver,payload_json);
                CREATE TABLE orchestration_v2_projection_runs(run_id PRIMARY KEY,thread_id,provider,payload_json);
                CREATE TABLE orchestration_v2_projection_provider_turns(
                    provider_turn_id PRIMARY KEY,thread_id,provider_thread_id,node_id,started_at,completed_at,payload_json);
                CREATE TABLE orchestration_v2_projection_nodes(
                    node_id PRIMARY KEY,thread_id,run_id,parent_node_id,kind,started_at,completed_at);
            """)
            for driver in ("cursor", "codex", "pi", "antigravity"):
                db.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?,?)", (driver, "Example"))
                db.execute("INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?)",
                           (driver, driver, driver, driver, json.dumps({"nativeThreadRef": {"nativeId": "agent-" + driver},
                                                                      "nativeMetadata": {"cursorStoreCwd": "/project"}})))
                db.execute("INSERT INTO orchestration_v2_projection_runs VALUES (?,?,?,?)",
                           (driver, driver, driver, json.dumps({"modelSelection": {"model": "grok-4.7"}})))
                db.execute("INSERT INTO orchestration_v2_projection_provider_turns VALUES (?,?,?,?,?,?,?)",
                           ("turn-" + driver, driver, driver, driver, self.now, self.now + 120,
                            json.dumps({"turnTokenUsage": self.usage})))
                db.execute("INSERT INTO orchestration_v2_projection_nodes VALUES (?,?,?,NULL,'root_turn',?,?)",
                           (driver, driver, driver, self.now, self.now + 120))
            for i, (kind, start, end) in enumerate([
                ("tool_call", 10, 25), ("tool_call", 15, 32), ("reasoning", 35, 45), ("reasoning", 40, 52)
            ]):
                db.execute("INSERT INTO orchestration_v2_projection_nodes VALUES (?,'cursor','cursor','cursor',?,?,?)",
                           (i, kind, self.now + start, self.now + end))
            db.commit()

    def make_cursor(self):
        with contextlib.closing(sqlite3.connect(self.cursor)) as db:
            db.execute("CREATE TABLE cursorDiskKV(key TEXT PRIMARY KEY,value BLOB)")
            for sid in ("agent-cursor", "other"):
                db.execute("INSERT INTO cursorDiskKV VALUES (?,?)",
                           ("composerData:" + sid, json.dumps({"createdAt": self.now, "name": "Example"})))
                for field, usage in [("tokenCount", self.usage), ("usageData", {"outputTokens": 5}),
                                     ("zero", {"inputTokens": 0, "outputTokens": 0})]:
                    data = {"tokenCount" if field == "zero" else field: usage}
                    db.execute("INSERT INTO cursorDiskKV VALUES (?,?)",
                               (f"bubbleId:{sid}:{sid}-{field}", json.dumps(data).encode()))
            db.commit()

    def test_t3_measured_turn(self):
        result = parse_t3_grok_build_db(self.t3)
        call, = result.calls
        self.assertEqual((call.platform, call.session_id, call.call_id, call.client),
                         ("Grok Build", "agent-cursor", "turn-cursor", "t3"))
        self.assertEqual((call.uncached_input, call.total_tokens, call.reasoning_tokens), (250, 1120, 120))
        self.assertEqual((call.duration_sec, call.tool_sec, call.thinking_sec), (120, 22, 17))
        self.assertEqual((call.ttft_sec, call.decode_sec), (None, None))
        self.assertEqual(result.extra_sessions[0].cwd, "/project")
        self.assertFalse(list(self.t3.parent.glob("statev2.sqlite-*")))

    def test_cursor_dedup_incremental_and_removal(self):
        self.make_cursor()
        result = parse_cursor_vscdb(self.cursor, {"agent-cursor"})
        self.assertEqual([c.total_tokens for c in result.calls], [1120, 5])
        self.assertTrue(all(c.client == "native" and c.session_id == "other" for c in result.calls))
        self.assertFalse(list(self.cursor.parent.glob("state.vscdb-*")))
        self.assertEqual(self.store.sync()["totalCalls"], 3)
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        self.assertTrue(self.store.get_source_summary()[0]["Grok Build"])
        with contextlib.closing(sqlite3.connect(self.t3)) as db:
            self.usage["outputTokens"] = 200
            db.execute("UPDATE orchestration_v2_projection_provider_turns SET payload_json=? WHERE thread_id='cursor'",
                       (json.dumps({"turnTokenUsage": self.usage}),))
            db.commit()
        with patch("agent_confluo.cache.parse_cursor_vscdb", side_effect=AssertionError("unchanged ownership")):
            self.assertEqual(self.store.sync()["totalCalls"], 3)
        with contextlib.closing(self.store._connect(readonly=True)) as con:
            self.assertEqual(tuple(con.execute("SELECT client,total_tokens FROM calls WHERE call_id='turn-cursor'").fetchone()),
                             ("t3", 1200))
        self.t3.unlink()
        self.assertEqual(self.store.sync()["totalCalls"], 4)
        self.cursor.unlink()
        self.assertEqual(self.store.sync()["totalCalls"], 0)
        self.assertFalse(self.store.get_source_summary()[0]["Grok Build"])

    def test_legacy_db_and_symlinks(self):
        legacy = self.t3.with_name("state.sqlite")
        with contextlib.closing(sqlite3.connect(legacy)) as db:
            db.execute("CREATE TABLE threads (id TEXT)")
        self.assertEqual(parse_t3_grok_build_db(legacy).calls, [])
        link = self.t3.with_name("link.sqlite")
        try:
            link.symlink_to(self.t3)
        except OSError:
            self.skipTest("symlinks unavailable")
        self.assertEqual(parse_t3_grok_build_db(link).calls, [])

    def test_fourteen_days(self):
        self.store.sync()
        _, _, starts, _ = _build_time_grid("14d", self.now)
        self.assertEqual(len(starts), 14)
        self.assertTrue(all(time.localtime(ts).tm_hour == 0 for ts in starts))
        live = build_live_snapshot(self.store, rng="14d", now_ts=self.now + 120)
        demo = build_demo_snapshot(rng="14d")
        for snap in (live, demo):
            self.assertEqual(len(snap["series"]["labels"]), 14)
            self.assertEqual(snap["series"]["step"], 2)
            self.assertEqual(len(snap["series"]["byPf"]["Grok Build"]["calls"]), 14)
        self.assertEqual(live["series"]["labels"], _build_time_grid("14d", self.now + 120)[3])
        self.assertIsNone(live["models"][0]["raw"])
        self.assertIsNone(live["models"][0]["ttft"])
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        self.assertRegex(html, r"const VALID_RNGS = .*'7d', '14d', '30d'")
        self.assertIn('<button data-rng="14d" class="rng-b pill-b">近 14 天</button>', html)
        self.assertIn("['14d','14d']", html)

    def test_grok_rates_and_labels(self):
        for model, label, rate, multiplier in [
            ("grok-4.7", "Grok 4.7", ModelRate(2, .5, 2, 6), 2),
            ("xai/grok-4.7", "Grok 4.7", ModelRate(2, .5, 2, 6), 2),
            ("x-ai/grok-4.6", "Grok 4.6", ModelRate(2, .5, 2, 6), 2),
            ("x-ai:grok-4.5", "Grok 4.5", ModelRate(2, .3, 2, 6), 2),
            ("grok-4.3", "Grok 4.3", ModelRate(1.25, .2, 1.25, 2.5), 2),
            ("grok-4-20", "Grok 4.20", ModelRate(1.25, .2, 1.25, 2.5), 2),
            ("grok-code-fast", "Grok Code Fast", ModelRate(1, .2, 1, 2), 1),
            ("grok-4-1-fast", "Grok 4.1 Fast", ModelRate(.2, .05, .2, .5), 1),
            ("composer-2.5", "Composer 2.5", ModelRate(1.25, .125, 1.25, 5), 1),
        ]:
            with self.subTest(model=model):
                self.assertEqual(lookup_rate(model), rate)
                self.assertEqual(format_model_label(model, "Pi")[0], "Pi · " + label)
                base = compute_cost_and_savings(model, 100000, 80000, 20000, 1000)[0]
                long = compute_cost_and_savings(model, 200000, 160000, 40000, 2000)[0]
                self.assertAlmostEqual(long, 2 * multiplier * base)
