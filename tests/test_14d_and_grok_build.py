import contextlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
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
        auth_env = patch.dict(os.environ, AGENT_CONFLUO_CURSOR_CONFIG=str(root / "cursor_auth.json"))
        auth_env.start()
        self.addCleanup(auth_env.stop)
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
        self.assertEqual((call.duration_sec, call.tool_sec, call.thinking_sec), (98, 22, 17))
        self.assertEqual((call.ttft_sec, call.decode_sec), (None, None))
        self.assertEqual(result.extra_sessions[0].cwd, "/project")
        self.assertFalse(list(self.t3.parent.glob("statev2.sqlite-*")))

    def test_t3_precedes_desktop_hook_and_account(self):
        sid = "agent-cursor"
        self.store.cursor_hook_events_path.write_text(json.dumps(dict(
            conversation_id=sid, generation_id="gen", event="stop", ts=self.now, output_tokens=10)), encoding="utf-8")
        self.store.cursor_account_usage_path.write_text(json.dumps([dict(
            conversation_id=sid, id="bill", ts=self.now + 115, output_tokens=10)]), encoding="utf-8")
        self.assertEqual(self.store.sync()["totalCalls"], 1)
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        with contextlib.closing(self.store._connect(readonly=True)) as db:
            self.assertEqual(tuple(db.execute("SELECT client, output_tokens FROM calls").fetchone()), ("t3", 120))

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

    def test_grok_platform_pricing_and_fast_aliases(self):
        for tokens in (200000, 200001, 220000, 256000, 256001, 260000):
            for platform in ("Grok Build", "Pi", ""):
                threshold = 256000 if platform == "Grok Build" else 200000
                factor = 2 if tokens > threshold else 1
                expected = (2 * (tokens - 10000) + .5 * 10000 + 6 * 1000) / 1e6 * factor
                for model, tier, speed in [("grok-4.7", "", 1), ("grok-4.7", "fast", 2),
                                           ("grok-4.7-fast", "", 2), ("xai/grok-4.7-high-fast", "fast", 2)]:
                    with self.subTest(tokens=tokens, platform=platform, model=model, tier=tier):
                        cost, saved = compute_cost_and_savings(model, tokens - 10000, 10000, 0, 1000,
                                                               platform=platform, service_tier=tier)
                        self.assertAlmostEqual(cost, expected * speed)
                        self.assertAlmostEqual(saved, .015 * factor * speed)
        for version in ("4.7", "4.6", "4.5", "4.3", "4.20"):
            for suffix in ("-fast", "-high-fast"):
                model = f"xai/grok-{version}{suffix}"
                self.assertEqual(format_model_label(model, "Pi"), (f"Pi · Grok {version}", "fast"))
                self.assertEqual(format_model_label(model, "Grok Build"), (f"Grok {version}", "fast"))
        for model, expected in [("grok-4-fast", .75), ("grok-4-1-fast", .75), ("grok-code-fast", 3.2)]:
            for tier in ("", "fast"):
                cost, _ = compute_cost_and_savings(model, 1000000, 1000000, 0, 1000000, service_tier=tier)
                self.assertAlmostEqual(cost, expected)

    def test_grok_fast_sku_and_suffixes(self):
        from agent_confluo.parsers.pi_agent import _parse_native_cost_parts
        from agent_confluo.pricing import has_explicit_rate, has_specific_model_rate, service_tier_multiplier

        for model in ("grok-4.1-fast", "x-ai/grok-4.1-fast", "grok-4.1-fast-reasoning"):
            self.assertEqual(lookup_rate(model), ModelRate(.20, .05, .20, .50))
            self.assertTrue(has_explicit_rate(model) and has_specific_model_rate(model))
            self.assertEqual(service_tier_multiplier("fast", model), 1)
            self.assertEqual(service_tier_multiplier("", model), 1)
            label, sub = format_model_label(model, "Pi")
            self.assertTrue(label.startswith("Pi · Grok 4.1 Fast"))
            self.assertNotEqual(sub, "fast")
            usage = {"cost": {"total": 123, "totalFromProvider": False}}
            self.assertIsNone(_parse_native_cost_parts(usage, model)[0])
            usage["cost"]["totalFromProvider"] = True
            self.assertEqual(_parse_native_cost_parts(usage, model)[0], 123)
        for suffix in ("fast-20260401", "fast-preview", "fast:latest", "2026-fast"):
            model = "grok-4.7-" + suffix
            self.assertEqual(format_model_label(model, "Grok Build"), ("Grok 4.7", "fast"))
            self.assertEqual(service_tier_multiplier("", model), 2)
        for suffix in ("fastest", "breakfast", "ultrafast-preview"):
            self.assertEqual(service_tier_multiplier("", "grok-4.7-" + suffix), 1)

    def test_hook_subprocess_light_imports(self):
        import sys

        env = dict(os.environ, AGENT_CONFLUO_CACHE_DIR=str(self.store.cache_dir), PYTHONPROFILEIMPORTTIME="1")
        hook = ["hook", "cursor", "--event", "stop"]
        setup = ["setup", "cursor-hooks", "--status", "--hooks-file", str(self.t3.parent / "hooks.json")]
        for args, payload in ((hook, ""), (hook, '{"conversation_id":"sid","output_tokens":42}'), (setup, "")):
            proc = subprocess.run([sys.executable, "-m", "agent_confluo", *args], input=payload,
                                  env=env, capture_output=True, text=True, check=True, encoding="utf-8")
            if args == hook:
                self.assertEqual(proc.stdout.strip(), "{}")
            self.assertIn("agent_confluo.cursor_hooks", proc.stderr)
            for name in ("server", "cloud_sync", "cache", "parsers", "service", "updater"):
                self.assertNotIn("agent_confluo." + name, proc.stderr)
            self.assertNotIn("sqlite3", proc.stderr)
        self.assertEqual(json.loads(self.store.cursor_hook_events_path.read_bytes())["output_tokens"], 42)

    def test_store_reader_checkpoint_reuse(self):
        from agent_confluo.parsers import cursor_store as cs

        index = self.make_sdk()
        store = index.parent / "agents/hashed/store.db"
        ref = json.loads(cs.sdk_runs(index)["cursor"]["latest_checkpoint_ref_json"])["blobId"]
        with patch.object(cs, "open_third_party_sqlite_ro_with_state",
                          return_value=contextlib.nullcontext((None, True))):
            self.assertFalse(cs.read_run_timing(store, ref, "req").ttft)
        with patch.object(cs, "open_third_party_sqlite_ro_with_state",
                          wraps=cs.open_third_party_sqlite_ro_with_state) as opened:
            with cs.StoreReader() as reader:
                first = cs.read_run_timing(store, ref, "req", reader)
                self.assertEqual(first.ttft, [.805, 1.031])
                self.assertEqual(cs.read_run_timing(store, ref, "", reader).ttft, first.ttft)
            first.ttft.clear()
            self.assertEqual(cs.read_run_timing(store, ref, "req").ttft, [.805, 1.031])
            opened.assert_called_once_with(store)
            for _ in range(2):
                self.assertFalse(cs.read_run_timing(store, ref, "missing").ttft)
            self.assertEqual(opened.call_count, 3)

    def test_sdk_store_changes_are_local(self):
        from agent_confluo import cache

        index = self.make_sdk()
        other = self.t3.parent / "standalone"
        shutil.copytree(index.parent, other)
        other_store = other / "agents/hashed/store.db"
        with contextlib.closing(sqlite3.connect(other / "index.db")) as db:
            db.execute("UPDATE runs SET agent_id='standalone',run_id='other'")
            db.commit()
        with contextlib.closing(sqlite3.connect(other_store)) as db:
            db.execute("UPDATE meta SET value=?", (json.dumps({"agentId": "standalone"}),))
            db.commit()
        self.store.cursor_sdk_store_roots.append(other)
        self.assertEqual(self.store.sync()["totalCalls"], 2)
        with patch.object(cache, "parse_t3_grok_build_db", wraps=cache.parse_t3_grok_build_db) as t3, \
                patch.object(cache, "parse_sdk_index", wraps=cache.parse_sdk_index) as sdk:
            with contextlib.closing(sqlite3.connect(other_store)) as db:
                db.execute("INSERT INTO meta VALUES ('1','changed')")
                db.commit()
            self.assertEqual(self.store.sync()["totalCalls"], 2)
            t3.assert_not_called()
            self.assertEqual([c.args[0] for c in sdk.call_args_list], [other / "index.db"])
            sdk.reset_mock()
            with contextlib.closing(sqlite3.connect(index.parent / "agents/hashed/store.db")) as db:
                db.execute("INSERT INTO meta VALUES ('1','changed')")
                db.commit()
            self.assertEqual(self.store.sync()["totalCalls"], 2)
            t3.assert_called_once()
            self.assertEqual([c.args[0] for c in sdk.call_args_list], [index])

    def test_cached_provider_rotations_and_desktop_logs(self):
        from agent_confluo.parsers import grok_build as gb

        root = self.t3.parent
        rotated = root / "events.cursor.log.1"
        active = root / "events.cursor.log"
        desktop = root / "Cursor Structured Logs.log"
        lines = self.protocol_lines()
        rotated.write_text("".join(lines[:3]), encoding="utf-8")
        active.write_text("".join(lines[3:5]), encoding="utf-8")
        desktop.write_text(json.dumps(dict(event="agent.turn.outcome", timestamp=self.now,
                                           conversation_id="sid", ttft_ms=405)), encoding="utf-8")
        with patch.object(gb, "_lines", wraps=gb._lines) as reads:
            self.assertEqual(gb._protocol([root], "cursor")["cursor"]["a"]["think"], 1500)
            self.assertEqual(gb.load_cursor_desktop_ttft_map([root])["sid", self.now]["ttft_sec"], .405)
            self.assertEqual(reads.call_count, 3)
            reads.reset_mock()
            active.write_text("".join(lines[3:]), encoding="utf-8")
            self.assertEqual(list(gb._protocol([root], "cursor")["cursor"]), ["a", "b"])
            self.assertTrue(gb.load_cursor_desktop_ttft_map([root]))
            self.assertEqual([c.args[0] for c in reads.call_args_list], [active])

    def test_grok_fast_sources(self):
        from agent_confluo.parsers.grok_build import parse_cursor_hooks, parse_sdk_index

        def check(calls):
            self.assertTrue(calls)
            for call in calls:
                self.assertEqual((call.service_tier, call.model_sub), ("fast", "fast"))

        for options in ({"options": {"fast": True}}, {"fast": "true"}, {}):
            with contextlib.closing(sqlite3.connect(self.t3)) as db:
                model = "grok-4.7" if options else "grok-4.7-high-fast"
                db.execute("UPDATE orchestration_v2_projection_runs SET payload_json=? WHERE provider='cursor'",
                           (json.dumps({"modelSelection": {"model": model, **options}}),))
                db.commit()
            check(parse_t3_grok_build_db(self.t3).calls)
        with contextlib.closing(sqlite3.connect(self.t3)) as db:
            db.execute("UPDATE orchestration_v2_projection_runs SET payload_json=? WHERE provider='cursor'",
                       (json.dumps({"modelSelection": {"model": "grok-4.7"}}),))
            db.commit()
        index = self.make_sdk()
        with contextlib.closing(sqlite3.connect(index)) as db:
            db.execute("ALTER TABLE runs ADD COLUMN model_params_json TEXT")
            db.execute("UPDATE runs SET model_params_json=?", (json.dumps([{"id": "fast", "value": "true"}]),))
            db.commit()
        check(parse_sdk_index(index).calls)
        logs = self.t3.parent / "logs/provider"
        logs.mkdir(parents=True)
        path = logs / "events.cursor.log"
        path.write_text("".join(self.protocol_lines()).replace('"inputTokens": 120000', '"inputTokens": 220000'), encoding="utf-8")
        check(parse_t3_grok_build_db(self.t3, [logs], [index.parent]).calls)
        self.store.sync()
        with contextlib.closing(self.store._connect(readonly=True)) as db:
            rows = db.execute("SELECT model_sub, cost_usd FROM calls").fetchall()
            self.assertEqual(len(rows), 2)
            for sub, cost in rows:
                self.assertEqual(sub, "fast")
                self.assertAlmostEqual(cost, 2 * (.24 + .05 + .0018))
        for value in (True, "true", False, "false"):
            hook = self.store.cursor_hook_events_path
            hook.write_text(json.dumps(dict(event="stop", ts=self.now, conversation_id="session",
                                            model="grok-4.7", model_params={"fast": value}, output_tokens=50)), encoding="utf-8")
            call, = parse_cursor_hooks(hook).calls
            if value in (True, "true"):
                check([call])
            else:
                self.assertEqual(call.service_tier, "")

    def make_sdk(self):
        import hashlib

        def varint(value):
            data = bytearray()
            while value > 127:
                data.append((value & 127) | 128)
                value >>= 7
            return bytes(data + bytes([value]))

        def field(key, value):
            if isinstance(value, int):
                return varint(key * 8) + varint(value)
            return varint(key * 8 + 2) + varint(len(value)) + value

        root = self.t3.parent / "sdk"
        store = root / "agents/hashed/store.db"
        store.parent.mkdir(parents=True)
        with contextlib.closing(sqlite3.connect(store)) as db:
            db.executescript("CREATE TABLE blobs(id TEXT PRIMARY KEY,data BLOB); CREATE TABLE meta(key,value);")
            db.execute("INSERT INTO meta VALUES ('0',?)", (json.dumps({"agentId": "agent-cursor"}).encode().hex(),))

            def blob(data):
                ref = hashlib.sha256(data)
                db.execute("INSERT INTO blobs VALUES (?,?)", (ref.hexdigest(), data))
                return ref.digest()

            base = self.now * 1000
            user = blob(field(25, base) + field(26, base + 20000))
            steps = [
                field(3, field(2, 1500) + field(3, base + 805) + field(4, base + 2305)),
                field(1, field(2, base + 2310) + field(3, base + 2400)),
                field(2, field(57, b"tool") + field(59, base + 3000) + field(60, base + 8000)),
                field(2, field(57, b"tool2") + field(59, base + 4000) + field(60, base + 9000)),
                field(1, field(2, base + 10031) + field(3, base + 11000)),
            ]
            turn = field(1, user) + b"".join(field(2, blob(step)) for step in steps) + field(3, b"req")
            checkpoint = blob(field(8, blob(field(1, turn))) + field(5, field(1, 123))
                              + field(52, field(1, b"req") + field(3, base) + field(4, base + 20000)))
            db.commit()
        index = root / "index.db"
        with contextlib.closing(sqlite3.connect(index)) as db:
            db.executescript("""
                CREATE TABLE agents(agent_id,name,workspace_ref);
                INSERT INTO agents VALUES ('agent-cursor','SDK example','/project');
                CREATE TABLE runs(run_id,request_id,agent_id,model,status,started_at,finished_at,
                                  usage_json,latest_checkpoint_ref_json);
            """)
            db.execute("INSERT INTO runs VALUES ('cursor','req','agent-cursor','grok-4.7','FINISHED',?,?,?,?)",
                       (self.now, self.now + 20, json.dumps(self.usage), json.dumps({"blobId": checkpoint.hex()})))
            db.commit()
        self.store.cursor_sdk_store_roots = [root]
        return index

    def protocol_lines(self):
        from datetime import datetime, timezone

        def line(offset, kind, **fields):
            stamp = datetime.fromtimestamp(self.now + offset, timezone.utc).isoformat(timespec="milliseconds")
            payload = {"type": "interaction.update", "runId": "cursor", "update": {"type": kind, **fields}}
            return f"[{stamp.replace('+00:00', 'Z')}] NTIVE: " + json.dumps(
                {"provider": "cursor", "event": {"payload": payload}}) + "\n"

        usage = {"inputTokens": 120000, "cacheReadTokens": 100000, "cacheWriteTokens": 100,
                 "outputTokens": 300, "reasoningTokens": 120}
        return [
            line(2, "step-started", stepId=0),
            line(3, "thinking-completed", thinkingDurationMs=1500),
            line(3.5, "tool-requests-listed", callCount=2),
            line(304.5, "model-call-completed", modelCallId="a", usage=usage),
            line(304.6, "step-completed", stepDurationMs=302600),
            line(310, "step-started", stepId=1),
            line(312, "model-call-completed", modelCallId="b", usage=usage),
            line(312.1, "step-completed", stepDurationMs=1800),
        ]

    def test_protocol_steps_and_sdk_dedup(self):
        from agent_confluo.parsers import parse_sdk_index
        from agent_confluo.parsers.cursor_store import read_run_timing

        index = self.make_sdk()
        standalone, = parse_sdk_index(index).calls
        self.assertEqual((standalone.client, standalone.duration_sec, standalone.tool_sec), ("native", 14, 6))
        self.assertFalse(parse_sdk_index(index, excluded_run_ids={"cursor"}).calls)
        store = index.parent / "agents/hashed/store.db"
        with contextlib.closing(sqlite3.connect(index)) as db:
            ref = json.loads(db.execute("SELECT latest_checkpoint_ref_json FROM runs").fetchone()[0])["blobId"]
        timing = read_run_timing(store, ref, "req")
        self.assertEqual(timing.ttft, [.805, 1.031])
        self.assertEqual(timing.used_tokens, 123)
        logs = self.t3.parent / "logs/provider"
        logs.mkdir(parents=True)
        lines = self.protocol_lines()
        (logs / "events.cursor.log.1").write_text("".join(lines[:5]), encoding="utf-8")
        path = logs / "events.cursor.log"
        path.write_text("".join(lines[3:]), encoding="utf-8")
        calls = parse_t3_grok_build_db(self.t3, [logs], [index.parent]).calls
        first, last = calls
        self.assertEqual((first.ttft_sec, first.decode_sec, first.duration_sec, first.tool_sec), (.805, 2, 2.805, 301))
        self.assertEqual((last.ttft_sec, last.decode_sec, last.duration_sec), (1.031, 1.8, 2.831))
        self.assertEqual((first.uncached_input, first.thinking_sec, last.gap_sec), (19900, 1.5, 4.669))
        self.assertEqual(self.store.sync()["totalCalls"], 2)
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        snap = build_live_snapshot(self.store, rng="14d", now_ts=self.now + 320)
        model, = snap["models"]
        for key in ("raw", "ttft", "ttftP50", "ttftP95"):
            self.assertGreater(model[key], 0)
        self.assertTrue(any(model["sp"]))
        self.assertTrue(any(snap["series"]["byPf"]["Grok Build"]["otps"]))
        path.unlink()
        self.assertEqual(self.store.sync()["totalCalls"], 1)
        (logs / "events.cursor.log.1").unlink()
        self.store.sync()
        with contextlib.closing(self.store._connect(readonly=True)) as con:
            self.assertEqual(tuple(con.execute("SELECT call_id,duration_sec,tool_sec FROM calls").fetchone()),
                             ("turn-cursor", 98, 22))
        self.t3.unlink()
        self.assertEqual(self.store.sync()["totalCalls"], 1)
        self.assertFalse(list(store.parent.glob("store.db-*")))

    def test_protocol_missing_store_and_write_guard(self):
        from agent_confluo.aggregator import get_session_all_turns

        logs = self.t3.parent / "logs/provider"
        logs.mkdir(parents=True)
        path = logs / "events.cursor.log"
        lines = self.protocol_lines()
        path.write_text("".join(lines), encoding="utf-8")
        self.store.sync()
        turns = get_session_all_turns(self.store, "Grok Build", "agent-cursor")["turns"]
        self.assertTrue(turns[0]["rNative"])
        self.assertEqual((turns[0]["r"], turns[0]["p"], turns[0]["ttft"]), (1.5, 0, "-"))
        path.write_text("".join(lines).replace('"reasoningTokens": 120', '"reasoningTokens": 12')
                        .replace('"stepDurationMs": 1800', '"stepDurationMs": 100'), encoding="utf-8")
        first, last = parse_t3_grok_build_db(self.t3).calls
        self.assertEqual(first.thinking_sec, 0)
        self.assertIsNone(first.ttft_sec)
        self.assertEqual(last.decode_sec, 0)
        self.assertIsNone(last.duration_sec)

    def test_reconnect_skips_unmatched_server_step(self):
        from agent_confluo.parsers.cursor_store import RunTiming
        from agent_confluo.parsers.grok_build import _protocol, _step_calls

        root = self.t3.parent
        (root / "events.cursor.log").write_text("".join(self.protocol_lines()), encoding="utf-8")
        steps = _protocol([root], "cursor")["cursor"]
        timing = RunTiming(ttft=[.9, .805, 1.031], thinking_ms=[750, 1500, 0])
        calls = list(_step_calls(steps, "agent", "grok-4.7", timing))
        self.assertEqual([c.ttft_sec for c in calls], [.805, 1.031])
        self.assertEqual(sum(c.output_tokens for c in calls), 600)
        self.assertEqual(sum(c.total_input for c in calls), 240000)

    def test_cli_otel_and_desktop(self):
        import http.client
        import threading
        from agent_confluo.server import create_server
        from agent_confluo.otlp_receiver import extract_grok_otlp_timing_records
        from agent_confluo.parsers import load_cursor_desktop_ttft_map, parse_grok_cli

        root = self.t3.parent
        desktop = root / "Cursor Structured Logs 1.log"
        desktop.write_text(json.dumps({"event": "agent.turn.outcome", "timestamp": self.now, "ttft_ms": 805,
                                       "conversation_id": "agent", "request_id": "req"}), encoding="utf-8")
        with desktop.open("a", encoding="utf-8") as stream:
            stream.write("\n2026-08-22 01:49:18.847 [info] " + json.dumps({
                "message": "Received first token",
                "metadata": {"composerId": "desktop", "requestId": "req", "timeToFirstTokenMs": 651},
            }))
        timings = load_cursor_desktop_ttft_map([root])
        self.assertEqual(next(v["ttft_sec"] for (sid, ts), v in timings.items() if sid == "desktop"), .651)
        self.assertEqual(load_cursor_desktop_ttft_map([root])[("agent", self.now)]["ttft_sec"], .805)
        path = root / "sessions/example/updates.jsonl"
        path.parent.mkdir(parents=True)
        usage = {"costUsdTicks": 2500000000, "modelUsage": {"grok-4.7": {
            "inputTokens": 200, "cachedReadTokens": 80, "cacheCreationTokens": 10, "outputTokens": 50}}}
        item = {"params": {"sessionId": "private-session", "_meta": {"agentTimestampMs": self.now * 1000},
                           "update": {"sessionUpdate": "turn_completed", "prompt_id": "private-prompt", "usage": usage}}}
        path.write_text((json.dumps(item) + "\n") * 2, encoding="utf-8")
        call, = parse_grok_cli(path).calls
        self.assertEqual((call.uncached_input, call.native_cost_usd, call.ts), (110, .25, self.now))
        self.store.grok_cli_roots = [root]
        self.store.sync()
        point = {"timeUnixNano": str(self.now * 10**9), "asDouble": 1.25,
                 "attributes": [{"key": "session.id", "value": {"stringValue": "private-session"}},
                                {"key": "prompt", "value": {"stringValue": "private-prompt"}}]}
        metrics = [{"name": "grok_code.turn.ttft", "unit": "s", "gauge": {"dataPoints": [point]}}]
        scope = {"scope": {"name": "ai.xai.grok_code"}, "metrics": metrics}
        payload = {"resourceMetrics": [{"scopeMetrics": [scope]}]}
        records = extract_grok_otlp_timing_records(payload)
        self.assertEqual(records[0]["ttft_ms"], 1250)
        self.assertNotIn("private", json.dumps(records))
        log = {"eventName": "grok_code.turn.ttfm", "timeUnixNano": point["timeUnixNano"],
               "body": {"doubleValue": 500}}
        block = {"scope": scope["scope"], "logRecords": [log]}
        self.assertEqual(extract_grok_otlp_timing_records({"resourceLogs": [{"scopeLogs": [block]}]}),
                         [{"ts": self.now, "ttfm_ms": 500}])
        server, _ = create_server(port=0, store=self.store)
        with server:
            server.timeout = 5
            thread = threading.Thread(target=server.handle_request, daemon=True)
            thread.start()
            try:
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)) as conn:
                    conn.request("POST", "/v1/metrics", json.dumps(payload),
                                 {"Content-Type": "application/json", "Connection": "close"})
                    response = conn.getresponse()
                    self.assertEqual(response.status, 200, response.read())
            finally:
                thread.join(timeout=6)
        self.assertNotIn("private", self.store.grok_otel_path.read_text(encoding="utf-8"))
        if os.name != "nt":
            self.assertEqual(self.store.grok_otel_path.stat().st_mode & 0o777, 0o600)
        self.store.sync()
        with contextlib.closing(self.store._connect(readonly=True)) as con:
            self.assertEqual(tuple(con.execute("SELECT ttft_sec,cost_usd FROM calls WHERE client='native'").fetchone()),
                             (1.25, .25))

    @unittest.skipUnless(shutil.which("node"), "Node required")
    def test_dashboard_measured_e2e_fallback(self):
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        spark = html[html.index("const grokTiming ="):html.index("const mTokTip =")]
        metric = next(line.strip() for line in html.splitlines() if "else if (ST.kpi === 'tps') val =" in line)
        js = """
const assert = require('node:assert/strict');
const m = {pf:'Grok Build', sp:Object.freeze([null,null]), spE2e:[10,20], vis:9, e2e:15};
const L=(zh,en)=>en, escHtml=String, trDyn=String, arrMin=a=>Math.min(...a), arrMax=a=>Math.max(...a);
const sf=1, col='black', rngLabel='14d', renderGapLine=(...args)=>args.at(-1);
""" + spark + """
assert.ok(spCellHtml.includes('E2E') && spCellHtml.includes('3 2'));
assert.ok(spTip.includes('measured E2E'));
assert.deepEqual(m.sp,[null,null]);
const ST={kpi:'tps',tpsMetric:'otps'}, otps=null, e2e=15;
let val=99;
if (false) {} """ + metric + """
assert.equal(val,null);
"""
        subprocess.run(["node"], input=js, text=True, encoding="utf-8", check=True)
