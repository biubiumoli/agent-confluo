from concurrent.futures import ThreadPoolExecutor
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch, Mock

from agent_confluo import cursor_account as account, cursor_hooks as hooks
from agent_confluo.aggregator import build_live_snapshot, _build_quotas
from agent_confluo.cache import TelemetryStore
from agent_confluo.cli import main
from agent_confluo.parsers.grok_build import parse_cursor_hooks
from agent_confluo.server import ConfluoContext


class CursorTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = root = Path(tmp.name)
        self.cache = root / "private cache"
        self.ledger = self.cache / "cursor_hook_events.jsonl"
        self.store = TelemetryStore(cache_dir=self.cache, codex_root=root / "codex", pi_root=root / "pi",
                                    agy_root=root / "agy", claude_root=root / "claude", t3_db_paths=[],
                                    cursor_vscdb_paths=[], skydive_root=root / "sky", cursor_log_roots=[root / "logs"])
        self.addCleanup(self.store.close)
        env = patch.dict(os.environ, CURSOR_API_KEY="", CURSOR_AUTH_TOKEN="")
        env.start()
        self.addCleanup(env.stop)
        self.now = int(time.time()) - 90
        self.quota = {"billingCycleEnd": str((self.now + 864000) * 1000),
                      "planUsage": {"totalSpend": 1250, "limit": 5000, "totalPercentUsed": 25}}
        self.usage = {"timestamp": str(self.now * 1000), "model": "grok-4.7", "conversationId": "abc",
                      "clientType": "desktop", "prompt": "sensitive", "tokenUsage": {
                          "inputTokens": 300, "cacheReadTokens": 700, "cacheWriteTokens": 10,
                          "outputTokens": 100, "totalCents": 11.25}}

    def cli(self, argv, raw="", rc=0):
        out = io.StringIO()
        with patch("sys.stdin", io.StringIO(raw)), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            self.assertEqual(main(argv + ["--cache-dir", str(self.cache)]), rc)
        return out.getvalue()

    def rows(self):
        with contextlib.closing(self.store._connect(readonly=True)) as con:
            return [dict(row) for row in con.execute("SELECT * FROM calls ORDER BY ts")]

    def test_setup_and_remove(self):
        path = self.root / "hooks.json"
        original = {"version": 1, "hooks": {"stop": [{"command": "echo user"}], "sessionEnd": []}, "extra": 2}
        path.write_text(json.dumps(original), encoding="utf-8")
        mode = path.stat().st_mode
        args = ["setup", "cursor-hooks", "--hooks-file", str(path)]
        self.cli(args)
        first = path.read_bytes()
        self.cli(args)
        self.assertEqual(path.read_bytes(), first)
        self.assertEqual(path.stat().st_mode, mode)
        config = json.loads(first)
        for name in hooks.EVENTS:
            command = config["hooks"][name][-1]["command"]
            self.assertIn("agent_confluo hook cursor --event " + name, command)
        self.assertIn("installed", self.cli(args + ["--status"]))
        self.assertEqual(path.read_bytes(), first)
        self.cli(args + ["--uninstall"])
        self.assertEqual(json.loads(path.read_bytes()), original)

    def test_hook_refuses_symlinks(self):
        target = self.root / "target"
        target.write_text('{"version":1,"hooks":{}}')
        try:
            self.ledger.symlink_to(target)
        except OSError:
            self.skipTest("symlink not available")
        self.cli(["setup", "cursor-hooks", "--hooks-file", str(self.ledger)], rc=1)
        self.assertEqual(self.cli(["hook", "cursor"], '{"event":"stop","conversation_id":"x"}'), "{}\n")
        self.assertEqual(target.read_text(), '{"version":1,"hooks":{}}')

    def test_stdin_privacy_rotation(self):
        args = ["hook", "cursor", "--event", "stop"]
        for invalid in ("", "bad", "null", "[]", " " * (2 << 20) + "{}"):
            self.assertEqual(self.cli(args, invalid), "{}\n")
        self.assertFalse(self.ledger.exists())
        data = dict(conversation_id="abc", generation_id="turn", prompt="sensitive", text="sensitive",
                    model_id="grok-4.7", model_params=[{"id": "fast", "value": True},
                    {"id": "reasoning_effort", "value": "sensitive"}], file_path="/private/sensitive",
                    token="sensitive", input_tokens=100, output_tokens=20, duration_ms=400)
        self.ledger.write_bytes(b'{"old":true}\n' * 9000)
        with patch.object(hooks, "_ROTATE", 100000):
            self.assertEqual(self.cli(args, json.dumps(data)), "{}\n")
        lines = self.ledger.read_text().splitlines()
        self.assertLessEqual(len(lines), 8000)
        self.assertNotIn("sensitive", lines[-1])
        self.assertEqual(json.loads(lines[-1])["model_params"], {"fast": True})
        if os.name != "nt":
            self.assertEqual(self.ledger.stat().st_mode & 0o777, 0o600)

    def write_hooks(self):
        for offset, event, duration in [(0, "beforeSubmitPrompt", 0), (1, "afterAgentThought", 500),
                                        (2, "afterAgentThought", 600), (8, "afterAgentResponse", 0), (9, "stop", 0)]:
            with patch("agent_confluo.cursor_hooks.time.time", return_value=self.now + offset):
                hooks.collect(self.ledger, dict(conversation_id="abc", generation_id="gen", model="grok-4.7",
                                                input_tokens=1000, output_tokens=100, cache_read_tokens=700,
                                                duration_ms=duration), event)

    def test_hooks_native_timing_and_incremental_logs(self):
        self.write_hooks()
        self.assertFalse(parse_cursor_hooks(self.ledger, {"abc"}).calls)
        self.store.sync()
        row, = self.rows()
        self.assertEqual((row["duration_sec"], row["thinking_sec"], row["output_tokens"]), (9, 1.1, 100))
        self.assertIsNone(row["ttft_sec"])
        path = self.root / "logs/Cursor Structured Logs.log"
        path.parent.mkdir()
        path.write_text(json.dumps(dict(event="agent.turn.outcome", conversation_id="abc", ttft_ms=805,
                                        timestamp=self.now + 1)), encoding="utf-8")
        self.store.sync()
        row, = self.rows()
        self.assertEqual((row["ttft_sec"], row["decode_sec"], row["has_native_timing"]), (.805, None, 1))
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        snap = build_live_snapshot(self.store, rng="14d")
        model, = snap["models"]
        self.assertIsNone(model["raw"])
        self.assertFalse(any(model["sp"]))
        self.assertTrue(any(model["spE2e"]))

    def test_account_connect_and_reconciliation(self):
        os.environ["CURSOR_API_KEY"] = "sensitive-api-key"
        token = "sensitive-access-token"
        historical = dict(self.usage, timestamp=str((self.now - 3600) * 1000))
        responses = [{"accessToken": token}, {"teams": [{"id": 10}]}, {"userId": 2},
                     {"totalUsageEventsCount": 2, "usageEventsDisplay": [self.usage]},
                     {"totalUsageEventsCount": 2, "usageEventsDisplay": [historical]}, {}, self.quota]
        with patch.object(account.http.client, "HTTPSConnection") as connect:
            conn = connect.return_value
            conn.getresponse.side_effect = [Mock(status=200, read=Mock(return_value=json.dumps(d).encode())) for d in responses]
            output = self.cli(["cursor", "sync", "--days", "200"])
            self.assertIn("2 events", output)
            self.assertNotIn("sensitive", output)
            self.cli(["cursor", "status"])
            self.assertEqual(connect.call_count, 7)
            connect.assert_called_with("api2.cursor.sh", timeout=20)
            calls = [call.args for call in conn.request.call_args_list]
            self.assertEqual(calls[0][1], "/auth/exchange_user_api_key")
            self.assertEqual(calls[3][3]["connect-protocol-version"], "1")
            self.assertEqual(calls[3][3]["Authorization"], "Bearer " + token)
            body = json.loads(calls[4][2])
            self.assertEqual(body["page"], 2)
            self.assertEqual(int(body["endDate"]) - int(body["startDate"]), 90 * 86400000)
            self.assertEqual(json.loads(calls[5][2])["teamId"], 10)
            self.assertEqual(calls[-1][3]["x-cursor-client-type"], "cli")
        for path in (self.store.cursor_account_usage_path, self.store.cursor_quota_path):
            self.assertNotIn("sensitive", path.read_text())
            if os.name != "nt":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.store.sync()
        first, second = self.rows()
        self.assertEqual((first["uncached_input"], first["cost_usd"]), (300, .1125))
        self.assertGreater(first["saved_usd"], 0)
        self.write_hooks()
        self.store.sync()
        old, new = self.rows()
        self.assertEqual((old["cost_usd"], new["duration_sec"]), (.1125, 9))
        with contextlib.closing(self.store._connect(readonly=True)) as con:
            fp, = con.execute("SELECT file_path FROM sessions WHERE session_id='abc'").fetchone()
            self.assertTrue(fp.startswith("grok-build:hooks:"))
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        self.ledger.unlink()
        self.store.sync()
        self.assertEqual([r["cost_usd"] for r in self.rows()], [.1125, .1125])
        cols, _ = _build_quotas(self.store, {}, time.time())
        col, = cols
        self.assertEqual((col["id"], col["colKey"], col["txKey"], col["w7d"]["rem"]), ("cursor-main", "w", "wTx", 75))

    def test_quota_opt_in_and_errors(self):
        ctx = ConfluoContext(store=self.store, demo=False)
        with patch("agent_confluo.server.sync_agy_quota", return_value=([], 0, "agy_not_found")), \
             patch.object(account, "_post", return_value=self.quota) as post:
            res = ctx.sync_quotas()
            self.assertEqual(res["cursorStatus"], "not_configured")
            self.assertFalse(res["cursorConfigured"] or res["partialError"])
            self.assertIn("CURSOR_API_KEY", self.cli(["cursor", "status"]))
            post.assert_not_called()
            os.environ["CURSOR_AUTH_TOKEN"] = "sensitive-direct"
            res = ctx.sync_quotas()
            self.assertTrue(res["synced"] and res["cursorOk"])
            self.assertFalse(res["partialError"])
            post.assert_called_once_with("GetCurrentPeriodUsage", "sensitive-direct", {})
        self.store.cursor_quota_path.unlink()
        with patch.object(account.http.client, "HTTPSConnection") as connect:
            conn = connect.return_value
            for status, note in [(403, "error:auth"), (302, "error:http_302"), (503, "error:http_503")]:
                conn.getresponse.return_value.status = status
                self.assertEqual(account.sync_cursor(self.cache)[0], note)
            conn.request.side_effect = TimeoutError("sensitive-direct")
            self.assertEqual(account.sync_cursor(self.cache)[0], "error:TimeoutExpired")

    def test_parallel_hook_processes(self):
        def fire(i):
            return subprocess.run(
                [sys.executable, "-m", "agent_confluo", "hook", "cursor", "--event", "stop",
                 "--cache-dir", str(self.cache)],
                input=json.dumps({"conversation_id": "abc", "generation_id": str(i), "output_tokens": 100}),
                text=True, capture_output=True, timeout=20, check=True,
            ).stdout.strip()
        with ThreadPoolExecutor(max_workers=4) as pool:
            self.assertEqual(list(pool.map(fire, range(8))), ["{}"] * 8)
        self.assertEqual({json.loads(line)["generation_id"] for line in self.ledger.read_bytes().splitlines()},
                         {str(i) for i in range(8)})

    def test_sdk_ownership_and_hook_fallback(self):
        self.write_hooks()
        self.store.sync()
        root = self.root / "sdk"
        root.mkdir()
        self.store.cursor_sdk_store_roots = [root]
        index = root / "index.db"
        with contextlib.closing(sqlite3.connect(index)) as db:
            db.execute("CREATE TABLE runs(run_id,agent_id,model,status,started_at,finished_at,usage_json)")
            db.execute("INSERT INTO runs VALUES('run','abc','grok-4.7','FINISHED',?,?,?)",
                       (self.now, self.now + 8, '{"outputTokens":200}'))
            db.commit()
        self.store.sync()
        sdk, = self.rows()
        self.assertEqual(sdk["output_tokens"], 200)
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        index.unlink()
        self.store.sync()
        hook, = self.rows()
        self.assertEqual(hook["output_tokens"], 100)

    def test_unmatched_native_timing_and_subagent(self):
        self.write_hooks()
        logs = self.root / "logs"
        logs.mkdir()
        (logs / "Cursor Structured Logs.log").write_text(json.dumps(dict(
            event="agent.turn.outcome", conversation_id="abc", ttft_ms=805, timestamp=self.now + 25)))
        hooks.collect(self.ledger, dict(conversation_id="abc", generation_id="gen",
                                        child_conversation_id="child", subagent_id="agent1",
                                        output_tokens=22, duration_ms=3000), "subagentStop")
        main_call, child = parse_cursor_hooks(self.ledger, log_roots=[logs]).calls
        self.assertIsNone(main_call.ttft_sec)
        self.assertEqual((child.session_id, child.duration_sec, child.output_tokens), ("child", 3, 22))

    @unittest.skipUnless(shutil.which("node"), "Node required")
    def test_cursor_alert_translation(self):
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        tr = html[html.index("function trDyn("):html.index("function thName(")]
        sync = html[html.index("function _isQuotaStatusOk("):html.index("/* Convert offline embedded Demo")]
        js = tr + sync + """
const assert = require('node:assert/strict');
const _EXACT_EN = {}, _DEMO_TITLES_EN = {}, ST = {serverConnected:true};
const isEn = () => true, render = () => {}, fetchSnapshot = async () => {};
const res = {synced:true, cursorConfigured:true, cursorStatus:'error:auth', agyOk:true};
const fetch = async () => ({ok:true, json:async () => res});
(async () => {
  await syncQuotas();
  assert.equal(ST.quotaStatusNote, 'Cursor 认证失败，仍显示旧缓存');
  assert.equal(trDyn(ST.quotaStatusNote), 'Cursor: Authentication failed, showing cached data');
  res.cursorStatus = 'synced';
  await syncQuotas();
  assert.equal(ST.quotaStatusNote, '');
})().catch(e => {console.error(e); process.exit(1);});
"""
        subprocess.run(["node", "-e", js], check=True)
