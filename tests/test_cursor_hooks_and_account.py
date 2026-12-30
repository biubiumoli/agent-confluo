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
        auth_env = patch.dict(os.environ, AGENT_CONFLUO_CURSOR_CONFIG=str(root / "cursor_auth.json"))
        auth_env.start()
        self.addCleanup(auth_env.stop)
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
        target.write_text('{"version":1,"hooks":{}}', encoding="utf-8")
        try:
            self.ledger.symlink_to(target)
        except OSError:
            self.skipTest("symlink not available")
        self.cli(["setup", "cursor-hooks", "--hooks-file", str(self.ledger)], rc=1)
        self.assertEqual(self.cli(["hook", "cursor"], '{"event":"stop","conversation_id":"x"}'), "{}\n")
        self.assertEqual(target.read_text(encoding="utf-8"), '{"version":1,"hooks":{}}')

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
        lines = self.ledger.read_text(encoding="utf-8").splitlines()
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
            self.assertNotIn("sensitive", path.read_text(encoding="utf-8"))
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
                text=True, capture_output=True, timeout=20, check=True, encoding="utf-8",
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
            event="agent.turn.outcome", conversation_id="abc", ttft_ms=805, timestamp=self.now + 25)), encoding="utf-8")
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
        subprocess.run(["node", "-e", js], check=True, encoding="utf-8")

    def test_read_only_cursor_detection(self):
        path = self.root / "absent/hooks.json"
        self.assertEqual(hooks.hooks_state(path), "not_installed")
        self.assertFalse(path.parent.exists())
        self.assertFalse(hooks.desktop_detected([path.parent]))
        path.parent.mkdir()
        self.assertTrue(hooks.desktop_detected([path.parent]))
        path.write_text("bad json", encoding="utf-8")
        self.assertEqual(hooks.hooks_state(path), "not_installed")
        self.assertEqual(path.read_text(encoding="utf-8"), "bad json")
        path.unlink()
        with contextlib.redirect_stdout(io.StringIO()):
            hooks.setup(path, None, self.ledger)
        self.assertEqual(hooks.hooks_state(path), "installed")
        data = json.loads(path.read_bytes())
        del data["hooks"]["stop"]
        path.write_text(json.dumps(data), encoding="utf-8")
        before = path.stat().st_mtime_ns
        self.assertEqual(hooks.hooks_state(path), "partial")
        self.assertEqual(path.stat().st_mtime_ns, before)

    def test_cursor_detection_rejects_links(self):
        target = self.root / "hooks.json"
        with contextlib.redirect_stdout(io.StringIO()):
            hooks.setup(target, None, self.ledger)
        link = self.root / "hook-link"
        desktop = self.root / "desktop-link"
        try:
            link.symlink_to(target)
            desktop.symlink_to(self.cache, target_is_directory=True)
        except OSError:
            self.skipTest("symlink not available")
        self.assertEqual(hooks.hooks_state(link), "not_installed")
        self.assertFalse(hooks.desktop_detected([desktop]))

    def test_cursor_source_rescan(self):
        path = self.store.cursor_hooks_file
        self.assertEqual(path, self.cache / "cursor_hooks.json")
        self.assertEqual(self.store.cursor_desktop_roots, [])
        ctx = ConfluoContext(store=self.store, demo=False)

        def source():
            ctx.refresh_logs()
            snap = json.loads(ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, skip_sync=True))
            for item in snap["sources"]:
                if item["id"] != "Grok Build":
                    self.assertFalse({"hooksState", "desktopDetected", "accountConfigured"}.intersection(item))
            return next(item for item in snap["sources"] if item["id"] == "Grok Build")

        initial = source()
        self.assertFalse(initial["desktopDetected"] or initial["accountConfigured"] or path.exists())
        self.assertEqual(initial["hooksState"], "not_installed")
        self.store.cursor_desktop_roots = [self.root]
        os.environ["CURSOR_API_KEY"] = "private-test-key"
        args = ["setup", "cursor-hooks", "--hooks-file", str(path)]
        self.cli(args)
        installed = source()
        self.assertTrue(installed["desktopDetected"] and installed["accountConfigured"])
        self.assertNotIn("private-test-key", json.dumps(installed))
        self.assertEqual(installed["hooksState"], "installed")
        self.cli(args + ["--uninstall"])
        self.assertEqual(source()["hooksState"], "not_installed")

    def test_cursor_service_opt_in(self):
        path = self.root / "hooks.json"
        path.write_text('{"version":1,"hooks":{"stop":[{"command":"user"}]}}', encoding="utf-8")
        custom = ["--hooks-file", str(path)]
        with patch("agent_confluo.service._install_service", return_value=0) as install:
            with patch.object(hooks, "_read_config", side_effect=AssertionError("unexpected hooks access")):
                self.cli(["service", "install"])
            args = ["service", "install", "--with-cursor-hooks", *custom]
            install.return_value = 1
            self.cli(args, rc=1)
            self.assertEqual(hooks.hooks_state(path), "not_installed")
            install.return_value = 0
            self.cli(args)
            self.assertEqual(hooks.hooks_state(path), "installed")
            commands = json.loads(path.read_bytes())["hooks"]["stop"]
            self.assertEqual(commands[-1]["command"], hooks._command("stop", self.cache.absolute()))
            with patch.object(hooks, "setup", side_effect=OSError):
                self.assertIn("Warning", self.cli(args, rc=1))
        with patch("agent_confluo.service._uninstall_service", return_value=0):
            args = ["service", "uninstall", *custom]
            before = path.read_bytes()
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(main(args), 0)
                self.assertIn("confluo setup cursor-hooks --uninstall", out.getvalue())
                self.assertEqual(before, path.read_bytes())
                self.assertEqual(main(args + ["--remove-cursor-hooks"]), 0)
            self.assertEqual(json.loads(path.read_bytes())["hooks"], {"stop": [{"command": "user"}]})

    @unittest.skipUnless(shutil.which("node"), "Node required")
    def test_cursor_sources_modal(self):
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        js = html[html.index("function openSourcesModal()"):html.index("const _archCache")] + """
const assert = require('node:assert/strict');
const h = {id:'Grok Build', desktopDetected:true};
const ST = {serverConnected:true, serverMode:'live', installed:{}, snap:{sources:[h]}};
const noop=()=>{}, hideAllFixedTips=noop, closeActiveModal=noop, _activateModalFocus=noop, setTimeout=noop;
const box = {classList:{remove:noop,contains:()=>false},querySelectorAll:()=>[]};
const btn={}, document={getElementById:id=>id==='cursor-hooks-copy'?btn:box};
let en, copied;
const L=(zh,eng)=>en?eng:zh, escHtml=String, trDyn=String;
const navigator={clipboard:{writeText:async s=>{copied=s}}};
function render(state,cloud=false,configured=false,desktop=true) {
  Object.assign(h,{hooksState:state,accountConfigured:configured,desktopDetected:desktop});
  ST.isCloud=cloud;
  openSourcesModal();
  return box.innerHTML;
}
(async()=>{
 for (en of [false,true]) {
  for(const cloud of [false,true]) {
    const installed=render('installed',cloud);
    assert.ok(installed.includes(L('Hooks 已安装','Hooks installed')));
    assert.ok(!installed.includes('cursor-hooks'));
  }
  assert.ok(render('partial').includes(L('Hooks 配置不完整','hooks incomplete')));
  const guide=render('not_installed');
  assert.ok(guide.includes('data-auth-action="login/start"'));
  assert.ok(!render('installed',true).includes('cursor-account'));
  assert.ok(cursorAccountHtml({phase:'waiting',authorizationUrl:'https://cursor.com/loginDeepControl?'}).includes('login/cancel'));
  assert.ok(cursorAccountHtml({configured:true,canLogout:true}).includes('data-auth-action="logout"'));
  assert.ok(!cursorAccountHtml({configured:true,canLogout:false}).includes('data-auth-action="logout"'));
  assert.ok(guide.includes(L('纯桌面端对话不落盘 Token','do not persist tokens without hooks')));
  assert.ok(guide.includes('CURSOR_API_KEY=... confluo cursor sync'));
  await btn.onclick();
  assert.equal(copied,'confluo setup cursor-hooks');
  assert.equal(btn.textContent,L('✓ 已复制','✓ Copied'));
  assert.ok(!render('partial',false,true).includes('CURSOR_API_KEY'));
  assert.ok(!render('not_installed',false,false,false).includes('cursor-hooks'));
  assert.ok(!render('partial',true).includes('cursor-hooks'));
  assert.ok(!render('not_installed',true).includes('CURSOR_API_KEY'));
 }
})().catch(e=>{console.error(e);process.exit(1)});
"""
        subprocess.run(["node", "-e", js], check=True, encoding="utf-8")

    def write_t3_quota(self, path, checked, windows=None):
        if windows is None:
            windows = [
                {"id": "apiPercentUsed", "usedPercent": 0, "resetsAt": self.now + 12 * 86400},
                {"id": "autoPercentUsed", "usedPercent": .8833, "resetsAt": self.now + 11 * 86400},
                {"id": "totalPercentUsed", "usedPercent": .8508, "resetsAt": self.now + 11 * 86400},
            ]
        path.write_text(json.dumps({
            "auth": {"private": 'sensitive } " text', "usageLimits": {"checkedAt": checked + 1,
                     "windows": [{"usedPercent": 100}]}},
            "usageLimits": {"checkedAt": checked, "windows": windows},
            "displayName": "Cursor",
        }), encoding="utf-8")

    def test_passive_t3_quota(self):
        path = self.root / "cursor.json"
        self.write_t3_quota(path, self.now)
        before = path.stat().st_mtime_ns
        with patch.object(account.json, "loads", wraps=json.loads) as loads:
            col = account.t3_cursor_quota_column([path], self.now)
            self.assertNotIn("sensitive", str(loads.call_args_list))
        self.assertEqual(path.stat().st_mtime_ns, before)
        self.assertEqual((col.w7d.rem, col.w7d.est, col.w7d.reset), (99, 99, "11d 00h"))
        self.assertTrue(col.live_local and col.can_sync)
        self.assertEqual((col.w5h.rem, col.w5h.reset), (100, "12d 00h"))
        self.assertIn("总计 99%", col.source)
        self.assertNotIn("sensitive", str(col.to_dict()))
        other = self.root / "other.json"
        windows = [{"usedPercent": 35}, {"id": "totalPercentUsed", "usedPercent": True},
                   {"id": "autoPercentUsed", "usedPercent": 20}]
        self.write_t3_quota(other, self.now + 1, windows)
        self.assertEqual(account.t3_cursor_quota_column([other, path], self.now).w7d.rem, 80)
        self.write_t3_quota(other, self.now + 1, windows[:-1])
        self.assertEqual(account.t3_cursor_quota_column([path, other], self.now).w7d.rem, 65)
        self.write_t3_quota(other, self.now + 1, [{"usedPercent": x} for x in (-1, 101, "50", True, None)])
        self.assertIsNone(account.t3_cursor_quota_column([other], self.now))
        path.write_bytes(path.read_bytes() + b" " * (2 << 20))
        self.assertIsNone(account.t3_cursor_quota_column([path], self.now))

    def test_passive_t3_rejects_link(self):
        path = self.root / "cursor.json"
        self.write_t3_quota(path, self.now)
        link = self.root / "link.json"
        try:
            link.symlink_to(path)
        except OSError:
            self.skipTest("symlink not available")
        self.assertIsNone(account.t3_cursor_quota_column([link], self.now))

    def test_freshest_cursor_quota(self):
        local = self.root / "cursor.json"
        api = self.store.cursor_quota_path
        self.write_t3_quota(local, self.now)
        self.assertTrue(account.select_freshest_cursor_quota(api, [local], self.now).live_local)
        api.write_text(json.dumps({"synced_ts": self.now + 1, "rem": 40}), encoding="utf-8")
        self.assertEqual(account.select_freshest_cursor_quota(api, [local], self.now).w7d.rem, 40)
        self.write_t3_quota(local, self.now + 2)
        self.assertEqual(account.select_freshest_cursor_quota(api, [local], self.now).w7d.rem, 99)

    def test_t3_quota_refreshes_aux_revision(self):
        self.assertEqual(self.store.t3_cursor_cache_paths, [])
        base = self.root / "custom"
        path = base / "caches/cursor.json"
        path.parent.mkdir(parents=True)
        store = TelemetryStore(cache_dir=self.root / "index", codex_root=self.root / "codex",
                               agy_root=self.root / "agy", claude_root=self.root / "claude",
                               pi_root=self.root / "pi", skydive_root=self.root / "sky",
                               t3_db_paths=[base / "userdata/statev2.sqlite", base / "userdata/state.sqlite"])
        self.addCleanup(store.close)
        self.assertEqual(store.t3_cursor_cache_paths, [path])
        self.write_t3_quota(path, self.now)
        store.sync()
        rev, sig = store.aux_revision, store._aux_metadata_signature()
        self.write_t3_quota(path, self.now + 1, [{"usedPercent": 27}])
        self.assertNotEqual(sig, store._aux_metadata_signature())
        store.sync()
        self.assertGreater(store.aux_revision, rev)
        col, = build_live_snapshot(store)["quotas"]
        self.assertEqual((col["id"], col["liveLocal"], col["w7d"]["rem"]), ("cursor-main", True, 73))

    def test_t3_monthly_pool_priority(self):
        path = self.root / "cursor.json"
        windows = [{"id": "totalPercentUsed", "usedPercent": 31}]
        self.write_t3_quota(path, self.now, windows)
        single = account.t3_cursor_quota_column([path], self.now)
        self.assertEqual(single.w7d.rem, 69)
        self.assertIsNone(single.w5h)
        windows.extend([{"id": "autoPercentUsed", "usedPercent": 18},
                        {"id": "apiPercentUsed", "usedPercent": 6}])
        self.write_t3_quota(path, self.now, windows)
        dual = account.t3_cursor_quota_column([path], self.now)
        self.assertEqual((dual.w7d.rem, dual.w5h.rem), (82, 94))
        self.assertIn("总计 69%", dual.source)

    def test_api_monthly_pools_and_legacy_cache(self):
        path = self.store.cursor_quota_path
        plan = self.quota["planUsage"]
        plan.update(autoPercentUsed=18, apiPercentUsed=6)
        data = account._quota(self.quota)
        self.assertEqual([data[k] for k in ("rem", "auto_rem", "api_rem", "overall_rem")], [82, 82, 94, 75])
        path.write_text(json.dumps(data), encoding="utf-8")
        col = account.quota_column(path, self.now)
        self.assertEqual((col.w7d.rem, col.w5h.rem), (82, 94))
        self.assertEqual(col.w7d.reset_ts, col.w5h.reset_ts)
        self.assertEqual(col.source, "Cursor Dashboard API · Overall 75%")
        path.write_text(json.dumps(dict(rem=0, synced_ts=self.now)), encoding="utf-8")
        legacy = account.quota_column(path, self.now)
        self.assertEqual(legacy.w7d.rem, 0)
        self.assertIsNone(legacy.w5h)
        for key in ("autoPercentUsed", "apiPercentUsed", "totalPercentUsed"):
            for invalid in (-1, 101, True, float("nan")):
                with self.assertRaises(ValueError):
                    account._quota({"planUsage": {key: invalid}})
        self.assertEqual(account._quota({"planUsage": {"totalSpend": 10, "limit": 40}})["rem"], 75)
        self.assertEqual(account._quota({"planUsage": {"autoPercentUsed": 100, "apiPercentUsed": 0}})["rem"], 0)

    @unittest.skipUnless(shutil.which("node"), "Node required")
    def test_monthly_quota_markup(self):
        from agent_confluo.demo_data import build_demo_snapshot

        demo = next(q for q in build_demo_snapshot()["quotas"] if q["id"] == "cursor-main")
        self.assertEqual((demo["w7d"]["rem"], demo["w5h"]["rem"]), (82, 94))
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        tr = html[html.index("function trDyn("):html.index("function thName(")]
        start = html.index("quotaCols.map(q => {")
        render = html[start:html.index("}).join('')", start) + 2]
        js = tr + """
const assert = require('node:assert/strict');
const _EXACT_EN={'待登录':'Sign-in required'}, _DEMO_TITLES_EN={}, escHtml=String, ep='~';
let en;
const isEn=()=>en, L=(zh,eng)=>en?eng:zh;
const render=quotaCols=>""" + render + """[0];
for(en of [true,false]) {
  const q={id:'cursor-main', label:'Grok Build', plan:'Cursor',liveLocal:true,
    source:'本地 T3 缓存 (~/.t3/caches/cursor.json) · 总计 99%（零网络请求）',
    rem7:99,w7d:{reset:'11d 16h'},rem5:100,w5h:{reset:'11d 16h'}};
  const dual=render([q]).replace(/data-tip="([^"]*)"/g, (_,tip)=>decodeURIComponent(tip));
  for(const part of ['30d 99%',L('自家','Own'),L('其他模型','Other models'),
      L('30d 自家模型池','30d Cursor Models'),L('30d 其他模型池','30d Other Models'),
      L('总计 99%','Overall 99%'),L('本地实测','Local disk')]) assert.ok(dual.includes(part),part);
  assert.ok(!dual.includes('5h'));
  const stale=render([{...q,stale:true,canUpgradeAuth:true,syncedAge:'1天前',syncedTs:1700000000}]);
  assert.ok(stale.includes(encodeURIComponent(L('在「数据源」登录','sign in under Sources'))));
  assert.ok(!stale.includes(encodeURIComponent(L('点击右上','Snapshot may be stale'))));
  assert.ok(stale.includes('data-cursor-login="1"'));
  const fresh=render([{...q,stale:false,canUpgradeAuth:true,syncedTs:1700000000}]);
  assert.ok(fresh.includes(encodeURIComponent(L('本地 T3 缓存','Local T3 cache'))));
  assert.ok(!fresh.includes(encodeURIComponent(L('时效徽章','age badge'))));
  assert.ok(!dual.includes('data-cursor-login'));
  const placeholder=render([{...q,liveLocal:false,needsLogin:true,w5h:null,rem7:null,w7d:{reset:'待登录'}}]);
  assert.ok(placeholder.includes(encodeURIComponent(L('待登录 (未同步)','Sign-in required (Not synced)'))));
  assert.ok(placeholder.includes('q-login-btn'));
  q.w5h=null;
  const single=render([q]);
  assert.ok(single.includes(encodeURIComponent(L('30d 月度额度','30d Monthly Quota'))));
  assert.ok(!single.includes(L('自家','Own')));
  assert.equal(single.match(/q-bar-fill/g).length,1);
}
"""
        subprocess.run(["node", "-e", js], check=True, encoding="utf-8")
