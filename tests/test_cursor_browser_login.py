import base64
from contextlib import closing, redirect_stdout
import hashlib
import http.client
from http.server import ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse
import uuid

from agent_confluo import cursor_account as account, server
from agent_confluo.aggregator import _build_quotas
from agent_confluo.cache import TelemetryStore
from agent_confluo.cli import main
from agent_confluo.cloud_sync import _strip_cursor_auth_for_cloud


class BrowserTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = self.root = Path(tmp.name)
        self.path = root / "private/cursor.json"
        env = patch.dict(os.environ, AGENT_CONFLUO_CURSOR_CONFIG=str(self.path),
                         CURSOR_API_KEY="", CURSOR_AUTH_TOKEN="")
        env.start()
        self.addCleanup(env.stop)
        self.store = TelemetryStore(cache_dir=root / "cache", t3_db_paths=[], agy_root=root / "a",
                                    codex_root=root / "c", pi_root=root / "p", claude_root=root / "cl",
                                    cursor_vscdb_paths=[], skydive_root=root / "s")
        self.addCleanup(self.store.close)
        self.store.last_scan_ts = time.time() + 3600
        self.ctx = server.ConfluoContext(self.store)
        self.token = "browser-private-token"
        self.key = "browser-private-key"
        self.usage = {"planUsage": {"totalPercentUsed": 5}, "accessToken": self.token, "apiKey": self.key}
        self.poll = json.dumps({"accessToken": self.token, "refreshToken": "private-refresh"}).encode()

    def http(self):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), server._make_handler(self.ctx))
        self.ctx.bound_port = srv.server_port
        thread = threading.Thread(target=srv.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        self.addCleanup(srv.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(srv.shutdown)

        def request(path, origin=None, status=200):
            headers = {"X-Confluo-Request": "1", "Content-Type": "application/json"}
            if origin:
                headers["Origin"] = origin
            with closing(http.client.HTTPConnection(*srv.server_address, timeout=5)) as conn:
                post = path.startswith("login/") or path == "logout"
                url = "/api/cursor/" + path if path != "snapshot" else "/api/snapshot"
                conn.request("POST" if post else "GET", url, "{}" if post else None, headers)
                res = conn.getresponse()
                self.assertEqual(res.status, status)
                raw = res.read().decode("utf-8")
                self.clean(raw)
                return json.loads(raw)
        return request

    def clean(self, raw):
        for value in (self.key, self.token, "private-refresh", "verifier", "accessToken", "apiKey", "refreshToken"):
            self.assertNotIn(value, raw)

    def wait(self, manager):
        for _ in range(500):
            state = manager.get_status()
            if state["phase"] not in ("waiting", "syncing"):
                return state
            time.sleep(.01)
        self.fail("login worker timed out")

    def test_http_pkce_login_logout(self):
        req = self.http()
        for path in ("login/start", "logout"):
            req(path, "https://evil.example", 403)
        self.assertFalse(req("auth/status")["configured"])
        seen = []

        def post(method, token, body):
            seen.append((method, token, body))
            return {"CreateUserApiKey": {"apiKey": self.key}, "GetMe": {"email": "user@example.org"},
                    "exchange_user_api_key": {"accessToken": self.token}, "GetCurrentPeriodUsage": self.usage}[method]

        with (
            patch.object(account, "_poll", side_effect=[(404, b"Not found"), (200, self.poll)]) as poll,
            patch.object(account, "_post", side_effect=post),
            patch.object(server, "sync_agy_quota", return_value=([], 0, "agy_not_found")),
            patch.object(self.ctx, "sync_quotas", wraps=self.ctx.sync_quotas) as sync,
        ):
            start = req("login/start")
            url = urlparse(start["authorizationUrl"])
            self.assertEqual((url.scheme, url.netloc, url.path), ("https", "cursor.com", "/loginDeepControl"))
            self.assertEqual(self.wait(self.ctx.cursor_login)["phase"], "succeeded")
            sync.assert_called_once_with(force=True)
            flow, verifier, use_get, _ = poll.call_args.args
            self.assertFalse(use_get)
            self.assertEqual(uuid.UUID(flow).version, 4)
            self.assertEqual(len(base64.urlsafe_b64decode(verifier + "=")), 32)
            challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
            self.assertEqual(parse_qs(url.query), dict(challenge=[challenge], uuid=[flow], mode=["login"],
                                                       redirectTarget=["sdk"]))
            self.assertEqual(seen[0], ("CreateUserApiKey", self.token, {"name": "Agent Confluo"}))
            self.assertIn(("exchange_user_api_key", self.key, {}), seen)
        if os.name != "nt":
            self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        self.assertNotIn(self.token, self.path.read_text(encoding="utf-8"))
        self.assertEqual(account.load_cursor_auth()["apiKey"], self.key)
        state = req("auth/status")
        self.assertTrue(state["canLogout"])
        snap = req("snapshot")
        for item in (start, snap, state):
            self.assertNotIn(verifier, json.dumps(item))
        grok = next(x for x in snap["sources"] if x["id"] == "Grok Build")
        self.assertEqual((grok["accountEmail"], grok["accountSource"]), ("user@example.org", "browser"))
        _strip_cursor_auth_for_cloud(snap)
        self.assertNotIn("user@example.org", json.dumps(snap))
        self.assertNotIn("accountCanLogout", grok)
        self.clean(self.store.cursor_quota_path.read_text(encoding="utf-8"))
        old = self.ctx._quota_rev
        self.assertFalse(req("logout")["configured"])
        self.assertGreater(self.ctx._quota_rev, old)
        self.assertFalse(self.ctx._snap_cache or self.path.exists() or self.store.cursor_quota_path.exists())

    def test_team_token_fallback_and_get(self):
        mgr = self.ctx.cursor_login
        with (
            patch.object(account, "_poll", side_effect=[(404, b"unsupported"), (200, self.poll)]) as poll,
            patch.object(account, "_post", side_effect=[account._Failure("error:auth"), OSError(), self.usage]) as post,
            patch.object(server, "sync_agy_quota", return_value=([], 0, "agy_not_found")),
        ):
            mgr.start_login()
            self.assertEqual(self.wait(mgr)["phase"], "succeeded")
            self.assertTrue(poll.call_args.args[2])
            self.assertEqual(account.load_cursor_auth()["authKind"], "browser_token")
            post.assert_called_with("GetCurrentPeriodUsage", self.token, {})
            self.clean(self.store.cursor_quota_path.read_text(encoding="utf-8"))
        with patch.dict(os.environ, CURSOR_API_KEY=self.key):
            self.assertEqual(account.auth_status(), dict(configured=True, source="env", email="", canLogout=False))

    def test_connect_and_http_key_rejections_keep_browser_token(self):
        for status in (200, 400):
            with self.subTest(status=status), patch.object(account, "_poll", return_value=(200, self.poll)), \
                 patch.object(account.http.client, "HTTPSConnection") as connect, \
                 patch.object(server, "sync_agy_quota", return_value=([], 0, "agy_not_found")):
                client = connect.return_value
                client.getresponse.side_effect = [
                    Mock(status=status, read=Mock(return_value=b'{"code":"permission_denied","message":"restricted"}')),
                    Mock(status=200, read=Mock(return_value=b'{}')),
                    Mock(status=200, read=Mock(return_value=json.dumps(self.usage).encode())),
                ]
                mgr = self.ctx.cursor_login
                mgr.start_login()
                state = self.wait(mgr)
                self.assertEqual((state["phase"], state["errorCode"]), ("succeeded", ""))
                auth = account.load_cursor_auth()
                self.assertEqual((auth["authKind"], auth["accessToken"]), ("browser_token", self.token))
                self.assertFalse(auth["apiKey"])
                self.assertTrue(client.request.call_args.args[1].endswith("/GetCurrentPeriodUsage"))
                self.assertEqual(client.request.call_args.args[3]["Authorization"], "Bearer " + self.token)
                self.clean(self.store.cursor_quota_path.read_text(encoding="utf-8"))
                self.ctx.logout_cursor()

    def test_login_survives_initial_cursor_sync_failure(self):
        with (
            patch.object(account, "_poll", return_value=(200, self.poll)),
            patch.object(account, "_post", side_effect=[{"apiKey": self.key}, {}]),
            patch.object(self.ctx, "sync_quotas", return_value={
                "synced": True, "cursorOk": False, "cursorStatus": "private-provider-message"
            }) as sync,
        ):
            mgr = self.ctx.cursor_login
            mgr.start_login()
            state = self.wait(mgr)
            sync.assert_called_once_with(force=True)
        self.assertTrue(state["configured"])
        self.assertEqual((state["phase"], state["errorCode"]), ("succeeded", "sync_failed"))
        self.assertNotIn("private-provider-message", json.dumps(state))
        self.clean(json.dumps(state))

    def test_poll_transport(self):
        with patch.object(account.http.client, "HTTPSConnection") as conn:
            client = conn.return_value
            client.getresponse.return_value.status = 302
            client.getresponse.return_value.read.return_value = b""
            self.assertEqual(account._poll("flow", "secret", False, 20)[0], 302)
            args = client.request.call_args.args
            self.assertEqual(args[:2], ("POST", "/auth/poll"))
            self.assertEqual(json.loads(args[2]), dict(uuid="flow", verifier="secret"))
            client.request.assert_called_once()
            account._poll("flow", "secret", True, 20)
            self.assertEqual(client.request.call_args.args, ("GET", "/auth/poll?uuid=flow&verifier=secret"))

    def test_cancel_and_demo(self):
        req = self.http()
        gate = threading.Event()
        with patch.object(account, "_poll", side_effect=lambda *_: (gate.wait(3) and 200, self.poll)), \
             patch.object(account, "_post") as post:
            req("login/start")
            worker = next(t for t in threading.enumerate() if t.name == "cursor-login")
            self.assertEqual(req("login/cancel")["phase"], "cancelled")
            gate.set()
            worker.join(4)
            post.assert_not_called()
        self.assertFalse(self.path.exists())
        self.ctx.demo = True
        self.assertFalse(req("auth/status")["supported"])
        req("login/start", status=403)

    def test_file_guards(self):
        data = dict(authKind="browser_token", accessToken=self.token)
        account.save_cursor_auth(data)
        self.path.write_text(" " * 16385, encoding="utf-8")
        self.assertFalse(account.load_cursor_auth())
        with self.assertRaises(ValueError):
            account.save_cursor_auth(dict(data, accessToken="x" * 17000))
        link = self.root / "link"
        folder = self.root / "dir"
        try:
            link.symlink_to(self.path)
            folder.symlink_to(self.path.parent, target_is_directory=True)
        except OSError:
            self.skipTest("symlinks unavailable")
        for target in (link, folder / "cursor.json"):
            self.assertFalse(account.load_cursor_auth(target))
            with self.assertRaises(ValueError):
                account.save_cursor_auth(data, target)
            with self.assertRaises(ValueError):
                account.clear_cursor_auth(target)
        self.assertTrue(self.path.exists())

    def test_parallel_and_expired(self):
        barrier = threading.Barrier(3, timeout=3)
        def sync(*args, **kwargs):
            barrier.wait()
            return [], 1, "synced"
        def cursor(*args, **kwargs):
            barrier.wait()
            return "error:auth", 0
        with (
            patch.dict(os.environ, CURSOR_AUTH_TOKEN=self.token),
            patch.object(self.store, "get_source_summary", return_value=({"Codex": True}, [])),
            patch.object(server, "sync_agy_quota", side_effect=sync),
            patch.object(server, "sync_codex_quota", side_effect=sync),
            patch.object(account, "sync_cursor", side_effect=cursor),
        ):
            result = self.ctx.sync_quotas()
        self.assertTrue(result["cursorAuthExpired"])
        self.assertEqual(result["cursorSource"], "env")

    def test_desktop_placeholder_and_t3_logout(self):
        def quotas():
            return _build_quotas(self.store, {}, time.time())[0]
        self.assertFalse(quotas())
        self.store.cursor_desktop_roots = [self.root]
        self.assertTrue(quotas()[0]["needsLogin"])
        local = self.root / "t3.json"
        self.store.t3_cursor_cache_paths = [local]
        local.write_text(json.dumps({"usageLimits": {"checkedAt": time.time()-90000,
                         "windows": [{"id":"totalPercentUsed","usedPercent":10}]}}), encoding="utf-8")
        account.save_cursor_auth(dict(authKind="browser_token", accessToken=self.token))
        with patch.object(account, "_post", return_value=self.usage):
            account.sync_cursor(self.store.cache_dir)
        self.assertFalse(quotas()[0]["liveLocal"])
        self.ctx.logout_cursor()
        q, = quotas()
        self.assertTrue(q["liveLocal"] and q["stale"] and q["canUpgradeAuth"])

    def test_connect_headers_and_redirect_rejection(self):
        with patch.object(account.http.client, "HTTPSConnection") as conn:
            client = conn.return_value
            client.getresponse.return_value = Mock(status=200, read=Mock(return_value=b'{"apiKey":"abc"}'))
            account._post("CreateUserApiKey", self.token, {"name": "Agent Confluo"})
            method, path, raw, headers = client.request.call_args.args
            self.assertEqual((method, path), ("POST", "/aiserver.v1.DashboardService/CreateUserApiKey"))
            self.assertEqual(json.loads(raw), {"name": "Agent Confluo"})
            self.assertEqual(headers["Authorization"], "Bearer " + self.token)
            self.assertEqual(headers["connect-protocol-version"], "1")
        with patch.object(account, "_poll", return_value=(302, self.poll)) as poll:
            self.ctx.cursor_login.start_login()
            self.assertEqual(self.wait(self.ctx.cursor_login)["phase"], "failed")
            poll.assert_called_once()
        self.assertFalse(self.path.exists())

    def test_cache_allowlist_and_late_logout(self):
        account.save_cursor_auth(dict(authKind="browser_token", accessToken=self.token))
        with patch.object(account, "_post", side_effect=[
            {"teams": []}, {"userId": 1}, {"usageEventsDisplay": [
                {"timestamp": time.time()-5, "tokenUsage": {"outputTokens": 4},
                 "apiKey": self.key, "accessToken": self.token, "refreshToken": "private-refresh"}
            ]}, self.usage,
        ]):
            self.assertEqual(account.sync_cursor(self.store.cache_dir, days=1)[0], "synced")
        self.clean(self.store.cursor_account_usage_path.read_text(encoding="utf-8"))
        self.clean(self.store.cursor_quota_path.read_text(encoding="utf-8"))

        def sign_out(*args):
            self.ctx.cursor_login.logout(self.store.cache_dir)
            return self.usage

        with patch.object(account, "_post", side_effect=sign_out), patch.object(account, "_usage", return_value=[]):
            self.assertEqual(account.sync_cursor(self.store.cache_dir, days=1)[0], "cursor_auth_changed")
        self.assertFalse(self.store.cursor_quota_path.exists())

    def test_timeout_and_malformed_credentials(self):
        manager = self.ctx.cursor_login
        with patch.object(account, "time") as clock, patch.object(account, "_poll") as poll:
            clock.time.return_value = 100
            clock.monotonic.side_effect = [100, 401]
            manager.start_login()
            self.assertEqual(self.wait(manager)["errorCode"], "timeout")
            poll.assert_not_called()
        self.path.parent.mkdir()
        for content in ("{", "null", '{"version":2,"authKind":"browser_token","accessToken":"invalid"}'):
            self.path.write_text(content, encoding="utf-8")
            self.assertFalse(account.configured())

    @unittest.skipUnless(shutil.which("node"), "requires Node")
    def test_browser_progress_and_refresh(self):
        html = (Path(server.__file__).parent / "web/index.html").read_text(encoding="utf-8")
        js = html[html.index("let cursorAuthSeq ="):html.index("const _archCache =")]
        js += r"""
const assert = require('node:assert/strict');
const ST={serverMode:'live'}, panel={}, L=(zh,en)=>en, escHtml=String;
const document={getElementById:()=>panel};
let link, tick, refreshed=0, cleared=0;
const window={open:()=>({location:{replace:url=>link=url}})};
const setTimeout=(fn,ms)=>{assert.equal(ms,1200);tick=fn};
const invalidateSnapshotMemCache=()=>cleared++,fetchSnapshot=async()=>refreshed++;
const warning=cursorAccountHtml({phase:'succeeded',configured:true,errorCode:'sync_failed'});
assert.match(warning,/initial quota sync failed/);
assert.doesNotMatch(cursorAccountHtml({phase:'succeeded',configured:true}),/initial quota sync failed/);
const authorizationUrl='https://cursor.com/loginDeepControl?challenge=test';
const queue=[
  ['login/start',{phase:'waiting',authorizationUrl}],
  ['auth/status',{phase:'succeeded',flowId:'01',configured:true,canLogout:true,email:'user@example.org'}],
  ['logout',{phase:'idle'}],
  ['login/start',{phase:'waiting',authorizationUrl}],
  ['login/cancel',{phase:'cancelled'}]
];
const fetch=async(url,opts)=>{
  const [action,data]=queue.shift();
  assert.equal(url,'/api/cursor/'+action);
  if(action!=='auth/status'){
    assert.equal(opts.method,'POST');
    assert.equal(opts.headers['X-Confluo-Request'],'1');
  }
  return {ok:true,json:async()=>({ok:true,supported:true,...data})};
};
(async()=>{
  await cursorAuthRequest('login/start');
  assert.equal(link,authorizationUrl);
  assert.match(panel.innerHTML,/login\/cancel/);
  tick();await new Promise(setImmediate);
  assert.match(panel.innerHTML,/user@example.org/);
  assert.equal(refreshed,1);
  await cursorAuthRequest('logout');
  assert.equal(cleared,2);
  assert.doesNotMatch(panel.innerHTML,/user@example.org/);
  await cursorAuthRequest('login/start');
  await cursorAuthRequest('login/cancel');
  tick();await new Promise(setImmediate);
  assert.equal(queue.length,0);
  assert.match(panel.innerHTML,/login\/start/);
  ST.isCloud=true;await cursorAuthRequest('login/start');
  assert.equal(refreshed,2);
})().catch(e=>{console.error(e);process.exitCode=1});
"""
        subprocess.run(["node"], input=js, text=True, encoding="utf-8", check=True, timeout=10)

    def test_cli_headless(self):
        out = io.StringIO()
        with (
            redirect_stdout(out), patch.object(account.webbrowser, "open") as browser,
            patch.object(account, "_poll", return_value=(200, self.poll)),
            patch.object(account, "_post", side_effect=[{"apiKey":self.key}, {}, {"accessToken":self.token}, self.usage]),
        ):
            def run(*args):
                return main(["cursor", *args, "--cache-dir", str(self.store.cache_dir)])
            self.assertEqual(run("login", "--no-browser"), 0)
            browser.assert_not_called()
            self.assertTrue(self.store.cursor_quota_path.exists())
            self.assertEqual(run("status"), 0)
            self.assertEqual(run("logout"), 0)
            self.assertFalse(self.path.exists())
        self.assertIn("https://cursor.com/loginDeepControl?", out.getvalue())
        self.clean(out.getvalue())
