import json
import os
from pathlib import Path
import plistlib
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from agent_confluo import service
from agent_confluo.parsers import antigravity as agy
from agent_confluo.server import ConfluoContext


def quota_payload():
    return {"command": {"data": {"groups": [{"name": "Gemini", "buckets": [
        {"window": "weekly", "remaining_fraction": 0.73},
        {"window": "5h", "remainingFraction": "0.24"},
    ]}]}}}


class AgyQuotaTests(unittest.TestCase):
    def test_fraction_windows_and_tsv_fallback(self):
        payload = quota_payload()
        pool, = agy.parse_agy_usage_payload(payload, 100.0, now_ts=100.0)
        self.assertEqual((pool.w7d.rem, pool.w5h.rem), (73, 24))

        buckets = payload["command"]["data"]["groups"][0]["buckets"]
        buckets[1]["remainingPercent"] = float("inf")
        buckets.append({"window": "weekly", "remaining_fraction": True})
        buckets.append({"window": "weekly", "remaining_fraction": float("nan")})
        payload["response"] = "Gemini\tweekly\t1%\t0\nGemini\t5h\t42%\t0"
        pool, = agy.parse_agy_usage_payload(payload, 100.0, now_ts=100.0)
        self.assertEqual((pool.w7d.rem, pool.w5h.rem), (73, 42))

    def test_timeout_config(self):
        with patch.dict(os.environ):
            os.environ.pop("AGENT_CONFLUO_AGY_QUOTA_TIMEOUT", None)
            self.assertEqual(agy._agy_quota_timeout_sec(), 45.0)
            for value, expected in [("45.5", 45.5), ("1", 5), ("999", 180),
                                    ("bad", 45), ("nan", 45), ("inf", 45)]:
                with self.subTest(value=value):
                    os.environ["AGENT_CONFLUO_AGY_QUOTA_TIMEOUT"] = value
                    self.assertEqual(agy._agy_quota_timeout_sec(), expected)

    def test_slow_success_uses_completion_time_and_keeps_click_cooldown(self):
        with (
            tempfile.TemporaryDirectory() as td,
            patch.dict(os.environ),
            patch.object(agy, "_find_agy_binary", return_value="agy"),
            patch.object(agy, "_LAST_AGY_FAIL_TS", 0.0),
            patch.object(agy.time, "time", return_value=100.0) as clock,
            patch.object(agy.subprocess, "run") as run,
        ):
            os.environ.pop("AGENT_CONFLUO_AGY_QUOTA_TIMEOUT", None)
            path = Path(td) / "quota_cache.json"

            def complete(*args, **kwargs):
                clock.return_value = 130.0
                return subprocess.CompletedProcess(args, 0, json.dumps(quota_payload()))

            run.side_effect = complete
            pools, ts, status = agy.sync_agy_quota(path, force=True)
            self.assertEqual(run.call_args.kwargs["timeout"], 45.0)
            self.assertEqual((pools[0].synced_ts, ts, status), (130.0, 130.0, "synced"))
            clock.return_value = 144.0
            self.assertEqual(agy.sync_agy_quota(path, force=True)[1:], (130.0, "cooldown_15s"))
            self.assertEqual(run.call_count, 1)

    def test_timeout_backoff_starts_on_failure(self):
        with (
            patch.object(agy, "_find_agy_binary", return_value="agy"),
            patch.object(agy, "load_cached_agy_quota", return_value=([], 0.0)),
            patch.object(agy, "_LAST_AGY_FAIL_TS", 0.0),
            patch.object(agy.time, "time", return_value=100.0) as clock,
            patch.object(agy.subprocess, "run") as run,
            patch.dict(os.environ, {"AGENT_CONFLUO_AGY_QUOTA_TIMEOUT": "65.5"}),
        ):
            def fail(cmd, **kwargs):
                clock.return_value = 165.5
                raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])

            run.side_effect = fail
            path = Path("unused.json")
            self.assertEqual(agy.sync_agy_quota(path)[2], "error:TimeoutExpired")
            self.assertEqual(run.call_args.kwargs["timeout"], 65.5)
            clock.return_value = 200.0
            self.assertEqual(agy.sync_agy_quota(path)[2], "fail_backoff")
            self.assertEqual(run.call_count, 1)
            self.assertEqual(agy.sync_agy_quota(path, force=True, timeout_sec=9)[2], "error:TimeoutExpired")
            self.assertEqual(run.call_args.kwargs["timeout"], 9)


class QuotaStatusTests(unittest.TestCase):
    def test_partial_sync_diagnostics(self):
        for agy_installed, agy_status, codex_status, partial in [
            (True, "error:TimeoutExpired", "synced", True),
            (True, "synced", "codex_not_found", True),
            (False, "agy_not_found", "synced", False),
            (True, "agy_not_found", "synced", True),
            (True, "cached", "local_fresh", False),
        ]:
            with self.subTest(agy_status=agy_status, codex_status=codex_status, agy_installed=agy_installed):
                ctx = ConfluoContext(store=None, demo=False)
                ctx.store = Mock()
                ctx.store.get_source_summary.return_value = (
                    {"Antigravity": agy_installed, "Codex": True}, {}
                )
                ctx.store.get_latest_codex_rate_limits.return_value = (None, 0.0)
                with (
                    tempfile.TemporaryDirectory() as tmp,
                    patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(Path(tmp) / "cursor_auth.json"),
                               CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                    patch("agent_confluo.server.sync_agy_quota", return_value=([], 100.0, agy_status)),
                    patch("agent_confluo.server.sync_codex_quota", return_value=([], 110.0, codex_status)),
                ):
                    result = ctx.sync_quotas(force=True)
                self.assertTrue(result["synced"])
                self.assertEqual(result["partialError"], partial)
                self.assertEqual(result["agyInstalled"], agy_installed)
                self.assertTrue(result["codexInstalled"])
                self.assertEqual(result["agyOk"], agy_status in ("synced", "cached"))
                self.assertEqual(result["codexOk"], codex_status in ("synced", "local_fresh"))
                self.assertEqual(result["agyStatus"], agy_status)
                self.assertEqual(result["codexStatus"], codex_status)

    @unittest.skipUnless(shutil.which("node"), "Node.js is required to run dashboard JavaScript")
    def test_dashboard_quota_notes_and_translations(self):
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        translation = html[html.index("function trDyn("):html.index("function thName(")]
        sync = html[html.index("function _isQuotaStatusOk("):html.index("/* Convert offline embedded Demo")]
        status_span, = re.findall(r'<span class="p-lbl"[^>]*>\$\{qSyncStatus\}</span>', html)
        js = translation + sync + r"""
const assert = require('node:assert/strict');
const _EXACT_EN = {}, _DEMO_TITLES_EN = {};
const ST = {serverConnected: true};
const isEn = () => ST.lang === 'en';
let response;
const fetch = async () => ({ok: true, json: async () => response});
const fetchSnapshot = async () => {};
const render = () => {};
async function check(res, zh, en) {
  response = res;
  await syncQuotas();
  ST.lang = 'zh';
  assert.equal(trDyn(ST.quotaStatusNote), zh);
  ST.lang = 'en';
  assert.equal(trDyn(ST.quotaStatusNote), en);
  const qSyncStatus = en;
  assert.equal(quotaStatusHtml(qSyncStatus).includes('color:var(--w-tx);font-weight:600;'), Boolean(zh));
}
(async () => {
  await check({synced: true, agyOk: false, agyStatus: 'error:TimeoutExpired', codexOk: true},
    'Codex 已同步；AGY 同步超时，仍显示旧缓存', 'Codex synced; AGY: Sync timed out, showing cached data');
  await check({synced: true, agyStatus: 'synced', codexInstalled: true, codexOk: false, codexStatus: 'cli_rc_1'},
    'AGY 已同步；Codex CLI 异常 (cli_rc_1)，仍显示旧缓存', 'AGY synced; Codex: CLI error (cli_rc_1), showing cached data');
  await check({synced: true, agyInstalled: false, agyStatus: 'agy_not_found', codexStatus: 'local_fresh'}, '', '');
  await check({synced: false, status: 'error:TimeoutExpired', agyStatus: 'error:TimeoutExpired'},
    'AGY 同步超时，仍显示旧缓存', 'AGY: Sync timed out, showing cached data');
  for (const [status, expected] of [
    ['agy_not_found', 'agy CLI not found'],
    ['codex_not_found', 'codex CLI not found'],
    ['fail_backoff', 'Sync retry delayed, showing cached data'],
    ['empty_payload', 'Invalid response, showing cached data'],
    ['invalid_payload', 'Invalid response, showing cached data'],
    ['unsafe_cache_path', 'Sync failed (unsafe_cache_path), showing cached data'],
  ]) {
    assert.equal(trDyn(_formatQuotaFailZh(status)), expected);
  }
})().catch(err => { console.error(err); process.exitCode = 1; });
"""
        js += "\nfunction quotaStatusHtml(qSyncStatus) { return `" + status_span + "`; }\n"
        result = subprocess.run(["node"], input=js, encoding="utf-8", capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)


class LaunchAgentMigrationTests(unittest.TestCase):
    def test_migration_preserves_other_values_and_permissions(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "agent.plist"
            data = {"Other": "Background", "ProcessType": "Background"}
            original = plistlib.dumps(data)
            path.write_bytes(original)
            path.chmod(0o600)
            self.assertTrue(service.migrate_macos_plist_process_type(path))
            self.assertEqual(path.read_bytes(), original.replace(
                b"<key>ProcessType</key>\n\t<string>Background",
                b"<key>ProcessType</key>\n\t<string>Interactive",
            ))
            if os.name != "nt":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

            with patch.object(service.os, "replace") as replace:
                self.assertFalse(service.migrate_macos_plist_process_type(path))
                if os.name != "nt":
                    path.write_bytes(original)
                    link = path.with_name("link.plist")
                    link.symlink_to(path)
                    self.assertFalse(service.migrate_macos_plist_process_type(link))
                    self.assertEqual(path.read_bytes(), original)
                replace.assert_not_called()

    def test_restart_retries_bootstrap_after_migration(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "agent.plist"
            path.write_bytes(plistlib.dumps({"ProcessType": "Background"}))
            domain = "gui/501"
            target = f"{domain}/{service.SERVICE_LABEL}"
            with (
                patch.object(service.sys, "platform", "darwin"),
                patch.object(service.os, "getuid", return_value=501, create=True),
                patch.object(service, "macos_plist_path", return_value=path),
                patch.object(service.subprocess, "run", return_value=Mock(returncode=0)) as run,
                patch.object(service.time, "sleep") as sleep,
                patch("builtins.print"),
            ):
                success = Mock(returncode=0)
                failure = Mock(returncode=5, stderr="Bootstrap failed: 5: Input/output error")
                run.side_effect = [success, failure, success, success]
                self.assertEqual(service.restart_service(), 0)
                sleep.assert_called_once_with(0.3)
                self.assertEqual([call.args[0] for call in run.call_args_list], [
                    ["launchctl", "bootout", target],
                    ["launchctl", "bootstrap", domain, str(path)],
                    ["launchctl", "bootstrap", domain, str(path)],
                    ["launchctl", "kickstart", "-k", target],
                ])
                run.reset_mock(side_effect=True)
                sleep.reset_mock()
                self.assertEqual(service.restart_service(), 0)
                sleep.assert_not_called()
                self.assertEqual([call.args[0] for call in run.call_args_list], [
                    ["launchctl", "kickstart", "-k", target],
                ])
