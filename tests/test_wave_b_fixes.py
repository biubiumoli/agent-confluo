"""Targeted regression tests for Wave B (4 iv5ryGIJevM tail items + 9 Oou4FGmMhG8 P2 perf items)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock

from agent_confluo import aggregator as agg_mod
from agent_confluo import cloud_sync as cs_mod
from agent_confluo import updater as upd_mod
from agent_confluo.cache import SCHEMA_VERSION, TelemetryStore
from agent_confluo.parsers import t3_code as t3_mod
from agent_confluo.parsers.antigravity import parse_agy_file
from agent_confluo.server import ConfluoContext
from tests.test_wave_a_fixes import _make_gen_metadata_blob, _make_step_meta_blob


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


class TestWaveBFixes(unittest.TestCase):
    def setUp(self) -> None:
        t3_mod._T3_MAP_CACHE.clear()
        upd_mod._INSTALL_INFO_CACHE.clear()
        upd_mod._GIT_ANCESTOR_CACHE.clear()
        cs_mod._CLOUD_SLICE_CACHE.clear()
        cs_mod._CLOUD_TURN_CACHE.clear()

    def tearDown(self) -> None:
        t3_mod._T3_MAP_CACHE.clear()
        upd_mod._INSTALL_INFO_CACHE.clear()
        upd_mod._GIT_ANCESTOR_CACHE.clear()
        cs_mod._CLOUD_SLICE_CACHE.clear()
        cs_mod._CLOUD_TURN_CACHE.clear()

    # ------------------------------------------------------------------
    # Item 1 (a0f2967e): AGY transcript fallback match skips 0-token error retry rows
    # ------------------------------------------------------------------
    def test_01_agy_transcript_fallback_skips_zero_token_error_retry_row(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            agy_root = Path(td) / "agy"
            cid = "agy-retry-fallback"
            tpath = agy_root / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
            tpath.parent.mkdir(parents=True)
            conv_db = agy_root / "conversations" / f"{cid}.db"
            conv_db.parent.mkdir(parents=True)

            # Successful transcript call at step 5 whose output_tokens (420) differs slightly from .db (421),
            # forcing fallback matching within by_step[5] where gm_idx=0 is a 0-token HTTP 503 error retry
            # and gm_idx=1 is the successful retry attempt with native timing!
            tpath.write_text(
                json.dumps(
                    {
                        "type": "PLANNER_RESPONSE",
                        "step_index": 5,
                        "created_at": _iso(now - 120),
                        "model": "gemini-4-neon",
                        "input_tokens": 1000,
                        "cache_read_tokens": 5000,
                        "output_tokens": 420,
                    }
                )
                + "\n"
                + json.dumps(
                    {
                        "type": "PLANNER_RESPONSE",
                        "step_index": 7,
                        "created_at": _iso(now - 60),
                        "model": "gemini-4-neon",
                        "input_tokens": 900,
                        "cache_read_tokens": 6000,
                        "output_tokens": 300,
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            con = sqlite3.connect(str(conv_db))
            try:
                con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
                con.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")
                # Step 5 has 0-token error retry first, then valid attempt with slightly differing token count
                gm_err = _make_gen_metadata_blob(
                    uncached_in=0, cache_read=0, output_tokens=0,
                    last_step_index=4, error_msg="HTTP 503 upstream overloaded", retry_count=1, request_id="req-err-0",
                )
                gm_ok = _make_gen_metadata_blob(
                    uncached_in=1000, cache_read=5000, output_tokens=421, thinking_tokens=100,
                    model="gemini-4-neon", last_step_index=4, ttft_sec=1.1, stream_sec=3.4, request_id="req-ok-1",
                )
                # Step 7 has ONLY a 0-token error row -> successful transcript call must NOT bind to it!
                gm_only_err = _make_gen_metadata_blob(
                    uncached_in=0, cache_read=0, output_tokens=0,
                    last_step_index=6, error_msg="HTTP 429 rate limited", retry_count=1, request_id="req-err-7",
                )
                con.executemany(
                    "INSERT INTO gen_metadata VALUES (?, ?)",
                    [(0, gm_err), (1, gm_ok), (2, gm_only_err)],
                )
                con.executemany(
                    "INSERT INTO steps VALUES (?, ?, ?, ?)",
                    [
                        (5, 15, _make_step_meta_blob(t1=now - 120, response_id="resp-ok-5"), None),
                        (7, 15, _make_step_meta_blob(t1=now - 60, response_id="resp-ok-7"), None),
                    ],
                )
                con.commit()
            finally:
                con.close()

            res = parse_agy_file(tpath)
            self.assertEqual(len(res.calls), 2)
            c0, c1 = res.calls
            # Step 5 MUST bind to gm_ok (NOT gm_err): no bogus is_error, native timing preserved, resp-ok-5 dedup_key!
            self.assertFalse(c0.is_error)
            self.assertTrue(c0.has_native_timing)
            self.assertAlmostEqual(float(c0.ttft_sec or 0.0), 1.1, places=2)
            self.assertEqual(c0.dedup_key, "ag:resp-ok-5")
            # Step 7 MUST NOT bind to gm_only_err: remains non-error, gets step metadata response_id!
            self.assertFalse(c1.is_error)
            self.assertEqual(c1.dedup_key, "ag:resp-ok-7")

    # ------------------------------------------------------------------
    # Item 2 (c22d62b5): ConfluoContext _snap_cache, eviction & get_version_info
    #                    track store.aux_revision
    # ------------------------------------------------------------------
    def test_02_server_snapshot_cache_and_version_info_track_aux_revision(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "20"
            cdx_dir.mkdir(parents=True)
            (cdx_dir / "rollout-aux.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 600), "type": "session_meta", "payload": {"id": "cdx-aux-1"}},
                        {"timestamp": _iso(now - 590), "type": "token_usage_record", "payload": {"response_id": "r1", "usage": {"input_tokens": 2000, "cached_input_tokens": 1000, "output_tokens": 80}}},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            sky_root = root / "skydive"
            sky_db = sky_root / "Tasks" / "t1" / "primary.sqlite3"
            sky_db.parent.mkdir(parents=True)
            scon = sqlite3.connect(str(sky_db))
            scon.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, record BLOB, wire_bytes INTEGER)")
            scon.execute("CREATE TABLE history_items (id TEXT PRIMARY KEY, kind TEXT, created REAL, expires_at REAL, revision INTEGER, record BLOB)")
            scon.execute("INSERT INTO tasks VALUES (1, ?, 10)", (json.dumps({"id": "t1", "title": "SkyRun 1", "created_at": now - 1200}).encode(),))
            scon.execute("INSERT INTO history_items VALUES ('h1', 'command', ?, ?, 1, ?)", (now - 1200, now + 86400, json.dumps({"task_ids": ["t1"]}).encode()))
            scon.execute("INSERT INTO history_items VALUES ('h2', 'command', ?, ?, 1, ?)", (now - 900, now + 86400, json.dumps({"task_ids": ["t1"]}).encode()))
            scon.commit()
            scon.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[], skydive_root=sky_root,
            )
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)
            v1 = ctx.get_version_info()
            self.assertIn("auxRev", v1)
            snap1 = ctx.get_snapshot_dict(rng="7d", pf="all", client="all", mod=None, include_turns=False, skip_sync=True)
            self.assertEqual(len(ctx._snap_cache), 1)
            sky_cmds_1 = next(h["skydive"]["commands"] for h in snap1["harnesses"] if h["id"] == "Codex")
            self.assertEqual(sky_cmds_1, 2)

            # Mutate ONLY Skydive DB -> store.revision stays constant while store.aux_revision increments!
            rev_before = store.revision
            aux_before = store.aux_revision
            scon2 = sqlite3.connect(str(sky_db))
            scon2.execute("INSERT INTO history_items VALUES ('h3', 'command', ?, ?, 2, ?)", (now - 880, now + 86400, json.dumps({"task_ids": ["t1"]}).encode()))
            scon2.commit()
            scon2.close()
            store.sync()

            self.assertEqual(store.revision, rev_before)
            self.assertGreater(store.aux_revision, aux_before)
            v2 = ctx.get_version_info()
            self.assertEqual(v2["auxRev"], store.aux_revision)
            self.assertGreater(v2["auxRev"], v1["auxRev"])

            # Snapshot cache MUST miss stale aux_revision, evict stale entry, and return updated commands=3!
            snap2 = ctx.get_snapshot_dict(rng="7d", pf="all", client="all", mod=None, include_turns=False, skip_sync=True)
            sky_cmds_2 = next(h["skydive"]["commands"] for h in snap2["harnesses"] if h["id"] == "Codex")
            self.assertEqual(sky_cmds_2, 3)
            self.assertEqual(len(ctx._snap_cache), 1)
            only_key = next(iter(ctx._snap_cache.keys()))
            self.assertEqual(only_key[0], ("all", store.revision, store.meta_revision, store.aux_revision))
            store.close()

    # ------------------------------------------------------------------
    # Item 3 (7e9cce74): T3 signature & _aux_metadata_signature include -journal
    # ------------------------------------------------------------------
    def test_03_t3_signature_and_aux_sig_include_journal_sidecar(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            t3_db = root / "statev2.sqlite"
            con = sqlite3.connect(str(t3_db))
            con.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, title TEXT)")
            con.execute("CREATE TABLE orchestration_v2_projection_provider_sessions (thread_id TEXT, provider_session_id TEXT)")
            con.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('t1', 'Recovered T3')")
            con.execute("INSERT INTO orchestration_v2_projection_provider_sessions VALUES ('t1', '11111111-1111-1111-1111-111111111111')")
            con.commit()
            con.close()

            journal_p = t3_db.with_name(f"{t3_db.name}-journal")
            journal_p.write_bytes(b"\xd9\xd5\x05\xf9" + b"\x00" * 512)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "nc", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[t3_db],
            )
            _, sig_with_j = t3_mod.t3_db_paths_signature([t3_db])
            aux_with_j = store._aux_metadata_signature()

            # While active -journal exists, read is refused (non-authoritative) and cached for 30s cooldown
            r_blocked = t3_mod.load_t3_session_state([t3_db])
            self.assertFalse(r_blocked.authoritative)

            # Removing -journal MUST immediately invalidate BOTH t3_db_paths_signature and _aux_metadata_signature!
            journal_p.unlink()
            _, sig_no_j = t3_mod.t3_db_paths_signature([t3_db])
            aux_no_j = store._aux_metadata_signature()
            self.assertNotEqual(sig_with_j, sig_no_j)
            self.assertNotEqual(aux_with_j, aux_no_j)

            # Immediate recovery without waiting for 30s cooldown!
            r_ok = t3_mod.load_t3_session_state([t3_db])
            self.assertTrue(r_ok.opened_ok)
            self.assertTrue(r_ok.authoritative)
            self.assertEqual(r_ok.mapping.get("11111111-1111-1111-1111-111111111111"), "Recovered T3")
            store.close()

    # ------------------------------------------------------------------
    # Item 4 (4b773620): Worker JWT strict typeof string checks prevent TypeError 503
    # ------------------------------------------------------------------
    def test_04_worker_jwt_malformed_iss_email_common_name_returns_401_or_403_not_503(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available in PATH")
        worker_path = Path(__file__).resolve().parent.parent / "deploy" / "cloudflare" / "worker.mjs"
        node_script = r"""
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const workerUrl = pathToFileURL(process.argv[1]).href;
const kp = await crypto.subtle.generateKey(
  { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
  true,
  ["sign", "verify"]
);
const jwkPub = await crypto.subtle.exportKey("jwk", kp.publicKey);
jwkPub.kid = "kid-waveb";

globalThis.fetch = async (url) => {
  if (String(url).includes("/cdn-cgi/access/certs")) {
    return new Response(JSON.stringify({ keys: [jwkPub] }), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    });
  }
  throw new Error("unexpected fetch: " + url);
};

const worker = (await import(workerUrl)).default;
const b64u = (v) => Buffer.from(JSON.stringify(v)).toString("base64url");
const signJwt = async (hdr, pay) => {
  const h = b64u(hdr);
  const p = b64u(pay);
  const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", kp.privateKey, new TextEncoder().encode(`${h}.${p}`));
  return `${h}.${p}.${Buffer.from(sig).toString("base64url")}`;
};

const env = {
  CONFLUO_KV: { get: async () => null, put: async () => {} },
  ACCESS_TEAM_DOMAIN: "https://team.cloudflareaccess.com",
  ACCESS_AUD: "aud-wave-b",
  ALLOWED_EMAIL: "owner@example.com",
  ALLOWED_SERVICE_CLIENT_ID: "svc-client-id.access",
  SYNC_TOKEN: "sync-secret",
};

// 1. Malformed iss/nbf/aud objects (incl. {toString: null} which throws TypeError on String(...)) -> 401
const badClaims = [
  { exp: 9999999999, iss: { toString: null }, aud: [env.ACCESS_AUD] },
  { exp: 9999999999, iss: ["https://team.cloudflareaccess.com"], aud: [env.ACCESS_AUD] },
  { exp: 9999999999, iss: 12345, aud: [env.ACCESS_AUD] },
  { exp: 9999999999, nbf: "not-a-number", iss: env.ACCESS_TEAM_DOMAIN, aud: [env.ACCESS_AUD] },
  { exp: 9999999999, iss: env.ACCESS_TEAM_DOMAIN, aud: { toString: null } },
];
for (const pay of badClaims) {
  const jwt = `${b64u({ alg: "RS256", kid: "kid-waveb" })}.${b64u(pay)}.c2ln`;
  const resp = await worker.fetch(new Request("https://confluo.example.com/api/version", {
    headers: { "Cf-Access-Jwt-Assertion": jwt },
  }), env);
  assert.equal(resp.status, 401, `Expected 401 for malformed payload ${JSON.stringify(pay)}, got ${resp.status}`);
}

// 2. Validly RS256-signed JWT with non-string email {toString: null} on browser route -> 403 forbidden (NOT 500/503!)
const badEmailJwt = await signJwt(
  { alg: "RS256", kid: "kid-waveb" },
  { exp: 9999999999, iss: env.ACCESS_TEAM_DOMAIN, aud: [env.ACCESS_AUD], email: { toString: null } }
);
const rEmail = await worker.fetch(new Request("https://confluo.example.com/api/version", {
  headers: { "Cf-Access-Jwt-Assertion": badEmailJwt },
}), env);
assert.equal(rEmail.status, 403, `Expected 403 for malformed email claim, got ${rEmail.status}`);

// 3. Validly RS256-signed JWT with non-string common_name {toString: null} on /api/cloud/push -> 403 forbidden!
const badCnJwt = await signJwt(
  { alg: "RS256", kid: "kid-waveb" },
  { exp: 9999999999, iss: env.ACCESS_TEAM_DOMAIN, aud: [env.ACCESS_AUD], common_name: { toString: null } }
);
const rCn = await worker.fetch(new Request("https://confluo.example.com/api/cloud/push?key=pack:snaps", {
  method: "POST",
  headers: {
    "Cf-Access-Jwt-Assertion": badCnJwt,
    "Authorization": "Bearer sync-secret",
  },
  body: "test",
}), env);
assert.equal(rCn.status, 403, `Expected 403 for malformed common_name claim, got ${rCn.status}`);

console.log("WORKER_WAVE_B_JWT_OK");
"""
        proc = subprocess.run(
            [node_bin, "--input-type=module", "-e", node_script, str(worker_path)],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"node failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}")
        self.assertIn("WORKER_WAVE_B_JWT_OK", proc.stdout)

    # ------------------------------------------------------------------
    # Items 5, 6, 7, 8: Frontend HTTP 304 no-cache, cloud single-flight bundle,
    #                   bounded _bgDecodeCache LRU & zero startup prewarm,
    #                   partial chart redraws, cached hover rect, debounced archive
    # ------------------------------------------------------------------
    def test_05_06_07_08_frontend_etag_bundle_coalesce_bounded_bg_cache_and_partial_redraw(self) -> None:
        html_path = Path(__file__).resolve().parent.parent / "agent_confluo" / "web" / "index.html"
        html = html_path.read_text(encoding="utf-8")
        scripts = re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html, re.S | re.I)
        self.assertEqual(len(scripts), 1)
        js = scripts[0]

        # Item 5: 5 ETag endpoints use cache: 'no-cache'; only health/update/version remain 'no-store'
        no_store_lines = [ln.strip() for ln in js.splitlines() if "no-store" in ln]
        self.assertEqual(len(no_store_lines), 3, f"Expected exactly 3 no-store lines (health/update/version), got: {no_store_lines}")
        self.assertTrue(any("/api/health" in ln for ln in no_store_lines))
        self.assertTrue(any("/api/update" in ln for ln in no_store_lines))
        self.assertTrue(any("/api/version" in ln for ln in no_store_lines))
        self.assertIn("fetch('/api/cloud/bundle', { cache: 'no-cache'", js)
        self.assertIn("fetch('/api/sessions/archive?list=1', { cache: 'no-cache'", js)

        # Item 6: single-flight cloud bundle coalescing at cold boot, heartbeat & fetchSnapshot
        self.assertIn("if ((ST.isCloud || isLikelyCloudHost()) && _cloudBundlePromise)", js)
        self.assertIn("if (ST.isCloud || isLikelyCloudHost()) {", js)
        self.assertIn("const bundleOk = await prefetchCloudBundle(true, canApplyNow);", js)

        # Item 7: bounded _bgDecodeCache LRU, saveData guard, zero startup blind prewarm
        self.assertIn("const _BG_DECODE_CACHE_MAX = 4;", js)
        self.assertIn("_evictBgDecodeCache", js)
        self.assertIn("_shouldPrewarmImages", js)
        self.assertNotIn("setTimeout(() => prewarmThemeGroup(ST.tgrp), 1500)", js)
        self.assertNotIn("setTimeout(() => prewarmThemeGroup(ST.tgrp), 1200)", js)

        # Item 8: partial redraws, cached hover rect, debounced archive search & concurrent prefetch
        self.assertIn("function _renderChartPartial()", js)
        self.assertIn("function _createCachedRectGetter(el)", js)
        self.assertNotIn("const rect = svgEl.getBoundingClientRect();", js)
        self.assertNotIn("const rect = mSvg.getBoundingClientRect();", js)
        self.assertIn("const prefetchArchiveMonths = async (monthList) =>", js)
        self.assertIn("arch-rows-host", js)

        # Syntax check + behavioral test of _bgDecodeCache LRU eviction in Node
        node_bin = shutil.which("node")
        if node_bin:
            with tempfile.NamedTemporaryFile("w", suffix=".js", encoding="utf-8", delete=True) as tf:
                tf.write(js)
                tf.flush()
                chk = subprocess.run([node_bin, "--check", tf.name], capture_output=True, text=True, check=False)
                self.assertEqual(chk.returncode, 0, f"index.html JS syntax error:\n{chk.stderr}")

            # Behavioral Node check for bounded _bgDecodeCache eviction + saveData guard
            m_bg = re.search(
                r"(const _bgDecodeCache = new Map\(\);.*?function prewarmThemeGroup\(grp, force = false\) \{.*?\n\})",
                js,
                re.S,
            )
            self.assertIsNotNone(m_bg)
            test_node = (
                m_bg.group(1)
                + r"""
const created = [];
globalThis.Image = class {
  constructor() { this.src = ''; this.complete = false; this.naturalWidth = 100; created.push(this); }
  addEventListener() {}
  decode() { return Promise.resolve(); }
};
globalThis.document = {
  visibilityState: 'visible',
  getElementById: () => ({ dataset: { bgOrigSrc: 'img_1.webp' } }),
};
Object.defineProperty(globalThis, 'navigator', { value: { connection: { saveData: false } }, configurable: true });
const ST = { theme: 'a', themeBarOpen: false };
const THEMES = {};
const GROUPS = {};
const BG = {};
for (let i = 1; i <= 6; i++) prewarmImageSrc(`img_${i}.webp`, true);
if (_bgDecodeCache.size !== 4) throw new Error(`expected LRU size 4, got ${_bgDecodeCache.size}`);
if (!_bgDecodeCache.has('img_1.webp')) throw new Error('active backdrop img_1.webp must not be evicted');
if (created[1].src !== '') throw new Error('evicted image must release src');
Object.defineProperty(globalThis, 'navigator', { value: { connection: { saveData: true } }, configurable: true });
if (prewarmImageSrc('img_savedata.webp', false) !== null) throw new Error('saveData must skip low-priority prewarm');
console.log('FRONTEND_BG_LRU_OK');
"""
            )
            proc = subprocess.run([node_bin, "-e", test_node], capture_output=True, text=True, timeout=10, check=False)
            self.assertEqual(proc.returncode, 0, f"Node BG LRU test failed:\n{proc.stderr}")
            self.assertIn("FRONTEND_BG_LRU_OK", proc.stdout)

    # ------------------------------------------------------------------
    # Item 9 (783ce0f1): Concurrent quota CLIs without redundant store.sync()
    #                    + cached git updater avoiding repeated subprocesses
    # ------------------------------------------------------------------
    def test_09_concurrent_quota_cli_no_redundant_log_sync_and_cached_git_updater(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "20"
            cdx_dir.mkdir(parents=True)
            (cdx_dir / "rollout-q9.jsonl").write_text(
                json.dumps({"timestamp": _iso(now - 60), "type": "session_meta", "payload": {"id": "q9-s1"}}) + "\n"
                + json.dumps({"timestamp": _iso(now - 50), "type": "token_usage_record", "payload": {"response_id": "q9_r1", "usage": {"input_tokens": 1000, "cached_input_tokens": 500, "output_tokens": 50}}}) + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[],
            )
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)

            barrier = threading.Barrier(2, timeout=2.0)

            def _slow_agy(*_a, **_kw):
                barrier.wait()
                time.sleep(0.12)
                return ([], now, "synced")

            def _slow_cdx(*_a, **_kw):
                barrier.wait()
                time.sleep(0.12)
                return ({"plan_type": "pro"}, now, "synced")

            with (
                mock.patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(store.cache_dir / "cursor_auth.json"),
                                CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                mock.patch("agent_confluo.server.sync_agy_quota", side_effect=_slow_agy),
                mock.patch("agent_confluo.server.sync_codex_quota", side_effect=_slow_cdx),
                mock.patch.object(store, "sync", side_effect=AssertionError("sync_quotas must NOT run full store.sync()")),
            ):
                t0 = time.perf_counter()
                res = ctx.sync_quotas(force=True, policy="open15m")
                dt = time.perf_counter() - t0
            self.assertTrue(res["refreshed"])
            self.assertEqual(ctx._quota_rev, 1)
            self.assertLess(dt, 0.45, f"Concurrent quota CLIs took too long ({dt:.3f}s)")
            store.close()

            # Part B: updater.detect_install_info caches git metadata keyed by .git/HEAD + ref stat
            fake_repo = root / "repo"
            git_dir = fake_repo / ".git"
            (git_dir / "refs" / "heads").mkdir(parents=True)
            (git_dir / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
            (git_dir / "refs" / "heads" / "main").write_text("a" * 40 + "\n", encoding="utf-8")
            pkg_f = fake_repo / "agent_confluo" / "updater.py"
            pkg_f.parent.mkdir(parents=True)
            pkg_f.write_text("# stub\n", encoding="utf-8")

            git_calls = 0

            def _fake_git(_root, args, timeout=3.0):
                nonlocal git_calls
                git_calls += 1
                if args == ["rev-parse", "HEAD"]:
                    return 0, (git_dir / "refs" / "heads" / "main").read_text(encoding="utf-8").strip()
                if args == ["rev-parse", "--abbrev-ref", "HEAD"]:
                    return 0, "main"
                if args == ["status", "--porcelain"]:
                    return 0, ""
                return 0, ""

            with mock.patch.object(upd_mod, "_run_git", side_effect=_fake_git):
                i1 = upd_mod.detect_install_info(pkg_file=pkg_f, python_exe="/usr/bin/python3", direct_url_obj={})
                c_after_1 = git_calls
                self.assertEqual(i1["commit"], "a" * 40)
                self.assertGreaterEqual(c_after_1, 3)

                i2 = upd_mod.detect_install_info(pkg_file=pkg_f, python_exe="/usr/bin/python3", direct_url_obj={})
                self.assertEqual(i2["commit"], "a" * 40)
                self.assertEqual(git_calls, c_after_1, "Unchanged .git/HEAD & ref must hit cache with 0 git spawns")

                # Advance branch ref -> immediate cache invalidation!
                time.sleep(0.01)
                (git_dir / "refs" / "heads" / "main").write_text("b" * 40 + "\n", encoding="utf-8")
                os.utime(git_dir / "refs" / "heads" / "main", (time.time() + 2, time.time() + 2))
                i3 = upd_mod.detect_install_info(pkg_file=pkg_f, python_exe="/usr/bin/python3", direct_url_obj={})
                self.assertEqual(i3["commit"], "b" * 40)
                self.assertGreater(git_calls, c_after_1)

    # ------------------------------------------------------------------
    # Item 10 (fa8e476e): list_archive_months closed-month cache & invalidation
    # ------------------------------------------------------------------
    def test_10_list_archive_months_closed_month_cache_and_invalidation(self) -> None:
        now = time.time()
        hist_ts = datetime(2025, 6, 15, 12, 0, tzinfo=timezone.utc).timestamp()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2025" / "06"
            cdx_dir.mkdir(parents=True)
            hist_f = cdx_dir / "rollout-hist.jsonl"
            cur_f = cdx_dir / "rollout-cur.jsonl"
            hist_f.write_text(
                json.dumps({"timestamp": _iso(hist_ts - 10), "type": "session_meta", "payload": {"id": "hist-s1"}}) + "\n"
                + json.dumps({"timestamp": _iso(hist_ts), "type": "token_usage_record", "payload": {"response_id": "hr1", "usage": {"input_tokens": 5000, "cached_input_tokens": 2000, "output_tokens": 300}}}) + "\n",
                encoding="utf-8",
            )
            cur_f.write_text(
                json.dumps({"timestamp": _iso(now - 60), "type": "session_meta", "payload": {"id": "cur-s1"}}) + "\n"
                + json.dumps({"timestamp": _iso(now - 50), "type": "token_usage_record", "payload": {"response_id": "cr1", "usage": {"input_tokens": 2000, "cached_input_tokens": 1000, "output_tokens": 100}}}) + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[],
            )
            store.sync()
            m1 = agg_mod.list_archive_months(store)
            self.assertEqual(len(m1), 2)
            self.assertIsNotNone(store._archive_hist_cache)
            ep_before = store._archive_hist_epoch

            # 2nd call hits historical cache (ONLY 1 SQL execute for current month, NOT 2!)
            con = store._connect(readonly=True)
            exec_cnt = 0

            class _CountingCon:
                def execute(self, sql, *args):
                    nonlocal exec_cnt
                    exec_cnt += 1
                    return con.execute(sql, *args)

            try:
                m2 = agg_mod.list_archive_months(store, con=_CountingCon())
            finally:
                con.close()
            self.assertEqual(exec_cnt, 1, "Cached closed months must scan ONLY the current month (1 query)")
            self.assertEqual(m1, m2)

            # Appending to current month MUST preserve _archive_hist_epoch!
            with cur_f.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"timestamp": _iso(now - 20), "type": "token_usage_record", "payload": {"response_id": "cr2", "usage": {"input_tokens": 2000, "cached_input_tokens": 1000, "output_tokens": 150}}}) + "\n")
            store.sync()
            self.assertEqual(store._archive_hist_epoch, ep_before, "Current-month write must keep historical month cache warm")
            m3 = agg_mod.list_archive_months(store)
            self.assertEqual(m3[0]["calls"], 2)  # current month updated
            self.assertEqual(m3[1]["calls"], 1)  # historical month intact

            # Mutating historical-month file MUST automatically advance _archive_hist_epoch & refresh!
            with hist_f.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"timestamp": _iso(hist_ts + 30), "type": "token_usage_record", "payload": {"response_id": "hr2", "usage": {"input_tokens": 5000, "cached_input_tokens": 2000, "output_tokens": 400}}}) + "\n")
            store.sync()
            self.assertGreater(store._archive_hist_epoch, ep_before, "Historical-month mutation must invalidate historical cache")
            m4 = agg_mod.list_archive_months(store)
            self.assertEqual(m4[1]["calls"], 2)
            store.close()

    # ------------------------------------------------------------------
    # Item 11 (4086af46): Platform-scoped _annual_activity_cache & _snap_fit_cache
    #                     + _warm_worker 45s 30d cooldown enforcement
    # ------------------------------------------------------------------
    def test_11_platform_scoped_annual_and_fit_caches_plus_throttled_warm_worker(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "20"
            cdx_dir.mkdir(parents=True)
            cdx_f = cdx_dir / "rollout-p11.jsonl"
            cdx_f.write_text(
                json.dumps({"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": "p11-cdx"}}) + "\n"
                + json.dumps({"timestamp": _iso(now - 290), "type": "token_usage_record", "payload": {"response_id": "p11_c1", "usage": {"input_tokens": 4000, "cached_input_tokens": 3000, "output_tokens": 120}}}) + "\n",
                encoding="utf-8",
            )
            cl_dir = root / "claude" / "projects" / "p11"
            cl_dir.mkdir(parents=True)
            (cl_dir / "p11-cl.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": "p11-cl", "timestamp": _iso(now - 280), "message": {"id": "msg_p11_1", "role": "assistant", "model": "claude-opus-4-6", "usage": {"input_tokens": 1000, "cache_read_input_tokens": 4000, "output_tokens": 200}, "content": [{"type": "text", "text": "ok"}]}}) + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "claude", pi_root=root / "np",
                t3_db_paths=[],
            )
            store.sync()
            # Populate both all & t3 annual caches + per-platform SQL cache
            agg_mod._build_annual_activity(store, client_filter="all", now_ts=now)
            agg_mod._build_annual_activity(store, client_filter="t3", now_ts=now)
            self.assertTrue(any(k[0] == "Claude Code" for k in store._annual_pf_sql_cache))
            self.assertTrue(any(k[0] == "Codex" for k in store._annual_pf_sql_cache))
            self.assertTrue(any(k[1] == "t3" for k in store._annual_activity_cache))

            ctx = ConfluoContext(store=store, demo=False)
            fit_c = ctx._get_snap_fit_cache()
            fit_c[("Claude Code", "Claude Opus 4.6")] = {"otps": 60.0, "ttft": 1.2}
            fit_c[("Codex", "GPT-6.2 Astra")] = {"otps": 90.0, "ttft": 0.9}

            # Append 1 native Codex call -> ONLY Codex is invalidated; Claude Code & T3 stay warm!
            with cdx_f.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"timestamp": _iso(now - 100), "type": "token_usage_record", "payload": {"response_id": "p11_c2", "usage": {"input_tokens": 4000, "cached_input_tokens": 3000, "output_tokens": 180}}}) + "\n")
            store.sync()

            self.assertTrue(any(k[0] == "Claude Code" for k in store._annual_pf_sql_cache), "Unaffected Claude Code annual SQL cache must survive Codex write")
            self.assertFalse(any(k[0] == "Codex" for k in store._annual_pf_sql_cache), "Changed Codex annual SQL cache must be evicted")
            self.assertTrue(any(k[1] == "t3" for k in store._annual_activity_cache), "Native-only write must preserve T3 annual activity cache")

            fit_after = ctx._get_snap_fit_cache()
            self.assertIn(("Claude Code", "Claude Opus 4.6"), fit_after, "Unaffected Claude Code fit cache must survive Codex write")
            self.assertNotIn(("Codex", "GPT-6.2 Astra"), fit_after, "Changed Codex fit cache must be evicted")

            # _warm_worker 45s 30d cooldown enforcement
            ctx._last_30d_warm_ts = time.time()
            ctx._last_active_rng = "1d"
            inc_rngs = ctx._select_incremental_warm_ranges()
            self.assertNotIn("30d", inc_rngs, "Incremental warmup inside 45s cooldown must skip 30d")
            self.assertIn("1d", inc_rngs)
            self.assertIn("7d", inc_rngs)

            # Verify mid-warmup revision change respects 30d cooldown
            warmed: list[str] = []
            orig_get_entry = ctx.get_snapshot_entry
            bumped = False

            def _spy_entry(*args, **kwargs):
                nonlocal bumped
                warmed.append(kwargs.get("rng"))
                if not bumped:
                    bumped = True
                    store.revision += 1
                return orig_get_entry(*args, **kwargs)

            with mock.patch.object(ctx, "get_snapshot_entry", side_effect=_spy_entry):
                ctx.warm_primary_ranges_async(ranges=("today", "7d", "30d"))
                if ctx._warm_thread is not None:
                    ctx._warm_thread.join(timeout=5.0)
            self.assertNotIn("30d", warmed, "_warm_worker mid-warmup restart must respect 45s 30d cooldown")
            store.close()

    # ------------------------------------------------------------------
    # Item 12 (01bb04f9): Decoupled pack:turns overflow shards avoid 4-bucket cascade
    # ------------------------------------------------------------------
    def test_12_cloud_pack_turns_decoupled_shards_zero_cascade_on_new_session(self) -> None:
        # 18 sessions of ~1800B each, bucket_max_raw=6000 -> ~3 sessions per bucket (bucket 0 + 3 shards)
        base_entries = [
            (f"turn:Codex|sess-{i:02d}", (f'{{"ok":true,"sid":"sess-{i:02d}","pad":"' + chr(65 + (i % 26)) * 1800 + '"}').encode("utf-8"), f"hash-{i:02d}")
            for i in range(18)
        ]
        kept1, packs1, ov1 = cs_mod._pack_turns_into_buckets(
            base_entries,
            bucket_max_raw=6000,
            bucket_max_gz=6000,
            max_buckets=4,
        )
        self.assertIn("pack:turns", packs1)
        ov_keys_1 = sorted(k for k in packs1 if k.startswith("pack:turns:"))
        self.assertEqual(len(ov_keys_1), 3, f"Expected 3 overflow shards, got {ov_keys_1}")
        for tk, bkey in ov1.items():
            self.assertIn(tk, cs_mod.unpack_binary_entries(packs1[bkey][0]))

        # Prepend 1 brand-new session at the front -> ONLY pack:turns + AT MOST 1 overflow shard should change!
        new_entry = ("turn:Codex|sess-NEW", ('{"ok":true,"sid":"sess-NEW","pad":"' + "Z" * 1800 + '"}').encode("utf-8"), "hash-NEW")
        kept2, packs2, ov2 = cs_mod._pack_turns_into_buckets(
            [new_entry] + base_entries,
            bucket_max_raw=6000,
            bucket_max_gz=6000,
            max_buckets=4,
        )
        unchanged_overflow = [
            k for k in ov_keys_1
            if k in packs2 and packs2[k][1] == packs1[k][1] and packs2[k][0] == packs1[k][0]
        ]
        self.assertGreaterEqual(
            len(unchanged_overflow),
            2,
            f"Adding 1 new session must leave >=2/3 overflow shards untouched (got unchanged={unchanged_overflow})",
        )
        # Verify single oversized outlier does not block subsequent sessions
        huge = ("turn:Codex|huge", b'{"ok":true,"pad":"' + b"X" * 20_000 + b'"}', "hash-huge")
        kept_o, packs_o, _ = cs_mod._pack_turns_into_buckets(
            [huge] + base_entries[:4],
            bucket_max_raw=6000,
            bucket_max_gz=6000,
            max_buckets=4,
        )
        self.assertEqual(len(kept_o), 4)
        self.assertNotIn("turn:Codex|huge", [k for k, _, _ in kept_o])
        self.assertIn("pack:turns", packs_o)

    # ------------------------------------------------------------------
    # Item 13 (95256bd7): Tuple-native get_session_all_turns / _build_turn_list_t
    #                     exact parity with legacy dict _build_turn_list
    # ------------------------------------------------------------------
    def test_13_tuple_native_session_turns_parity_with_legacy_dict_builder(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cl_dir = root / "claude" / "projects" / "parity"
            cl_dir.mkdir(parents=True)
            lines = []
            for i in range(1, 26):
                t_u = now - (30 - i) * 60
                lines.append(
                    json.dumps({"type": "user", "sessionId": "par-sess", "timestamp": _iso(t_u - 4), "message": {"role": "user", "content": f"step {i}"}})
                )
                if i == 10:
                    lines.append(json.dumps({"type": "system", "subtype": "compact_boundary", "sessionId": "par-sess", "timestamp": _iso(t_u - 2)}))
                lines.append(
                    json.dumps(
                        {
                            "type": "assistant",
                            "sessionId": "par-sess",
                            "requestId": f"req_par_{i:04d}",
                            "timestamp": _iso(t_u),
                            "isApiErrorMessage": (i == 15),
                            "error": "rate_limit" if i == 15 else None,
                            "message": {
                                "id": f"msg_par_{i:06d}",
                                "role": "assistant",
                                "model": "claude-opus-4-6" if i < 18 else "claude-sonnet-4-6",
                                "usage": {
                                    "input_tokens": 1000 + i * 50,
                                    "cache_read_input_tokens": 0 if i in (1, 10, 18) else 8000,
                                    "cache_creation_input_tokens": 500 if i == 1 else 0,
                                    "output_tokens": 80 + i * 25,
                                },
                                "content": [{"type": "thinking", "thinking": "t" * (i * 40)}, {"type": "text", "text": "ans"}],
                            },
                        }
                    )
                )
            (cl_dir / "par-sess.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "nc", claude_root=root / "claude", pi_root=root / "np",
                t3_db_paths=[],
            )
            store.sync()
            res_fast = agg_mod.get_session_all_turns(store, "Claude Code", "par-sess", now_ts=now)
            self.assertTrue(res_fast["ok"])
            self.assertEqual(res_fast["totalTurns"], 25)

            # Build legacy dict reference directly from SQLite SELECT *
            con = store._connect(readonly=True)
            try:
                rows_dict = [
                    dict(r)
                    for r in con.execute(
                        "SELECT * FROM calls WHERE platform = 'Claude Code' AND session_id = 'par-sess' ORDER BY ts ASC, turn_index ASC"
                    ).fetchall()
                ]
            finally:
                con.close()
                store.close()

            # Compute fit_map the legacy way
            by_mod: dict[str, list[dict]] = {}
            for r in rows_dict:
                by_mod.setdefault(r["model_display"], []).append(r)
            fit_map = {}
            for md, rs in by_mod.items():
                fm = agg_mod.estimate_ttft_otps(rs)
                if fm is not None:
                    fit_map[("Claude Code", md)] = fm
            now_year = time.localtime(now).tm_year
            legacy_turns, _ = agg_mod._build_turn_list(rows_dict, now, fit_map=fit_map, now_year=now_year)
            legacy_ver = agg_mod._compute_turns_ver_from_dicts(rows_dict)
            legacy_gap = agg_mod._build_session_gap_bins(rows_dict)

            self.assertEqual(res_fast["turns"], legacy_turns, "Tuple-native turns must match legacy dict turns 100%")
            self.assertEqual(res_fast["turnsVer"], legacy_ver)
            self.assertEqual(res_fast["gapBins"], legacy_gap)
            self.assertEqual(SCHEMA_VERSION, 20, "Wave B must NOT bump SCHEMA_VERSION")

    # ------------------------------------------------------------------
    # Wave B Final Polish: 6 regressions (e3e936f1, ad77ddf5, 2cfe289f,
    #                      91cdf5d9, 87b4c104, de445dad)
    # ------------------------------------------------------------------
    def test_14_wave_b_polish_regressions(self) -> None:
        now = time.time()
        html = (Path(__file__).resolve().parent.parent / "agent_confluo" / "web" / "index.html").read_text(encoding="utf-8")

        # 1. e3e936f1: auxRev tracked in _snapMemCache, _isSnapEntryFresh, 304 branch & heartbeat
        self.assertIn("function _targetAuxRev()", html)
        self.assertIn("existingEntry.auxRev = _targetAuxRev() ?? _normRev(existingEntry.auxRev);", html)
        self.assertIn("if (ST.observedAuxRev !== null) { ST.appliedAuxRev = ST.observedAuxRev; }", html)
        self.assertIn("(targetAuxRev === null || _normRev(entry.auxRev) === targetAuxRev)", html)

        # 4. 91cdf5d9: archive modal monotonic _archReqSeq & captured reqMonth caching
        self.assertIn("let _archReqSeq = 0;", html)
        self.assertIn("const reqMonth = targetMonth;", html)
        self.assertIn("if (ST.isCloud) _archCache.byMonth[reqMonth] = data;", html)
        self.assertIn("if (!isStillActive() || reqSeq !== _archReqSeq) return;", html)

        # 5. 87b4c104: renderSessionsOnly updates _lastSessMaps
        m_rso = re.search(r"function renderSessionsOnly\(\)\s*\{(.*?)\n\}", html, re.S)
        self.assertIsNotNone(m_rso)
        self.assertIn("_lastSessMaps = maps;", m_rso.group(1))

        # 2. ad77ddf5: ConfluoContext shares _MOD_FIT_CACHE_LOCK & evicts real scope/fallback30d keys by platform
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "claude", pi_root=root / "np",
                t3_db_paths=[],
            )
            ctx = ConfluoContext(store=store, demo=False)
            self.assertIs(ctx._snap_fit_lock, agg_mod._MOD_FIT_CACHE_LOCK)
            fit_c = ctx._get_snap_fit_cache()
            k_cdx_sc = ("scope", 0, 0, 0, "7d", 10, "all", "Codex", "GPT-6.2 Astra")
            k_cdx_fb = ("fallback30d", 0, 0, 0, "all", "Codex", "GPT-6.2 Astra", 10)
            k_cl_sc = ("scope", 0, 0, 0, "7d", 10, "all", "Claude Code", "Claude Opus 4.6")
            k_cl_fb = ("fallback30d", 0, 0, 0, "all", "Claude Code", "Claude Opus 4.6", 10)
            with agg_mod._MOD_FIT_CACHE_LOCK:
                fit_c[k_cdx_sc] = {"otps": 90.0}
                fit_c[k_cdx_fb] = ([], [], {"otps": 90.0})
                fit_c[k_cl_sc] = {"otps": 60.0}
                fit_c[k_cl_fb] = ([], [], {"otps": 60.0})
            store.platform_revisions["Codex"] += 1
            fit_after = ctx._get_snap_fit_cache()
            self.assertNotIn(k_cdx_sc, fit_after)
            self.assertNotIn(k_cdx_fb, fit_after)
            self.assertIn(k_cl_sc, fit_after)
            self.assertIn(k_cl_fb, fit_after)

            # 6. de445dad: historical codex-bridge ledger write advances _archive_hist_epoch & updates list_archive_months
            store.sync()
            ep_before = store._archive_hist_epoch
            hist_ts = datetime(2025, 3, 10, 12, 0, tzinfo=timezone.utc).timestamp()
            (root / "codex").mkdir(parents=True, exist_ok=True)
            (root / "codex" / "antigravity_bridge_usage.jsonl").write_text(
                json.dumps(
                    {
                        "timestamp": _iso(hist_ts),
                        "thread_id": "11111111-2222-3333-4444-555555555555",
                        "model": "gpt-6.2-astra",
                        "usage": {
                            "input_tokens": 5000,
                            "cached_input_tokens": 2000,
                            "output_tokens": 300,
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            store.sync()
            self.assertGreater(store._archive_hist_epoch, ep_before, "Historical codex-bridge upsert must advance _archive_hist_epoch")
            months = agg_mod.list_archive_months(store)
            self.assertTrue(any(m["month"] == "2025-03" for m in months))
            store.close()

        # 3. 2cfe289f: _pack_turns_into_buckets avoids per-item gzip.compress on small sessions & batches spillover
        import gzip as _gz

        cs_mod._PRECOMPRESSED_GZ_CACHE.clear()
        small_entries = [
            (f"turn:Codex|sm-{i:03d}", (f'{{"ok":true,"sid":"sm-{i:03d}","p":"' + chr(65 + i % 26) * 800 + '"}').encode(), f"h-{i:03d}")
            for i in range(40)
        ]
        with mock.patch("agent_confluo.cloud_sync.gzip.compress", wraps=_gz.compress) as m_gz:
            kept, packs, _ = cs_mod._pack_turns_into_buckets(
                small_entries,
                bucket_max_raw=9000,
                bucket_max_gz=9000,
                max_buckets=4,
            )
        self.assertGreater(len(kept), 25)
        self.assertIn("pack:turns", packs)
        # 40 small entries across 4 buckets must NOT trigger 40+ per-entry gzip.compress calls!
        self.assertLessEqual(m_gz.call_count, 10, f"Too many gzip.compress calls ({m_gz.call_count}) during sharded turn packing")


if __name__ == "__main__":
    unittest.main()
