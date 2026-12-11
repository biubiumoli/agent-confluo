"""Dedicated unit & regression tests for GitHub Issue #3 backend & service performance fixes.

Uses 100% synthetic temporary fixtures — ZERO real user data.
"""

from __future__ import annotations

import gzip
import http.client
import json
import os
import plistlib
import sqlite3
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from agent_confluo import __version__
from agent_confluo.aggregator import build_live_snapshot
from agent_confluo.cache import TelemetryStore
from agent_confluo.cloud_sync import build_cloud_packs, make_snapshot_key, unpack_binary_entries
from agent_confluo.parsers.claude_code import discover_claude_files
from agent_confluo.parsers.codex import discover_codex_files
from agent_confluo.parsers.common import scandir_safe_regular_files
from agent_confluo.parsers.pi_agent import discover_pi_files
from agent_confluo.server import ConfluoContext, _SNAPSHOT_CACHE_MAX, create_server
from agent_confluo.service import render_macos_plist


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class TestBackendPerformance(unittest.TestCase):
    def test_macos_plist_uses_interactive_process_type(self) -> None:
        xml = render_macos_plist(
            ["/opt/bin/confluo", "--host", "127.0.0.1", "--port", "7890", "--no-open"],
            working_dir="/tmp/work",
            log_path=Path("/tmp/confluo.log"),
            home_dir=Path("/tmp/home"),
            env_path="/usr/bin:/bin",
        )
        parsed = plistlib.loads(xml.encode("utf-8"))
        self.assertEqual(parsed["ProcessType"], "Interactive")
        self.assertTrue(parsed["RunAtLoad"])
        self.assertTrue(parsed["KeepAlive"])

    def test_scandir_discovery_rejects_symlinks_and_dedups_roots(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            outside = root / "outside"
            outside.mkdir()
            secret = outside / "secret.jsonl"
            secret.write_text('{"secret":1}\n', encoding="utf-8")

            # Codex layout with valid nested file + symlink leaf + symlink subdir + symlink root
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)
            good_cdx = sess_dir / "rollout-good.jsonl"
            good_cdx.write_text("{}\n", encoding="utf-8")
            os.symlink(secret, sess_dir / "evil-leaf.jsonl")
            os.symlink(outside, cdx_root / "sessions" / "evil-dir")

            found_cdx = discover_codex_files(cdx_root, include_zst=False)
            self.assertEqual(found_cdx, [good_cdx])

            sym_root = root / "sym-sessions"
            os.symlink(cdx_root / "sessions", sym_root)
            self.assertEqual(scandir_safe_regular_files(sym_root, (".jsonl",)), [])

            # Claude & Pi multi-root deduplication + symlink rejection
            cl_root = root / "claude"
            (cl_root / "projects" / "p1").mkdir(parents=True)
            cl_good = cl_root / "projects" / "p1" / "s1.jsonl"
            cl_good.write_text("{}\n", encoding="utf-8")
            os.symlink(secret, cl_root / "projects" / "p1" / "evil.jsonl")
            with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": f"{cl_root}, {cl_root}"}):
                self.assertEqual(discover_claude_files(), [cl_good])

            pi_root = root / "pi"
            (pi_root / "sessions" / "proj").mkdir(parents=True)
            pi_good = pi_root / "sessions" / "proj" / "s1.jsonl"
            pi_good.write_text("{}\n", encoding="utf-8")
            os.symlink(outside, pi_root / "sessions" / "evil-sub")
            self.assertEqual(discover_pi_files(pi_root), [pi_good])

    def test_swr_non_blocking_sync_and_platform_scoped_lru_cache(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            agy_root = root / "agy"
            cdx_root = root / "codex"
            cl_root = root / "claude"

            agy_log = agy_root / "brain" / "agy-s1" / ".system_generated" / "logs" / "transcript.jsonl"
            agy_log.parent.mkdir(parents=True)
            agy_entries = [
                {"step_index": 0, "type": "USER_INPUT", "created_at": _iso(now - 300), "content": "Init"},
                {
                    "step_index": 1,
                    "type": "PLANNER_RESPONSE",
                    "created_at": _iso(now - 290),
                    "model": "gemini-4-neon-xhigh",
                    "input_tokens": 1000,
                    "cache_read_tokens": 9000,
                    "output_tokens": 200,
                    "tool_calls": [],
                },
            ]
            agy_log.write_text("\n".join(json.dumps(x) for x in agy_entries) + "\n", encoding="utf-8")

            cdx_sess = cdx_root / "sessions" / "2026" / "12" / "10"
            cdx_sess.mkdir(parents=True)
            (cdx_sess / "rollout-cdx-1.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 280), "type": "session_meta", "payload": {"id": "cdx-s1"}},
                        {"timestamp": _iso(now - 275), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {
                            "timestamp": _iso(now - 270),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "r-cdx-1",
                                "usage": {"input_tokens": 20000, "cached_input_tokens": 18000, "output_tokens": 300, "reasoning_output_tokens": 50},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Create Codex state_5.sqlite + Claude stats-cache.json to verify hist cache decoupling
            state_db = cdx_root / "state_5.sqlite"
            scon = sqlite3.connect(str(state_db))
            scon.execute(
                "CREATE TABLE threads (id TEXT, rollout_path TEXT, created_at INTEGER, updated_at INTEGER, tokens_used INTEGER, thread_source TEXT)"
            )
            scon.execute(
                "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?)",
                ("old-pruned-1", "/nonexistent/old.jsonl", int(now - 40 * 86400), int(now - 40 * 86400 + 60), 123456, "user"),
            )
            scon.commit()
            scon.close()

            cl_root.mkdir(parents=True)
            (cl_root / "stats-cache.json").write_text(
                json.dumps({"dailyModelTokens": [{"date": "2026-10-01", "tokensByModel": {"claude-sonnet-4-6": 500000}}]}),
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=cdx_root,
                claude_root=cl_root,
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)

            # Warm caches: populate Codex hist, Claude hist, and both pf="Codex" & pf="all" snapshots
            with mock.patch(
                "agent_confluo.cache.load_codex_historical_daily_tokens",
                wraps=__import__("agent_confluo.cache", fromlist=["load_codex_historical_daily_tokens"]).load_codex_historical_daily_tokens,
            ) as m_cdx_hist, mock.patch(
                "agent_confluo.cache.load_claude_historical_daily_tokens",
                wraps=__import__("agent_confluo.cache", fromlist=["load_claude_historical_daily_tokens"]).load_claude_historical_daily_tokens,
            ) as m_cl_hist:
                b_all_1 = ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, include_turns=False)
                b_cdx_1 = ctx.get_snapshot_bytes(rng="7d", pf="Codex", client="all", mod=None, include_turns=False)
                self.assertEqual(m_cdx_hist.call_count, 1)
                self.assertEqual(m_cl_hist.call_count, 1)

                # Mutate ONLY Antigravity log -> bumps revision + platform_revisions["Antigravity"], NOT Codex!
                prev_rev = store.revision
                prev_cdx_rev = store.platform_revisions["Codex"]
                prev_agy_rev = store.platform_revisions["Antigravity"]
                agy_entries.append(
                    {
                        "step_index": 2,
                        "type": "PLANNER_RESPONSE",
                        "created_at": _iso(now - 60),
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 1200,
                        "cache_read_tokens": 10000,
                        "output_tokens": 250,
                        "tool_calls": [],
                    }
                )
                agy_log.write_text("\n".join(json.dumps(x) for x in agy_entries) + "\n", encoding="utf-8")
                st = agy_log.stat()
                os.utime(agy_log, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
                store.last_scan_ts = now - 30.0

                # Default blocking=True picks up new AGY call synchronously
                ctx.ensure_fresh_logs(max_age_sec=2.0)
                self.assertGreater(store.revision, prev_rev)
                self.assertGreater(store.platform_revisions["Antigravity"], prev_agy_rev)
                self.assertEqual(store.platform_revisions["Codex"], prev_cdx_rev)

                # pf="all" recomputes with 3 calls (2 AGY + 1 CDX), yet Codex & Claude hist caches STILL hit!
                b_all_2 = ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, include_turns=False)
                self.assertEqual(json.loads(b_all_1)["kpi"]["calls"], 2)
                self.assertEqual(json.loads(b_all_2)["kpi"]["calls"], 3)
                self.assertEqual(m_cdx_hist.call_count, 1)
                self.assertEqual(m_cl_hist.call_count, 1)

                # pf="Codex" snapshot hits _snap_cache directly (identical bytes object, 0 rebuild!)
                with mock.patch("agent_confluo.server.build_live_snapshot", side_effect=AssertionError("should hit cache")):
                    b_cdx_2 = ctx.get_snapshot_bytes(rng="7d", pf="Codex", client="all", mod=None, include_turns=False)
                self.assertIs(b_cdx_1, b_cdx_2)

            # Non-blocking SWR: ensure_fresh_logs(blocking=False) returns immediately while slow sync runs in bg
            gate = threading.Event()
            entered = threading.Event()
            orig_sync = store.sync
            sync_calls = 0

            def gated_sync():
                nonlocal sync_calls
                sync_calls += 1
                entered.set()
                gate.wait(timeout=5.0)
                return orig_sync()

            store.sync = gated_sync  # type: ignore[method-assign]
            try:
                store.last_scan_ts = time.time() - 60.0
                t0 = time.perf_counter()
                ctx.ensure_fresh_logs(max_age_sec=2.0, blocking=False)
                ctx.ensure_fresh_logs(max_age_sec=2.0, blocking=False)  # deduped while bg sync running
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.assertLess(elapsed_ms, 100.0)
                self.assertTrue(entered.wait(timeout=2.0))
                self.assertEqual(sync_calls, 1)
            finally:
                gate.set()
                if ctx._bg_sync_thread is not None:
                    ctx._bg_sync_thread.join(timeout=5.0)
                store.sync = orig_sync  # type: ignore[method-assign]

            # LRU capacity bound evicts oldest without wiping all entries
            with ctx._cache_lock:
                ctx._snap_cache.clear()
                for i in range(_SNAPSHOT_CACHE_MAX + 5):
                    ctx._snap_cache[(i,)] = b"{}"
                    ctx._snap_cache.move_to_end((i,))
                    while len(ctx._snap_cache) > _SNAPSHOT_CACHE_MAX:
                        ctx._snap_cache.popitem(last=False)
                self.assertEqual(len(ctx._snap_cache), _SNAPSHOT_CACHE_MAX)
                self.assertNotIn((0,), ctx._snap_cache)
                self.assertIn((_SNAPSHOT_CACHE_MAX + 4,), ctx._snap_cache)

    def test_n_plus_1_elimination_annual_cache_and_include_turns_parity(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)

            # Build 12 sessions fully inside 7d + 3 cross-boundary sessions (started 12d ago, active today)
            for idx in range(15):
                sid = f"00000000-0000-0000-0000-{idx:012d}"
                is_cross = idx < 3
                lines = [
                    {"timestamp": _iso(now - (12 * 86400 if is_cross else 2 * 3600)), "type": "session_meta", "payload": {"id": sid}},
                    {"timestamp": _iso(now - (12 * 86400 if is_cross else 2 * 3600) + 1), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                ]
                if is_cross:
                    for k in range(3):
                        ts_old = now - 12 * 86400 + k * 45
                        lines.append(
                            {
                                "timestamp": _iso(ts_old),
                                "type": "token_usage_record",
                                "payload": {
                                    "response_id": f"old_{idx}_{k}",
                                    "usage": {"input_tokens": 12000, "cached_input_tokens": 9000, "output_tokens": 150 + k * 20, "reasoning_output_tokens": 30},
                                },
                            }
                        )
                for k in range(4):
                    ts_cur = now - 1800 + idx * 30 + k * 15
                    lines.append(
                        {
                            "timestamp": _iso(ts_cur),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": f"cur_{idx}_{k}",
                                "usage": {"input_tokens": 20000, "cached_input_tokens": 18000, "output_tokens": 200 + k * 50, "reasoning_output_tokens": 40},
                            },
                        }
                    )
                (sess_dir / f"rollout-{idx:02d}-{sid}.jsonl").write_text(
                    "\n".join(json.dumps(x) for x in lines) + "\n",
                    encoding="utf-8",
                )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()

            # Trace SQL queries across 7d (3 cross-boundary) and 30d (0 cross-boundary)
            orig_connect = store._connect
            sql_7d: list[str] = []
            sql_30d: list[str] = []

            def make_traced(bucket: list[str]):
                def _conn(*, readonly: bool = False):
                    c = orig_connect(readonly=readonly)
                    c.set_trace_callback(bucket.append)
                    return c
                return _conn

            store._connect = make_traced(sql_7d)  # type: ignore[method-assign]
            snap_7d_full = build_live_snapshot(store, rng="7d", now_ts=now, include_turns=True)
            store._connect = make_traced(sql_30d)  # type: ignore[method-assign]
            snap_30d_full = build_live_snapshot(store, rng="30d", now_ts=now, include_turns=True)
            store._connect = orig_connect  # type: ignore[method-assign]

            # ZERO per-session N+1 queries! 7d has 1 batched `session_id IN (...)` query; 30d has 0!
            self.assertEqual(
                sum(1 for q in sql_7d if "WHERE platform = " in q and "AND session_id = " in q),
                0,
            )
            self.assertEqual(sum(1 for q in sql_7d if "session_id IN (" in q), 1)
            self.assertEqual(sum(1 for q in sql_30d if "session_id IN (" in q), 0)
            # Annual activity GROUP BY executed on 7d, cached (0 SQL!) on 30d!
            self.assertEqual(sum(1 for q in sql_7d if "GROUP BY d_iso, platform" in q), 1)
            self.assertEqual(sum(1 for q in sql_30d if "GROUP BY d_iso, platform" in q), 0)

            # Exact parity between include_turns=True and include_turns=False
            snap_7d_slim = build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)
            for field in ("kpi", "harnesses", "models", "series", "diagnostics", "actDays", "actMonthCols"):
                self.assertEqual(snap_7d_full[field], snap_7d_slim[field], f"Mismatch in {field}")

            self.assertEqual(len(snap_7d_full["sessions"]), 15)
            self.assertEqual(len(snap_7d_slim["sessions"]), 15)
            for sf, ss in zip(snap_7d_full["sessions"], snap_7d_slim["sessions"]):
                self.assertEqual(sf["rawId"], ss["rawId"])
                self.assertEqual(sf["calls"], ss["calls"])
                self.assertEqual(sf["mainCalls"], ss["mainCalls"])
                self.assertEqual(sf["winCalls"], ss["winCalls"])
                self.assertEqual(sf["rollup"], ss["rollup"])
                self.assertIn("idleSec", ss["rollup"])
                self.assertEqual(ss["turns"], [])
                self.assertEqual(ss["gapBins"], [])
                self.assertTrue(ss["truncated"])
                self.assertGreater(len(sf["turns"]), 0)

            # Verify cross-boundary session reports mainCalls=7 (3 old + 4 recent) and winCalls=4
            cross_s = next(s for s in snap_7d_slim["sessions"] if s["rawId"].endswith("000000000000"))
            self.assertEqual(cross_s["mainCalls"], 7)
            self.assertEqual(cross_s["winCalls"], 4)

            # Verify HTTP /api/snapshot defaults to slim turns=[] and supports ?turns=1 opt-in
            srv, ctx = create_server(host="127.0.0.1", port=0, store=store, demo=False)
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                def _get_json(path: str) -> dict:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                    conn.request("GET", path, headers={"Host": f"127.0.0.1:{port}"})
                    resp = conn.getresponse()
                    raw = resp.read()
                    conn.close()
                    self.assertEqual(resp.status, 200)
                    return json.loads(raw.decode("utf-8"))

                http_slim = _get_json("/api/snapshot?rng=7d&pf=all&client=all")
                self.assertEqual(http_slim["sessions"][0]["turns"], [])
                self.assertTrue(http_slim["sessions"][0]["truncated"])

                http_full = _get_json("/api/snapshot?rng=7d&pf=all&client=all&turns=1")
                self.assertGreater(len(http_full["sessions"][0]["turns"]), 0)

                # Verify cloud packs remain valid CFP1 & deterministic with include_turns=False
                meta, packs1 = build_cloud_packs(ctx, host_label="PerfTest")
                _, packs2 = build_cloud_packs(ctx, host_label="PerfTest")
                self.assertIn("pack:snaps", packs1)
                self.assertIn("pack:turns", packs1)
                self.assertEqual(packs1["pack:snaps"][1], packs2["pack:snaps"][1])
                snaps_unpacked = unpack_binary_entries(packs1["pack:snaps"][0])
                k7 = make_snapshot_key("7d", "all", "all")
                self.assertIn(k7, snaps_unpacked)
                self.assertEqual(json.loads(snaps_unpacked[k7].decode("utf-8"))["sessions"][0]["turns"], [])
            finally:
                srv.shutdown()
                srv.server_close()

    def test_session_turns_lru_cache_and_fit_reuse(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)

            # Create two small Codex sessions (<10 turns each -> triggers 30d model-fit fallback)
            sids = [
                "00000000-0000-0000-0000-111111111111",
                "00000000-0000-0000-0000-222222222222",
            ]
            for idx, sid in enumerate(sids):
                lines = [
                    {"timestamp": _iso(now - 300 + idx * 10), "type": "session_meta", "payload": {"id": sid}},
                    {"timestamp": _iso(now - 299 + idx * 10), "type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "low"}},
                    {
                        "timestamp": _iso(now - 290 + idx * 10),
                        "type": "token_usage_record",
                        "payload": {
                            "response_id": f"r_{idx}_1",
                            "usage": {"input_tokens": 12000, "cached_input_tokens": 9000, "output_tokens": 180, "reasoning_output_tokens": 20},
                        },
                    },
                ]
                (sess_dir / f"rollout-{idx}-{sid}.jsonl").write_text(
                    "\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8"
                )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)

            # First call populates LRU bytes cache & platform model-fit cache
            b1 = ctx.get_session_turns_bytes("Codex", sids[0])
            d1 = json.loads(b1.decode("utf-8"))
            self.assertTrue(d1["ok"])
            self.assertEqual(d1["totalTurns"], 1)

            # Second call hits _turns_cache directly (identical bytes object, 0 SQLite query)
            with mock.patch("agent_confluo.server.get_session_all_turns", side_effect=AssertionError("should hit turns LRU")):
                b1_hit = ctx.get_session_turns_bytes("Codex", sids[0])
            self.assertIs(b1, b1_hit)

            # Second small session on the same platform/model reuses cached fit (no extra 30d scan)
            self.assertIn("Codex", ctx._model_fit_cache)
            self.assertGreaterEqual(len(ctx._model_fit_cache["Codex"]), 1)
            b2 = ctx.get_session_turns_bytes("Codex", sids[1])
            self.assertEqual(json.loads(b2.decode("utf-8"))["totalTurns"], 1)

            # Refreshing logs invalidates both turns LRU and model-fit cache cleanly
            ctx.refresh_logs()
            self.assertEqual(len(ctx._turns_cache), 0)
            self.assertEqual(ctx._turns_cache_bytes, 0)
            self.assertEqual(len(ctx._model_fit_cache), 0)

    def test_sync_lock_decoupled_from_mem_caches_and_snapshot_reads(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)
            (sess_dir / "rollout-lk.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 120), "type": "session_meta", "payload": {"id": "lk-s1"}},
                        {"timestamp": _iso(now - 119), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {
                            "timestamp": _iso(now - 100),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "lk_r1",
                                "usage": {"input_tokens": 12000, "cached_input_tokens": 10000, "output_tokens": 180, "reasoning_output_tokens": 20},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            # Pre-seed annual activity & source summary caches
            ctx = ConfluoContext(store=store, demo=False)
            ctx.get_snapshot_entry(rng="7d", pf="all", client="all", mod=None, include_turns=False)
            store.put_cached_annual_activity(("lock-probe",), ([], [], False))
            store.last_scan_ts = time.time() + 9999.0

            gate = threading.Event()
            acquired = threading.Event()

            def _hold_sync_lock() -> None:
                with store._sync_lock:
                    acquired.set()
                    gate.wait(timeout=3.0)

            holder = threading.Thread(target=_hold_sync_lock, daemon=True)
            holder.start()
            self.assertTrue(acquired.wait(timeout=2.0))
            try:
                t0 = time.perf_counter()
                self.assertIsNotNone(store.get_cached_annual_activity(("lock-probe",)))
                installed, _ = store.get_source_summary()
                self.assertTrue(installed.get("Codex"))
                # Cold range miss (1h) must also complete without waiting on _sync_lock
                raw_1h, _gz_1h, _etag_1h = ctx.get_snapshot_entry(
                    rng="1h", pf="all", client="all", mod=None, include_turns=False
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.assertLess(elapsed_ms, 500.0)
                self.assertEqual(json.loads(raw_1h.decode("utf-8"))["kpi"]["calls"], 1)
            finally:
                gate.set()
                holder.join(timeout=3.0)

    def test_non_call_file_append_preserves_revision_and_annual_cache(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)
            fp = sess_dir / "rollout-noncall.jsonl"
            fp.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 90), "type": "session_meta", "payload": {"id": "nc-s1"}},
                        {"timestamp": _iso(now - 89), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {
                            "timestamp": _iso(now - 80),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "nc_r1",
                                "usage": {"input_tokens": 10000, "cached_input_tokens": 9000, "output_tokens": 150, "reasoning_output_tokens": 25},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            rev_before = store.revision
            cdx_rev_before = store.platform_revisions["Codex"]
            store.put_cached_annual_activity(("sentinel",), ([], [], False))

            # Append a non-call progress/reasoning record and bump file mtime
            with fp.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps({"timestamp": _iso(now - 20), "type": "agent_reasoning", "payload": {"text": "progress"}})
                    + "\n"
                )
            st = fp.stat()
            os.utime(fp, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))

            res = store.sync()
            self.assertEqual(res["parsedFiles"], 1)
            self.assertEqual(store.revision, rev_before)
            self.assertEqual(store.platform_revisions["Codex"], cdx_rev_before)
            self.assertIsNotNone(store.get_cached_annual_activity(("sentinel",)))

    def test_http11_keepalive_gzip_etag_304_and_version_metadata(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)
            (sess_dir / "rollout-http.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 120), "type": "session_meta", "payload": {"id": "http-s1"}},
                        {"timestamp": _iso(now - 119), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {
                            "timestamp": _iso(now - 100),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "http_r1",
                                "usage": {"input_tokens": 15000, "cached_input_tokens": 12000, "output_tokens": 220, "reasoning_output_tokens": 40},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            srv, ctx = create_server(host="127.0.0.1", port=0, store=store, demo=False)
            store.last_scan_ts = time.time() + 9999.0
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                # 1. /api/version over HTTP/1.1 keep-alive includes version & htmlEtag
                conn.request("GET", "/api/version", headers={"Host": f"127.0.0.1:{port}", "Connection": "keep-alive"})
                r_ver = conn.getresponse()
                ver_body = json.loads(r_ver.read().decode("utf-8"))
                self.assertEqual(r_ver.status, 200)
                self.assertEqual(r_ver.version, 11)
                self.assertEqual(ver_body["version"], __version__)
                self.assertTrue(str(ver_body.get("htmlEtag") or "").startswith('"'))
                first_sock = conn.sock
                self.assertIsNotNone(first_sock)

                # 2. /api/snapshot with Accept-Encoding: gzip reuses keep-alive socket, returns gzip + ETag + meta.revision/quotaRev
                conn.request(
                    "GET",
                    "/api/snapshot?rng=7d&pf=all&client=all",
                    headers={
                        "Host": f"127.0.0.1:{port}",
                        "Accept-Encoding": "gzip",
                        "Connection": "keep-alive",
                    },
                )
                r_snap = conn.getresponse()
                gz_body = r_snap.read()
                self.assertEqual(r_snap.status, 200)
                self.assertEqual(r_snap.version, 11)
                self.assertIs(conn.sock, first_sock)
                self.assertEqual(r_snap.getheader("Content-Encoding"), "gzip")
                self.assertIn("Accept-Encoding", r_snap.getheader("Vary") or "")
                self.assertEqual(r_snap.getheader("Cache-Control"), "no-cache")
                etag = r_snap.getheader("ETag")
                self.assertTrue(etag and etag.startswith('"'))
                snap_obj = json.loads(gzip.decompress(gz_body).decode("utf-8"))
                self.assertEqual(snap_obj["meta"]["revision"], store.revision)
                self.assertEqual(snap_obj["meta"]["quotaRev"], ctx._quota_rev)

                # 3. Revalidation with matching ETag (exact & weak) returns 304 Not Modified on same keep-alive socket
                for inm_val in (etag, f"W/{etag}"):
                    conn.request(
                        "GET",
                        "/api/snapshot?rng=7d&pf=all&client=all",
                        headers={
                            "Host": f"127.0.0.1:{port}",
                            "Accept-Encoding": "gzip",
                            "If-None-Match": inm_val,
                            "Connection": "keep-alive",
                        },
                    )
                    r_304 = conn.getresponse()
                    b_304 = r_304.read()
                    self.assertEqual(r_304.status, 304)
                    self.assertEqual(b_304, b"")
                    self.assertEqual(r_304.getheader("Content-Length"), "0")
                    self.assertEqual(r_304.getheader("ETag"), etag)
                    self.assertIs(conn.sock, first_sock)
            finally:
                conn.close()
                srv.shutdown()
                srv.server_close()

    def test_sync_quotas_cooldown_preserves_snapshot_cache(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)
            (sess_dir / "rollout-q.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 120), "type": "session_meta", "payload": {"id": "q-s1"}},
                        {"timestamp": _iso(now - 119), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {
                            "timestamp": _iso(now - 100),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "q_r1",
                                "usage": {"input_tokens": 12000, "cached_input_tokens": 9000, "output_tokens": 160, "reasoning_output_tokens": 20},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            store.last_scan_ts = time.time() + 9999.0
            ctx = ConfluoContext(store=store, demo=False)
            b_before = ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, include_turns=False)
            self.assertEqual(len(ctx._snap_cache), 1)
            qrev_before = ctx._quota_rev

            with (
                mock.patch("agent_confluo.server.sync_agy_quota", return_value=([], now, "cooldown_15s")),
                mock.patch.object(store, "sync", side_effect=AssertionError("should not sync on cooldown")),
            ):
                res = ctx.sync_quotas(force=True, policy="open15m")
            self.assertEqual(res["status"], "cooldown_15s")
            self.assertFalse(res["refreshed"])
            self.assertEqual(ctx._quota_rev, qrev_before)
            self.assertEqual(len(ctx._snap_cache), 1)
            b_after = ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, include_turns=False)
            self.assertIs(b_before, b_after)

    def test_cross_range_mod_fit_cache_reuse_and_slim_skips_cross_boundary_turns(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cl_root = root / "claude"
            proj_dir = cl_root / "projects" / "p-fit"
            proj_dir.mkdir(parents=True)

            # Build a non-native Claude Code cross-boundary session (24 older turns 12d ago + 3 recent turns within 1h)
            lines = []
            sid = "cl-cross-fit-001"
            for i in range(24):
                out_t = 80 + i * 75
                dur = round(1.5 + out_t / 60.0, 2)
                tu = now - 12 * 86400 + i * 90
                ta = tu + dur
                lines.append({"type": "user", "sessionId": sid, "timestamp": _iso(tu), "message": {"role": "user", "content": f"old {i}"}})
                lines.append(
                    {
                        "type": "assistant",
                        "sessionId": sid,
                        "timestamp": _iso(ta),
                        "requestId": f"old_req_{i}",
                        "message": {
                            "id": f"old_msg_{i}",
                            "role": "assistant",
                            "model": "claude-sonnet-4-6",
                            "usage": {
                                "input_tokens": 1000,
                                "cache_read_input_tokens": 25000,
                                "cache_creation_input_tokens": 200,
                                "output_tokens": out_t,
                            },
                            "content": [{"type": "text", "text": "ok"}],
                        },
                    }
                )
            for i in range(3):
                out_t = 120 + i * 200
                dur = round(1.5 + out_t / 60.0, 2)
                tu = now - 600 + i * 60
                ta = tu + dur
                lines.append({"type": "user", "sessionId": sid, "timestamp": _iso(tu), "message": {"role": "user", "content": f"new {i}"}})
                lines.append(
                    {
                        "type": "assistant",
                        "sessionId": sid,
                        "timestamp": _iso(ta),
                        "requestId": f"new_req_{i}",
                        "message": {
                            "id": f"new_msg_{i}",
                            "role": "assistant",
                            "model": "claude-sonnet-4-6",
                            "usage": {
                                "input_tokens": 1000,
                                "cache_read_input_tokens": 30000,
                                "cache_creation_input_tokens": 100,
                                "output_tokens": out_t,
                            },
                            "content": [{"type": "text", "text": "ok"}],
                        },
                    }
                )
            (proj_dir / f"{sid}.jsonl").write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=cl_root,
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()

            orig_connect = store._connect
            shared_fit: dict = {}

            def _run_traced(rng: str, *, include_turns: bool) -> tuple[dict, list[str]]:
                bucket: list[str] = []

                def _conn(*, readonly: bool = False):
                    c = orig_connect(readonly=readonly)
                    c.set_trace_callback(bucket.append)
                    return c

                store._connect = _conn  # type: ignore[method-assign]
                try:
                    snap = build_live_snapshot(
                        store,
                        rng=rng,
                        pf="all",
                        client="all",
                        now_ts=now,
                        include_turns=include_turns,
                        mod_fit_cache=shared_fit,
                    )
                finally:
                    store._connect = orig_connect  # type: ignore[method-assign]
                return snap, bucket

            # 1h slim: triggers 30d model-fit fallback once (only 3 turns in 1h) AND skips cross-boundary full turn fetch
            snap_1h, sql_1h = _run_traced("1h", include_turns=False)
            self.assertEqual(len(snap_1h["sessions"]), 1)
            s1h = snap_1h["sessions"][0]
            self.assertEqual(s1h["winCalls"], 3)
            self.assertEqual(s1h["mainCalls"], 27)
            self.assertEqual(s1h["turns"], [])
            self.assertTrue(s1h["truncated"])
            self.assertEqual(sum(1 for q in sql_1h if "session_id IN (" in q), 0)
            self.assertGreaterEqual(len(shared_fit), 1)

            # 7d slim: reuses shared_fit -> ZERO 30d model-fit fallback SQL queries and ZERO cross-boundary turn fetches!
            snap_7d, sql_7d = _run_traced("7d", include_turns=False)
            self.assertEqual(sum(1 for q in sql_7d if "session_id IN (" in q), 0)
            self.assertEqual(sum(1 for q in sql_7d if "model_display =" in q), 0)
            self.assertEqual(snap_7d["sessions"][0]["mainCalls"], 27)

            # 7d full (turns=True): DOES fetch cross-boundary full turns
            snap_7d_full, sql_7d_full = _run_traced("7d", include_turns=True)
            self.assertEqual(sum(1 for q in sql_7d_full if "session_id IN (" in q), 1)
            self.assertEqual(len(snap_7d_full["sessions"][0]["turns"]), 27)


if __name__ == "__main__":
    unittest.main()
