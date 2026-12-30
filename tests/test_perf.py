"""Dedicated unit & regression tests for GitHub Issue #3 backend & service performance fixes.

Uses 100% synthetic temporary fixtures — ZERO real user data.
"""

from __future__ import annotations

import contextlib
import gzip
import http.client
import io
import json
import os
import plistlib
import re
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

from agent_confluo import __version__
from agent_confluo import service as service_mod
from agent_confluo.aggregator import (
    _build_time_grid,
    build_live_snapshot,
    get_session_all_turns,
    snapshot_cache_slot,
)
from agent_confluo.cache import TelemetryStore
from agent_confluo.cloud_sync import (
    CloudSyncConfig,
    MAX_PACK_GZ_BYTES,
    MAX_PACK_RAW_BYTES,
    _semantic_hash,
    build_cloud_entries,
    build_cloud_packs,
    make_snapshot_key,
    pack_binary_entries,
    push_cloud_snapshot,
    unpack_binary_entries,
)
from agent_confluo.parsers.claude_code import discover_claude_files
from agent_confluo.parsers.codex import discover_codex_files
from agent_confluo.parsers.common import scandir_safe_regular_files
from agent_confluo.parsers.pi_agent import discover_pi_files
from agent_confluo.server import ConfluoContext, _SNAPSHOT_CACHE_MAX, create_server
from agent_confluo.service import (
    _find_windows_listening_pid,
    _is_confluo_server_cmdline,
    render_macos_plist,
    render_windows_vbs,
    restart_service,
)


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

                # pf="Codex" embeds global harnesses, sources, actDays, and meta.revision, so after
                # Antigravity mutates (store.revision increases), pf="Codex" MUST rebuild to reflect
                # the updated global meta.revision & Antigravity call count (2), then hit _snap_cache!
                b_cdx_2 = ctx.get_snapshot_bytes(rng="7d", pf="Codex", client="all", mod=None, include_turns=False)
                self.assertIsNot(b_cdx_1, b_cdx_2)
                d_cdx_1 = json.loads(b_cdx_1)
                d_cdx_2 = json.loads(b_cdx_2)
                self.assertEqual(d_cdx_2["meta"]["revision"], store.revision)
                self.assertGreater(d_cdx_2["meta"]["revision"], d_cdx_1["meta"]["revision"])
                self.assertEqual(d_cdx_2["kpi"]["calls"], 1)
                agy_h = next(h for h in d_cdx_2["harnesses"] if h["id"] == "Antigravity")
                agy_s = next(s for s in d_cdx_2["sources"] if s["id"] == "Antigravity")
                self.assertEqual(agy_h["calls"], 2)
                self.assertEqual(agy_s["callCount"], 2)
                with mock.patch("agent_confluo.server.build_live_snapshot", side_effect=AssertionError("should hit cache")):
                    b_cdx_3 = ctx.get_snapshot_bytes(rng="7d", pf="Codex", client="all", mod=None, include_turns=False)
                self.assertIs(b_cdx_2, b_cdx_3)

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

                # 2b. Identity representation emits a distinct strong ETag from gzip (RFC 9110 §8.8.3.3)
                etag_gz = etag
                conn.request(
                    "GET",
                    "/api/snapshot?rng=7d&pf=all&client=all",
                    headers={
                        "Host": f"127.0.0.1:{port}",
                        "Accept-Encoding": "identity",
                        "Connection": "keep-alive",
                    },
                )
                r_raw = conn.getresponse()
                raw_body = r_raw.read()
                self.assertEqual(r_raw.status, 200)
                self.assertIsNone(r_raw.getheader("Content-Encoding"))
                self.assertIs(conn.sock, first_sock)
                etag_raw = r_raw.getheader("ETag")
                self.assertTrue(etag_raw and etag_raw.startswith('"') and not etag_raw.startswith('W/'))
                self.assertNotEqual(etag_gz, etag_raw)
                self.assertEqual(json.loads(raw_body.decode("utf-8"))["kpi"]["calls"], 1)

                # 3. Revalidation with matching ETag (exact & weak) returns 304 Not Modified on same keep-alive socket
                # Per RFC 9110 §8.6, 304 Not Modified omits Content-Length.
                for inm_val in (etag_gz, f"W/{etag_gz}"):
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
                    self.assertIsNone(r_304.getheader("Content-Length"))
                    self.assertEqual(r_304.getheader("ETag"), etag_gz)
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
                mock.patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(store.cache_dir / "cursor_auth.json"),
                                CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                mock.patch("agent_confluo.server.sync_agy_quota", return_value=([], now, "cooldown_15s")),
                mock.patch("agent_confluo.server.sync_codex_quota", return_value=(None, now, "cooldown_15s")),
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

    # ------------------------------------------------------------------
    # Category 1: Cloud filter matrix, T3, >12 models, byte budgets,
    # fault-isolated upload, turns semantic hash, & Worker strict routing
    # ------------------------------------------------------------------
    def test_cloud_matrix_t3_over12_models_budgets_fault_isolation_and_worker(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            cdx_dir = cdx_root / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)

            # 13 distinct Codex models (sid-00 mapped to T3, sid-01..sid-12 native, small token counts)
            t3_codex_sid = "11111111-1111-1111-1111-000000000000"
            for idx in range(13):
                sid = t3_codex_sid if idx == 0 else f"11111111-1111-1111-1111-{idx:012d}"
                mod_raw = f"gpt-mod-{idx:02d}"
                lines = [
                    {"timestamp": _iso(now - 600 + idx * 10), "type": "session_meta", "payload": {"id": sid}},
                    {"timestamp": _iso(now - 599 + idx * 10), "type": "turn_context", "payload": {"model": mod_raw, "effort": "high"}},
                    {
                        "timestamp": _iso(now - 595 + idx * 10),
                        "type": "token_usage_record",
                        "payload": {
                            "response_id": f"r_m_{idx}",
                            "usage": {
                                "input_tokens": 1200 + idx * 100,
                                "cached_input_tokens": 800,
                                "output_tokens": 120,
                                "reasoning_output_tokens": 10,
                            },
                        },
                    },
                ]
                (cdx_dir / f"rollout-{idx:02d}-{sid}.jsonl").write_text(
                    "\n".join(json.dumps(x) for x in lines) + "\n",
                    encoding="utf-8",
                )

            # High-usage Pi model (500k+ tokens) — must rank above all 13 low-usage Codex models
            pi_root = root / "pi"
            pi_sess = pi_root / "sessions" / "proj-mega"
            pi_sess.mkdir(parents=True)
            pi_sid = "pi-mega-sess-01"
            (pi_sess / f"{pi_sid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": pi_sid, "cwd": "/tmp/proj-mega"}),
                        json.dumps(
                            {
                                "type": "message",
                                "id": "pm_mega_1",
                                "timestamp": _iso(now - 120),
                                "message": {
                                    "role": "assistant",
                                    "provider": "anthropic",
                                    "model": "pi-mega-model",
                                    "usage": {
                                        "input": 50000,
                                        "cacheRead": 450000,
                                        "output": 4000,
                                        "cost": {"total": 0.42},
                                    },
                                },
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # T3 SQLite mapping t3_codex_sid -> client='t3' so installed["T3"] == True
            t3_db = root / "statev2.sqlite"
            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE threads (id TEXT, session_id TEXT, title TEXT)")
            tcon.execute("INSERT INTO threads VALUES (?, ?, ?)", ("t3-row-1", t3_codex_sid, "T3 Codex Thread"))
            tcon.commit()
            tcon.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=pi_root,
                t3_db_paths=[t3_db],
            )
            store.sync()
            store.last_scan_ts = time.time() + 9999.0
            ctx = ConfluoContext(store=store, demo=False)

            meta, entries = build_cloud_entries(ctx, host_label="MatrixHost")
            self.assertIsInstance(meta["revision"], int)
            self.assertEqual(meta["revision"], store.revision)

            # 1. clients matrix includes all, native, t3, and T3 is NEVER an active_pf
            for cl in ("all", "native", "t3"):
                self.assertIn(make_snapshot_key("7d", "all", cl), entries)
                self.assertIn(make_snapshot_key("7d", "Codex", cl), entries)
                self.assertIn(make_snapshot_key("7d", "Pi", cl), entries)
            self.assertFalse(any("|T3|" in k for k in entries), "T3 must never be emitted as a platform slice")

            # 2. Slim model slices: >12 models, Pi mega model included, client slices included, stripped keys, int rev
            pi_mod_id = "Pi · pi-mega-model"
            t3_mod_id = "GPT-mod-00"
            pi_all_key = make_snapshot_key("7d", "all", "all", pi_mod_id, "Pi")
            pi_nat_key = make_snapshot_key("7d", "all", "native", pi_mod_id, "Pi")
            t3_mod_key = make_snapshot_key("7d", "all", "t3", t3_mod_id, "Codex")
            self.assertIn(pi_all_key, entries)
            self.assertIn(pi_nat_key, entries)
            self.assertIn(t3_mod_key, entries)
            for idx in range(13):
                self.assertIn(make_snapshot_key("7d", "all", "all", f"GPT-mod-{idx:02d}", "Codex"), entries)

            slim_obj = json.loads(entries[pi_all_key][0].decode("utf-8"))
            self.assertTrue(slim_obj["meta"]["cloud"]["slimSlice"])
            self.assertIsInstance(slim_obj["meta"]["cloud"]["revision"], int)
            for strip_k in ("actDays", "quotas", "sources"):
                self.assertNotIn(strip_k, slim_obj)

            base_obj = json.loads(entries[make_snapshot_key("7d", "all", "all")][0].decode("utf-8"))
            self.assertFalse(base_obj["meta"]["cloud"].get("slimSlice", False))
            for keep_k in ("actDays", "quotas", "sources"):
                self.assertIn(keep_k, base_obj)

            # 3. Byte budgets on pack:snaps and pack:turns (default limits + active tight budget trimming)
            self.assertEqual(MAX_PACK_RAW_BYTES, 18 * 1024 * 1024)
            self.assertEqual(MAX_PACK_GZ_BYTES, 7 * 1024 * 1024)
            full_meta, full_packs = build_cloud_packs(ctx, host_label="MatrixHost")
            full_snaps_raw = full_packs["pack:snaps"][0]
            full_turns_raw = full_packs["pack:turns"][0]
            self.assertLessEqual(len(full_snaps_raw), MAX_PACK_RAW_BYTES)
            self.assertLessEqual(len(gzip.compress(full_snaps_raw, compresslevel=6)), MAX_PACK_GZ_BYTES)
            self.assertLessEqual(len(full_turns_raw), MAX_PACK_RAW_BYTES)
            self.assertLessEqual(len(gzip.compress(full_turns_raw, compresslevel=6)), MAX_PACK_GZ_BYTES)

            # Tight budget enforces BOTH raw & gz budgets on pack:snaps (dropping low-priority models while
            # keeping base + high-usage Pi) AND on pack:turns (trimming older sessions to fit)
            base_only_raw = pack_binary_entries(
                {
                    "meta": json.dumps(full_meta, separators=(",", ":")).encode("utf-8"),
                    **{k: v[0] for k, v in entries.items() if k.startswith("snap:") and k.endswith("||")},
                }
            )
            tight_raw_limit = len(base_only_raw) + len(entries[pi_all_key][0]) * 4
            tight_gz_limit = len(gzip.compress(base_only_raw, compresslevel=6)) + 8192
            tight_meta, tight_packs = build_cloud_packs(
                ctx,
                host_label="MatrixHost",
                max_pack_raw_bytes=tight_raw_limit,
                max_pack_gz_bytes=tight_gz_limit,
            )
            self.assertLessEqual(len(tight_packs["pack:snaps"][0]), tight_raw_limit)
            self.assertLessEqual(len(gzip.compress(tight_packs["pack:snaps"][0], compresslevel=6)), tight_gz_limit)
            self.assertGreater(tight_meta["droppedModelSlices"], 0)
            tight_snaps_map = unpack_binary_entries(tight_packs["pack:snaps"][0])
            self.assertIn(make_snapshot_key("7d", "all", "all"), tight_snaps_map)
            self.assertIn(pi_all_key, tight_snaps_map)

            # Directly verify _fit_turns_within_budgets enforces tight raw & gz limits on pack:turns
            from agent_confluo.cloud_sync import _fit_turns_within_budgets

            turn_items = [(k, v[0], v[1]) for k, v in entries.items() if k.startswith("turn:")]
            self.assertGreaterEqual(len(turn_items), 4)
            tight_t_raw = max(1024, len(full_turns_raw) // 2)
            tight_t_gz = max(512, len(gzip.compress(full_turns_raw, compresslevel=6)) // 2)
            kept_t, tight_t_blob = _fit_turns_within_budgets(turn_items, max_raw=tight_t_raw, max_gz=tight_t_gz)
            self.assertIsNotNone(tight_t_blob)
            assert tight_t_blob is not None
            self.assertLess(len(kept_t), len(turn_items))
            self.assertLessEqual(len(tight_t_blob), tight_t_raw)
            self.assertLessEqual(len(gzip.compress(tight_t_blob, compresslevel=6)), tight_t_gz)

            # 4. Fault-isolated upload order: pack:snaps uploads FIRST and persists hash even when pack:turns fails
            cfg = CloudSyncConfig(
                enabled=True,
                endpoint="https://cloud.example.com/api/cloud/push",
                sync_token="secret-sync-token",
                host_label="MatrixHost",
            )
            state_file = root / "cloud_state.json"
            upload_order: list[str] = []

            def _mock_upload_partial(_opener, _cfg, key: str, raw: bytes, *, timeout: float = 20.0):
                upload_order.append(key)
                if key == "pack:snaps":
                    return True, len(raw) // 4, ""
                return False, 0, "HTTP 429: kv_write_limit_exceeded"

            with (
                mock.patch("agent_confluo.cloud_sync.build_cloud_packs", return_value=(full_meta, full_packs)),
                mock.patch("agent_confluo.cloud_sync._upload_single_key", side_effect=_mock_upload_partial),
            ):
                ok1, msg1 = push_cloud_snapshot(cfg, ctx, state_path=state_file)
            self.assertFalse(ok1)
            self.assertEqual(upload_order, ["pack:snaps", "pack:turns"])
            self.assertIn("partial:", msg1)
            self.assertIn("pack:turns", msg1)
            saved_state = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertIn("pack:snaps", saved_state["hashes"])
            self.assertNotIn("pack:turns", saved_state["hashes"])

            # Subsequent retry skips already-persisted pack:snaps and uploads ONLY pack:turns
            retry_order: list[str] = []

            def _mock_upload_ok(_opener, _cfg, key: str, raw: bytes, *, timeout: float = 20.0):
                retry_order.append(key)
                return True, len(raw) // 4, ""

            with (
                mock.patch("agent_confluo.cloud_sync.build_cloud_packs", return_value=(full_meta, full_packs)),
                mock.patch("agent_confluo.cloud_sync._upload_single_key", side_effect=_mock_upload_ok),
            ):
                ok2, _msg2 = push_cloud_snapshot(cfg, ctx, state_path=state_file)
            self.assertTrue(ok2)
            self.assertEqual(retry_order, ["pack:turns"])

            # 5. _semantic_hash("turn:...", ...) detects TTFT-only mutation while ignoring volatile ageSec/ageH
            turn_a = {
                "ok": True,
                "pf": "Codex",
                "sid": "s1",
                "totalTurns": 1,
                "turns": [{"n": 1, "ts": 1700000000.0, "ageH": 1.0, "ageSec": 3600, "ttft": 1.2, "raw": 90.0}],
            }
            turn_b = {
                "ok": True,
                "pf": "Codex",
                "sid": "s1",
                "totalTurns": 1,
                "turns": [{"n": 1, "ts": 1700000000.0, "ageH": 1.0, "ageSec": 3600, "ttft": 2.4, "raw": 90.0}],
            }
            turn_a_aged = {
                "ok": True,
                "pf": "Codex",
                "sid": "s1",
                "totalTurns": 1,
                "turns": [{"n": 1, "ts": 1700000000.0, "ageH": 9.5, "ageSec": 34200, "ttft": 1.2, "raw": 90.0}],
            }
            self.assertNotEqual(_semantic_hash("turn:Codex|s1", turn_a), _semantic_hash("turn:Codex|s1", turn_b))
            self.assertEqual(_semantic_hash("turn:Codex|s1", turn_a), _semantic_hash("turn:Codex|s1", turn_a_aged))

            # 6. Worker strict routing via deploy/cloudflare/worker.mjs (when node is available)
            node_bin = shutil.which("node")
            if node_bin:
                worker_path = Path(__file__).resolve().parent.parent / "deploy" / "cloudflare" / "worker.mjs"
                pack_blob = pack_binary_entries(
                    {
                        "meta": json.dumps({"ok": True, "revision": 7}).encode("utf-8"),
                        "snap:7d|all|all||": json.dumps({"tag": "7d_all_all"}).encode("utf-8"),
                        "snap:14d|Grok Build|t3||": json.dumps({"tag": "14d_grok"}).encode("utf-8"),
                        "snap:7d|all|t3||": json.dumps({"tag": "7d_all_t3"}).encode("utf-8"),
                        "snap:7d|all|native|pi-mega|Pi": json.dumps({"tag": "7d_nat_pi_mega"}).encode("utf-8"),
                        "snap:7d|all|all|pi-mega|Pi": json.dumps({"tag": "7d_all_pi_mega"}).encode("utf-8"),
                    }
                )
                pack_file = root / "worker_pack.bin"
                pack_file.write_bytes(pack_blob)
                node_script = r"""
import assert from "node:assert/strict";
import fs from "node:fs";
import { pathToFileURL } from "node:url";

const workerUrl = pathToFileURL(process.argv[1]).href;
const packBuf = fs.readFileSync(process.argv[2]);
const packAb = packBuf.buffer.slice(packBuf.byteOffset, packBuf.byteOffset + packBuf.byteLength);

const kp = await crypto.subtle.generateKey(
  { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
  true,
  ["sign", "verify"]
);
const pubJwk = await crypto.subtle.exportKey("jwk", kp.publicKey);
const b64u = (buf) => Buffer.from(buf).toString("base64url");
const hdr = b64u(JSON.stringify({ alg: "RS256", kid: "test-k1", typ: "JWT" }));
const pay = b64u(JSON.stringify({
  iss: "https://team.cloudflareaccess.com",
  aud: ["test-aud"],
  email: "owner@example.com",
  exp: Math.floor(Date.now() / 1000) + 3600,
}));
const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", kp.privateKey, new TextEncoder().encode(`${hdr}.${pay}`));
const jwt = `${hdr}.${pay}.${b64u(sig)}`;

globalThis.fetch = async (url) => {
  if (String(url).endsWith("/cdn-cgi/access/certs")) {
    return new Response(JSON.stringify({ keys: [{ ...pubJwk, kid: "test-k1" }] }), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    });
  }
  throw new Error(`unexpected fetch: ${url}`);
};

const { default: worker } = await import(workerUrl);
const env = {
  ACCESS_TEAM_DOMAIN: "https://team.cloudflareaccess.com",
  ACCESS_AUD: "test-aud",
  ALLOWED_EMAIL: "owner@example.com",
  CONFLUO_KV: {
    async get(key, opts) {
      if (key === "pack:snaps" && opts?.type === "arrayBuffer") return packAb;
      return null;
    },
  },
};

const req = (path) => new Request(`https://dash.example.com${path}`, {
  headers: { "Cf-Access-Jwt-Assertion": jwt },
});

// Exact match
let r = await worker.fetch(req("/api/snapshot?rng=7d&pf=all&client=t3"), env);
assert.equal(r.status, 200);
assert.equal((await r.json()).tag, "7d_all_t3");

r = await worker.fetch(req("/api/snapshot?rng=14d&pf=Grok%20Build&client=t3"), env);
assert.equal(r.status, 200);
assert.equal((await r.json()).tag, "14d_grok");

// Canonical pf=all alias only (same rng, same client, mod_pf === pf)
r = await worker.fetch(req("/api/snapshot?rng=7d&pf=Pi&client=native&mod=pi-mega&mod_pf=Pi"), env);
assert.equal(r.status, 200);
assert.equal((await r.json()).tag, "7d_nat_pi_mega");

// Missing slice on client=t3 -> 404 scope_unavailable (NO cross-client fallback to client=all)
r = await worker.fetch(req("/api/snapshot?rng=7d&pf=Pi&client=t3&mod=pi-mega&mod_pf=Pi"), env);
assert.equal(r.status, 404);
assert.equal((await r.json()).error, "scope_unavailable");

// Missing rng=1h -> 404 scope_unavailable (NO cross-range fallback to 7d)
r = await worker.fetch(req("/api/snapshot?rng=1h&pf=all&client=all"), env);
assert.equal(r.status, 404);
assert.equal((await r.json()).error, "scope_unavailable");

// Missing model slice -> 404 scope_unavailable (NO unfiltered fallback to snap:7d|all|all||)
r = await worker.fetch(req("/api/snapshot?rng=7d&pf=all&client=all&mod=absent-mod&mod_pf=Codex"), env);
assert.equal(r.status, 404);
assert.equal((await r.json()).error, "scope_unavailable");

// Cross-platform mod_pf mismatch -> 404 scope_unavailable (must not alias pf=Codex to pf=all for mod_pf=Pi)
r = await worker.fetch(req("/api/snapshot?rng=7d&pf=Codex&client=native&mod=pi-mega&mod_pf=Pi"), env);
assert.equal(r.status, 404);
assert.equal((await r.json()).error, "scope_unavailable");
"""
                proc = subprocess.run(
                    [node_bin, "--input-type=module", "-e", node_script, str(worker_path), str(pack_file)],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(proc.returncode, 0, f"worker.mjs check failed:\n{proc.stderr}\n{proc.stdout}")

    # ------------------------------------------------------------------
    # Category 2: Aggregator determinism, generation pinning, empty filter
    # preservation, turn metadata & turnsVer, DST & grid alignment
    # ------------------------------------------------------------------
    def test_aggregator_determinism_generation_pinning_empty_filter_turns_and_dst(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cl_root = root / "claude"
            cl_proj = cl_root / "projects" / "p-det"
            cl_proj.mkdir(parents=True)

            # Claude Code non-native timing with TWO distinct regimes (>=20 pts each so both 1h and 30d fit cleanly!):
            # 24 older calls (12d ago, slow: ~50 t/s, 3.0s TTFT) + 24 recent calls (within 1h, fast: ~110 t/s, 1.0s TTFT)
            cl_lines: list[str] = []
            cl_sid = "cl-det-001"
            for i in range(24):
                out_t = 80 + i * 70
                dur = round(3.0 + out_t / 50.0, 2)
                tu = now - 12 * 86400 + i * 120
                cl_lines.append(json.dumps({"type": "user", "sessionId": cl_sid, "timestamp": _iso(tu), "message": {"role": "user", "content": f"old {i}"}}))
                cl_lines.append(
                    json.dumps(
                        {
                            "type": "assistant",
                            "sessionId": cl_sid,
                            "timestamp": _iso(tu + dur),
                            "requestId": f"old_r_{i}",
                            "message": {
                                "id": f"old_m_{i}",
                                "role": "assistant",
                                "model": "claude-sonnet-4-6",
                                "usage": {"input_tokens": 800, "cache_read_input_tokens": 12000, "output_tokens": out_t},
                                "content": [{"type": "text", "text": "ok"}],
                            },
                        }
                    )
                )
            for i in range(24):
                out_t = 80 + i * 70
                dur = round(1.0 + out_t / 110.0, 2)
                tu = now - 3000 + i * 90
                cl_lines.append(json.dumps({"type": "user", "sessionId": cl_sid, "timestamp": _iso(tu), "message": {"role": "user", "content": f"new {i}"}}))
                cl_lines.append(
                    json.dumps(
                        {
                            "type": "assistant",
                            "sessionId": cl_sid,
                            "timestamp": _iso(tu + dur),
                            "requestId": f"new_r_{i}",
                            "message": {
                                "id": f"new_m_{i}",
                                "role": "assistant",
                                "model": "claude-sonnet-4-6",
                                "usage": {"input_tokens": 800, "cache_read_input_tokens": 15000, "output_tokens": out_t},
                                "content": [{"type": "text", "text": "ok"}],
                            },
                        }
                    )
                )
            (cl_proj / f"{cl_sid}.jsonl").write_text("\n".join(cl_lines) + "\n", encoding="utf-8")

            # Codex parent + nested child session for turns metadata & turnsVer checks
            cdx_root = root / "codex"
            cdx_dir = cdx_root / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            parent_sid = "aaaaaaaa-0000-0000-0000-000000000001"
            child_sid = "bbbbbbbb-0000-0000-0000-000000000002"
            (cdx_dir / f"rollout-p-{parent_sid}.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": parent_sid, "session_id": parent_sid, "thread_source": "user"}},
                        {"timestamp": _iso(now - 299), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {"timestamp": _iso(now - 290), "type": "token_usage_record", "payload": {"response_id": "rp_1", "usage": {"input_tokens": 10000, "cached_input_tokens": 8000, "output_tokens": 200, "reasoning_output_tokens": 20}}},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (cdx_dir / f"rollout-c-{child_sid}.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 260), "type": "session_meta", "payload": {"id": child_sid, "session_id": parent_sid, "thread_source": "guardian_review"}},
                        {"timestamp": _iso(now - 259), "type": "turn_context", "payload": {"model": "codex-auto-review", "effort": "low"}},
                        {"timestamp": _iso(now - 250), "type": "token_usage_record", "payload": {"response_id": "rc_1", "usage": {"input_tokens": 5000, "cached_input_tokens": 4000, "output_tokens": 100, "reasoning_output_tokens": 10}}},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=cl_root,
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()

            # 1. Determinism: 1h -> 30d vs 30d -> 1h with shared mod_fit_cache produces bit-for-bit identical 30d metrics
            cache_a: dict = {}
            snap_1h_a = build_live_snapshot(store, rng="1h", pf="Claude Code", now_ts=now, mod_fit_cache=cache_a)
            snap_30d_a = build_live_snapshot(store, rng="30d", pf="Claude Code", now_ts=now, mod_fit_cache=cache_a)

            cache_b: dict = {}
            snap_30d_b = build_live_snapshot(store, rng="30d", pf="Claude Code", now_ts=now, mod_fit_cache=cache_b)
            _snap_1h_b = build_live_snapshot(store, rng="1h", pf="Claude Code", now_ts=now, mod_fit_cache=cache_b)

            m_1h = next(m for m in snap_1h_a["models"] if m["pf"] == "Claude Code")
            m_30d_a = next(m for m in snap_30d_a["models"] if m["pf"] == "Claude Code")
            m_30d_b = next(m for m in snap_30d_b["models"] if m["pf"] == "Claude Code")
            self.assertEqual(m_1h["fitN"], 24)
            self.assertEqual(m_30d_a["fitN"], 48)
            self.assertNotEqual(m_1h["raw"], m_30d_a["raw"])  # confirms 1h and 30d fits genuinely differ
            self.assertEqual(m_30d_a["ttft"], m_30d_b["ttft"])
            self.assertEqual(m_30d_a["raw"], m_30d_b["raw"])
            self.assertEqual(m_30d_a["fitN"], m_30d_b["fitN"])
            self.assertEqual(m_30d_a["fitR"], m_30d_b["fitR"])
            self.assertEqual(snap_30d_a["kpi"], snap_30d_b["kpi"])

            # 2. Mid-read revision bump (1 -> 2): never caches stale rev 1 into rev 2 and stamps pinned revision
            store._annual_activity_cache.clear()
            rev_init = store.revision
            orig_get_summary = store.get_source_summary
            bump_calls = 0

            def _bump_once(*args, **kwargs):
                nonlocal bump_calls
                bump_calls += 1
                res = orig_get_summary(*args, **kwargs)
                if bump_calls == 1:
                    with store._mem_cache_lock:
                        store.revision = rev_init + 1
                return res

            with mock.patch.object(store, "get_source_summary", side_effect=_bump_once):
                snap_pin = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(bump_calls, 1)
            self.assertEqual(snap_pin["meta"]["revision"], rev_init)
            self.assertFalse(store._annual_activity_cache)

            # Continuous publication still permits a coherent pinned read without cache writes.
            store._annual_activity_cache.clear()
            rev_before_double = store.revision

            def _bump_every(*args, **kwargs):
                res = orig_get_summary(*args, **kwargs)
                with store._mem_cache_lock:
                    store.revision += 1
                return res

            with mock.patch.object(store, "get_source_summary", side_effect=_bump_every):
                snap = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(snap["meta"]["revision"], rev_before_double)
            self.assertEqual(store.revision, rev_before_double + 1)
            self.assertEqual(len(store._annual_activity_cache), 0)
            self.assertFalse(
                store.put_cached_annual_activity(("stale-k",), ([], [], False), expected_rev=rev_before_double)
            )
            self.assertNotIn(("stale-k",), store._annual_activity_cache)

            # 3. Empty explicit (mod, mod_pf) preserves meta.mod, meta.modPf, kpi.calls == 0, & available models
            snap_empty = build_live_snapshot(
                store,
                rng="7d",
                pf="all",
                client="all",
                mod="NoSuchModel-999",
                mod_pf="Claude Code",
                now_ts=now,
            )
            self.assertEqual(snap_empty["meta"]["mod"], "NoSuchModel-999")
            self.assertEqual(snap_empty["meta"]["modPf"], "Claude Code")
            self.assertEqual(snap_empty["kpi"]["calls"], 0)
            self.assertEqual(snap_empty["sessions"], [])
            self.assertGreaterEqual(len(snap_empty["models"]), 1)

            # 4. Turn dicts include ts/model/client; meta includes startTs/endTs; turnsVer changes on TTFT-only edit
            snap_full = build_live_snapshot(store, rng="7d", pf="Codex", now_ts=now, include_turns=True)
            self.assertIsInstance(snap_full["meta"]["startTs"], float)
            self.assertIsInstance(snap_full["meta"]["endTs"], float)
            self.assertLess(snap_full["meta"]["startTs"], snap_full["meta"]["endTs"])
            p_sess = next(s for s in snap_full["sessions"] if s["rawId"] == parent_sid)
            c_sess = p_sess["children"][0]
            self.assertEqual(c_sess["rawId"], child_sid)
            for field in ("ts", "model", "client"):
                self.assertIn(field, p_sess["turns"][0])
                self.assertIn(field, c_sess["turns"][0])
            all_turns_resp = get_session_all_turns(store, "Codex", parent_sid)
            for field in ("ts", "model", "client"):
                self.assertIn(field, all_turns_resp["turns"][0])
            p_ver_1 = p_sess["turnsVer"]
            c_ver_1 = c_sess["turnsVer"]
            self.assertTrue(isinstance(p_ver_1, str) and len(p_ver_1) == 12)
            self.assertTrue(isinstance(c_ver_1, str) and len(c_ver_1) == 12)

            # Mutate ONLY ttft_sec (same call count, same timestamps) -> both parent & child turnsVer must change
            con = sqlite3.connect(str(store.db_path))
            con.execute("UPDATE calls SET ttft_sec = 2.75, has_native_timing = 1 WHERE session_id IN (?, ?)", (parent_sid, child_sid))
            con.commit()
            con.close()
            snap_full_2 = build_live_snapshot(store, rng="7d", pf="Codex", now_ts=now, include_turns=False)
            p_sess_2 = next(s for s in snap_full_2["sessions"] if s["rawId"] == parent_sid)
            c_sess_2 = p_sess_2["children"][0]
            self.assertNotEqual(p_sess_2["turnsVer"], p_ver_1)
            self.assertNotEqual(c_sess_2["turnsVer"], c_ver_1)

            # 5. snapshot_cache_slot("1d", ...) aligns to 600s grid & DST 25-hour today generates >144 buckets
            base_600 = 1700000400.0  # exact multiple of 600
            self.assertEqual(base_600 % 600.0, 0.0)
            self.assertNotEqual(snapshot_cache_slot("1d", base_600 - 0.1), snapshot_cache_slot("1d", base_600))
            self.assertEqual(snapshot_cache_slot("1d", base_600), snapshot_cache_slot("1d", base_600 + 599.9))
            self.assertEqual(snapshot_cache_slot("1d", base_600) + 1, snapshot_cache_slot("1d", base_600 + 600.0))

            try:
                ny = ZoneInfo("America/New_York")
            except Exception:
                ny = None
            if ny is not None:
                dst_now_dt = datetime(2026, 11, 1, 23, 55, 0, tzinfo=ny)  # Fall-back 25-hour day in America/New_York
                dst_now_ts = dst_now_dt.timestamp()
                with (
                    mock.patch("agent_confluo.aggregator._local_dt", side_effect=lambda ts: datetime.fromtimestamp(ts, tz=ny)),
                    mock.patch("agent_confluo.aggregator._local_midnight", side_effect=lambda d: datetime(d.year, d.month, d.day, tzinfo=ny)),
                ):
                    s_ts, e_ts, starts, labels = _build_time_grid("today", dst_now_ts)
                    self.assertEqual(e_ts - s_ts, 25 * 3600.0)
                    self.assertEqual(len(starts), 150)
                    self.assertGreater(len(labels), 144)
                    snap_dst = build_live_snapshot(store, rng="today", now_ts=dst_now_ts)
                    self.assertEqual(len(snap_dst["series"]["labels"]), 150)
                    self.assertIn("150", snap_dst["series"]["unitNote"])

    # ------------------------------------------------------------------
    # Category 3a: Outer BEGIN IMMEDIATE atomicity, multi-instance DB
    # generation (including concurrent upsert returning False), and
    # restart aux metadata reconciliation via persisted _META_AUX_SIG
    # ------------------------------------------------------------------
    def test_storage_atomicity_multi_instance_db_generation_and_restart_aux_reconciliation(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            cdx_dir = cdx_root / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            cache_dir = root / "cache"

            def _write_cdx_rollout(fname: str, sid: str, call_ids: list[str], *, base_offset: float) -> Path:
                recs = [
                    {"timestamp": _iso(now - base_offset), "type": "session_meta", "payload": {"id": sid}},
                    {"timestamp": _iso(now - base_offset + 1), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                ]
                for i, cid in enumerate(call_ids):
                    recs.append(
                        {
                            "timestamp": _iso(now - base_offset + 5 + i * 10),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": cid,
                                "usage": {"input_tokens": 8000, "cached_input_tokens": 6000, "output_tokens": 120 + i * 10, "reasoning_output_tokens": 15},
                            },
                        }
                    )
                p = cdx_dir / fname
                p.write_text("\n".join(json.dumps(x) for x in recs) + "\n", encoding="utf-8")
                return p

            sid1 = "cccccccc-0000-0000-0000-000000000001"
            sid2 = "cccccccc-0000-0000-0000-000000000002"
            sid3 = "cccccccc-0000-0000-0000-000000000003"
            f1 = _write_cdx_rollout(f"rollout-1-{sid1}.jsonl", sid1, ["c1_1"], base_offset=500)

            t3_db = root / "t3" / "statev2.sqlite"
            store_a = TelemetryStore(
                cache_dir=cache_dir,
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[t3_db],
            )
            store_b = TelemetryStore(
                cache_dir=cache_dir,
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[t3_db],
            )
            store_a.sync()
            store_b.sync()

            # 1. Outer BEGIN IMMEDIATE isolates external readers after per-file SAVEPOINT release
            _write_cdx_rollout(f"rollout-2-{sid2}.jsonl", sid2, ["c2_1"], base_offset=400)
            _write_cdx_rollout(f"rollout-3-{sid3}.jsonl", sid3, ["c3_1"], base_offset=300)
            orig_upsert = store_a._upsert_file_result
            mid_sync_reader_counts: list[int] = []
            upsert_calls = 0

            def _spying_upsert(con: sqlite3.Connection, res):
                nonlocal upsert_calls
                upsert_calls += 1
                if upsert_calls == 2:
                    # Runs strictly AFTER file #1's SAVEPOINT sp_file was released!
                    ro = sqlite3.connect(f"file:{store_a.db_path}?mode=ro", uri=True)
                    try:
                        mid_sync_reader_counts.append(int(ro.execute("SELECT COUNT(*) FROM calls").fetchone()[0]))
                    finally:
                        ro.close()
                return orig_upsert(con, res)

            with mock.patch.object(store_a, "_upsert_file_result", side_effect=_spying_upsert):
                res_atomic = store_a.sync()
            self.assertEqual(upsert_calls, 2)
            self.assertEqual(mid_sync_reader_counts, [1])  # External reader NEVER saw partial mid-sync row!
            self.assertEqual(res_atomic["totalCalls"], 3)

            # 2. Multi-instance DB generation detection (warm no-op path + concurrent upsert returning False)
            store_b.sync()
            rev_a_before = store_a.revision
            store_a.get_source_summary()
            store_a.put_cached_annual_activity(("multi-sentinel-1",), ([], [], False))

            # Instance B commits a new call -> instance A detects db_generation advance on next sync
            _write_cdx_rollout(f"rollout-1-{sid1}.jsonl", sid1, ["c1_1", "c1_2"], base_offset=500)
            st1 = f1.stat()
            os.utime(f1, ns=(st1.st_atime_ns, st1.st_mtime_ns + 2_000_000_000))
            store_b.sync()

            res_a_after_b = store_a.sync()
            self.assertGreater(store_a.revision, rev_a_before)
            self.assertIsNone(store_a.get_cached_annual_activity(("multi-sentinel-1",)))
            self.assertIsNone(store_a._source_summary_cache)
            self.assertEqual(res_a_after_b["totalCalls"], 4)
            _, srcs_a = store_a.get_source_summary()
            self.assertEqual(next(s for s in srcs_a if s["id"] == "Codex")["callCount"], 4)

            # Concurrent race where B commits identical file rows while A is mid-parse -> A's _upsert_file_result returns False
            rev_a_race = store_a.revision
            store_a.get_source_summary()
            store_a.put_cached_annual_activity(("multi-sentinel-race",), ([], [], False))
            _write_cdx_rollout(f"rollout-1-{sid1}.jsonl", sid1, ["c1_1", "c1_2", "c1_3"], base_offset=500)
            st2 = f1.stat()
            os.utime(f1, ns=(st2.st_atime_ns, st2.st_mtime_ns + 4_000_000_000))

            orig_parse_cdx = __import__("agent_confluo.cache", fromlist=["parse_codex_file"]).parse_codex_file
            upsert_return_vals: list[bool] = []
            b_synced_during_race = False

            def _racing_parse(*args, **kwargs):
                nonlocal b_synced_during_race
                out = orig_parse_cdx(*args, **kwargs)
                if not b_synced_during_race:
                    b_synced_during_race = True
                    store_b.sync()  # B commits the exact same call rows BEFORE A enters write tx!
                return out

            def _recording_upsert(con: sqlite3.Connection, res):
                changed = orig_upsert(con, res)
                upsert_return_vals.append(changed)
                return changed

            with (
                mock.patch("agent_confluo.cache.parse_codex_file", side_effect=_racing_parse),
                mock.patch.object(store_a, "_upsert_file_result", side_effect=_recording_upsert),
            ):
                res_a_race = store_a.sync()

            self.assertTrue(b_synced_during_race)
            self.assertEqual(upsert_return_vals, [False])  # Confirmed _upsert_file_result returned False!
            self.assertGreater(store_a.revision, rev_a_race)
            self.assertIsNone(store_a.get_cached_annual_activity(("multi-sentinel-race",)))
            self.assertIsNone(store_a._source_summary_cache)
            self.assertEqual(res_a_race["totalCalls"], 5)
            _, srcs_a2 = store_a.get_source_summary()
            self.assertEqual(next(s for s in srcs_a2 if s["id"] == "Codex")["callCount"], 5)

            # 3. Persisted _META_AUX_SIG reconciles T3/title/parent updates on first sync after restart
            #    WITHOUT modifying any main Codex JSONL log files!
            store_a.close()
            store_b.close()

            (cdx_root / "session_index.jsonl").write_text(
                json.dumps({"id": sid1, "thread_name": "Restart Reconciled Parent"}) + "\n",
                encoding="utf-8",
            )
            state_db = cdx_root / "state_5.sqlite"
            scon = sqlite3.connect(str(state_db))
            scon.execute("CREATE TABLE thread_spawn_edges (parent_thread_id TEXT, child_thread_id TEXT)")
            scon.execute("INSERT INTO thread_spawn_edges VALUES (?, ?)", (sid1, sid2))
            scon.commit()
            scon.close()

            t3_db.parent.mkdir(parents=True, exist_ok=True)
            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE threads (id TEXT, session_id TEXT, title TEXT)")
            tcon.execute("INSERT INTO threads VALUES (?, ?, ?)", ("t3-restart-1", sid1, "T3 Parent"))
            tcon.commit()
            tcon.close()

            # Fresh TelemetryStore simulates process restart with persisted SQLite cache
            store_restarted = TelemetryStore(
                cache_dir=cache_dir,
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[t3_db],
            )
            res_restart = store_restarted.sync()
            self.assertEqual(res_restart["parsedFiles"], 0)  # Main JSONL logs were untouched
            snap_restart = build_live_snapshot(store_restarted, rng="7d", pf="Codex", now_ts=now)
            p_after = next(s for s in snap_restart["sessions"] if s["rawId"] == sid1)
            self.assertEqual(p_after["title"], "Restart Reconciled Parent")
            self.assertEqual(p_after["client"], "t3")
            self.assertEqual([c["rawId"] for c in p_after["children"]], [sid2])
            snap_restart_t3 = build_live_snapshot(store_restarted, rng="7d", pf="Codex", client="t3", now_ts=now)
            p_after_t3 = next(s for s in snap_restart_t3["sessions"] if s["rawId"] == sid1)
            self.assertEqual([c["rawId"] for c in p_after_t3["children"]], [sid2])
            rcon = sqlite3.connect(str(store_restarted.db_path))
            try:
                child_client = rcon.execute(
                    "SELECT client FROM sessions WHERE platform = 'Codex' AND session_id = ?",
                    (sid2,),
                ).fetchone()
                self.assertEqual(child_client, ("t3",))
            finally:
                rcon.close()

    # ------------------------------------------------------------------
    # Category 3b: Pi & Claude OTLP sidecar hardening (partial trailing
    # line, same-length overwrite, truncation, and deletion)
    # ------------------------------------------------------------------
    def test_sidecar_hardening_overwrite_truncation_deletion_and_partial_trailing_line(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            t_pi = now - 300.0
            t_cl = now - 240.0

            # Pi session with 2 calls without inline timing
            pi_root = root / "pi"
            pi_sess = pi_root / "sessions" / "proj-sc"
            pi_sess.mkdir(parents=True)
            (pi_sess / "pi-hard.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": "pi-hard-1", "cwd": "/tmp/proj-sc"}),
                        json.dumps({"type": "message", "id": "pm1", "timestamp": _iso(t_pi), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 300, "cacheRead": 4000, "output": 200, "cost": {"total": 0.01}}}}),
                        json.dumps({"type": "message", "id": "pm2", "timestamp": _iso(t_pi + 25), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 300, "cacheRead": 4000, "output": 250, "cost": {"total": 0.01}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # Claude Code session with 2 assistant calls without user prompt timestamps
            cl_root = root / "claude"
            cl_proj = cl_root / "projects" / "proj-otel"
            cl_proj.mkdir(parents=True)
            (cl_proj / "cl-hard-1.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "assistant", "sessionId": "cl-hard-1", "requestId": "req_h1", "timestamp": _iso(t_cl), "message": {"id": "mh1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 400, "cache_read_input_tokens": 6000, "output_tokens": 200}, "content": [{"type": "text", "text": "a"}]}}),
                        json.dumps({"type": "assistant", "sessionId": "cl-hard-1", "requestId": "req_h2", "timestamp": _iso(t_cl + 20), "message": {"id": "mh2", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 400, "cache_read_input_tokens": 6000, "output_tokens": 300}, "content": [{"type": "text", "text": "b"}]}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=cl_root,
                pi_root=pi_root,
                t3_db_paths=[],
            )
            store.sync()

            def _pi_turns() -> list[dict]:
                snap = build_live_snapshot(store, rng="1h", pf="Pi", now_ts=now, include_turns=True)
                return snap["sessions"][0]["turns"]

            def _cl_turns() -> list[dict]:
                snap = build_live_snapshot(store, rng="1h", pf="Claude Code", now_ts=now, include_turns=True)
                return snap["sessions"][0]["turns"]

            # --- Part A: Pi sidecar ---
            pi_sc = pi_root / "confluo-timing.jsonl"
            pi_l1 = json.dumps({"ts": t_pi, "sessionId": "pi-hard-1", "entryId": "pm1", "model": "claude-sonnet-4-6", "outputTokens": 200, "ttftMs": 1100, "streamMs": 2000, "durationMs": 3100}) + "\n"
            pi_l2_full = json.dumps({"ts": t_pi + 25, "sessionId": "pi-hard-1", "entryId": "pm2", "model": "claude-sonnet-4-6", "outputTokens": 250, "ttftMs": 2200, "streamMs": 2500, "durationMs": 4700}) + "\n"
            pi_l2_head = pi_l2_full[: len(pi_l2_full) // 2]
            pi_l2_tail = pi_l2_full[len(pi_l2_full) // 2 :]

            # 1) Partial trailing JSON line: offset pinned strictly before incomplete line
            pi_sc.write_bytes((pi_l1 + pi_l2_head).encode("utf-8"))
            store.sync()
            t_p1 = _pi_turns()
            self.assertAlmostEqual(t_p1[0]["ttft"], 1.1, places=2)
            self.assertEqual(t_p1[1]["ttft"], "-")
            self.assertEqual(store._pi_sc_offsets.get(str(pi_sc)), len(pi_l1.encode("utf-8")))

            # Completing trailing line picks up pm2 cleanly on next sync
            with pi_sc.open("ab") as fh:
                fh.write(pi_l2_tail.encode("utf-8"))
            st_pi = pi_sc.stat()
            os.utime(pi_sc, ns=(st_pi.st_atime_ns, st_pi.st_mtime_ns + 2_000_000_000))
            store.sync()
            t_p2 = _pi_turns()
            self.assertAlmostEqual(t_p2[1]["ttft"], 2.2, places=2)
            self.assertEqual(store._pi_sc_offsets.get(str(pi_sc)), pi_sc.stat().st_size)

            # 2) Same-length, same-mtime overwrite detected via SHA-256 content hash
            st_before_ow = pi_sc.stat()
            pi_l1_ow = pi_l1.replace('"ttftMs": 1100', '"ttftMs": 1900').replace('"durationMs": 3100', '"durationMs": 3900')
            ow_bytes = (pi_l1_ow + pi_l2_full).encode("utf-8")
            self.assertEqual(len(ow_bytes), st_before_ow.st_size)
            pi_sc.write_bytes(ow_bytes)
            os.utime(pi_sc, ns=(st_before_ow.st_atime_ns, st_before_ow.st_mtime_ns))
            store.sync()
            self.assertAlmostEqual(_pi_turns()[0]["ttft"], 1.9, places=2)

            # 3) Truncation clears stale timings
            pi_sc.write_bytes(b"")
            store.sync()
            t_p_trunc = _pi_turns()
            self.assertEqual(t_p_trunc[0]["ttft"], "-")
            self.assertEqual(t_p_trunc[1]["ttft"], "-")

            # 4) Deletion clears stale timings
            pi_sc.write_bytes(ow_bytes)
            store.sync()
            self.assertAlmostEqual(_pi_turns()[0]["ttft"], 1.9, places=2)
            pi_sc.unlink()
            store.sync()
            t_p_del = _pi_turns()
            self.assertEqual(t_p_del[0]["ttft"], "-")
            self.assertEqual(t_p_del[1]["ttft"], "-")

            # --- Part B: Claude OTLP sidecar ---
            cl_sc = store.claude_otel_path
            cl_l1 = json.dumps({"ts": t_cl, "session_id": "cl-hard-1", "request_id": "req_h1", "model": "claude-sonnet-4-6", "duration_ms": 2500.0, "output_tokens": 200}) + "\n"
            cl_l2_full = json.dumps({"ts": t_cl + 20, "session_id": "cl-hard-1", "request_id": "req_h2", "model": "claude-sonnet-4-6", "duration_ms": 4000.0, "output_tokens": 300}) + "\n"
            cl_l2_head = cl_l2_full[: len(cl_l2_full) // 2]
            cl_l2_tail = cl_l2_full[len(cl_l2_full) // 2 :]

            # 1) Partial trailing JSON line: offset pinned before incomplete line, picked up when completed
            cl_sc.write_bytes((cl_l1 + cl_l2_head).encode("utf-8"))
            store.sync()
            t_c1 = _cl_turns()
            self.assertAlmostEqual(t_c1[0]["durSec"], 2.5, places=2)
            self.assertIsNone(t_c1[1].get("durSec"))
            self.assertEqual(store._claude_otel_offset, len(cl_l1.encode("utf-8")))

            with cl_sc.open("ab") as fh:
                fh.write(cl_l2_tail.encode("utf-8"))
            st_cl = cl_sc.stat()
            os.utime(cl_sc, ns=(st_cl.st_atime_ns, st_cl.st_mtime_ns + 2_000_000_000))
            store.sync()
            self.assertAlmostEqual(_cl_turns()[1]["durSec"], 4.0, places=2)
            self.assertEqual(store._claude_otel_offset, cl_sc.stat().st_size)

            # 2) Same-length, same-mtime overwrite
            st_cl_ow = cl_sc.stat()
            cl_l1_ow = cl_l1.replace('"duration_ms": 2500.0', '"duration_ms": 3500.0')
            cl_ow_bytes = (cl_l1_ow + cl_l2_full).encode("utf-8")
            self.assertEqual(len(cl_ow_bytes), st_cl_ow.st_size)
            cl_sc.write_bytes(cl_ow_bytes)
            os.utime(cl_sc, ns=(st_cl_ow.st_atime_ns, st_cl_ow.st_mtime_ns))
            store.sync()
            self.assertAlmostEqual(_cl_turns()[0]["durSec"], 3.5, places=2)

            # 3) Truncation & deletion clear stale timings
            cl_sc.write_bytes(b"")
            store.sync()
            t_c_trunc = _cl_turns()
            self.assertIsNone(t_c_trunc[0].get("durSec"))
            self.assertIsNone(t_c_trunc[1].get("durSec"))

            cl_sc.write_bytes(cl_ow_bytes)
            store.sync()
            self.assertAlmostEqual(_cl_turns()[0]["durSec"], 3.5, places=2)
            cl_sc.unlink()
            store.sync()
            t_c_del = _cl_turns()
            self.assertIsNone(t_c_del[0].get("durSec"))
            self.assertIsNone(t_c_del[1].get("durSec"))

    # ------------------------------------------------------------------
    # Category 4: HTTP/1.1 framing, warm-up race, live htmlEtag, &
    # Windows service safety (mocked cross-platform)
    # ------------------------------------------------------------------
    def test_http11_framing_warmup_race_live_html_etag_and_windows_service(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_root = root / "codex"
            cdx_dir = cdx_root / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            (cdx_dir / "rollout-http4.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 120), "type": "session_meta", "payload": {"id": "http4-s1"}},
                        {"timestamp": _iso(now - 119), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {"timestamp": _iso(now - 100), "type": "token_usage_record", "payload": {"response_id": "h4_r1", "usage": {"input_tokens": 8000, "cached_input_tokens": 6000, "output_tokens": 120, "reasoning_output_tokens": 10}}},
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

            tmp_html = root / "index.html"
            tmp_html.write_text("<!doctype html><html><body>v1</body></html>", encoding="utf-8")

            with mock.patch("agent_confluo.server.WEB_INDEX_PATH", tmp_html):
                srv, ctx = create_server(host="127.0.0.1", port=0, store=store, demo=False)
                port = srv.server_address[1]
                th = threading.Thread(target=srv.serve_forever, daemon=True)
                th.start()
                try:
                    def _raw_exchange(payload: bytes, *, half_close: bool = False) -> tuple[str, dict[str, str], str]:
                        with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
                            sock.settimeout(3.0)
                            sock.sendall(payload)
                            if half_close:
                                sock.shutdown(socket.SHUT_WR)
                            chunks: list[bytes] = []
                            while True:
                                data = sock.recv(4096)
                                if not data:
                                    break
                                chunks.append(data)
                        raw_txt = b"".join(chunks).decode("utf-8", errors="replace")
                        head, _, body = raw_txt.partition("\r\n\r\n")
                        lines = head.split("\r\n")
                        hdrs: dict[str, str] = {}
                        for ln in lines[1:]:
                            if ":" in ln:
                                k, v = ln.split(":", 1)
                                hdrs[k.strip().lower()] = v.strip().lower()
                        return lines[0], hdrs, body

                    # 1a. GET with Content-Length: 4 -> 400 + Connection: close
                    st_line, hdrs, body = _raw_exchange(
                        f"GET /api/health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 4\r\n\r\nabcd".encode("ascii")
                    )
                    self.assertTrue(st_line.startswith("HTTP/1.1 400"), st_line)
                    self.assertEqual(hdrs.get("connection"), "close")
                    self.assertIn("request_body_not_allowed", body)

                    # 1b. Transfer-Encoding: chunked -> 501 + Connection: close
                    st_line, hdrs, body = _raw_exchange(
                        f"POST /api/refresh HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Confluo-Request: 1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n".encode("ascii")
                    )
                    self.assertTrue(st_line.startswith("HTTP/1.1 501"), st_line)
                    self.assertEqual(hdrs.get("connection"), "close")
                    self.assertIn("transfer_encoding_not_supported", body)

                    # 1c. Truncated POST body -> 400 + Connection: close
                    st_line, hdrs, body = _raw_exchange(
                        f'POST /api/refresh HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Confluo-Request: 1\r\nContent-Length: 24\r\n\r\n{{"short":1}}'.encode("ascii"),
                        half_close=True,
                    )
                    self.assertTrue(st_line.startswith("HTTP/1.1 400"), st_line)
                    self.assertEqual(hdrs.get("connection"), "close")
                    self.assertIn("incomplete_request_body", body)

                    # 2. Live htmlEtag updates in /api/version when HTML file changes on disk
                    def _get_version() -> dict:
                        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
                        try:
                            conn.request("GET", "/api/version", headers={"Host": f"127.0.0.1:{port}"})
                            resp = conn.getresponse()
                            self.assertEqual(resp.status, 200)
                            return json.loads(resp.read().decode("utf-8"))
                        finally:
                            conn.close()

                    etag1 = _get_version()["htmlEtag"]
                    self.assertTrue(etag1.startswith('"'))
                    tmp_html.write_text("<!doctype html><html><body>v2-rebuilt-ui</body></html>", encoding="utf-8")
                    st_h = tmp_html.stat()
                    os.utime(tmp_html, ns=(st_h.st_atime_ns, st_h.st_mtime_ns + 2_000_000_000))
                    etag2 = _get_version()["htmlEtag"]
                    self.assertTrue(etag2.startswith('"'))
                    self.assertNotEqual(etag1, etag2)

                    # 3. Warm-up race: enqueuing new work during final range never strands _warm_pending
                    warmed_ranges: list[str] = []
                    orig_get_entry = ctx.get_snapshot_entry
                    requeued = False

                    def _spy_get_entry(*args, **kwargs):
                        nonlocal requeued
                        r_arg = kwargs.get("rng", "")
                        warmed_ranges.append(r_arg)
                        out = orig_get_entry(*args, **kwargs)
                        if not requeued and r_arg == "1h":
                            requeued = True
                            ctx.warm_primary_ranges_async(ranges=("7d",))
                        return out

                    with mock.patch.object(ctx, "get_snapshot_entry", side_effect=_spy_get_entry):
                        ctx.warm_primary_ranges_async(ranges=("1h",))
                        if ctx._warm_thread is not None:
                            ctx._warm_thread.join(timeout=3.0)
                    self.assertIn("1h", warmed_ranges)
                    self.assertIn("7d", warmed_ranges)
                    self.assertIsNone(ctx._warm_pending)
                    self.assertFalse(ctx._warm_running)
                finally:
                    srv.shutdown()
                    srv.server_close()

            # 4. Windows service.py unit tests (mocked cross-platform)
            self.assertFalse(
                _is_confluo_server_cmdline(r'"C:\Program Files\VS Code\Code.exe" "C:\Users\dev\agent-confluo\README.md"')
            )
            self.assertFalse(_is_confluo_server_cmdline(r"notepad.exe C:\work\agent-confluo\README.md"))
            self.assertFalse(_is_confluo_server_cmdline(r"python.exe -m agent_confluo service status"))
            self.assertTrue(
                _is_confluo_server_cmdline(r'"C:\Python312\pythonw.exe" -m agent_confluo --host 127.0.0.1 --port 7890')
            )
            self.assertTrue(
                _is_confluo_server_cmdline(
                    r'"C:\Python312\pythonw.exe" -m agent_confluo --host 127.0.0.1 --port 7890 --no-open',
                    require_managed=True,
                )
            )
            self.assertFalse(
                _is_confluo_server_cmdline(
                    r'"C:\Python312\python.exe" -m agent_confluo --host 127.0.0.1 --port 7890',
                    require_managed=True,
                )
            )

            # _wait_port_released returning False -> Windows restart_service() aborts non-zero (no fallback spawn!)
            vbs_path = root / "agent-confluo.vbs"
            vbs_path.write_text(
                render_windows_vbs(
                    [r"C:\Python312\pythonw.exe", "-m", "agent_confluo", "--host", "127.0.0.1", "--port", "7890", "--no-open"],
                    working_dir=r"C:\work",
                ),
                encoding="utf-8",
            )
            err_buf = io.StringIO()
            with (
                mock.patch.object(service_mod.sys, "platform", "win32"),
                mock.patch.object(service_mod, "windows_startup_path", return_value=vbs_path),
                mock.patch.object(service_mod, "_stop_windows_managed_service", return_value=(True, 4321)),
                mock.patch.object(service_mod, "_wait_port_released", return_value=False),
                mock.patch.object(service_mod.subprocess, "Popen", side_effect=AssertionError("must not spawn fallback")),
                contextlib.redirect_stderr(err_buf),
            ):
                rc = restart_service()
            self.assertNotEqual(rc, 0)
            self.assertIn("still occupied", err_buf.getvalue())

            # _find_windows_listening_pid("::1", 7890) uses -p TCPv6 and matches exact [::1]:7890
            fake_netstat = mock.Mock(
                returncode=0,
                stdout=(
                    "Active Connections\r\n\r\n"
                    "  Proto  Local Address          Foreign Address        State           PID\r\n"
                    "  TCP    [::]:7890              [::]:0                 LISTENING       1111\r\n"
                    "  TCP    [::1]:7890             [::]:0                 LISTENING       5678\r\n"
                ),
            )
            with mock.patch.object(service_mod.subprocess, "run", return_value=fake_netstat) as m_run:
                found_pid = _find_windows_listening_pid("::1", 7890)
            self.assertEqual(found_pid, 5678)
            cmd_arg = m_run.call_args[0][0]
            self.assertEqual(cmd_arg, ["netstat", "-ano", "-p", "TCPv6"])

            # P1-12: creation-time mismatch rejects termination AND blocks endpoint fallback on same PID
            win_home = root / "win_home"
            service_mod.write_server_pid_file(
                host="127.0.0.1",
                port=7890,
                pid=9001,
                managed=True,
                home_dir=win_home,
                started_at=1000.0,
            )
            with (
                mock.patch.object(service_mod, "read_installed_service_endpoint", return_value=("127.0.0.1", 7890)),
                mock.patch.object(service_mod, "_find_windows_listening_pid", return_value=9001),
                mock.patch.object(service_mod, "_is_windows_confluo_process", return_value=True),
                mock.patch.object(service_mod, "_query_windows_process_info", return_value=("pythonw.exe -m agent_confluo --host 127.0.0.1 --port 7890 --no-open", 1500.0)),
                mock.patch.object(service_mod, "_probe_health", return_value=True),
                mock.patch.object(service_mod, "_terminate_windows_pid", side_effect=AssertionError("must not terminate mismatched PID")),
            ):
                stopped_m, pid_m = service_mod._stop_windows_managed_service(
                    host="127.0.0.1",
                    port=7890,
                    home_dir=win_home,
                    allow_endpoint_fallback=True,
                )
            self.assertFalse(stopped_m)
            self.assertEqual(pid_m, 9001)
            self.assertIsNotNone(service_mod.read_server_pid_file(host="127.0.0.1", port=7890, home_dir=win_home, managed_only=True))

            # P1-13: non-wrapper launch rejects pid_file_match alone without direct/child ownership
            service_mod.write_server_pid_file(
                host="127.0.0.1",
                port=7890,
                pid=9099,
                managed=True,
                home_dir=win_home,
                started_at=time.time(),
            )
            fake_proc = mock.Mock(pid=9050)
            fake_proc.poll.return_value = None
            with (
                mock.patch.object(service_mod, "_wait_health", return_value=True),
                mock.patch.object(service_mod, "_find_windows_listening_pid", return_value=9099),
                mock.patch.object(service_mod, "_is_windows_confluo_process", return_value=True),
                mock.patch.object(service_mod, "_is_windows_child_process", return_value=False),
            ):
                ok_v, lpid_v, _detail_v = service_mod._verify_windows_launched_service(
                    host="127.0.0.1",
                    port=7890,
                    proc=fake_proc,
                    is_wrapper=False,
                    old_pid=9001,
                    prev_pid_info=None,
                    launch_ts=time.time() - 1.0,
                    home_dir=win_home,
                )
            self.assertFalse(ok_v)
            self.assertEqual(lpid_v, 9099)

            # P2-03: missing VBS + managed python.exe still listening fails stop & uninstall cleanly
            missing_vbs = root / "does-not-exist.vbs"
            err_u = io.StringIO()
            with (
                mock.patch.object(service_mod.sys, "platform", "win32"),
                mock.patch.object(service_mod, "windows_startup_path", return_value=missing_vbs),
                mock.patch.object(service_mod, "_pid_state_dir", return_value=win_home / ".config" / "agent-confluo"),
                mock.patch.object(service_mod, "_find_windows_listening_pid", return_value=9099),
                mock.patch.object(service_mod, "_is_windows_confluo_process", return_value=False),
                mock.patch.object(service_mod, "_matches_installed_windows_vbs_fallback", return_value=False),
                mock.patch.object(service_mod, "_terminate_windows_pid", side_effect=AssertionError("must not kill unverified")),
                contextlib.redirect_stderr(err_u),
            ):
                rc_u = service_mod.uninstall_service()
            self.assertNotEqual(rc_u, 0)
            self.assertIn("9099", err_u.getvalue())
            self.assertIsNotNone(service_mod.read_server_pid_file(host="127.0.0.1", port=7890, home_dir=win_home, managed_only=True))

    # ------------------------------------------------------------------
    # Category 5: Frontend inline <script> syntax + real state-machine
    # invariants via Node.js (skipped gracefully if node is absent)
    # ------------------------------------------------------------------
    def test_frontend_inline_script_syntax_and_state_machine_invariants(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available in PATH")

        html_path = Path(__file__).resolve().parent.parent / "agent_confluo" / "web" / "index.html"
        html_text = html_path.read_text(encoding="utf-8")
        scripts = re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html_text, re.S | re.I)
        self.assertGreaterEqual(len(scripts), 1)
        main_js = max(scripts, key=len)

        with tempfile.TemporaryDirectory() as td:
            js_file = Path(td) / "inline_app.js"
            js_file.write_text(main_js, encoding="utf-8")

            # 1. Full inline <script> must pass `node --check`
            chk = subprocess.run([node_bin, "--check", str(js_file)], capture_output=True, text=True, timeout=10)
            self.assertEqual(chk.returncode, 0, f"node --check failed:\n{chk.stderr}")

            # 2. Execute real state-machine functions from index.html in an isolated Node vm harness
            harness_js = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

let src = fs.readFileSync(process.argv[1], "utf8");
const bootIdx = src.lastIndexOf("\ninitDelegatedTips();");
assert.ok(bootIdx > 0, "Expected boot section marker in inline script");
src = src.slice(0, bootIdx) + "\n";

const storage = new Map();
const noop = () => {};
const makeEl = () => ({
  style: { setProperty: noop },
  classList: { add: noop, remove: noop, toggle: noop, contains: () => false },
  dataset: {},
  setAttribute: noop,
  removeAttribute: noop,
  addEventListener: noop,
  querySelector: () => null,
  querySelectorAll: () => [],
  innerHTML: "",
  textContent: "",
});

let renderCalls = 0;
let mockFetchImpl = async () => { throw new Error("fetch not mocked"); };

const sandbox = {
  console,
  Math,
  Date,
  JSON,
  Map,
  Set,
  Promise,
  Array,
  Object,
  Number,
  String,
  Boolean,
  RegExp,
  Error,
  URLSearchParams,
  AbortController,
  encodeURIComponent,
  decodeURIComponent,
  setTimeout: () => 0,
  clearTimeout: noop,
  setInterval: () => 0,
  clearInterval: noop,
  requestAnimationFrame: noop,
  fetch: (...args) => mockFetchImpl(...args),
  localStorage: {
    getItem: (k) => (storage.has(k) ? storage.get(k) : null),
    setItem: (k, v) => storage.set(k, String(v)),
    removeItem: (k) => storage.delete(k),
  },
  document: {
    visibilityState: "visible",
    documentElement: makeEl(),
    body: makeEl(),
    getElementById: () => null,
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: noop,
    createElement: () => makeEl(),
  },
  window: {
    location: { protocol: "http:", hostname: "127.0.0.1", origin: "http://127.0.0.1:7890", replace: noop },
    addEventListener: noop,
    innerWidth: 1440,
    matchMedia: () => ({ matches: false, addEventListener: noop }),
  },
  navigator: {},
};
sandbox.globalThis = sandbox;
const ctx = vm.createContext(sandbox);
vm.runInContext(src, ctx, { filename: "index.html" });

// Stub heavy DOM/async side-effect functions inside the same vm realm
vm.runInContext(`
  render = () => { globalThis.__renderCalls = (globalThis.__renderCalls || 0) + 1; };
  renderLiveBadge = () => {};
  _reconcileFullTurnsCache = () => {};
  _scheduleBootSnapPersist = () => {};
  loadCachedUpdateInfo = async () => {};
  scheduleLocalRangePrefetch = () => {};
  _didInitUpdateCheck = true;
  _didAutoQuotaCheck = true;
`, ctx);

// Invariant 1: _normRev(0) === '0' (and null/undefined/'' -> null)
vm.runInContext(`
  if (_normRev(0) !== '0') throw new Error('_normRev(0) was ' + String(_normRev(0)));
  if (_normRev(null) !== null) throw new Error('_normRev(null) must be null');
  if (_normRev(undefined) !== null) throw new Error('_normRev(undefined) must be null');
  if (_normRev('') !== null) throw new Error('_normRev("") must be null');
  if (_normRev(12) !== '12') throw new Error('_normRev(12) must be "12"');
`, ctx);

// Invariant 2: _abortInFlightSnapshot clears _snapInFlightKind even when _snapAbortCtrl is null
vm.runInContext(`
  _snapAbortCtrl = null;
  _snapInFlightKind = 'user';
  _snapInFlightSeq = 9;
  _abortInFlightSnapshot();
  if (_snapInFlightKind !== null) throw new Error('_snapInFlightKind not cleared when _snapAbortCtrl is null');
  if (_snapInFlightSeq !== 0) throw new Error('_snapInFlightSeq not reset');
`, ctx);

// Invariant 3: _applySnapshotData with _fromCache: true does NOT clear ST.authExpired (while live network apply DOES)
vm.runInContext(`
  ST.authExpired = true;
  ST.connectionError = true;
  _applySnapshotData({
    meta: { mode: 'live', rng: '7d', pf: 'all', client: 'all', revision: 5, quotaRev: 1 },
    kpi: { calls: 1 },
    sources: [],
    sessions: [],
  }, { _fromCache: true, skipLocalPrefetch: true, skipBundlePrefetch: true });
  if (ST.authExpired !== true) throw new Error('_fromCache must NOT clear ST.authExpired');

  _applySnapshotData({
    meta: { mode: 'live', rng: '7d', pf: 'all', client: 'all', revision: 5, quotaRev: 1 },
    kpi: { calls: 1 },
    sources: [],
    sessions: [],
  }, { skipLocalPrefetch: true, skipBundlePrefetch: true });
  if (ST.authExpired !== false) throw new Error('live network _applySnapshotData must clear ST.authExpired');
`, ctx);

// Invariant 4: isSameAsRendered rejects mismatched ETag even when rev/quotaRev/slot/rng all match
(async () => {
  const oldSnap = {
    meta: { mode: "live", rng: "7d", pf: "all", client: "all", revision: 5, quotaRev: 1 },
    kpi: { calls: 1 },
    sources: [],
    sessions: [],
  };
  const newSnap = {
    meta: { mode: "live", rng: "7d", pf: "all", client: "all", revision: 5, quotaRev: 1 },
    kpi: { calls: 2 },
    sources: [],
    sessions: [],
  };
  sandbox.__oldSnap = oldSnap;
  sandbox.__newSnap = newSnap;
  vm.runInContext(`
    ST.rng = '7d'; ST.pf = 'all'; ST.client = 'all'; ST.mod = null; ST.modPf = null;
    ST.isCloud = false; ST.serverMode = 'live';
    ST.appliedRev = '5'; ST.observedRev = '5'; ST.appliedQuotaRev = 1; ST.observedQuotaRev = 1;
    ST.snap = __oldSnap;
    _snapMemCache.clear();
    _putSnapMemCache(_currentScopeKey(), __oldSnap, '"etag-old"');
    globalThis.__renderCalls = 0;
  `, ctx);

  mockFetchImpl = async () => ({
    ok: true,
    status: 200,
    type: "basic",
    headers: { get: (h) => (String(h).toLowerCase() === "etag" ? '"etag-new"' : null) },
    json: async () => newSnap,
  });
  const resMismatch = await vm.runInContext(`fetchSnapshot({ background: true, bypassCache: true, skipLocalPrefetch: true })`, ctx);
  assert.notEqual(resMismatch.deduped, true, "mismatched ETag must NOT dedupe as isSameAsRendered");
  assert.equal(sandbox.__renderCalls, 1, "mismatched ETag must trigger fresh render");
  assert.equal(vm.runInContext(`ST.snap.kpi.calls`, ctx), 2);

  // Control: matching ETag DOES dedupe as isSameAsRendered (0 extra full render)
  mockFetchImpl = async () => ({
    ok: true,
    status: 200,
    type: "basic",
    headers: { get: (h) => (String(h).toLowerCase() === "etag" ? '"etag-new"' : null) },
    json: async () => newSnap,
  });
  const resMatch = await vm.runInContext(`fetchSnapshot({ background: true, bypassCache: true, skipLocalPrefetch: true })`, ctx);
  assert.equal(resMatch.deduped, true, "matching ETag should dedupe as isSameAsRendered");
  assert.equal(sandbox.__renderCalls, 1);
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
"""
            proc = subprocess.run(
                [node_bin, "-e", harness_js, str(js_file)],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 0, f"Frontend state-machine test failed:\n{proc.stderr}\n{proc.stdout}")

    def test_incremental_turns_ver_cache_and_stale_snap_cache_pruning(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "19"
            cdx_dir.mkdir(parents=True)

            def _write_sess(path: Path, sid: str, ts_v: float, out_tok: int) -> None:
                lines = [
                    {"timestamp": _iso(ts_v - 2), "type": "session_meta", "payload": {"id": sid, "cwd": "/tmp/p", "originator": "Codex"}},
                    {"timestamp": _iso(ts_v - 1), "type": "turn_context", "payload": {"model": "gpt-6.3-astra"}},
                    {
                        "timestamp": _iso(ts_v),
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {"input_tokens": 2000, "cached_input_tokens": 1500, "output_tokens": out_tok, "reasoning_output_tokens": 20, "total_tokens": 2000 + out_tok},
                                "last_token_usage": {"input_tokens": 2000, "cached_input_tokens": 1500, "output_tokens": out_tok, "reasoning_output_tokens": 20, "total_tokens": 2000 + out_tok},
                            },
                        },
                    },
                ]
                path.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")

            f1 = cdx_dir / "rollout-2026-12-19-s1.jsonl"
            f2 = cdx_dir / "rollout-2026-12-19-s2.jsonl"
            _write_sess(f1, "s1-unchanged", now - 7200.0, 100)
            _write_sess(f2, "s2-mutated", now - 3600.0, 100)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            store.sync()
            snap1 = build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)
            self.assertIn(("Codex", "s1-unchanged"), store._turns_ver_cache)
            self.assertIn(("Codex", "s2-mutated"), store._turns_ver_cache)
            v1_orig = store._turns_ver_cache[("Codex", "s1-unchanged")]
            v2_orig = store._turns_ver_cache[("Codex", "s2-mutated")]

            # Mutating ONLY f2 must keep s1-unchanged hot in _turns_ver_cache and evict ONLY s2-mutated
            _write_sess(f2, "s2-mutated", now - 1800.0, 450)
            store.sync()
            self.assertIn(("Codex", "s1-unchanged"), store._turns_ver_cache)
            self.assertNotIn(("Codex", "s2-mutated"), store._turns_ver_cache)
            snap2 = build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)
            s_by_id = {s["rawId"]: s["turnsVer"] for s in snap2["sessions"]}
            self.assertEqual(s_by_id["s1-unchanged"], v1_orig)
            self.assertNotEqual(s_by_id["s2-mutated"], v2_orig)

            # ConfluoContext: cache_store=False must not pollute _snap_cache, and stale revisions must be pruned
            ctx = ConfluoContext(store=store, demo=False)
            ctx.get_snapshot_bytes(rng="7d", pf="Codex", client="all", mod=None, include_turns=False, skip_sync=True, cache_store=False)
            self.assertEqual(len(ctx._snap_cache), 0)
            ctx.get_snapshot_entry(rng="today", pf="all", client="all", mod=None, include_turns=False, skip_sync=True, cache_store=True)
            self.assertEqual(len(ctx._snap_cache), 1)
            # Advance revision -> next insert must immediately prune stale revision entry
            store.revision += 1
            ctx.get_snapshot_entry(rng="1h", pf="all", client="all", mod=None, include_turns=False, skip_sync=True, cache_store=True)
            self.assertEqual(len(ctx._snap_cache), 1)
            only_key = next(iter(ctx._snap_cache.keys()))
            self.assertEqual(only_key[0], ("all", store.revision, store.meta_revision, store.aux_revision))


if __name__ == "__main__":
    unittest.main()
