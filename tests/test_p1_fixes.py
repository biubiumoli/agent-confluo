"""Regression tests for the 10 Stitch Loop P1 performance & accessibility fixes."""

from __future__ import annotations

import gzip
import http.client
import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from agent_confluo import cloud_sync
from agent_confluo.aggregator import (
    _build_session_gap_bins,
    build_live_snapshot,
    get_session_all_turns,
)
from agent_confluo.cache import TelemetryStore
from agent_confluo.cloud_sync import (
    CloudSyncConfig,
    _PooledHTTPSUploader,
    _fit_snaps_within_budgets,
    _fit_turns_within_budgets,
    build_cloud_packs,
    pack_binary_entries,
    push_cloud_snapshot,
)
from agent_confluo.pricing import format_model_label, lookup_rate
from agent_confluo.server import ConfluoContext, create_server


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


class TestP1Fixes(unittest.TestCase):
    # ------------------------------------------------------------------
    # P1 #1: Empty WAL timestamps must NOT invalidate turnsVer cache
    # ------------------------------------------------------------------
    def test_p1_01_empty_wal_mtime_preserves_turns_ver_cache_hit_rate(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)

            def _write_cdx(path: Path, sid: str, ts_v: float, out_tok: int) -> None:
                recs = [
                    {"timestamp": _iso(ts_v - 2), "type": "session_meta", "payload": {"id": sid}},
                    {"timestamp": _iso(ts_v - 1), "type": "turn_context", "payload": {"model": "gpt-6.2-astra"}},
                    {
                        "timestamp": _iso(ts_v),
                        "type": "token_usage_record",
                        "payload": {
                            "response_id": f"r_{sid}_{out_tok}",
                            "usage": {
                                "input_tokens": 5000,
                                "cached_input_tokens": 4000,
                                "output_tokens": out_tok,
                                "reasoning_output_tokens": 20,
                            },
                        },
                    },
                ]
                path.write_text("\n".join(json.dumps(x) for x in recs) + "\n", encoding="utf-8")

            sids = [f"11111111-0000-0000-0000-{i:012d}" for i in range(6)]
            files = []
            for i, sid in enumerate(sids):
                fp = cdx_dir / f"rollout-{i}-{sid}.jsonl"
                _write_cdx(fp, sid, now - 1800 + i * 30, 120 + i * 10)
                files.append(fp)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            # Force clean checkpoint so -wal is absent, then compare against empty 0-byte -wal with new mtime
            store.close()
            wal_path = store.db_path.with_name(f"{store.db_path.name}-wal")
            if wal_path.exists():
                wal_path.unlink()
            sig_no_wal = store._db_external_sig()
            wal_path.write_bytes(b"")
            os.utime(wal_path, ns=(int(now * 1e9) + 5_000_000_000, int(now * 1e9) + 5_000_000_000))
            sig_empty_wal_1 = store._db_external_sig()
            os.utime(wal_path, ns=(int(now * 1e9) + 9_000_000_000, int(now * 1e9) + 9_000_000_000))
            sig_empty_wal_2 = store._db_external_sig()
            self.assertEqual(sig_no_wal, sig_empty_wal_1)
            self.assertEqual(sig_empty_wal_1, sig_empty_wal_2)
            wal_path.unlink()

            # Re-sync and measure real turnsVer cache hit rate across repeated build_live_snapshot calls
            store.sync()
            orig_get_tv = store.get_cached_turns_ver
            hit_counts: list[int] = []

            def _spy_get_tv(*args, **kwargs):
                res = orig_get_tv(*args, **kwargs)
                hit_counts.append(len(res))
                return res

            with mock.patch.object(store, "get_cached_turns_ver", side_effect=_spy_get_tv):
                build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)
                with mock.patch(
                    "agent_confluo.aggregator._fetch_canonical_turns_ver",
                    side_effect=AssertionError("must hit turnsVer cache without SQL refetch"),
                ):
                    for _ in range(4):
                        build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)

            self.assertEqual(hit_counts, [0, 6, 6, 6, 6])

            # Mutating ONLY 1 session must retain 5/6 warm hits after incremental sync
            with files[0].open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "timestamp": _iso(now - 10),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "r_append_new",
                                "usage": {"input_tokens": 6000, "cached_input_tokens": 5000, "output_tokens": 250, "reasoning_output_tokens": 25},
                            },
                        }
                    )
                    + "\n"
                )
            st0 = files[0].stat()
            os.utime(files[0], ns=(st0.st_atime_ns, st0.st_mtime_ns + 2_000_000_000))
            store.sync()
            hit_counts.clear()
            with mock.patch.object(store, "get_cached_turns_ver", side_effect=_spy_get_tv):
                build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)
            self.assertEqual(hit_counts, [5])

    # ------------------------------------------------------------------
    # P1 #2: Native turns skip 30d fallback, single-pass gap bins, turns
    #        no re-gzip + ETag/304, archive caching + ETag/304
    # ------------------------------------------------------------------
    def test_p1_02_native_turns_skip_30d_fallback_gap_binner_and_http_etag_no_regzip(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pi_sess = root / "pi" / "sessions" / "proj-native"
            pi_sess.mkdir(parents=True)

            # Native-timing Pi session (durationMs + ttft on every turn) + older past-month session for archive
            native_sid = "pi-native-sess-01"
            recs = [{"type": "session", "id": native_sid, "cwd": "/tmp/proj-native"}]
            gaps = [0, 15, 45, 90, 210, 420, 900, 2100, 3000, 5000]
            t_cur = now - 20000
            for idx, g in enumerate(gaps):
                t_cur += g
                recs.append(
                    {
                        "type": "message",
                        "id": f"m_{idx}",
                        "timestamp": _iso(t_cur),
                        "message": {
                            "role": "assistant",
                            "provider": "anthropic",
                            "model": "claude-sonnet-4-6",
                            "durationMs": 3200,
                            "ttft": 650,
                            "usage": {
                                "input": 1000,
                                "cacheRead": 8000 if idx > 0 else 0,
                                "output": 220,
                                "cost": {"total": 0.015},
                            },
                        },
                    }
                )
            (pi_sess / f"{native_sid}.jsonl").write_text("\n".join(json.dumps(x) for x in recs) + "\n", encoding="utf-8")

            # Past-month session for /api/sessions/archive
            old_ts = now - 65 * 86400
            old_month = datetime.fromtimestamp(old_ts).strftime("%Y-%m")
            old_sid = "pi-archive-old-01"
            (pi_sess / f"{old_sid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": old_sid, "cwd": "/tmp/proj-old"}),
                        json.dumps(
                            {
                                "type": "message",
                                "id": "m_old_1",
                                "timestamp": _iso(old_ts),
                                "message": {
                                    "role": "assistant",
                                    "provider": "anthropic",
                                    "model": "claude-sonnet-4-6",
                                    "durationMs": 2800,
                                    "ttft": 500,
                                    "usage": {"input": 500, "cacheRead": 4500, "output": 180, "cost": {"total": 0.01}},
                                },
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=root / "no_cl",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            store.sync()

            # 1. Verify get_session_all_turns runs ZERO 30-day fallback SQL queries on native-timing sessions
            sql_log: list[str] = []
            orig_connect = store._connect

            def _traced_connect(*args, **kwargs):
                con = orig_connect(*args, **kwargs)
                con.set_trace_callback(sql_log.append)
                return con

            with mock.patch.object(store, "_connect", side_effect=_traced_connect):
                res_turns = get_session_all_turns(store, "Pi", native_sid, now_ts=now)
            self.assertTrue(res_turns["ok"])
            self.assertEqual(res_turns["totalTurns"], len(gaps))
            self.assertFalse(
                any("model_display = ?" in q and "ts >=" in q for q in sql_log),
                f"Native-timing session unexpectedly ran 30d fallback SQL: {sql_log}",
            )

            # 2. Verify single-pass _build_session_gap_bins accuracy across all 9 buckets
            self.assertEqual(len(res_turns["gapBins"]), 9)
            self.assertEqual(sum(b["n"] for b in res_turns["gapBins"]), len(gaps) - 1)
            for b in res_turns["gapBins"]:
                self.assertEqual(b["n"], 1)
                self.assertAlmostEqual(b["val"], 88.9, places=1)
            # Compactions & turn_index=1 are excluded
            gb_edge = _build_session_gap_bins(
                [
                    {"turn_index": 1, "is_compaction": 0, "gap_sec": 10.0, "total_input": 1000, "cache_read": 900},
                    {"turn_index": 2, "is_compaction": 1, "gap_sec": 10.0, "total_input": 1000, "cache_read": 0},
                    {"turn_index": 3, "is_compaction": 0, "gap_sec": 10.0, "total_input": 1000, "cache_read": 500},
                ]
            )
            self.assertEqual(gb_edge[0]["n"], 1)
            self.assertAlmostEqual(gb_edge[0]["val"], 50.0, places=1)

            # 3. Verify HTTP /api/session/turns caches pre-gzipped bytes (0 re-gzip on hit) + ETag/304
            #    and /api/sessions/archive caches SQL + returns ETag/304
            server, ctx = create_server(host="127.0.0.1", port=0, store=store)
            t = threading.Thread(target=server.serve_forever, daemon=True)
            t.start()
            port = ctx.bound_port
            try:
                gz_calls = 0
                orig_gz_compress = gzip.compress

                def _counting_gz(*args, **kwargs):
                    nonlocal gz_calls
                    gz_calls += 1
                    return orig_gz_compress(*args, **kwargs)

                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
                try:
                    with mock.patch("agent_confluo.server.gzip.compress", side_effect=_counting_gz):
                        conn.request("GET", f"/api/session/turns?pf=Pi&sid={native_sid}", headers={"Accept-Encoding": "gzip"})
                        r1 = conn.getresponse()
                        body1 = r1.read()
                        etag1 = r1.getheader("ETag")
                        self.assertEqual(r1.status, 200)
                        self.assertEqual(r1.getheader("Content-Encoding"), "gzip")
                        self.assertTrue(etag1 and etag1.endswith('-gz"'))
                        self.assertEqual(gz_calls, 1)
                        self.assertEqual(json.loads(gzip.decompress(body1).decode("utf-8"))["totalTurns"], len(gaps))

                        # Second request hits cache -> ZERO additional gzip.compress!
                        conn.request("GET", f"/api/session/turns?pf=Pi&sid={native_sid}", headers={"Accept-Encoding": "gzip"})
                        r2 = conn.getresponse()
                        body2 = r2.read()
                        self.assertEqual(r2.status, 200)
                        self.assertEqual(r2.getheader("ETag"), etag1)
                        self.assertEqual(body2, body1)
                        self.assertEqual(gz_calls, 1)

                        # Conditional ETag request -> 304 Not Modified with empty body!
                        conn.request(
                            "GET",
                            f"/api/session/turns?pf=Pi&sid={native_sid}",
                            headers={"Accept-Encoding": "gzip", "If-None-Match": etag1},
                        )
                        r3 = conn.getresponse()
                        body3 = r3.read()
                        self.assertEqual(r3.status, 304)
                        self.assertEqual(body3, b"")
                        self.assertEqual(gz_calls, 1)

                    # Archive list & month endpoints: cached (1 SQL query) + ETag + 304
                    list_calls = 0
                    month_calls = 0
                    orig_list = __import__("agent_confluo.server", fromlist=["list_archive_months"]).list_archive_months
                    orig_month = __import__("agent_confluo.server", fromlist=["get_archive_month_sessions"]).get_archive_month_sessions

                    def _spy_list(*a, **kw):
                        nonlocal list_calls
                        list_calls += 1
                        return orig_list(*a, **kw)

                    def _spy_month(*a, **kw):
                        nonlocal month_calls
                        month_calls += 1
                        return orig_month(*a, **kw)

                    with (
                        mock.patch("agent_confluo.server.list_archive_months", side_effect=_spy_list),
                        mock.patch("agent_confluo.server.get_archive_month_sessions", side_effect=_spy_month),
                    ):
                        conn.request("GET", "/api/sessions/archive?list=1")
                        ra1 = conn.getresponse()
                        ra1.read()
                        et_a1 = ra1.getheader("ETag")
                        self.assertEqual(ra1.status, 200)
                        self.assertTrue(et_a1)

                        conn.request("GET", "/api/sessions/archive?list=1")
                        ra2 = conn.getresponse()
                        ra2.read()
                        self.assertEqual(ra2.status, 200)
                        self.assertEqual(list_calls, 1)

                        conn.request("GET", "/api/sessions/archive?list=1", headers={"If-None-Match": et_a1})
                        ra3 = conn.getresponse()
                        self.assertEqual(ra3.status, 304)
                        self.assertEqual(ra3.read(), b"")

                        conn.request("GET", f"/api/sessions/archive?month={old_month}")
                        rm1 = conn.getresponse()
                        dm1 = json.loads(rm1.read().decode("utf-8"))
                        et_m1 = rm1.getheader("ETag")
                        self.assertEqual(rm1.status, 200)
                        self.assertEqual(dm1["total"], 1)
                        self.assertTrue(et_m1)

                        conn.request("GET", f"/api/sessions/archive?month={old_month}")
                        rm2 = conn.getresponse()
                        rm2.read()
                        self.assertEqual(rm2.status, 200)
                        self.assertEqual(month_calls, 1)

                        conn.request("GET", f"/api/sessions/archive?month={old_month}", headers={"If-None-Match": et_m1})
                        rm3 = conn.getresponse()
                        self.assertEqual(rm3.status, 304)
                        self.assertEqual(rm3.read(), b"")
                finally:
                    conn.close()
            finally:
                server.shutdown()
                server.server_close()

    # ------------------------------------------------------------------
    # P1 #3: Pricing & model label LRU caching + compiled regex parity
    # ------------------------------------------------------------------
    def test_p1_03_pricing_lookup_and_format_label_cached_and_exact(self) -> None:
        lookup_rate.cache_clear()
        format_model_label.cache_clear()

        cases = [
            ("gpt-6.3-astra", 8.00, "Codex", "high", ("GPT-6.3-Astra", "high")),
            ("gpt-5.4-mini", 0.75, "Codex", "", ("GPT-5.4-mini", "std")),
            ("openrouter/anthropic/claude-opus-4-6", 5.00, "Claude Code", "", ("Claude Opus 4.6", "max")),
            ("us.anthropic.claude-opus-4-1@20250805", 15.00, "Claude Code", "", ("Claude Opus 4.1", "max")),
            ("claude-3-5-sonnet-20241022", 3.00, "Pi", "", ("Pi · Sonnet 3.5", "byok")),
            ("gemini-4-neon-xhigh", 3.00, "Antigravity", "", ("Gemini 4 Neon", "xhigh")),
            ("Qwen/Qwen4-35B-A3B-FP8", 0.14, "Pi", "", ("Pi · Qwen4-35B-A3B-FP8", "byok")),
            ("qwen-pro3", 0.20, "Pi", "", ("Pi · qwen-pro3", "byok")),  # Must NOT match o3!
            ("o3-mini", 1.10, "Codex", "", ("o3-mini", "std")),
            ("totally-unknown-model", 2.00, "Codex", "", ("totally-unknown-model", "std")),
        ]
        for _ in range(5):
            for raw, exp_in, pf, eff, exp_lbl in cases:
                self.assertAlmostEqual(lookup_rate(raw).input_per_1m, exp_in, places=4)
                self.assertEqual(format_model_label(raw, pf, eff), exp_lbl)

        lr_info = lookup_rate.cache_info()
        fl_info = format_model_label.cache_info()
        self.assertEqual(lr_info.misses, len(cases))
        self.assertEqual(lr_info.hits, len(cases) * 4)
        self.assertEqual(lr_info.maxsize, 4096)
        self.assertEqual(fl_info.misses, len(cases))
        self.assertEqual(fl_info.hits, len(cases) * 4)

    # ------------------------------------------------------------------
    # P1 #4: Incremental JSONL tail sync, write-lock decoupling,
    #        NO_CKPT_ON_CLOSE, and large sidecar metadata fast-path
    # ------------------------------------------------------------------
    def test_p1_04_incremental_tail_sync_lock_decoupling_no_ckpt_and_sidecar_fastpath(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            cl_dir = root / "claude" / "projects" / "p-inc"
            cl_dir.mkdir(parents=True)
            pi_dir = root / "pi" / "sessions" / "p-inc"
            pi_dir.mkdir(parents=True)

            # 1. Incremental tail parse parity across Codex, Claude Code, and Pi
            cdx_sid = "22222222-0000-0000-0000-000000000001"
            cdx_file = cdx_dir / f"rollout-inc-{cdx_sid}.jsonl"
            cdx_l1 = [
                {"timestamp": _iso(now - 500), "type": "session_meta", "payload": {"id": cdx_sid, "cwd": "/tmp/cdx"}},
                {"timestamp": _iso(now - 499), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                {
                    "timestamp": _iso(now - 490),
                    "type": "token_usage_record",
                    "payload": {"response_id": "c1", "usage": {"input_tokens": 5000, "cached_input_tokens": 3000, "output_tokens": 120, "reasoning_output_tokens": 10}},
                },
            ]
            cdx_file.write_text("\n".join(json.dumps(x) for x in cdx_l1) + "\n", encoding="utf-8")

            cl_file = cl_dir / "cl-inc-1.jsonl"
            cl_l1 = [
                {"type": "user", "sessionId": "cl-inc-1", "timestamp": _iso(now - 450), "message": {"role": "user", "content": "hello"}},
                {
                    "type": "assistant",
                    "sessionId": "cl-inc-1",
                    "requestId": "rq1",
                    "timestamp": _iso(now - 445),
                    "message": {
                        "id": "msg_1",
                        "role": "assistant",
                        "model": "claude-sonnet-4-6",
                        "usage": {"input_tokens": 200, "cache_read_input_tokens": 4000, "output_tokens": 80},
                        "content": [{"type": "text", "text": "part1"}],
                    },
                },
            ]
            cl_file.write_text("\n".join(json.dumps(x) for x in cl_l1) + "\n", encoding="utf-8")

            pi_file = pi_dir / "pi-inc-1.jsonl"
            pi_l1 = [
                {"type": "session", "id": "pi-inc-1", "cwd": "/tmp/pi"},
                {
                    "type": "message",
                    "id": "pe1",
                    "timestamp": _iso(now - 400),
                    "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "durationMs": 2000, "usage": {"input": 300, "cacheRead": 3000, "output": 100, "cost": {"total": 0.01}}},
                },
            ]
            pi_file.write_text("\n".join(json.dumps(x) for x in pi_l1) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache_inc",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            store.sync()
            self.assertIn(str(cdx_file), store._tail_parse_cache)
            self.assertIn(str(cl_file), store._tail_parse_cache)
            self.assertIn(str(pi_file), store._tail_parse_cache)

            # Verify NO_CKPT_ON_CLOSE leaves WAL uncheckpointed on regular sync (Python 3.12+)
            wal_path = store.db_path.with_name(f"{store.db_path.name}-wal")
            if hasattr(sqlite3.Connection, "setconfig") and hasattr(sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE"):
                self.assertTrue(wal_path.exists() and wal_path.stat().st_size > 0)

            # Append new lines (Codex new call reverts prev cmd 'final'->'exec'; Claude merges msg_1 + adds msg_2; Pi adds custom timing + pe2)
            with cdx_file.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "timestamp": _iso(now - 460),
                            "type": "token_usage_record",
                            "payload": {"response_id": "c2", "usage": {"input_tokens": 7000, "cached_input_tokens": 5500, "output_tokens": 180, "reasoning_output_tokens": 20}},
                        }
                    )
                    + "\n"
                )
            with cl_file.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "type": "assistant",
                            "sessionId": "cl-inc-1",
                            "requestId": "rq1",
                            "timestamp": _iso(now - 443),
                            "message": {
                                "id": "msg_1",
                                "role": "assistant",
                                "model": "claude-sonnet-4-6",
                                "usage": {"input_tokens": 200, "cache_read_input_tokens": 4000, "output_tokens": 150},
                                "content": [{"type": "text", "text": "part2"}],
                            },
                        }
                    )
                    + "\n"
                )
                fh.write(
                    json.dumps(
                        {
                            "type": "assistant",
                            "sessionId": "cl-inc-1",
                            "requestId": "rq2",
                            "timestamp": _iso(now - 420),
                            "message": {
                                "id": "msg_2",
                                "role": "assistant",
                                "model": "claude-sonnet-4-6",
                                "usage": {"input_tokens": 250, "cache_read_input_tokens": 4500, "output_tokens": 190},
                                "content": [{"type": "text", "text": "next"}],
                            },
                        }
                    )
                    + "\n"
                )
            with pi_file.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "type": "custom",
                            "customType": "confluo_timing",
                            "timestamp": _iso(now - 399),
                            "data": {"entryId": "pe1", "ttftMs": 500, "streamMs": 1500, "durationMs": 2000},
                        }
                    )
                    + "\n"
                )
                fh.write(
                    json.dumps(
                        {
                            "type": "message",
                            "id": "pe2",
                            "timestamp": _iso(now - 370),
                            "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "durationMs": 2600, "usage": {"input": 320, "cacheRead": 3400, "output": 140, "cost": {"total": 0.012}}},
                        }
                    )
                    + "\n"
                )
            for f in (cdx_file, cl_file, pi_file):
                st = f.stat()
                os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))

            seen_offsets: list[int] = []
            orig_iter_cdx = __import__("agent_confluo.parsers.codex", fromlist=["iter_jsonl_bounded"]).iter_jsonl_bounded
            orig_iter_cl = __import__("agent_confluo.parsers.claude_code", fromlist=["iter_jsonl_bounded"]).iter_jsonl_bounded
            orig_iter_pi = __import__("agent_confluo.parsers.pi_agent", fromlist=["iter_jsonl_bounded"]).iter_jsonl_bounded

            def _wrap_iter(orig):
                def _inner(*a, **kw):
                    seen_offsets.append(int(kw.get("start_offset", 0)))
                    return orig(*a, **kw)
                return _inner

            with (
                mock.patch("agent_confluo.parsers.codex.iter_jsonl_bounded", side_effect=_wrap_iter(orig_iter_cdx)),
                mock.patch("agent_confluo.parsers.claude_code.iter_jsonl_bounded", side_effect=_wrap_iter(orig_iter_cl)),
                mock.patch("agent_confluo.parsers.pi_agent.iter_jsonl_bounded", side_effect=_wrap_iter(orig_iter_pi)),
            ):
                store.sync()

            # All 3 active files resumed strictly from start_offset > 0 (did NOT re-read from byte 0!)
            self.assertEqual(len(seen_offsets), 3)
            self.assertTrue(all(off > 0 for off in seen_offsets), f"Expected all start_offset > 0, got {seen_offsets}")

            # Verify 100% bit-for-bit SQLite parity against a cold byte-0 TelemetryStore
            cold_store = TelemetryStore(
                cache_dir=root / "cache_cold",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            cold_store.sync()
            c_inc = store._connect(readonly=True)
            c_cold = cold_store._connect(readonly=True)
            try:
                q_calls = "SELECT platform, session_id, call_id, ts, model_raw, output_tokens, total_input, cmd, duration_sec, ttft_sec, has_native_timing, turn_index FROM calls ORDER BY platform, call_id"
                q_sess = "SELECT platform, session_id, title, client, updated_ts FROM sessions ORDER BY platform, session_id"
                self.assertEqual([tuple(r) for r in c_inc.execute(q_calls)], [tuple(r) for r in c_cold.execute(q_calls)])
                self.assertEqual([tuple(r) for r in c_inc.execute(q_sess)], [tuple(r) for r in c_cold.execute(q_sess)])
            finally:
                c_inc.close()
                c_cold.close()

            # 2. Verify SQLite BEGIN IMMEDIATE write lock is NOT held during multi-file parsing I/O
            cdx_f2 = cdx_dir / "rollout-lock1-22222222-0000-0000-0000-000000000002.jsonl"
            cdx_f3 = cdx_dir / "rollout-lock2-22222222-0000-0000-0000-000000000003.jsonl"
            for idx_l, fl in enumerate((cdx_f2, cdx_f3), start=2):
                fl.write_text(
                    "\n".join(
                        [
                            json.dumps({"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": f"22222222-0000-0000-0000-00000000000{idx_l}"}}),
                            json.dumps({"timestamp": _iso(now - 295), "type": "token_usage_record", "payload": {"response_id": f"lk_{idx_l}", "usage": {"input_tokens": 1000, "cached_input_tokens": 500, "output_tokens": 50}}}),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )
            orig_parse_cdx = __import__("agent_confluo.cache", fromlist=["parse_codex_file"]).parse_codex_file
            lock_acquired_during_parse: list[bool] = []

            def _check_unlocked_parse(*a, **kw):
                probe = sqlite3.connect(str(store.db_path), timeout=0.05)
                try:
                    probe.execute("BEGIN IMMEDIATE")
                    probe.rollback()
                    lock_acquired_during_parse.append(True)
                except sqlite3.OperationalError:
                    lock_acquired_during_parse.append(False)
                finally:
                    probe.close()
                return orig_parse_cdx(*a, **kw)

            with mock.patch("agent_confluo.cache.parse_codex_file", side_effect=_check_unlocked_parse):
                store.sync()
            self.assertEqual(lock_acquired_during_parse, [True, True])

            # 3. Verify large (>256 KiB) sidecars skip full SHA-256 on unchanged metadata
            big_line = json.dumps({"ts": now - 445, "session_id": "cl-inc-1", "request_id": "rq_none", "model": "claude-sonnet-4-6", "duration_ms": 1200.0, "output_tokens": 100}) + "\n"
            store.claude_otel_path.write_bytes(big_line.encode("utf-8") * (320 * 1024 // len(big_line)))
            store.sync()
            with (
                mock.patch.object(store, "_hash_file_content", side_effect=AssertionError("must skip SHA-256 on unchanged >256KiB sidecar")),
                mock.patch.object(store, "_hash_file_prefix_and_full", side_effect=AssertionError("must skip dual SHA-256 on unchanged >256KiB sidecar")),
            ):
                store.sync()
                store.sync()

            # Appending to the large sidecar IS detected cleanly and enriches cl-inc-1
            with store.claude_otel_path.open("ab") as fh:
                fh.write((json.dumps({"ts": now - 443, "session_id": "cl-inc-1", "request_id": "rq1", "model": "claude-sonnet-4-6", "duration_ms": 3450.0, "output_tokens": 150}) + "\n").encode("utf-8"))
            st_sc = store.claude_otel_path.stat()
            os.utime(store.claude_otel_path, ns=(st_sc.st_atime_ns, st_sc.st_mtime_ns + 2_000_000_000))
            store.sync()
            snap_cl = build_live_snapshot(store, rng="7d", pf="Claude Code", now_ts=now, include_turns=True)
            self.assertAlmostEqual(snap_cl["sessions"][0]["turns"][0]["durSec"], 3.45, places=2)

            # Graceful close() checkpoints WAL cleanly
            store.close()

    # ------------------------------------------------------------------
    # P1 #5: Single-pass group & bucket aggregation parity
    # ------------------------------------------------------------------
    def test_p1_05_single_pass_group_and_bucket_aggregation_exact_parity(self) -> None:
        # Pin to local midday so `now - 3500` always stays inside `rng="today"` regardless of wall clock
        now = datetime(2026, 12, 19, 15, 30, 0).timestamp()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            cl_dir = root / "claude" / "projects" / "p-agg"
            cl_dir.mkdir(parents=True)
            pi_dir = root / "pi" / "sessions" / "p-agg"
            pi_dir.mkdir(parents=True)

            # Codex with 2 models, native + retry
            cdx_recs = [
                {"timestamp": _iso(now - 3600), "type": "session_meta", "payload": {"id": "33333333-0000-0000-0000-000000000001"}},
                {"timestamp": _iso(now - 3599), "type": "turn_context", "payload": {"model": "gpt-6.3-astra", "effort": "high"}},
            ]
            for i in range(15):
                t_c = now - 3500 + i * 180
                if i == 8:
                    cdx_recs.append({"timestamp": _iso(t_c - 5), "type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "low"}})
                cdx_recs.append({"timestamp": _iso(t_c - 4), "type": "event_msg", "payload": {"type": "task_started"}})
                cdx_recs.append({"timestamp": _iso(t_c - 3), "type": "event_msg", "payload": {"type": "item_completed", "item": {"type": "agent_message"}}})
                cdx_recs.append({"timestamp": _iso(t_c), "type": "token_usage_record", "payload": {"response_id": f"cx_{i}", "usage": {"input_tokens": 14000, "cached_input_tokens": 12000 if i % 3 else 0, "output_tokens": 200 + i * 25, "reasoning_output_tokens": 40}}})
            (cdx_dir / "rollout-agg-33333333-0000-0000-0000-000000000001.jsonl").write_text("\n".join(json.dumps(x) for x in cdx_recs) + "\n", encoding="utf-8")

            # Claude Code with 26 non-native calls (triggers Theil-Sen rolling regression + local fit!)
            cl_recs = []
            for i in range(26):
                t_u = now - 3400 + i * 110
                out_t = 100 + i * 45
                dur = 1.2 + out_t / 60.0
                cl_recs.append({"type": "user", "sessionId": "cl-agg-1", "timestamp": _iso(t_u), "message": {"role": "user", "content": f"q{i}"}})
                cl_recs.append({"type": "assistant", "sessionId": "cl-agg-1", "requestId": f"crq_{i}", "timestamp": _iso(t_u + dur), "message": {"id": f"cm_{i}", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 500, "cache_read_input_tokens": 12000, "output_tokens": out_t}, "content": [{"type": "text", "text": "ok"}]}})
            (cl_dir / "cl-agg-1.jsonl").write_text("\n".join(json.dumps(x) for x in cl_recs) + "\n", encoding="utf-8")

            # Pi session mapped to T3
            t3_db = root / "statev2.sqlite"
            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE threads (id TEXT, session_id TEXT, title TEXT)")
            tcon.execute("INSERT INTO threads VALUES (?, ?, ?)", ("t3-agg", "pi-agg-1", "T3 Pi Thread"))
            tcon.commit()
            tcon.close()
            (pi_dir / "pi-agg-1.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": "pi-agg-1", "cwd": "/tmp/pi"}),
                        json.dumps({"type": "message", "id": "p1", "timestamp": _iso(now - 900), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-opus-4-6", "durationMs": 4200, "ttft": 700, "usage": {"input": 400, "cacheRead": 15000, "output": 350, "cost": {"total": 0.03}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[t3_db],
            )
            store.sync()

            for rng in ("1h", "today", "1d", "7d", "30d"):
                snap_all = build_live_snapshot(store, rng=rng, pf="all", client="all", now_ts=now, include_turns=False)
                # Sum of harnesses must reconcile exactly with KPI
                self.assertEqual(snap_all["kpi"]["calls"], sum(h["calls"] for h in snap_all["harnesses"]))
                self.assertEqual(snap_all["kpi"]["calls"], sum(m["calls"] for m in snap_all["models"]))
                self.assertAlmostEqual(
                    snap_all["kpi"]["costUsd"],
                    round(sum(m["cost"] for m in snap_all["models"]), 2),
                    delta=0.03,
                )
                # Platform-scoped snapshot agg.rawTps must match byPf[pf].otps identically
                snap_cdx = build_live_snapshot(store, rng=rng, pf="Codex", client="all", now_ts=now, include_turns=False)
                if snap_cdx["series"]["agg"]["rawTps"] is not None:
                    self.assertEqual(snap_cdx["series"]["agg"]["rawTps"], snap_cdx["series"]["byPf"]["Codex"]["otps"])
                # Model-scoped snapshot agg.rawTps must match byPf[mod].otps identically
                snap_mod = build_live_snapshot(store, rng=rng, pf="all", client="all", mod="Claude Sonnet 4.6", mod_pf="Claude Code", now_ts=now, include_turns=False)
                self.assertEqual(snap_mod["kpi"]["calls"], 26)
                if snap_mod["series"]["agg"]["rawTps"] is not None:
                    self.assertEqual(
                        snap_mod["series"]["agg"]["rawTps"],
                        snap_mod["series"]["byPf"]["Claude Sonnet 4.6"]["otps"],
                    )

    # ------------------------------------------------------------------
    # P1 #6: Cloud archive cache, budget gzip savings, pooled parallel upload
    # ------------------------------------------------------------------
    def test_p1_06_cloud_sync_archive_cache_budget_gzip_and_pooled_parallel_upload(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)

            # Current session + 2 closed past-month sessions
            for label, ts_v, sid in (
                ("cur", now - 300, "44444444-0000-0000-0000-000000000001"),
                ("m1", now - 65 * 86400, "44444444-0000-0000-0000-000000000002"),
                ("m2", now - 100 * 86400, "44444444-0000-0000-0000-000000000003"),
            ):
                (cdx_dir / f"rollout-{label}-{sid}.jsonl").write_text(
                    "\n".join(
                        [
                            json.dumps({"timestamp": _iso(ts_v - 2), "type": "session_meta", "payload": {"id": sid}}),
                            json.dumps({"timestamp": _iso(ts_v), "type": "token_usage_record", "payload": {"response_id": f"r_{label}", "usage": {"input_tokens": 4000, "cached_input_tokens": 3000, "output_tokens": 200}}}),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)

            # 1. Closed past monthly archives hit cache on 2nd build_cloud_packs call
            cloud_sync._CLOSED_ARCHIVE_CACHE.clear()
            arch_queries = 0
            orig_get_arch = cloud_sync.get_archive_month_sessions

            def _spy_arch(*a, **kw):
                nonlocal arch_queries
                arch_queries += 1
                return orig_get_arch(*a, **kw)

            with mock.patch("agent_confluo.cloud_sync.get_archive_month_sessions", side_effect=_spy_arch):
                meta1, packs1 = build_cloud_packs(ctx, host_label="CacheTest")
                self.assertEqual(arch_queries, 2)
                meta2, packs2 = build_cloud_packs(ctx, host_label="CacheTest")
                self.assertEqual(arch_queries, 2)  # 100% cache hit on closed past months!
                # Bumping aux_revision invalidates closed archive cache cleanly
                store.aux_revision += 1
                build_cloud_packs(ctx, host_label="CacheTest")
                self.assertEqual(arch_queries, 4)

            self.assertEqual(meta1["archiveMonths"], meta2["archiveMonths"])
            arch_keys = [k for k in packs1 if k.startswith("pack:archive:")]
            self.assertEqual(len(arch_keys), 2)

            # 2. _fit_turns_within_budgets pre-trims raw size before compressing (only 1 gzip when max raw fits gz!)
            cloud_sync._PRECOMPRESSED_GZ_CACHE.clear()
            synth_turns = [(f"turn:Codex|s{i}", (b'{"t":"' + os.urandom(200).hex().encode() + b'"}'), f"h{i}") for i in range(20)]
            gz_cnt = 0
            orig_gz = gzip.compress

            def _spy_gz(*a, **kw):
                nonlocal gz_cnt
                gz_cnt += 1
                return orig_gz(*a, **kw)

            with mock.patch("agent_confluo.cloud_sync.gzip.compress", side_effect=_spy_gz):
                kept, blob = _fit_turns_within_budgets(synth_turns, max_raw=2500, max_gz=2500)
            self.assertIsNotNone(blob)
            self.assertLess(len(kept), 20)
            self.assertEqual(gz_cnt, 1, "Raw pre-trimming must avoid compressing oversized buffers")

            # 3. push_cloud_snapshot uploads pack:snaps FIRST, then runs multiple secondary packs concurrently via _PooledHTTPSUploader
            cfg = CloudSyncConfig(
                enabled=True,
                endpoint="https://cloud.example.com/api/cloud/push",
                sync_token="tok-123",
                host_label="ParallelTest",
            )
            state_file = root / "cloud_state.json"
            snaps_done = False
            in_flight = 0
            max_concurrent = 0
            mu = threading.Lock()
            seen_openers: list[object] = []

            def _mock_upload(opener, _cfg, key: str, raw: bytes, *, timeout: float = 20.0):
                nonlocal snaps_done, in_flight, max_concurrent
                with mu:
                    seen_openers.append(opener)
                    if key == "pack:snaps":
                        self.assertFalse(snaps_done)
                        snaps_done = True
                        return True, len(raw) // 2, ""
                    self.assertTrue(snaps_done, f"Secondary key {key} started before pack:snaps finished")
                    in_flight += 1
                    max_concurrent = max(max_concurrent, in_flight)
                time.sleep(0.06)
                with mu:
                    in_flight -= 1
                return True, len(raw) // 2, ""

            with (
                mock.patch("agent_confluo.cloud_sync.build_cloud_packs", return_value=(meta1, packs1)),
                mock.patch("agent_confluo.cloud_sync._upload_single_key", side_effect=_mock_upload),
            ):
                ok, _msg = push_cloud_snapshot(cfg, ctx, state_path=state_file)
            self.assertTrue(ok)
            self.assertGreaterEqual(max_concurrent, 2, "Secondary packs must upload concurrently")
            self.assertTrue(all(isinstance(o, _PooledHTTPSUploader) for o in seen_openers))

            # 4. _PooledHTTPSUploader rejects plaintext HTTP endpoints
            with self.assertRaises(ValueError):
                _PooledHTTPSUploader("http://insecure.example.com/api/cloud/push")

    # ------------------------------------------------------------------
    # P1 #7: Cloudflare Worker JWKS coalescing, verified JWT cache,
    #        parallel KV lookups, and ETag/304 across JSON routes
    # ------------------------------------------------------------------
    def test_p1_07_cloudflare_worker_jwks_coalesce_jwt_cache_parallel_kv_and_etag_304(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available in PATH")

        worker_path = Path(__file__).resolve().parent.parent / "deploy" / "cloudflare" / "worker.mjs"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            snaps_blob = pack_binary_entries(
                {
                    "meta": json.dumps(
                        {
                            "ok": True,
                            "revision": 9,
                            "archiveMonths": [{"month": "2025-11", "sessions": 1, "calls": 3}],
                            "turnsOverflowMap": {"turn:Codex|s_over": "pack:turns:1"},
                        }
                    ).encode("utf-8"),
                    "shared": json.dumps({"quotas": [], "sources": [], "installed": {"Codex": True}}).encode("utf-8"),
                    "snap:7d|all|all||": json.dumps({"meta": {"rng": "7d", "pf": "all", "client": "all"}, "kpi": {"calls": 3}}).encode("utf-8"),
                }
            )
            turns0_blob = pack_binary_entries(
                {
                    "turn:Codex|s1": json.dumps({"ok": True, "pf": "Codex", "rawId": "s1", "turns": [{"n": 1}]}).encode("utf-8"),
                }
            )
            turns1_blob = pack_binary_entries(
                {
                    "turn:Codex|s_over": json.dumps({"ok": True, "pf": "Codex", "rawId": "s_over", "turns": [{"n": 9}]}).encode("utf-8"),
                }
            )
            arch_blob = json.dumps({"ok": True, "month": "2025-11", "total": 1, "sessions": [{"rawId": "old1"}]}).encode("utf-8")

            p_snaps = root / "snaps.bin"
            p_turns0 = root / "turns0.bin"
            p_turns1 = root / "turns1.bin"
            p_arch = root / "arch.json"
            p_snaps.write_bytes(snaps_blob)
            p_turns0.write_bytes(turns0_blob)
            p_turns1.write_bytes(turns1_blob)
            p_arch.write_bytes(arch_blob)

            node_script = r"""
import assert from "node:assert/strict";
import fs from "node:fs";
import { pathToFileURL } from "node:url";

const workerUrl = pathToFileURL(process.argv[1]).href;
const readAb = (p) => {
  const b = fs.readFileSync(p);
  return b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength);
};
const snapsAb = readAb(process.argv[2]);
const turns0Ab = readAb(process.argv[3]);
const turns1Ab = readAb(process.argv[4]);
const archAb = readAb(process.argv[5]);

const kp = await crypto.subtle.generateKey(
  { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
  true,
  ["sign", "verify"]
);
const pubJwk = await crypto.subtle.exportKey("jwk", kp.publicKey);
const b64u = (buf) => Buffer.from(buf).toString("base64url");
const makeJwt = async (expOffsetSec = 3600) => {
  const hdr = b64u(JSON.stringify({ alg: "RS256", kid: "k-p1", typ: "JWT" }));
  const pay = b64u(JSON.stringify({
    iss: "https://team.cloudflareaccess.com",
    aud: ["aud-p1"],
    email: "owner@example.com",
    exp: Math.floor(Date.now() / 1000) + expOffsetSec,
  }));
  const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", kp.privateKey, new TextEncoder().encode(`${hdr}.${pay}`));
  return `${hdr}.${pay}.${b64u(sig)}`;
};
const jwt = await makeJwt(3600);
const expiredJwt = await makeJwt(-60);
const tamperedJwt = jwt.slice(0, -4) + "AAAA";

let jwksFetches = 0;
globalThis.fetch = async (url) => {
  if (String(url).endsWith("/cdn-cgi/access/certs")) {
    jwksFetches += 1;
    await new Promise((r) => setTimeout(r, 25));
    return new Response(JSON.stringify({ keys: [{ ...pubJwk, kid: "k-p1" }] }), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    });
  }
  throw new Error(`unexpected fetch: ${url}`);
};

let verifyCalls = 0;
const origVerify = crypto.subtle.verify.bind(crypto.subtle);
crypto.subtle.verify = async (...args) => {
  verifyCalls += 1;
  return origVerify(...args);
};

let kvInFlight = 0;
let kvMaxConcurrent = 0;
const kvGets = [];
const env = {
  ACCESS_TEAM_DOMAIN: "https://team.cloudflareaccess.com",
  ACCESS_AUD: "aud-p1",
  ALLOWED_EMAIL: "owner@example.com",
  CONFLUO_KV: {
    async get(key, opts) {
      kvGets.push(key);
      kvInFlight += 1;
      kvMaxConcurrent = Math.max(kvMaxConcurrent, kvInFlight);
      await new Promise((r) => setTimeout(r, 20));
      kvInFlight -= 1;
      if (key === "pack:snaps" && opts?.type === "arrayBuffer") return snapsAb;
      if (key === "pack:turns" && opts?.type === "arrayBuffer") return turns0Ab;
      if (key === "pack:turns:1" && opts?.type === "arrayBuffer") return turns1Ab;
      if (key === "pack:archive:2025-11" && opts?.type === "arrayBuffer") return archAb;
      return null;
    },
  },
};

const { default: worker } = await import(workerUrl);
const mkReq = (path, extraHeaders = {}, tok = jwt) =>
  new Request(`https://dash.example.com${path}`, {
    headers: { "Cf-Access-Jwt-Assertion": tok, ...extraHeaders },
  });

// 1. Cold parallel burst: 6 concurrent requests coalesce JWKS into 1 fetch & execute parallel KV loads on /api/session/turns!
const burst = await Promise.all([
  worker.fetch(mkReq("/api/session/turns?pf=Codex&sid=s1"), env),
  worker.fetch(mkReq("/api/health"), env),
  worker.fetch(mkReq("/api/health"), env),
  worker.fetch(mkReq("/api/health"), env),
  worker.fetch(mkReq("/api/health"), env),
  worker.fetch(mkReq("/api/health"), env),
]);
assert.equal(burst[0].status, 200);
assert.equal((await burst[0].json()).rawId, "s1");
assert.equal(jwksFetches, 1, `JWKS should be single-flight coalesced to 1 fetch, got ${jwksFetches}`);
assert.ok(kvMaxConcurrent >= 2, `Cold /api/session/turns must fetch pack:turns & pack:snaps in parallel, got maxConcurrent=${kvMaxConcurrent}`);

// 2. Subsequent requests with the same JWT hit verifiedJwtCache (0 extra crypto.subtle.verify calls!)
const verifyBefore = verifyCalls;
for (let i = 0; i < 8; i++) {
  const r = await worker.fetch(mkReq("/api/health"), env);
  assert.equal(r.status, 200);
}
assert.equal(verifyCalls, verifyBefore, "Cached verified JWT must skip repeat RS256 verify");

// Security: expired & tampered JWTs are strictly rejected with 401
assert.equal((await worker.fetch(mkReq("/api/health", {}, expiredJwt), env)).status, 401);
assert.equal((await worker.fetch(mkReq("/api/health", {}, tamperedJwt), env)).status, 401);

// 3. Overflow bucket turns lookup works cleanly
const rOver = await worker.fetch(mkReq("/api/session/turns?pf=Codex&sid=s_over"), env);
assert.equal(rOver.status, 200);
assert.equal((await rOver.json()).turns[0].n, 9);

// 4. Conditional ETag + 304 Not Modified on all multi-MB JSON routes
const etagRoutes = [
  "/api/cloud/bundle",
  "/api/cloud/shared",
  "/api/snapshot?rng=7d&pf=all&client=all",
  "/api/session/turns?pf=Codex&sid=s1",
  "/api/sessions/archive?month=2025-11",
  "/api/sessions/archive?list=1",
];
for (const route of etagRoutes) {
  const r1 = await worker.fetch(mkReq(route), env);
  assert.equal(r1.status, 200, `Expected 200 for ${route}`);
  const etag = r1.headers.get("ETag");
  assert.ok(etag && etag.startsWith('"') && etag.endsWith('"'), `Missing strong ETag on ${route}`);
  assert.equal(r1.headers.get("Cache-Control"), "private, no-cache", `Expected private, no-cache on ${route}`);

  const r304 = await worker.fetch(mkReq(route, { "If-None-Match": etag }), env);
  assert.equal(r304.status, 304, `Expected 304 Not Modified on ${route}`);
  assert.equal(await r304.text(), "", `Expected empty body on 304 for ${route}`);

  // Weak ETag match also works per RFC 9110
  const r304w = await worker.fetch(mkReq(route, { "If-None-Match": `W/${etag}` }), env);
  assert.equal(r304w.status, 304, `Expected weak ETag 304 on ${route}`);
}
"""
            proc = subprocess.run(
                [node_bin, "--input-type=module", "-e", node_script, str(worker_path), str(p_snaps), str(p_turns0), str(p_turns1), str(p_arch)],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(proc.returncode, 0, f"Worker P1 #7 test failed:\n{proc.stderr}\n{proc.stdout}")

    # ------------------------------------------------------------------
    # P1 #8, #9, #10: Concurrent cloud hydration, modal ARIA + focus trap
    #                 + restore, and keyboard accessibility of controls
    # ------------------------------------------------------------------
    def test_p1_08_09_10_frontend_parallel_hydration_modal_focus_trap_and_keyboard_a11y(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available in PATH")

        html_path = Path(__file__).resolve().parent.parent / "agent_confluo" / "web" / "index.html"
        html_text = html_path.read_text(encoding="utf-8")

        # Static HTML & template assertions for P1 #9 and #10
        self.assertIn(
            '<div id="modal-mask" aria-hidden="true"><div id="modal-box" role="dialog" aria-modal="true" aria-labelledby="modal-title" tabindex="-1"></div></div>',
            html_text,
        )
        self.assertNotIn('<span class="q-badge"', html_text, "All .q-badge help controls must be <button>, not <span>")
        self.assertGreaterEqual(html_text.count('<button type="button" class="q-badge"'), 8)
        self.assertIn('id="modal-title"', html_text)
        self.assertIn('role="button" tabindex="0" aria-pressed=', html_text)
        self.assertIn('class="h-tile"', html_text)

        scripts = re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html_text, re.S | re.I)
        main_js = max(scripts, key=len)

        with tempfile.TemporaryDirectory() as td:
            js_file = Path(td) / "inline_p1.js"
            js_file.write_text(main_js, encoding="utf-8")

            harness = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

let src = fs.readFileSync(process.argv[1], "utf8");
const bootIdx = src.lastIndexOf("\ninitDelegatedTips();");
assert.ok(bootIdx > 0);
src = src.slice(0, bootIdx) + "\n";

const makeClassList = () => {
  const set = new Set();
  return {
    add: (...cs) => cs.forEach(c => set.add(c)),
    remove: (...cs) => cs.forEach(c => set.delete(c)),
    toggle: (c, force) => (force === undefined ? (set.has(c) ? (set.delete(c), false) : (set.add(c), true)) : (force ? (set.add(c), true) : (set.delete(c), false))),
    contains: (c) => set.has(c),
  };
};

let activeEl = null;
const makeEl = (id = "", tag = "DIV") => {
  const attrs = new Map();
  const el = {
    id,
    tagName: tag,
    isConnected: true,
    disabled: false,
    hidden: false,
    style: { setProperty: () => {} },
    classList: makeClassList(),
    dataset: {},
    children: [],
    setAttribute: (k, v) => attrs.set(String(k), String(v)),
    getAttribute: (k) => (attrs.has(String(k)) ? attrs.get(String(k)) : null),
    removeAttribute: (k) => attrs.delete(String(k)),
    addEventListener: () => {},
    closest: () => null,
    contains: (other) => other === el || el.children.includes(other),
    querySelector: () => null,
    querySelectorAll: () => [],
    focus: () => { activeEl = el; },
    innerHTML: "",
    textContent: "",
  };
  return el;
};

const triggerBtn = makeEl("open-metrics", "BUTTON");
const modalMask = makeEl("modal-mask", "DIV");
const modalBox = makeEl("modal-box", "DIV");
const firstModalBtn = makeEl("first-btn", "BUTTON");
const lastModalBtn = makeEl("close-modal", "BUTTON");
modalBox.children = [firstModalBtn, lastModalBtn];
modalBox.querySelectorAll = () => [firstModalBtn, lastModalBtn];

const byId = new Map([
  ["modal-mask", modalMask],
  ["modal-box", modalBox],
  ["open-metrics", triggerBtn],
  ["close-modal", lastModalBtn],
  ["first-btn", firstModalBtn],
]);

let mockFetch = async () => { throw new Error("fetch not mocked"); };

const sandbox = {
  console, Math, Date, JSON, Map, Set, Promise, Array, Object, Number, String, Boolean, RegExp, Error,
  URLSearchParams, AbortController, encodeURIComponent, decodeURIComponent,
  setTimeout: () => 0, clearTimeout: () => {}, setInterval: () => 0, clearInterval: () => {}, requestAnimationFrame: () => {},
  fetch: (...args) => mockFetch(...args),
  localStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
  document: {
    visibilityState: "visible",
    documentElement: makeEl("html", "HTML"),
    body: makeEl("body", "BODY"),
    get activeElement() { return activeEl; },
    getElementById: (id) => byId.get(id) || null,
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: (tag) => makeEl("", tag),
  },
  window: {
    location: { protocol: "http:", hostname: "127.0.0.1", origin: "http://127.0.0.1:7890", replace: () => {} },
    addEventListener: () => {},
    innerWidth: 1440,
    matchMedia: () => ({ matches: false, addEventListener: () => {} }),
  },
  navigator: {},
};
sandbox.globalThis = sandbox;
const ctx = vm.createContext(sandbox);
vm.runInContext(src, ctx, { filename: "index.html" });

(async () => {
  // ---- Test P1 #8: Concurrent _fetchCloudHydrationBase ----
  let inFlight = 0;
  let maxConcurrent = 0;
  const fetchedUrls = [];
  mockFetch = async (url) => {
    fetchedUrls.push(url);
    inFlight += 1;
    maxConcurrent = Math.max(maxConcurrent, inFlight);
    await new Promise((r) => setTimeout(r, 25));
    inFlight -= 1;
    if (url === "/api/cloud/shared") {
      return {
        ok: true, status: 200, type: "basic",
        headers: { get: () => '"et-sh"' },
        json: async () => ({ quotas: [{ id: "q1" }], sources: [{ id: "Codex" }], installed: { Codex: true, T3: true }, actT3: { "2026-12-01": { Codex: 0.5 } } }),
      };
    }
    const qs = new URLSearchParams(url.split("?")[1]);
    const rng = qs.get("rng");
    const cli = qs.get("client");
    if (rng === "7d" && cli === "all") {
      return {
        ok: true, status: 200, type: "basic",
        headers: { get: () => '"et-7d"' },
        json: async () => ({
          meta: { mode: "live", rng: "7d", pf: "all", client: "all", cloud: { enabled: true } },
          actDays: [{ d: "2026-12-01", byPf: { Codex: 1.0 } }],
          actMonthCols: [],
          quotas: [{ id: "q1" }],
          sources: [{ id: "Codex" }],
          sessions: [{ id: "s7", pf: "Codex", client: "t3" }],
        }),
      };
    }
    if (rng === "30d" && cli === "all") {
      return {
        ok: true, status: 200, type: "basic",
        headers: { get: () => '"et-30d-all"' },
        json: async () => ({
          meta: { mode: "live", rng: "30d", pf: "all", client: "all", cloud: { enabled: true, usesShared: true } },
          sessions: [{ id: "s30_t3", pf: "Codex", client: "t3" }, { id: "s30_nat", pf: "Codex", client: "native" }],
        }),
      };
    }
    if (rng === "30d" && cli === "t3") {
      return {
        ok: true, status: 200, type: "basic",
        headers: { get: () => '"et-30d-t3"' },
        json: async () => ({
          meta: { mode: "live", rng: "30d", pf: "all", client: "t3", cloud: { enabled: true, usesShared: true, sessionsFromAll: true } },
        }),
      };
    }
    throw new Error(`unexpected URL: ${url}`);
  };

  vm.runInContext(`
    _cloudShared = null;
    _snapMemCache.clear();
    _fetchSeq = 1;
    ST.rng = '30d'; ST.client = 't3';
  `, ctx);

  const hydRes = await vm.runInContext(`_fetchCloudHydrationBase('30d', 't3', null, 1)`, ctx);
  assert.equal(hydRes.ok, true, "Hydration must succeed");
  assert.equal(fetchedUrls.length, 4, `Expected 4 parallel requests, got ${fetchedUrls.length}`);
  assert.equal(maxConcurrent, 4, `All 4 hydration requests must run in parallel, got maxConcurrent=${maxConcurrent}`);
  assert.equal(hydRes.data.sessions.length, 1, "Hydrated t3 slice must filter sessions from 30d|all|all");
  assert.equal(hydRes.data.sessions[0].id, "s30_t3");
  assert.equal(hydRes.data.quotas.length, 1, "Hydrated t3 slice must inherit shared quotas");

  // ---- Test P1 #9: Modal focus capture, Tab/Shift+Tab trap, in-place preserve, Escape restore ----
  triggerBtn.focus();
  assert.equal(activeEl, triggerBtn);

  vm.runInContext(`_activateModalFocus(true)`, ctx);
  assert.equal(modalMask.classList.contains("open"), true);
  assert.equal(modalMask.getAttribute("aria-hidden"), "false");
  assert.equal(activeEl, firstModalBtn, "Opening modal must move focus to first focusable element inside modal");

  // Tab on last focusable wraps around to first focusable
  lastModalBtn.focus();
  let prevented = false;
  sandbox.__evTab = { key: "Tab", shiftKey: false, preventDefault: () => { prevented = true; } };
  assert.equal(vm.runInContext(`_handleModalKeydown(__evTab)`, ctx), true);
  assert.equal(prevented, true);
  assert.equal(activeEl, firstModalBtn, "Tab on last element must wrap to first");

  // Shift+Tab on first focusable wraps around to last focusable
  prevented = false;
  sandbox.__evShiftTab = { key: "Tab", shiftKey: true, preventDefault: () => { prevented = true; } };
  assert.equal(vm.runInContext(`_handleModalKeydown(__evShiftTab)`, ctx), true);
  assert.equal(prevented, true);
  assert.equal(activeEl, lastModalBtn, "Shift+Tab on first element must wrap to last");

  // In-place re-render must NOT clobber _modalTriggerEl with an inside-modal element
  vm.runInContext(`_activateModalFocus(false)`, ctx);

  // Escape closes modal and restores focus to original trigger button
  prevented = false;
  sandbox.__evEsc = { key: "Escape", shiftKey: false, preventDefault: () => { prevented = true; } };
  assert.equal(vm.runInContext(`_handleModalKeydown(__evEsc)`, ctx), true);
  assert.equal(prevented, true);
  assert.equal(modalMask.classList.contains("open"), false);
  assert.equal(modalMask.getAttribute("aria-hidden"), "true");
  assert.equal(activeEl, triggerBtn, "Closing modal must restore focus to triggering control");

  // ---- Test P1 #10: _bindKeyboardActivate handles Enter and Space ----
  const kpiDiv = makeEl("kpi-tok", "DIV");
  let clicks = 0;
  sandbox.__kpiDiv = kpiDiv;
  sandbox.__onKpi = () => { clicks += 1; };
  vm.runInContext(`_bindKeyboardActivate(__kpiDiv, __onKpi)`, ctx);
  kpiDiv.onclick();
  assert.equal(clicks, 1);
  let pEnter = false;
  kpiDiv.onkeydown({ key: "Enter", preventDefault: () => { pEnter = true; } });
  assert.equal(pEnter, true);
  assert.equal(clicks, 2);
  let pSpace = false;
  kpiDiv.onkeydown({ key: " ", preventDefault: () => { pSpace = true; } });
  assert.equal(pSpace, true);
  assert.equal(clicks, 3);
  kpiDiv.onkeydown({ key: "a", preventDefault: () => { throw new Error("must not prevent other keys"); } });
  assert.equal(clicks, 3);
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
"""
            proc = subprocess.run(
                [node_bin, "-e", harness, str(js_file)],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(proc.returncode, 0, f"Frontend P1 #8/#9/#10 test failed:\n{proc.stderr}\n{proc.stdout}")


if __name__ == "__main__":
    unittest.main()
