"""Unit tests for Issue #1: Antigravity native timing precision & non-native OTPS honesty.

Uses 100% synthetic temporary fixtures — ZERO real user data.
"""

from __future__ import annotations

import json
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from agent_confluo.aggregator import (
    _compute_bucket_otps,
    build_live_snapshot,
    estimate_ttft_otps,
)
from agent_confluo.cache import SCHEMA_VERSION, TelemetryStore
from agent_confluo.parsers.antigravity import (
    agy_file_stat_sig,
    discover_agy_files,
    parse_agy_file,
)


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _pb_varint(v: int) -> bytes:
    out = bytearray()
    while True:
        b = v & 0x7F
        v >>= 7
        if v:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _pb_fld_varint(fn: int, v: int) -> bytes:
    return _pb_varint((fn << 3) | 0) + _pb_varint(v)


def _pb_fld_bytes(fn: int, data: bytes) -> bytes:
    return _pb_varint((fn << 3) | 2) + _pb_varint(len(data)) + data


def _pb_duration(sec_float: float) -> bytes:
    sec = int(sec_float)
    nanos = int(round((sec_float - sec) * 1_000_000_000))
    if nanos >= 1_000_000_000:
        sec += 1
        nanos -= 1_000_000_000
    b = b""
    if sec:
        b += _pb_fld_varint(1, sec)
    if nanos:
        b += _pb_fld_varint(2, nanos)
    return b


def _pb_timestamp(ts_float: float) -> bytes:
    return _pb_duration(ts_float)


def _pb_gen_meta(
    *,
    uncached_in: int = 1000,
    cache_read: int = 10000,
    out_tok: int = 300,
    thinking_tok: int = 100,
    visible_tok: int | None = None,
    ttft_s: float = 2.0,
    stream_s: float = 2.0,
    model: str = "gemini-4-neon",
    last_step_idx: int = 0,
    retry_count: int = 0,
    error_msg: str = "",
) -> bytes:
    vis_val = max(0, out_tok - thinking_tok) if visible_tok is None else visible_tok
    usage_b = (
        _pb_fld_varint(2, uncached_in)
        + _pb_fld_varint(3, out_tok)
        + (_pb_fld_varint(5, cache_read) if cache_read else b"")
        + (_pb_fld_varint(9, thinking_tok) if thinking_tok else b"")
        + (_pb_fld_varint(10, vis_val) if vis_val else b"")
    )
    kv_b = _pb_fld_bytes(1, b"last_step_index") + _pb_fld_bytes(2, str(last_step_idx).encode())
    chat_b = (
        _pb_fld_bytes(4, usage_b)
        + _pb_fld_bytes(11, _pb_duration(ttft_s))
        + _pb_fld_bytes(12, _pb_duration(stream_s))
        + (_pb_fld_varint(14, retry_count) if retry_count > 0 else b"")
        + _pb_fld_bytes(19, model.encode())
        + _pb_fld_bytes(20, kv_b)
    )
    top_b = _pb_fld_bytes(1, chat_b)
    if error_msg:
        top_b += _pb_fld_bytes(5, error_msg.encode("utf-8"))
    return top_b


def _pb_step_meta(t1: float, t6: float | None = None, t7: float | None = None) -> bytes:
    b = _pb_fld_bytes(1, _pb_timestamp(t1))
    if t6 is not None:
        b += _pb_fld_bytes(6, _pb_timestamp(t6))
    if t7 is not None:
        b += _pb_fld_bytes(7, _pb_timestamp(t7))
    return b


def _pb_step_payload(thinking_end_sec: float | None = None, pad_bytes: int = 0) -> bytes:
    p20 = b""
    if pad_bytes > 0:
        p20 += _pb_fld_bytes(1, b"x" * pad_bytes)
    if thinking_end_sec is not None:
        p20 += _pb_fld_bytes(11, _pb_duration(thinking_end_sec))
    return _pb_fld_bytes(20, p20) if p20 else b""


class TestNativeTimingAndNonNativeOtps(unittest.TestCase):
    def test_retry_field_sfn14_and_ttft_exclusion(self) -> None:
        """Parse gen_metadata sfn==14 retries & fn==5 errors; exclude retries from aggregate TTFT."""
        self.assertGreaterEqual(SCHEMA_VERSION, 12)
        now = time.time()
        t0 = now - 1200.0
        cid = "retry-test-0001"
        standalone_cid = "retry-standalone-0002"

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            agy_root = root / "agy"
            tr_path = agy_root / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
            tr_path.parent.mkdir(parents=True)
            conv_dir = agy_root / "conversations"
            conv_dir.mkdir(parents=True)

            # 4 clean turns + 2 retried turns (NO ERROR_MESSAGE in transcript -> must come from sfn==14!)
            tr_lines = [json.dumps({"type": "USER_INPUT", "step_index": 0, "created_at": _iso(t0), "content": "Retry audit"})]
            turns_spec = [
                # (step_idx, ttft, stream, out, retries)
                (1, 2.0, 2.0, 300, 0),
                (3, 2.5, 2.0, 300, 0),
                (5, 3.0, 2.0, 300, 0),
                (7, 4.0, 2.0, 300, 0),
                (9, 393.7, 4.0, 600, 3),   # heavy backoff retry (<600s)
                (11, 610.0, 10.0, 1500, 5),  # >600s total (allowed up to 1200s when retry_count > 0)
            ]
            for i, (si, _ttft, _st, out_t, _rc) in enumerate(turns_spec):
                tr_lines.append(
                    json.dumps(
                        {
                            "type": "PLANNER_RESPONSE",
                            "step_index": si,
                            "created_at": _iso(t0 + 10 + i * 20),
                            "model": "gemini-4-neon",
                            "input_tokens": 1000,
                            "cache_read_tokens": 10000,
                            "output_tokens": out_t,
                        }
                    )
                )
            tr_path.write_text("\n".join(tr_lines) + "\n", encoding="utf-8")

            con = sqlite3.connect(str(conv_dir / f"{cid}.db"))
            con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            for idx, (si, ttft, st, out_t, rc) in enumerate(turns_spec):
                con.execute(
                    "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                    (
                        idx,
                        _pb_gen_meta(
                            out_tok=out_t,
                            thinking_tok=out_t // 3,
                            ttft_s=ttft,
                            stream_s=st,
                            last_step_idx=si - 1,
                            retry_count=rc,
                        ),
                    ),
                )
            con.commit()
            con.close()

            # Standalone DB with sfn==14=2 + top-level fn==5 error message
            con_s = sqlite3.connect(str(conv_dir / f"{standalone_cid}.db"))
            con_s.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            con_s.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, metadata BLOB)")
            con_s.execute("INSERT INTO steps (idx, metadata) VALUES (?, ?)", (1, _pb_step_meta(t0 + 300.0)))
            con_s.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                (
                    0,
                    _pb_gen_meta(
                        out_tok=200,
                        thinking_tok=50,
                        ttft_s=180.0,
                        stream_s=2.0,
                        last_step_idx=0,
                        retry_count=2,
                        error_msg="stream reading error: unexpected EOF",
                    ),
                ),
            )
            con_s.commit()
            con_s.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=root / "no_cdx",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="Antigravity", now_ts=now)

            # Aggregate TTFT must exclude all 3 retried turns (393.7s, 610.0s, 180.0s)!
            # Clean TTFTs are [2.0, 2.5, 3.0, 4.0] -> P50 = 2.75s, P95 <= 4.0s, ttftN = 4
            self.assertEqual(snap["kpi"]["ttftN"], 4)
            self.assertAlmostEqual(snap["kpi"]["ttftP50"], 2.75, places=2)
            self.assertLessEqual(snap["kpi"]["ttftP95"], 4.0)
            agy_h = next(h for h in snap["harnesses"] if h["id"] == "Antigravity")
            self.assertLessEqual(agy_h["ttftP95"], 4.0)
            agy_m = next(m for m in snap["models"] if m["pf"] == "Antigravity")
            self.assertLessEqual(agy_m["ttftP95"], 4.0)

            # Per-turn JSON still displays actual retry TTFT + retryCount + valid decode OTPS!
            main_sess = next(s for s in snap["sessions"] if s["rawId"] == cid)
            self.assertAlmostEqual(main_sess["ttft"], 2.75, places=2)
            t_ret3 = main_sess["turns"][4]
            self.assertTrue(t_ret3["retry"])
            self.assertEqual(t_ret3["retryCount"], 3)
            self.assertAlmostEqual(t_ret3["ttft"], 393.7, places=1)
            self.assertAlmostEqual(t_ret3["raw"], 150.0, delta=0.5)  # 600 / 4.0s clean decode!

            t_ret5 = main_sess["turns"][5]
            self.assertTrue(t_ret5["retry"])
            self.assertEqual(t_ret5["retryCount"], 5)
            self.assertAlmostEqual(t_ret5["ttft"], 610.0, places=1)
            self.assertAlmostEqual(t_ret5["durSec"], 620.0, places=1)
            self.assertAlmostEqual(t_ret5["raw"], 150.0, delta=0.5)  # 1500 / 10.0s clean decode!

            # Standalone DB picked up retry_count=2 and fn==5 is_error=True
            st_sess = next(s for s in snap["sessions"] if s["rawId"] == standalone_cid)
            self.assertIsNone(st_sess["ttft"])  # only turn was a retry -> no fake regression TTFT
            self.assertFalse(st_sess["ttftEst"])
            st_turn = st_sess["turns"][0]
            self.assertTrue(st_turn["retry"])
            self.assertTrue(st_turn["err"])
            self.assertEqual(st_turn["retryCount"], 2)

    def test_two_tier_buffered_flush_and_decode_sec_decoupling(self) -> None:
        """Tier 1 suppresses TTFT+OTPS; Tier 2 rescues valid TTFT while skipping decode OTPS."""
        now = time.time()
        t0 = now - 600.0
        cid = "tier-flush-0001"
        only_flush_cid = "only-flush-0002"

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            agy_root = root / "agy"
            conv_dir = agy_root / "conversations"
            conv_dir.mkdir(parents=True)

            tr_path = agy_root / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
            tr_path.parent.mkdir(parents=True)
            specs = [
                # Turn 1: fast genuine short response (stream=0.25s >= 0.20, out=80 >= 20, tps=320 <= 800) -> BOTH kept!
                (1, 3.0, 0.25, 80),
                # Turn 2: Tier 1 single-chunk (stream=0.05s < 0.15) -> BOTH suppressed
                (3, 12.0, 0.05, 600),
                # Turn 3: Tier 1 severe tail flush (stream=0.80 < 1.5, 0.8/25.8=3.1% < 6%, out=700 >= 500) -> BOTH suppressed
                (5, 25.0, 0.80, 700),
                # Turn 4: Tier 2 short stream (0.15 <= stream=0.18 < 0.20) -> TTFT rescued, decode OTPS skipped!
                (7, 4.5, 0.18, 40),
                # Turn 5: Tier 2 tiny output (out=15 < 20, stream=0.40) -> TTFT rescued, decode OTPS skipped!
                (9, 5.0, 0.40, 15),
                # Turn 6: Tier 2 spiky decode TPS (out=300 / 0.30s = 1000 > 800, not Tier 1 since out < 500) -> TTFT rescued, OTPS skipped!
                (11, 6.0, 0.30, 300),
            ]
            tr_lines = [json.dumps({"type": "USER_INPUT", "step_index": 0, "created_at": _iso(t0), "content": "Flush test"})]
            for i, (si, _ttft, _st, out_t) in enumerate(specs):
                tr_lines.append(
                    json.dumps(
                        {
                            "type": "PLANNER_RESPONSE",
                            "step_index": si,
                            "created_at": _iso(t0 + 10 + i * 30),
                            "model": "gemini-4-hydrogen",
                            "input_tokens": 500,
                            "cache_read_tokens": 5000,
                            "output_tokens": out_t,
                        }
                    )
                )
            tr_path.write_text("\n".join(tr_lines) + "\n", encoding="utf-8")

            con = sqlite3.connect(str(conv_dir / f"{cid}.db"))
            con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            for idx, (si, ttft, st, out_t) in enumerate(specs):
                con.execute(
                    "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                    (idx, _pb_gen_meta(out_tok=out_t, thinking_tok=0, ttft_s=ttft, stream_s=st, model="gemini-4-hydrogen", last_step_idx=si - 1)),
                )
            con.commit()
            con.close()

            # Second session with ONLY a Tier 1 single-chunk flush -> must NOT fabricate regression OTPS/TTFT!
            tr2 = agy_root / "brain" / only_flush_cid / ".system_generated" / "logs" / "transcript.jsonl"
            tr2.parent.mkdir(parents=True)
            tr2.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "USER_INPUT", "step_index": 0, "created_at": _iso(t0 + 400), "content": "Single flush"}),
                        json.dumps({"type": "PLANNER_RESPONSE", "step_index": 1, "created_at": _iso(t0 + 405), "model": "gemini-4-neon", "input_tokens": 500, "cache_read_tokens": 5000, "output_tokens": 600}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            con2 = sqlite3.connect(str(conv_dir / f"{only_flush_cid}.db"))
            con2.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            con2.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                (0, _pb_gen_meta(out_tok=600, thinking_tok=100, ttft_s=14.0, stream_s=0.01, model="gemini-4-neon", last_step_idx=0)),
            )
            con2.commit()
            con2.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=root / "no_cdx",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="Antigravity", now_ts=now)

            sess = next(s for s in snap["sessions"] if s["rawId"] == cid)
            turns = sess["turns"]
            # Turn 1: fast short response preserved (no 0.50s survivorship bias)
            self.assertAlmostEqual(turns[0]["ttft"], 3.0, places=2)
            self.assertAlmostEqual(turns[0]["raw"], 320.0, delta=0.5)
            # Turn 2 & 3: Tier 1 suppressed BOTH ttft and raw, kept exact durSec
            self.assertEqual(turns[1]["ttft"], "-")
            self.assertEqual(turns[1]["raw"], "-")
            self.assertAlmostEqual(turns[1]["durSec"], 12.05, delta=0.02)
            self.assertEqual(turns[2]["ttft"], "-")
            self.assertEqual(turns[2]["raw"], "-")
            self.assertAlmostEqual(turns[2]["durSec"], 25.8, delta=0.02)
            # Turn 4, 5, 6: Tier 2 rescued valid native TTFT while skipping decode OTPS
            self.assertAlmostEqual(turns[3]["ttft"], 4.5, places=2)
            self.assertEqual(turns[3]["raw"], "-")
            self.assertAlmostEqual(turns[4]["ttft"], 5.0, places=2)
            self.assertEqual(turns[4]["raw"], "-")
            self.assertAlmostEqual(turns[5]["ttft"], 6.0, places=2)
            self.assertEqual(turns[5]["raw"], "-")

            # Aggregate ttftN == 4 (Turns 1, 4, 5, 6), aggregate native OTPS comes ONLY from Turn 1 (320.0)!
            self.assertEqual(snap["kpi"]["ttftN"], 4)
            self.assertAlmostEqual(sess["rawTps"], 320.0, delta=0.5)
            self.assertFalse(sess["rawEst"])

            # Flush-only native session stays honest N/A (None), never marked estimated
            f_sess = next(s for s in snap["sessions"] if s["rawId"] == only_flush_cid)
            self.assertIsNone(f_sess["ttft"])
            self.assertIsNone(f_sess["rawTps"])
            self.assertFalse(f_sess["rawEst"])

    def test_steps_consistency_drift_guard_usage_sum_and_p20_11_thinking_sec(self) -> None:
        """Verify p20.11 native thinking split, f9+f10==f3 check, DB drift guard & symlink safety."""
        now = time.time()
        t0 = now - 900.0

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            agy_root = root / "agy"
            conv_dir = agy_root / "conversations"
            conv_dir.mkdir(parents=True)

            # Session A: valid steps.metadata (with 1 jitter outlier 1.8s out of 4 -> median <0.01s -> PASS),
            # p20.11 thinking milestones (Gemini + Claude-in-AGY with f9=0 + fallback without p20.11 + f9+f10!=f3)
            cid_ok = "steps-ok-0001"
            tr_ok = agy_root / "brain" / cid_ok / ".system_generated" / "logs" / "transcript.jsonl"
            tr_ok.parent.mkdir(parents=True)
            tr_ok.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "USER_INPUT", "step_index": 0, "created_at": _iso(t0), "content": "Thinking split"}),
                        # Turn 1: Gemini with p20.11 = 11.0s (ttft=4.0, stream=10.0 -> native r=7.0, d=3.0 vs token ratio 2.5!)
                        json.dumps({"type": "PLANNER_RESPONSE", "step_index": 1, "created_at": _iso(t0 + 10), "model": "gemini-4-neon", "input_tokens": 1000, "cache_read_tokens": 9000, "output_tokens": 1600}),
                        # Turn 2: Claude-in-AGY with f9=0 but p20.11 = 5.5s (ttft=2.0, stream=6.0 -> native r=3.5, d=2.5!)
                        json.dumps({"type": "PLANNER_RESPONSE", "step_index": 3, "created_at": _iso(t0 + 40), "model": "claude-opus-5-5-high", "input_tokens": 1000, "cache_read_tokens": 9000, "output_tokens": 500}),
                        # Turn 3: No p20.11 -> token-ratio fallback (think=400/800=50% of 4.0s -> r=2.0, d=2.0, rNative=False)
                        json.dumps({"type": "PLANNER_RESPONSE", "step_index": 5, "created_at": _iso(t0 + 70), "model": "gemini-4-neon", "input_tokens": 1000, "cache_read_tokens": 9000, "output_tokens": 800}),
                        # Turn 4: f9 + f10 != f3 (400 + 400 != 500) + oversized >2MB step_payload -> thinking_tokens zeroed & payload skipped safely
                        json.dumps({"type": "PLANNER_RESPONSE", "step_index": 7, "created_at": _iso(t0 + 100), "model": "gemini-4-neon", "input_tokens": 1000, "cache_read_tokens": 9000, "output_tokens": 500}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            con_a = sqlite3.connect(str(conv_dir / f"{cid_ok}.db"))
            con_a.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            con_a.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, metadata BLOB, step_payload BLOB)")
            rows_a = [
                (0, 1, t0 + 10, 4.0, 10.0, 1600, 400, 1200, "gemini-4-neon", 0.0, _pb_step_payload(11.0)),
                (1, 3, t0 + 40, 2.0, 6.0, 500, 0, 500, "claude-opus-5-5-high", 0.002, _pb_step_payload(5.5)),
                (2, 5, t0 + 70, 2.0, 4.0, 800, 400, 400, "gemini-4-neon", 1.8, _pb_step_payload(None)),  # 1 jitter outlier
                (3, 7, t0 + 100, 2.0, 3.0, 500, 400, 400, "gemini-4-neon", 0.001, _pb_step_payload(3.5, pad_bytes=2_200_000)),
            ]
            for gidx, sidx, ts_v, ttft, st, out_t, thk_t, vis_t, mod, jitter, payload in rows_a:
                con_a.execute(
                    "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                    (gidx, _pb_gen_meta(out_tok=out_t, thinking_tok=thk_t, visible_tok=vis_t, ttft_s=ttft, stream_s=st, model=mod, last_step_idx=sidx - 1)),
                )
                con_a.execute(
                    "INSERT INTO steps (idx, metadata, step_payload) VALUES (?, ?, ?)",
                    (sidx, _pb_step_meta(ts_v, ts_v + ttft + jitter, ts_v + ttft + st + jitter), payload),
                )
            con_a.commit()
            con_a.close()

            # Session B: shifted schema drift across 3 steps (t6-t1 disagrees with f11 by +15s!) -> native timing suppressed!
            cid_drift = "steps-drift-0002"
            tr_dr = agy_root / "brain" / cid_drift / ".system_generated" / "logs" / "transcript.jsonl"
            tr_dr.parent.mkdir(parents=True)
            dr_lines = [json.dumps({"type": "USER_INPUT", "step_index": 0, "created_at": _iso(t0 + 200), "content": "Drift test"})]
            con_b = sqlite3.connect(str(conv_dir / f"{cid_drift}.db"))
            con_b.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            con_b.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, metadata BLOB, step_payload BLOB)")
            for k in range(3):
                si = 1 + k * 2
                ts_v = t0 + 210 + k * 30
                dr_lines.append(
                    json.dumps({"type": "PLANNER_RESPONSE", "step_index": si, "created_at": _iso(ts_v), "model": "gemini-4-neon", "input_tokens": 1000, "cache_read_tokens": 9000, "output_tokens": 400})
                )
                dr_lines.append(
                    json.dumps({"type": "GENERIC", "step_index": si + 1, "created_at": _iso(ts_v + 5.0), "content": f"Created At: {_iso(ts_v + 5.0)} Completed At: {_iso(ts_v + 6.0)}"})
                )
                con_b.execute(
                    "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                    (k, _pb_gen_meta(out_tok=400, thinking_tok=100, ttft_s=2.0, stream_s=3.0, last_step_idx=si - 1)),
                )
                # Shift t6 & t7 by +15s relative to f11/f12 -> median drift = 15.0s > 1.0s!
                con_b.execute(
                    "INSERT INTO steps (idx, metadata, step_payload) VALUES (?, ?, ?)",
                    (si, _pb_step_meta(ts_v, ts_v + 17.0, ts_v + 20.0), _pb_step_payload(3.5)),
                )
            tr_dr.write_text("\n".join(dr_lines) + "\n", encoding="utf-8")
            con_b.commit()
            con_b.close()

            # Symlink safety test for discover_agy_files & agy_file_stat_sig
            outside = root / "outside.db"
            outside.write_bytes(b"not-a-real-db")
            sym_db = conv_dir / "symlinked-conv.db"
            sym_db.symlink_to(outside)
            discovered = discover_agy_files(agy_root)
            self.assertNotIn(sym_db, discovered)
            self.assertIsNone(agy_file_stat_sig(sym_db))

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=root / "no_cdx",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="Antigravity", now_ts=now)

            s_ok = next(s for s in snap["sessions"] if s["rawId"] == cid_ok)
            t1, t2, t3, t4 = s_ok["turns"]
            # Turn 1: native p20.11 split -> p=4.0, r=7.0, d=3.0, rNative=True
            self.assertTrue(t1["rNative"])
            self.assertAlmostEqual(t1["p"], 4.0, places=2)
            self.assertAlmostEqual(t1["r"], 7.0, places=2)
            self.assertAlmostEqual(t1["d"], 3.0, places=2)
            # Turn 2: Claude-in-AGY with f9=0 still gets native thinking bar from p20.11!
            self.assertTrue(t2["rNative"])
            self.assertEqual(t2["reas"], 0)
            self.assertAlmostEqual(t2["p"], 2.0, places=2)
            self.assertAlmostEqual(t2["r"], 3.5, places=2)
            self.assertAlmostEqual(t2["d"], 2.5, places=2)
            # Turn 3: no p20.11 -> token-ratio fallback (50% of 4.0s = 2.0s), rNative=False
            self.assertFalse(t3["rNative"])
            self.assertAlmostEqual(t3["r"], 2.0, places=2)
            self.assertAlmostEqual(t3["d"], 2.0, places=2)
            # Turn 4: f9+f10!=f3 zeroed thinking_tokens & >2MB payload skipped safely
            self.assertEqual(t4["reas"], 0)
            self.assertFalse(t4["rNative"])
            self.assertAlmostEqual(t4["ttft"], 2.0, places=2)

            # Session B: DB schema drift suppressed native timing & fell back safely to transcript GENERIC duration (5.0s)
            dr_res = parse_agy_file(tr_dr)
            self.assertTrue(all(not c.has_native_timing for c in dr_res.calls))
            self.assertTrue(all(c.ttft_sec is None and c.thinking_sec is None for c in dr_res.calls))
            self.assertAlmostEqual(dr_res.calls[0].duration_sec or 0.0, 5.0, delta=0.2)

    def test_non_native_otps_clamp_removal_and_ttft_cap_relaxation(self) -> None:
        """Relax TTFT<=15s ceiling, remove [0.65x,1.65x] clamp, and leave sparse buckets honestly blank."""
        # 1. Slow-prefill model (TTFT=28.0s > old 15.0s cap, OTPS=60 t/s) now fits cleanly!
        slow_prefill_rows = [
            {"output_tokens": 50 + i * 30, "duration_sec": 28.0 + (50 + i * 30) / 60.0}
            for i in range(40)
        ]
        fit_slow = estimate_ttft_otps(slow_prefill_rows)
        self.assertIsNotNone(fit_slow)
        assert fit_slow is not None
        self.assertAlmostEqual(fit_slow["ttft"], 28.0, delta=0.5)
        self.assertAlmostEqual(fit_slow["otps"], 60.0, delta=2.0)

        # Retry rows must be ignored by estimate_ttft_otps
        retry_polluted = slow_prefill_rows + [
            {"output_tokens": 60, "duration_sec": 175.0, "is_retry": 1} for _ in range(10)
        ]
        fit_clean = estimate_ttft_otps(retry_polluted)
        self.assertIsNotNone(fit_clean)
        assert fit_clean is not None
        self.assertAlmostEqual(fit_clean["ttft"], 28.0, delta=0.5)

        # Absurd intercept (>120s) still rejected
        absurd_rows = [
            {"output_tokens": 50 + i * 30, "duration_sec": 140.0 + (50 + i * 30) / 60.0}
            for i in range(40)
        ]
        self.assertIsNone(estimate_ttft_otps(absurd_rows))

        # 2. Sparse time-series bucket (allow_local_fit=True, 3 calls, NO rolling fit) MUST return None
        #    even when global fit_map has a fit — zero fabricated clamped decode time!
        key = ("Claude Code", "Claude Sonnet 4.6")
        global_fit_map = {key: {"ttft": 2.0, "otps": 80.0, "r": 0.96, "n": 100}}
        sparse_items = [
            {
                "platform": "Claude Code",
                "model_display": "Claude Sonnet 4.6",
                "output_tokens": 400,
                "reasoning_tokens": 0,
                "duration_sec": 25.0,  # slow burst (E2E=16 t/s)
                "ttft_sec": None,
                "has_native_timing": 0,
            }
            for _ in range(3)
        ]
        sparse_otps, sparse_est = _compute_bucket_otps(sparse_items, global_fit_map, allow_local_fit=True)
        self.assertIsNone(sparse_otps)
        self.assertFalse(sparse_est)

        # 3. Rolling-window fit (n>=20 around center_ts) returns exact rolling regression OTPS (no 0.65x..1.65x clamp!)
        now = time.time()
        pool_rows = [
            {
                "ts": now - 3600 + i * 60,
                "platform": "Claude Code",
                "model_display": "Claude Sonnet 4.6",
                "output_tokens": 60 + (i % 12) * 80,
                "reasoning_tokens": 0,
                "duration_sec": 3.0 + (60 + (i % 12) * 80) / 40.0,
                "ttft_sec": None,
                "has_native_timing": 0,
            }
            for i in range(24)
        ]
        rolling_pool = {key: ([float(r["ts"]) for r in pool_rows], pool_rows)}
        roll_otps, roll_est = _compute_bucket_otps(
            sparse_items,
            global_fit_map,
            allow_local_fit=True,
            rolling_pool=rolling_pool,
            center_ts=now - 1800,
            half_window_sec=3600.0,
        )
        self.assertTrue(roll_est)
        self.assertAlmostEqual(roll_otps or 0.0, 40.0, delta=1.5)

        # 4. Rollup summary (allow_local_fit=False) uses pure regression OTPS (80.0), not [0.65x, 1.65x]-clamped 48.5!
        rollup_otps, rollup_est = _compute_bucket_otps(sparse_items, global_fit_map, allow_local_fit=False)
        self.assertTrue(rollup_est)
        self.assertAlmostEqual(rollup_otps or 0.0, 80.0, delta=0.5)

        # 5. End-to-end Claude Code lenBins leaves non-native length-bucket OTPS honestly None while keeping E2E!
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cl_proj = root / "claude" / "projects" / "demo"
            cl_proj.mkdir(parents=True)
            lines = []
            for i in range(24):
                out_t = 60 + (i % 12) * 100
                dur_s = 2.0 + out_t / 60.0
                t_call = now - 3000 + i * 100
                lines.append(json.dumps({"type": "user", "sessionId": "cl-len-1", "timestamp": _iso(t_call - dur_s), "message": {"role": "user", "content": f"q{i}"}}))
                lines.append(json.dumps({"type": "assistant", "sessionId": "cl-len-1", "timestamp": _iso(t_call), "message": {"id": f"m{i}", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 500, "cache_read_input_tokens": 5000, "output_tokens": out_t}, "content": [{"type": "text", "text": "ok"}]}}))
            (cl_proj / "cl-len.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=root / "claude",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="Claude Code", now_ts=now)
            self.assertIsNone(snap["diagnostics"]["lenBins"]["raw"])
            self.assertTrue(any(v is not None for v in snap["diagnostics"]["lenBins"]["e2e"]))


if __name__ == "__main__":
    unittest.main()
