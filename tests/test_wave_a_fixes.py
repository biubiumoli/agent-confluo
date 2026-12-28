"""Targeted regression tests for Wave A (14 backend correctness, security & cache/SQLite fixes)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import struct
import subprocess
import tempfile
import time
import unittest
from unittest import mock

from agent_confluo import cloud_sync as cs_mod
from agent_confluo import otlp_receiver as otlp_mod
from agent_confluo.otlp_receiver import load_claude_otel_timings
from agent_confluo.cache import SCHEMA_VERSION, TelemetryStore, _APP_ID
from agent_confluo.parsers import antigravity as agy_mod
from agent_confluo.parsers import pi_agent as pi_mod
from agent_confluo.parsers import skydive as sky_mod
from agent_confluo.parsers import t3_code as t3_mod
from agent_confluo.parsers.antigravity import _load_conv_db_metadata, load_agy_titles, parse_agy_file
from agent_confluo.parsers.claude_code import parse_claude_file
from agent_confluo.parsers.codex import parse_codex_file
from agent_confluo.parsers.pi_agent import load_pi_sidecar_timings, parse_pi_file
from agent_confluo.server import ConfluoContext


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _pb_varint(n: int) -> bytes:
    out = bytearray()
    v = int(n)
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def _pb_f_varint(fn: int, v: int) -> bytes:
    return _pb_varint((fn << 3) | 0) + _pb_varint(v)


def _pb_f_bytes(fn: int, b: bytes) -> bytes:
    return _pb_varint((fn << 3) | 2) + _pb_varint(len(b)) + b


def _pb_ts(sec: float) -> bytes:
    s_i = int(sec)
    n_i = int(round((sec - s_i) * 1_000_000_000))
    return _pb_f_varint(1, s_i) + (_pb_f_varint(2, n_i) if n_i else b"")


def _pb_dur(sec: float) -> bytes:
    s_i = int(sec)
    n_i = int(round((sec - s_i) * 1_000_000_000))
    return _pb_f_varint(1, s_i) + (_pb_f_varint(2, n_i) if n_i else b"")


def _pb_map_entry(k: str, v: str) -> bytes:
    return _pb_f_bytes(1, k.encode("utf-8")) + _pb_f_bytes(2, v.encode("utf-8"))


def _make_gen_metadata_blob(
    *,
    uncached_in: int,
    cache_read: int,
    output_tokens: int,
    thinking_tokens: int = 0,
    model: str = "gemini-4-neon",
    last_step_index: int | None = None,
    ttft_sec: float | None = None,
    stream_sec: float | None = None,
    request_id: str = "",
    error_msg: str = "",
    retry_count: int = 0,
) -> bytes:
    f1 = b""
    if uncached_in or cache_read or output_tokens or thinking_tokens:
        usage_b = b""
        if uncached_in:
            usage_b += _pb_f_varint(2, uncached_in)
        if output_tokens:
            usage_b += _pb_f_varint(3, output_tokens)
        if cache_read:
            usage_b += _pb_f_varint(5, cache_read)
        if thinking_tokens:
            usage_b += _pb_f_varint(9, thinking_tokens)
            usage_b += _pb_f_varint(10, max(0, output_tokens - thinking_tokens))
        f1 += _pb_f_bytes(4, usage_b)
    if ttft_sec is not None:
        f1 += _pb_f_bytes(11, _pb_dur(ttft_sec))
    if stream_sec is not None:
        f1 += _pb_f_bytes(12, _pb_dur(stream_sec))
    if retry_count > 0:
        f1 += _pb_f_varint(14, retry_count)
    if model:
        f1 += _pb_f_bytes(19, model.encode("utf-8"))
    if last_step_index is not None:
        f1 += _pb_f_bytes(20, _pb_map_entry("last_step_index", str(last_step_index)))
    if request_id:
        f1 += _pb_f_bytes(20, _pb_map_entry("request_id", request_id))
    blob = _pb_f_bytes(1, f1)
    if error_msg:
        blob += _pb_f_bytes(5, error_msg.encode("utf-8"))
    return blob


def _make_step_meta_blob(
    *,
    t1: float,
    t6: float = 0.0,
    t7: float = 0.0,
    t8: float = 0.0,
    model_enum: int = 0,
    uncached_in: int = 0,
    output_tokens: int = 0,
    cache_read: int = 0,
    thinking_tokens: int = 0,
    response_id: str = "",
    origin_cid: str = "",
) -> bytes:
    out = _pb_f_bytes(1, _pb_ts(t1))
    if t6 > 0:
        out += _pb_f_bytes(6, _pb_ts(t6))
    if t7 > 0:
        out += _pb_f_bytes(7, _pb_ts(t7))
    if t8 > 0:
        out += _pb_f_bytes(8, _pb_ts(t8))
    if model_enum or uncached_in or output_tokens or cache_read or thinking_tokens or response_id:
        u = b""
        if model_enum > 0:
            u += _pb_f_varint(1, model_enum)
        if uncached_in:
            u += _pb_f_varint(2, uncached_in)
        if output_tokens:
            u += _pb_f_varint(3, output_tokens)
        if cache_read:
            u += _pb_f_varint(5, cache_read)
        if thinking_tokens:
            u += _pb_f_varint(9, thinking_tokens)
            u += _pb_f_varint(10, max(0, output_tokens - thinking_tokens))
        if response_id:
            u += _pb_f_bytes(11, response_id.encode("utf-8"))
        out += _pb_f_bytes(9, u)
    if origin_cid:
        out += _pb_f_bytes(20, _pb_f_bytes(4, origin_cid.encode("utf-8")))
    return out


def _make_step_payload_thinking_end(sec: float) -> bytes:
    p20 = _pb_f_bytes(11, _pb_dur(sec))
    return _pb_f_bytes(20, p20)


class TestWaveAFixes(unittest.TestCase):
    def setUp(self) -> None:
        t3_mod._T3_MAP_CACHE.clear()
        agy_mod._AGY_TITLES_CACHE.clear()
        pi_mod._PI_SIDECAR_CACHE.clear()
        otlp_mod._OTEL_CACHE.clear()
        cs_mod._CLOUD_SLICE_CACHE.clear()
        cs_mod._CLOUD_TURN_CACHE.clear()

    def tearDown(self) -> None:
        t3_mod._T3_MAP_CACHE.clear()
        agy_mod._AGY_TITLES_CACHE.clear()
        pi_mod._PI_SIDECAR_CACHE.clear()
        otlp_mod._OTEL_CACHE.clear()
        cs_mod._CLOUD_SLICE_CACHE.clear()
        cs_mod._CLOUD_TURN_CACHE.clear()

    # ------------------------------------------------------------------
    # Item 1 (56c908ab): AGY standalone .db error_count, checkpoint_count,
    #                    0-token error/checkpoint records & post-compaction flag
    # ------------------------------------------------------------------
    def test_01_agy_standalone_db_errors_checkpoints_and_compaction(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "standalone-cid-1.db"
            con = sqlite3.connect(str(db_path))
            try:
                con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
                con.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")

                # 0. 0-token error gen_metadata (HTTP 503) before Call 1
                gm0_err = _make_gen_metadata_blob(
                    uncached_in=0, cache_read=0, output_tokens=0,
                    last_step_index=0, error_msg="HTTP 503 overloaded", retry_count=1,
                )
                # 1. Call 1 (step 1) recovered from error
                gm1 = _make_gen_metadata_blob(
                    uncached_in=2000, cache_read=0, output_tokens=400, thinking_tokens=100,
                    model="gemini-4-neon", last_step_index=0, ttft_sec=1.2, stream_sec=3.0, request_id="req-1",
                )
                # 2. Call 2 (step 4) after a 0-token CHECKPOINT at step 2 and a billed CHECKPOINT at step 3
                gm2 = _make_gen_metadata_blob(
                    uncached_in=3000, cache_read=0, output_tokens=500, thinking_tokens=120,
                    model="gemini-4-neon", last_step_index=3, ttft_sec=1.0, stream_sec=2.5, request_id="req-2",
                )
                con.executemany(
                    "INSERT INTO gen_metadata VALUES (?, ?)",
                    [(0, gm0_err), (1, gm1), (2, gm2)],
                )
                con.executemany(
                    "INSERT INTO steps VALUES (?, ?, ?, ?)",
                    [
                        (1, 15, _make_step_meta_blob(t1=now - 300, response_id="resp-1"), None),
                        # 0-token compaction marker step_type=23 (previously dropped!)
                        (2, 23, _make_step_meta_blob(t1=now - 250), None),
                        # Billed compaction summary step_type=23
                        (3, 23, _make_step_meta_blob(
                            t1=now - 240, t8=now - 220, model_enum=1528,
                            uncached_in=5000, cache_read=100_000, output_tokens=3000, thinking_tokens=800,
                            response_id="resp-cp-3",
                        ), None),
                        (4, 15, _make_step_meta_blob(t1=now - 200, response_id="resp-2"), None),
                    ],
                )
                con.commit()
            finally:
                con.close()

            res = parse_agy_file(db_path)
            self.assertFalse(res.io_error)
            self.assertEqual(res.error_count, 1)
            self.assertEqual(res.checkpoint_count, 2)  # Both 0-token AND billed checkpoints counted!
            self.assertEqual(len(res.calls), 3)  # Call 1, billed CHECKPOINT, Call 2
            c1, c_cp, c2 = res.calls
            self.assertTrue(c1.is_retry, "Call following 0-token error must be marked is_retry=True")
            self.assertTrue(bool(c1.error_kind))
            self.assertEqual(c_cp.cmd, "checkpoint")
            self.assertFalse(c_cp.is_compaction)
            self.assertTrue(c2.is_compaction, "Post-checkpoint call must have is_compaction=True")

    # ------------------------------------------------------------------
    # Item 2 (12a6971f): AGY >256 KB oversized PLANNER_RESPONSE/CHECKPOINT
    #                    + transcript mode include_checkpoint_steps=True without dup billing
    # ------------------------------------------------------------------
    def test_02_agy_oversized_planner_checkpoint_and_db_checkpoint_recovery_no_dup(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            agy_root = Path(td) / "agy"
            cid = "agy-ov-12a6"
            tpath = agy_root / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
            tpath.parent.mkdir(parents=True)
            conv_db = agy_root / "conversations" / f"{cid}.db"
            conv_db.parent.mkdir(parents=True)

            big_pad = "Z" * 280_000
            # Oversized PLANNER_RESPONSE (step 1) + oversized billed CHECKPOINT (step 2) + normal PLANNER_RESPONSE (step 4)
            # Step 3 is a billed CHECKPOINT ONLY in sibling .db (omitted from transcript.jsonl)
            # Step 2 is ALSO in sibling .db -> must NOT be double-billed!
            line1 = json.dumps({
                "type": "PLANNER_RESPONSE",
                "step_index": 1,
                "created_at": _iso(now - 300),
                "model": "gemini-4-neon",
                "input_tokens": 1200,
                "cache_read_tokens": 4800,
                "output_tokens": 350,
                "thinking_tokens": 90,
                "duration_seconds": 4.5,
                "tool_calls": [{"name": "write_file", "arguments": {"body": big_pad}}],
            })
            line2 = json.dumps({
                "type": "CHECKPOINT",
                "step_index": 2,
                "created_at": _iso(now - 240),
                "model": "gemini-4-neon",
                "input_tokens": 600,
                "cache_read_tokens": 20_000,
                "output_tokens": 900,
                "summary": big_pad,
            })
            line3 = json.dumps({
                "type": "PLANNER_RESPONSE",
                "step_index": 4,
                "created_at": _iso(now - 180),
                "model": "gemini-4-neon",
                "input_tokens": 1500,
                "cache_read_tokens": 0,
                "output_tokens": 220,
            })
            self.assertGreater(len(line1), 262_144)
            self.assertGreater(len(line2), 262_144)
            tpath.write_text("\n".join([line1, line2, line3]) + "\n", encoding="utf-8")

            con = sqlite3.connect(str(conv_db))
            try:
                con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
                con.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")
                con.executemany(
                    "INSERT INTO steps VALUES (?, ?, ?, ?)",
                    [
                        (1, 15, _make_step_meta_blob(t1=now - 300, response_id="resp-ov-1"), None),
                        # Same step 2 already in transcript -> must NOT duplicate!
                        (2, 23, _make_step_meta_blob(
                            t1=now - 240, t8=now - 230, model_enum=1528,
                            uncached_in=600, cache_read=20_000, output_tokens=900, thinking_tokens=200,
                            response_id="resp-cp-2",
                        ), None),
                        # Missing from transcript -> MUST be recovered once from .db!
                        (3, 23, _make_step_meta_blob(
                            t1=now - 210, t8=now - 202, model_enum=1528,
                            uncached_in=700, cache_read=25_000, output_tokens=1100, thinking_tokens=300,
                            response_id="resp-cp-3",
                        ), None),
                        (4, 15, _make_step_meta_blob(t1=now - 180, response_id="resp-ov-4"), None),
                    ],
                )
                con.commit()
            finally:
                con.close()

            res = parse_agy_file(tpath)
            self.assertEqual(len(res.calls), 4)  # step 1 (ov), step 2 (ov cp, NOT dup), step 3 (.db cp), step 4
            self.assertEqual(res.checkpoint_count, 2)
            self.assertEqual(res.calls[0].uncached_input, 1200)
            self.assertEqual(res.calls[0].output_tokens, 350)
            self.assertEqual(res.calls[0].cmd, "write_file")
            self.assertEqual(res.calls[1].cmd, "checkpoint")
            self.assertEqual(res.calls[1].output_tokens, 900)
            self.assertEqual(res.calls[1].dedup_key, "ag:resp-cp-2")
            self.assertEqual(res.calls[2].cmd, "checkpoint")
            self.assertEqual(res.calls[2].output_tokens, 1100)
            self.assertEqual(res.calls[2].dedup_key, "ag:resp-cp-3")
            self.assertTrue(res.calls[3].is_compaction)

    # ------------------------------------------------------------------
    # Item 3 (dbf67d5d): AGY _load_conv_db_metadata multi-attempt bucket per step
    # ------------------------------------------------------------------
    def test_03_agy_conv_db_metadata_multi_attempt_same_step_index(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "fork-cid.db"
            con = sqlite3.connect(str(db_path))
            try:
                con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
                con.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")
                # Two generation attempts sharing last_step_index=4 (step 5): retry attempt + final attempt
                gm_a = _make_gen_metadata_blob(
                    uncached_in=1000, cache_read=5000, output_tokens=100,
                    last_step_index=4, ttft_sec=1.0, stream_sec=2.0, request_id="req-a",
                )
                gm_b = _make_gen_metadata_blob(
                    uncached_in=1000, cache_read=5000, output_tokens=450,
                    last_step_index=4, ttft_sec=1.5, stream_sec=4.0, request_id="req-b",
                )
                con.executemany("INSERT INTO gen_metadata VALUES (?, ?)", [(0, gm_a), (1, gm_b)])
                con.execute(
                    "INSERT INTO steps VALUES (?, ?, ?, ?)",
                    (
                        5,
                        15,
                        _make_step_meta_blob(
                            t1=now - 60, t6=now - 58.5, t7=now - 54.5,
                            response_id="resp-final-5", origin_cid="parent-cid-origin",
                        ),
                        _make_step_payload_thinking_end(3.0),
                    ),
                )
                con.commit()
            finally:
                con.close()

            by_step, ordered, _, _ = _load_conv_db_metadata(db_path, root=db_path.parent)
            self.assertEqual(len(ordered), 2)
            self.assertIn(5, by_step)
            self.assertIsInstance(by_step[5], list)
            self.assertEqual(len(by_step[5]), 2, "Earlier retry attempt must NOT be overwritten")
            self.assertEqual(by_step[5][0]["request_id"], "req-a")
            self.assertEqual(by_step[5][1]["request_id"], "req-b")
            # Both attempts inherit fork origin_cid; final attempt carries step response_id & thinking_end_sec
            self.assertEqual(by_step[5][0].get("origin_cid"), "parent-cid-origin")
            self.assertEqual(by_step[5][1].get("origin_cid"), "parent-cid-origin")
            self.assertEqual(by_step[5][1].get("response_id"), "resp-final-5")
            self.assertAlmostEqual(float(by_step[5][1].get("thinking_end_sec") or 0.0), 3.0, places=2)

    # ------------------------------------------------------------------
    # Item 4 (4e8b7ea3): Claude Code streaming thinking accumulation & final cap
    # ------------------------------------------------------------------
    def test_04_claude_streaming_thinking_accumulation_and_resume_parity(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "sess-think.jsonl"
            chunk1 = {
                "type": "assistant",
                "sessionId": "sess-think",
                "timestamp": _iso(now - 30),
                "message": {
                    "id": "msg_think_0001",
                    "role": "assistant",
                    "model": "claude-opus-4-6",
                    "usage": {"input_tokens": 500, "cache_read_input_tokens": 2000, "output_tokens": 1},
                    "content": [{"type": "thinking", "thinking": "A" * 720}],
                },
            }
            chunk2 = {
                "type": "assistant",
                "sessionId": "sess-think",
                "timestamp": _iso(now - 25),
                "message": {
                    "id": "msg_think_0001",
                    "role": "assistant",
                    "model": "claude-opus-4-6",
                    "usage": {"input_tokens": 500, "cache_read_input_tokens": 2000, "output_tokens": 10},
                    "content": [{"type": "thinking", "thinking": "B" * 360}],
                },
            }
            chunk3 = {
                "type": "assistant",
                "sessionId": "sess-think",
                "timestamp": _iso(now - 20),
                "message": {
                    "id": "msg_think_0001",
                    "role": "assistant",
                    "model": "claude-opus-4-6",
                    "usage": {"input_tokens": 500, "cache_read_input_tokens": 2000, "output_tokens": 500},
                    "content": [{"type": "text", "text": "Final answer."}],
                },
            }
            # Incremental parse across chunk 1 -> chunks 2+3 via resume_state
            f.write_text(json.dumps(chunk1) + "\n", encoding="utf-8")
            state1: dict = {}
            res_part = parse_claude_file(f, out_state=state1)
            self.assertEqual(res_part.calls[0].reasoning_tokens, 0)  # capped by partial out=1
            self.assertEqual(state1["msg_map"]["msg_think_0001"]["thinking_chars"], 720)

            with f.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(chunk2) + "\n" + json.dumps(chunk3) + "\n")
            state2: dict = {}
            res_inc = parse_claude_file(f, resume_state=state1, out_state=state2)
            res_cold = parse_claude_file(f)

            # 1080 chars / 3.6 = 300 tokens <= int(500 * 0.78) = 390
            self.assertEqual(res_cold.calls[0].reasoning_tokens, 300)
            self.assertEqual(res_inc.calls[0].reasoning_tokens, 300)
            self.assertEqual(res_inc.calls[0].output_tokens, 500)

    # ------------------------------------------------------------------
    # Item 5 (c66b1be4): Codex token_count duplicate dedup vs resume counter reset
    # ------------------------------------------------------------------
    def test_05_codex_token_count_resume_reset_vs_duplicate_snapshot(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "rollout-2026-12-20-11111111-2222-3333-4444-555555555555.jsonl"
            sid = "11111111-2222-3333-4444-555555555555"

            def _tc(ts_off: float, tot_in: int, tot_out: int, last_in: int, last_out: int) -> dict:
                return {
                    "timestamp": _iso(now + ts_off),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "info": {
                            "total_token_usage": {
                                "input_tokens": tot_in,
                                "output_tokens": tot_out,
                                "total_tokens": tot_in + tot_out,
                            },
                            "last_token_usage": {
                                "input_tokens": last_in,
                                "cached_input_tokens": 0,
                                "output_tokens": last_out,
                                "total_tokens": last_in + last_out,
                            },
                        },
                    },
                }

            part1 = [
                {"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": sid}},
                _tc(-290, 10000, 500, 10000, 500),  # Turn 1 (accepted)
                _tc(-289, 10000, 500, 10000, 500),  # Same-process duplicate (MUST drop!)
                _tc(-280, 25000, 1200, 15000, 700),  # Turn 2 (accepted)
                _tc(-279, 25000, 1200, 15000, 700),  # Same-process duplicate (MUST drop!)
            ]
            # Process 2 resumes WITHOUT second session_meta (implicit counter reset) + duplicate + next turn
            # Process 3 resumes WITH second session_meta and exact same total as previous single turn
            part2 = [
                _tc(-200, 4000, 200, 4000, 200),  # Turn 3 (implicit reset -> MUST accept!)
                _tc(-199, 4000, 200, 4000, 200),  # Duplicate in Process 2 (MUST drop!)
                _tc(-190, 9000, 500, 5000, 300),  # Turn 4 (monotonic advance -> accept!)
                {"timestamp": _iso(now - 100), "type": "session_meta", "payload": {"id": sid}},
                _tc(-90, 9000, 500, 9000, 500),   # Turn 5 (explicit reset, tot==last_tot==prev -> MUST accept!)
                _tc(-89, 9000, 500, 9000, 500),   # Duplicate in Process 3 (MUST drop!)
            ]
            f.write_text("\n".join(json.dumps(x) for x in part1) + "\n", encoding="utf-8")
            st1: dict = {}
            r1 = parse_codex_file(f, out_state=st1)
            self.assertEqual([c.output_tokens for c in r1.calls], [500, 700])

            with f.open("a", encoding="utf-8") as fh:
                fh.write("\n".join(json.dumps(x) for x in part2) + "\n")
            r_inc = parse_codex_file(f, resume_state=st1, out_state={})
            r_cold = parse_codex_file(f)

            self.assertEqual([c.output_tokens for c in r_cold.calls], [500, 700, 200, 300, 500])
            self.assertEqual([c.output_tokens for c in r_inc.calls], [500, 700, 200, 300, 500])

    # ------------------------------------------------------------------
    # Item 6 (da7f73d7): Oversized (>256 KB) JSONL top-level "type" detection
    #                    with sorted keys & nested content-block "type" fields
    # ------------------------------------------------------------------
    def test_06_oversized_jsonl_top_level_type_with_sorted_keys_and_nested_types(self) -> None:
        now = time.time()
        pad = "X" * 280_000
        with tempfile.TemporaryDirectory() as td:
            # Claude Code: sort_keys=True puts "message" (with nested "type":"tool_use" & "input":{"type":"system"})
            # BEFORE top-level "type":"assistant" at the end of the line!
            cl_f = Path(td) / "cl-sorted.jsonl"
            cl_obj = {
                "cwd": "/tmp/sorted",
                "message": {
                    "content": [
                        {"input": {"content": pad, "type": "system"}, "name": "Write", "type": "tool_use"},
                    ],
                    "id": "msg_sorted_0001",
                    "model": "claude-opus-4-6",
                    "role": "assistant",
                    "usage": {"input_tokens": 1100, "cache_read_input_tokens": 9000, "output_tokens": 420},
                },
                "requestId": "req_sorted_0001",
                "sessionId": "cl-sorted",
                "timestamp": _iso(now - 60),
                "type": "assistant",
            }
            cl_line = json.dumps(cl_obj, sort_keys=True)
            self.assertGreater(len(cl_line), 262_144)
            cl_f.write_text(cl_line + "\n", encoding="utf-8")
            cl_res = parse_claude_file(cl_f)
            self.assertEqual(len(cl_res.calls), 1)
            self.assertEqual(cl_res.calls[0].uncached_input, 1100)
            self.assertEqual(cl_res.calls[0].cache_read_tokens, 9000)
            self.assertEqual(cl_res.calls[0].output_tokens, 420)
            self.assertEqual(cl_res.calls[0].cmd, "Write")

            # Pi Agent: sort_keys=True puts "message" (with nested "type":"toolCall" & "arguments":{"type":"session"})
            # BEFORE top-level "type":"message" at the end of the line!
            pi_f = Path(td) / "pi-sorted.jsonl"
            pi_hdr = json.dumps({"type": "session", "id": "pi-sorted", "timestamp": _iso(now - 90)})
            pi_obj = {
                "id": "entry_sorted_1",
                "message": {
                    "content": [
                        {"arguments": {"body": pad, "type": "session"}, "name": "edit_file", "type": "toolCall"},
                    ],
                    "durationMs": 3200,
                    "model": "claude-sonnet-4-6",
                    "role": "assistant",
                    "usage": {"input": 800, "cacheRead": 4000, "output": 260, "cost": {"total": 0.02}},
                },
                "timestamp": _iso(now - 50),
                "type": "message",
            }
            pi_line = json.dumps(pi_obj, sort_keys=True)
            self.assertGreater(len(pi_line), 262_144)
            pi_f.write_text(pi_hdr + "\n" + pi_line + "\n", encoding="utf-8")
            pi_res = parse_pi_file(pi_f)
            self.assertEqual(len(pi_res.calls), 1)
            self.assertEqual(pi_res.calls[0].uncached_input, 800)
            self.assertEqual(pi_res.calls[0].cache_read_tokens, 4000)
            self.assertEqual(pi_res.calls[0].output_tokens, 260)
            self.assertEqual(pi_res.calls[0].cmd, "edit_file")

    # ------------------------------------------------------------------
    # Item 7 (63414f03): Deleting canonical dedup file restores surviving
    #                    fork/sample calls and matches cold rebuild
    # ------------------------------------------------------------------
    def test_07_removed_dedup_file_restores_surviving_fork_matching_cold_rebuild(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cl_proj = root / "claude" / "projects" / "dedup"
            cl_proj.mkdir(parents=True)
            parent_f = cl_proj / "parent.jsonl"
            fork_f = cl_proj / "fork.jsonl"

            shared_turn = {
                "type": "assistant",
                "sessionId": "parent",
                "requestId": "req_shared_del_01",
                "timestamp": _iso(now - 300),
                "message": {
                    "id": "msg_shared_del_0001",
                    "role": "assistant",
                    "model": "claude-sonnet-4-6",
                    "usage": {"input_tokens": 1000, "cache_read_input_tokens": 5000, "output_tokens": 250},
                    "content": [{"type": "text", "text": "shared"}],
                },
            }
            fork_only = {
                "type": "assistant",
                "sessionId": "fork",
                "requestId": "req_fork_only_02",
                "timestamp": _iso(now - 200),
                "message": {
                    "id": "msg_fork_only_0002",
                    "role": "assistant",
                    "model": "claude-sonnet-4-6",
                    "usage": {"input_tokens": 600, "cache_read_input_tokens": 6000, "output_tokens": 180},
                    "content": [{"type": "text", "text": "fork"}],
                },
            }
            parent_f.write_text(json.dumps(shared_turn) + "\n", encoding="utf-8")
            fork_f.write_text(
                json.dumps({**shared_turn, "sessionId": "fork", "forkedFrom": "parent"}) + "\n"
                + json.dumps(fork_only) + "\n",
                encoding="utf-8",
            )

            store_inc = TelemetryStore(
                cache_dir=root / "cache_inc",
                agy_root=root / "na", codex_root=root / "nc", claude_root=root / "claude", pi_root=root / "np",
                t3_db_paths=[],
            )
            store_inc.sync()
            # Initially: parent owns shared_turn, fork owns fork_only (2 calls total)
            con = store_inc._connect(readonly=True)
            rows_before = con.execute("SELECT session_id, output_tokens, dedup_key FROM calls ORDER BY ts ASC").fetchall()
            con.close()
            self.assertEqual([(r[0], r[1]) for r in rows_before], [("parent", 250), ("fork", 180)])

            # Delete canonical parent file without touching fork's mtime/size!
            parent_f.unlink()
            store_inc.sync()

            # Compare incremental cache against a fresh cold rebuild on the surviving fork!
            store_cold = TelemetryStore(
                cache_dir=root / "cache_cold",
                agy_root=root / "na", codex_root=root / "nc", claude_root=root / "claude", pi_root=root / "np",
                t3_db_paths=[],
            )
            store_cold.sync()

            con_i = store_inc._connect(readonly=True)
            con_c = store_cold._connect(readonly=True)
            try:
                rows_inc = [tuple(r) for r in con_i.execute(
                    "SELECT session_id, output_tokens, dedup_key FROM calls ORDER BY ts ASC"
                ).fetchall()]
                rows_cold = [tuple(r) for r in con_c.execute(
                    "SELECT session_id, output_tokens, dedup_key FROM calls ORDER BY ts ASC"
                ).fetchall()]
            finally:
                con_i.close()
                con_c.close()
                store_inc.close()
                store_cold.close()

            self.assertEqual(rows_inc, rows_cold)
            self.assertEqual(len(rows_inc), 2)
            self.assertEqual([r[0] for r in rows_inc], ["fork", "fork"])
            self.assertEqual([r[1] for r in rows_inc], [250, 180])

    # ------------------------------------------------------------------
    # Item 8 (c22d62b5): Skydive DBs advance aux_revision; cloud quota refresh
    #                    fast-path preserved w/o Skydive & parity maintained w/ Skydive
    # ------------------------------------------------------------------
    def test_08_skydive_aux_revision_and_cloud_quota_refresh_parity(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "20"
            cdx_dir.mkdir(parents=True)
            resets_at = int(now + 5 * 86400)
            cdx_f = cdx_dir / "rollout-2026-12-20-sky.jsonl"
            cdx_f.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 600), "type": "session_meta", "payload": {"id": "cdx-sky-1", "cwd": "/tmp/d"}},
                        {"timestamp": _iso(now - 595), "type": "turn_context", "payload": {"model": "gpt-6.2-astra"}},
                        {
                            "timestamp": _iso(now - 590),
                            "type": "event_msg",
                            "payload": {
                                "type": "token_count",
                                "info": {
                                    "total_token_usage": {"input_tokens": 5000, "output_tokens": 200, "total_tokens": 5200},
                                    "last_token_usage": {"input_tokens": 5000, "cached_input_tokens": 4000, "output_tokens": 200, "total_tokens": 5200},
                                },
                                "rate_limits": {
                                    "limit_id": "codex",
                                    "plan_type": "prolite",
                                    "primary": {"used_percent": 20.0, "window_minutes": 10080, "resets_at": resets_at},
                                },
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            sky_root = root / "skydive"
            sky_db = sky_root / "Tasks" / "task1" / "primary.sqlite3"
            sky_db.parent.mkdir(parents=True)
            scon = sqlite3.connect(str(sky_db))
            scon.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, record BLOB, wire_bytes INTEGER)")
            scon.execute("CREATE TABLE history_items (id TEXT PRIMARY KEY, kind TEXT, created REAL, expires_at REAL, revision INTEGER, record BLOB)")
            run_start = now - 4000.0
            scon.execute(
                "INSERT INTO tasks VALUES (1, ?, 10)",
                (json.dumps({"id": "t1", "title": "Skydive run 1", "created_at": run_start}).encode("utf-8"),),
            )
            scon.execute(
                "INSERT INTO history_items VALUES ('h1', 'command', ?, ?, 1, ?)",
                (run_start, run_start + 86400, json.dumps({"task_ids": ["t1"]}).encode("utf-8")),
            )
            scon.execute(
                "INSERT INTO history_items VALUES ('h2', 'command', ?, ?, 1, ?)",
                (run_start + 1800.0, run_start + 86400, json.dumps({"task_ids": ["t1"]}).encode("utf-8")),
            )
            scon.commit()
            scon.close()

            # Part A: Store with disabled skydive_root ignores Skydive; enabled skydive_root advances aux_revision!
            store_disabled = TelemetryStore(
                cache_dir=root / "c_dis",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[],
            )
            store_disabled.sync()
            aux_dis_1 = store_disabled.aux_revision

            store_sky = TelemetryStore(
                cache_dir=root / "c_sky",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[], skydive_root=sky_root,
            )
            store_sky.sync()
            aux_sky_1 = store_sky.aux_revision

            # Mutate Skydive DB with a new history item
            scon2 = sqlite3.connect(str(sky_db))
            scon2.execute(
                "INSERT INTO history_items VALUES ('h3', 'command', ?, ?, 2, ?)",
                (run_start + 3600.0, run_start + 86400, json.dumps({"task_ids": ["t1"]}).encode("utf-8")),
            )
            scon2.commit()
            scon2.close()

            store_disabled.sync()
            self.assertEqual(store_disabled.aux_revision, aux_dis_1, "Disabled skydive_root must not advance aux_revision")
            store_sky.sync()
            self.assertGreater(store_sky.aux_revision, aux_sky_1, "Skydive DB write must advance aux_revision")

            # Part B: Cloud quota refresh parity when Skydive IS active vs 1-root-slice fast path when absent
            # (1) Without Skydive: quota_rev bump rebuilds ONLY 1 root slice
            ctx_no_sky = ConfluoContext(store=store_disabled, demo=False)
            cs_mod.build_cloud_packs(ctx_no_sky)
            orig_get_dict = ctx_no_sky.get_snapshot_dict
            calls_no_sky = 0

            def _count_no_sky(*args, **kwargs):
                nonlocal calls_no_sky
                calls_no_sky += 1
                return orig_get_dict(*args, **kwargs)

            ctx_no_sky._quota_rev += 1
            with mock.patch.object(ctx_no_sky, "get_snapshot_dict", side_effect=_count_no_sky):
                cs_mod.build_cloud_packs(ctx_no_sky)
            self.assertEqual(calls_no_sky, 1, "Without Skydive, quota refresh must keep 1-root-slice fast path")

            # (2) With Skydive: when quota plan changes (prolite -> pro200), warm build MUST match cold rebuild 100%!
            ctx_sky = ConfluoContext(store=store_sky, demo=False)
            cs_mod.build_cloud_packs(ctx_sky)
            # Change Codex quota plan via quota cache (simulating quota refresh changing weeklyRefH 5.4h -> 10.0h)
            with mock.patch.object(
                store_sky,
                "get_latest_codex_rate_limits",
                return_value=(
                    {"limit_id": "codex", "plan_type": "pro200", "primary": {"used_percent": 40.0, "window_minutes": 10080, "resets_at": resets_at}},
                    now,
                ),
            ):
                ctx_sky._quota_rev += 1
                _, entries_warm, _ = cs_mod._build_cloud_snapshot_bundle(ctx_sky)
                cs_mod._CLOUD_SLICE_CACHE.clear()
                _, entries_cold, _ = cs_mod._build_cloud_snapshot_bundle(ctx_sky)
            self.assertEqual(set(entries_warm.keys()), set(entries_cold.keys()))
            mismatches = [k for k in entries_warm if entries_warm[k][1] != entries_cold[k][1]]
            self.assertEqual(mismatches, [], f"Skydive quota refresh warm slices drifted vs cold rebuild: {mismatches}")

            store_disabled.close()
            store_sky.close()

    # ------------------------------------------------------------------
    # Item 9 (7e971ac5): _save_pushed_hashes symlink refusal, 0o600, atomic & cleanup
    # ------------------------------------------------------------------
    def test_09_save_pushed_hashes_symlink_refusal_mode_0600_and_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # 1. Symlink target must be refused and left untouched
            victim = root / "victim.txt"
            victim.write_text("DO_NOT_OVERWRITE", encoding="utf-8")
            sym = root / "state_link.json"
            sym.symlink_to(victim)
            cs_mod._save_pushed_hashes(sym, "example.com", {"pack:snaps": "abc"})
            self.assertEqual(victim.read_text(encoding="utf-8"), "DO_NOT_OVERWRITE")
            self.assertEqual(cs_mod._load_pushed_hashes(sym, "example.com"), {})

            # 2. Normal atomic write creates 0o600 file and calls fsync + replace with zero stray temps
            state_p = root / "sub" / "pushed_hashes.json"
            with mock.patch("agent_confluo.cloud_sync.os.fsync", wraps=os.fsync) as m_fsync:
                cs_mod._save_pushed_hashes(state_p, "example.com", {"pack:snaps": "deadbeef"})
                self.assertGreaterEqual(m_fsync.call_count, 1)
            self.assertTrue(state_p.is_file())
            if os.name != "nt":
                self.assertEqual(stat.S_IMODE(state_p.stat().st_mode), 0o600)
            self.assertEqual(cs_mod._load_pushed_hashes(state_p, "example.com"), {"pack:snaps": "deadbeef"})
            self.assertEqual(list(state_p.parent.glob("*.tmp")), [])

            # 3. Failure during os.replace cleans up unique temp file
            with mock.patch("agent_confluo.cloud_sync.os.replace", side_effect=OSError("boom")):
                cs_mod._save_pushed_hashes(state_p, "example.com", {"pack:snaps": "newval"})
            self.assertEqual(list(state_p.parent.glob("*.tmp")), [])
            self.assertEqual(cs_mod._load_pushed_hashes(state_p, "example.com"), {"pack:snaps": "deadbeef"})

    # ------------------------------------------------------------------
    # Item 10 (2ea15b2a): Skydive LocalInputStatistics symlink containment
    # ------------------------------------------------------------------
    def test_10_skydive_activity_db_symlink_escape_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            outside = root / "outside_secret"
            outside.mkdir()
            secret_db = outside / "activity.sqlite3"
            con = sqlite3.connect(str(secret_db))
            con.execute("CREATE TABLE activity (local_hour TEXT, metric TEXT, total REAL)")
            con.execute("INSERT INTO activity VALUES ('2026-12-26T10', 'clicks', 999.0)")
            con.commit()
            con.close()

            sky_root = root / "skydive"
            sky_root.mkdir()
            # Symlink LocalInputStatistics -> outside_secret (leaf activity.sqlite3 is NOT a symlink!)
            (sky_root / "LocalInputStatistics").symlink_to(outside)

            self.assertIsNone(sky_mod.default_skydive_activity_db(sky_root))
            self.assertIsNone(sky_mod._read_activity_sqlite_ro(sky_root / "LocalInputStatistics" / "activity.sqlite3", root=sky_root))
            self.assertEqual(sky_mod._load_skydive_activity_hours(sky_root), {})

    # ------------------------------------------------------------------
    # Item 11 (4b773620): Worker verifyAccessJwt rejects null/array/primitive
    #                     header or payload and non-string kid with 401 (not 503)
    # ------------------------------------------------------------------
    def test_11_worker_jwt_null_primitive_array_returns_401_not_503(self) -> None:
        node_bin = shutil.which("node")
        if not node_bin:
            self.skipTest("node not available in PATH")
        worker_path = Path(__file__).resolve().parent.parent / "deploy" / "cloudflare" / "worker.mjs"
        node_script = r"""
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const worker = (await import(pathToFileURL(process.argv[1]).href)).default;
const b64u = (v) => Buffer.from(JSON.stringify(v)).toString("base64url");
const env = {
  CONFLUO_KV: { get: async () => null },
  ACCESS_TEAM_DOMAIN: "https://team.cloudflareaccess.com",
  ACCESS_AUD: "aud-wave-a",
  SYNC_TOKEN: "secret-token",
};
const badJwts = [
  `${b64u(null)}.${b64u({ exp: 9999999999 })}.c2ln`,
  `${b64u({ alg: "RS256", kid: "k1" })}.${b64u(null)}.c2ln`,
  `${b64u(null)}.${b64u(null)}.c2ln`,
  `${b64u([])}.${b64u({})}.c2ln`,
  `${b64u({ alg: "RS256", kid: "k1" })}.${b64u([])}.c2ln`,
  `${b64u("str")}.${b64u(123)}.c2ln`,
  `${b64u({ alg: "RS256", kid: 12345 })}.${b64u({ exp: 9999999999, iss: env.ACCESS_TEAM_DOMAIN, aud: [env.ACCESS_AUD] })}.c2ln`,
  `${b64u({ alg: "RS256", kid: ["k1"] })}.${b64u({ exp: 9999999999, iss: env.ACCESS_TEAM_DOMAIN, aud: [env.ACCESS_AUD] })}.c2ln`,
];
for (const jwt of badJwts) {
  const req = new Request("https://confluo.example.com/api/meta", {
    headers: { "Cf-Access-Jwt-Assertion": jwt },
  });
  const resp = await worker.fetch(req, env);
  assert.equal(resp.status, 401, `expected 401 for malformed JWT ${jwt}, got ${resp.status}`);
  const body = await resp.json();
  assert.equal(body.error, "unauthorized");
}
console.log("WORKER_JWT_401_OK");
"""
        proc = subprocess.run(
            [node_bin, "--input-type=module", "-e", node_script, str(worker_path)],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"node failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}")
        self.assertIn("WORKER_JWT_401_OK", proc.stdout)

    # ------------------------------------------------------------------
    # Item 12 (6bf7dcbe): SCHEMA_VERSION=20, atomic v19->v20 upgrade,
    #                     and EXPLAIN QUERY PLAN verification of all new indexes
    # ------------------------------------------------------------------
    def test_12_schema_v20_upgrade_and_explain_query_plan_indexes(self) -> None:
        self.assertEqual(SCHEMA_VERSION, 20)
        with tempfile.TemporaryDirectory() as td:
            cache_dir = Path(td) / "cache"
            cache_dir.mkdir()
            db_path = cache_dir / "index.sqlite"

            # Create a legacy v19 database
            con = sqlite3.connect(str(db_path))
            con.execute(f"PRAGMA application_id = {_APP_ID}")
            con.execute("PRAGMA user_version = 19")
            con.execute("CREATE TABLE indexed_files (file_path TEXT PRIMARY KEY, platform TEXT NOT NULL, mtime_ns INTEGER NOT NULL, size_bytes INTEGER NOT NULL, error_count INTEGER NOT NULL DEFAULT 0, checkpoint_count INTEGER NOT NULL DEFAULT 0, rate_limit_json TEXT, rate_limit_ts REAL NOT NULL DEFAULT 0)")
            con.execute("CREATE TABLE sessions (platform TEXT NOT NULL, session_id TEXT NOT NULL, file_path TEXT NOT NULL, title TEXT NOT NULL, client TEXT NOT NULL DEFAULT 'native', cwd TEXT NOT NULL DEFAULT '', originator TEXT NOT NULL DEFAULT '', updated_ts REAL NOT NULL DEFAULT 0, extra_tag TEXT NOT NULL DEFAULT '', parent_session_id TEXT NOT NULL DEFAULT '', role_label TEXT NOT NULL DEFAULT '', PRIMARY KEY (platform, session_id))")
            con.execute("CREATE TABLE calls (platform TEXT NOT NULL, session_id TEXT NOT NULL, call_id TEXT NOT NULL, file_path TEXT NOT NULL, ts REAL NOT NULL, model_raw TEXT NOT NULL, model_display TEXT NOT NULL, model_sub TEXT NOT NULL, client TEXT NOT NULL DEFAULT 'native', uncached_input INTEGER NOT NULL, cache_read INTEGER NOT NULL, cache_write INTEGER NOT NULL, output_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, total_input INTEGER NOT NULL, total_tokens INTEGER NOT NULL, cost_usd REAL NOT NULL, saved_usd REAL NOT NULL, duration_sec REAL, ttft_sec REAL, tool_sec REAL NOT NULL DEFAULT 0, gap_sec REAL NOT NULL DEFAULT 0, cmd TEXT NOT NULL DEFAULT 'step', is_error INTEGER NOT NULL DEFAULT 0, is_retry INTEGER NOT NULL DEFAULT 0, is_compaction INTEGER NOT NULL DEFAULT 0, has_native_timing INTEGER NOT NULL DEFAULT 0, turn_index INTEGER NOT NULL DEFAULT 1, retry_count INTEGER NOT NULL DEFAULT 0, decode_sec REAL, thinking_sec REAL, error_kind TEXT NOT NULL DEFAULT '', error_summary TEXT NOT NULL DEFAULT '', dedup_key TEXT NOT NULL DEFAULT '', dedup_rank INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (platform, call_id))")
            con.commit()
            con.close()

            store = TelemetryStore(
                cache_dir=cache_dir,
                agy_root=Path(td) / "na", codex_root=Path(td) / "nc", claude_root=Path(td) / "nl", pi_root=Path(td) / "np",
                t3_db_paths=[],
            )
            rcon = store._connect(readonly=True)
            try:
                self.assertEqual(rcon.execute("PRAGMA user_version").fetchone()[0], 20)
                plans = {
                    "sessions_file": " ".join(
                        r[3] for r in rcon.execute("EXPLAIN QUERY PLAN SELECT platform, session_id FROM sessions WHERE file_path = ?", ("/a",)).fetchall()
                    ),
                    "calls_ts_turn": " ".join(
                        r[3] for r in rcon.execute("EXPLAIN QUERY PLAN SELECT ts, turn_index FROM calls WHERE ts >= ? AND ts < ? ORDER BY ts ASC, turn_index ASC", (1.0, 2.0)).fetchall()
                    ),
                    "calls_client_ts_turn": " ".join(
                        r[3] for r in rcon.execute("EXPLAIN QUERY PLAN SELECT ts, turn_index FROM calls WHERE ts >= ? AND ts < ? AND client = ? ORDER BY ts ASC, turn_index ASC", (1.0, 2.0, "t3")).fetchall()
                    ),
                    "calls_pf_client_ts": " ".join(
                        r[3] for r in rcon.execute("EXPLAIN QUERY PLAN SELECT ts FROM calls WHERE platform = ? AND client = ? AND ts >= ? AND ts < ?", ("Codex", "t3", 1.0, 2.0)).fetchall()
                    ),
                    "calls_sess_turns": " ".join(
                        r[3] for r in rcon.execute("EXPLAIN QUERY PLAN SELECT * FROM calls WHERE platform = ? AND session_id = ? ORDER BY ts ASC, turn_index ASC", ("Codex", "s1")).fetchall()
                    ),
                    "calls_dedup": " ".join(
                        r[3] for r in rcon.execute(
                            "EXPLAIN QUERY PLAN SELECT dedup_key, file_path, call_id, dedup_rank, ts, session_id "
                            "FROM calls WHERE platform = ? AND dedup_key != '' AND dedup_key IN (?, ?) AND file_path != ?",
                            ("Claude Code", "cl:1", "cl:2", "/b"),
                        ).fetchall()
                    ),
                }
            finally:
                rcon.close()
                store.close()

            self.assertIn("idx_sessions_file", plans["sessions_file"])
            self.assertIn("idx_calls_ts_turn", plans["calls_ts_turn"])
            self.assertNotIn("TEMP B-TREE", plans["calls_ts_turn"])
            self.assertIn("idx_calls_client_ts_turn", plans["calls_client_ts_turn"])
            self.assertNotIn("TEMP B-TREE", plans["calls_client_ts_turn"])
            self.assertIn("idx_calls_pf_client_ts", plans["calls_pf_client_ts"])
            self.assertIn("idx_calls_pf_sess_ts_turn", plans["calls_sess_turns"])
            self.assertNotIn("TEMP B-TREE", plans["calls_sess_turns"])
            self.assertIn("idx_calls_dedup", plans["calls_dedup"])

    # ------------------------------------------------------------------
    # Item 13 (f8e61e3b): Degraded T3 WAL cooldown cache + selective
    #                     _tail_parse_cache invalidation
    # ------------------------------------------------------------------
    def test_13_degraded_t3_wal_cache_cooldown_and_selective_tail_cache_invalidation(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            t3_db = root / "statev2.sqlite"
            con = sqlite3.connect(str(t3_db))
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, title TEXT)")
            con.execute("CREATE TABLE orchestration_v2_projection_provider_sessions (thread_id TEXT, provider_session_id TEXT)")
            con.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('t1', 'T3 Thread 1')")
            con.execute("INSERT INTO orchestration_v2_projection_provider_sessions VALUES ('t1', '11111111-0000-0000-0000-000000000001')")
            con.commit()
            con.close()

            # Simulate an oversized orphan -wal (without -shm) forcing degraded Tier 4 read
            wal_p = t3_db.with_name(f"{t3_db.name}-wal")
            shm_p = t3_db.with_name(f"{t3_db.name}-shm")
            if shm_p.exists():
                shm_p.unlink()
            wal_p.write_bytes(b"\x37\x7f\x06\x82" + b"\x00" * 4096)

            open_calls = 0
            orig_open = t3_mod.open_third_party_sqlite_ro_with_state

            def _counting_degraded_open(path, *, root=None, max_bytes=256 * 1024 * 1024):
                nonlocal open_calls
                open_calls += 1
                # Force max_bytes=1 so the 4 KB orphan -wal triggers degraded Tier 4 read
                return orig_open(path, root=root, max_bytes=1)

            with mock.patch.object(t3_mod, "open_third_party_sqlite_ro_with_state", side_effect=_counting_degraded_open):
                r1 = t3_mod.load_t3_session_state([t3_db])
                r2 = t3_mod.load_t3_session_state([t3_db])
                r3 = t3_mod.load_t3_session_state([t3_db])
                self.assertTrue(r1.opened_ok)
                self.assertFalse(r1.authoritative, "Degraded flag must be preserved")
                self.assertFalse(r2.authoritative, "Cached degraded read must STILL report authoritative=False")
                self.assertEqual(r1.mapping, r2.mapping)
                self.assertEqual(open_calls, 1, "Unchanged degraded T3 WAL must hit cooldown cache (0 extra DB opens)")

                # Cooldown expiry triggers retry even with unchanged orphan-WAL files
                with mock.patch.object(t3_mod, "_T3_DEGRADED_RETRY_COOLDOWN_SEC", -1.0):
                    r_retry = t3_mod.load_t3_session_state([t3_db])
                self.assertFalse(r_retry.authoritative)
                self.assertEqual(open_calls, 2, "Expired cooldown must retry degraded read")

                # Changing -shm immediately invalidates the degraded cache without waiting for cooldown!
                shm_p.write_bytes(b"\x00" * 32768)
                t3_mod.load_t3_session_state([t3_db])
                self.assertEqual(open_calls, 3, "-shm change must invalidate degraded T3 cache immediately")

            # Part B: Selective _tail_parse_cache invalidation in TelemetryStore.sync()
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "20"
            cdx_dir.mkdir(parents=True)
            sid1 = "11111111-0000-0000-0000-000000000001"
            sid2 = "22222222-0000-0000-0000-000000000002"
            f1 = cdx_dir / f"rollout-{sid1}.jsonl"
            f2 = cdx_dir / f"rollout-{sid2}.jsonl"
            for fp, sid in ((f1, sid1), (f2, sid2)):
                fp.write_text(
                    json.dumps({"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": sid}}) + "\n"
                    + json.dumps({"timestamp": _iso(now - 290), "type": "token_usage_record", "payload": {"response_id": f"r_{sid[:4]}_1", "usage": {"input_tokens": 1000, "cached_input_tokens": 500, "output_tokens": 50}}}) + "\n",
                    encoding="utf-8",
                )

            t3_clean_db = root / "statev2_clean.sqlite"
            c_t3 = sqlite3.connect(str(t3_clean_db))
            c_t3.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, title TEXT)")
            c_t3.execute("CREATE TABLE orchestration_v2_projection_provider_sessions (thread_id TEXT, provider_session_id TEXT)")
            c_t3.commit()
            c_t3.close()

            store = TelemetryStore(
                cache_dir=root / "cache_t3",
                agy_root=root / "na", codex_root=root / "codex", claude_root=root / "nl", pi_root=root / "np",
                t3_db_paths=[t3_clean_db],
            )
            store.sync()
            self.assertIn(str(f1), store._tail_parse_cache)
            self.assertIn(str(f2), store._tail_parse_cache)

            # Promote ONLY sid1 in T3 DB -> f1 must be evicted from _tail_parse_cache, while unaffected f2 MUST stay!
            c_t3 = sqlite3.connect(str(t3_clean_db))
            c_t3.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('t1', 'Now T3')")
            c_t3.execute("INSERT INTO orchestration_v2_projection_provider_sessions VALUES ('t1', ?)", (sid1,))
            c_t3.commit()
            c_t3.close()

            store.sync()
            self.assertNotIn(str(f1), store._tail_parse_cache, "Affected session f1 must be evicted on T3 attribution change")
            self.assertIn(str(f2), store._tail_parse_cache, "Unaffected session f2 must retain its tail parse cache!")
            store.close()

    # ------------------------------------------------------------------
    # Item 14 (bd8e86a4): Stat-cached Claude OTLP, Pi sidecars & AGY titles DB
    # ------------------------------------------------------------------
    def test_14_cached_claude_otlp_pi_sidecars_and_agy_titles(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)

            # 1. Claude OTLP timings cache
            otel_p = root / "claude_otel_timings.jsonl"
            otel_p.write_text(
                json.dumps({"ts": now, "session_id": "s1", "request_id": "rq1", "duration_ms": 1500, "output_tokens": 100}) + "\n",
                encoding="utf-8",
            )
            orig_open = Path.open
            otel_opens = 0

            def _count_otel_open(self_p: Path, *args, **kwargs):
                nonlocal otel_opens
                if self_p == otel_p:
                    otel_opens += 1
                return orig_open(self_p, *args, **kwargs)

            with mock.patch.object(Path, "open", _count_otel_open):
                d1 = load_claude_otel_timings(otel_p)
                d2 = load_claude_otel_timings(otel_p)
                self.assertEqual(d1["by_req"]["rq1"]["dur_sec"], 1.5)
                self.assertEqual(d2["by_req"]["rq1"]["dur_sec"], 1.5)
                self.assertEqual(otel_opens, 1, "Unchanged OTLP file must be read once")
            # Append new entry -> immediate cache refresh
            with otel_p.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"ts": now + 1, "session_id": "s1", "request_id": "rq2", "duration_ms": 2500, "output_tokens": 150}) + "\n")
            d3 = load_claude_otel_timings(otel_p)
            self.assertIn("rq2", d3["by_req"])
            self.assertEqual(d3["by_req"]["rq2"]["dur_sec"], 2.5)

            # 2. Pi sidecar timings cache
            pi_root = root / "pi"
            pi_root.mkdir()
            pi_sc = pi_root / "confluo-timing.jsonl"
            pi_sc.write_text(
                json.dumps({"sessionId": "ps1", "entryId": "e1", "ts": now, "ttftMs": 400, "streamMs": 1200, "outputTokens": 80}) + "\n",
                encoding="utf-8",
            )
            pi_opens = 0

            def _count_pi_open(self_p: Path, *args, **kwargs):
                nonlocal pi_opens
                if self_p == pi_sc:
                    pi_opens += 1
                return orig_open(self_p, *args, **kwargs)

            with mock.patch.object(Path, "open", _count_pi_open):
                p1 = load_pi_sidecar_timings(pi_root)
                p2 = load_pi_sidecar_timings(pi_root)
                self.assertEqual(p1["by_entry"][("ps1", "e1")]["ttft_s"], 0.4)
                self.assertEqual(p2["by_entry"][("ps1", "e1")]["ttft_s"], 0.4)
                self.assertEqual(pi_opens, 1, "Unchanged Pi sidecar must be read once")
            with pi_sc.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"sessionId": "ps1", "entryId": "e2", "ts": now + 2, "ttftMs": 600, "streamMs": 1400, "outputTokens": 90}) + "\n")
            p3 = load_pi_sidecar_timings(pi_root)
            self.assertIn(("ps1", "e2"), p3["by_entry"])

            # 3. Antigravity conversation_summaries.db cache (including WAL writes!)
            agy_root = root / "agy"
            agy_root.mkdir()
            sum_db = agy_root / "conversation_summaries.db"
            acon = sqlite3.connect(str(sum_db))
            acon.execute("PRAGMA journal_mode=WAL")
            acon.execute(
                "CREATE TABLE conversation_summaries "
                "(conversation_id TEXT PRIMARY KEY, title TEXT, preview TEXT, parent_conversation_id TEXT, workspace_uris TEXT, agent_name TEXT)"
            )
            acon.execute("INSERT INTO conversation_summaries VALUES ('c1', 'Title One', '', '', '', '')")
            acon.commit()
            acon.close()

            with mock.patch.object(agy_mod, "open_third_party_sqlite_ro", wraps=agy_mod.open_third_party_sqlite_ro) as m_agy_open:
                a1 = load_agy_titles(agy_root)
                a2 = load_agy_titles(agy_root)
                self.assertEqual(a1["c1"]["title"], "Title One")
                self.assertEqual(a2["c1"]["title"], "Title One")
                self.assertEqual(m_agy_open.call_count, 1, "Unchanged conversation_summaries.db must open SQLite once")

                # Update title via WAL write while connection stays open -> immediate cache refresh!
                acon2 = sqlite3.connect(str(sum_db))
                try:
                    acon2.execute("INSERT INTO conversation_summaries VALUES ('c2', 'Title Two', '', '', '', '')")
                    acon2.commit()
                    a3 = load_agy_titles(agy_root)
                    self.assertEqual(a3["c2"]["title"], "Title Two")
                    self.assertEqual(m_agy_open.call_count, 2, "WAL write must invalidate AGY titles cache immediately")
                finally:
                    acon2.close()


if __name__ == "__main__":
    unittest.main()
