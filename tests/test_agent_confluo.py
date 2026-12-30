"""Comprehensive unit & reconciliation tests for Agent Confluo.

Uses 100% synthetic temporary fixtures — ZERO real user data.
"""

from __future__ import annotations

import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from agent_confluo.aggregator import build_live_snapshot, estimate_ttft_otps, get_session_all_turns
from agent_confluo.cache import TelemetryStore
from agent_confluo.demo_data import build_demo_snapshot
from agent_confluo.parsers import (
    build_codex_quota_column,
    parse_agy_file,
    parse_claude_file,
    parse_codex_file,
    parse_pi_file,
)
from agent_confluo.parsers.antigravity import parse_agy_usage_payload
from agent_confluo.parsers.t3_code import load_t3_session_map
from agent_confluo.server import create_server


def _iso(ts: float) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class TestParsersAndReconciliation(unittest.TestCase):
    def test_all_five_parsers_and_digit_for_digit_reconciliation(self) -> None:
        now = time.time()
        t_recent = now - 3600  # 1 hour ago (inside 1d / 7d / 30d)
        t_t3_uuid = "11111111-2222-3333-4444-555555555555"

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. Antigravity fixture (additive input + cache_read, launched via T3 UUID)
            agy_root = root / "agy"
            agy_log = agy_root / "brain" / t_t3_uuid / ".system_generated" / "logs" / "transcript.jsonl"
            agy_log.parent.mkdir(parents=True)
            agy_lines = [
                {"step_index": 0, "type": "USER_INPUT", "created_at": _iso(t_recent), "content": "Synthetic AGY test"},
                {
                    "step_index": 1,
                    "type": "PLANNER_RESPONSE",
                    "created_at": _iso(t_recent + 1),
                    "model": "gemini-4-neon-xhigh",
                    "input_tokens": 10000,
                    "cache_read_tokens": 40000,
                    "output_tokens": 1200,
                    "thinking": "x" * 720,
                    "tool_calls": [{"name": "read_file"}],
                },
                {"step_index": 2, "type": "GENERIC", "created_at": _iso(t_recent + 6), "content": f"Created At: {_iso(t_recent + 6)} Completed At: {_iso(t_recent + 8)}"},
                {"step_index": 3, "type": "ERROR_MESSAGE", "created_at": _iso(t_recent + 20), "error": "HTTP 503"},
                # Simulate user leaving for 40 minutes (2400s) before sending USER_INPUT!
                {"step_index": 4, "type": "USER_INPUT", "created_at": _iso(t_recent + 2406), "content": "Back after 40m break"},
                {
                    "step_index": 5,
                    "type": "PLANNER_RESPONSE",
                    "created_at": _iso(t_recent + 2406),
                    "model": "gemini-4-neon-xhigh",
                    "input_tokens": 20000,
                    "cache_read_tokens": 30000,
                    "output_tokens": 800,
                    "tool_calls": [],
                },
                # Delayed SYSTEM_MESSAGE 50s later must NOT be counted as LLM duration!
                {"step_index": 6, "type": "SYSTEM_MESSAGE", "created_at": _iso(t_recent + 2456), "content": "Background notification"},
                # Short-gap (<300s) cache miss WITHOUT CHECKPOINT must NOT be falsely marked is_compaction=True!
                {
                    "step_index": 7,
                    "type": "PLANNER_RESPONSE",
                    "created_at": _iso(t_recent + 2470),
                    "model": "gemini-4-neon-xhigh",
                    "input_tokens": 52000,
                    "cache_read_tokens": 0,
                    "output_tokens": 300,
                    "tool_calls": [],
                },
            ]
            agy_log.write_text("\n".join(json.dumps(x) for x in agy_lines), encoding="utf-8")

            # 2. Codex fixture (inclusive input_tokens, response_id deduplication, live rate_limits)
            cdx_root = root / "codex"
            cdx_log = cdx_root / "sessions" / "2026" / "12" / "05" / "rollout-demo.jsonl"
            cdx_log.parent.mkdir(parents=True)
            cdx_lines = [
                {"timestamp": _iso(t_recent), "type": "session_meta", "payload": {"session_id": "cdx-synth-1", "cwd": "/tmp/synth-proj", "originator": "Codex Desktop"}},
                {"timestamp": _iso(t_recent + 1), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                {"timestamp": _iso(t_recent + 2), "type": "event_msg", "payload": {"type": "task_started"}},
                {
                    "timestamp": _iso(t_recent + 12),
                    "type": "token_usage_record",
                    "payload": {
                        "response_id": "resp_dup_1",
                        "usage": {"input_tokens": 100000, "cached_input_tokens": 95000, "cache_write_input_tokens": 0, "output_tokens": 500, "reasoning_output_tokens": 150, "total_tokens": 100500},
                    },
                },
                # Duplicate response_id MUST be ignored!
                {
                    "timestamp": _iso(t_recent + 12),
                    "type": "token_usage_record",
                    "payload": {
                        "response_id": "resp_dup_1",
                        "usage": {"input_tokens": 100000, "cached_input_tokens": 95000, "cache_write_input_tokens": 0, "output_tokens": 500, "reasoning_output_tokens": 150, "total_tokens": 100500},
                    },
                },
                {
                    "timestamp": _iso(t_recent + 13),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "rate_limits": {
                            "plan_type": "prolite",
                            "primary": {"used_percent": 12.0, "window_minutes": 10080, "resets_at": int(now + 3 * 86400)},
                        },
                    },
                },
            ]
            cdx_log.write_text("\n".join(json.dumps(x) for x in cdx_lines), encoding="utf-8")
            (cdx_root / "session_index.jsonl").write_text(
                json.dumps({"id": "cdx-synth-1", "thread_name": "Synthetic Codex Thread"}) + "\n",
                encoding="utf-8",
            )

            # 3. Claude Code fixture (streaming chunks share message.id -> deduplicate!)
            cl_root = root / "claude"
            cl_log = cl_root / "projects" / "demo-proj" / "sess-cl-1.jsonl"
            cl_log.parent.mkdir(parents=True)
            cl_lines = [
                {"type": "user", "sessionId": "sess-cl-1", "timestamp": _iso(t_recent), "message": {"role": "user", "content": "Synthetic Claude task"}},
                # Streaming chunk 1 (partial output)
                {"type": "assistant", "sessionId": "sess-cl-1", "timestamp": _iso(t_recent + 5), "message": {"id": "msg_stream_1", "role": "assistant", "model": "claude-opus-4-6", "usage": {"input_tokens": 2000, "cache_read_input_tokens": 38000, "cache_creation_input_tokens": 2000, "output_tokens": 50}}},
                # Final chunk for same msg_stream_1
                {"type": "assistant", "sessionId": "sess-cl-1", "timestamp": _iso(t_recent + 18), "message": {"id": "msg_stream_1", "role": "assistant", "model": "claude-opus-4-6", "usage": {"input_tokens": 2000, "cache_read_input_tokens": 38000, "cache_creation_input_tokens": 2000, "output_tokens": 600}, "content": [{"type": "tool_use", "name": "Edit"}]}},
            ]
            cl_log.write_text("\n".join(json.dumps(x) for x in cl_lines), encoding="utf-8")

            # 4. Pi Agent fixture (native BYOK cost.total)
            pi_root = root / "pi"
            pi_log = pi_root / "sessions" / "pi-sess-1.jsonl"
            pi_log.parent.mkdir(parents=True)
            pi_lines = [
                {"type": "session", "id": "pi-sess-1", "cwd": "/tmp/pi-demo"},
                {"type": "message", "id": "m1", "timestamp": _iso(t_recent + 2), "message": {"role": "user", "content": "Synthetic Pi task"}},
                {"type": "message", "id": "m2", "timestamp": _iso(t_recent + 14), "message": {"role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input": 3000, "cacheRead": 27000, "cacheWrite": 1000, "output": 400, "cost": {"total": 0.42}}}},
            ]
            pi_log.write_text("\n".join(json.dumps(x) for x in pi_lines), encoding="utf-8")

            # 5. T3 Code SQLite fixture mapping AGY UUID -> client='t3' (ZERO double-counting!)
            t3_db = root / "statev2.sqlite"
            con = sqlite3.connect(str(t3_db))
            con.execute("CREATE TABLE threads (id TEXT, external_session_id TEXT, title TEXT)")
            con.execute("INSERT INTO threads VALUES (?, ?, ?)", ("t3-1", t_t3_uuid, "T3 Mapped Thread"))
            con.commit()
            con.close()

            t3_det, t3_map = load_t3_session_map([t3_db])
            self.assertTrue(t3_det)
            self.assertIn(t_t3_uuid, t3_map)

            # Verify individual token accounting invariants
            agy_res = parse_agy_file(agy_log, t3_sessions=t3_map)
            self.assertEqual(len(agy_res.calls), 3)
            self.assertEqual(agy_res.calls[0].total_input, 50000)  # 10k uncached + 40k cache_read
            self.assertEqual(agy_res.calls[0].total_tokens, 51200)
            self.assertEqual(agy_res.calls[0].client, "t3")
            # Call 0: 1200 tok / 5s = 240 tok/s MUST NOT be dropped by old 165 cap!
            self.assertEqual(agy_res.calls[0].duration_sec, 5.0)
            self.assertEqual(agy_res.calls[0].tool_sec, 2.0)
            # Call 1: 40-min USER_INPUT break MUST preserve gap_sec >= 2390s, and SYSTEM_MESSAGE must NOT set duration_sec!
            self.assertGreaterEqual(agy_res.calls[1].gap_sec, 2390.0)
            self.assertIsNone(agy_res.calls[1].duration_sec)
            self.assertTrue(agy_res.calls[1].is_retry)
            # Call 2: short-gap (64s < 300s) cache miss WITHOUT CHECKPOINT must NOT be falsely marked is_compaction!
            self.assertFalse(agy_res.calls[2].is_compaction)
            self.assertLess(agy_res.calls[2].gap_sec, 300.0)

            cdx_res = parse_codex_file(cdx_log)
            self.assertEqual(len(cdx_res.calls), 1)  # deduped resp_dup_1!
            self.assertEqual(cdx_res.calls[0].uncached_input, 5000)  # 100k - 95k
            self.assertEqual(cdx_res.calls[0].total_input, 100000)
            self.assertEqual(cdx_res.calls[0].total_tokens, 100500)

            cl_res = parse_claude_file(cl_log)
            self.assertEqual(len(cl_res.calls), 1)  # deduped streaming chunks!
            self.assertEqual(cl_res.calls[0].total_input, 42000)  # 2k + 38k + 2k
            self.assertEqual(cl_res.calls[0].output_tokens, 600)

            pi_res = parse_pi_file(pi_log)
            self.assertEqual(len(pi_res.calls), 1)
            self.assertAlmostEqual(pi_res.calls[0].native_cost_usd or 0.0, 0.42)

            # Full SQLite store sync + snapshot reconciliation
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=cdx_root,
                claude_root=cl_root,
                pi_root=pi_root,
                t3_db_paths=[t3_db],
            )
            stats = store.sync()
            self.assertEqual(stats["totalCalls"], 6)  # 3 AGY + 1 CDX + 1 CL + 1 Pi (ZERO T3 double count!)

            # Warm second sync must re-parse 0 files
            stats2 = store.sync()
            self.assertEqual(stats2["parsedFiles"], 0)

            snap = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(snap["kpi"]["calls"], 6)
            self.assertTrue(snap["installed"]["T3"])
            # Digit-for-digit reconciliation across KPI <-> Harnesses <-> Models <-> Series
            self.assertEqual(sum(h["calls"] for h in snap["harnesses"]), snap["kpi"]["calls"])
            self.assertEqual(sum(m["calls"] for m in snap["models"]), snap["kpi"]["calls"])
            series_calls = sum(
                sum(v for v in snap["series"]["byPf"][pf]["calls"] if v is not None)
                for pf in snap["series"]["byPf"]
            )
            self.assertEqual(series_calls, snap["kpi"]["calls"])
            # 0-call time slots MUST consistently emit None (not 0) across tok/cost/calls/cache/tps/waste
            agy_ser = snap["series"]["byPf"]["Antigravity"]
            self.assertIn(None, agy_ser["tok"])
            self.assertIn(None, agy_ser["cost"])
            self.assertIn(None, agy_ser["calls"])
            self.assertIn(None, agy_ser["cache"])
            # Exact total tokens = (51200 + 50800 + 52300) + 100500 + 42600 + 31400 = 328,800 = 0.3288M
            self.assertAlmostEqual(snap["kpi"]["totTokM"], 0.329, places=3)
            # Zero hardcoded >=5m cold-miss counts; new TPM/RPM & P50/P95 & 4-part tokens exposed
            self.assertEqual(snap["kpi"]["missCnt"], 0)
            self.assertGreater(snap["kpi"]["tpmPeakK"], 0)
            self.assertGreaterEqual(snap["kpi"]["rpmPeak"], 1)
            self.assertIsNotNone(snap["kpi"]["durP50"])
            self.assertIsNotNone(snap["kpi"]["durP95"])
            self.assertGreater(snap["kpi"]["uncachedM"], 0)
            # Unmeasured AGY turn (Call 1 followed by SYSTEM_MESSAGE) MUST NOT fabricate synthetic stage durations!
            agy_sess = [s for s in snap["sessions"] if s["pf"] == "Antigravity"][0]
            self.assertTrue(agy_sess["turns"][0]["hasDur"])
            self.assertFalse(agy_sess["turns"][1]["hasDur"])
            self.assertIsNone(agy_sess["turns"][1]["durSec"])
            self.assertEqual(agy_sess["turns"][1]["p"], 0.0)
            self.assertEqual(agy_sess["turns"][1]["d"], 0.0)
            self.assertFalse(agy_sess["turns"][1]["miss"])
            self.assertTrue(agy_sess["turns"][1]["retry"])
            self.assertIn(":", agy_sess["turns"][1]["tsStr"])
            self.assertIn("-", agy_sess["turns"][1]["tsFull"])
            self.assertIn("retryCnt", snap["series"]["byPf"]["Antigravity"])
            # Codex live local quota detected without network
            cdx_q = [q for q in snap["quotas"] if q["platform"] == "Codex"]
            self.assertEqual(len(cdx_q), 1)
            self.assertEqual(cdx_q[0]["w7d"]["rem"], 88)

            # Empty window (1h when calls are >1h old) must never crash or NaN
            snap_empty = build_live_snapshot(store, rng="1h", now_ts=now + 7200)
            self.assertEqual(snap_empty["kpi"]["calls"], 0)
            self.assertEqual(snap_empty["kpi"]["totTokM"], 0.0)
            # Annual Token Activity MUST NEVER render future dates past today!
            from datetime import datetime as _dt

            today_iso = _dt.fromtimestamp(now).astimezone().date().isoformat()
            self.assertTrue(snap["actDays"])
            self.assertEqual(snap["actDays"][-1]["iso"], today_iso)
            self.assertTrue(all(d["iso"] <= today_iso for d in snap["actDays"]))

    def test_agy_usage_parser_and_demo_and_loopback_guard(self) -> None:
        sample_agy_usage = {
            "status": "SUCCESS",
            "response": (
                "Gemini Models\tWeekly Limit Remaining\t13%\t2026-12-08T08:37:55Z\n"
                "Gemini Models\tFive Hour Limit Remaining\t84%\t2026-12-05T20:58:17Z\n"
                "Claude and GPT models\tWeekly Limit Remaining\t100%\t1970-01-01T00:00:00Z\n"
                "Claude and GPT models\tFive Hour Limit Remaining\t100%\t1970-01-01T00:00:00Z\n"
            ),
            "command": {"name": "usage", "data": {"groups": []}},
        }
        cols = parse_agy_usage_payload(sample_agy_usage, synced_ts=time.time())
        self.assertEqual(len(cols), 2)
        self.assertEqual(cols[0].id, "agy-claude")
        self.assertEqual(cols[0].w7d.rem, 100)
        self.assertEqual(cols[1].id, "agy-gemini")
        self.assertEqual(cols[1].w7d.rem, 13)
        self.assertEqual(cols[1].w5h.rem if cols[1].w5h else -1, 84)

        cdx_q = build_codex_quota_column(
            {"plan_type": "prolite", "primary": {"used_percent": 5.0, "window_minutes": 10080, "resets_at": int(time.time() + 86400)}},
            synced_ts=time.time(),
        )
        self.assertIsNotNone(cdx_q)
        assert cdx_q is not None
        self.assertEqual(cdx_q.w7d.rem, 95)
        self.assertIsNone(cdx_q.w5h)

        # Pure demo snapshot works with zero filesystem access
        demo = build_demo_snapshot(rng="7d")
        self.assertEqual(demo["meta"]["mode"], "demo")
        self.assertCountEqual([h["id"] for h in demo["harnesses"]],
                              ["Antigravity", "Claude Code", "Codex", "Pi", "Grok Build", "DSH"])
        self.assertGreater(demo["kpi"]["calls"], 1000)

        # Loopback security guard MUST block 0.0.0.0
        with self.assertRaises(ValueError):
            create_server(host="0.0.0.0", port=0, demo=True)

    def test_nested_child_sessions_and_auto_review_attribution(self) -> None:
        now = time.time()
        t_recent = now - 1800
        parent_id = "aaaaaaaa-1111-2222-3333-444444444444"
        child_id = "bbbbbbbb-1111-2222-3333-444444444444"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12" / "05"
            sess_dir.mkdir(parents=True)

            # Parent Codex main thread
            p_file = sess_dir / f"rollout-2026-12-05T00-00-00-{parent_id}.jsonl"
            p_file.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(t_recent), "type": "session_meta", "payload": {"id": parent_id, "session_id": parent_id, "thread_source": "user", "originator": "Codex Desktop"}},
                        {"timestamp": _iso(t_recent + 1), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {"timestamp": _iso(t_recent + 10), "type": "token_usage_record", "payload": {"response_id": "resp_p1", "usage": {"input_tokens": 50000, "cached_input_tokens": 45000, "output_tokens": 400, "reasoning_output_tokens": 80, "total_tokens": 50400}}},
                    ]
                ),
                encoding="utf-8",
            )
            # Guardian auto-review child thread referencing parent via session_id
            c_file = sess_dir / f"rollout-2026-12-05T00-01-00-{child_id}.jsonl"
            c_file.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(t_recent + 20), "type": "session_meta", "payload": {"id": child_id, "session_id": parent_id, "thread_source": "guardian_review", "originator": "Codex Desktop"}},
                        {"timestamp": _iso(t_recent + 21), "type": "turn_context", "payload": {"model": "codex-auto-review", "effort": "low"}},
                        {"timestamp": _iso(t_recent + 25), "type": "token_usage_record", "payload": {"response_id": "resp_c1", "usage": {"input_tokens": 12000, "cached_input_tokens": 11000, "output_tokens": 120, "reasoning_output_tokens": 20, "total_tokens": 12120}}},
                    ]
                ),
                encoding="utf-8",
            )
            (cdx_root / "session_index.jsonl").write_text(
                json.dumps({"id": parent_id, "thread_name": "Parent Main Project"}) + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(cache_dir=root / "cache", codex_root=cdx_root, agy_root=root / "no_agy", claude_root=root / "no_cl", pi_root=root / "no_pi", t3_db_paths=[])
            store.sync()
            snap = build_live_snapshot(store, rng="7d", now_ts=now)
            # Only 1 root main session, with 1 nested Auto-Review child!
            self.assertEqual(len(snap["sessions"]), 1)
            self.assertEqual(snap["sessions"][0]["title"], "Parent Main Project")
            self.assertEqual(len(snap["sessions"][0]["children"]), 1)
            self.assertEqual(snap["sessions"][0]["children"][0]["role"], "安全审查")

            # Filtering by Codex Auto-Review still surfaces parent main session + its child!
            snap_ar = build_live_snapshot(store, rng="7d", mod="Codex Auto-Review", now_ts=now)
            self.assertEqual(len(snap_ar["sessions"]), 1)
            self.assertEqual(snap_ar["sessions"][0]["title"], "Parent Main Project")
            self.assertEqual(len(snap_ar["sessions"][0]["children"]), 1)
            self.assertTrue(snap_ar["sessions"][0]["startedAt"])
            self.assertTrue(snap_ar["sessions"][0]["lastActiveAt"])
            self.assertTrue(snap_ar["sessions"][0]["children"][0]["startedAt"])
            self.assertTrue(snap_ar["sessions"][0]["children"][0]["lastActiveAt"])

    def test_ttft_otps_regression_and_full_session_turns_endpoint(self) -> None:
        # 1. Synthetic linear timing data: dur = 2.5 + output / 50.0 -> should recover TTFT ~2.5s, OTPS ~50 t/s
        synth_rows = [
            {
                "output_tokens": 50 + i * 25,
                "duration_sec": 2.5 + (50 + i * 25) / 50.0 + ((i % 3) - 1) * 0.08,
            }
            for i in range(60)
        ]
        fit = estimate_ttft_otps(synth_rows)
        self.assertIsNotNone(fit)
        assert fit is not None
        self.assertAlmostEqual(fit["ttft"], 2.5, delta=0.25)
        self.assertAlmostEqual(fit["otps"], 50.0, delta=2.5)
        self.assertGreaterEqual(fit["r"], 0.98)

        # 2. Narrow output span (< 150 tok spread) MUST honestly return None (N/A)
        narrow_rows = [
            {"output_tokens": 100 + (i % 40), "duration_sec": 3.0 + (i % 40) / 50.0}
            for i in range(40)
        ]
        self.assertIsNone(estimate_ttft_otps(narrow_rows))

        # 3. Full-turn on-demand query returns 100% of >60 turns (no truncation!)
        now = time.time()
        t0 = now - 3600
        sid = "long-sess-0001"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            agy_root = root / "agy"
            log = agy_root / "brain" / sid / ".system_generated" / "logs" / "transcript.jsonl"
            log.parent.mkdir(parents=True)
            lines = [{"step_index": 0, "type": "USER_INPUT", "created_at": _iso(t0), "content": "Long 85-turn test"}]
            for k in range(1, 86):
                lines.append(
                    {
                        "step_index": k,
                        "type": "PLANNER_RESPONSE",
                        "created_at": _iso(t0 + k * 12),
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 1000,
                        "cache_read_tokens": 20000,
                        "output_tokens": 200 + (k % 10) * 120,
                        "tool_calls": [],
                    }
                )
            log.write_text("\n".join(json.dumps(x) for x in lines), encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=root / "no_cdx",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(len(snap["sessions"]), 1)
            s0 = snap["sessions"][0]
            self.assertEqual(s0["mainCalls"], 85)
            self.assertTrue(s0["truncated"])
            self.assertEqual(len(s0["turns"]), 60)

            full_payload = get_session_all_turns(store, "Antigravity", s0["rawId"], now_ts=now)
            self.assertTrue(full_payload["ok"])
            self.assertEqual(full_payload["totalTurns"], 85)
            self.assertEqual(len(full_payload["turns"]), 85)
            self.assertEqual(full_payload["turns"][0]["n"], 1)
            self.assertEqual(full_payload["turns"][-1]["n"], 85)
            self.assertTrue(full_payload["startedAt"])
            self.assertTrue(full_payload["lastActiveAt"])
            # Both timestamps MUST ALWAYS contain explicit MM/DD dates (no same-day omission ambiguity!)
            self.assertIn("/", full_payload["startedAt"])
            self.assertIn("/", full_payload["lastActiveAt"])
            # Gap bins MUST cover 9 granular buckets up to >1h (including 30-45m and 45-60m)
            gap_labels = [g["b"] for g in snap["diagnostics"]["gapBins"]]
            self.assertEqual(gap_labels, ["<30s", "30-60s", "1-3m", "3-5m", "5-10m", "10-30m", "30-45m", "45-60m", ">1h"])
            self.assertEqual([g["b"] for g in full_payload["gapBins"]], gap_labels)
            self.assertIn("spEst", snap["models"][0])
            self.assertIn("spE2e", snap["models"][0])

    def test_auto_incremental_sync_picks_up_new_calls(self) -> None:
        from agent_confluo.server import ConfluoContext

        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            agy_root = root / "agy"
            log = agy_root / "brain" / "live-sess-01" / ".system_generated" / "logs" / "transcript.jsonl"
            log.parent.mkdir(parents=True)
            entries = [
                {"step_index": 0, "type": "USER_INPUT", "created_at": _iso(now - 120), "content": "Live sync test"},
                {"step_index": 1, "type": "PLANNER_RESPONSE", "created_at": _iso(now - 110), "model": "gemini-4-neon-xhigh", "input_tokens": 1000, "cache_read_tokens": 9000, "output_tokens": 300, "tool_calls": []},
            ]
            log.write_text("\n".join(json.dumps(x) for x in entries) + "\n", encoding="utf-8")

            store = TelemetryStore(cache_dir=root / "cache", agy_root=agy_root, codex_root=root / "no_cdx", claude_root=root / "no_cl", pi_root=root / "no_pi", t3_db_paths=[])
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)
            snap1 = build_live_snapshot(store, rng="1h", now_ts=now)
            self.assertEqual(snap1["kpi"]["calls"], 1)

            # Append a brand-new call to disk and simulate stale last_scan_ts (>2s ago)
            entries.append({"step_index": 2, "type": "PLANNER_RESPONSE", "created_at": _iso(now - 5), "model": "gemini-4-neon-xhigh", "input_tokens": 800, "cache_read_tokens": 10000, "output_tokens": 450, "tool_calls": []})
            log.write_text("\n".join(json.dumps(x) for x in entries) + "\n", encoding="utf-8")
            store.last_scan_ts = now - 10.0

            ctx.ensure_fresh_logs(max_age_sec=2.0)
            snap2 = build_live_snapshot(store, rng="1h", now_ts=now)
            self.assertEqual(snap2["kpi"]["calls"], 2)

    def test_adversarial_security_pricing_parsers_and_demo_parity(self) -> None:
        import http.client
        import threading
        from datetime import date

        from agent_confluo.parsers.common import clean_title, parse_ts, safe_int
        from agent_confluo.pricing import compute_cost_and_savings, lookup_rate

        # 1. Timestamp / integer / title sanitization hardening
        for bad_ts in (True, False, float("inf"), float("-inf"), float("nan"), "inf", "nan", -100, 9e15):
            self.assertEqual(parse_ts(bad_ts), 0.0)
        self.assertEqual(safe_int(True), 0)
        self.assertEqual(safe_int("nan"), 0)
        self.assertEqual(safe_int(-42), 0)
        self.assertNotIn("<", clean_title("Fix <img src=x onerror=1> bug", fallback="x"))

        # 2. Pricing boundary matching & net cache savings
        self.assertNotEqual(lookup_rate("qwen-pro3"), lookup_rate("o3"))
        self.assertEqual(lookup_rate("gpt-4o-mini").input_per_1m, 0.15)
        self.assertEqual(lookup_rate("openrouter/anthropic/claude-opus-4-6").input_per_1m, 5.0)
        self.assertEqual(lookup_rate("claude-3-opus").input_per_1m, 15.0)
        cost_cw, saved_cw = compute_cost_and_savings(
            "claude-opus-4-6", 0, 1_000_000, 1_000_000, 0
        )
        # Net savings MUST deduct cache_write surcharge (5.0*(1-0.1) - 5.0*(1.25-1.0) = 4.50 - 1.25 = 3.25)
        self.assertAlmostEqual(saved_cw, 3.25, places=3)
        self.assertGreater(cost_cw, 0)
        # Free BYOK native_cost_usd=0.0 must report 0.0 savings (not inflated theoretical savings)
        c0, s0 = compute_cost_and_savings("claude-opus-4-6", 1000, 50000, 0, 500, native_cost_usd=0.0)
        self.assertEqual(c0, 0.0)
        self.assertEqual(s0, 0.0)

        # 3. Claude Code & Pi zero fabricated durations + sidechain + compaction
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cl_sub = root / "claude" / "projects" / "demo" / "agent-sub-01.jsonl"
            cl_sub.parent.mkdir(parents=True)
            cl_sub.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "user", "sessionId": "main-sess-uuid", "isSidechain": True, "timestamp": _iso(now - 200), "message": {"role": "user", "content": "Subagent job"}},
                        {"type": "assistant", "sessionId": "main-sess-uuid", "isSidechain": True, "timestamp": _iso(now - 190), "message": {"id": "m_a", "role": "assistant", "model": "claude-sonnet-4-6", "content": [{"type": "thinking", "thinking": "x" * 200}], "usage": {"input_tokens": 500, "cache_read_input_tokens": 5000, "output_tokens": 80}}},
                        {"type": "assistant", "sessionId": "main-sess-uuid", "isSidechain": True, "timestamp": _iso(now - 185), "message": {"id": "m_a", "role": "assistant", "model": "claude-sonnet-4-6", "content": [{"type": "text", "text": "done"}], "usage": {"input_tokens": 500, "cache_read_input_tokens": 5000, "output_tokens": 200}}},
                        {"type": "assistant", "sessionId": "main-sess-uuid", "isSidechain": True, "timestamp": _iso(now - 10), "message": {"id": "m_b", "role": "assistant", "model": "claude-sonnet-4-6", "content": [{"type": "text", "text": "follow-up"}], "usage": {"input_tokens": 600, "cache_read_input_tokens": 5200, "output_tokens": 120}}},
                    ]
                ),
                encoding="utf-8",
            )
            cl_res = parse_claude_file(cl_sub)
            self.assertEqual(len(cl_res.calls), 2)
            self.assertEqual(cl_res.calls[0].duration_sec, 15.0)
            self.assertGreater(cl_res.calls[0].reasoning_tokens, 0)  # preserved across chunk merge!
            self.assertIsNone(cl_res.calls[1].duration_sec)  # ZERO synthetic duration!
            self.assertGreaterEqual(cl_res.calls[1].gap_sec, 170.0)
            self.assertEqual(cl_res.session.parent_session_id, "main-sess-uuid")
            self.assertNotEqual(cl_res.session.session_id, "main-sess-uuid")
            self.assertEqual(cl_res.session.role_label, "子代理")

            pi_log = root / "pi" / "sessions" / "pi-comp.jsonl"
            pi_log.parent.mkdir(parents=True)
            pi_log.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "session", "id": "pi-comp-1"},
                        {"type": "message", "id": "p1", "timestamp": _iso(now - 150), "message": {"role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input": 1000, "cacheRead": 9000, "output": 300}}},
                        {"type": "compaction", "timestamp": _iso(now - 100)},
                        {"type": "message", "id": "p2", "timestamp": _iso(now - 90), "message": {"role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input": 4000, "cacheRead": 0, "output": 200}}},
                    ]
                ),
                encoding="utf-8",
            )
            pi_res = parse_pi_file(pi_log)
            self.assertEqual(len(pi_res.calls), 2)
            self.assertIsNone(pi_res.calls[0].duration_sec)
            self.assertTrue(pi_res.calls[1].is_compaction)

            # Codex _NEEDLES detects compacted & response_item:compaction
            cdx_comp = root / "codex" / "sessions" / "rollout-comp.jsonl"
            cdx_comp.parent.mkdir(parents=True)
            cdx_comp.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 120), "type": "session_meta", "payload": {"id": "cdx-comp-1", "session_id": "cdx-comp-1"}},
                        {"timestamp": _iso(now - 110), "type": "token_usage_record", "payload": {"response_id": "r1", "usage": {"input_tokens": 20000, "cached_input_tokens": 18000, "output_tokens": 200}}},
                        {"timestamp": _iso(now - 80), "type": "compacted", "payload": {}},
                        {"timestamp": _iso(now - 70), "type": "token_usage_record", "payload": {"response_id": "r2", "usage": {"input_tokens": 8000, "cached_input_tokens": 0, "output_tokens": 150}}},
                    ]
                ),
                encoding="utf-8",
            )
            cdx_res = parse_codex_file(cdx_comp)
            self.assertEqual(len(cdx_res.calls), 2)
            self.assertTrue(cdx_res.calls[1].is_compaction)
            self.assertEqual(cdx_res.checkpoint_count, 1)

        # 4. Demo schema parity & invalid param safety
        demo = build_demo_snapshot(rng="7d", pf="InvalidPlatform", client="bogus")
        today_iso = date.today().isoformat()
        self.assertEqual(demo["meta"]["pf"], "all")
        self.assertEqual(demo["meta"]["client"], "all")
        self.assertEqual(demo["actDays"][-1]["iso"], today_iso)
        self.assertTrue(all(d["iso"] <= today_iso for d in demo["actDays"]))
        self.assertEqual(len(demo["diagnostics"]["hours"][0]), 9)
        self.assertIn("retryCnt", demo["series"]["agg"])
        demo_nat = build_demo_snapshot(rng="7d", client="native")
        self.assertTrue(all(h["t3Out"] == 0.0 and h["t3Cost"] == 0.0 for h in demo_nat["harnesses"]))

        # 5. HTTP DNS rebinding, CSRF, bad JSON, and oversized body defenses
        srv, _ctx = create_server(host="127.0.0.1", port=0, demo=True)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            def _req(method: str, path: str, headers: dict[str, str], body: bytes | None = None) -> tuple[int, dict[str, str]]:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                conn.request(method, path, body=body, headers=headers)
                resp = conn.getresponse()
                resp.read()
                hdrs = {k.lower(): v for k, v in resp.getheaders()}
                conn.close()
                return resp.status, hdrs

            # DNS rebinding blocked
            st, _ = _req("GET", "/api/health", {"Host": "evil.com:7890"})
            self.assertEqual(st, 403)
            # Cross-origin POST blocked
            st, _ = _req("POST", "/api/quota/sync", {"Host": f"127.0.0.1:{port}", "Origin": "https://evil.com", "Content-Type": "application/json"}, b"{}")
            self.assertEqual(st, 403)
            # Cross-site Sec-Fetch-Site blocked
            st, _ = _req("POST", "/api/refresh", {"Host": f"127.0.0.1:{port}", "Sec-Fetch-Site": "cross-site", "X-Confluo-Request": "1"}, b"")
            self.assertEqual(st, 403)
            # Bad JSON & JSON list rejected -> 400
            st, _ = _req("POST", "/api/quota/sync", {"Host": f"127.0.0.1:{port}", "Content-Type": "application/json", "X-Confluo-Request": "1"}, b"not-json")
            self.assertEqual(st, 400)
            st, _ = _req("POST", "/api/quota/sync", {"Host": f"127.0.0.1:{port}", "Content-Type": "application/json", "X-Confluo-Request": "1"}, b"[1,2,3]")
            self.assertEqual(st, 400)
            # Oversized Content-Length rejected -> 413
            st, _ = _req("POST", "/api/quota/sync", {"Host": f"127.0.0.1:{port}", "Content-Type": "application/json", "X-Confluo-Request": "1", "Content-Length": "999999"})
            self.assertEqual(st, 413)
            # Legitimate loopback POST succeeds + sets security headers
            st, hdrs = _req("POST", "/api/refresh", {"Host": f"127.0.0.1:{port}", "Origin": f"http://127.0.0.1:{port}", "X-Confluo-Request": "1"}, b"")
            self.assertEqual(st, 200)
            self.assertEqual(hdrs.get("x-content-type-options"), "nosniff")
            self.assertEqual(hdrs.get("referrer-policy"), "no-referrer")
            self.assertIn("default-src 'none'", hdrs.get("content-security-policy", ""))

            # GET / returns strict SHA-256 script CSP (zero 'unsafe-inline' for scripts) + ETag + 304
            st, html_hdrs = _req("GET", "/", {"Host": f"127.0.0.1:{port}"})
            self.assertEqual(st, 200)
            csp = html_hdrs.get("content-security-policy", "")
            self.assertIn("connect-src 'self'", csp)
            self.assertIn("script-src 'sha256-", csp)
            self.assertNotIn("script-src 'self' 'unsafe-inline'", csp)
            etag = html_hdrs.get("etag")
            self.assertTrue(etag)
            st304, _ = _req("GET", "/", {"Host": f"127.0.0.1:{port}", "If-None-Match": etag})
            self.assertEqual(st304, 304)

            # Air-gapped frontend check: zero external http(s) script/link/img dependencies & zero inline onclick
            web_html = (Path(__file__).resolve().parent.parent / "agent_confluo" / "web" / "index.html").read_text(encoding="utf-8")
            import re as _re
            self.assertEqual(_re.findall(r"<(?:script|link|img)[^>]*(?:src|href)=['\"]https?://", web_html, _re.I), [])
            self.assertEqual(_re.findall(r"<[^>]*\bonclick\s*=", web_html, _re.I), [])
            self.assertIn('<style id="tw-static">', web_html)
            self.assertIn("Copyright (c) Tailwind Labs, Inc.", web_html)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_pre_oss_isolation_incremental_transactions_cli_and_http_boundaries(self) -> None:
        """Verify pre-OSS release invariants from joint Gemini + Codex adversarial review."""
        import http.client
        import os
        import socket
        import subprocess
        import sys
        import threading
        from agent_confluo.cli import main as cli_main
        from agent_confluo.parsers.codex import build_codex_quota_column, load_codex_parent_edges
        from agent_confluo.parsers.common import safe_int
        from agent_confluo.server import create_server

        # 1. Exact 64-bit integer precision in safe_int
        self.assertEqual(safe_int("9007199254740993"), 9007199254740993)

        # 2. Zero-side-effect third-party SQLite reads + Cache ownership guard + Codex parent-edge update + T3 apply/revoke + SAVEPOINT
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            now = time.time()

            # 2a. Cache ownership guard: refuse to overwrite unrelated SQLite database
            foreign_cache = root / "foreign_cache"
            foreign_cache.mkdir()
            foreign_db = foreign_cache / "index.sqlite"
            fcon = sqlite3.connect(str(foreign_db))
            fcon.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            fcon.execute("INSERT INTO users VALUES (1, 'alice')")
            fcon.commit()
            fcon.close()
            with self.assertRaises(RuntimeError):
                TelemetryStore(cache_dir=foreign_cache, t3_db_paths=[])
            # Verify unrelated DB remained intact
            fcon2 = sqlite3.connect(str(foreign_db))
            self.assertEqual(fcon2.execute("SELECT name FROM users WHERE id=1").fetchone()[0], "alice")
            fcon2.close()

            # 2b. Zero side effects in third-party WAL DB directory
            cdx_root = root / "codex"
            cdx_sess_dir = cdx_root / "sessions"
            cdx_sess_dir.mkdir(parents=True)
            parent_sid = "11111111-1111-1111-1111-111111111111"
            child_sid = "22222222-2222-2222-2222-222222222222"
            (cdx_sess_dir / "rollout-parent.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": parent_sid}},
                        {"timestamp": _iso(now - 280), "type": "token_usage_record", "payload": {"response_id": "p1", "usage": {"input_tokens": 10000, "cached_input_tokens": 8000, "output_tokens": 200}}},
                    ]
                ),
                encoding="utf-8",
            )
            (cdx_sess_dir / "rollout-child.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 260), "type": "session_meta", "payload": {"id": child_sid}},
                        {"timestamp": _iso(now - 240), "type": "token_usage_record", "payload": {"response_id": "c1", "usage": {"input_tokens": 5000, "cached_input_tokens": 4000, "output_tokens": 100}}},
                    ]
                ),
                encoding="utf-8",
            )

            t3_db = root / "t3" / "statev2.sqlite"
            t3_db.parent.mkdir(parents=True)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=cdx_root,
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[t3_db],
            )
            store.sync()
            # Initially no state_5.sqlite and no t3_db -> aux_sig was empty tuple ()
            snap0 = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(len(snap0["sessions"]), 2)

            # Now state_5.sqlite (WAL mode) AND t3_db appear AFTER initial sync (empty -> non-empty aux_sig transition!)
            state_db = cdx_root / "state_5.sqlite"
            scon = sqlite3.connect(str(state_db))
            scon.execute("PRAGMA journal_mode=WAL")
            scon.execute("CREATE TABLE thread_spawn_edges (parent_thread_id TEXT, child_thread_id TEXT)")
            scon.execute("INSERT INTO thread_spawn_edges VALUES (?, ?)", (parent_sid, child_sid))
            scon.execute("CREATE TABLE threads (id TEXT, rollout_path TEXT, created_at TEXT, updated_at TEXT, tokens_used INTEGER, thread_source TEXT, title TEXT, agent_nickname TEXT, agent_path TEXT)")
            scon.commit()
            scon.close()
            # Clean any existing -wal/-shm from creation so we can prove our read creates ZERO sidecars
            for suffix in ("-wal", "-shm"):
                side = state_db.with_name(state_db.name + suffix)
                if side.exists():
                    side.unlink()
            before_files = sorted(p.name for p in cdx_root.iterdir())
            edges = load_codex_parent_edges(cdx_root)
            after_files = sorted(p.name for p in cdx_root.iterdir())
            self.assertEqual(edges, {child_sid: parent_sid})
            self.assertEqual(before_files, after_files)  # ZERO -wal/-shm sidecars created!

            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE threads (id TEXT, external_session_id TEXT, title TEXT)")
            tcon.execute("INSERT INTO threads VALUES ('t1', ?, 'T3 Parent')", (parent_sid,))
            tcon.commit()
            tcon.close()

            # Incremental sync must update Codex parent edge (WITHOUT tuple-unpack crash!) AND apply T3 client!
            store.sync()
            snap1 = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(len(snap1["sessions"]), 1)  # Child rolled under parent!
            self.assertEqual(snap1["sessions"][0]["client"], "t3")

            # Remove T3 DB -> incremental sync must revoke client='t3' back to 'native'!
            t3_db.unlink()
            store.sync()
            snap2 = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(snap2["sessions"][0]["client"], "native")

            # 2c. Per-file SAVEPOINT rollback: failure mid-upsert must NOT delete existing calls
            orig_upsert = store._upsert_file_result
            bad_log = cdx_sess_dir / "rollout-parent.jsonl"
            time.sleep(0.02)
            bad_log.write_text(bad_log.read_text(encoding="utf-8") + "\n", encoding="utf-8")

            def _failing_upsert(con, res):
                con.execute("DELETE FROM calls WHERE file_path = ?", (res.file_path,))
                raise sqlite3.OperationalError("simulated mid-upsert failure")

            store._upsert_file_result = _failing_upsert  # type: ignore[method-assign]
            try:
                store.sync()
            finally:
                store._upsert_file_result = orig_upsert  # type: ignore[method-assign]
            # Existing calls for rollout-parent.jsonl must still be intact!
            snap_after_fail = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertEqual(snap_after_fail["kpi"]["calls"], 2)

        # 3. Quota edge cases: 5h-only window & invalid used_percent never fabricate 7d 100% or crash
        q_5h_only = build_codex_quota_column(
            {"primary": {"window_minutes": 300, "used_percent": 25.0, "resets_at": time.time() + 3600}},
            time.time(),
        )
        self.assertIsNotNone(q_5h_only)
        assert q_5h_only is not None
        self.assertIsNone(q_5h_only.w7d)
        self.assertIsNotNone(q_5h_only.w5h)
        self.assertEqual(q_5h_only.w5h.rem, 75)
        q_bad = build_codex_quota_column(
            {"primary": {"window_minutes": 300, "used_percent": "not-a-number"}},
            time.time(),
        )
        self.assertIsNone(q_bad)

        # 4. Demo bucket calls reconcile digit-for-digit with KPI across all 4 ranges & clean public model names
        for rng in ("1h", "1d", "7d", "14d", "30d"):
            d = build_demo_snapshot(rng=rng, pf="all", client="all")
            sum_bucket_calls = sum(
                sum(v for v in pser["calls"] if v is not None)
                for pser in d["series"]["byPf"].values()
            )
            self.assertEqual(sum_bucket_calls, d["kpi"]["calls"], f"Demo bucket sum drift on rng={rng}")
            mod_ids = {m["id"] for m in d["models"]}
            self.assertNotIn("Gemini 4 Neon", mod_ids)
            self.assertNotIn("GPT-6.2-Astra", mod_ids)

        # 5. Strict HTTP Host / Origin / CSRF boundaries (missing Host, duplicate Host, wrong port, missing CSRF header)
        srv, _ctx = create_server(host="127.0.0.1", port=0, demo=True)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            def _raw_status(raw_req: bytes) -> int:
                with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
                    s.sendall(raw_req)
                    line = s.recv(256).split(b"\r\n", 1)[0]
                    return int(line.split()[1])

            # Missing Host -> 403
            self.assertEqual(_raw_status(b"GET /api/health HTTP/1.1\r\nConnection: close\r\n\r\n"), 403)
            # Duplicate Host -> 403
            self.assertEqual(
                _raw_status(f"GET /api/health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n".encode()),
                403,
            )
            # Malformed IPv6 suffix Host -> 403
            self.assertEqual(_raw_status(b"GET /api/health HTTP/1.1\r\nHost: [::1]evil\r\nConnection: close\r\n\r\n"), 403)
            # Wrong-port Host -> 403
            self.assertEqual(_raw_status(f"GET /api/health HTTP/1.1\r\nHost: 127.0.0.1:{port + 1}\r\nConnection: close\r\n\r\n".encode()), 403)
            # Different-port loopback Origin on POST -> 403
            self.assertEqual(
                _raw_status(
                    f"POST /api/refresh HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port + 1}\r\nX-Confluo-Request: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()
                ),
                403,
            )
            # POST without X-Confluo-Request header (even with no Origin) -> 403
            self.assertEqual(
                _raw_status(
                    f"POST /api/refresh HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()
                ),
                403,
            )
        finally:
            srv.shutdown()
            srv.server_close()

        # 6. CLI clean error handling (exit 2, no traceback) & --port 0 prints real ephemeral port
        self.assertEqual(cli_main(["--host", "0.0.0.0", "--demo", "--no-open"]), 2)
        self.assertEqual(cli_main(["--port", "99999", "--demo", "--no-open"]), 2)
        repo_root = Path(__file__).resolve().parent.parent
        proc = subprocess.Popen(
            [sys.executable, "-m", "agent_confluo", "--demo", "--no-open", "--port", "0"],
            cwd=str(repo_root),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdout is not None
            first_line = proc.stdout.readline()
            self.assertIn("http://127.0.0.1:", first_line)
            self.assertNotIn(":0", first_line)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

    def test_oversized_jsonl_o1_streaming_version_api_and_external_themes(self) -> None:
        """Verify O(1) bounded JSONL streaming across all 4 parsers, /api/version, and external themes."""
        import http.client
        import threading
        from agent_confluo.parsers.antigravity import parse_agy_file
        from agent_confluo.parsers.claude_code import parse_claude_file
        from agent_confluo.parsers.codex import parse_codex_file
        from agent_confluo.parsers.pi_agent import parse_pi_file
        from agent_confluo.server import create_server
        from agent_confluo.themes import load_external_themes

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            now = time.time()
            big_blob = "X" * 400_000  # > 256 KB oversized line payload

            # 1. Codex 400KB compacted line + 400KB response_item message line -> detected cleanly without OOM
            cdx_log = root / "rollout-big.jsonl"
            cdx_log.write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": _iso(now - 200), "type": "session_meta", "payload": {"id": "cdx-big"}}),
                        json.dumps({"timestamp": _iso(now - 180), "type": "token_usage_record", "payload": {"response_id": "r1", "usage": {"input_tokens": 10000, "cached_input_tokens": 8000, "output_tokens": 120}}}),
                        '{"timestamp":"' + _iso(now - 150) + '","type":"compacted","payload":{"replacement_history":"' + big_blob + '"}}',
                        '{"timestamp":"' + _iso(now - 140) + '","type":"response_item","payload":{"type":"message","text":"token_count ' + big_blob + '"}}',
                        json.dumps({"timestamp": _iso(now - 120), "type": "token_usage_record", "payload": {"response_id": "r2", "usage": {"input_tokens": 4000, "cached_input_tokens": 0, "output_tokens": 150}}}),
                    ]
                ),
                encoding="utf-8",
            )
            cdx_res = parse_codex_file(cdx_log)
            self.assertEqual(len(cdx_res.calls), 2)
            self.assertEqual(cdx_res.checkpoint_count, 1)
            self.assertTrue(cdx_res.calls[1].is_compaction)

            # 2. Antigravity O(1) streaming with oversized GENERIC step preserves duration & Completed At tool_sec
            agy_log = root / "brain" / "sess-big" / ".system_generated" / "logs" / "transcript.jsonl"
            agy_log.parent.mkdir(parents=True)
            agy_log.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "PLANNER_RESPONSE", "created_at": _iso(now - 100), "input_tokens": 1000, "cache_read_tokens": 4000, "output_tokens": 200, "tool_calls": [{"name": "run_command"}]}),
                        '{"type":"GENERIC","created_at":"' + _iso(now - 95) + '","content":"Created At: ' + _iso(now - 95) + ' Completed At: ' + _iso(now - 92) + ' ' + big_blob + '"}',
                    ]
                ),
                encoding="utf-8",
            )
            agy_res = parse_agy_file(agy_log)
            self.assertEqual(len(agy_res.calls), 1)
            self.assertAlmostEqual(agy_res.calls[0].duration_sec or 0.0, 5.0, delta=0.2)
            self.assertAlmostEqual(agy_res.calls[0].tool_sec, 3.0, delta=0.2)

            # 3. Claude Code & Pi oversized user/toolResult lines still preserve trigger timestamp!
            cl_log = root / "cl-big.jsonl"
            cl_log.write_text(
                "\n".join(
                    [
                        '{"type":"user","timestamp":"' + _iso(now - 60) + '","message":{"content":"' + big_blob + '"}}',
                        json.dumps({"type": "assistant", "timestamp": _iso(now - 54), "message": {"id": "m1", "role": "assistant", "model": "claude-opus-4-6", "usage": {"input_tokens": 100, "cache_read_input_tokens": 5000, "output_tokens": 180}, "content": [{"type": "text", "text": "ok"}]}}),
                    ]
                ),
                encoding="utf-8",
            )
            cl_res = parse_claude_file(cl_log)
            self.assertEqual(len(cl_res.calls), 1)
            self.assertAlmostEqual(cl_res.calls[0].duration_sec or 0.0, 6.0, delta=0.2)

            pi_log = root / "pi-big.jsonl"
            pi_log.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": "pi-big"}),
                        '{"type":"message","timestamp":"' + _iso(now - 40) + '","message":{"role":"toolResult","content":"' + big_blob + '"}}',
                        json.dumps({"type": "message", "timestamp": _iso(now - 35), "message": {"role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input": 200, "cacheRead": 3000, "output": 140}, "content": [{"type": "text", "text": "done"}]}}),
                    ]
                ),
                encoding="utf-8",
            )
            pi_res = parse_pi_file(pi_log)
            self.assertEqual(len(pi_res.calls), 1)
            self.assertAlmostEqual(pi_res.calls[0].duration_sec or 0.0, 5.0, delta=0.2)

            # 4. External Custom Themes security + HTTP /api/themes + /api/themes/asset + /api/version
            tdir = root / "themes"
            pack = tdir / "sunset_pack"
            (pack / "stickers").mkdir(parents=True)
            # Minimal valid 1x1 PNG bytes
            png_1x1 = (
                b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
                b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xff\xff?"
                b"\x00\x05\xfe\x02\xfe\xdc\xccY\xe7\x00\x00\x00\x00IEND\xaeB`\x82"
            )
            (pack / "bg.png").write_bytes(png_1x1)
            (pack / "stickers" / "icon.png").write_bytes(png_1x1)
            (pack / "evil.png").write_text("<svg onload=alert(1)></svg>", encoding="utf-8")
            (pack / "theme.json").write_text(
                json.dumps(
                    {
                        "id": "my_sunset",
                        "name": "落日余晖",
                        "nameEn": "Warm Sunset",
                        "tipEn": "Golden evening watercolor palette",
                        "mode": "day",
                        "bg": "bg.png",
                        "bgOverlays": [
                            {"src": "stickers/icon.png", "x": 0.860465, "y": 0.523438, "w": 0.133721, "h": 0.130208, "opacity": 0.95},
                            {"src": "evil.png", "x": 0.1, "y": 0.1, "w": 0.1, "h": 0.1},
                            {"src": "stickers/icon.png", "x": 0.2, "y": 0.2},
                        ],
                        "effect": "feathers",
                        "motif": "totoro",
                        "colors": {"c": "#2b7fff", "a": "red; background:url(http://evil.com)"},
                        "stickers": {
                            "qo": [{"src": "stickers/icon.png", "top": -18, "right": 32, "height": 34, "pet": "totoro"}],
                            "ovMid": [{"src": "stickers/icon.png", "height": 28, "pet": "xss_bad"}],
                            "sessFoot": [{"src": "stickers/icon.png", "height": 30, "pet": "prince"}],
                            "ac": [{"src": "evil.png", "top": 0}],
                        },
                    }
                ),
                encoding="utf-8",
            )

            themes, roots = load_external_themes(tdir)
            self.assertEqual(len(themes), 1)
            th = themes[0]
            self.assertEqual(th["id"], "my_sunset")
            self.assertEqual(th["nameEn"], "Warm Sunset")
            self.assertEqual(th["tipEn"], "Golden evening watercolor palette")
            self.assertEqual(th["effect"], "feathers")
            self.assertEqual(th["motif"], "totoro")
            self.assertEqual(th["bgUrl"], "/api/themes/asset/my_sunset/bg.png")
            self.assertEqual(len(th.get("bgOverlays", [])), 1)
            self.assertEqual(th["bgOverlays"][0]["src"], "/api/themes/asset/my_sunset/stickers/icon.png")
            self.assertAlmostEqual(th["bgOverlays"][0]["x"], 0.860465, places=6)
            self.assertAlmostEqual(th["bgOverlays"][0]["h"], 0.130208, places=6)
            self.assertEqual(th["bgOverlays"][0]["opacity"], 0.95)
            self.assertEqual(th["c"], "#2b7fff")
            # Malicious CSS color injection rejected (fell back to safe default)
            self.assertNotIn("evil.com", th["a"])
            # Spoofed SVG-as-PNG sticker rejected by magic-byte check; interior slots & pet enum sanitized
            self.assertIn("qo", th["stickers"])
            self.assertEqual(th["stickers"]["qo"][0].get("pet"), "totoro")
            self.assertIn("ovMid", th["stickers"])
            self.assertNotIn("pet", th["stickers"]["ovMid"][0])
            self.assertEqual(th["stickers"]["sessFoot"][0].get("pet"), "prince")
            self.assertNotIn("ac", th["stickers"])
            self.assertIn("my_sunset", roots)

            srv, _ctx = create_server(host="127.0.0.1", port=0, demo=True, themes_dir=tdir)
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                def _get(path: str) -> tuple[int, dict[str, str], bytes]:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                    conn.request("GET", path, headers={"Host": f"127.0.0.1:{port}"})
                    resp = conn.getresponse()
                    body = resp.read()
                    hdrs = {k.lower(): v for k, v in resp.getheaders()}
                    conn.close()
                    return resp.status, hdrs, body

                st_v, _, b_v = _get("/api/version")
                self.assertEqual(st_v, 200)
                jv = json.loads(b_v)
                self.assertTrue(jv["ok"])
                self.assertIn("revision", jv)

                st_t, _, b_t = _get("/api/themes")
                self.assertEqual(st_t, 200)
                jt = json.loads(b_t)
                self.assertEqual(len(jt["themes"]), 1)

                st_a, h_a, b_a = _get("/api/themes/asset/my_sunset/bg.png")
                self.assertEqual(st_a, 200)
                self.assertEqual(h_a.get("content-type"), "image/png")
                self.assertEqual(b_a, png_1x1)

                # Spoofed SVG & path traversal must return 404
                self.assertEqual(_get("/api/themes/asset/my_sunset/evil.png")[0], 404)
                self.assertEqual(_get("/api/themes/asset/my_sunset/../theme.json")[0], 404)

                # Built-in EN/ZH language switcher and bilingual Q_TIPS present in rendered HTML
                st_idx, _, b_idx = _get("/")
                self.assertEqual(st_idx, 200)
                self.assertIn(b'id="lang-bar"', b_idx)
                self.assertIn(b"function syncStaticI18n()", b_idx)
                self.assertIn(b"const Q_TIPS_EN =", b_idx)
            finally:
                srv.shutdown()
                srv.server_close()

    def test_claude_pi_t3_realworld_schemas_and_edge_cases(self) -> None:
        """Exhaustive upstream schema & edge-case tests for Claude Code, Pi, and T3 Code."""
        import os
        from unittest import mock

        from agent_confluo.parsers.claude_code import load_claude_statusline_quota
        from agent_confluo.parsers.pi_agent import discover_pi_files
        from agent_confluo.parsers.t3_code import default_t3_db_paths
        from agent_confluo.pricing import format_model_label, lookup_rate

        now = time.time()
        t0 = now - 2400
        big_blob = "Y" * 350_000  # > 256 KB
        cl_main_uuid = "99999999-aaaa-bbbb-cccc-dddddddddddd"
        pi_t3_sid = "pi-custom-sess-99"

        # 0. Model pricing & display labels for Claude 5.x / 4.x / Bedrock / Vertex + Pi vs AGY distinction
        self.assertEqual(format_model_label("claude-opus-5-2-20260901", "Claude Code"), ("Claude Opus 5.2", "max"))
        self.assertEqual(format_model_label("claude-opus-5-2", "Pi"), ("Pi · Opus 5.2", "byok"))
        self.assertEqual(format_model_label("claude-opus-5-5", "Antigravity"), ("Claude Opus 5.5", "max"))
        self.assertEqual(lookup_rate("claude-opus-5-5").input_per_1m, 4.0)
        self.assertEqual(lookup_rate("claude-sonnet-5-2").input_per_1m, 2.0)
        self.assertEqual(format_model_label("claude-opus-4-7", "Claude Code"), ("Claude Opus 4.7", "max"))
        self.assertEqual(format_model_label("claude-sonnet-4-5-20250929", "Claude Code")[0], "Claude Sonnet 4.5")
        self.assertEqual(format_model_label("claude-haiku-4-5-20251001", "Claude Code")[0], "Claude Haiku 4.5")
        self.assertEqual(lookup_rate("claude-haiku-4-5-20251001").input_per_1m, 1.0)
        self.assertEqual(format_model_label("us.anthropic.claude-opus-4-6-v1:0", "Claude Code")[0], "Claude Opus 4.6")
        self.assertEqual(lookup_rate("us.anthropic.claude-opus-4-6-v1:0").input_per_1m, 5.0)
        self.assertEqual(format_model_label("claude-opus-4-1@20250805", "Claude Code")[0], "Claude Opus 4.1")
        self.assertEqual(lookup_rate("claude-opus-4-1@20250805").input_per_1m, 15.0)
        self.assertEqual(format_model_label("openai/gpt-5.4", "Pi"), ("Pi · GPT-5.4", "byok"))
        self.assertEqual(format_model_label("google/gemini-2.5-pro", "Pi"), ("Pi · Gemini 2.5 Pro", "byok"))

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)

            # 1. Claude Code realistic main file + subagents/ folder + statusline 5h-only quota
            cl_root = root / "claude"
            proj_dir = cl_root / "projects" / "-Users-dev-myapp"
            proj_dir.mkdir(parents=True)
            cl_main = proj_dir / f"{cl_main_uuid}.jsonl"
            cl_main_lines = [
                # Noisy meta & slash-command lines must NOT hijack session title
                json.dumps({"type": "user", "sessionId": cl_main_uuid, "isMeta": True, "timestamp": _iso(t0), "message": {"role": "user", "content": "<local-command-caveat>Caveat noise</local-command-caveat>"}}),
                json.dumps({"type": "user", "sessionId": cl_main_uuid, "timestamp": _iso(t0 + 1), "message": {"role": "user", "content": "<command-name>/model</command-name><local-command-stdout>Switched model</local-command-stdout>"}}),
                json.dumps({"type": "summary", "summary": "Summary Fallback Title"}),
                json.dumps({"type": "user", "sessionId": cl_main_uuid, "timestamp": _iso(t0 + 2), "cwd": "/Users/dev/myapp", "message": {"role": "user", "content": "<system-reminder>ignore</system-reminder> Real prompt text"}}),
                # Subagent progress echo MUST be ignored (no double counting)
                json.dumps({"type": "progress", "sessionId": cl_main_uuid, "timestamp": _iso(t0 + 5), "message": {"id": "msg_progress_fake", "role": "assistant", "model": "claude-sonnet-4-5-20250929", "usage": {"input_tokens": 9999, "output_tokens": 999}}}),
                # Streaming chunks without message.id sharing requestId + nested 5m/1h cache_creation TTL
                json.dumps({"type": "assistant", "sessionId": cl_main_uuid, "requestId": "req_stream_01", "timestamp": _iso(t0 + 6), "message": {"role": "assistant", "model": "claude-sonnet-4-5-20250929", "usage": {"input_tokens": 1000, "cache_read_input_tokens": 20000, "cache_creation": {"ephemeral_5m_input_tokens": 1200, "ephemeral_1h_input_tokens": 800}, "output_tokens": 40}}}),
                json.dumps({"type": "assistant", "sessionId": cl_main_uuid, "requestId": "req_stream_01", "timestamp": _iso(t0 + 10), "message": {"role": "assistant", "model": "claude-sonnet-4-5-20250929", "usage": {"input_tokens": 1000, "cache_read_input_tokens": 20000, "cache_creation": {"ephemeral_5m_input_tokens": 1200, "ephemeral_1h_input_tokens": 800}, "output_tokens": 350}, "content": [{"type": "text", "text": "done"}]}}),
                # Inline isSidechain=true turn inside main file MUST NOT flip the main session into a subagent!
                json.dumps({"type": "user", "sessionId": cl_main_uuid, "isSidechain": True, "timestamp": _iso(t0 + 20), "message": {"role": "user", "content": "/btw quick check"}}),
                json.dumps({"type": "assistant", "sessionId": cl_main_uuid, "isSidechain": True, "timestamp": _iso(t0 + 24), "message": {"id": "msg_btw_1", "role": "assistant", "model": "claude-haiku-4-5-20251001", "usage": {"input_tokens": 400, "cache_read_input_tokens": 8000, "output_tokens": 120}, "content": [{"type": "text", "text": "quick answer"}]}}),
                # Oversized (>256 KB) assistant Write tool_use line MUST preserve usage & tool cmd!
                json.dumps({"type": "user", "sessionId": cl_main_uuid, "timestamp": _iso(t0 + 30), "message": {"role": "user", "content": "Write big file"}}),
                (
                    '{"type":"assistant","sessionId":"' + cl_main_uuid + '","timestamp":"' + _iso(t0 + 42) + '",'
                    '"message":{"id":"msg_big_write","role":"assistant","model":"claude-opus-4-6",'
                    '"content":[{"type":"tool_use","id":"toolu_1","name":"Write","input":{"content":"' + big_blob + '"}}],'
                    '"usage":{"input_tokens":500,"cache_read_input_tokens":30000,"cache_creation_input_tokens":1500,"output_tokens":4200}}}'
                ),
                json.dumps({"type": "custom-title", "customTitle": "Pinned Claude Title"}),
            ]
            cl_main.write_text("\n".join(cl_main_lines) + "\n", encoding="utf-8")

            # Nested subagents/ directory layout (modern Claude Code)
            cl_sub = proj_dir / cl_main_uuid / "subagents" / "agent-7f9a1b2.jsonl"
            cl_sub.parent.mkdir(parents=True)
            cl_sub.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "user", "isSidechain": True, "timestamp": _iso(t0 + 50), "message": {"role": "user", "content": "Explore parser"}}),
                        json.dumps({"type": "assistant", "isSidechain": True, "timestamp": _iso(t0 + 56), "message": {"id": "msg_sub_1", "role": "assistant", "model": "claude-haiku-4-5-20251001", "usage": {"input_tokens": 300, "cache_read_input_tokens": 5000, "output_tokens": 180}, "content": [{"type": "tool_use", "name": "Grep"}]}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # Passive statusLine 5h-only quota snapshot with remaining_percentage fallback
            (cl_root / "statusline_quota.json").write_text(
                json.dumps({"plan": "Claude Max", "rate_limits": {"five_hour": {"remaining_percentage": 68, "resets_at": int(now + 7200)}}}),
                encoding="utf-8",
            )
            cl_q = load_claude_statusline_quota(cl_root, now_ts=now)
            self.assertIsNotNone(cl_q)
            assert cl_q is not None
            self.assertIsNone(cl_q.w7d)
            self.assertIsNotNone(cl_q.w5h)
            self.assertEqual(cl_q.w5h.rem, 68)

            cl_main_res = parse_claude_file(cl_main)
            self.assertEqual(cl_main_res.session.session_id, cl_main_uuid)
            self.assertEqual(cl_main_res.session.parent_session_id, "")  # inline sidechain MUST NOT hijack!
            self.assertEqual(cl_main_res.session.title, "Pinned Claude Title")
            self.assertEqual(len(cl_main_res.calls), 3)  # stream dedup + btw + oversized Write (progress ignored!)
            self.assertEqual(cl_main_res.calls[0].cache_write_tokens, 2000)  # 1200 + 800 nested TTL
            self.assertEqual(cl_main_res.calls[0].output_tokens, 350)
            self.assertEqual(cl_main_res.calls[2].cmd, "Write")
            self.assertEqual(cl_main_res.calls[2].output_tokens, 4200)
            self.assertEqual(cl_main_res.calls[2].cache_read_tokens, 30000)
            self.assertAlmostEqual(cl_main_res.calls[2].duration_sec or 0.0, 12.0, delta=0.2)

            cl_sub_res = parse_claude_file(cl_sub)
            self.assertEqual(cl_sub_res.session.session_id, "agent-7f9a1b2")
            self.assertEqual(cl_sub_res.session.parent_session_id, cl_main_uuid)  # inferred from subagents/ parent!
            self.assertEqual(cl_sub_res.session.role_label, "子代理")

            # 2. Pi Coding Agent realistic schema + PI_CODING_AGENT_SESSION_DIR + oversized assistant + explicit reasoning + 0-tok error
            pi_root = root / "pi"
            pi_sess_dir = pi_root / "sessions"
            (pi_sess_dir / "proj-a").mkdir(parents=True)
            (pi_sess_dir / "proj-b").mkdir(parents=True)

            pi_main = pi_sess_dir / "proj-a" / "2026-12-06T01-00-00Z_pi.jsonl"
            pi_main_lines = [
                json.dumps({"type": "session", "id": pi_t3_sid, "cwd": "/Users/dev/pi-app"}),
                json.dumps({"type": "session_info", "name": "Pi Native Named Thread"}),
                json.dumps({"type": "model_change", "provider": "openai", "modelId": "gpt-5.4"}),
                json.dumps({"type": "message", "id": "u1", "timestamp": _iso(t0 + 100), "message": {"role": "user", "content": "Run analysis"}}),
                # Zero-token API error MUST increment error_count without adding a bogus call!
                json.dumps({"type": "message", "id": "e1", "timestamp": _iso(t0 + 102), "message": {"role": "assistant", "stopReason": "error", "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0}}}),
                # Assistant omitting msg.model -> inherits model_change + explicit usage.reasoning
                json.dumps({"type": "message", "id": "a1", "timestamp": _iso(t0 + 108), "message": {"role": "assistant", "stopReason": "stop", "usage": {"input": 1500, "cacheRead": 12000, "cacheWrite": 0, "output": 800, "reasoning": 320, "cost": {"total": 0.15}}}}),
                # Oversized (>256 KB) Pi assistant write toolCall MUST preserve tokens + native cost + tool cmd!
                json.dumps({"type": "message", "id": "u2", "timestamp": _iso(t0 + 120), "message": {"role": "user", "content": "Write module"}}),
                (
                    '{"type":"message","id":"a2","timestamp":"' + _iso(t0 + 131) + '","message":{"role":"assistant",'
                    '"content":[{"type":"toolCall","id":"c1","name":"write","arguments":{"content":"' + big_blob + '"}}],'
                    '"model":"anthropic/claude-sonnet-4-6","usage":{"input":2000,"cacheRead":25000,"cacheWrite":1000,"output":3600,"reasoning":450,"cost":{"total":0.88}},"stopReason":"toolUse"}}'
                ),
            ]
            pi_main.write_text("\n".join(pi_main_lines) + "\n", encoding="utf-8")

            # Two generic nested `session.jsonl` files without session header MUST NOT collide on session_id!
            pi_gen_a = pi_sess_dir / "proj-a" / "session.jsonl"
            pi_gen_b = pi_sess_dir / "proj-b" / "session.jsonl"
            pi_gen_payload = json.dumps({"type": "message", "id": "g1", "timestamp": _iso(t0 + 200), "message": {"role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input": 100, "cacheRead": 0, "output": 50}}}) + "\n"
            pi_gen_a.write_text(pi_gen_payload, encoding="utf-8")
            pi_gen_b.write_text(pi_gen_payload, encoding="utf-8")

            with mock.patch.dict(os.environ, {"PI_CODING_AGENT_SESSION_DIR": str(pi_sess_dir)}):
                self.assertEqual(len(discover_pi_files()), 3)

            pi_main_res = parse_pi_file(pi_main)
            self.assertEqual(pi_main_res.session.title, "Pi Native Named Thread")
            self.assertEqual(pi_main_res.error_count, 1)  # 0-token API error counted!
            self.assertEqual(len(pi_main_res.calls), 2)
            self.assertEqual(pi_main_res.calls[0].model_display, "Pi · GPT-5.4")
            self.assertEqual(pi_main_res.calls[0].reasoning_tokens, 320)  # explicit usage.reasoning!
            self.assertEqual(pi_main_res.calls[1].cmd, "write")
            self.assertEqual(pi_main_res.calls[1].output_tokens, 3600)
            self.assertEqual(pi_main_res.calls[1].reasoning_tokens, 450)
            self.assertAlmostEqual(pi_main_res.calls[1].native_cost_usd or 0.0, 0.88)
            self.assertAlmostEqual(pi_main_res.calls[1].duration_sec or 0.0, 11.0, delta=0.2)

            self.assertNotEqual(parse_pi_file(pi_gen_a).session.session_id, parse_pi_file(pi_gen_b).session.session_id)

            # 3. T3 Code v2 normalized projection tables (join thread_id -> title + JSON resume_cursor) & legacy state.sqlite fallback
            t3_home = root / "t3_home"
            t3_ud = t3_home / "userdata"
            t3_ud.mkdir(parents=True)
            t3_v1 = t3_ud / "state.sqlite"
            con_v1 = sqlite3.connect(str(t3_v1))
            con_v1.execute("CREATE TABLE threads (id TEXT, external_session_id TEXT, title TEXT)")
            con_v1.execute("INSERT INTO threads VALUES ('legacy-1', ?, 'Legacy V1 Title')", (cl_main_uuid,))
            con_v1.commit()
            con_v1.close()

            with mock.patch.dict(os.environ, {"T3CODE_HOME": str(t3_home)}, clear=False):
                v1_paths = [p for p in default_t3_db_paths() if p.is_relative_to(t3_home)]
                self.assertEqual(v1_paths, [t3_v1])

            t3_v2 = t3_ud / "statev2.sqlite"
            con_v2 = sqlite3.connect(str(t3_v2))
            con_v2.execute("PRAGMA journal_mode=WAL")
            con_v2.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, title TEXT, model TEXT)")
            con_v2.execute(
                "CREATE TABLE orchestration_v2_projection_provider_sessions "
                "(id TEXT, thread_id TEXT, provider TEXT, provider_session_id TEXT, resume_cursor_json TEXT)"
            )
            con_v2.execute("CREATE TABLE orchestration_v2_events (id TEXT, thread_id TEXT, payload_json TEXT)")
            con_v2.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('th-cl-1', 'T3 Joined Claude Thread', 'claude-opus-4-6')")
            con_v2.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('th-pi-1', 'T3 Joined Pi Thread', 'gpt-5.4')")
            con_v2.execute(
                "INSERT INTO orchestration_v2_projection_provider_sessions VALUES ('ps-1', 'th-cl-1', 'claude', '', ?)",
                (json.dumps({"resume": {"sessionId": cl_main_uuid}}),),
            )
            con_v2.execute(
                "INSERT INTO orchestration_v2_projection_provider_sessions VALUES ('ps-2', 'th-pi-1', 'pi', ?, '{}')",
                (pi_t3_sid,),
            )
            con_v2.execute(
                "INSERT INTO orchestration_v2_events VALUES ('ev-1', 'th-ev-noise', ?)",
                (json.dumps({"sessionId": "00000000-0000-0000-0000-000000000000"}),),
            )
            con_v2.commit()
            con_v2.close()
            for suffix in ("-wal", "-shm"):
                side = t3_v2.with_name(t3_v2.name + suffix)
                if side.exists():
                    side.unlink()

            # When statev2.sqlite exists in the same dir, state.sqlite MUST NOT be loaded alongside it!
            with mock.patch.dict(os.environ, {"T3CODE_HOME": str(t3_home)}, clear=False):
                v2_paths = [p for p in default_t3_db_paths() if p.is_relative_to(t3_home)]
                self.assertEqual(v2_paths, [t3_v2])

            before_t3_files = sorted(p.name for p in t3_ud.iterdir())
            t3_det, t3_map = load_t3_session_map([t3_v2])
            after_t3_files = sorted(p.name for p in t3_ud.iterdir())
            self.assertTrue(t3_det)
            self.assertEqual(before_t3_files, after_t3_files)  # ZERO -wal/-shm sidecars!
            self.assertEqual(t3_map.get(cl_main_uuid), "T3 Joined Claude Thread")
            self.assertEqual(t3_map.get(pi_t3_sid), "T3 Joined Pi Thread")
            self.assertNotIn("00000000-0000-0000-0000-000000000000", t3_map)  # noisy events table skipped!

            # 4. Full TelemetryStore + bidirectional T3 subagent retention across aux_changed syncs
            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=cl_root,
                pi_root=pi_root,
                t3_db_paths=[t3_v2],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertFalse(snap["installed"]["Antigravity"])
            self.assertFalse(snap["installed"]["Codex"])
            self.assertTrue(snap["installed"]["Claude Code"])
            self.assertTrue(snap["installed"]["Pi"])
            self.assertTrue(snap["installed"]["T3"])
            # 3 main Claude calls + 1 subagent Claude call + 2 main Pi calls + 2 generic Pi calls = 8 calls
            self.assertEqual(snap["kpi"]["calls"], 8)
            cl_sess_list = [s for s in snap["sessions"] if s["pf"] == "Claude Code"]
            self.assertEqual(len(cl_sess_list), 1)
            self.assertEqual(cl_sess_list[0]["client"], "t3")
            self.assertEqual(len(cl_sess_list[0]["children"]), 1)
            self.assertEqual(cl_sess_list[0]["children"][0]["rawId"], "agent-7f9a1b2")

            # Mutate T3 DB (adds another thread -> triggers aux_changed!): Claude subagent MUST STAY client='t3'!
            time.sleep(0.02)
            con_v2 = sqlite3.connect(str(t3_v2))
            con_v2.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('th-extra', 'Another Thread', 'gpt-5.4')")
            con_v2.commit()
            con_v2.close()
            store.sync()
            snap_t3_only = build_live_snapshot(store, rng="7d", client="t3", now_ts=now)
            # T3-only view must keep ALL 4 Claude calls (3 main + 1 subagent!) + 2 Pi calls = 6!
            self.assertEqual(snap_t3_only["kpi"]["calls"], 6)

            # Delete T3 DB -> BOTH main & subagent cleanly revoke to client='native' and installed['T3'] == False!
            t3_v2.unlink()
            for suffix in ("-wal", "-shm"):
                side = t3_v2.with_name(t3_v2.name + suffix)
                if side.exists():
                    side.unlink()
            store.sync()
            snap_revoked = build_live_snapshot(store, rng="7d", now_ts=now)
            self.assertFalse(snap_revoked["installed"]["T3"])
            self.assertTrue(all(s["client"] == "native" for s in snap_revoked["sessions"]))

            # 5. Pi-only installation works cleanly with quotas == [] and zero errors
            pi_only_store = TelemetryStore(
                cache_dir=root / "cache_pi_only",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=root / "no_cl",
                pi_root=pi_root,
                t3_db_paths=[],
            )
            pi_only_store.sync()
            snap_pi = build_live_snapshot(pi_only_store, rng="7d", now_ts=now)
            self.assertTrue(snap_pi["installed"]["Pi"])
            self.assertFalse(snap_pi["installed"]["Claude Code"])
            self.assertFalse(snap_pi["installed"]["T3"])
            self.assertEqual(snap_pi["quotas"], [])
            self.assertEqual(snap_pi["kpi"]["calls"], 4)

    def test_builtin_cn_themes_assets_and_group_validation(self) -> None:
        import threading
        import urllib.error
        import urllib.request
        from agent_confluo.themes import load_external_themes

        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            pack = tdir / "cn_custom_test"
            pack.mkdir()
            (pack / "theme.json").write_text(
                json.dumps({
                    "id": "CN_TEST",
                    "name": "青瓷试墨",
                    "grp": "cn",
                    "mode": "day",
                    "motif": "cn",
                    "effect": "goldfoil",
                    "colors": {"bg": "#f7f4ec", "c": "#298270", "a": "#c48d29"},
                }),
                encoding="utf-8",
            )
            themes, _roots = load_external_themes(tdir)
            self.assertEqual(len(themes), 1)
            self.assertEqual(themes[0]["grp"], "cn")
            self.assertEqual(themes[0]["motif"], "cn")
            self.assertEqual(themes[0]["effect"], "goldfoil")

            srv, _ctx = create_server(host="127.0.0.1", port=0, demo=True, themes_dir=tdir)
            port = srv.server_address[1]
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                base = f"http://127.0.0.1:{port}"
                # Valid built-in Chinese backdrop & transparent sticker WebP
                for fname in ("bg_cn1.webp", "bg_cn8.webp", "stk_cloud_teal.webp", "stk_n_osmanthus.webp"):
                    with urllib.request.urlopen(f"{base}/assets/cn/{fname}", timeout=5) as resp:
                        self.assertEqual(resp.status, 200)
                        self.assertEqual(resp.headers.get("Content-Type"), "image/webp")
                        body = resp.read()
                        self.assertTrue(body[:4] == b"RIFF" and body[8:12] == b"WEBP")

                # Path traversal, wrong extension, and missing asset must strictly 404
                for bad in ("../index.html", "..%2Findex.html", "bg_cn1.png", "does_not_exist.webp"):
                    with self.assertRaises(urllib.error.HTTPError) as ctx_err:
                        urllib.request.urlopen(f"{base}/assets/cn/{bad}", timeout=5)
                    self.assertEqual(ctx_err.exception.code, 404)
            finally:
                srv.shutdown()
                srv.server_close()

    def test_optional_service_templates_and_security_guards(self) -> None:
        import plistlib
        import sys
        from agent_confluo.cli import main as cli_main
        from agent_confluo.service import (
            MACOS_PROCESS_NAME,
            SERVICE_LABEL,
            prepare_macos_named_launcher,
            render_linux_systemd_unit,
            render_macos_plist,
            render_windows_vbs,
            validate_service_params,
        )

        # Loopback and deterministic non-zero port guards
        self.assertEqual(validate_service_params("127.0.0.1", 7890)[:2], ("127.0.0.1", 7890))
        with self.assertRaises(ValueError):
            validate_service_params("0.0.0.0", 7890)
        with self.assertRaises(ValueError):
            validate_service_params("127.0.0.1", 0)
        with self.assertRaises(ValueError):
            validate_service_params("127.0.0.1", 70000)

        # CLI refuses non-loopback host cleanly with exit code 2 (never touches OS files!)
        self.assertEqual(cli_main(["service", "install", "--host", "0.0.0.0", "--port", "7890"]), 2)
        self.assertEqual(cli_main(["service", "install", "--port", "0"]), 2)
        self.assertEqual(cli_main(["service", "status", "--host", "0.0.0.0", "--port", "7890"]), 2)

        # macOS plist template parses cleanly with stdlib plistlib even with XML-special chars
        sample_args = ["/opt/bin/confluo", "--host", "127.0.0.1", "--port", "7890", "--no-open", "--themes-dir", "/tmp/a&b<1>"]
        plist_xml = render_macos_plist(
            sample_args,
            working_dir="/tmp/work&dir",
            log_path=Path("/tmp/confluo.log"),
            home_dir=Path("/tmp/home"),
            env_path="/tmp/bin:/usr/bin",
            pythonpath="/tmp/site&packages",
        )
        parsed = plistlib.loads(plist_xml.encode("utf-8"))
        self.assertEqual(parsed["Label"], SERVICE_LABEL)
        self.assertEqual(parsed["ProgramArguments"], sample_args)
        self.assertEqual(parsed["WorkingDirectory"], "/tmp/work&dir")
        self.assertEqual(parsed["EnvironmentVariables"]["PYTHONPATH"], "/tmp/site&packages")
        self.assertTrue(parsed["RunAtLoad"])
        self.assertTrue(parsed["KeepAlive"])
        self.assertEqual(parsed["ProcessType"], "Interactive")

        if sys.platform == "darwin":
            with tempfile.TemporaryDirectory() as fake_home:
                res = prepare_macos_named_launcher(home_dir=Path(fake_home))
                if res is not None:
                    launcher_bin, pkg_root = res
                    self.assertEqual(launcher_bin.name, MACOS_PROCESS_NAME)
                    self.assertTrue(launcher_bin.is_file())
                    self.assertTrue((Path(pkg_root) / "agent_confluo").is_dir())

        # Linux systemd unit properly quotes and escapes % and spaces
        unit = render_linux_systemd_unit(
            ["/usr/bin/python3", "-m", "agent_confluo", "--themes-dir", "/home/u/my 100% themes"],
            working_dir="/home/u/repo",
            env_path="/home/u/.local/bin:/usr/bin",
        )
        self.assertIn("WantedBy=default.target", unit)
        self.assertIn("my 100%% themes", unit)
        self.assertIn("Restart=on-failure", unit)

        # Windows hidden VBS launcher properly doubles quotes and runs hidden (0, False)
        vbs = render_windows_vbs(
            [r"C:\Program Files\Python312\pythonw.exe", "-m", "agent_confluo", "--host", "127.0.0.1", "--port", "7890", "--no-open"],
            working_dir=r"C:\Users\dev\agent-confluo",
        )
        self.assertIn('CreateObject("WScript.Shell")', vbs)
        self.assertIn(", 0, False", vbs)
        self.assertIn("pythonw.exe", vbs)

    def test_optional_cloud_sync_guards_and_entries_builder(self) -> None:
        from agent_confluo.cloud_sync import (
            build_cloud_entries,
            load_cloud_config,
            make_snapshot_key,
            validate_cloud_endpoint,
        )
        from agent_confluo.server import create_server

        # Strictly HTTPS-only (reject plaintext http or embedded credentials)
        self.assertEqual(
            validate_cloud_endpoint("https://confluo.example.com/api/cloud/push"),
            "https://confluo.example.com/api/cloud/push",
        )
        with self.assertRaises(ValueError):
            validate_cloud_endpoint("http://confluo.example.com/api/cloud/push")
        with self.assertRaises(ValueError):
            validate_cloud_endpoint("https://user:pass@confluo.example.com/api/cloud/push")

        # Missing or disabled config returns None (off by default)
        with tempfile.TemporaryDirectory() as td:
            cfg_p = Path(td) / "cloud.json"
            self.assertIsNone(load_cloud_config(cfg_p))
            cfg_p.write_text(
                json.dumps({"enabled": False, "endpoint": "https://confluo.example.com/api/cloud/push", "sync_token": "tok"}),
                encoding="utf-8",
            )
            self.assertIsNone(load_cloud_config(cfg_p))

        # Entries builder produces deterministic slices and supports title redaction
        from unittest.mock import patch
        from agent_confluo.cloud_sync import build_cloud_packs, unpack_binary_entries

        srv, ctx = create_server(host="127.0.0.1", port=0, demo=True)
        try:
            with patch("time.time", return_value=1796756000.0):
                meta, entries = build_cloud_entries(ctx, host_label="TestMac", include_titles=False)
                self.assertEqual(meta["mode"], "cloud")
                self.assertEqual(meta["hostLabel"], "TestMac")
                k7 = make_snapshot_key("7d", "all", "all")
                self.assertIn(k7, entries)
                payload7, h7 = entries[k7]
                snap7 = json.loads(payload7.decode("utf-8"))
                self.assertTrue(snap7["meta"]["cloud"]["enabled"])
                self.assertEqual(len(h7), 64)
                for s in snap7.get("sessions", []):
                    self.assertTrue(str(s.get("title", "")).endswith("Session"))
                # Semantic hash must stay stable across consecutive builds when data is unchanged
                _, entries2 = build_cloud_entries(ctx, host_label="TestMac", include_titles=False)
                self.assertEqual(entries2[k7][1], h7)

                # Binary packs consolidate all slices into at most 2 KV keys (`pack:snaps`, `pack:turns`)
                _, packs1 = build_cloud_packs(ctx, host_label="TestMac", include_titles=False)
                _, packs2 = build_cloud_packs(ctx, host_label="TestMac", include_titles=False)
            self.assertIn("pack:snaps", packs1)
            self.assertLessEqual(len(packs1), 2)
            unpacked = unpack_binary_entries(packs1["pack:snaps"][0])
            self.assertIn("meta", unpacked)
            self.assertIn(k7, unpacked)
            # Every range (1h, today, 1d, 7d, 14d, 30d) with models must pre-build model slices so cloud model selection works across all ranges
            for rng in ("1h", "today", "1d", "7d", "14d", "30d"):
                rk = make_snapshot_key(rng, "all", "all")
                self.assertIn(rk, unpacked)
                rsnap = json.loads(unpacked[rk].decode("utf-8"))
                for m in (rsnap.get("models") or [])[:12]:
                    mk = make_snapshot_key(rng, "all", "all", str(m["id"]), str(m.get("pf") or ""))
                    self.assertIn(mk, unpacked, f"missing cloud model slice {mk}")
                    msnap = json.loads(unpacked[mk].decode("utf-8"))
                    self.assertEqual(msnap["meta"].get("mod"), m["id"])
            self.assertEqual(json.loads(unpacked["meta"].decode("utf-8"))["mode"], "cloud")
            self.assertEqual(packs1["pack:snaps"][1], packs2["pack:snaps"][1])
        finally:
            srv.server_close()

    def test_port_auto_fallback_custom_paths_and_service_overrides(self) -> None:
        import plistlib
        import socket
        import subprocess
        import sys
        from agent_confluo.cache import TelemetryStore
        from agent_confluo.server import create_server
        from agent_confluo.service import (
            collect_service_env_overrides,
            linux_unit_path,
            macos_plist_path,
            read_installed_service_endpoint,
            render_linux_systemd_unit,
            render_macos_plist,
            render_windows_vbs,
            select_available_service_port,
            windows_startup_path,
        )

        # 1. Port conflict triggers callback + auto-fallback to next free port (both library and CLI)
        import os as _os
        blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if _os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            blocker.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        blocker.bind(("127.0.0.1", 0))
        blocker.listen(8)
        busy_port = int(blocker.getsockname()[1])
        try:
            events: list[tuple[int, int]] = []
            srv, ctx = create_server(
                host="127.0.0.1",
                port=busy_port,
                demo=True,
                auto_fallback_port=True,
                on_port_fallback=lambda old_p, new_p: events.append((old_p, new_p)),
            )
            try:
                self.assertEqual(ctx.port_fallback_from, busy_port)
                self.assertNotEqual(ctx.bound_port, busy_port)
                self.assertEqual(events, [(busy_port, ctx.bound_port)])
            finally:
                srv.server_close()

            # Service port selector also detects conflict and advances cleanly
            sel_port, conflict_from = select_available_service_port("127.0.0.1", busy_port)
            self.assertEqual(conflict_from, busy_port)
            self.assertNotEqual(sel_port, busy_port)

            # Foreground CLI reports the conflict first, then reports the actual deployed URL
            repo_root = Path(__file__).resolve().parent.parent
            proc = subprocess.Popen(
                [sys.executable, "-m", "agent_confluo", "--demo", "--no-open", "--port", str(busy_port)],
                cwd=str(repo_root),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                assert proc.stdout is not None
                line1 = proc.stdout.readline()
                line2 = proc.stdout.readline()
                self.assertIn(f"Port {busy_port} is already in use", line1)
                self.assertIn("automatically switched to free port", line1)
                self.assertIn("http://127.0.0.1:", line2)
                self.assertNotIn(f":{busy_port}", line2)
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                if proc.stdout is not None:
                    proc.stdout.close()
                if proc.stderr is not None:
                    proc.stderr.close()
        finally:
            blocker.close()

        # 2. Service env passthrough preserves only allowlisted non-secret path variables
        fake_env = {
            "CODEX_HOME": "/data/my-codex",
            "ANTIGRAVITY_HOME": "/data/my-agy",
            "AGENT_CONFLUO_CACHE_DIR": "/data/cache",
            "AGENT_CONFLUO_CLOUD_TOKEN": "super-secret-token",
            "OPENAI_API_KEY": "sk-secret",
            "CLAUDE_CONFIG_DIR": "bad\nvalue",
        }
        preserved = collect_service_env_overrides(fake_env)
        self.assertEqual(
            preserved,
            {
                "ANTIGRAVITY_HOME": "/data/my-agy",
                "CODEX_HOME": "/data/my-codex",
                "AGENT_CONFLUO_CACHE_DIR": "/data/cache",
            },
        )
        self.assertNotIn("AGENT_CONFLUO_CLOUD_TOKEN", preserved)
        self.assertNotIn("OPENAI_API_KEY", preserved)
        self.assertNotIn("CLAUDE_CONFIG_DIR", preserved)

        # 3. Rendered templates include extra_env and read_installed_service_endpoint parses custom port across OSes
        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            args_custom = ["/opt/bin/confluo", "--host", "127.0.0.1", "--port", "8899", "--no-open", "--cache-dir", "/data/cache"]

            plist_file = macos_plist_path(home)
            plist_file.parent.mkdir(parents=True, exist_ok=True)
            plist_xml = render_macos_plist(
                args_custom,
                working_dir=None,
                log_path=home / "confluo.log",
                home_dir=home,
                env_path="/usr/bin",
                extra_env=preserved,
            )
            plist_file.write_text(plist_xml, encoding="utf-8")
            parsed_plist = plistlib.loads(plist_xml.encode("utf-8"))
            self.assertEqual(parsed_plist["EnvironmentVariables"]["CODEX_HOME"], "/data/my-codex")
            self.assertEqual(read_installed_service_endpoint(platform_name="darwin", home_dir=home), ("127.0.0.1", 8899))

            unit_file = linux_unit_path(home)
            unit_file.parent.mkdir(parents=True, exist_ok=True)
            unit_txt = render_linux_systemd_unit(args_custom, working_dir="/srv/app", env_path="/usr/bin", extra_env=preserved)
            unit_file.write_text(unit_txt, encoding="utf-8")
            self.assertIn('Environment="CODEX_HOME=/data/my-codex"', unit_txt)
            self.assertEqual(read_installed_service_endpoint(platform_name="linux", home_dir=home), ("127.0.0.1", 8899))

            appdata_dir = home / "AppData" / "Roaming"
            vbs_file = windows_startup_path(appdata=str(appdata_dir), home_dir=home)
            vbs_file.parent.mkdir(parents=True, exist_ok=True)
            vbs_txt = render_windows_vbs(
                [r"C:\Python312\pythonw.exe", "-m", "agent_confluo", "--host", "localhost", "--port", "8899", "--no-open"],
                working_dir=r"C:\dev",
                extra_env={"CODEX_HOME": r"D:\my-codex"},
            )
            vbs_file.write_text(vbs_txt, encoding="utf-8")
            self.assertIn('procEnv("CODEX_HOME") = "D:\\my-codex"', vbs_txt)
            self.assertEqual(
                read_installed_service_endpoint(platform_name="win32", appdata=str(appdata_dir), home_dir=home),
                ("localhost", 8899),
            )

            # 4. Data source summary reports actual resolved custom root path
            custom_codex = home / "custom-codex"
            custom_cache = home / "custom-cache"
            store = TelemetryStore(cache_dir=custom_cache, codex_root=custom_codex)
            _, sources = store.get_source_summary()
            codex_src = next(s for s in sources if s["id"] == "Codex")
            self.assertTrue(codex_src["path"].endswith("custom-codex/sessions/"))

    def test_opt_in_update_checker_cache_security_and_http_endpoints(self) -> None:
        import http.client
        import threading
        from agent_confluo.server import create_server
        from agent_confluo.updater import (
            GITHUB_MAIN_COMMIT_API,
            GITHUB_RELEASES_API,
            GITHUB_REPO_URL,
            check_for_updates,
            detect_install_info,
            is_newer_version,
            load_cached_update_status,
            parse_semver,
        )

        # 1. Semver comparison & install-method classification
        self.assertEqual(parse_semver("v0.2.1"), (0, 2, 1))
        self.assertTrue(is_newer_version("v0.2.0", "0.1.0"))
        self.assertFalse(is_newer_version("v0.1.0", "0.1.0"))
        self.assertFalse(is_newer_version("v0.0.9", "0.1.0"))

        uv_info = detect_install_info(
            pkg_file=Path("/Users/demo/.local/share/uv/tools/agent-confluo/lib/python3.12/site-packages/agent_confluo/updater.py"),
            python_exe="/Users/demo/.local/share/uv/tools/agent-confluo/bin/python3",
        )
        self.assertEqual(uv_info["method"], "uv")
        self.assertIn("uv tool install", uv_info["rawCommand"])

        pipx_info = detect_install_info(
            pkg_file=Path("/Users/demo/.local/pipx/venvs/agent-confluo/lib/python3.12/site-packages/agent_confluo/updater.py"),
            python_exe="/Users/demo/.local/pipx/venvs/agent-confluo/bin/python3",
        )
        self.assertEqual(pipx_info["method"], "pipx")
        self.assertIn("pipx install --force", pipx_info["rawCommand"])

        with tempfile.TemporaryDirectory() as td:
            cache_file = Path(td) / "update_cache.json"
            fake_install = {
                "method": "uv",
                "repoRoot": "",
                "commit": "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "commitShort": "1111111",
                "branch": "",
                "dirty": False,
                "upgradeCommand": "confluo update",
                "rawCommand": "uv tool upgrade agent-confluo --reinstall",
            }

            # 2. Cached read with absent cache makes zero network calls
            init_st = load_cached_update_status(cache_file, install_info=fake_install)
            self.assertFalse(init_st["checked"])
            self.assertFalse(init_st["hasUpdate"])

            # 3. Release check detects newer release and sanitizes untrusted URLs
            calls: list[str] = []

            def _fetch_release(url: str, _timeout: float):
                calls.append(url)
                return (
                    200,
                    {
                        "tag_name": "v0.9.0",
                        "name": "v0.9.0",
                        "body": "## Highlights\n- Added opt-in update check\n- Faster refresh",
                        "html_url": "https://evil.example.com/phish",
                        "published_at": "2026-12-09T00:00:00Z",
                    },
                    "",
                )

            st_rel = check_for_updates(cache_file, force=True, fetcher=_fetch_release, install_info=fake_install)
            self.assertTrue(st_rel["ok"])
            self.assertTrue(st_rel["hasUpdate"])
            self.assertEqual(st_rel["latestVersion"], "0.9.0")
            self.assertEqual(st_rel["releaseUrl"], GITHUB_REPO_URL)
            self.assertEqual(calls, [GITHUB_RELEASES_API])

            # Cooldown prevents duplicate GitHub calls right after a check
            st_cached = check_for_updates(cache_file, force=False, fetcher=_fetch_release, install_info=fake_install)
            self.assertEqual(st_cached["status"], "cached")
            self.assertEqual(len(calls), 1)

            # 4. Fallback to main commit when releases/latest returns 404
            cache_file2 = Path(td) / "update_cache_commit.json"
            calls2: list[str] = []

            def _fetch_commit(url: str, _timeout: float):
                calls2.append(url)
                if url == GITHUB_RELEASES_API:
                    return 404, None, "Not Found"
                return (
                    200,
                    [
                        {
                            "sha": "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "html_url": f"{GITHUB_REPO_URL}/commit/2222222",
                            "commit": {
                                "message": "feat: opt-in update check\n\nmore details",
                                "committer": {"date": "2026-12-09T06:00:00Z"},
                            },
                        }
                    ],
                    "",
                )

            st_cmt = check_for_updates(cache_file2, force=True, fetcher=_fetch_commit, install_info=fake_install)
            self.assertTrue(st_cmt["ok"])
            self.assertTrue(st_cmt["hasUpdate"])
            self.assertEqual(st_cmt["source"], "commit")
            self.assertEqual(st_cmt["latestCommit"], "2222222")
            self.assertEqual(calls2, [GITHUB_RELEASES_API, GITHUB_MAIN_COMMIT_API])

            # Once local install matches the commit, cached read auto-clears hasUpdate without hitting network
            upgraded_install = {**fake_install, "commit": "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "commitShort": "2222222"}
            reconciled = load_cached_update_status(cache_file2, install_info=upgraded_install)
            self.assertFalse(reconciled["hasUpdate"])

            # 5. Offline failure degrades cleanly without crashing
            cache_file3 = Path(td) / "update_cache_offline.json"
            st_off = check_for_updates(
                cache_file3,
                force=True,
                fetcher=lambda _u, _t: (0, None, "timed out"),
                install_info=fake_install,
            )
            self.assertFalse(st_off["ok"])
            self.assertEqual(st_off["status"], "offline")

            # 6. HTTP endpoints enforce CSRF and perform zero network calls on GET / manual POST
            srv, ctx = create_server(host="127.0.0.1", port=0, demo=True)
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                port = ctx.bound_port
                con = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                con.request("GET", "/api/update")
                resp = con.getresponse()
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(body["ok"])
                self.assertFalse(body["hasUpdate"])

                # POST without X-Confluo-Request -> 403
                con.request("POST", "/api/update/check", body=b'{"force":false,"policy":"manual"}', headers={"Content-Type": "application/json"})
                resp_forb = con.getresponse()
                resp_forb.read()
                self.assertEqual(resp_forb.status, 403)

                # POST with CSRF header -> 200
                con.request(
                    "POST",
                    "/api/update/check",
                    body=b'{"force":false,"policy":"manual"}',
                    headers={"Content-Type": "application/json", "X-Confluo-Request": "1"},
                )
                resp_ok = con.getresponse()
                body_ok = json.loads(resp_ok.read().decode("utf-8"))
                self.assertEqual(resp_ok.status, 200)
                self.assertTrue(body_ok["ok"])
                con.close()
            finally:
                srv.shutdown()
                srv.server_close()

    def test_today_range_and_cloud_quota_sync_behavior(self) -> None:
        from datetime import datetime
        from unittest.mock import patch
        from agent_confluo.aggregator import _build_time_grid, build_live_snapshot
        from agent_confluo.cloud_sync import build_cloud_entries, load_cloud_config
        from agent_confluo.demo_data import build_demo_snapshot
        from agent_confluo.server import ConfluoContext

        # 1. `today` time grid starts at exact local midnight with 10-min buckets up to current time
        sample_dt = datetime(2026, 12, 9, 14, 25, 0).astimezone()
        start_ts, end_ts, starts, labels = _build_time_grid("today", sample_dt.timestamp())
        self.assertEqual(labels[0], "00:00")
        self.assertEqual(labels[-1], "14:20")
        self.assertEqual(len(labels), 14 * 6 + 3)
        self.assertAlmostEqual(end_ts - start_ts, len(labels) * 600.0, delta=1.0)

        # 1b. Rolling `1d` & `1h` grids MUST cover exact full 24h / 1h (`floor_1m(now) - 86400` / `- 3600`)
        # without prematurely truncating the trailing 1-9 minutes, while remaining deterministic within a minute!
        roll_dt = datetime(2026, 12, 26, 5, 1, 30).astimezone()
        roll_ts = roll_dt.timestamp()
        roll_min_ts = roll_dt.replace(second=0, microsecond=0).timestamp()
        s1d, e1d, st1d, lb1d = _build_time_grid("1d", roll_ts)
        self.assertAlmostEqual(s1d, roll_min_ts - 86400.0, places=3)
        self.assertGreaterEqual(e1d, roll_ts)
        self.assertEqual(lb1d[0], "05:00")
        self.assertEqual(lb1d[-1], "05:00")
        self.assertEqual(len(st1d), 145)
        self.assertLessEqual(st1d[0], s1d)
        # Deterministic across sub-second jitter within the same minute (preserves cloud pack SHA-256 stability)
        self.assertEqual(_build_time_grid("1d", roll_ts)[:2], _build_time_grid("1d", roll_ts + 0.5)[:2])
        s1h, e1h, st1h, lb1h = _build_time_grid("1h", roll_ts)
        self.assertAlmostEqual(s1h, roll_min_ts - 3600.0, places=3)
        self.assertGreaterEqual(e1h, roll_ts)
        self.assertEqual(lb1h[0], "04:01")
        self.assertEqual(lb1h[-1], "05:01")
        self.assertEqual(len(st1h), 61)
        self.assertLessEqual(st1h[0], s1h)

        # 2. Demo snapshot supports `today`
        demo_today = build_demo_snapshot(rng="today")
        self.assertEqual(demo_today["meta"]["rng"], "today")
        self.assertGreaterEqual(len(demo_today["series"]["labels"]), 6)
        self.assertEqual(demo_today["series"]["labels"][0], "00:00")

        # 3. Live snapshot `today` strictly filters out yesterday calls and includes today calls
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            codex_root = root / ".codex"
            sess_dir = codex_root / "sessions" / "2026" / "12" / "09"
            sess_dir.mkdir(parents=True, exist_ok=True)
            mid_ts = datetime(2026, 12, 9, 0, 0, 0).astimezone().timestamp()
            yest_iso = datetime.fromtimestamp(mid_ts - 3600.0).astimezone().isoformat()
            today_iso = datetime.fromtimestamp(mid_ts + 7200.0).astimezone().isoformat()
            lines = [
                json.dumps({"timestamp": yest_iso, "type": "session_meta", "payload": {"session_id": "sess-today-check", "cwd": "/tmp"}}),
                json.dumps({"timestamp": yest_iso, "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}}),
                json.dumps(
                    {
                        "timestamp": yest_iso,
                        "type": "token_usage_record",
                        "payload": {
                            "response_id": "resp_yest_1",
                            "usage": {
                                "input_tokens": 1000,
                                "cached_input_tokens": 800,
                                "cache_write_input_tokens": 0,
                                "output_tokens": 120,
                                "reasoning_output_tokens": 20,
                                "total_tokens": 1120,
                            },
                        },
                    }
                ),
                json.dumps(
                    {
                        "timestamp": today_iso,
                        "type": "token_usage_record",
                        "payload": {
                            "response_id": "resp_today_1",
                            "usage": {
                                "input_tokens": 2000,
                                "cached_input_tokens": 1800,
                                "cache_write_input_tokens": 0,
                                "output_tokens": 250,
                                "reasoning_output_tokens": 50,
                                "total_tokens": 2250,
                            },
                        },
                    }
                ),
            ]
            (sess_dir / "rollout-2026-12-09.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache",
                codex_root=codex_root,
                agy_root=root / ".agy",
                claude_root=root / ".claude",
                pi_root=root / ".pi",
                t3_db_paths=[],
            )
            store.sync()

            snap_today = build_live_snapshot(store, rng="today", now_ts=sample_dt.timestamp())
            self.assertEqual(snap_today["meta"]["rng"], "today")
            self.assertEqual(snap_today["kpi"]["calls"], 1)
            snap_1d = build_live_snapshot(store, rng="1d", now_ts=sample_dt.timestamp())
            self.assertEqual(snap_1d["kpi"]["calls"], 2)

            # 4. sync_quotas only increments _quota_rev when note == 'synced'
            ctx = ConfluoContext(store=store, demo=False, bound_port=7890)
            with (
                patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(store.cache_dir / "cursor_auth.json"),
                           CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                patch("agent_confluo.server.sync_agy_quota", return_value=([], 100.0, "cached")),
                patch("agent_confluo.server.sync_codex_quota", return_value=(None, 100.0, "cached")),
            ):
                r1 = ctx.sync_quotas(force=False, min_cooldown_sec=900)
                self.assertFalse(r1["refreshed"])
                self.assertEqual(ctx._quota_rev, 0)
            with (
                patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(store.cache_dir / "cursor_auth.json"),
                           CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                patch("agent_confluo.server.sync_agy_quota", return_value=([], 200.0, "synced")),
                patch("agent_confluo.server.sync_codex_quota", return_value=(None, 100.0, "cached")),
            ):
                r2 = ctx.sync_quotas(force=False, min_cooldown_sec=900)
                self.assertTrue(r2["refreshed"])
                self.assertEqual(ctx._quota_rev, 1)

            # 5. Cloud config parses quota_sync_interval_sec and cloud entries include `today` + `meta.cloud.syncedAt`
            cfg_file = root / "cloud.json"
            cfg_file.write_text(
                json.dumps(
                    {
                        "enabled": True,
                        "endpoint": "https://example.com/api/cloud/push",
                        "sync_token": "tok-123",
                        "quota_sync_interval_sec": 600,
                    }
                ),
                encoding="utf-8",
            )
            cfg = load_cloud_config(cfg_file)
            self.assertIsNotNone(cfg)
            assert cfg is not None
            self.assertEqual(cfg.quota_sync_interval_sec, 600)

            meta, entries = build_cloud_entries(ctx, host_label="Mac")
            self.assertIn("snap:today|all|all||", entries)
            today_slice = json.loads(entries["snap:today|all|all||"][0].decode("utf-8"))
            self.assertEqual(today_slice["meta"]["cloud"]["syncedAt"], meta["syncedAt"])

    def test_native_db_timings_and_all_platform_parser_upgrades(self) -> None:
        """Verify Antigravity native DB timings, 85%-clamp removal, Pi/OMP, Claude Code, and Codex item_completed."""
        import os
        import sqlite3
        from datetime import datetime, timedelta
        from unittest.mock import patch

        from agent_confluo.aggregator import _build_turn_list
        from agent_confluo.parsers.antigravity import discover_agy_files
        from agent_confluo.parsers.claude_code import discover_claude_files, load_claude_historical_daily_tokens
        from agent_confluo.parsers.pi_agent import discover_pi_files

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

        def _pb_duration(sec: int, nanos: int) -> bytes:
            b = b""
            if sec:
                b += _pb_fld_varint(1, sec)
            if nanos:
                b += _pb_fld_varint(2, nanos)
            return b

        def _pb_gen_meta(
            *,
            uncached_in: int,
            cache_read: int,
            out_tok: int,
            thinking_tok: int,
            ttft_s: float,
            stream_s: float,
            model: str,
            last_step_idx: int,
        ) -> bytes:
            usage_b = (
                _pb_fld_varint(2, uncached_in)
                + _pb_fld_varint(3, out_tok)
                + (_pb_fld_varint(5, cache_read) if cache_read else b"")
                + (_pb_fld_varint(9, thinking_tok) if thinking_tok else b"")
                + _pb_fld_varint(10, max(0, out_tok - thinking_tok))
            )
            t_sec = int(ttft_s)
            t_ns = int(round((ttft_s - t_sec) * 1e9))
            s_sec = int(stream_s)
            s_ns = int(round((stream_s - s_sec) * 1e9))
            kv_b = _pb_fld_bytes(1, b"last_step_index") + _pb_fld_bytes(2, str(last_step_idx).encode())
            chat_b = (
                _pb_fld_bytes(4, usage_b)
                + _pb_fld_bytes(11, _pb_duration(t_sec, t_ns))
                + _pb_fld_bytes(12, _pb_duration(s_sec, s_ns))
                + _pb_fld_bytes(19, model.encode())
                + _pb_fld_bytes(20, kv_b)
            )
            return _pb_fld_bytes(1, chat_b)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            now = datetime.now().astimezone().replace(hour=12, minute=0, second=0, microsecond=0).timestamp()
            t0 = now - 600.0

            # 1. Antigravity: transcript.jsonl enriched by sibling conversations/<cid>.db + standalone CLI .db
            agy_root = root / "agy"
            cid = "11111111-2222-3333-4444-555555555555"
            tr_path = agy_root / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
            tr_path.parent.mkdir(parents=True)
            tr_path.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "USER_INPUT", "created_at": _iso(t0), "content": "Test AGY native DB"}),
                        # Turn 1: TTFT=10.0s, stream=1.2s (TTFT is 89.3% > 85% — MUST NOT be clamped!)
                        json.dumps({
                            "type": "PLANNER_RESPONSE",
                            "step_index": 1,
                            "created_at": _iso(t0 + 1),
                            "model": "gemini-4-neon-xhigh",
                            "input_tokens": 2000,
                            "cache_read_tokens": 20000,
                            "output_tokens": 300,
                            "thinking": "short summary",
                        }),
                        # Turn 2: single-chunk buffered tool call (stream=0.004s < 0.15s) -> exact E2E kept, TTFT/OTPS not polluted!
                        json.dumps({
                            "type": "PLANNER_RESPONSE",
                            "step_index": 5,
                            "created_at": _iso(t0 + 30),
                            "model": "gemini-4-neon-xhigh",
                            "input_tokens": 1500,
                            "cache_read_tokens": 22000,
                            "output_tokens": 600,
                            "tool_calls": [{"name": "run_command"}],
                        }),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            conv_dir = agy_root / "conversations"
            conv_dir.mkdir(parents=True)
            db_path = conv_dir / f"{cid}.db"
            con = sqlite3.connect(str(db_path))
            con.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB, size INTEGER DEFAULT 0)")
            con.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                (0, _pb_gen_meta(uncached_in=2000, cache_read=20000, out_tok=300, thinking_tok=180, ttft_s=10.0, stream_s=1.2, model="gemini-4-neon", last_step_idx=0)),
            )
            con.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                (1, _pb_gen_meta(uncached_in=1500, cache_read=22000, out_tok=600, thinking_tok=20, ttft_s=12.0, stream_s=0.004, model="gemini-4-neon", last_step_idx=4)),
            )
            con.commit()
            con.close()

            # Standalone DB-only conversation (no brain/*/transcript.jsonl)
            db_only_cid = "aaaa1111-bbbb-2222-cccc-333333333333"
            db_only_path = conv_dir / f"{db_only_cid}.db"
            con2 = sqlite3.connect(str(db_only_path))
            con2.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB, size INTEGER DEFAULT 0)")
            con2.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB)")
            step_ts_blob = _pb_fld_bytes(1, _pb_duration(int(t0 + 60), 0))
            con2.execute("INSERT INTO steps (idx, step_type, metadata) VALUES (?, ?, ?)", (1, 15, step_ts_blob))
            con2.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?, ?)",
                (0, _pb_gen_meta(uncached_in=1000, cache_read=5000, out_tok=400, thinking_tok=250, ttft_s=2.0, stream_s=2.0, model="gemini-4-neon", last_step_idx=0)),
            )
            con2.commit()
            con2.close()

            agy_files = discover_agy_files(agy_root)
            self.assertEqual(len(agy_files), 2)

            # 2. Pi (official durationMs + non-assistant usage entries) + Oh My Pi (native ttft & duration)
            pi_root = root / "pi"
            pi_sess = pi_root / "sessions" / "proj-x"
            pi_sess.mkdir(parents=True)
            (pi_sess / "pi-native.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": "pi-up-1", "cwd": "/tmp/proj-x"}),
                        json.dumps({"type": "model_change", "provider": "anthropic", "modelId": "claude-sonnet-4-6"}),
                        json.dumps({"type": "message", "id": "u1", "timestamp": _iso(t0 + 10), "message": {"role": "user", "content": "Hello Pi"}}),
                        json.dumps({
                            "type": "message",
                            "id": "a1",
                            "timestamp": _iso(t0 + 18),
                            "message": {
                                "role": "assistant",
                                "provider": "anthropic",
                                "model": "claude-sonnet-4-6",
                                "responseModel": "claude-sonnet-4-6",
                                "usage": {"input": 500, "cacheRead": 4000, "cacheWrite": 0, "output": 300, "cost": {"total": 0.01}},
                                "durationMs": 4500,
                                "timestamp": int((t0 + 13.5) * 1000),
                            },
                        }),
                        # Non-assistant billable records: usage, compaction.usage, branch_summary.usage, toolResult.usage
                        json.dumps({"type": "usage", "id": "us1", "kind": "cache_warm", "timestamp": _iso(t0 + 20), "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 100, "cacheRead": 4000, "output": 20, "cost": {"total": 0.002}}}),
                        json.dumps({"type": "compaction", "id": "cp1", "timestamp": _iso(t0 + 25), "usage": {"input": 800, "output": 150, "cost": {"total": 0.005}}}),
                        json.dumps({"type": "branch_summary", "id": "bs1", "timestamp": _iso(t0 + 30), "usage": {"input": 400, "output": 80, "cost": {"total": 0.003}}}),
                        json.dumps({"type": "message", "id": "tr1", "timestamp": _iso(t0 + 35), "message": {"role": "toolResult", "toolName": "web_search", "isError": False, "durationMs": 1200, "usage": {"input": 200, "output": 50, "cost": {"total": 0.001}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Oh My Pi session with native ttft & duration & model_usage
            omp_sess = root / "omp_home" / "agent" / "sessions" / "proj-omp"
            omp_sess.mkdir(parents=True)
            (omp_sess / "omp-sess.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": "omp-up-1", "cwd": "/tmp/proj-omp"}),
                        json.dumps({
                            "type": "message",
                            "id": "oa1",
                            "timestamp": _iso(t0 + 50),
                            "message": {
                                "role": "assistant",
                                "provider": "openai",
                                "model": "gpt-5.4",
                                "usage": {"input": 600, "cacheRead": 5000, "output": 500, "cost": {"total": 0.02}},
                                "duration": 6000,
                                "ttft": 1000,
                                "completedAt": int((t0 + 50) * 1000),
                            },
                        }),
                        json.dumps({
                            "type": "model_usage",
                            "id": "omu1",
                            "purpose": "title",
                            "timestamp": _iso(t0 + 55),
                            "provider": "openai",
                            "model": "gpt-5.4",
                            "duration": 2000,
                            "ttft": 500,
                            "usage": {"input": 300, "output": 150, "cost": {"total": 0.004}},
                        }),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"PI_CODING_AGENT_DIR": str(pi_root), "OMP_HOME": str(root / "omp_home")}, clear=False):
                discovered_pi = discover_pi_files()
                self.assertEqual(len(discovered_pi), 2)
            omp_parsed = parse_pi_file(omp_sess / "omp-sess.jsonl")
            self.assertEqual(len(omp_parsed.calls), 2)
            self.assertTrue(omp_parsed.calls[0].has_native_timing)
            self.assertAlmostEqual(omp_parsed.calls[0].ttft_sec or 0.0, 1.0, places=2)
            self.assertAlmostEqual(omp_parsed.calls[0].duration_sec or 0.0, 6.0, places=2)
            self.assertTrue(omp_parsed.calls[1].has_native_timing)
            self.assertEqual(omp_parsed.calls[1].cmd, "title")

            # 3. Claude Code: turn_duration + transcripts/ + multi-path CLAUDE_CONFIG_DIR + stats-cache.json
            cl_root = root / "claude_a"
            cl_proj = cl_root / "projects" / "myproj"
            cl_proj.mkdir(parents=True)
            cl_trans = cl_root / "transcripts"
            cl_trans.mkdir(parents=True)
            (cl_proj / "cl-sess-1.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "user", "sessionId": "cl-sess-1", "timestamp": _iso(t0 + 100), "message": {"role": "user", "content": "Explain design"}}),
                        json.dumps({"type": "assistant", "sessionId": "cl-sess-1", "timestamp": _iso(t0 + 105), "message": {"id": "cm1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 500, "cache_read_input_tokens": 6000, "output_tokens": 250}, "content": [{"type": "text", "text": "Here is the design."}]}}),
                        json.dumps({"type": "system", "subtype": "turn_duration", "durationMs": 4200, "timestamp": _iso(t0 + 105)}),
                        # Multi-step tool turn: tool_result user line continues same turn, turn_duration attributes leftover to tool_sec
                        json.dumps({"type": "user", "sessionId": "cl-sess-1", "timestamp": _iso(t0 + 120), "message": {"role": "user", "content": "Run grep"}}),
                        json.dumps({"type": "assistant", "sessionId": "cl-sess-1", "timestamp": _iso(t0 + 123), "message": {"id": "cm2", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 200, "cache_read_input_tokens": 6200, "output_tokens": 80}, "content": [{"type": "tool_use", "name": "Grep"}]}}),
                        json.dumps({"type": "user", "sessionId": "cl-sess-1", "timestamp": _iso(t0 + 127), "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "match"}]}}),
                        json.dumps({"type": "assistant", "sessionId": "cl-sess-1", "timestamp": _iso(t0 + 130), "message": {"id": "cm3", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 300, "cache_read_input_tokens": 6500, "output_tokens": 120}, "content": [{"type": "text", "text": "Found it"}]}}),
                        json.dumps({"type": "system", "subtype": "turn_duration", "durationMs": 10000, "timestamp": _iso(t0 + 130)}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            cl_root_b = root / "claude_b"
            (cl_root_b / "projects" / "other").mkdir(parents=True)
            (cl_root_b / "projects" / "other" / "cl-sess-2.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": "cl-sess-2", "timestamp": _iso(t0 + 140), "message": {"id": "cb1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 100, "output_tokens": 50}}}) + "\n",
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": f"{cl_root}, {cl_root_b}"}, clear=False):
                self.assertEqual(len(discover_claude_files()), 2)

            # stats-cache.json historical day (45 days ago -> included) + today (already in JSONL -> NOT double-counted!)
            old_day = (datetime.fromtimestamp(now).astimezone().date() - timedelta(days=45))
            today_d = datetime.fromtimestamp(now).astimezone().date()
            (cl_root / "stats-cache.json").write_text(
                json.dumps({
                    "dailyModelTokens": [
                        {"date": old_day.isoformat(), "tokensByModel": {"claude-sonnet-4-6": {"inputTokens": 100000, "outputTokens": 50000, "cacheReadInputTokens": 850000, "cacheCreationInputTokens": 0}}},
                        {"date": today_d.isoformat(), "tokensByModel": {"claude-sonnet-4-6": 9999999}},
                    ]
                }),
                encoding="utf-8",
            )
            cl_hist = load_claude_historical_daily_tokens(cl_root)
            self.assertEqual(cl_hist[(old_day.year, old_day.month, old_day.day)], 1_000_000)

            # 4. Codex: item_completed (UserMessage -> Reasoning -> AgentMessage -> token_usage_record + McpToolCall)
            cdx_root = root / "codex"
            cdx_sess = cdx_root / "sessions" / "2026" / "12" / "09"
            cdx_sess.mkdir(parents=True)
            u_ms = int(t0 + 200) * 1000
            r_start_ms = u_ms + 2000  # 2.0s TTFT
            a_end_ms = r_start_ms + 10000  # 10.0s decode -> 500 tok / 10.0s = 50.0 t/s OTPS
            (cdx_sess / "rollout-item-comp.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": _iso(t0 + 199), "type": "session_meta", "payload": {"id": "cdx-ic-1"}}),
                        json.dumps({"timestamp": _iso(t0 + 199.5), "type": "turn_context", "payload": {"model": "gpt-5.4", "effort": "high"}}),
                        json.dumps({"timestamp": _iso(u_ms / 1000.0), "type": "event_msg", "payload": {"type": "item_completed", "started_at_ms": u_ms, "completed_at_ms": u_ms, "item": {"type": "UserMessage", "id": "u1"}}}),
                        json.dumps({"timestamp": _iso((r_start_ms + 50) / 1000.0), "type": "event_msg", "payload": {"type": "item_completed", "started_at_ms": r_start_ms, "completed_at_ms": r_start_ms + 50, "item": {"type": "Reasoning", "id": "rs1"}}}),
                        json.dumps({"timestamp": _iso(a_end_ms / 1000.0), "type": "event_msg", "payload": {"type": "item_completed", "started_at_ms": r_start_ms + 100, "completed_at_ms": a_end_ms, "item": {"type": "AgentMessage", "id": "am1"}}}),
                        json.dumps({"timestamp": _iso(a_end_ms / 1000.0), "type": "token_usage_record", "payload": {"response_id": "resp-ic-1", "usage": {"input_tokens": 10000, "cached_input_tokens": 8000, "output_tokens": 500, "reasoning_output_tokens": 100}}}),
                        json.dumps({"timestamp": _iso((a_end_ms + 1500) / 1000.0), "type": "event_msg", "payload": {"type": "item_completed", "started_at_ms": a_end_ms + 200, "completed_at_ms": a_end_ms + 1500, "item": {"type": "McpToolCall", "id": "mcp1"}}}),
                        json.dumps({"timestamp": _iso((a_end_ms + 4500) / 1000.0), "type": "token_usage_record", "payload": {"response_id": "resp-ic-2", "usage": {"input_tokens": 11000, "cached_input_tokens": 9000, "output_tokens": 120, "reasoning_output_tokens": 0}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=cdx_root,
                claude_root=cl_root,
                pi_root=pi_root,
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="all", now_ts=now)

            # Verify Antigravity native timing (TTFT=10.0s & 2.0s -> NO "估" prefix; thinking_tokens=180 & 250 exact!)
            agy_h = next(h for h in snap["harnesses"] if h["id"] == "Antigravity")
            self.assertFalse(agy_h["rawEst"])
            self.assertNotIn("估", agy_h["ttftStr"])
            self.assertEqual(agy_h["calls"], 3)  # 2 from transcript+db + 1 standalone db
            # Native OTPS = (300 + 400) / (1.2 + 2.0) = 700 / 3.2 = 218.8 t/s (degenerate 0.004s call excluded!)
            self.assertAlmostEqual(agy_h["raw"], 218.8, delta=0.2)

            # Verify >85% native TTFT (10.0s out of 11.2s = 89.3%) is NOT clamped in turn breakdown!
            agy_sess = next(s for s in snap["sessions"] if s["rawId"] == cid)
            t1_ui = agy_sess["turns"][0]
            self.assertFalse(t1_ui["ttftEst"])
            self.assertAlmostEqual(t1_ui["ttft"], 10.0, places=2)
            self.assertAlmostEqual(t1_ui["p"], 10.0, places=2)
            self.assertAlmostEqual(t1_ui["raw"], 250.0, delta=0.5)
            self.assertEqual(t1_ui["reas"], 180)
            # Degenerate single-chunk buffered call keeps exact duration & E2E, does NOT fabricate fake OTPS!
            t2_ui = agy_sess["turns"][1]
            self.assertAlmostEqual(t2_ui["durSec"], 12.004, delta=0.02)
            self.assertEqual(t2_ui["ttft"], "-")
            self.assertEqual(t2_ui["raw"], "-")

            # Verify Codex item_completed native TTFT=2.0s & OTPS=50.0 t/s (NO "估") and McpToolCall tool_sec=1.3s!
            cdx_h = next(h for h in snap["harnesses"] if h["id"] == "Codex")
            self.assertFalse(cdx_h["rawEst"])
            self.assertEqual(cdx_h["ttftStr"], "2.00s")
            self.assertAlmostEqual(cdx_h["raw"], 50.0, delta=0.2)
            cdx_sess = next(s for s in snap["sessions"] if s["pf"] == "Codex")
            self.assertAlmostEqual(cdx_sess["turns"][1]["t"], 1.3, delta=0.05)

            # Verify Pi captured all 5 billable entries (assistant + usage + compaction + branch_summary + toolResult) & durationMs
            pi_h = next(h for h in snap["harnesses"] if h["id"] == "Pi")
            self.assertEqual(pi_h["calls"], 5)
            pi_sess = next(s for s in snap["sessions"] if s["pf"] == "Pi")
            self.assertAlmostEqual(pi_sess["turns"][0]["durSec"], 4.5, delta=0.05)

            # Verify Claude Code turn_duration (4.2s single-step, 4.0s leftover tool_sec on multi-step) & stats-cache backfill
            cl_sess = next(s for s in snap["sessions"] if s["pf"] == "Claude Code")
            self.assertAlmostEqual(cl_sess["turns"][0]["durSec"], 4.2, delta=0.05)
            self.assertAlmostEqual(cl_sess["turns"][2]["t"], 4.0, delta=0.2)
            self.assertTrue(snap["meta"]["hasPrunedHistory"])
            old_day_entry = next(d for d in snap["actDays"] if d["iso"] == old_day.isoformat())
            self.assertAlmostEqual(old_day_entry["byPf"]["Claude Code"], 1.0, places=3)
            # Today's Claude Code activity MUST come strictly from JSONL (~0.02M), NOT double-counted with 9.99M from stats-cache!
            today_entry = next(d for d in snap["actDays"] if d["iso"] == today_d.isoformat())
            self.assertLess(today_entry["byPf"]["Claude Code"], 0.1)

            # Verify non-native regression-estimated short-output turn is NOT clamped to 85%
            est_turns, _ = _build_turn_list(
                [
                    {
                        "platform": "Claude Code",
                        "model_display": "Claude Sonnet 4.6",
                        "turn_index": 1,
                        "ts": t0,
                        "total_input": 10000,
                        "uncached_input": 1000,
                        "cache_read": 9000,
                        "output_tokens": 50,
                        "reasoning_tokens": 0,
                        "duration_sec": 10.0,
                        "ttft_sec": None,
                        "tool_sec": 0.0,
                        "gap_sec": 0.0,
                        "cmd": "final",
                        "cost_usd": 0.01,
                        "is_error": 0,
                        "is_retry": 0,
                        "is_compaction": 0,
                        "has_native_timing": 0,
                    }
                ],
                now,
                fit_map={("Claude Code", "Claude Sonnet 4.6"): {"ttft": 6.0, "otps": 100.0, "r": 0.95, "n": 40}},
            )
            # 50 tok / 100 t/s = 0.5s decode -> TTFT = 9.5s (95% > 85%, NOT clamped!), OTPS = 100.0 t/s!
            self.assertTrue(est_turns[0]["ttftEst"])
            self.assertAlmostEqual(est_turns[0]["ttft"], 9.5, places=2)
            self.assertAlmostEqual(est_turns[0]["p"], 9.5, places=2)
            self.assertAlmostEqual(est_turns[0]["raw"], 100.0, delta=0.5)

            # Verify incremental sync picks up an update to conversations/<cid>.db even if transcript.jsonl is untouched!
            con_u = sqlite3.connect(str(db_path))
            con_u.execute(
                "UPDATE gen_metadata SET data = ? WHERE idx = 0",
                (_pb_gen_meta(uncached_in=2000, cache_read=20000, out_tok=300, thinking_tok=210, ttft_s=5.0, stream_s=1.5, model="gemini-4-neon", last_step_idx=0),),
            )
            con_u.commit()
            con_u.close()
            # Ensure mtime moves visibly on fast filesystems
            cur_st = db_path.stat()
            os.utime(db_path, ns=(cur_st.st_atime_ns, cur_st.st_mtime_ns + 5_000_000_000))
            sync_res2 = store.sync()
            self.assertGreaterEqual(sync_res2["parsedFiles"], 1)
            snap2 = build_live_snapshot(store, rng="1h", pf="Antigravity", now_ts=now)
            agy_sess2 = next(s for s in snap2["sessions"] if s["rawId"] == cid)
            self.assertAlmostEqual(agy_sess2["turns"][0]["ttft"], 5.0, places=2)
            self.assertEqual(agy_sess2["turns"][0]["reas"], 210)

    def test_rolling_regression_pi_sidecars_and_local_claude_otlp(self) -> None:
        """Verify dynamic rolling Theil-Sen regression, Pi pi-tps/confluo-timing sidecars, and local Claude OTLP."""
        import gzip
        import http.client
        import os
        import threading
        from agent_confluo.server import create_server

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            now = time.time()

            # 1. Dynamic Rolling Theil-Sen Regression: slow early regime (40 t/s, days -5..-4) vs fast recent regime (120 t/s, last 12h)
            cl_root = root / "claude"
            cl_proj = cl_root / "projects" / "rolling-proj"
            cl_proj.mkdir(parents=True)
            roll_lines: list[str] = []
            # 24 early calls (5 days ago & 4 days ago, 12/day): dur = 4.0 + out / 40.0
            for idx in range(24):
                day_off = 5 if idx < 12 else 4
                out_tok = 80 + (idx % 12) * 100
                dur_s = 4.0 + out_tok / 40.0
                t_call = now - day_off * 86400 + (idx % 12) * 300
                roll_lines.append(json.dumps({"type": "user", "sessionId": "cl-roll-1", "timestamp": _iso(t_call - dur_s), "message": {"role": "user", "content": f"early {idx}"}}))
                roll_lines.append(json.dumps({"type": "assistant", "sessionId": "cl-roll-1", "requestId": f"req_e_{idx}", "timestamp": _iso(t_call), "message": {"id": f"me_{idx}", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 500, "cache_read_input_tokens": 8000, "output_tokens": out_tok}, "content": [{"type": "text", "text": "ok"}]}}))
            # 24 recent calls (within last 6 hours): dur = 1.0 + out / 120.0
            for idx in range(24):
                out_tok = 80 + (idx % 12) * 120
                dur_s = 1.0 + out_tok / 120.0
                t_call = now - (6 * 3600) + idx * 700
                roll_lines.append(json.dumps({"type": "user", "sessionId": "cl-roll-2", "timestamp": _iso(t_call - dur_s), "message": {"role": "user", "content": f"recent {idx}"}}))
                roll_lines.append(json.dumps({"type": "assistant", "sessionId": "cl-roll-2", "requestId": f"req_r_{idx}", "timestamp": _iso(t_call), "message": {"id": f"mr_{idx}", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 500, "cache_read_input_tokens": 8000, "output_tokens": out_tok}, "content": [{"type": "text", "text": "ok"}]}}))
            (cl_proj / "cl-rolling.jsonl").write_text("\n".join(roll_lines) + "\n", encoding="utf-8")
            # Separate Claude Code session file with no trigger timestamp -> tests OTLP duration_ms join!
            t_otel = now - 300.0
            (cl_proj / "cl-otel-sess.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": "cl-otel-sess", "requestId": "req_otel_exact", "timestamp": _iso(t_otel), "message": {"id": "motel_1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 400, "cache_read_input_tokens": 9000, "output_tokens": 260}, "content": [{"type": "text", "text": "otel reply"}]}}) + "\n",
                encoding="utf-8",
            )

            # 2. Pi: inline pi-tps `customType: "tps"` + external `confluo-timing.jsonl` sidecar
            pi_root = root / "pi"
            pi_sess = pi_root / "sessions" / "proj-tps"
            pi_sess.mkdir(parents=True)
            t_pi = now - 400.0
            pi_file = pi_sess / "pi-sidecar.jsonl"
            pi_file.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": "pi-sc-1", "cwd": "/tmp/proj-tps"}),
                        json.dumps({"type": "message", "id": "pm1", "timestamp": _iso(t_pi), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 400, "cacheRead": 5000, "output": 200, "cost": {"total": 0.01}}}}),
                        # Inline pi-tps custom entry linked via parentId
                        json.dumps({"type": "custom", "customType": "tps", "parentId": "pm1", "timestamp": _iso(t_pi + 0.1), "data": {"timing": {"ttftMs": 900, "streamMs": 2000, "totalMs": 2900}, "tokens": {"output": 200}}}),
                        # Second assistant call without inline tps (will be enriched by confluo-timing.jsonl!)
                        json.dumps({"type": "message", "id": "pm2", "timestamp": _iso(t_pi + 30), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 300, "cacheRead": 5200, "output": 300, "cost": {"total": 0.012}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / ".agy",
                codex_root=root / ".codex",
                claude_root=cl_root,
                pi_root=pi_root,
                t3_db_paths=[],
            )
            store.sync()

            # Verify 7d rolling regression differentiates slow early days (~40 t/s) vs fast recent days (~120 t/s)!
            snap_7d = build_live_snapshot(store, rng="7d", pf="Claude Code", now_ts=now)
            cl_otps_7d = [v for v in snap_7d["series"]["byPf"]["Claude Code"]["otps"] if v is not None]
            self.assertGreaterEqual(len(cl_otps_7d), 2)
            self.assertLess(cl_otps_7d[0], 65.0)
            self.assertGreater(cl_otps_7d[-1], 95.0)

            # Verify 1h short-window recency cascade picks fresh 24h (~120 t/s) regime, NOT 30d flat average!
            snap_1h = build_live_snapshot(store, rng="1h", pf="Claude Code", now_ts=now)
            cl_mod_1h = next(m for m in snap_1h["models"] if m["pf"] == "Claude Code")
            self.assertGreater(cl_mod_1h["raw"] or 0.0, 95.0)
            self.assertLess(cl_mod_1h["ttft"] or 99.0, 2.0)

            # Verify Pi inline pi-tps Call 1 is native (200 / 2.0s = 100.0 t/s, ttft=0.9s), Call 2 not yet native
            snap_pi_1 = build_live_snapshot(store, rng="1h", pf="Pi", now_ts=now)
            pi_sess_1 = next(s for s in snap_pi_1["sessions"] if s["pf"] == "Pi")
            self.assertFalse(pi_sess_1["turns"][0]["ttftEst"])
            self.assertAlmostEqual(pi_sess_1["turns"][0]["ttft"], 0.9, places=2)
            self.assertAlmostEqual(pi_sess_1["turns"][0]["raw"], 100.0, delta=0.5)
            self.assertEqual(pi_sess_1["turns"][1]["ttft"], "-")

            # Write confluo-timing.jsonl sidecar for Call 2 (WITHOUT touching pi_file!) -> sync picks it up automatically!
            sidecar_p = pi_root / "confluo-timing.jsonl"
            sidecar_p.write_text(
                json.dumps({"ts": t_pi + 30, "sessionId": "pi-sc-1", "entryId": "pm2", "model": "claude-sonnet-4-6", "outputTokens": 300, "ttftMs": 1500, "streamMs": 3000, "durationMs": 4500}) + "\n",
                encoding="utf-8",
            )
            cur_st = sidecar_p.stat()
            os.utime(sidecar_p, ns=(cur_st.st_atime_ns, cur_st.st_mtime_ns + 5_000_000_000))
            sync_pi2 = store.sync()
            self.assertGreaterEqual(sync_pi2["parsedFiles"], 1)
            snap_pi_2 = build_live_snapshot(store, rng="1h", pf="Pi", now_ts=now)
            pi_sess_2 = next(s for s in snap_pi_2["sessions"] if s["pf"] == "Pi")
            self.assertFalse(pi_sess_2["turns"][1]["ttftEst"])
            self.assertAlmostEqual(pi_sess_2["turns"][1]["ttft"], 1.5, places=2)
            self.assertAlmostEqual(pi_sess_2["turns"][1]["raw"], 100.0, delta=0.5)

            # 3. Local loopback Claude Code OTLP receiver (`POST /v1/logs`, security guards + gzip + exact duration_ms join)
            srv, _ctx = create_server(host="127.0.0.1", port=0, store=store, demo=False)
            port = srv.server_address[1]
            th = threading.Thread(target=srv.serve_forever, daemon=True)
            th.start()
            try:
                def _post(path: str, body: bytes, headers: dict[str, str]) -> tuple[int, bytes]:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                    hdrs = {"Host": f"127.0.0.1:{port}", **headers}
                    conn.request("POST", path, body=body, headers=hdrs)
                    resp = conn.getresponse()
                    data = resp.read()
                    conn.close()
                    return resp.status, data

                otlp_payload = {
                    "resourceLogs": [
                        {
                            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "claude-code"}}]},
                            "scopeLogs": [
                                {
                                    "logRecords": [
                                        {
                                            "timeUnixNano": str(int(t_otel * 1_000_000_000)),
                                            "body": {"stringValue": "claude_code.api_request"},
                                            "attributes": [
                                                {"key": "event.name", "value": {"stringValue": "claude_code.api_request"}},
                                                {"key": "session.id", "value": {"stringValue": "cl-otel-sess"}},
                                                {"key": "request_id", "value": {"stringValue": "req_otel_exact"}},
                                                {"key": "model", "value": {"stringValue": "claude-sonnet-4-6"}},
                                                {"key": "duration_ms", "value": {"doubleValue": 3250.0}},
                                                {"key": "output_tokens", "value": {"intValue": "260"}},
                                            ],
                                        }
                                    ]
                                }
                            ],
                        }
                    ]
                }
                raw_json = json.dumps(otlp_payload).encode("utf-8")

                # Browser CSRF guards: Origin / Sec-Fetch-Site -> 403; wrong Content-Type -> 415
                self.assertEqual(_post("/v1/logs", raw_json, {"Content-Type": "application/json", "Origin": "http://evil.com"})[0], 403)
                self.assertEqual(_post("/v1/logs", raw_json, {"Content-Type": "application/json", "Sec-Fetch-Site": "cross-site"})[0], 403)
                self.assertEqual(_post("/v1/logs", raw_json, {"Content-Type": "application/x-protobuf"})[0], 415)

                # Valid gzip OTLP/HTTP JSON log POST + metrics ack -> 200
                gz_body = gzip.compress(raw_json)
                st_log, b_log = _post("/v1/logs", gz_body, {"Content-Type": "application/json", "Content-Encoding": "gzip"})
                self.assertEqual(st_log, 200)
                self.assertEqual(json.loads(b_log), {"partialSuccess": {}})
                self.assertEqual(_post("/v1/metrics", b"{}", {"Content-Type": "application/json"})[0], 200)
            finally:
                srv.shutdown()
                srv.server_close()

            # Sync automatically picks up claude_otel_timings.jsonl and upgrades duration_sec to exact 3.25s!
            ost = store.claude_otel_path.stat()
            os.utime(store.claude_otel_path, ns=(ost.st_atime_ns, ost.st_mtime_ns + 5_000_000_000))
            sync_cl = store.sync()
            self.assertGreaterEqual(sync_cl["parsedFiles"], 1)
            snap_otel = build_live_snapshot(store, rng="1h", pf="Claude Code", now_ts=now)
            otel_sess = next(s for s in snap_otel["sessions"] if s["rawId"] == "cl-otel-sess")
            self.assertAlmostEqual(otel_sess["turns"][0]["durSec"], 3.25, places=2)
            # 260 tok / 3.25s = 80.0 t/s exact measured E2E!
            self.assertAlmostEqual(otel_sess["turns"][0]["e2e"], 80.0, delta=0.2)

    def test_codex_jsonl_zst_streaming_and_rotation_cache_preservation(self) -> None:
        """Codex 7d+ `.jsonl.zst` archives stream via available zstd backend & preserve cache without zstd."""
        import os
        import sys
        import zlib
        from unittest import mock
        from agent_confluo.parsers.codex import discover_codex_files, load_codex_historical_daily_tokens

        now = float(int(time.time()))
        t_recent = now - 10 * 86400  # 10 days ago (inside 30d window, rotated to .zst)
        t_ancient = now - 60 * 86400  # 60 days ago (outside 45d default zst window)
        u_zst = "aaaaaaaa-bbbb-cccc-dddd-111111111111"
        u_rot = "aaaaaaaa-bbbb-cccc-dddd-222222222222"
        u_old = "aaaaaaaa-bbbb-cccc-dddd-333333333333"

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12" / "01"
            sess_dir.mkdir(parents=True)

            # Synthetic fake zstd CLI backed by zlib so tests verify real subprocess pipe streaming everywhere
            fake_zstd = root / "fake_zstd.py"
            fake_zstd.write_text(
                "import sys, zlib\n"
                "p = sys.argv[-1]\n"
                "raw = open(p, 'rb').read()\n"
                "if raw == b'CORRUPT':\n"
                "    sys.exit(39)\n"
                "sys.stdout.buffer.write(zlib.decompress(raw))\n",
                encoding="utf-8",
            )

            def _make_codex_jsonl(sid: str, ts: float, out_tok: int) -> bytes:
                lines = [
                    {"timestamp": _iso(ts), "type": "session_meta", "payload": {"id": sid, "cwd": "/tmp/zst-proj", "originator": "Codex Desktop"}},
                    {"timestamp": _iso(ts + 0.5), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                    {"timestamp": _iso(ts + 1.0), "type": "event_msg", "payload": {"type": "task_started"}},
                    {
                        "timestamp": _iso(ts + 5.0),
                        "type": "event_msg",
                        "payload": {
                            "type": "item_completed",
                            "started_at_ms": int((ts + 2.0) * 1000),
                            "completed_at_ms": int((ts + 5.0) * 1000),
                            "item": {"type": "AgentMessage", "id": "m1"},
                        },
                    },
                    {
                        "timestamp": _iso(ts + 5.0),
                        "type": "token_usage_record",
                        "payload": {
                            "response_id": f"resp_{sid}",
                            "usage": {
                                "input_tokens": 50000,
                                "cached_input_tokens": 45000,
                                "cache_write_input_tokens": 0,
                                "output_tokens": out_tok,
                                "reasoning_output_tokens": 50,
                            },
                        },
                    },
                ]
                return ("\n".join(json.dumps(x) for x in lines) + "\n").encode("utf-8")

            # 1. Recent compressed `.jsonl.zst` + ancient compressed `.jsonl.zst` + corrupt `.jsonl.zst`
            p_zst = sess_dir / f"rollout-2026-12-01T01-00-00-{u_zst}.jsonl.zst"
            p_zst.write_bytes(zlib.compress(_make_codex_jsonl(u_zst, t_recent, 300)))
            os.utime(p_zst, (t_recent, t_recent))

            p_old = sess_dir / f"rollout-2026-10-01T01-00-00-{u_old}.jsonl.zst"
            p_old.write_bytes(zlib.compress(_make_codex_jsonl(u_old, t_ancient, 200)))
            os.utime(p_old, (t_ancient, t_ancient))

            p_corrupt = sess_dir / "rollout-2026-12-01T02-00-00-bbbbbbbb-bbbb-bbbb-bbbb-444444444444.jsonl.zst"
            p_corrupt.write_bytes(b"CORRUPT")
            os.utime(p_corrupt, (t_recent, t_recent))

            # 2. Rotation-safe cache preservation test: first index as plain `.jsonl`, then rotate to `.jsonl.zst`
            p_rot_plain = sess_dir / f"rollout-2026-12-01T03-00-00-{u_rot}.jsonl"
            rot_bytes = _make_codex_jsonl(u_rot, t_recent + 60, 450)
            p_rot_plain.write_bytes(rot_bytes)
            os.utime(p_rot_plain, (t_recent + 60, t_recent + 60))

            # Create state_5.sqlite containing both u_zst (should NOT double-count when decoded) and u_old (heatmap fallback)
            state_db = cdx_root / "state_5.sqlite"
            con = sqlite3.connect(str(state_db))
            con.execute(
                "CREATE TABLE threads (id TEXT, rollout_path TEXT, created_at INTEGER, updated_at INTEGER, tokens_used INTEGER, thread_source TEXT)"
            )
            con.execute(
                "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?)",
                (u_zst, str(p_zst)[:-4], int(t_recent), int(t_recent + 5), 50300, "user"),
            )
            con.execute(
                "INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?)",
                (u_old, str(p_old)[:-4], int(t_ancient), int(t_ancient + 5), 90000, "user"),
            )
            con.commit()
            con.close()

            cache_dir = root / "cache"
            store = TelemetryStore(
                cache_dir=cache_dir,
                agy_root=root / "empty_agy",
                codex_root=cdx_root,
                claude_root=root / "empty_cl",
                pi_root=root / "empty_pi",
                t3_db_paths=[],
            )

            # Phase A: No zstd decoder installed -> sync indexes plain p_rot_plain, reports unindexed .zst count
            with mock.patch("agent_confluo.parsers.common._find_zstd_cli", return_value=None), mock.patch(
                "agent_confluo.parsers.common.zstd_decoder_name", return_value=None
            ):
                store.sync()
                snap_no_zst = build_live_snapshot(store, rng="30d", pf="Codex", now_ts=now)
                self.assertEqual([s["rawId"] for s in snap_no_zst["sessions"]], [u_rot])
                _inst, srcs = store.get_source_summary()
                cdx_src = next(s for s in srcs if s["id"] == "Codex")
                self.assertIn(".zst 归档", cdx_src["status"])

                # Simulate Codex rotating p_rot_plain -> p_rot_plain.zst while NO zstd decoder is installed!
                p_rot_zst = Path(str(p_rot_plain) + ".zst")
                p_rot_zst.write_bytes(zlib.compress(rot_bytes))
                os.utime(p_rot_zst, (t_recent + 60, t_recent + 60))
                p_rot_plain.unlink()

                store.sync()
                snap_preserved = build_live_snapshot(store, rng="30d", pf="Codex", now_ts=now)
                # Previously cached session MUST be preserved instead of purged!
                self.assertEqual([s["rawId"] for s in snap_preserved["sessions"]], [u_rot])
                self.assertEqual(snap_preserved["kpi"]["calls"], 1)

            # Phase B: Test CLI subprocess pipe path (hiding any installed python zstd package so Tier 4 is exercised)
            fake_cli = (sys.executable, [str(fake_zstd)])
            with mock.patch.dict(
                sys.modules,
                {"compression.zstd": None, "zstandard": None, "pyzstd": None},
            ), mock.patch("agent_confluo.parsers.common._find_zstd_cli", return_value=fake_cli), mock.patch(
                "agent_confluo.parsers.common.zstd_decoder_name", return_value="zstd-cli"
            ):
                disc = discover_codex_files(cdx_root)
                disc_names = {p.name for p in disc}
                self.assertIn(p_zst.name, disc_names)
                self.assertIn(p_rot_zst.name, disc_names)
                self.assertNotIn(p_old.name, disc_names)  # >45 days skipped from 30d parse

                # Corrupt archive must fail with io_error=True
                corrupt_res = parse_codex_file(p_corrupt)
                self.assertTrue(corrupt_res.io_error)

                # Valid archive extracts exact UUID session_id, tokens, and native TTFT (1.0s)
                zst_res = parse_codex_file(p_zst)
                self.assertFalse(zst_res.io_error)
                self.assertIsNotNone(zst_res.session)
                self.assertEqual(zst_res.session.session_id, u_zst)
                self.assertEqual(len(zst_res.calls), 1)
                self.assertEqual(zst_res.calls[0].output_tokens, 300)
                self.assertTrue(zst_res.calls[0].has_native_timing)
                self.assertAlmostEqual(zst_res.calls[0].ttft_sec or 0.0, 1.0, places=2)

                # Full sync transitions cleanly from preserved .jsonl -> decoded .jsonl.zst + decodes u_zst!
                store.sync()
                snap_zst = build_live_snapshot(store, rng="30d", pf="Codex", now_ts=now)
                sids = {s["rawId"] for s in snap_zst["sessions"]}
                self.assertEqual(sids, {u_zst, u_rot})
                self.assertEqual(snap_zst["kpi"]["calls"], 2)

                # state_5.sqlite fallback MUST skip u_zst (already decoded from .zst) and KEEP u_old (60d ago)!
                hist = load_codex_historical_daily_tokens(
                    existing_session_ids=sids,
                    root=cdx_root,
                    discovered_paths={str(p) for p in disc},
                )
                self.assertEqual(sum(hist.values()), 90000)

            # Phase C: If real `zstandard` package is installed in this environment, verify real Zstd stream decode too!
            try:
                import zstandard as _real_zstd  # type: ignore[import-not-found]
            except Exception:
                _real_zstd = None
            if _real_zstd is not None:
                p_real_zst = sess_dir / f"rollout-2026-12-01T04-00-00-{u_zst}.jsonl.zst"
                p_real_zst.write_bytes(_real_zstd.ZstdCompressor().compress(_make_codex_jsonl(u_zst, t_recent + 120, 333)))
                real_res = parse_codex_file(p_real_zst)
                self.assertFalse(real_res.io_error)
                self.assertEqual(len(real_res.calls), 1)
                self.assertEqual(real_res.calls[0].output_tokens, 333)

    def test_ephemeral_codex_bridge_recovery_dedup_and_anti_false_positive(self) -> None:
        """Recover ephemeral codex-bridge GPT usage without double-counting real rollouts or run_command stdout."""
        now = float(int(time.time()))
        t_call = now - 600.0
        u_direct = "11111111-aaaa-bbbb-cccc-000000000001"
        u_spilled = "11111111-aaaa-bbbb-cccc-000000000002"
        u_ledger = "11111111-aaaa-bbbb-cccc-000000000003"
        u_real = "11111111-aaaa-bbbb-cccc-000000000004"
        u_fake_cmd = "11111111-aaaa-bbbb-cccc-000000000005"

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cdx_root = root / "codex"
            agy_root = root / "agy"
            sess_dir = cdx_root / "sessions" / "2026" / "12" / "10"
            sess_dir.mkdir(parents=True)

            # 1. Real Codex rollout for u_real (MUST win over both ledger & transcript!)
            p_real = sess_dir / f"rollout-2026-12-10T01-00-00-{u_real}.jsonl"
            p_real.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(t_call), "type": "session_meta", "payload": {"id": u_real, "cwd": "/tmp/proj", "originator": "codex-bridge"}},
                        {"timestamp": _iso(t_call + 0.5), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "high"}},
                        {
                            "timestamp": _iso(t_call + 4.0),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "resp_real_1",
                                "usage": {"input_tokens": 100000, "cached_input_tokens": 80000, "cache_write_input_tokens": 0, "output_tokens": 1000, "reasoning_output_tokens": 100},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # 2. antigravity_bridge_sessions.json containing BOTH u_ledger (ephemeral) and u_real (already in rollout)
            (cdx_root / "antigravity_bridge_sessions.json").write_text(
                json.dumps(
                    {
                        u_ledger: {
                            "thread_id": u_ledger,
                            "label": "ephemeral-cli-discuss",
                            "mode": "discuss",
                            "model": "gpt-6.2-sol",
                            "reasoning_effort": "low",
                            "working_dir": "/tmp/proj",
                            "show_in_codex_app": False,
                            "transport": "cli",
                            "updated_at": int(t_call + 10),
                            "last_usage": {
                                "input_tokens": 20000,
                                "cached_input_tokens": 10000,
                                "cache_write_input_tokens": 0,
                                "output_tokens": 500,
                                "reasoning_output_tokens": 0,
                            },
                        },
                        u_real: {
                            "thread_id": u_real,
                            "label": "real-rollout-dup",
                            "mode": "discuss",
                            "model": "gpt-6.2-astra",
                            "reasoning_effort": "high",
                            "working_dir": "/tmp/proj",
                            "show_in_codex_app": True,
                            "transport": "app_server",
                            "updated_at": int(t_call + 4),
                            "last_usage": {
                                "total": {"inputTokens": 100000, "cachedInputTokens": 80000, "cacheWriteInputTokens": 0, "outputTokens": 1000, "reasoningOutputTokens": 100}
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )

            # 3. Antigravity transcript_full.jsonl with:
            #    - direct MCP codex_review response (u_direct)
            #    - spilled line-numbered read_file response (u_spilled) + duplicate read of u_spilled
            #    - u_ledger duplicate (must skip since ledger already indexed it)
            #    - fake run_command stdout containing codex-bridge JSON (u_fake_cmd -> MUST be rejected!)
            tr_path = agy_root / "brain" / "conv-bridge-test" / ".system_generated" / "logs" / "transcript_full.jsonl"
            tr_path.parent.mkdir(parents=True)

            direct_json = json.dumps(
                {
                    "ok": True,
                    "mode": "review",
                    "transport": "cli",
                    "thread_id": u_direct,
                    "model": "gpt-6.2-astra",
                    "reasoning_effort": "low",
                    "sandbox": "read-only",
                    "working_dir": "/tmp/demo-app",
                    "show_in_codex_app": False,
                    "duration_seconds": 41.2,
                    "usage": {"input_tokens": 180000, "cached_input_tokens": 150000, "cache_write_input_tokens": 0, "output_tokens": 1200, "reasoning_output_tokens": 20},
                    "codex_response": "LGTM",
                },
                indent=2,
            )
            spilled_json_lines = json.dumps(
                {
                    "ok": True,
                    "mode": "review",
                    "transport": "cli",
                    "thread_id": u_spilled,
                    "model": "gpt-6.2-sol",
                    "reasoning_effort": "medium",
                    "sandbox": "read-only",
                    "working_dir": "/tmp/demo-app",
                    "show_in_codex_app": False,
                    "duration_seconds": 88.5,
                    "usage": {"input_tokens": 250000, "cached_input_tokens": 200000, "cache_write_input_tokens": 0, "output_tokens": 2000, "reasoning_output_tokens": 50},
                    "codex_response": "Spilled review findings",
                },
                indent=2,
            ).splitlines()
            spilled_numbered = "\n".join(f"{i}: {ln}" for i, ln in enumerate(spilled_json_lines, start=1))

            fake_cmd_json = json.dumps(
                {
                    "ok": True,
                    "mode": "review",
                    "transport": "cli",
                    "thread_id": u_fake_cmd,
                    "model": "gpt-6.2-sol",
                    "working_dir": "/tmp/fake",
                    "show_in_codex_app": False,
                    "duration_seconds": 10.0,
                    "usage": {"input_tokens": 999999, "cached_input_tokens": 0, "output_tokens": 999},
                },
                indent=2,
            )

            tr_rows = [
                {
                    "step_index": 1,
                    "source": "MODEL",
                    "type": "GENERIC",
                    "status": "DONE",
                    "created_at": _iso(t_call + 20),
                    "content": f"Created At: {_iso(t_call + 20)}\nCompleted At: {_iso(t_call + 61)}\nDuration: 41s\n{direct_json}",
                },
                {
                    "step_index": 2,
                    "source": "MODEL",
                    "type": "GENERIC",
                    "status": "DONE",
                    "created_at": _iso(t_call + 100),
                    "content": f"Created At: {_iso(t_call + 100)}\nCompleted At: {_iso(t_call + 100)}\nShowing lines 1-{len(spilled_json_lines)} of {len(spilled_json_lines)}\n{spilled_numbered}",
                },
                # Duplicate read of the exact same spilled output must NOT double-count!
                {
                    "step_index": 3,
                    "source": "MODEL",
                    "type": "GENERIC",
                    "status": "DONE",
                    "created_at": _iso(t_call + 105),
                    "content": f"Created At: {_iso(t_call + 105)}\nCompleted At: {_iso(t_call + 105)}\nShowing lines 1-{len(spilled_json_lines)} of {len(spilled_json_lines)}\n{spilled_numbered}",
                },
                # run_command stdout containing JSON MUST be rejected!
                {
                    "step_index": 4,
                    "source": "MODEL",
                    "type": "GENERIC",
                    "status": "DONE",
                    "created_at": _iso(t_call + 120),
                    "content": f"Created At: {_iso(t_call + 120)}\nCompleted At: {_iso(t_call + 121)}\nCommand exited with code 0.\n\nCommand output:\n{fake_cmd_json}",
                },
            ]
            tr_path.write_text("\n".join(json.dumps(x) for x in tr_rows) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=agy_root,
                codex_root=cdx_root,
                claude_root=root / "empty_cl",
                pi_root=root / "empty_pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="Codex", now_ts=now)
            sids = {s["rawId"] for s in snap["sessions"]}
            self.assertEqual(sids, {u_real, u_ledger, u_direct, u_spilled})
            self.assertNotIn(u_fake_cmd, sids)
            self.assertEqual(snap["kpi"]["calls"], 4)
            # Exact total tokens: 101,000 (u_real) + 20,500 (u_ledger) + 181,200 (u_direct) + 252,000 (u_spilled) = 554,700
            self.assertAlmostEqual(snap["kpi"]["totTokM"], 0.555, places=3)
            self.assertAlmostEqual(sum(m["totTok"] for m in snap["models"]), 0.555, places=3)
            # Ephemeral calls keep wall-clock in tool_sec (`t`) and duration_sec=None so speed is NOT distorted
            dir_sess = next(s for s in snap["sessions"] if s["rawId"] == u_direct)
            self.assertEqual(dir_sess["pf"], "Codex")
            self.assertIn("Bridge", dir_sess["tag"])
            self.assertIsNone(dir_sess["turns"][0]["durSec"])
            self.assertAlmostEqual(dir_sess["turns"][0]["t"], 41.2, places=1)

            # Now simulate a real Codex rollout arriving for u_direct -> bridge fallback MUST be pruned automatically!
            p_direct_real = sess_dir / f"rollout-2026-12-10T01-05-00-{u_direct}.jsonl"
            p_direct_real.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(t_call + 20), "type": "session_meta", "payload": {"id": u_direct, "cwd": "/tmp/demo-app", "originator": "codex-bridge"}},
                        {"timestamp": _iso(t_call + 21), "type": "turn_context", "payload": {"model": "gpt-6.2-astra", "effort": "low"}},
                        {
                            "timestamp": _iso(t_call + 25),
                            "type": "token_usage_record",
                            "payload": {
                                "response_id": "resp_direct_real",
                                "usage": {"input_tokens": 180000, "cached_input_tokens": 150000, "cache_write_input_tokens": 0, "output_tokens": 1200, "reasoning_output_tokens": 20},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            store.sync()
            snap2 = build_live_snapshot(store, rng="1h", pf="Codex", now_ts=now)
            # Still 4 calls and exact same 554,700 tokens — zero double-counting!
            self.assertEqual(snap2["kpi"]["calls"], 4)
            self.assertAlmostEqual(snap2["kpi"]["totTokM"], 0.555, places=3)
            self.assertAlmostEqual(sum(m["totTok"] for m in snap2["models"]), 0.555, places=3)

    def test_error_classification_sanitization_and_zero_cache_attribution(self) -> None:
        """Verify privacy-sanitized error classification across parsers + 0% cache-hit attribution."""
        from agent_confluo.aggregator import build_live_snapshot, get_session_all_turns
        from agent_confluo.cache import SCHEMA_VERSION, TelemetryStore
        from agent_confluo.parsers.common import classify_and_sanitize_error

        self.assertGreaterEqual(SCHEMA_VERSION, 13)

        # 1. Privacy sanitization & classification accuracy
        k1, s1 = classify_and_sanitize_error(
            'API error (attempt 2): transport error (Unavailable, HTTP 503): '
            'No capacity available for model gemini-4-neon at https://secret.example.com/v1?token=sk-abc123456789012345678901 '
            'read tcp 127.0.0.1:55347->127.0.0.1:7897 /Users/alice/private/file.py alice@example.com',
            is_error=True,
            is_retry=True,
        )
        self.assertEqual(k1, "capacity_503")
        self.assertLessEqual(len(s1), 96)
        for leaked in ("secret.example.com", "sk-abc", "127.0.0.1", "55347", "/Users/alice", "alice@example.com"):
            self.assertNotIn(leaked, s1)

        k_eof, _ = classify_and_sanitize_error("stream reading error: unexpected EOF", is_error=True)
        self.assertEqual(k_eof, "stream_eof")
        k_net, _ = classify_and_sanitize_error("write tcp 127.0.0.1:51946->127.0.0.1:7897: broken pipe", is_error=True)
        self.assertEqual(k_net, "net_disconnect")
        k_429, _ = classify_and_sanitize_error("HTTP 429 RESOURCE_EXHAUSTED quota exceeded", is_error=True)
        self.assertEqual(k_429, "rate_limit_429")
        k_abort, _ = classify_and_sanitize_error("interrupted", is_retry=True)
        self.assertEqual(k_abort, "aborted")
        k_ret, _ = classify_and_sanitize_error("", is_retry=True)
        self.assertEqual(k_ret, "retry_recovered")

        # 2. End-to-end across Antigravity, Codex, Claude Code, and Pi + 0% cache attribution
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            agy_dir = root / "agy" / "brain" / "sess-err-cmr" / ".system_generated" / "logs"
            agy_dir.mkdir(parents=True)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            cl_dir = root / "claude" / "projects" / "demo"
            cl_dir.mkdir(parents=True)
            pi_dir = root / "pi" / "sessions" / "proj"
            pi_dir.mkdir(parents=True)

            # Antigravity session with: new_session -> short_gap(90s) -> compact -> model_switch -> ttl_expired(900s) -> error_retry(503 capacity)
            t0 = now - 2400.0
            agy_lines = [
                # Turn 1: new_session (0% cache)
                {"step_index": 1, "created_at": _iso(t0), "type": "PLANNER_RESPONSE", "model": "gemini-4-neon-xhigh", "input_tokens": 12000, "cache_read_tokens": 0, "output_tokens": 200},
                # Turn 2: short_gap (90s, 0% cache)
                {"step_index": 2, "created_at": _iso(t0 + 90), "type": "PLANNER_RESPONSE", "model": "gemini-4-neon-xhigh", "input_tokens": 14000, "cache_read_tokens": 0, "output_tokens": 220},
                # Compact checkpoint -> Turn 3: compact (0% cache)
                {"step_index": 3, "created_at": _iso(t0 + 140), "type": "CHECKPOINT", "message": "compacted"},
                {"step_index": 4, "created_at": _iso(t0 + 150), "type": "PLANNER_RESPONSE", "model": "gemini-4-neon-xhigh", "input_tokens": 8000, "cache_read_tokens": 0, "output_tokens": 180},
                # Turn 4: model_switch (0% cache)
                {"step_index": 5, "created_at": _iso(t0 + 210), "type": "PLANNER_RESPONSE", "model": "gemini-4-hydrogen-high", "input_tokens": 10000, "cache_read_tokens": 0, "output_tokens": 190},
                # Turn 5: ttl_expired (900s = 15m gap, 0% cache)
                {"step_index": 6, "created_at": _iso(t0 + 1110), "type": "PLANNER_RESPONSE", "model": "gemini-4-hydrogen-high", "input_tokens": 11000, "cache_read_tokens": 0, "output_tokens": 210},
                # ERROR_MESSAGE -> Turn 6: error_retry (503 No capacity, 0% cache)
                {"step_index": 7, "created_at": _iso(t0 + 1140), "type": "ERROR_MESSAGE", "message": "API error (attempt 1): transport error (Unavailable, HTTP 503): No capacity available for model gemini-4-hydrogen"},
                {"step_index": 8, "created_at": _iso(t0 + 1150), "type": "PLANNER_RESPONSE", "model": "gemini-4-hydrogen-high", "input_tokens": 11500, "cache_read_tokens": 0, "output_tokens": 230},
            ]
            (agy_dir / "transcript.jsonl").write_text("\n".join(json.dumps(x) for x in agy_lines) + "\n", encoding="utf-8")

            # Codex rollout with turn_aborted(interrupted)
            (cdx_dir / "rollout-err.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": "cdx-err-1"}},
                        {"timestamp": _iso(now - 299), "type": "turn_context", "payload": {"model": "gpt-6.3-astra", "effort": "high"}},
                        {"timestamp": _iso(now - 295), "type": "event_msg", "payload": {"type": "turn_aborted", "reason": "interrupted"}},
                        {"timestamp": _iso(now - 290), "type": "token_usage_record", "payload": {"response_id": "r_cdx_1", "usage": {"input_tokens": 9000, "cached_input_tokens": 7000, "output_tokens": 120}}},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # Claude Code with isApiErrorMessage (429 rate limit)
            (cl_dir / "cl-err-1.jsonl").write_text(
                json.dumps(
                    {
                        "timestamp": _iso(now - 240),
                        "sessionId": "cl-err-1",
                        "isApiErrorMessage": True,
                        "error": "HTTP 429 rate_limit_error: too many requests",
                        "message": {
                            "id": "msg_cl_1",
                            "role": "assistant",
                            "model": "claude-sonnet-4-6",
                            "usage": {"input_tokens": 5000, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0, "output_tokens": 40},
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            # Pi with stopReason=error + errorMessage (timeout)
            (pi_dir / "pi-err-1.jsonl").write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "session", "id": "pi-err-1", "timestamp": _iso(now - 180)},
                        {
                            "type": "message",
                            "id": "e1",
                            "timestamp": _iso(now - 175),
                            "message": {
                                "role": "assistant",
                                "model": "claude-sonnet-4-6",
                                "stopReason": "error",
                                "errorMessage": "request timed out after 30s",
                                "usage": {"input": 4000, "cacheRead": 0, "cacheWrite": 0, "output": 10},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="all", now_ts=now, include_turns=False)

            # Verify series.agg.errBreak contains all 4 platforms' classified errors
            all_err_kinds = set()
            for b in snap["series"]["agg"]["errBreak"]:
                if b:
                    for kind, cnt, _sm in b:
                        self.assertGreater(cnt, 0)
                        all_err_kinds.add(kind)
            self.assertTrue({"capacity_503", "aborted", "rate_limit_429", "timeout"}.issubset(all_err_kinds))

            # Verify models[].errBreak populated
            mod_err_kinds = {k for m in snap["models"] for k, _c, _s in (m.get("errBreak") or [])}
            self.assertTrue({"capacity_503", "aborted", "rate_limit_429", "timeout"}.issubset(mod_err_kinds))

            # Verify series.agg.cacheMissBreak contains all 6 reasons + exact TTL gap range (900s)
            cmr_counts: dict[str, int] = {}
            ttl_max_seen = 0.0
            for cb in snap["series"]["agg"]["cacheMissBreak"]:
                if cb:
                    for r, c in cb["c"]:
                        cmr_counts[r] = cmr_counts.get(r, 0) + c
                    if cb.get("ttlMax") is not None:
                        ttl_max_seen = max(ttl_max_seen, float(cb["ttlMax"]))
            self.assertTrue({"new_session", "short_gap", "compact", "model_switch", "ttl_expired", "error_retry"}.issubset(cmr_counts.keys()))
            self.assertAlmostEqual(ttl_max_seen, 900.0, delta=2.0)

            # Verify get_session_all_turns returns exact per-turn errKind, errSum, cmr, cmGap
            agy_turns = get_session_all_turns(store, "Antigravity", "sess-err-cmr")["turns"]
            self.assertEqual([t.get("cmr") for t in agy_turns], ["new_session", "short_gap", "compact", "model_switch", "ttl_expired", "error_retry"])
            self.assertAlmostEqual(agy_turns[1]["cmGap"], 90.0, delta=1.0)
            self.assertAlmostEqual(agy_turns[4]["cmGap"], 900.0, delta=1.0)
            self.assertEqual(agy_turns[5]["errKind"], "capacity_503")
            self.assertIn("No capacity", agy_turns[5]["errSum"])

            # Verify series.callTimeline covers all 4 platforms chronologically with exact TTL & error attribution
            ct = snap["series"]["callTimeline"]
            self.assertEqual(ct["total"], 9)
            self.assertEqual(ct["shown"], 9)
            self.assertFalse(ct["sampled"])
            self.assertEqual(ct["ttlTotal"], 1)
            self.assertEqual(ct["errTotal"], 4)
            ts_seq = [pt[0] for pt in ct["pts"]]
            self.assertEqual(ts_seq, sorted(ts_seq))
            self.assertEqual(set(ct["pfs"]), {"Antigravity", "Codex", "Claude Code", "Pi"})
            self.assertIn("ttl_expired", ct["cmrs"])
            self.assertTrue({"capacity_503", "aborted", "rate_limit_429", "timeout"}.issubset(set(ct["errKinds"])))

            # Verify retryCnt sums match errBreak sums across every bucket
            agg_ser = snap["series"]["agg"]
            for bi, rc in enumerate(agg_ser["retryCnt"]):
                eb = agg_ser["errBreak"][bi]
                eb_sum = sum(item[1] for item in (eb or []))
                self.assertEqual(rc, eb_sum)

    def test_call_timeline_downsampling_redaction_and_retry_parity(self) -> None:
        from agent_confluo.aggregator import _build_call_timeline, _enrich_call_tuples
        from agent_confluo.cloud_sync import _redact_snapshot_titles

        # Construct 90 synthetic enriched rows spanning 2 sessions, including 3 ttl_expired & 4 error/retry rows
        raw_rows = []
        base_ts = 1797000000.0
        for i in range(90):
            ts = base_ts + i * 15.0
            is_err = 1 if i in (10, 30, 50) else 0
            is_ret = 0
            rcnt = 2 if i == 70 else 0  # retry_count > 0 ONLY (must still be counted as retry!)
            cr = 0 if i in (5, 25, 65, 10) else 9000
            raw_rows.append(
                (
                    "Antigravity" if i % 2 == 0 else "Codex",
                    f"sid-{i % 2}",
                    ts,
                    "Gemini 4 Neon xhigh" if i % 2 == 0 else "GPT-6.2-Sol",
                    "xhigh",
                    "native",
                    10000 - cr,
                    cr,
                    0,
                    200,
                    50,
                    10000,
                    10200,
                    0.02,
                    0.05,
                    2.5,
                    None,
                    0.0,
                    15.0,
                    is_err,
                    is_ret,
                    0,
                    0,
                    i + 1,
                    rcnt,
                    None,
                    "net_disconnect" if is_err else "",
                    "broken pipe" if is_err else "",
                )
            )
        enriched = _enrich_call_tuples(raw_rows, has_turn_cols=False)
        # Mark rows 5, 25, 65 as ttl_expired in cm_by_id
        cm_by_id = {
            id(enriched[5]): ("ttl_expired", 420.0),
            id(enriched[25]): ("ttl_expired", 900.0),
            id(enriched[65]): ("ttl_expired", 1800.0),
            id(enriched[10]): ("error_retry", None),
        }
        sess_meta = {
            ("Antigravity", "sid-0"): {"title": "Secret Workspace Alpha"},
            ("Codex", "sid-1"): {"title": "Private Repo Beta"},
        }
        ct = _build_call_timeline(
            enriched,
            cm_by_id,
            sess_meta,
            {},
            {},
            max_points=30,
        )
        self.assertEqual(ct["total"], 90)
        self.assertEqual(ct["shown"], 30)
        self.assertTrue(ct["sampled"])
        self.assertEqual(ct["ttlTotal"], 3)
        self.assertEqual(ct["errTotal"], 4)  # includes row 70 with retry_count=2!

        # Every TTL expiration and every error/retry row must survive anomaly-preserving downsampling
        kept_ts = {pt[0] for pt in ct["pts"]}
        for must_idx in (0, 5, 10, 25, 30, 50, 65, 70, 89):
            self.assertIn(int(base_ts + must_idx * 15.0), kept_ts)

        # Row 70 (retry_count=2, is_error=0) must be classified as retry_recovered
        row70 = [pt for pt in ct["pts"] if pt[0] == int(base_ts + 70 * 15.0)][0]
        self.assertEqual(row70[11] & 1, 1)
        self.assertEqual(ct["errKinds"][row70[12]], "retry_recovered")

        # Cloud title redaction must also redact callTimeline.sess
        snap_mock = {"sessions": [{"pf": "Antigravity", "title": "Secret Workspace Alpha"}], "series": {"callTimeline": ct}}
        _redact_snapshot_titles(snap_mock)
        for s_title in snap_mock["series"]["callTimeline"]["sess"]:
            self.assertNotIn("Secret", s_title)
            self.assertNotIn("Private", s_title)
            self.assertTrue(s_title.startswith("Session #"))

    def test_pi_qwen_pricing_and_confluo_timing_entry_id(self) -> None:
        from agent_confluo.aggregator import build_live_snapshot
        from agent_confluo.cache import TelemetryStore
        from agent_confluo.parsers.pi_agent import parse_pi_file
        from agent_confluo.pricing import lookup_rate

        # 1. Verify Qwen pricing rules
        q_rate = lookup_rate("Qwen/Qwen4-35B-A3B-FP8")
        self.assertAlmostEqual(q_rate.input_per_1m, 0.14)
        self.assertAlmostEqual(q_rate.cache_read_per_1m, 0.03)
        self.assertAlmostEqual(q_rate.output_per_1m, 1.00)

        now = time.time()
        def _iso(ts: float) -> str:
            return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pi_dir = root / "pi" / "sessions" / "local-vllm"
            pi_dir.mkdir(parents=True)
            sess_path = pi_dir / "sess_qwen_timing.jsonl"
            lines = [
                {"type": "session", "version": 3, "id": "sess-qwen-1", "timestamp": _iso(now - 120), "cwd": "local-vllm/demo"},
                {"type": "model_change", "id": "m1", "parentId": None, "timestamp": _iso(now - 119), "provider": "self-hosted-qwen", "modelId": "Qwen/Qwen4-35B-A3B-FP8"},
                # Turn 1: self-hosted Qwen with total:0, totalFromProvider:false + intervening toolResult before custom confluo_timing!
                {
                    "type": "message",
                    "id": "asst-1",
                    "parentId": "m1",
                    "timestamp": _iso(now - 100),
                    "message": {
                        "role": "assistant",
                        "provider": "self-hosted-qwen",
                        "model": "Qwen/Qwen4-35B-A3B-FP8",
                        "usage": {
                            "input": 100000,
                            "cacheRead": 400000,
                            "cacheWrite": 0,
                            "output": 1200,
                            "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0, "totalFromProvider": False},
                        },
                        "durationMs": 12420,
                        "stopReason": "toolUse",
                    },
                },
                {
                    "type": "message",
                    "id": "tr-1",
                    "parentId": "asst-1",
                    "timestamp": _iso(now - 99),
                    "message": {"role": "toolResult", "toolName": "bash", "isError": False, "content": [], "durationMs": 80},
                },
                {
                    "type": "custom",
                    "customType": "confluo_timing",
                    "id": "ct-1",
                    "parentId": "tr-1",
                    "timestamp": _iso(now - 99),
                    "data": {"entryId": "asst-1", "timing": {"ttftMs": 420, "streamMs": 12000, "totalMs": 12420}, "tokens": {"output": 1200}},
                },
                # Turn 2: genuine free provider (`totalFromProvider: true`) stays $0.0
                {
                    "type": "message",
                    "id": "asst-2",
                    "parentId": "ct-1",
                    "timestamp": _iso(now - 80),
                    "message": {
                        "role": "assistant",
                        "provider": "free-tier",
                        "model": "Qwen/Qwen4-35B-A3B-FP8",
                        "usage": {
                            "input": 5000,
                            "cacheRead": 0,
                            "cacheWrite": 0,
                            "output": 60,
                            "cost": {"total": 0, "totalFromProvider": True},
                        },
                        "durationMs": 900,
                        "stopReason": "stop",
                    },
                },
            ]
            sess_path.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")

            parsed = parse_pi_file(sess_path)
            self.assertEqual(len(parsed.calls), 2)
            c1, c2 = parsed.calls
            # Turn 1 fell back to None native_cost_usd AND matched exact entryId -> native TTFT/OTPS!
            self.assertIsNone(c1.native_cost_usd)
            self.assertTrue(c1.has_native_timing)
            self.assertAlmostEqual(c1.ttft_sec or 0.0, 0.42, places=3)
            self.assertAlmostEqual(c1.duration_sec or 0.0, 12.42, places=3)
            # Turn 2 preserved explicit provider $0.0
            self.assertEqual(c2.native_cost_usd, 0.0)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            store.sync()
            snap = build_live_snapshot(store, rng="1h", pf="Pi", now_ts=now, include_turns=False)
            # Expected Turn 1 Qwen API-equivalent cost: 100000*0.14/1e6 + 400000*0.03/1e6 + 1200*1.00/1e6 = $0.0272 -> $0.03
            self.assertGreater(snap["kpi"]["costUsd"], 0.02)
            self.assertGreaterEqual(snap["kpi"]["savedUsd"], 0.04)
            # Native TTFT (0.42s) & native non-estimated OTPS (120 / 1.2s = 100.0 t/s)!
            self.assertFalse(snap["kpi"]["rawEst"])
            self.assertAlmostEqual(snap["kpi"]["rawTpsAvg"] or 0.0, 100.0, delta=0.5)
            self.assertEqual(snap["models"][0]["ttft"], 0.42)
            self.assertFalse(snap["models"][0]["ttftEst"])

    def test_skydive_codex_shared_pool_attribution_and_redaction(self) -> None:
        import sqlite3
        from agent_confluo.aggregator import build_live_snapshot
        from agent_confluo.cache import TelemetryStore
        from agent_confluo.cloud_sync import _redact_snapshot_titles

        now = time.time()

        def _iso(ts: float) -> str:
            return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # 1. Synthetic Codex rollout with 80% used 7d prolite quota
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "19"
            cdx_dir.mkdir(parents=True)
            resets_at = int(now + 5 * 86400)
            cdx_lines = [
                {"timestamp": _iso(now - 600), "type": "session_meta", "payload": {"id": "cdx-1", "cwd": "/tmp/demo", "originator": "Codex Desktop"}},
                {"timestamp": _iso(now - 599), "type": "turn_context", "payload": {"model": "gpt-6.3-astra"}},
                {
                    "timestamp": _iso(now - 590),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "info": {
                            "total_token_usage": {"input_tokens": 10000, "cached_input_tokens": 8000, "output_tokens": 200, "reasoning_output_tokens": 50, "total_tokens": 10200},
                            "last_token_usage": {"input_tokens": 10000, "cached_input_tokens": 8000, "output_tokens": 200, "reasoning_output_tokens": 50, "total_tokens": 10200},
                        },
                        "rate_limits": {
                            "limit_id": "codex",
                            "plan_type": "prolite",
                            "primary": {"used_percent": 80.0, "window_minutes": 10080, "resets_at": resets_at},
                        },
                    },
                },
            ]
            (cdx_dir / "rollout-2026-12-19-cdx1.jsonl").write_text("\n".join(json.dumps(x) for x in cdx_lines) + "\n", encoding="utf-8")

            # 2. Synthetic Skydive primary.sqlite3 with 1 continuous 2.7h run (50% of 5.4h prolite pool!)
            sky_root = root / "skydive"
            sky_db_dir = sky_root / "Tasks" / "abc123"
            sky_db_dir.mkdir(parents=True)
            sky_db = sky_db_dir / "primary.sqlite3"
            scon = sqlite3.connect(str(sky_db))
            scon.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, record BLOB, wire_bytes INTEGER)")
            scon.execute("CREATE TABLE history_items (id TEXT PRIMARY KEY, kind TEXT, created REAL, expires_at REAL, revision INTEGER, record BLOB)")
            run_start = now - 11000.0
            run_dur = 9720.0  # exactly 2.70h -> 50.0% of 5.4h
            scon.execute(
                "INSERT INTO tasks VALUES (?, ?, ?)",
                (
                    1,
                    json.dumps({
                        "id": 1, "title": "Secret Desktop Task", "state": "done", "reason": "success",
                        "hidden": False, "created": run_start, "activated": run_start, "deactivated": run_start + 300.0,
                    }).encode("utf-8"),
                    128,
                ),
            )
            # 163 steps spaced 60s apart = 162 * 60s = 9720s active runtime
            for k in range(163):
                ts_k = run_start + k * 60.0
                kind_k = "command" if k % 3 == 0 else "reasoning"
                scon.execute(
                    "INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?)",
                    (f"s1/w0/i{k}", kind_k, ts_k, ts_k + 86400, 1, b'{"ciphertext":"sealed-opaque-blob"}'),
                )
            scon.commit()
            scon.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
                skydive_root=sky_root,
            )
            store.sync()
            snap = build_live_snapshot(store, rng="7d", pf="all", now_ts=now, include_turns=False)

            # Codex KPI tokens & calls MUST remain 100% pure (zero fake Skydive tokens!)
            self.assertEqual(snap["kpi"]["calls"], 1)
            self.assertAlmostEqual(snap["kpi"]["totTokM"], 0.01, delta=0.002)

            # Codex quota column carries accurate Skydive 7d share attribution (2.7h / 5.4h = 50.0%, Codex = 30.0%)
            cdx_q = [q for q in snap["quotas"] if q["platform"] == "Codex"][0]
            self.assertIn("skydive", cdx_q)
            self.assertAlmostEqual(cdx_q["skydive"]["activeHours"], 2.7, delta=0.02)
            self.assertAlmostEqual(cdx_q["skydive"]["skydiveEstPct"], 50.0, delta=0.2)
            self.assertAlmostEqual(cdx_q["skydive"]["codexEstPct"], 30.0, delta=0.2)

            # Codex platform card carries Skydive shared-pool summary
            cdx_h = [h for h in snap["harnesses"] if h["id"] == "Codex"][0]
            self.assertEqual(cdx_h["skydive"]["sessions"], 1)
            self.assertEqual(cdx_h["skydive"]["taskCount"], 1)

            # Session list cleanly labels the Skydive session inside Codex
            sky_sessions = [s for s in snap["sessions"] if s.get("isSkydive")]
            self.assertEqual(len(sky_sessions), 1)
            self.assertEqual(sky_sessions[0]["pf"], "Codex")
            self.assertEqual(sky_sessions[0]["title"], "Secret Desktop Task")

            # Cloud title redaction must scrub all Skydive titles & tasks
            _redact_snapshot_titles(snap)
            self.assertEqual(sky_sessions[0]["title"], "Skydive Session")
            self.assertNotIn("Secret", json.dumps(snap))

    def test_skydive_dynamic_calibration_input_stats_and_task_telemetry(self) -> None:
        import sqlite3
        from datetime import datetime
        from agent_confluo.aggregator import build_live_snapshot
        from agent_confluo.cache import TelemetryStore

        # Anchor on a clean whole hour so run1 sits neatly inside exact known local hours
        now = float(int(time.time() // 3600) * 3600 + 1800)

        def _iso(ts: float) -> str:
            return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))

        def _write_codex(path: Path, sid: str, ts_val: float, used_pct: float, resets_at: int, in_tok: int = 10000) -> None:
            lines = [
                {"timestamp": _iso(ts_val - 5), "type": "session_meta", "payload": {"id": sid, "cwd": "/tmp/demo", "originator": "Codex Desktop"}},
                {"timestamp": _iso(ts_val - 4), "type": "turn_context", "payload": {"model": "gpt-6.3-astra"}},
                {
                    "timestamp": _iso(ts_val),
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "info": {
                            "total_token_usage": {"input_tokens": in_tok, "cached_input_tokens": int(in_tok * 0.8), "output_tokens": 200, "reasoning_output_tokens": 50, "total_tokens": in_tok + 200},
                            "last_token_usage": {"input_tokens": in_tok, "cached_input_tokens": int(in_tok * 0.8), "output_tokens": 200, "reasoning_output_tokens": 50, "total_tokens": in_tok + 200},
                        },
                        "rate_limits": {
                            "limit_id": "codex",
                            "plan_type": "prolite",
                            "primary": {"used_percent": used_pct, "window_minutes": 10080, "resets_at": resets_at},
                        },
                    },
                },
            ]
            path.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12" / "19"
            cdx_dir.mkdir(parents=True)
            resets_at = int(now + 5 * 86400)

            t0 = now - 10800.0  # -3h
            t1 = t0 + 7440.0    # +2h04m (after a pure 2.00h Skydive run!)
            t2 = t1 + 1800.0    # +30m later (mixed window with heavy 10M Codex call!)

            _write_codex(cdx_dir / "rollout-2026-12-19-a.jsonl", "cdx-a", t0, 20.0, resets_at, in_tok=10_000)
            _write_codex(cdx_dir / "rollout-2026-12-19-b.jsonl", "cdx-b", t1, 60.0, resets_at, in_tok=10_000)
            # Mixed window: heavy 10M-token Codex call strictly inside (t1+30, t2-30) MUST be filtered out!
            _write_codex(cdx_dir / "rollout-2026-12-19-mid.jsonl", "cdx-mid", t1 + 900.0, 70.0, resets_at, in_tok=10_000_000)
            _write_codex(cdx_dir / "rollout-2026-12-19-c.jsonl", "cdx-c", t2, 80.0, resets_at, in_tok=10_000)

            # Synthetic Skydive primary.sqlite3:
            # Run 1 (pure window): exactly 2.00h (7200s) with linked task_ids=[1] + 0.40s command latency pairs
            # Run 2 (mixed window): exactly 0.25h (900s) inside [t1+100, t1+1000]
            sky_root = root / "skydive"
            sky_db_dir = sky_root / "Tasks" / "cal123"
            sky_db_dir.mkdir(parents=True)
            sky_db = sky_db_dir / "primary.sqlite3"
            scon = sqlite3.connect(str(sky_db))
            scon.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, record BLOB, wire_bytes INTEGER)")
            scon.execute("CREATE TABLE history_items (id TEXT PRIMARY KEY, kind TEXT, created REAL, expires_at REAL, revision INTEGER, record BLOB)")

            r1_s = t0 + 120.0
            scon.execute(
                "INSERT INTO tasks VALUES (?, ?, ?)",
                (
                    1,
                    json.dumps({
                        "id": 1, "title": "Desktop Calibration Task", "state": "done", "reason": "success",
                        "hidden": False, "created": r1_s, "activated": r1_s, "deactivated": r1_s + 7200.0,
                    }).encode("utf-8"),
                    128,
                ),
            )
            # Substantive hidden background task (T3) running concurrently with T1 during the 2nd hour
            scon.execute(
                "INSERT INTO tasks VALUES (?, ?, ?)",
                (
                    3,
                    json.dumps({
                        "id": 3, "title": "Background Verification Task", "state": "done", "reason": "success",
                        "hidden": True, "created": r1_s + 3600.0, "activated": r1_s + 3600.0, "deactivated": r1_s + 7200.0,
                    }).encode("utf-8"),
                    128,
                ),
            )
            # 121 steps every 60s (= 7200s exact span): first hour T1 only, second hour concurrent [1, 3]
            rec_t1 = json.dumps({"task_ids": [1], "ciphertext": "opaque"}).encode("utf-8")
            rec_t13 = json.dumps({"task_ids": [1, 3], "ciphertext": "opaque"}).encode("utf-8")
            idx_i = 0
            for k in range(121):
                ts_k = r1_s + k * 60.0
                rec_cur = rec_t13 if k >= 60 else rec_t1
                if k < 120:
                    scon.execute("INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?)", (f"r1/c{idx_i}", "command", ts_k, ts_k + 86400, 1, rec_cur))
                    scon.execute("INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?)", (f"r1/r{idx_i}", "command_result", ts_k + 0.40, ts_k + 86400, 1, rec_cur))
                    scon.execute("INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?)", (f"r1/t{idx_i}", "reasoning", ts_k + 10.0, ts_k + 86400, 1, rec_cur))
                    idx_i += 1
                else:
                    scon.execute("INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?)", (f"r1/end", "reasoning", ts_k, ts_k + 86400, 1, rec_cur))

            # Run 2 (0.25h = 900s inside mixed window)
            r2_s = t1 + 100.0
            scon.execute(
                "INSERT INTO tasks VALUES (?, ?, ?)",
                (
                    2,
                    json.dumps({
                        "id": 2, "title": "Mixed Window Task", "state": "done", "reason": "success",
                        "hidden": False, "created": r2_s, "activated": r2_s, "deactivated": r2_s + 900.0,
                    }).encode("utf-8"),
                    128,
                ),
            )
            rec_t2 = json.dumps({"task_ids": [2], "ciphertext": "opaque"}).encode("utf-8")
            for k in range(16):
                ts_k = r2_s + k * 60.0
                scon.execute("INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?)", (f"r2/i{k}", "command" if k % 2 == 0 else "reasoning", ts_k, ts_k + 86400, 1, rec_t2))
            scon.commit()
            scon.close()

            # Synthetic LocalInputStatistics/activity.sqlite3 covering Run 1's first local hour
            act_dir = sky_root / "LocalInputStatistics"
            act_dir.mkdir(parents=True)
            act_db = act_dir / "activity.sqlite3"
            acon = sqlite3.connect(str(act_db))
            acon.execute("CREATE TABLE activity (local_hour TEXT NOT NULL, metric TEXT NOT NULL, total REAL NOT NULL, PRIMARY KEY (local_hour, metric))")
            hr_r1 = datetime.fromtimestamp(r1_s).strftime("%Y-%m-%dT%H")
            for m_name, m_val in [
                ("clicks", 420.0),
                ("keyPresses", 1850.0),
                ("scrolls", 55.0),
                ("drags", 6.0),
                ("characters", 1400.0),
                ("words", 210.0),
                ("millimeters", 42500.0),
            ]:
                acon.execute("INSERT INTO activity VALUES (?, ?, ?)", (hr_r1, m_name, m_val))
            acon.commit()
            acon.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
                skydive_root=sky_root,
            )
            store.sync()
            snap = build_live_snapshot(store, rng="7d", pf="all", now_ts=now, include_turns=False)

            # 1. Dynamic empty-window calibration: pure Run 1 (+40% / 2.0h = 20.0%/h, 5.0h/week), mixed Run 2 excluded!
            cdx_q = [q for q in snap["quotas"] if q["platform"] == "Codex"][0]
            sq = cdx_q["skydive"]
            self.assertTrue(sq["calibrated"])
            self.assertEqual(sq["calWinCount"], 1)
            self.assertAlmostEqual(sq["ratePctPerH"], 20.0, delta=0.2)
            self.assertAlmostEqual(sq["weeklyRefH"], 5.0, delta=0.05)
            self.assertAlmostEqual(sq["usedPct"], 80.0, delta=0.1)
            # Total Skydive active = 2.00h + 0.25h = 2.25h -> 2.25 / 5.0 = 45.0%, Codex = 80 - 45 = 35.0%
            self.assertAlmostEqual(sq["activeHours"], 2.25, delta=0.02)
            self.assertAlmostEqual(sq["skydiveEstPct"], 45.0, delta=0.3)
            self.assertAlmostEqual(sq["codexEstPct"], 35.0, delta=0.3)
            # Per-run quotaEstPct in quota runs sums cleanly to skydiveEstPct (40.0% + 5.0% = 45.0%)
            self.assertAlmostEqual(sum(r["quotaEstPct"] for r in sq["runs"]), 45.0, delta=0.3)
            self.assertIsNotNone(sq["inputStats"])
            self.assertEqual(sq["inputStats"]["clicks"], 420)
            self.assertEqual(sq["inputStats"]["keyPresses"], 1850)
            self.assertAlmostEqual(sq["inputStats"]["meters"], 42.5, delta=0.1)

            # 2. Codex platform card carries desktop input stats + per-run quotaEstPct
            cdx_h = [h for h in snap["harnesses"] if h["id"] == "Codex"][0]
            self.assertEqual(cdx_h["skydive"]["inputStats"]["keyPresses"], 1850)
            self.assertAlmostEqual(sum(r["quotaEstPct"] for r in cdx_h["skydive"]["runs"]), 45.0, delta=0.3)

            # 3. Expanded Skydive session: conservative dt/k time & quota conservation across concurrent T1 + hidden T3!
            sky_by_title = {s["title"]: s for s in snap["sessions"] if s.get("isSkydive")}
            self.assertIn("Desktop Calibration Task", sky_by_title)
            r1 = sky_by_title["Desktop Calibration Task"]["skydive"]
            self.assertAlmostEqual(r1["quotaEstPct"], 40.0, delta=0.3)
            self.assertTrue(r1["inCurrentCycle"])
            self.assertTrue(r1["quotaCalibrated"])
            self.assertAlmostEqual(r1["cmdP50"], 0.4, delta=0.02)
            self.assertAlmostEqual(r1["cmdP95"], 0.4, delta=0.02)
            self.assertGreater(r1["cmdsPerMin"], 0.5)
            self.assertGreaterEqual(len(r1["bins"]), 2)
            self.assertEqual(r1["inputStats"]["clicks"], 420)
            t_by_id = {tk["id"]: tk for tk in r1["tasks"]}
            self.assertIn(1, t_by_id)
            self.assertIn(3, t_by_id)
            self.assertTrue(t_by_id[3]["hidden"])
            self.assertEqual(t_by_id[1]["commands"], 120)
            self.assertEqual(t_by_id[1]["reasoning"], 121)
            self.assertAlmostEqual(t_by_id[1]["cmdP50"], 0.4, delta=0.02)
            # First hour exclusive to T1 (3600s -> 20%), second hour split 50/50 between T1 & T3 (+1800s -> +10% each)
            self.assertAlmostEqual(t_by_id[1]["durSec"], 5400.0, delta=60.0)
            self.assertAlmostEqual(t_by_id[3]["durSec"], 1800.0, delta=60.0)
            self.assertAlmostEqual(t_by_id[1]["quotaEstPct"], 30.0, delta=0.5)
            self.assertAlmostEqual(t_by_id[3]["quotaEstPct"], 10.0, delta=0.5)
            # Exact conservation: sum(task durSec) + unlinkedSec == run activeSec, sum(task quota) + unlinked == run quota
            tot_t_sec = sum(tk["durSec"] for tk in r1["tasks"]) + r1["unlinkedSec"]
            tot_t_pct = sum(tk["quotaEstPct"] for tk in r1["tasks"]) + r1["unlinkedQuotaEstPct"]
            self.assertAlmostEqual(tot_t_sec, r1["activeSec"], delta=0.5)
            self.assertAlmostEqual(tot_t_pct, r1["quotaEstPct"], delta=0.2)

    def test_skydive_activity_db_macos_group_container_opt_in_and_nonblocking_timeout(self) -> None:
        """macOS Group Container activity DB must be opt-in and never deadlock snapshot threads on stalled open()."""
        import os as _os
        import threading as _threading
        from unittest import mock as _mock

        from agent_confluo.parsers import skydive as _sky

        with tempfile.TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "home"
            gc_db = (
                fake_home
                / "Library"
                / "Group Containers"
                / "2DC432GLL2.com.openai.sky.Skydive"
                / "Library"
                / "Application Support"
                / "LocalInputStatistics"
                / "activity.sqlite3"
            )
            gc_db.parent.mkdir(parents=True)
            gc_db.write_bytes(b"")

            # 1. Default on macOS must NOT touch Group Containers (avoids TCC AppData modal hang)
            with (
                _mock.patch.object(_sky.sys, "platform", "darwin"),
                _mock.patch.object(_sky.Path, "home", return_value=fake_home),
                _mock.patch.dict(_os.environ, {"AGENT_CONFLUO_SKYDIVE_GROUP_CONTAINER": ""}, clear=False),
            ):
                self.assertIsNone(_sky.default_skydive_activity_db(root=None))

            # 2. Explicit opt-in enables Group Container lookup on macOS
            with (
                _mock.patch.object(_sky.sys, "platform", "darwin"),
                _mock.patch.object(_sky.Path, "home", return_value=fake_home),
                _mock.patch.dict(_os.environ, {"AGENT_CONFLUO_SKYDIVE_GROUP_CONTAINER": "1"}, clear=False),
            ):
                self.assertEqual(_sky.default_skydive_activity_db(root=None), gc_db)

            # 3. Single-flight bounded timeout prevents stalled open() from hanging callers or piling up threads
            custom_root = Path(tmp) / "sky_custom"
            act_db = custom_root / "LocalInputStatistics" / "activity.sqlite3"
            act_db.parent.mkdir(parents=True)
            act_db.write_bytes(b"placeholder")
            unblock = _threading.Event()
            call_count = 0

            def _stalled_reader(_path: Path):
                nonlocal call_count
                call_count += 1
                unblock.wait(timeout=5.0)
                return {"2026-12-26T05": {"clicks": 77.0}}

            try:
                with _mock.patch.object(_sky, "_read_activity_sqlite_ro", side_effect=_stalled_reader):
                    t0 = time.monotonic()
                    r_first = _sky._load_skydive_activity_hours(custom_root, timeout_sec=0.05)
                    t1 = time.monotonic()
                    r_second = _sky._load_skydive_activity_hours(custom_root, timeout_sec=0.05)
                    t2 = time.monotonic()
                    self.assertEqual(r_first, {})
                    self.assertEqual(r_second, {})
                    self.assertLess(t1 - t0, 0.5)
                    self.assertLess(t2 - t1, 0.04)  # immediate non-blocking return while probe is already past timeout
                    self.assertEqual(call_count, 1)  # single-flight: zero duplicate stalled threads
                    unblock.set()
                    # Wait briefly for single worker to finish & populate cache
                    deadline = time.monotonic() + 2.0
                    res_after = {}
                    while time.monotonic() < deadline:
                        res_after = _sky._load_skydive_activity_hours(custom_root, timeout_sec=0.2)
                        if res_after:
                            break
                        time.sleep(0.01)
                    self.assertEqual(res_after.get("2026-12-26T05", {}).get("clicks"), 77.0)
            finally:
                unblock.set()
                with _sky._CACHE_LOCK:
                    _sky._ACT_CACHE.pop(str(act_db), None)
                    _sky._ACT_INFLIGHT.pop(str(act_db), None)

    def test_codex_app_server_quota_sync_staleness_and_merge(self) -> None:
        """Issue #5: on-demand codex app-server quota sync, freshness merge, staleness & cache coexistence."""
        from datetime import datetime, timezone
        from unittest.mock import patch
        from agent_confluo.server import ConfluoContext
        from agent_confluo.parsers import (
            load_cached_agy_quota,
            load_cached_codex_quota,
            normalize_codex_app_server_rate_limits,
            sync_codex_quota,
        )
        from agent_confluo.parsers import codex as codex_mod
        from agent_confluo.parsers.common import update_quota_cache_dict

        now = time.time()

        # 1. Normalization handles real `codex app-server` camelCase schema and strips sensitive fields
        raw_rpc_result = {
            "ordinaryUsageAllowed": True,
            "accountId": "secret-account-uuid-must-not-persist",
            "rateLimits": {
                "limitId": "codex",
                "primary": {"usedPercent": 72, "windowDurationMins": 10080, "resetsAt": int(now + 4 * 86400)},
                "secondary": {"usedPercent": 15, "windowDurationMins": 300, "resetsAt": int(now + 7200)},
                "credits": {"hasCredits": True, "balance": "99.99"},
                "planType": "prolite",
            },
        }
        norm = normalize_codex_app_server_rate_limits(raw_rpc_result)
        self.assertIsNotNone(norm)
        assert norm is not None
        self.assertEqual(norm["plan_type"], "prolite")
        self.assertEqual(norm["primary"]["used_percent"], 72.0)
        self.assertEqual(norm["primary"]["window_minutes"], 10080)
        self.assertEqual(norm["secondary"]["used_percent"], 15.0)
        self.assertEqual(norm["secondary"]["window_minutes"], 300)
        self.assertNotIn("accountId", norm)
        self.assertNotIn("credits", norm)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026" / "12"
            sess_dir.mkdir(parents=True)

            # Old local JSONL snapshot from 4 days ago whose 7d cycle has already expired 1 day ago
            old_ts = now - 4 * 86400.0
            old_reset = int(now - 86400.0)
            old_file = sess_dir / "rollout-old.jsonl"
            old_file.write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": datetime.fromtimestamp(old_ts, tz=timezone.utc).isoformat(), "type": "session_meta", "payload": {"id": "cdx-old-1"}}),
                        json.dumps({"timestamp": datetime.fromtimestamp(old_ts + 1, tz=timezone.utc).isoformat(), "type": "turn_context", "payload": {"model": "gpt-5.4", "effort": "high"}}),
                        json.dumps(
                            {
                                "timestamp": datetime.fromtimestamp(old_ts + 2, tz=timezone.utc).isoformat(),
                                "type": "event_msg",
                                "payload": {
                                    "type": "token_count",
                                    "info": {
                                        "last_token_usage": {"input_tokens": 1000, "cached_input_tokens": 500, "output_tokens": 100, "reasoning_output_tokens": 20, "total_tokens": 1100},
                                        "total_token_usage": {"input_tokens": 1000, "cached_input_tokens": 500, "output_tokens": 100, "reasoning_output_tokens": 20, "total_tokens": 1100},
                                    },
                                    "rate_limits": {
                                        "plan_type": "prolite",
                                        "primary": {"used_percent": 1.0, "window_minutes": 10080, "resets_at": old_reset},
                                    },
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
                codex_root=cdx_root,
                agy_root=root / "no_agy",
                claude_root=root / "no_claude",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()

            # Pre-seed an AGY pool entry in quota_cache.json to verify atomic coexistence
            update_quota_cache_dict(
                store.quota_cache_path,
                {
                    "synced_ts": now - 120.0,
                    "pools": [{"id": "agy-gemini", "label": "AGY · Gemini 池", "plan": "Pro", "w7d": {"rem": 80, "reset_ts": now + 86400}}],
                },
            )

            # 2. Before sync: expired local snapshot MUST be clearly marked expired/stale (not misleading live)
            snap_stale = build_live_snapshot(store, rng="7d", now_ts=now)
            cdx_q_before = [q for q in snap_stale["quotas"] if q["platform"] == "Codex"][0]
            self.assertEqual(cdx_q_before["w7d"]["rem"], 99)
            self.assertTrue(cdx_q_before["expired"])
            self.assertTrue(cdx_q_before["stale"])
            self.assertEqual(cdx_q_before["w7d"]["reset"], "周期已过 · 待同步")
            self.assertEqual(cdx_q_before["sourceKind"], "local_jsonl")
            self.assertTrue(cdx_q_before["canSync"])

            # 3. Manual policy with force=False performs ZERO external calls
            ctx = ConfluoContext(store=store, demo=False, bound_port=7890)
            with patch.object(codex_mod, "_query_codex_app_server_rate_limits", side_effect=AssertionError("must not invoke in manual mode")):
                res_manual = ctx.sync_quotas(force=False, policy="manual")
            self.assertEqual(res_manual["status"], "skipped_manual")
            self.assertFalse(res_manual["refreshed"])

            # 4. Missing codex CLI degrades cleanly without breaking local fallback
            codex_mod._LAST_CODEX_FAIL_TS = 0.0
            with (
                patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(store.cache_dir / "cursor_auth.json"),
                           CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                patch("agent_confluo.server.sync_agy_quota", return_value=([], 0.0, "agy_not_found")),
                patch.object(codex_mod, "_find_codex_binary", return_value=None),
            ):
                res_missing = ctx.sync_quotas(force=True, policy="open15m")
            self.assertTrue(res_missing["codexMissing"])
            self.assertFalse(res_missing["refreshed"])

            # 5. Clicking sync invokes official codex app-server, writes cache without clobbering AGY, updates UI snapshot
            codex_mod._LAST_CODEX_FAIL_TS = 0.0
            with (
                patch.dict("os.environ", AGENT_CONFLUO_CURSOR_CONFIG=str(store.cache_dir / "cursor_auth.json"),
                           CURSOR_AUTH_TOKEN="", CURSOR_API_KEY=""),
                patch("agent_confluo.server.sync_agy_quota", return_value=([], 0.0, "agy_not_found")),
                patch.object(codex_mod, "_find_codex_binary", return_value="/usr/local/bin/codex"),
                patch.object(codex_mod, "_query_codex_app_server_rate_limits", return_value=(norm, "synced")),
            ):
                res_sync = ctx.sync_quotas(force=True, policy="open15m")
            self.assertTrue(res_sync["synced"])
            self.assertTrue(res_sync["refreshed"])
            self.assertTrue(res_sync["codexSynced"])
            self.assertEqual(res_sync["codexStatus"], "synced")

            # Verify AGY cache entry survived intact alongside Codex entry
            agy_cols, _ = load_cached_agy_quota(store.quota_cache_path, now_ts=now)
            self.assertEqual(len(agy_cols), 1)
            self.assertEqual(agy_cols[0].id, "agy-gemini")
            cached_cdx_rl, cached_cdx_ts = load_cached_codex_quota(store.quota_cache_path)
            self.assertIsNotNone(cached_cdx_rl)
            self.assertGreater(cached_cdx_ts, old_ts)

            snap_synced = build_live_snapshot(store, rng="7d", now_ts=time.time() + 1.0)
            cdx_q_after = [q for q in snap_synced["quotas"] if q["platform"] == "Codex"][0]
            self.assertEqual(cdx_q_after["w7d"]["rem"], 28)
            self.assertEqual(cdx_q_after["w5h"]["rem"], 85)
            self.assertFalse(cdx_q_after["expired"])
            self.assertFalse(cdx_q_after["stale"])
            self.assertEqual(cdx_q_after["sourceKind"], "app_server")
            self.assertFalse(cdx_q_after["liveLocal"])

            # 6. 15s burst guard prevents repeated clicks from spamming app-server
            with (
                patch.object(codex_mod, "_find_codex_binary", return_value="/usr/local/bin/codex"),
                patch.object(codex_mod, "_query_codex_app_server_rate_limits", side_effect=AssertionError("should hit 15s cooldown")),
            ):
                _, _, cd_note = sync_codex_quota(store.quota_cache_path, force=True)
            self.assertEqual(cd_note, "cooldown_15s")

            # 7. Newer local JSONL write automatically supersedes older app-server cache & short-circuits non-forced RPC
            fresh_ts = time.time() + 5.0
            new_file = sess_dir / "rollout-fresh.jsonl"
            new_file.write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": datetime.fromtimestamp(fresh_ts - 2, tz=timezone.utc).isoformat(), "type": "session_meta", "payload": {"id": "cdx-new-1"}}),
                        json.dumps({"timestamp": datetime.fromtimestamp(fresh_ts - 1, tz=timezone.utc).isoformat(), "type": "turn_context", "payload": {"model": "gpt-5.4", "effort": "high"}}),
                        json.dumps(
                            {
                                "timestamp": datetime.fromtimestamp(fresh_ts, tz=timezone.utc).isoformat(),
                                "type": "event_msg",
                                "payload": {
                                    "type": "token_count",
                                    "info": {
                                        "last_token_usage": {"input_tokens": 1200, "cached_input_tokens": 800, "output_tokens": 150, "reasoning_output_tokens": 30, "total_tokens": 1350},
                                        "total_token_usage": {"input_tokens": 1200, "cached_input_tokens": 800, "output_tokens": 150, "reasoning_output_tokens": 30, "total_tokens": 1350},
                                    },
                                    "rate_limits": {
                                        "plan_type": "prolite",
                                        "primary": {"used_percent": 76.0, "window_minutes": 10080, "resets_at": int(fresh_ts + 4 * 86400)},
                                    },
                                },
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            store.sync()
            snap_local_wins = build_live_snapshot(store, rng="7d", now_ts=fresh_ts + 2.0)
            cdx_q_local = [q for q in snap_local_wins["quotas"] if q["platform"] == "Codex"][0]
            self.assertEqual(cdx_q_local["w7d"]["rem"], 24)
            self.assertEqual(cdx_q_local["sourceKind"], "local_jsonl")
            self.assertTrue(cdx_q_local["liveLocal"])
            self.assertFalse(cdx_q_local["expired"])
            self.assertFalse(cdx_q_local["stale"])

            # Non-forced sync short-circuits with local_fresh (zero subprocess)
            rl_now, rl_now_ts = store.get_latest_codex_rate_limits()
            with patch.object(codex_mod, "_query_codex_app_server_rate_limits", side_effect=AssertionError("fresh local JSONL must short-circuit")):
                _, _, lf_note = sync_codex_quota(
                    store.quota_cache_path,
                    force=False,
                    min_cooldown_sec=900,
                    local_jsonl_ts=time.time() - 30.0,
                    local_jsonl_rl=rl_now,
                )
            self.assertEqual(lf_note, "local_fresh")

    def test_cloud_v2_dedup_bucketed_turns_archives_t3_import_filter_and_pricing(self) -> None:
        """Verify P0/P1/P2 cloud v2 dedup, bucketed turns, monthly archives, T3 import exclusion & 2026 pricing."""
        from datetime import datetime, timezone
        from agent_confluo.aggregator import get_archive_month_sessions, list_archive_months
        from agent_confluo.cloud_sync import (
            _pack_turns_into_buckets,
            build_cloud_packs,
            make_snapshot_key,
            unpack_binary_entries,
        )
        from agent_confluo.parsers.t3_code import load_t3_session_map
        from agent_confluo.pricing import lookup_rate
        from agent_confluo.server import ConfluoContext

        # 1. Calibrated 2026 official API standard rates
        self.assertEqual(lookup_rate("gpt-6.3-astra").input_per_1m, 8.00)
        self.assertEqual(lookup_rate("gpt-6.3-astra").output_per_1m, 40.00)
        self.assertEqual(lookup_rate("gpt-6.2-sol").input_per_1m, 2.00)
        self.assertEqual(lookup_rate("gpt-6-luna").input_per_1m, 0.10)
        self.assertEqual(lookup_rate("gemini-4-carbon").input_per_1m, 4.00)
        self.assertEqual(lookup_rate("gemini-4-neon").input_per_1m, 3.00)
        self.assertEqual(lookup_rate("gemini-4-hydrogen-tiered-high").input_per_1m, 1.50)
        self.assertEqual(lookup_rate("gemini-3.8-flash").input_per_1m, 0.75)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 2. T3 statev2.sqlite with BOTH a real T3 thread AND an `import:codex:*` native history import
            t3_db = root / "statev2.sqlite"
            con = sqlite3.connect(str(t3_db))
            con.execute(
                "CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, title TEXT, payload_json TEXT)"
            )
            con.execute(
                "CREATE TABLE provider_session_runtime (thread_id TEXT, resume_cursor_json TEXT, runtime_payload_json TEXT)"
            )
            real_sid = "11111111-2222-3333-4444-555555555555"
            imp_sid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?)",
                ("thread-real-1", "Real T3 Thread", json.dumps({"createdBy": "user", "creationSource": "web"})),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?)",
                (f"import:codex:{imp_sid}", "Imported Native Codex", json.dumps({"createdBy": "system", "creationSource": "server"})),
            )
            con.execute(
                "INSERT INTO provider_session_runtime VALUES (?, ?, ?)",
                ("thread-real-1", json.dumps({"sessionId": real_sid}), "{}"),
            )
            con.execute(
                "INSERT INTO provider_session_runtime VALUES (?, ?, ?)",
                (
                    f"import:codex:{imp_sid}",
                    json.dumps({"threadId": imp_sid}),
                    json.dumps({"importedTranscripts": [{"providerSessionId": imp_sid}]}),
                ),
            )
            con.commit()
            con.close()

            detected, t3_map = load_t3_session_map([t3_db])
            self.assertTrue(detected)
            self.assertIn(real_sid, t3_map)
            self.assertNotIn(imp_sid, t3_map, "Imported native Codex thread MUST NOT be attributed to T3")

            # 3. Store with BOTH a closed historical month (2 months ago) AND current-month Codex + Pi sessions
            now = time.time()
            cur_dt = datetime.fromtimestamp(now)
            prev_y, prev_m = (cur_dt.year - 1, 11) if cur_dt.month <= 2 else (cur_dt.year, cur_dt.month - 2)
            old_ym = f"{prev_y:04d}-{prev_m:02d}"
            old_ts = datetime(prev_y, prev_m, 15, 12, 0, 0).timestamp()

            cdx_root = root / "codex"
            sess_dir = cdx_root / "sessions" / "2026"
            sess_dir.mkdir(parents=True)
            (sess_dir / f"rollout-old-{imp_sid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": datetime.fromtimestamp(old_ts, tz=timezone.utc).isoformat(), "type": "session_meta", "payload": {"id": imp_sid}}),
                        json.dumps({"timestamp": datetime.fromtimestamp(old_ts + 1, tz=timezone.utc).isoformat(), "type": "turn_context", "payload": {"model": "gpt-6.3-astra", "effort": "high"}}),
                        json.dumps({
                            "timestamp": datetime.fromtimestamp(old_ts + 2, tz=timezone.utc).isoformat(),
                            "type": "token_usage_record",
                            "payload": {"response_id": "r_old", "usage": {"input_tokens": 5000, "cached_input_tokens": 4000, "output_tokens": 200, "reasoning_output_tokens": 40}},
                        }),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (sess_dir / f"rollout-cur-{real_sid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": datetime.fromtimestamp(now - 300, tz=timezone.utc).isoformat(), "type": "session_meta", "payload": {"id": real_sid}}),
                        json.dumps({"timestamp": datetime.fromtimestamp(now - 299, tz=timezone.utc).isoformat(), "type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "medium"}}),
                        json.dumps({
                            "timestamp": datetime.fromtimestamp(now - 290, tz=timezone.utc).isoformat(),
                            "type": "token_usage_record",
                            "payload": {"response_id": "r_cur", "usage": {"input_tokens": 8000, "cached_input_tokens": 6000, "output_tokens": 300, "reasoning_output_tokens": 20}},
                        }),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                codex_root=cdx_root,
                agy_root=root / "no_agy",
                claude_root=root / "no_claude",
                pi_root=root / "no_pi",
                t3_db_paths=[t3_db],
            )
            store.sync()

            # Verify archive month discovery & querying beyond 30d
            months = list_archive_months(store)
            month_keys = [m["month"] for m in months]
            self.assertIn(old_ym, month_keys)
            old_arch = get_archive_month_sessions(store, old_ym)
            self.assertTrue(old_arch["ok"])
            self.assertEqual(old_arch["total"], 1)
            self.assertEqual(old_arch["sessions"][0]["rawId"], imp_sid)
            self.assertEqual(old_arch["sessions"][0]["client"], "native")

            # Verify cloud v2 pack:snaps lossless dedup + shared block + closed month archive pack
            ctx = ConfluoContext(store=store, demo=False, bound_port=7890)
            meta, packs = build_cloud_packs(ctx, host_label="V2Host")
            self.assertEqual(meta["schema"], "confluo-cloud-v2")
            self.assertIn("pack:snaps", packs)
            self.assertIn("pack:turns", packs)
            self.assertIn(f"pack:archive:{old_ym}", packs)
            self.assertTrue(any(m["month"] == old_ym for m in meta["archiveMonths"]))

            unpacked = unpack_binary_entries(packs["pack:snaps"][0])
            self.assertIn("shared", unpacked)
            shared_obj = json.loads(unpacked["shared"].decode("utf-8"))
            self.assertIn("actT3", shared_obj)
            self.assertIn("quotas", shared_obj)
            # 7d|all|all stays self-contained; 30d|all|all strips actDays (usesShared); sub-slices strip sessions (sessionsFromAll)
            s7_all = json.loads(unpacked[make_snapshot_key("7d", "all", "all")].decode("utf-8"))
            self.assertIn("actDays", s7_all)
            self.assertIn("sessions", s7_all)
            s30_all = json.loads(unpacked[make_snapshot_key("30d", "all", "all")].decode("utf-8"))
            self.assertNotIn("actDays", s30_all)
            self.assertTrue(s30_all["meta"]["cloud"]["usesShared"])
            self.assertIn("sessions", s30_all)
            s7_cdx = json.loads(unpacked[make_snapshot_key("7d", "Codex", "all")].decode("utf-8"))
            self.assertNotIn("sessions", s7_cdx)
            self.assertTrue(s7_cdx["meta"]["cloud"]["sessionsFromAll"])
            self.assertEqual(s7_cdx["meta"]["cloud"]["sessionsTotal"], 1)

            # 4. Verify bucketed pack:turns overflow splitting (`pack:turns` + `pack:turns:1`)
            fake_turns = [
                (f"turn:Codex|s{i}", (f'{{"ok":true,"sid":"s{i}","pad":"' + "x" * 2000 + '"}').encode("utf-8"), f"h{i}")
                for i in range(6)
            ]
            kept_t, t_packs, overflow_map = _pack_turns_into_buckets(
                fake_turns,
                bucket_max_raw=5000,
                bucket_max_gz=5000,
                max_buckets=4,
            )
            self.assertEqual(len(kept_t), 6)
            self.assertIn("pack:turns", t_packs)
            self.assertIn("pack:turns:1", t_packs)
            self.assertGreater(len(overflow_map), 0)
            for tk, bname in overflow_map.items():
                self.assertTrue(bname.startswith("pack:turns:"))
                self.assertIn(tk, unpack_binary_entries(t_packs[bname][0]))

    def test_codex_priority_service_tier_2x_and_agy_db_tail_recovery(self) -> None:
        """Verify Codex `service_tier=priority` (Fast 2x) billing & Antigravity `.db` tail call recovery."""
        from datetime import datetime, timezone
        from agent_confluo.parsers.antigravity import parse_agy_file
        from agent_confluo.parsers.codex import parse_codex_file
        from agent_confluo.pricing import compute_cost_and_savings, service_tier_multiplier

        self.assertEqual(service_tier_multiplier("priority"), 2.0)
        self.assertEqual(service_tier_multiplier("fast"), 2.0)
        self.assertEqual(service_tier_multiplier("flex"), 0.5)
        self.assertEqual(service_tier_multiplier(""), 1.0)

        c_std, s_std = compute_cost_and_savings("gpt-6.3-astra", 1_000_000, 1_000_000, 0, 100_000)
        c_pri, s_pri = compute_cost_and_savings("gpt-6.3-astra", 1_000_000, 1_000_000, 0, 100_000, service_tier="priority")
        self.assertAlmostEqual(c_pri, c_std * 2.0, places=6)
        self.assertAlmostEqual(s_pri, s_std * 2.0, places=6)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now = time.time()

            # 1. Codex session with `thread_settings_applied` -> `service_tier: priority`
            cdx_file = root / "rollout-fast.jsonl"
            cdx_file.write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": datetime.fromtimestamp(now - 60, tz=timezone.utc).isoformat(), "type": "session_meta", "payload": {"id": "fast-sess-1"}}),
                        json.dumps({"timestamp": datetime.fromtimestamp(now - 59, tz=timezone.utc).isoformat(), "type": "event_msg", "payload": {"type": "thread_settings_applied", "thread_settings": {"model": "gpt-6.3-astra", "reasoning_effort": "high", "service_tier": "priority"}}}),
                        json.dumps({"timestamp": datetime.fromtimestamp(now - 50, tz=timezone.utc).isoformat(), "type": "token_usage_record", "payload": {"response_id": "r_fast_1", "usage": {"input_tokens": 100_000, "cached_input_tokens": 80_000, "output_tokens": 2_000, "reasoning_output_tokens": 200}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            res_cdx = parse_codex_file(cdx_file)
            self.assertEqual(len(res_cdx.calls), 1)
            self.assertEqual(res_cdx.calls[0].service_tier, "priority")
            self.assertIn("fast", res_cdx.calls[0].model_sub.lower())

            # 2. Antigravity truncated transcript.jsonl (1 call) + sibling .db with 2 calls (1 matched + 1 tail enum 1535)
            def _varint(v: int) -> bytes:
                out = bytearray()
                while True:
                    b = v & 0x7F
                    v >>= 7
                    if v:
                        out.append(b | 0x80)
                    else:
                        out.append(b)
                        break
                return bytes(out)

            def _field_varint(fn: int, v: int) -> bytes:
                return _varint((fn << 3) | 0) + _varint(v)

            def _field_bytes(fn: int, b: bytes) -> bytes:
                return _varint((fn << 3) | 2) + _varint(len(b)) + b

            def _mk_gm(enum_id: int, unc: int, cr: int, out_t: int, lsi: int, req_id: str) -> bytes:
                usage = _field_varint(1, enum_id) + _field_varint(2, unc) + _field_varint(3, out_t) + _field_varint(5, cr)
                tag_lsi = _field_bytes(1, b"last_step_index") + _field_bytes(2, str(lsi).encode())
                tag_req = _field_bytes(1, b"request_id") + _field_bytes(2, req_id.encode())
                chat = _field_bytes(4, usage) + _field_bytes(20, tag_lsi) + _field_bytes(20, tag_req)
                return _field_bytes(1, chat)

            cid = "deadbeef-1111-2222-3333-444455556666"
            tr_path = root / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
            tr_path.parent.mkdir(parents=True)
            tr_path.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "USER_INPUT", "step_index": 0, "created_at": datetime.fromtimestamp(now - 110, tz=timezone.utc).isoformat(), "content": "Tail recovery test"}),
                        json.dumps({
                            "type": "PLANNER_RESPONSE",
                            "step_index": 2,
                            "created_at": datetime.fromtimestamp(now - 100, tz=timezone.utc).isoformat(),
                            "model": "gemini-4-neon-xhigh",
                            "input_tokens": 5000,
                            "cache_read_tokens": 10000,
                            "output_tokens": 200,
                        }),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            conv_db = root / "conversations" / f"{cid}.db"
            conv_db.parent.mkdir(parents=True)
            dcon = sqlite3.connect(str(conv_db))
            dcon.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
            dcon.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")
            dcon.execute("INSERT INTO gen_metadata VALUES (0, ?)", (_mk_gm(1535, 5000, 10000, 200, 1, "req-matched"),))
            dcon.execute("INSERT INTO gen_metadata VALUES (1, ?)", (_mk_gm(1535, 3000, 20000, 450, 5, "req-tail-only"),))
            ts_msg = _field_bytes(1, _field_varint(1, int(now - 40)))
            dcon.execute("INSERT INTO steps VALUES (6, 15, ?, NULL)", (ts_msg,))
            dcon.commit()
            dcon.close()

            res_agy = parse_agy_file(tr_path)
            self.assertEqual(len(res_agy.calls), 2, "Must recover the tail call present only in .db without double counting")
            self.assertEqual(res_agy.calls[1].model_raw, "gemini-4-neon-xhigh")
            self.assertEqual(res_agy.calls[1].cache_read_tokens, 20000)
            self.assertEqual(res_agy.calls[1].output_tokens, 450)

            # 3. Stratified same-model cacheSpeedup eliminates cross-model Simpson's paradox
            from agent_confluo.aggregator import _compute_rate_and_latency_stats

            simpson_rows = []
            # Slow flagship model: 20 high-cache turns (8s TTFT) vs 4 low-cache turns (12s TTFT) -> cache saves 4s!
            for i in range(20):
                simpson_rows.append({"ts": now - 100 + i, "platform": "Antigravity", "model_display": "SlowModel", "total_tokens": 50000, "total_input": 49000, "cache_read": 45000, "output_tokens": 1000, "reasoning_tokens": 0, "duration_sec": 12.0, "ttft_sec": 8.0, "has_native_timing": 1, "is_retry": 0, "is_error": 0})
            for i in range(4):
                simpson_rows.append({"ts": now - 70 + i, "platform": "Antigravity", "model_display": "SlowModel", "total_tokens": 50000, "total_input": 49000, "cache_read": 5000, "output_tokens": 1000, "reasoning_tokens": 0, "duration_sec": 16.0, "ttft_sec": 12.0, "has_native_timing": 1, "is_retry": 0, "is_error": 0})
            # Fast model: 4 high-cache turns (1.5s TTFT) vs 20 low-cache turns (2.5s TTFT) -> cache saves 1s!
            # (Raw pooled would invert: hiP50=8.0s > loP50=2.5s; stratified MUST preserve hiP50 < loP50!)
            for i in range(4):
                simpson_rows.append({"ts": now - 50 + i, "platform": "Codex", "model_display": "FastModel", "total_tokens": 20000, "total_input": 19000, "cache_read": 17000, "output_tokens": 1000, "reasoning_tokens": 0, "duration_sec": 4.0, "ttft_sec": 1.5, "has_native_timing": 1, "is_retry": 0, "is_error": 0})
            for i in range(20):
                simpson_rows.append({"ts": now - 30 + i, "platform": "Codex", "model_display": "FastModel", "total_tokens": 20000, "total_input": 19000, "cache_read": 2000, "output_tokens": 1000, "reasoning_tokens": 0, "duration_sec": 5.0, "ttft_sec": 2.5, "has_native_timing": 1, "is_retry": 0, "is_error": 0})

            sp_stats = _compute_rate_and_latency_stats(simpson_rows)["cacheSpeedup"]
            self.assertIsNotNone(sp_stats)
            assert sp_stats is not None
            self.assertTrue(sp_stats["stratified"])
            self.assertEqual(sp_stats["modelCount"], 2)
            # Equal weights (24 each): hiP50 = (8.0 + 1.5)/2 = 4.75s, loP50 = (12.0 + 2.5)/2 = 7.25s
            self.assertAlmostEqual(sp_stats["hiP50"], 4.75, places=2)
            self.assertAlmostEqual(sp_stats["loP50"], 7.25, places=2)
            self.assertLess(sp_stats["hiP50"], sp_stats["loP50"])

    def test_pricing_2026_rates_long_context_1h_cache_and_pi_native_savings(self) -> None:
        """Verify audited 2026 API rates, long-context tiers, Claude 1h cache write, Gemini 3.8 Flash 2027 switch, and Pi native savings."""
        from agent_confluo.cache import SCHEMA_VERSION, TelemetryStore
        from agent_confluo.parsers.claude_code import parse_claude_file
        from agent_confluo.parsers.pi_agent import parse_pi_file
        from agent_confluo.pricing import (
            compute_cost_and_savings,
            format_model_label,
            long_context_multipliers,
            lookup_rate,
        )

        self.assertGreaterEqual(SCHEMA_VERSION, 18)

        # 1. Audited model rate fixes & additions
        r_ds_pro = lookup_rate("deepseek/deepseek-v4-pro")
        self.assertEqual((r_ds_pro.input_per_1m, r_ds_pro.cache_read_per_1m, r_ds_pro.output_per_1m), (1.32, 0.044, 3.96))
        r_ds_flash = lookup_rate("deepseek/deepseek-flash")
        self.assertEqual((r_ds_flash.input_per_1m, r_ds_flash.cache_read_per_1m, r_ds_flash.output_per_1m), (0.30, 0.006, 1.20))
        r_56sol = lookup_rate("gpt-5.6-sol")
        self.assertEqual((r_56sol.input_per_1m, r_56sol.cache_read_per_1m, r_56sol.output_per_1m), (5.00, 0.50, 30.00))
        r_61terra = lookup_rate("gpt-6.1-terra")
        self.assertEqual((r_61terra.input_per_1m, r_61terra.cache_read_per_1m, r_61terra.output_per_1m), (1.00, 0.05, 5.00))
        r_argon = lookup_rate("gemini-4-argon")
        self.assertEqual((r_argon.input_per_1m, r_argon.cache_read_per_1m, r_argon.output_per_1m), (4.00, 0.20, 20.00))
        # Claude 5.5/5.6 -> 5% cache read; legacy Claude 5.0/5.2 -> 10%
        self.assertEqual(lookup_rate("claude-opus-5-5-high").cache_read_per_1m, 0.20)
        self.assertEqual(lookup_rate("claude-opus-5-6").cache_read_per_1m, 0.20)
        self.assertEqual(lookup_rate("claude-sonnet-5-5-low").cache_read_per_1m, 0.10)
        self.assertEqual(lookup_rate("claude-sonnet-5-6").cache_read_per_1m, 0.10)
        self.assertEqual(lookup_rate("claude-opus-5").cache_read_per_1m, 0.50)
        self.assertEqual(lookup_rate("claude-sonnet-5-2").cache_read_per_1m, 0.20)

        # 2. Label normalization polish
        self.assertEqual(format_model_label("gemini-helium-high", "Antigravity"), ("Gemini Helium", "high"))
        self.assertEqual(format_model_label("google-ai-ultra/gemini-helium", "Pi"), ("Pi · Gemini Helium", "byok"))
        self.assertEqual(format_model_label("gpt-5.6-sol", "Codex"), ("GPT-5.6-Sol", "std"))
        self.assertEqual(format_model_label("gpt-6.1-terra", "Codex"), ("GPT-6.1-Terra", "std"))

        # 3. Long-context tiered multipliers
        self.assertEqual(long_context_multipliers("gpt-6.3-astra", 272_000), (1.0, 1.0))
        self.assertEqual(long_context_multipliers("gpt-6.3-astra", 272_001), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("gpt-5.6-sol", 300_000), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("gpt-5.4", 300_000), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("gpt-5.4-mini", 300_000), (1.0, 1.0))
        self.assertEqual(long_context_multipliers("gpt-6-luna", 300_000), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("codex-auto-review", 300_000), (1.0, 1.0))
        self.assertEqual(long_context_multipliers("gemini-2.5-pro", 200_000), (1.0, 1.0))
        self.assertEqual(long_context_multipliers("gemini-2.5-pro", 200_001), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("gemini-4-neon", 500_000), (1.0, 1.0))
        self.assertEqual(long_context_multipliers("claude-opus-5-5", 500_000), (1.0, 1.0))

        # Check exact billing math for OpenAI >272K (2x input/cached, 1.5x output)
        c_lc, s_lc = compute_cost_and_savings("gpt-6.2-sol", 100_000, 200_000, 0, 10_000)
        # 2x input: 0.1M * $4 + 0.2M * $0.20 = $0.44; 1.5x output: 0.01M * $15 = $0.15 => $0.59
        self.assertAlmostEqual(c_lc, 0.59, places=6)
        # 2x cache-read discount: 0.2M * ($4.00 - $0.20) = $0.76
        self.assertAlmostEqual(s_lc, 0.76, places=6)

        # Gemini 2.5 Pro >200K ($2.50 / $0.25 / $15.00)
        c_g25, s_g25 = compute_cost_and_savings("gemini-2.5-pro", 100_000, 150_000, 0, 10_000)
        self.assertAlmostEqual(c_g25, 0.1 * 2.50 + 0.15 * 0.25 + 0.01 * 15.00, places=6)
        self.assertAlmostEqual(s_g25, 0.15 * (2.50 - 0.25), places=6)

        # 4. Gemini 3.8 Flash automatic 2027-01-01 UTC price transition
        c_2026, _ = compute_cost_and_savings("gemini-3.8-flash", 1_000_000, 0, 0, 1_000_000, call_ts=1798761599.0)
        c_2027, _ = compute_cost_and_savings("gemini-3.8-flash", 1_000_000, 0, 0, 1_000_000, call_ts=1798761600.0)
        self.assertAlmostEqual(c_2026, 0.75 + 3.75, places=6)
        self.assertAlmostEqual(c_2027, 1.50 + 7.50, places=6)
        self.assertEqual(lookup_rate("gemini-3.8-flash").input_per_1m, 0.75)

        # 5. Claude 1h cache write (2.0x) vs 5m cache write (1.25x) end-to-end parser + SQLite store
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cl_file = root / "claude" / "projects" / "ttl" / "sess-ttl.jsonl"
            cl_file.parent.mkdir(parents=True)
            cl_file.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {
                            "type": "assistant",
                            "sessionId": "sess-ttl",
                            "timestamp": _iso(now - 30),
                            "message": {
                                "id": "msg_ttl_1",
                                "role": "assistant",
                                "model": "claude-opus-5-5",
                                "content": [{"type": "text", "text": "partial"}],
                                "usage": {
                                    "input_tokens": 100_000,
                                    "cache_read_input_tokens": 1_000_000,
                                    "cache_creation_input_tokens": 300_000,
                                    "cache_creation": {
                                        "ephemeral_5m_input_tokens": 100_000,
                                        "ephemeral_1h_input_tokens": 200_000,
                                    },
                                    "output_tokens": 50_000,
                                },
                            },
                        },
                        {
                            "type": "assistant",
                            "sessionId": "sess-ttl",
                            "timestamp": _iso(now - 25),
                            "message": {
                                "id": "msg_ttl_1",
                                "role": "assistant",
                                "model": "claude-opus-5-5",
                                "content": [{"type": "text", "text": "final"}],
                                "usage": {
                                    "input_tokens": 100_000,
                                    "cache_read_input_tokens": 1_000_000,
                                    "cache_creation_input_tokens": 300_000,
                                    "cache_creation": {
                                        "ephemeral_5m_input_tokens": 100_000,
                                        "ephemeral_1h_input_tokens": 200_000,
                                    },
                                    "output_tokens": 100_000,
                                },
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            cl_res = parse_claude_file(cl_file)
            self.assertEqual(len(cl_res.calls), 1)
            self.assertEqual(cl_res.calls[0].cache_write_tokens, 300_000)
            self.assertEqual(cl_res.calls[0].cache_write_1h_tokens, 200_000)

            # Pi DeepSeek Peak, Off-Peak, and 100% cache-hit Off-Peak end-to-end
            pi_file = root / "pi" / "sessions" / "ds" / "sess-ds.jsonl"
            pi_file.parent.mkdir(parents=True)
            pi_file.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "session", "id": "sess-ds", "cwd": "/tmp"},
                        {
                            "type": "message",
                            "id": "e1",
                            "timestamp": _iso(now - 20),
                            "message": {
                                "role": "assistant",
                                "provider": "deepseek",
                                "model": "deepseek-flash",
                                "content": [{"type": "text", "text": "peak"}],
                                "usage": {
                                    "input": 100_000,
                                    "cacheRead": 1_000_000,
                                    "cacheWrite": 0,
                                    "output": 10_000,
                                    "cost": {
                                        "input": 0.030,
                                        "cacheRead": 0.006,
                                        "cacheWrite": 0.0,
                                        "output": 0.012,
                                        "total": 0.048,
                                        "totalFromProvider": True,
                                    },
                                },
                            },
                        },
                        {
                            "type": "message",
                            "id": "e2",
                            "timestamp": _iso(now - 10),
                            "message": {
                                "role": "assistant",
                                "provider": "deepseek",
                                "model": "deepseek-flash",
                                "content": [{"type": "text", "text": "off-peak"}],
                                "usage": {
                                    "input": 100_000,
                                    "cacheRead": 1_000_000,
                                    "cacheWrite": 0,
                                    "output": 10_000,
                                    "cost": {
                                        "input": 0.015,
                                        "cacheRead": 0.003,
                                        "cacheWrite": 0.0,
                                        "output": 0.006,
                                        "total": 0.024,
                                        "totalFromProvider": True,
                                    },
                                },
                            },
                        },
                        {
                            "type": "message",
                            "id": "e3",
                            "timestamp": _iso(now - 5),
                            "message": {
                                "role": "assistant",
                                "provider": "deepseek",
                                "model": "deepseek-v4-pro",
                                "content": [{"type": "text", "text": "100pct-hit-offpeak"}],
                                "usage": {
                                    "input": 0,
                                    "cacheRead": 1_000_000,
                                    "cacheWrite": 0,
                                    "output": 10_000,
                                    "cost": {
                                        "input": 0.0,
                                        "cacheRead": 0.022,
                                        "cacheWrite": 0.0,
                                        "output": 0.0198,
                                        "total": 0.0418,
                                        "totalFromProvider": True,
                                    },
                                },
                            },
                        },
                        {
                            "type": "message",
                            "id": "e4",
                            "timestamp": _iso(now - 2),
                            "message": {
                                "role": "assistant",
                                "provider": "antigravity",
                                "model": "claude-opus-5-5",
                                "content": [{"type": "text", "text": "stale-local-pi-catalog"}],
                                "usage": {
                                    "input": 100_000,
                                    "cacheRead": 1_000_000,
                                    "cacheWrite": 0,
                                    "output": 10_000,
                                    "cost": {
                                        "input": 0.50,
                                        "cacheRead": 0.50,
                                        "cacheWrite": 0.0,
                                        "output": 0.25,
                                        "total": 1.25,
                                        "totalFromProvider": False,
                                    },
                                },
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            pi_res = parse_pi_file(pi_file)
            self.assertEqual(len(pi_res.calls), 4)
            self.assertAlmostEqual(pi_res.calls[0].native_input_cost_usd or 0.0, 0.030, places=6)
            self.assertAlmostEqual(pi_res.calls[1].native_cache_read_cost_usd or 0.0, 0.003, places=6)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "empty_agy",
                codex_root=root / "empty_codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            try:
                store.sync()
                con = sqlite3.connect(str(store.db_path))
                try:
                    rows = {
                        (r[0], r[1]): (r[2], r[3])
                        for r in con.execute(
                            "SELECT platform, call_id, cost_usd, saved_usd FROM calls"
                        ).fetchall()
                    }
                finally:
                    con.close()
            finally:
                store.close()

            # Claude Opus 5.5 ($4 in / $0.20 cr / $5 5m-cw / $8 1h-cw / $20 out):
            # cost = 0.1*4 + 1.0*0.20 + 0.1*5 + 0.2*8 + 0.1*20 = 0.4 + 0.2 + 0.5 + 1.6 + 2.0 = $4.70
            # saved = 1.0*(4 - 0.2) - 0.1*(5 - 4) - 0.2*(8 - 4) = 3.80 - 0.10 - 0.80 = $2.90
            cl_c, cl_s = rows[("Claude Code", "sess-ttl:msg_ttl_1:1")]
            self.assertAlmostEqual(cl_c, 4.70, places=5)
            self.assertAlmostEqual(cl_s, 2.90, places=5)

            # Pi DeepSeek Flash Peak: cost=$0.048, saved = 1M*($0.30 - $0.006) = $0.294 (NOT $1.80!)
            p1_c, p1_s = rows[("Pi", "sess-ds:e1:1")]
            self.assertAlmostEqual(p1_c, 0.048, places=6)
            self.assertAlmostEqual(p1_s, 0.294, places=6)

            # Pi DeepSeek Flash Off-Peak (50% off): cost=$0.024, saved = 1M*($0.15 - $0.003) = $0.147
            p2_c, p2_s = rows[("Pi", "sess-ds:e2:2")]
            self.assertAlmostEqual(p2_c, 0.024, places=6)
            self.assertAlmostEqual(p2_s, 0.147, places=6)

            # Pi DeepSeek V4 Pro 100% cache hit Off-Peak: cost=$0.0418, saved = 1M*($0.66 - $0.022) = $0.638
            p3_c, p3_s = rows[("Pi", "sess-ds:e3:3")]
            self.assertAlmostEqual(p3_c, 0.0418, places=6)
            self.assertAlmostEqual(p3_s, 0.638, places=6)

            # Pi stale local estimate (totalFromProvider=False) on claude-opus-5-5 -> uses official $4/$0.20/$20!
            # cost = 0.1*4 + 1.0*0.20 + 0.01*20 = $0.80, saved = 1.0*(4 - 0.20) = $3.80
            p4_c, p4_s = rows[("Pi", "sess-ds:e4:4")]
            self.assertAlmostEqual(p4_c, 0.80, places=6)
            self.assertAlmostEqual(p4_s, 3.80, places=6)

    def test_agy_checkpoint_tokens_fork_global_dedup_codex_samples_and_tier_refinements(self) -> None:
        """Verify AGY CHECKPOINT capture, cross-session fork dedup, Codex sample dedup, and Gemini 1.8x priority."""
        from agent_confluo.cache import TelemetryStore
        from agent_confluo.parsers.codex import parse_codex_file
        from agent_confluo.pricing import (
            format_model_label,
            has_explicit_rate,
            lookup_rate,
            service_tier_multiplier,
        )

        # 1. Pricing & service_tier refinements from T3 cross-audit
        self.assertEqual(lookup_rate("gemini-4-helium").input_per_1m, 1.50)
        self.assertEqual(format_model_label("gemini-4-helium", "Antigravity"), ("Gemini Helium", "std"))
        self.assertEqual(lookup_rate("gpt-6-astra").input_per_1m, 10.00)
        self.assertEqual(lookup_rate("gpt-6.3-astra").input_per_1m, 8.00)
        self.assertEqual(lookup_rate("o3-pro").input_per_1m, 20.00)
        self.assertEqual(service_tier_multiplier("priority", "gemini-4-neon"), 1.8)
        self.assertEqual(service_tier_multiplier("priority", "gpt-6.3-astra"), 2.0)
        self.assertTrue(has_explicit_rate("deepseek/deepseek-v4-pro"))
        self.assertFalse(has_explicit_rate("custom/unmapped-local-llm-xyz"))

        def _varint(v: int) -> bytes:
            out = bytearray()
            while True:
                b = v & 0x7F
                v >>= 7
                if v:
                    out.append(b | 0x80)
                else:
                    out.append(b)
                    break
            return bytes(out)

        def _fv(fn: int, v: int) -> bytes:
            return _varint((fn << 3) | 0) + _varint(v)

        def _fb(fn: int, b: bytes) -> bytes:
            return _varint((fn << 3) | 2) + _varint(len(b)) + b

        def _mk_step_meta(
            t1_s: int,
            t8_s: int,
            enum_id: int,
            unc: int,
            cr: int,
            out_t: int,
            thk: int,
            rid: str,
            orig_cid: str,
        ) -> bytes:
            usage = (
                _fv(1, enum_id)
                + _fv(2, unc)
                + _fv(3, out_t)
                + _fv(5, cr)
                + _fv(9, thk)
                + _fv(10, max(0, out_t - thk))
                + _fb(11, rid.encode())
            )
            f1 = _fb(1, _fv(1, t1_s))
            f8 = _fb(8, _fv(1, t8_s))
            f20 = _fb(20, _fb(4, orig_cid.encode()))
            return f1 + f8 + _fb(9, usage) + f20

        now = int(time.time())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent_cid = "11111111-aaaa-4bbb-8ccc-000000000001"
            fork_cid = "00000000-aaaa-4bbb-8ccc-000000000002"  # sorts BEFORE parent to test displacement!

            # Parent conversation: 1 PLANNER_RESPONSE + 1 CHECKPOINT (with tokens) + 1 post-CHECKPOINT PLANNER_RESPONSE
            for cid, is_fork in ((parent_cid, False), (fork_cid, True)):
                tr = root / "agy" / "brain" / cid / ".system_generated" / "logs" / "transcript.jsonl"
                tr.parent.mkdir(parents=True)
                lines = [
                    {
                        "step_index": 1,
                        "type": "PLANNER_RESPONSE",
                        "created_at": _iso(now - 200),
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 5000,
                        "cache_read_tokens": 100_000,
                        "output_tokens": 1000,
                    },
                    {
                        "step_index": 2,
                        "type": "CHECKPOINT",
                        "created_at": _iso(now - 150),
                        "input_tokens": 8000,
                        "cache_read_tokens": 500_000,
                        "output_tokens": 12_000,
                    },
                    {
                        "step_index": 3,
                        "type": "PLANNER_RESPONSE",
                        "created_at": _iso(now - 100),
                        "model": "gemini-4-neon-xhigh",
                        "input_tokens": 20_000,
                        "cache_read_tokens": 0,
                        "output_tokens": 500,
                    },
                ]
                if is_fork:
                    lines.append(
                        {
                            "step_index": 4,
                            "type": "PLANNER_RESPONSE",
                            "created_at": _iso(now - 50),
                            "model": "gemini-4-neon-xhigh",
                            "input_tokens": 2000,
                            "cache_read_tokens": 22_000,
                            "output_tokens": 400,
                        }
                    )
                tr.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")

                dbp = root / "agy" / "conversations" / f"{cid}.db"
                dbp.parent.mkdir(parents=True, exist_ok=True)
                dcon = sqlite3.connect(str(dbp))
                dcon.execute("CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB)")
                dcon.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")
                # Shared pre-fork steps always carry origin_cid = parent_cid and identical response_ids!
                dcon.execute(
                    "INSERT INTO steps VALUES (1, 15, ?, NULL)",
                    (_mk_step_meta(now - 200, now - 195, 1535, 5000, 100_000, 1000, 300, "resp_shared_1", parent_cid),),
                )
                dcon.execute(
                    "INSERT INTO steps VALUES (2, 23, ?, NULL)",
                    (_mk_step_meta(now - 150, now - 120, 1528, 8000, 500_000, 12_000, 4000, "resp_shared_cp", parent_cid),),
                )
                dcon.execute(
                    "INSERT INTO steps VALUES (3, 15, ?, NULL)",
                    (_mk_step_meta(now - 100, now - 96, 1535, 20_000, 0, 500, 100, "resp_shared_3", parent_cid),),
                )
                if is_fork:
                    dcon.execute(
                        "INSERT INTO steps VALUES (4, 15, ?, NULL)",
                        (_mk_step_meta(now - 50, now - 47, 1535, 2000, 22_000, 400, 80, "resp_fork_own_4", fork_cid),),
                    )
                dcon.commit()
                dcon.close()

            # Codex primary rollout + auxiliary codex-samples file (1 overlapping resp_id + 1 unique sample resp_id)
            cdx_sid = "01a2a9ba-e5a3-7b33-a33e-3fc5fa5c7f36"
            rollout_p = root / "codex" / "sessions" / "2026" / "12" / f"rollout-{cdx_sid}.jsonl"
            rollout_p.parent.mkdir(parents=True)
            rollout_p.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "session_meta", "timestamp": _iso(now - 40), "payload": {"id": cdx_sid, "cwd": "/repo/demo"}},
                        {"type": "turn_context", "timestamp": _iso(now - 39), "payload": {"model": "gpt-6.3-astra"}},
                        {
                            "type": "token_usage_record",
                            "timestamp": _iso(now - 35),
                            "payload": {
                                "response_id": "resp_cdx_main_1",
                                "usage": {"input_tokens": 50_000, "cached_input_tokens": 40_000, "output_tokens": 500},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            sample_p = root / "codex" / "sessions" / "codex-samples" / "636f646578" / f"{cdx_sid}.jsonl"
            sample_p.parent.mkdir(parents=True)
            sample_p.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "session_meta", "payload": {"id": cdx_sid}},
                        {"type": "turn_context", "payload": {"model": "gpt-6.3-astra"}},
                        {
                            "type": "token_usage_record",
                            "timestamp": _iso(now - 35),
                            "payload": {
                                "response_id": "resp_cdx_main_1",
                                "usage": {"input_tokens": 50_000, "cached_input_tokens": 40_000, "output_tokens": 500},
                            },
                        },
                        {
                            "type": "token_usage_record",
                            "timestamp": _iso(now - 28),
                            "payload": {
                                "response_id": "resp_cdx_sample_only",
                                "usage": {"input_tokens": 52_000, "cached_input_tokens": 50_000, "output_tokens": 60},
                            },
                        },
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            res_samp = parse_codex_file(sample_p)
            self.assertIsNone(res_samp.session)
            self.assertEqual(len(res_samp.calls), 2)
            self.assertEqual(res_samp.calls[0].dedup_rank, 1)

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "agy",
                codex_root=root / "codex",
                claude_root=root / "empty_cl",
                pi_root=root / "empty_pi",
                t3_db_paths=[],
            )
            try:
                store.sync()
                con = sqlite3.connect(str(store.db_path))
                try:
                    ag_rows = con.execute(
                        "SELECT session_id, cmd, model_raw, uncached_input, cache_read, output_tokens, reasoning_tokens, duration_sec, is_compaction, dedup_key "
                        "FROM calls WHERE platform = 'Antigravity' ORDER BY ts ASC"
                    ).fetchall()
                    cdx_rows = con.execute(
                        "SELECT session_id, cmd, output_tokens, dedup_key, dedup_rank "
                        "FROM calls WHERE platform = 'Codex' ORDER BY ts ASC"
                    ).fetchall()
                    cdx_sess = con.execute(
                        "SELECT cwd FROM sessions WHERE platform = 'Codex' AND session_id = ?",
                        (cdx_sid,),
                    ).fetchone()
                finally:
                    con.close()
            finally:
                store.close()

            # Antigravity: 3 shared calls belong strictly to parent_cid (ZERO fork double-count!) + 1 own call in fork_cid = 4 total!
            self.assertEqual(len(ag_rows), 4)
            self.assertEqual([r[0] for r in ag_rows], [parent_cid, parent_cid, parent_cid, fork_cid])
            # Row 1 is CHECKPOINT: enriched with enum 1528 -> gemini-4-hydrogen-xhigh, thinking=4000, duration=30.0s!
            cp_r = ag_rows[1]
            self.assertEqual(cp_r[1], "checkpoint")
            self.assertEqual(cp_r[2], "gemini-4-hydrogen-xhigh")
            self.assertEqual((cp_r[3], cp_r[4], cp_r[5], cp_r[6]), (8000, 500_000, 12_000, 4000))
            self.assertAlmostEqual(cp_r[7], 30.0, places=2)
            self.assertEqual(cp_r[8], 0)
            # Row 2 is post-CHECKPOINT cold-cache PLANNER_RESPONSE -> MUST retain is_compaction=1!
            self.assertEqual(ag_rows[2][8], 1)

            # Codex: overlapping resp_cdx_main_1 kept once (rank=0 from rollout), unique sample call added (rank=1)!
            self.assertEqual(len(cdx_rows), 2)
            self.assertEqual(cdx_rows[0][3], "cdx:resp_cdx_main_1")
            self.assertEqual(cdx_rows[0][4], 0)
            self.assertEqual(cdx_rows[1][1], "prompt_suggestion")
            self.assertEqual(cdx_rows[1][3], "cdx:resp_cdx_sample_only")
            self.assertEqual(cdx_rows[1][4], 1)
            self.assertEqual(cdx_sess[0], "/repo/demo")


if __name__ == "__main__":
    unittest.main()
