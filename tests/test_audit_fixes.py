"""Regression tests for the 10 Stitch Loop audit fixes (correctness, pricing, security, & warm cloud sync perf)."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from agent_confluo import cloud_sync
from agent_confluo.aggregator import build_live_snapshot
from agent_confluo.cache import TelemetryStore
from agent_confluo.cloud_sync import (
    _TURN_VOLATILE_HASH_KEYS,
    _VOLATILE_HASH_KEYS,
    _clear_cloud_caches,
    _semantic_hash,
    build_cloud_entries,
    build_cloud_packs,
)
from agent_confluo.parsers.codex import parse_codex_file
from agent_confluo.parsers.common import open_third_party_sqlite_ro_with_state
from agent_confluo.parsers.pi_agent import parse_pi_file
from agent_confluo.parsers import skydive as _sky
from agent_confluo.parsers.t3_code import _T3_MAP_CACHE, load_t3_session_state
from agent_confluo.pricing import (
    compute_cost_and_savings,
    has_explicit_rate,
    has_specific_model_rate,
    long_context_multipliers,
    lookup_rate,
    normalize_model_id,
    service_tier_multiplier,
)
from agent_confluo.server import ConfluoContext


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


class TestStitchAuditFixes(unittest.TestCase):
    def setUp(self) -> None:
        _T3_MAP_CACHE.clear()
        _clear_cloud_caches()

    def tearDown(self) -> None:
        _T3_MAP_CACHE.clear()
        _clear_cloud_caches()

    # ------------------------------------------------------------------
    # Fix #1: Codex service_tier reset (null / "" / default / standard)
    #         vs omitted field preservation, including incremental resume
    # ------------------------------------------------------------------
    def test_01_codex_service_tier_reset_and_tail_resume_parity(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            sid = "55555555-0000-0000-0000-000000000001"
            fp = cdx_dir / f"rollout-tier-{sid}.jsonl"

            usage = {"input_tokens": 100_000, "cached_input_tokens": 0, "output_tokens": 10_000, "reasoning_output_tokens": 0}
            part1 = [
                {"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": sid}},
                # Turn 1: explicit priority -> 2.0x
                {"timestamp": _iso(now - 299), "type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "high", "service_tier": "priority"}},
                {"timestamp": _iso(now - 295), "type": "token_usage_record", "payload": {"response_id": "t1", "usage": usage}},
                # Turn 2: turn_context OMITS service_tier -> MUST retain priority (2.0x)
                {"timestamp": _iso(now - 280), "type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "high"}},
                {"timestamp": _iso(now - 275), "type": "token_usage_record", "payload": {"response_id": "t2", "usage": usage}},
                # Turn 3: turn_context explicitly sets service_tier: null -> MUST reset to 1.0x
                {"timestamp": _iso(now - 260), "type": "turn_context", "payload": {"model": "gpt-6.2-sol", "effort": "high", "service_tier": None}},
                {"timestamp": _iso(now - 255), "type": "token_usage_record", "payload": {"response_id": "t3", "usage": usage}},
                # Turn 4: thread_settings_applied sets fast -> 2.0x
                {"timestamp": _iso(now - 240), "type": "event_msg", "payload": {"type": "thread_settings_applied", "thread_settings": {"service_tier": "fast"}}},
                {"timestamp": _iso(now - 235), "type": "token_usage_record", "payload": {"response_id": "t4", "usage": usage}},
            ]
            fp.write_text("\n".join(json.dumps(x) for x in part1) + "\n", encoding="utf-8")

            store = TelemetryStore(
                cache_dir=root / "cache_inc",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "no_cl",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()

            # Append Turns 5-7 resetting via "standard", re-enabling "priority", then resetting via "default" & ""
            part2 = [
                {"timestamp": _iso(now - 220), "type": "event_msg", "payload": {"type": "thread_settings_applied", "thread_settings": {"service_tier": "standard"}}},
                {"timestamp": _iso(now - 215), "type": "token_usage_record", "payload": {"response_id": "t5", "usage": usage}},
                {"timestamp": _iso(now - 200), "type": "turn_context", "payload": {"service_tier": "priority"}},
                {"timestamp": _iso(now - 195), "type": "turn_context", "payload": {"service_tier": "default"}},
                {"timestamp": _iso(now - 190), "type": "token_usage_record", "payload": {"response_id": "t6", "usage": usage}},
                {"timestamp": _iso(now - 180), "type": "turn_context", "payload": {"service_tier": "priority"}},
                {"timestamp": _iso(now - 175), "type": "turn_context", "payload": {"service_tier": ""}},
                {"timestamp": _iso(now - 170), "type": "token_usage_record", "payload": {"response_id": "t7", "usage": usage}},
            ]
            with fp.open("a", encoding="utf-8") as fh:
                fh.write("\n".join(json.dumps(x) for x in part2) + "\n")
            st = fp.stat()
            os.utime(fp, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
            store.sync()

            # Verify exact billing multipliers on incremental sync AND full byte-0 parse parity
            # gpt-6.2-sol standard: 0.1M*$2 + 0.01M*$10 = $0.30; priority/fast 2x = $0.60
            con = store._connect(readonly=True)
            try:
                rows = con.execute(
                    "SELECT call_id, model_sub, cost_usd FROM calls WHERE session_id = ? ORDER BY turn_index ASC",
                    (sid,),
                ).fetchall()
            finally:
                con.close()
            self.assertEqual(len(rows), 7)
            expected_costs = [0.60, 0.60, 0.30, 0.60, 0.30, 0.30, 0.30]
            expected_fast = [True, True, False, True, False, False, False]
            for idx, (cid, msub, cost_v) in enumerate(rows):
                self.assertAlmostEqual(float(cost_v), expected_costs[idx], places=5, msg=f"turn {idx+1} ({cid})")
                self.assertEqual("fast" in str(msub).lower(), expected_fast[idx], msg=f"turn {idx+1} badge={msub}")

            # Cold byte-0 parse parity
            cold_res = parse_codex_file(fp)
            self.assertEqual([c.service_tier for c in cold_res.calls], ["priority", "priority", "", "fast", "", "", ""])

    # ------------------------------------------------------------------
    # Fix #2: Pi preserves non-zero native cost on broad family fallbacks
    # ------------------------------------------------------------------
    def test_02_pi_generic_family_fallback_preserves_nonzero_native_cost(self) -> None:
        # Generic family rules vs specific model rules
        for generic_m in ("gemini-1.5-flash-8b", "claude-future-99", "deepseek-coder-v2", "qwen-2.5-7b-instruct", "claude-opus-future"):
            self.assertTrue(has_explicit_rate(generic_m), f"expected explicit fallback for {generic_m}")
            self.assertFalse(has_specific_model_rate(generic_m), f"{generic_m} must NOT be a specific model rule")
        for specific_m in ("claude-opus-5-5", "deepseek-v4-pro", "gemini-2.5-flash", "gpt-6.2-sol", "qwen3.5-plus"):
            self.assertTrue(has_specific_model_rate(specific_m), f"{specific_m} must be a specific model rule")

        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            pi_file = Path(td) / "pi-family-cost.jsonl"
            lines = [
                {"type": "session", "id": "pi-fam-1", "cwd": "/tmp/p"},
                # 1. Unlisted Gemini model with totalFromProvider=False and non-zero cost -> MUST preserve native 0.005
                {
                    "type": "message",
                    "id": "e_fam_1",
                    "timestamp": _iso(now - 60),
                    "message": {
                        "role": "assistant",
                        "provider": "google",
                        "model": "gemini-1.5-flash-8b",
                        "usage": {"input": 100_000, "cacheRead": 0, "output": 10_000, "cost": {"total": 0.005, "totalFromProvider": False}},
                    },
                },
                # 2. Unlisted Qwen model with totalFromProvider=False and total == 0.0 -> falls back to Confluo rate
                {
                    "type": "message",
                    "id": "e_fam_2",
                    "timestamp": _iso(now - 40),
                    "message": {
                        "role": "assistant",
                        "provider": "alibaba",
                        "model": "qwen-2.5-7b-instruct",
                        "usage": {"input": 100_000, "cacheRead": 0, "output": 10_000, "cost": {"total": 0.0, "totalFromProvider": False}},
                    },
                },
                # 3. Specific audited model (claude-opus-5-5) with stale totalFromProvider=False -> overrides with 2026 rate
                {
                    "type": "message",
                    "id": "e_fam_3",
                    "timestamp": _iso(now - 20),
                    "message": {
                        "role": "assistant",
                        "provider": "anthropic",
                        "model": "claude-opus-5-5",
                        "usage": {"input": 100_000, "cacheRead": 0, "output": 10_000, "cost": {"total": 0.99, "totalFromProvider": False}},
                    },
                },
            ]
            pi_file.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")
            res = parse_pi_file(pi_file)
            self.assertEqual(len(res.calls), 3)
            self.assertAlmostEqual(res.calls[0].native_cost_usd or 0.0, 0.005, places=6)
            self.assertIsNone(res.calls[1].native_cost_usd)
            self.assertIsNone(res.calls[2].native_cost_usd)

    # ------------------------------------------------------------------
    # Fix #3: Claude Code & Pi fork cross-session dedup without false hits
    # ------------------------------------------------------------------
    def test_03_claude_and_pi_fork_cross_session_dedup_and_no_false_collisions(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cl_proj = root / "claude" / "projects" / "fork-test"
            cl_proj.mkdir(parents=True)
            pi_proj = root / "pi" / "sessions" / "fork-test"
            pi_proj.mkdir(parents=True)

            # --- Claude Code fork: index fork FIRST, parent SECOND ---
            cl_t1, cl_t2, cl_t3 = now - 300, now - 250, now - 150
            cl_parent_turns = [
                {"type": "assistant", "sessionId": "cl-parent-uuid", "requestId": "req_01ABCDEF123456", "timestamp": _iso(cl_t1), "message": {"id": "msg_01ParentTurn0001", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 1000, "cache_read_input_tokens": 5000, "output_tokens": 200}, "content": [{"type": "text", "text": "p1"}]}},
                {"type": "assistant", "sessionId": "cl-parent-uuid", "requestId": "req_01ABCDEF123457", "timestamp": _iso(cl_t2), "message": {"id": "msg_01ParentTurn0002", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 800, "cache_read_input_tokens": 6000, "output_tokens": 300}, "content": [{"type": "text", "text": "p2"}]}},
            ]
            cl_fork_turns = [
                # Inherited copies keeping original message.id & requestId (with parent sessionId or forkedFrom)
                {**cl_parent_turns[0], "forkedFrom": "cl-parent-uuid"},
                {**cl_parent_turns[1], "forkedFrom": "cl-parent-uuid"},
                # Brand new post-fork turn
                {"type": "assistant", "sessionId": "cl-fork-uuid", "requestId": "req_01FORKNEW99999", "timestamp": _iso(cl_t3), "message": {"id": "msg_01ForkNewTurn003", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 900, "cache_read_input_tokens": 7000, "output_tokens": 400}, "content": [{"type": "text", "text": "f3"}]}},
            ]
            # Name fork alphabetically before parent so fork is scanned first!
            (cl_proj / "00-cl-fork-uuid.jsonl").write_text("\n".join(json.dumps(x) for x in cl_fork_turns) + "\n", encoding="utf-8")
            (cl_proj / "99-cl-parent-uuid.jsonl").write_text("\n".join(json.dumps(x) for x in cl_parent_turns) + "\n", encoding="utf-8")
            # Independent Claude session using short synthetic "m1" at distinct timestamp must NOT collide
            (cl_proj / "50-cl-indep-a.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": "cl-indep-a", "timestamp": _iso(now - 100), "message": {"id": "m1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 100, "output_tokens": 50}}}) + "\n",
                encoding="utf-8",
            )
            (cl_proj / "51-cl-indep-b.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": "cl-indep-b", "timestamp": _iso(now - 90), "message": {"id": "m1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 100, "output_tokens": 50}}}) + "\n",
                encoding="utf-8",
            )

            # --- Pi 3-level fork chain: parent -> fork -> grandchild (indexed in reverse order!) ---
            pi_t0 = now - 600
            pi_turn1 = {"type": "message", "id": "a1b2c3d4", "timestamp": _iso(pi_t0 + 10), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "responseId": "resp_pi_unique_0001", "usage": {"input": 500, "cacheRead": 2000, "output": 100, "cost": {"total": 0.01}}}}
            pi_turn2 = {"type": "message", "id": "e5f6a7b8", "timestamp": _iso(pi_t0 + 20), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 600, "cacheRead": 2500, "output": 150, "cost": {"total": 0.015}}}}
            pi_turn3 = {"type": "message", "id": "c9d0e1f2", "timestamp": _iso(pi_t0 + 120), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 700, "cacheRead": 3000, "output": 200, "cost": {"total": 0.02}}}}
            pi_turn4 = {"type": "message", "id": "11223344", "timestamp": _iso(pi_t0 + 220), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 800, "cacheRead": 3500, "output": 250, "cost": {"total": 0.025}}}}

            (pi_proj / "00-grandchild.jsonl").write_text(
                "\n".join(json.dumps(x) for x in [
                    {"type": "session", "version": 3, "id": "pi-grandchild", "timestamp": _iso(pi_t0 + 200), "cwd": "/tmp/wt2", "parentSession": "pi-fork"},
                    pi_turn1, pi_turn2, pi_turn3, pi_turn4,
                ]) + "\n",
                encoding="utf-8",
            )
            (pi_proj / "50-fork.jsonl").write_text(
                "\n".join(json.dumps(x) for x in [
                    {"type": "session", "version": 3, "id": "pi-fork", "timestamp": _iso(pi_t0 + 100), "cwd": "/tmp/wt1", "parentSession": "/tmp/pi/99-parent.jsonl"},
                    pi_turn1, pi_turn2, pi_turn3,
                ]) + "\n",
                encoding="utf-8",
            )
            (pi_proj / "99-parent.jsonl").write_text(
                "\n".join(json.dumps(x) for x in [
                    {"type": "session", "version": 3, "id": "pi-parent", "timestamp": _iso(pi_t0), "cwd": "/tmp/repo"},
                    pi_turn1, pi_turn2,
                ]) + "\n",
                encoding="utf-8",
            )

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[],
            )
            store.sync()

            con = store._connect(readonly=True)
            try:
                cl_counts = dict(con.execute("SELECT session_id, COUNT(*) FROM calls WHERE platform = 'Claude Code' GROUP BY session_id").fetchall())
                pi_counts = dict(con.execute("SELECT session_id, COUNT(*) FROM calls WHERE platform = 'Pi' GROUP BY session_id").fetchall())
            finally:
                con.close()

            # Claude: parent owns 2, fork owns ONLY 1 new turn (total 3, zero double count!), independent a & b keep 1 each
            self.assertEqual(cl_counts.get("cl-parent-uuid"), 2)
            self.assertEqual(cl_counts.get("cl-fork-uuid"), 1)
            self.assertEqual(cl_counts.get("cl-indep-a"), 1)
            self.assertEqual(cl_counts.get("cl-indep-b"), 1)

            # Pi: parent owns 2, fork owns 1, grandchild owns 1 (total 4, NOT 9!)
            self.assertEqual(pi_counts.get("pi-parent"), 2)
            self.assertEqual(pi_counts.get("pi-fork"), 1)
            self.assertEqual(pi_counts.get("pi-grandchild"), 1)

            # Regression: Claude fork with ALL sessionIds rewritten to fork UUID and inherited turns
            # carrying ONLY `forkedFrom` (NO `forkedAt`) must STILL assign dedup_rank=1 to inherited turns
            # and dedup_rank=0 to post-fork turns!
            from agent_confluo.parsers.claude_code import parse_claude_file

            rw_dir = root / "claude_rw" / "projects" / "rw"
            rw_dir.mkdir(parents=True)
            rw_parent = rw_dir / "99-rw-parent.jsonl"
            rw_fork = rw_dir / "00-rw-fork.jsonl"
            rw_p_lines = [
                {"type": "assistant", "sessionId": "rw-parent", "requestId": "req_01RW_PARENT_001", "timestamp": _iso(now - 400), "message": {"id": "msg_01RWParentTurn01", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 500, "cache_read_input_tokens": 2000, "output_tokens": 100}, "content": [{"type": "text", "text": "a"}]}},
                {"type": "assistant", "sessionId": "rw-parent", "requestId": "req_01RW_PARENT_002", "timestamp": _iso(now - 350), "message": {"id": "msg_01RWParentTurn02", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 600, "cache_read_input_tokens": 2500, "output_tokens": 120}, "content": [{"type": "text", "text": "b"}]}},
            ]
            rw_f_lines = [
                # All sessionIds rewritten to "rw-fork"; inherited lines carry forkedFrom (NO forkedAt!)
                {**rw_p_lines[0], "sessionId": "rw-fork", "forkedFrom": "rw-parent"},
                {**rw_p_lines[1], "sessionId": "rw-fork", "forkedFrom": "rw-parent"},
                # Post-fork new turn (no forkedFrom)
                {"type": "assistant", "sessionId": "rw-fork", "requestId": "req_01RW_FORK_0003", "timestamp": _iso(now - 300), "message": {"id": "msg_01RWForkTurn0003", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 700, "cache_read_input_tokens": 3000, "output_tokens": 150}, "content": [{"type": "text", "text": "c"}]}},
            ]
            rw_parent.write_text("\n".join(json.dumps(x) for x in rw_p_lines) + "\n", encoding="utf-8")
            rw_fork.write_text("\n".join(json.dumps(x) for x in rw_f_lines) + "\n", encoding="utf-8")

            parsed_rw_fork = parse_claude_file(rw_fork)
            self.assertEqual([c.dedup_rank for c in parsed_rw_fork.calls], [1, 1, 0])

            rw_store = TelemetryStore(
                cache_dir=root / "cache_rw",
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=root / "claude_rw",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            rw_store.sync()
            rcon = rw_store._connect(readonly=True)
            try:
                rw_counts = dict(rcon.execute("SELECT session_id, COUNT(*) FROM calls GROUP BY session_id").fetchall())
            finally:
                rcon.close()
            self.assertEqual(rw_counts, {"rw-parent": 2, "rw-fork": 1})

    # ------------------------------------------------------------------
    # Fix #4: Tier 3 skipped oversized WAL & active -journal must NOT be
    #         reported as authoritative (is_degraded=False)
    # ------------------------------------------------------------------
    def test_04_sqlite_tier3_oversized_wal_and_active_journal_degraded_or_refused(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Case A: Main DB <= max_bytes, but -wal > max_bytes (no -shm) -> Tier 3 skips WAL and MUST yield is_degraded=True!
            db_a = root / "statev2.sqlite"
            con_w = sqlite3.connect(str(db_a))
            con_w.execute("PRAGMA journal_mode=WAL")
            con_w.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, title TEXT, payload_json TEXT)")
            con_w.execute("INSERT INTO orchestration_v2_projection_threads VALUES ('t-old', 'Old', '{}')")
            con_w.commit()
            con_w.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            # Write enough rows to make -wal larger than main DB!
            for i in range(40):
                con_w.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?)", (f"t-wal-{i}", "W" * 1000, "{}"))
            con_w.commit()
            wal_a = db_a.with_name(f"{db_a.name}-wal")
            snap_dir = root / "snap_wal"
            snap_dir.mkdir()
            snap_db = snap_dir / "statev2.sqlite"
            snap_wal = snap_dir / "statev2.sqlite-wal"
            shutil.copyfile(db_a, snap_db)
            shutil.copyfile(wal_a, snap_wal)
            con_w.close()

            db_sz = snap_db.stat().st_size
            wal_sz = snap_wal.stat().st_size
            self.assertGreater(wal_sz, db_sz)
            limit = db_sz + 1024  # Main DB fits Tier 3, WAL exceeds max_bytes!
            self.assertLess(limit, wal_sz)

            with open_third_party_sqlite_ro_with_state(snap_db, max_bytes=limit) as (con_ro, is_degraded):
                self.assertIsNotNone(con_ro)
                self.assertTrue(is_degraded, "Tier 3 skipping oversized WAL MUST set is_degraded=True")

            # Verify load_t3_session_state marks authoritative=False under the same oversized-WAL condition
            with mock.patch("agent_confluo.parsers.t3_code.open_third_party_sqlite_ro_with_state") as m_open:
                m_open.side_effect = lambda p, **kw: open_third_party_sqlite_ro_with_state(p, max_bytes=limit)
                t3_st = load_t3_session_state([snap_db])
                self.assertTrue(t3_st.db_present)
                self.assertTrue(t3_st.opened_ok)
                self.assertFalse(t3_st.authoritative)

            # Case B: Active non-empty rollback -journal on a small DB -> Tier 3 MUST NOT yield (con, False)
            j_dir = root / "snap_journal"
            j_dir.mkdir()
            j_db = j_dir / "rollback.sqlite"
            shutil.copyfile(snap_db, j_db)
            j_db.with_name(f"{j_db.name}-journal").write_bytes(b"\xd9\xd5\x05\xf9" + b"\x00" * 512)
            with open_third_party_sqlite_ro_with_state(j_db, max_bytes=10 * 1024 * 1024) as (con_j, deg_j):
                self.assertFalse(con_j is not None and not deg_j, "Active -journal must never return authoritative snapshot")

            # Case C: Mid-copy race where oversized -wal appears AFTER initial has_wal=False check
            race_dir = root / "snap_race"
            race_dir.mkdir()
            race_db = race_dir / "statev2.sqlite"
            shutil.copyfile(snap_db, race_db)
            race_wal = race_db.with_name(f"{race_db.name}-wal")
            self.assertFalse(race_wal.exists())
            orig_copyfile = shutil.copyfile

            def _racy_copyfile(src, dst, *a, **kw):
                out = orig_copyfile(src, dst, *a, **kw)
                if Path(src) == race_db and not race_wal.exists():
                    # Simulate writer creating an oversized -wal mid-copy!
                    orig_copyfile(snap_wal, race_wal)
                return out

            with mock.patch("agent_confluo.parsers.common.shutil.copyfile", side_effect=_racy_copyfile):
                with open_third_party_sqlite_ro_with_state(race_db, max_bytes=limit) as (con_r, deg_r):
                    self.assertIsNotNone(con_r)
                    self.assertTrue(deg_r, "Mid-copy oversized -wal must mark Tier 3 snapshot degraded")

    # ------------------------------------------------------------------
    # Fix #5: Skydive uses open_third_party_sqlite_ro (zero sidecars,
    #         special URI chars, symlink safe, zero bare sqlite3.connect)
    # ------------------------------------------------------------------
    def test_05_skydive_isolated_ro_sqlite_zero_sidecars_and_special_chars(self) -> None:
        skydive_src = (Path(__file__).resolve().parent.parent / "agent_confluo" / "parsers" / "skydive.py").read_text(encoding="utf-8")
        self.assertNotIn("sqlite3.connect(", skydive_src, "skydive.py must not call bare sqlite3.connect directly")

        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            # Include special URI chars (Windows NTFS forbids '?') to verify RFC-3986 URI safety
            sky_dir_name = "sky#1%20test" if os.name == "nt" else "sky#1?v=2%20test"
            sky_root = Path(td) / sky_dir_name
            task_dir = sky_root / "Tasks" / "thread-1"
            act_dir = sky_root / "LocalInputStatistics"
            task_dir.mkdir(parents=True)
            act_dir.mkdir(parents=True)

            p_db = task_dir / "primary.sqlite3"
            con = sqlite3.connect(str(p_db))
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("CREATE TABLE tasks (id INTEGER PRIMARY KEY, record BLOB)")
            con.execute("CREATE TABLE history_items (created REAL, kind TEXT, record BLOB)")
            con.execute("INSERT INTO tasks VALUES (1, ?)", (json.dumps({"title": "Special Path Task", "created": now - 120, "activated": now - 120, "deactivated": now - 60}).encode(),))
            con.execute("INSERT INTO history_items VALUES (?, 'command', ?)", (now - 110, json.dumps({"task_ids": [1]}).encode()))
            con.execute("INSERT INTO history_items VALUES (?, 'command_result', ?)", (now - 105, json.dumps({"task_ids": [1]}).encode()))
            con.commit()
            con.close()

            a_db = act_dir / "activity.sqlite3"
            acon = sqlite3.connect(str(a_db))
            acon.execute("PRAGMA journal_mode=WAL")
            acon.execute("CREATE TABLE activity (local_hour TEXT, metric TEXT, total REAL)")
            hr_key = datetime.fromtimestamp(now - 110).strftime("%Y-%m-%dT%H")
            acon.execute("INSERT INTO activity VALUES (?, 'clicks', 42.0)", (hr_key,))
            acon.commit()
            acon.close()

            # Remove any -wal/-shm sidecars and verify reading creates ZERO new sidecars
            for db_p in (p_db, a_db):
                for sfx in ("-wal", "-shm"):
                    sc = db_p.with_name(db_p.name + sfx)
                    if sc.exists():
                        sc.unlink()
            before_task_files = sorted(p.name for p in task_dir.iterdir())
            before_act_files = sorted(p.name for p in act_dir.iterdir())

            summary = _sky.summarize_skydive_for_window(now - 3600, now + 60, root=sky_root, now_ts=now)
            self.assertIsNotNone(summary)
            assert summary is not None
            self.assertEqual(summary["commands"], 1)
            self.assertEqual(summary["inputStats"]["clicks"], 42)
            self.assertEqual(sorted(p.name for p in task_dir.iterdir()), before_task_files)
            self.assertEqual(sorted(p.name for p in act_dir.iterdir()), before_act_files)

    # ------------------------------------------------------------------
    # Fix #6 & #7: Claude Opus 4 / dotted Claude 3 rates, provider prefix
    #              normalization, and o3 strict boundary matching
    # ------------------------------------------------------------------
    def test_06_07_claude_historical_rates_provider_prefixes_and_o3_boundary(self) -> None:
        # Fix #6: Claude Opus 4.0 ($15/$75) vs Opus 4.5/4.6 ($5/$25) + dotted Claude 3 rules
        for m15 in ("claude-opus-4", "claude-opus-4-20250514", "claude-opus-4-0", "claude-opus-4.0", "claude-opus-4-1", "claude-opus-4.1", "claude-3-opus", "claude-3-0-opus", "claude-3.0-opus"):
            r = lookup_rate(m15)
            self.assertEqual((r.input_per_1m, r.output_per_1m), (15.00, 75.00), f"bad rate for {m15}: {r}")
        for m5 in ("claude-opus-4-5", "claude-opus-4.5", "claude-opus-4-6", "claude-opus-4.6"):
            r = lookup_rate(m5)
            self.assertEqual((r.input_per_1m, r.output_per_1m), (5.00, 25.00), f"bad rate for {m5}: {r}")
        for m_h35 in ("claude-3-5-haiku", "claude-3.5-haiku", "claude-3.5-haiku-20241022"):
            r = lookup_rate(m_h35)
            self.assertEqual((r.input_per_1m, r.output_per_1m), (0.80, 4.00), f"bad rate for {m_h35}: {r}")
        for m_h30 in ("claude-3-haiku", "claude-3-0-haiku", "claude-3.0-haiku", "claude-3-haiku-20240307"):
            r = lookup_rate(m_h30)
            self.assertEqual((r.input_per_1m, r.cache_read_per_1m, r.output_per_1m), (0.25, 0.03, 1.25), f"bad rate for {m_h30}: {r}")
        for m_s3 in ("claude-3.5-sonnet", "claude-3.7-sonnet", "claude-3.0-sonnet"):
            r = lookup_rate(m_s3)
            self.assertEqual((r.input_per_1m, r.output_per_1m), (3.00, 15.00), f"bad rate for {m_s3}: {r}")

        # Fix #7: Provider prefix normalization (/, :, Bedrock/Vertex dotted prefixes) WITHOUT eating colon tag suffixes!
        self.assertEqual(normalize_model_id("google:gemini-2.5-pro"), "gemini-2.5-pro")
        self.assertEqual(normalize_model_id("vertex_ai:google:gemini-2.5-pro"), "gemini-2.5-pro")
        self.assertEqual(normalize_model_id("openai:gpt-6.2-sol"), "gpt-6.2-sol")
        self.assertEqual(normalize_model_id("us.anthropic.claude-opus-4-6-v1:0"), "claude-opus-4-6-v1:0")
        self.assertEqual(normalize_model_id("openrouter:openai:o3"), "o3")
        self.assertEqual(normalize_model_id("gpt-5.4"), "gpt-5.4")
        self.assertEqual(normalize_model_id("claude-3.5-haiku"), "claude-3.5-haiku")
        # OpenRouter & tag colon suffixes (:free, :thinking, :high, :beta, :online, :nitro, :exacto) MUST be preserved!
        self.assertEqual(normalize_model_id("openrouter/deepseek/deepseek-r1:free"), "deepseek-r1:free")
        self.assertEqual(normalize_model_id("openrouter/anthropic/claude-opus-4-6:thinking"), "claude-opus-4-6:thinking")
        self.assertEqual(normalize_model_id("openai/o3:high"), "o3:high")
        self.assertEqual(normalize_model_id("deepseek:deepseek-r1:free"), "deepseek-r1:free")
        self.assertEqual(lookup_rate("openrouter/deepseek/deepseek-r1:free").input_per_1m, 0.55)
        self.assertEqual(lookup_rate("deepseek:deepseek-r1:free").output_per_1m, 2.19)
        self.assertEqual(lookup_rate("openrouter/anthropic/claude-opus-4-6:thinking").input_per_1m, 5.00)
        self.assertEqual(lookup_rate("openrouter/anthropic/claude-opus-4-6:beta").output_per_1m, 25.00)
        self.assertEqual(lookup_rate("openai/o3:high").input_per_1m, 2.00)
        self.assertEqual(lookup_rate("openai/o3:high").output_per_1m, 8.00)
        self.assertEqual(lookup_rate("vertex_ai:google:gemini-2.5-pro").input_per_1m, 1.25)
        self.assertEqual(lookup_rate("google:gemini-2.5-pro").output_per_1m, 10.00)
        self.assertEqual(lookup_rate("openai:o3").output_per_1m, 8.00)
        self.assertEqual(lookup_rate("us.anthropic.claude-opus-4-6-v1:0").input_per_1m, 5.00)

        self.assertEqual(service_tier_multiplier("priority", "google:gemini-2.5-pro"), 1.8)
        self.assertEqual(service_tier_multiplier("priority", "vertex_ai:google:gemini-2.5-pro"), 1.8)
        self.assertEqual(service_tier_multiplier("fast", "us.google.gemini-4-neon"), 1.8)
        self.assertEqual(service_tier_multiplier("priority", "openai:gpt-6.2-sol"), 2.0)
        self.assertEqual(long_context_multipliers("google:gemini-2.5-pro", 250_000), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("vertex_ai:google:gemini-2.5-pro", 250_000), (2.0, 1.5))
        self.assertEqual(long_context_multipliers("openai:gpt-6.2-sol", 300_000), (2.0, 1.5))
        c_g38_2027, _ = compute_cost_and_savings("google:gemini-3.8-flash", 1_000_000, 0, 0, 1_000_000, call_ts=1798761600.0)
        self.assertAlmostEqual(c_g38_2027, 1.50 + 7.50, places=6)

        # Fix #7: o3 strict boundary matching
        for m_o3 in ("o3", "openai:o3", "openai/o3:high", "o3-2025-04-16", "azure.o3-2025-04-16", "openrouter/openai/o3"):
            r = lookup_rate(m_o3)
            self.assertEqual((r.input_per_1m, r.output_per_1m), (2.00, 8.00), f"expected o3 rate for {m_o3}")
            self.assertTrue(has_specific_model_rate(m_o3))
        self.assertEqual(lookup_rate("openai:o3-mini").input_per_1m, 1.10)
        self.assertEqual(lookup_rate("openai:o3-pro").input_per_1m, 20.00)
        # Must NEVER hijack qwen-pro3, foo3, o300, my-o3x
        self.assertEqual(lookup_rate("qwen-pro3").input_per_1m, 0.20)
        for non_o3 in ("foo3", "o300", "my-o3x"):
            self.assertFalse(has_explicit_rate(non_o3), f"{non_o3} must NOT match o3")

    # ------------------------------------------------------------------
    # Fix #8 & #9: Cloudflare Worker URI decoding / path traversal,
    #              JWKS unknown-kid cooldown, and malformed JWT sig -> 401
    # ------------------------------------------------------------------
    def test_08_09_cloudflare_worker_security_and_jwt_hardening(self) -> None:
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
const pubJwk = await crypto.subtle.exportKey("jwk", kp.publicKey);
const b64u = (buf) => Buffer.from(buf).toString("base64url");
const makeJwt = async (kid = "kid-valid", rawSigOverride = null) => {
  const hdr = b64u(JSON.stringify({ alg: "RS256", kid, typ: "JWT" }));
  const pay = b64u(JSON.stringify({
    iss: "https://team.cloudflareaccess.com",
    aud: ["aud-sec"],
    email: "owner@example.com",
    exp: Math.floor(Date.now() / 1000) + 3600,
  }));
  if (rawSigOverride !== null) return `${hdr}.${pay}.${rawSigOverride}`;
  const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", kp.privateKey, new TextEncoder().encode(`${hdr}.${pay}`));
  return `${hdr}.${pay}.${b64u(sig)}`;
};

let jwksFetches = 0;
let failJwks = false;
globalThis.fetch = async (url) => {
  if (String(url).endsWith("/cdn-cgi/access/certs")) {
    jwksFetches += 1;
    if (failJwks) return new Response("upstream down", { status: 500 });
    return new Response(JSON.stringify({ keys: [{ ...pubJwk, kid: "kid-valid" }] }), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    });
  }
  throw new Error(`unexpected fetch: ${url}`);
};

const assetRequests = [];
const env = {
  ACCESS_TEAM_DOMAIN: "https://team.cloudflareaccess.com",
  ACCESS_AUD: "aud-sec",
  ALLOWED_EMAIL: "owner@example.com",
  ASSETS: {
    async fetch(req) {
      assetRequests.push(new URL(req.url).pathname);
      return new Response("ok-bytes", { status: 200, headers: { "Content-Type": "image/webp" } });
    },
  },
  CONFLUO_KV: { async get() { return null; } },
};

const { default: worker } = await import(workerUrl);
const validJwt = await makeJwt("kid-valid");
const req = (path, tok = validJwt) =>
  new Request(`https://dash.example.com${path}`, { headers: { "Cf-Access-Jwt-Assertion": tok } });

// 1. Prime JWKS cache with valid request
let r = await worker.fetch(req("/api/health"), env);
assert.equal(r.status, 200);
assert.equal(jwksFetches, 1);

// 2. Fix #8: Malformed percent-encoding returns 400 invalid_path (never uncaught URIError 500)
for (const badPath of [
  "/assets/art/%E0%A4%A",
  "/assets/cn/%ZZ.webp",
  "/api/themes/asset/%ZZ/bg.webp",
  "/api/themes/asset/mytheme/%E0%A4%A",
]) {
  r = await worker.fetch(req(badPath), env);
  assert.equal(r.status, 400, `Expected 400 for malformed URI ${badPath}, got ${r.status}`);
  assert.equal((await r.json()).error, "invalid_path");
}

// 3. Fix #8: Double-encoded / segment traversal attempts are blocked (404, ASSETS.fetch never called!)
assetRequests.length = 0;
for (const travPath of [
  "/api/themes/asset/mytheme/%2e%2e%2fsecret.json",
  "/api/themes/asset/mytheme/%252e%252e%252fsecret.json",
  "/api/themes/asset/mytheme/sub/%2e%2e/..%2fsecret",
  "/api/themes/asset/mytheme/a%5cb.webp",
  "/api/themes/asset/mytheme/%252e/card.webp",
  "/api/themes/asset/mytheme/a%00b.webp",
  "/api/themes/asset/mytheme//card.webp",
]) {
  r = await worker.fetch(req(travPath), env);
  assert.equal(r.status, 404, `Expected 404 for traversal ${travPath}, got ${r.status}`);
}
assert.equal(assetRequests.length, 0, `ASSETS.fetch must not be called for blocked paths: ${assetRequests}`);

// Valid nested theme asset succeeds
r = await worker.fetch(req("/api/themes/asset/mytheme/bg/card.webp"), env);
assert.equal(r.status, 200);
assert.deepEqual(assetRequests, ["/private-themes/assets/mytheme/bg/card.webp"]);

// 4. Fix #9: Unknown kid flood must NOT amplify JWKS refreshes (cooldown enforced!)
for (let i = 0; i < 6; i++) {
  const unknownJwt = await makeJwt(`kid-unknown-${i}`);
  r = await worker.fetch(req("/api/health", unknownJwt), env);
  assert.equal(r.status, 401, "Unknown kid must return 401");
}
assert.equal(jwksFetches, 1, `Unknown kid flood within cooldown must NOT force-refetch JWKS, got ${jwksFetches}`);

// 5. Fix #9: Malformed base64url signature returns 401 unauthorized (NOT 503 auth_verification_error!)
for (const badSig of ["!!!not_base64!!!", "a", "abc$def", ""]) {
  const malformedJwt = await makeJwt("kid-valid", badSig);
  r = await worker.fetch(req("/api/health", malformedJwt), env);
  assert.equal(r.status, 401, `Malformed sig '${badSig}' must return 401, got ${r.status}`);
  assert.equal((await r.json()).error, "unauthorized");
}

// 6. Genuine upstream JWKS failure on a fresh domain still returns 503 auth_verification_error
failJwks = true;
const env2 = { ...env, ACCESS_TEAM_DOMAIN: "https://down-team.cloudflareaccess.com" };
const hdr2 = b64u(JSON.stringify({ alg: "RS256", kid: "kid-any", typ: "JWT" }));
const pay2 = b64u(JSON.stringify({ iss: "https://down-team.cloudflareaccess.com", aud: ["aud-sec"], email: "owner@example.com", exp: Math.floor(Date.now() / 1000) + 3600 }));
r = await worker.fetch(req("/api/health", `${hdr2}.${pay2}.AAAA`), env2);
assert.equal(r.status, 503, "Genuine JWKS upstream outage must still return 503");
assert.equal((await r.json()).error, "auth_verification_error");
"""
        proc = subprocess.run(
            [node_bin, "--input-type=module", "-e", node_script, str(worker_path)],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, f"Worker #8/#9 test failed:\n{proc.stderr}\n{proc.stdout}")

    # ------------------------------------------------------------------
    # Fix #10: Warm cloud sync cache reuse, privacy isolation, single
    #          shared SQLite RO connection, and _semantic_hash parity
    # ------------------------------------------------------------------
    def test_10_warm_cloud_sync_caches_single_ro_con_and_semantic_hash_parity(self) -> None:
        # 1. Bit-for-bit _semantic_hash parity vs reference deepcopy + canonical JSON
        def _ref_strip(obj, drop):
            if isinstance(obj, dict):
                return {k: _ref_strip(v, drop) for k, v in obj.items() if k not in drop}
            if isinstance(obj, list):
                return [_ref_strip(x, drop) for x in obj]
            return obj

        def _ref_hash(key, obj):
            drop = _TURN_VOLATILE_HASH_KEYS if key.startswith("turn:") else _VOLATILE_HASH_KEYS
            cleaned = _ref_strip(obj, drop)
            raw = json.dumps(cleaned, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False).encode("utf-8")
            return hashlib.sha256(raw).hexdigest()

        sample_snap = {
            "meta": {"mode": "live", "rng": "7d", "generatedAt": 1700000001.5, "revision": 3, "cloud": {"syncedAt": 1700000001, "hostLabel": "Mac"}},
            "series": {"labels": ["00:00", "01:00"], "byPf": {"Codex": {"tok": [1.2, 2.3], "calls": [3, 4]}}},
            "sessions": [{"id": "s1", "when": "1m ago", "ageHours": 0.02, "calls": 2}],
            "quotas": [{"id": "q1", "syncedTs": 1700000000.0, "w7d": {"rem": 80, "reset": "3d", "syncedReset": "3d"}}],
        }
        sample_turn = {
            "ok": True,
            "pf": "Codex",
            "rawId": "s1",
            "turns": [{"n": 1, "ts": 1700000000.0, "ageH": 0.5, "ageSec": 1800, "out": 200}],
        }
        self.assertEqual(_semantic_hash("snap:7d|all|all||", sample_snap), _ref_hash("snap:7d|all|all||", sample_snap))
        self.assertEqual(_semantic_hash("turn:Codex|s1", sample_turn), _ref_hash("turn:Codex|s1", sample_turn))

        # 2. Warm cloud sync hits cloud slice + turn caches, keeps syncedAt in sync, isolates redacted titles,
        #    and uses a SINGLE shared read-only SQLite connection across all cold session turn queries!
        base_ts = float(int(time.time() // 60) * 60 + 15)
        now = base_ts
        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch("agent_confluo.server.time.time", return_value=base_ts) as server_clock,
            mock.patch("agent_confluo.cloud_sync.time.time", return_value=base_ts) as cloud_clock,
        ):
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            for s in range(5):
                sid = f"66666666-0000-0000-0000-{s:012d}"
                (cdx_dir / f"rollout-{s}-{sid}.jsonl").write_text(
                    "\n".join(
                        [
                            json.dumps({"timestamp": _iso(now - 600 + s * 20), "type": "session_meta", "payload": {"id": sid, "cwd": f"/tmp/secret-proj-{s}"}}),
                            json.dumps({"timestamp": _iso(now - 599 + s * 20), "type": "turn_context", "payload": {"model": "gpt-6.2-sol"}}),
                            json.dumps({"timestamp": _iso(now - 595 + s * 20), "type": "token_usage_record", "payload": {"response_id": f"cs_{s}", "usage": {"input_tokens": 5000, "cached_input_tokens": 4000, "output_tokens": 180}}}),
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
            store.last_scan_ts = time.time() + 9999.0
            ctx = ConfluoContext(store=store, demo=False)

            # Spy on store._connect during get_session_all_turns: 5 sessions must share 1 RO connection!
            ro_connects_in_turns = 0
            orig_connect = store._connect
            in_turn_phase = False

            def _counting_connect(*a, **kw):
                nonlocal ro_connects_in_turns
                if in_turn_phase and kw.get("readonly"):
                    ro_connects_in_turns += 1
                return orig_connect(*a, **kw)

            # Cold build with include_titles=True
            orig_get_turns = cloud_sync.get_session_all_turns
            turns_con_ids: set[int] = set()

            def _spy_turns(*a, **kw):
                nonlocal in_turn_phase
                in_turn_phase = True
                if kw.get("con") is not None:
                    turns_con_ids.add(id(kw["con"]))
                try:
                    return orig_get_turns(*a, **kw)
                finally:
                    in_turn_phase = False

            with (
                mock.patch.object(store, "_connect", side_effect=_counting_connect),
                mock.patch("agent_confluo.cloud_sync.get_session_all_turns", side_effect=_spy_turns),
            ):
                # Keep _ORIG_GET_SESSION_ALL_TURNS aligned with spy so native shared-con path runs
                with mock.patch("agent_confluo.cloud_sync._ORIG_GET_SESSION_ALL_TURNS", cloud_sync.get_session_all_turns):
                    meta1, packs1 = build_cloud_packs(ctx, host_label="WarmTest", include_titles=True)
            self.assertEqual(len(turns_con_ids), 1, "All 5 session turn queries must share ONE RO SQLite connection")
            self.assertEqual(ro_connects_in_turns, 0, "get_session_all_turns must not open per-session SQLite connections")

            server_clock.return_value = cloud_clock.return_value = base_ts + 5.0
            # Warm 2nd build (even 5 seconds later -> different syncedAt!) hits BOTH slice & turn caches (0 snapshot/turn rebuilds!)
            with (
                mock.patch("agent_confluo.server.build_live_snapshot", side_effect=AssertionError("warm cloud sync must hit slice cache")),
                mock.patch("agent_confluo.cloud_sync.get_session_all_turns", side_effect=AssertionError("warm cloud sync must hit turn cache")),
            ):
                meta2, entries2 = build_cloud_entries(ctx, host_label="WarmTest", include_titles=True)
            self.assertGreater(meta2["syncedAt"], meta1["syncedAt"])
            today_slice = json.loads(entries2["snap:today|all|all||"][0].decode("utf-8"))
            self.assertEqual(today_slice["meta"]["cloud"]["syncedAt"], meta2["syncedAt"])

            # Privacy isolation: include_titles=False MUST redact titles and NEVER pollute include_titles=True or local ctx._snap_cache!
            _, entries_redacted = build_cloud_entries(ctx, host_label="WarmTest", include_titles=False)
            redacted_7d = json.loads(entries_redacted["snap:7d|all|all||"][0].decode("utf-8"))
            self.assertTrue(all(s["title"] == "Codex Session" for s in redacted_7d["sessions"]))

            local_7d = json.loads(ctx.get_snapshot_bytes(rng="7d", pf="all", client="all", mod=None, include_turns=False, skip_sync=True).decode("utf-8"))
            self.assertTrue(any("secret-proj-" in s["title"] for s in local_7d["sessions"]))

            # Logical slice cache: quota_rev bump rebuilds ONLY root `7d|all|all||` in place (zero cache bloat),
            # while non-root slices reuse cached body and update meta.quotaRev / meta.cloud.quotaRev cleanly!
            prev_qrev = ctx._quota_rev
            ctx._quota_rev = prev_qrev + 1
            q_rebuilt_scopes: list[tuple[str, str, str, str | None]] = []
            orig_bls = __import__("agent_confluo.server", fromlist=["build_live_snapshot"]).build_live_snapshot

            def _spy_q_bls(*a, **kw):
                q_rebuilt_scopes.append((kw.get("rng", ""), kw.get("pf", ""), kw.get("client", ""), kw.get("mod")))
                return orig_bls(*a, **kw)

            with (
                mock.patch("agent_confluo.server.build_live_snapshot", side_effect=_spy_q_bls),
                mock.patch("agent_confluo.cloud_sync.get_session_all_turns", side_effect=AssertionError("quota refresh must not re-query turns")),
            ):
                meta_q, entries_q = build_cloud_entries(ctx, host_label="WarmTest", include_titles=True)
            self.assertEqual(q_rebuilt_scopes, [("7d", "all", "all", None)])
            q_1d = json.loads(entries_q["snap:1d|all|all||"][0].decode("utf-8"))
            self.assertEqual(q_1d["meta"]["quotaRev"], prev_qrev + 1)
            self.assertEqual(q_1d["meta"]["cloud"]["quotaRev"], prev_qrev + 1)

            # Simulate an external DB mutation (reconcile_external_db_gen): advances db_epoch and invalidates _CLOUD_TURN_CACHE
            wcon = store._connect()
            try:
                nxt_gen = store.get_committed_db_gen() + 1
                wcon.execute(
                    "INSERT OR REPLACE INTO indexed_files (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts) "
                    "VALUES ('__meta__:db_generation', '_meta', ?, 0, 0, 0, NULL, 0)",
                    (nxt_gen,),
                )
                wcon.commit()
            finally:
                wcon.close()
            prev_epoch = store.get_db_epoch()
            store.reconcile_external_db_gen(nxt_gen)
            self.assertEqual(store.get_db_epoch(), prev_epoch + 1)
            turn_rebuilds = 0
            orig_gt = cloud_sync.get_session_all_turns

            def _count_gt(*a, **kw):
                nonlocal turn_rebuilds
                turn_rebuilds += 1
                return orig_gt(*a, **kw)

            with mock.patch("agent_confluo.cloud_sync.get_session_all_turns", side_effect=_count_gt):
                with mock.patch("agent_confluo.cloud_sync._ORIG_GET_SESSION_ALL_TURNS", cloud_sync.get_session_all_turns):
                    build_cloud_packs(ctx, host_label="WarmTest", include_titles=True)
            self.assertEqual(turn_rebuilds, 5, "db_epoch advance must invalidate _CLOUD_TURN_CACHE")

    # ------------------------------------------------------------------
    # Polish #1 & #2: SCHEMA_VERSION=19 automatic rebuild from v18 +
    #                 transactional atomic _init_db() rollback on error
    # ------------------------------------------------------------------
    def test_11_schema_v19_upgrade_from_v18_and_atomic_migration_rollback(self) -> None:
        from agent_confluo.cache import SCHEMA_VERSION, _APP_ID

        self.assertGreaterEqual(SCHEMA_VERSION, 19)
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cache_dir = root / "cache"
            cache_dir.mkdir(parents=True)
            cl_proj = root / "claude" / "projects" / "v18"
            cl_proj.mkdir(parents=True)

            # Parent + fork Claude Opus 4.0 sessions on disk (untouched mtime/size)
            p_file = cl_proj / "parent-op4.jsonl"
            f_file = cl_proj / "fork-op4.jsonl"
            turn_1 = {
                "type": "assistant",
                "sessionId": "parent-op4",
                "requestId": "req_01V18OP4_0001",
                "timestamp": _iso(now - 300),
                "message": {
                    "id": "msg_01V18Opus40001",
                    "role": "assistant",
                    "model": "claude-opus-4-20250514",
                    "usage": {"input_tokens": 1_000_000, "cache_read_input_tokens": 0, "output_tokens": 0},
                    "content": [{"type": "text", "text": "hi"}],
                },
            }
            turn_2 = {
                "type": "assistant",
                "sessionId": "fork-op4",
                "requestId": "req_01V18OP4_0002",
                "timestamp": _iso(now - 200),
                "message": {
                    "id": "msg_01V18Opus40002",
                    "role": "assistant",
                    "model": "claude-opus-4-20250514",
                    "usage": {"input_tokens": 1_000_000, "cache_read_input_tokens": 0, "output_tokens": 0},
                    "content": [{"type": "text", "text": "fork"}],
                },
            }
            p_file.write_text(json.dumps(turn_1) + "\n", encoding="utf-8")
            f_file.write_text(
                "\n".join(json.dumps(x) for x in [{**turn_1, "sessionId": "fork-op4", "forkedFrom": "parent-op4"}, turn_2]) + "\n",
                encoding="utf-8",
            )

            # Part A: Build a realistic v18 DB with stale $5 Opus 4.0 cost and un-deduped fork rows
            db_path = cache_dir / "index.sqlite"
            con = sqlite3.connect(str(db_path))
            con.execute(f"PRAGMA application_id = {_APP_ID}")
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA user_version = 18")
            con.executescript(
                """
                CREATE TABLE indexed_files (file_path TEXT PRIMARY KEY, platform TEXT NOT NULL, mtime_ns INTEGER NOT NULL, size_bytes INTEGER NOT NULL, error_count INTEGER NOT NULL DEFAULT 0, checkpoint_count INTEGER NOT NULL DEFAULT 0, rate_limit_json TEXT, rate_limit_ts REAL NOT NULL DEFAULT 0);
                CREATE TABLE sessions (platform TEXT NOT NULL, session_id TEXT NOT NULL, file_path TEXT NOT NULL, title TEXT NOT NULL, client TEXT NOT NULL DEFAULT 'native', cwd TEXT NOT NULL DEFAULT '', originator TEXT NOT NULL DEFAULT '', updated_ts REAL NOT NULL DEFAULT 0, extra_tag TEXT NOT NULL DEFAULT '', parent_session_id TEXT NOT NULL DEFAULT '', role_label TEXT NOT NULL DEFAULT '', PRIMARY KEY (platform, session_id));
                CREATE TABLE calls (platform TEXT NOT NULL, session_id TEXT NOT NULL, call_id TEXT NOT NULL, file_path TEXT NOT NULL, ts REAL NOT NULL, model_raw TEXT NOT NULL, model_display TEXT NOT NULL, model_sub TEXT NOT NULL, client TEXT NOT NULL DEFAULT 'native', uncached_input INTEGER NOT NULL, cache_read INTEGER NOT NULL, cache_write INTEGER NOT NULL, output_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, total_input INTEGER NOT NULL, total_tokens INTEGER NOT NULL, cost_usd REAL NOT NULL, saved_usd REAL NOT NULL, duration_sec REAL, ttft_sec REAL, tool_sec REAL NOT NULL DEFAULT 0, gap_sec REAL NOT NULL DEFAULT 0, cmd TEXT NOT NULL DEFAULT 'step', is_error INTEGER NOT NULL DEFAULT 0, is_retry INTEGER NOT NULL DEFAULT 0, is_compaction INTEGER NOT NULL DEFAULT 0, has_native_timing INTEGER NOT NULL DEFAULT 0, turn_index INTEGER NOT NULL DEFAULT 1, retry_count INTEGER NOT NULL DEFAULT 0, decode_sec REAL, thinking_sec REAL, error_kind TEXT NOT NULL DEFAULT '', error_summary TEXT NOT NULL DEFAULT '', dedup_key TEXT NOT NULL DEFAULT '', dedup_rank INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (platform, call_id));
                """
            )
            pst, fst = p_file.stat(), f_file.stat()
            con.execute("INSERT INTO indexed_files VALUES (?, 'Claude Code', ?, ?, 0, 0, NULL, 0)", (str(p_file), pst.st_mtime_ns, pst.st_size))
            con.execute("INSERT INTO indexed_files VALUES (?, 'Claude Code', ?, ?, 0, 0, NULL, 0)", (str(f_file), fst.st_mtime_ns, fst.st_size))
            con.execute("INSERT INTO sessions VALUES ('Claude Code', 'parent-op4', ?, 'P', 'native', '', '', 0, '', '', '')", (str(p_file),))
            con.execute("INSERT INTO calls VALUES ('Claude Code', 'parent-op4', 'stale1', ?, ?, 'claude-opus-4-20250514', 'Claude Opus 4', 'max', 'native', 1000000, 0, 0, 0, 0, 1000000, 1000000, 5.0, 0.0, NULL, NULL, 0, 0, 'final', 0, 0, 0, 0, 1, 0, NULL, NULL, '', '', '', 0)", (str(p_file), now - 300))
            con.commit()
            con.close()

            # Part B: Simulate mid-migration failure during CREATE INDEX -> must ROLLBACK atomically leaving v18 intact!
            class _FailingConnProxy:
                def __init__(self, inner: sqlite3.Connection) -> None:
                    self._inner = inner

                @property
                def isolation_level(self):
                    return self._inner.isolation_level

                @isolation_level.setter
                def isolation_level(self, v) -> None:
                    self._inner.isolation_level = v

                @property
                def in_transaction(self) -> bool:
                    return self._inner.in_transaction

                def execute(self, sql: str, *args, **kwargs):
                    if "CREATE INDEX" in sql and "idx_calls_dedup" in sql:
                        raise sqlite3.OperationalError("simulated disk full during migration")
                    return self._inner.execute(sql, *args, **kwargs)

                def close(self) -> None:
                    self._inner.close()

            orig_connect = TelemetryStore._connect

            def _failing_connect(self_store, *, readonly: bool = False):
                return _FailingConnProxy(orig_connect(self_store, readonly=readonly))

            with mock.patch.object(TelemetryStore, "_connect", _failing_connect):
                with self.assertRaises(sqlite3.OperationalError):
                    TelemetryStore(
                        cache_dir=cache_dir,
                        agy_root=root / "no_agy",
                        codex_root=root / "no_cdx",
                        claude_root=root / "claude",
                        pi_root=root / "no_pi",
                        t3_db_paths=[],
                    )

            # Verify rollback preserved v18 user_version AND all original tables & rows!
            chk = sqlite3.connect(str(db_path))
            try:
                self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], 18)
                self.assertEqual(chk.execute("SELECT cost_usd FROM calls WHERE call_id = 'stale1'").fetchone()[0], 5.0)
                self.assertEqual(chk.execute("SELECT COUNT(*) FROM indexed_files").fetchone()[0], 2)
            finally:
                chk.close()

            # Part C: Normal open upgrades v18 -> v19 atomically and sync rebuilds with $15 Opus 4.0 + fork dedup!
            store = TelemetryStore(
                cache_dir=cache_dir,
                agy_root=root / "no_agy",
                codex_root=root / "no_cdx",
                claude_root=root / "claude",
                pi_root=root / "no_pi",
                t3_db_paths=[],
            )
            store.sync()
            rcon = store._connect(readonly=True)
            try:
                self.assertEqual(rcon.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
                rows = rcon.execute("SELECT session_id, cost_usd, dedup_key FROM calls ORDER BY ts ASC").fetchall()
            finally:
                rcon.close()
            self.assertEqual(len(rows), 2, "Fork duplicate must be eliminated after v19 rebuild")
            self.assertEqual(rows[0][0], "parent-op4")
            self.assertAlmostEqual(float(rows[0][1]), 15.0, places=5)
            self.assertEqual(rows[1][0], "fork-op4")
            self.assertAlmostEqual(float(rows[1][1]), 15.0, places=5)
            self.assertTrue(all(bool(r[2]) for r in rows))

    # ------------------------------------------------------------------
    # Polish #3: Granular cloud cache invalidation (quota refresh, live +1
    #            incremental call, bit-for-bit spliced parity, db_epoch)
    # ------------------------------------------------------------------
    def test_12_cloud_sync_granular_invalidation_quota_incremental_and_parity(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            pi_dir = root / "pi" / "sessions" / "gran"
            pi_dir.mkdir(parents=True)

            sid_cdx_nat = "77770000-0000-0000-0000-000000000001"
            sid_cdx_sol = "77770000-0000-0000-0000-000000000002"
            sid_cdx_t3 = "77770000-0000-0000-0000-000000000003"
            sid_pi_nat = "88880000-0000-0000-0000-000000000001"
            sid_pi_t3 = "88880000-0000-0000-0000-000000000002"

            f_cdx_nat = cdx_dir / f"rollout-1-{sid_cdx_nat}.jsonl"
            f_cdx_nat.write_text(
                "\n".join(json.dumps(x) for x in [
                    {"timestamp": _iso(now - 500), "type": "session_meta", "payload": {"id": sid_cdx_nat}},
                    {"timestamp": _iso(now - 499), "type": "turn_context", "payload": {"model": "gpt-6.3-astra"}},
                    {"timestamp": _iso(now - 490), "type": "token_usage_record", "payload": {"response_id": "g_c1", "usage": {"input_tokens": 5000, "cached_input_tokens": 4000, "output_tokens": 180}}},
                ]) + "\n",
                encoding="utf-8",
            )
            (cdx_dir / f"rollout-2-{sid_cdx_sol}.jsonl").write_text(
                "\n".join(json.dumps(x) for x in [
                    {"timestamp": _iso(now - 480), "type": "session_meta", "payload": {"id": sid_cdx_sol}},
                    {"timestamp": _iso(now - 479), "type": "turn_context", "payload": {"model": "gpt-6.2-sol"}},
                    {"timestamp": _iso(now - 470), "type": "token_usage_record", "payload": {"response_id": "g_c2", "usage": {"input_tokens": 4000, "cached_input_tokens": 3000, "output_tokens": 150}}},
                ]) + "\n",
                encoding="utf-8",
            )
            (cdx_dir / f"rollout-3-{sid_cdx_t3}.jsonl").write_text(
                "\n".join(json.dumps(x) for x in [
                    {"timestamp": _iso(now - 460), "type": "session_meta", "payload": {"id": sid_cdx_t3}},
                    {"timestamp": _iso(now - 459), "type": "turn_context", "payload": {"model": "gpt-6.2-sol"}},
                    {"timestamp": _iso(now - 450), "type": "token_usage_record", "payload": {"response_id": "g_c3", "usage": {"input_tokens": 4000, "cached_input_tokens": 3000, "output_tokens": 140}}},
                ]) + "\n",
                encoding="utf-8",
            )
            for idx_p, (psid, pmod) in enumerate([(sid_pi_nat, "claude-opus-5-5"), (sid_pi_t3, "deepseek-v4-pro")]):
                (pi_dir / f"{psid}.jsonl").write_text(
                    "\n".join(json.dumps(x) for x in [
                        {"type": "session", "id": psid, "timestamp": _iso(now - 400 + idx_p * 10), "cwd": "/tmp/p"},
                        {"type": "message", "id": f"gp{idx_p}abcdef", "timestamp": _iso(now - 390 + idx_p * 10), "message": {"role": "assistant", "provider": "anthropic" if idx_p == 0 else "deepseek", "model": pmod, "durationMs": 2000, "ttft": 500, "usage": {"input": 500, "cacheRead": 3000, "output": 120, "cost": {"total": 0.01}}}},
                    ]) + "\n",
                    encoding="utf-8",
                )

            t3_db = root / "statev2.sqlite"
            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, title TEXT, payload_json TEXT)")
            tcon.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, 'T3 Codex', '{}')", (sid_cdx_t3,))
            tcon.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, 'T3 Pi', '{}')", (sid_pi_t3,))
            tcon.commit()
            tcon.close()

            store = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "no_cl",
                pi_root=root / "pi",
                t3_db_paths=[t3_db],
            )
            store.sync()
            ctx = ConfluoContext(store=store, demo=False)

            # Prime caches (cold build)
            build_cloud_packs(ctx, host_label="GranTest")
            epoch_before = store.get_db_epoch()

            # Append 1 native call to Codex GPT-6.3-Astra session -> sync()
            with f_cdx_nat.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"timestamp": _iso(now - 10), "type": "token_usage_record", "payload": {"response_id": "g_c1_new", "usage": {"input_tokens": 6000, "cached_input_tokens": 5000, "output_tokens": 220}}}) + "\n")
            st1 = f_cdx_nat.stat()
            os.utime(f_cdx_nat, ns=(st1.st_atime_ns, st1.st_mtime_ns + 2_000_000_000))
            store.sync()
            self.assertEqual(store.get_db_epoch(), epoch_before, "Normal incremental sync must NOT increment db_epoch")

            # Spy on build_live_snapshot & get_session_all_turns during live incremental cloud sync
            rebuilt_slices: list[tuple[str, str, str, str | None, str | None]] = []
            rebuilt_turns: list[tuple[str, str]] = []
            orig_bls = __import__("agent_confluo.server", fromlist=["build_live_snapshot"]).build_live_snapshot
            orig_gt = cloud_sync.get_session_all_turns

            def _spy_bls(*a, **kw):
                rebuilt_slices.append((kw.get("rng", ""), kw.get("pf", ""), kw.get("client", ""), kw.get("mod"), kw.get("mod_pf")))
                return orig_bls(*a, **kw)

            def _spy_gt(_st, pf_id, sid_v, *a, **kw):
                rebuilt_turns.append((pf_id, sid_v))
                return orig_gt(_st, pf_id, sid_v, *a, **kw)

            with (
                mock.patch("agent_confluo.server.build_live_snapshot", side_effect=_spy_bls),
                mock.patch("agent_confluo.cloud_sync.get_session_all_turns", side_effect=_spy_gt),
            ):
                with mock.patch("agent_confluo.cloud_sync._ORIG_GET_SESSION_ALL_TURNS", cloud_sync.get_session_all_turns):
                    _, entries_inc = build_cloud_entries(ctx, host_label="GranTest")

            # Only the 1 modified Codex session should re-query SQLite turns (4/5 hit _CLOUD_TURN_CACHE!)
            self.assertEqual(rebuilt_turns, [("Codex", sid_cdx_nat)])
            # ZERO client='t3' slices, ZERO Pi platform slices, ZERO unrelated model slices rebuilt!
            self.assertFalse(any(c == "t3" for _, _, c, _, _ in rebuilt_slices), f"Unexpected t3 rebuild: {rebuilt_slices}")
            self.assertFalse(any(p == "Pi" for _, p, _, _, _ in rebuilt_slices), f"Unexpected Pi rebuild: {rebuilt_slices}")
            self.assertFalse(
                any(m is not None and m != "GPT-6.3-Astra" for _, _, _, m, _ in rebuilt_slices),
                f"Unexpected unrelated model rebuild: {rebuilt_slices}",
            )

            # Bit-for-bit semantic hash parity against a completely cold cache rebuild!
            _clear_cloud_caches()
            _, entries_cold = build_cloud_entries(ctx, host_label="GranTest")
            self.assertEqual(set(entries_inc.keys()), set(entries_cold.keys()))
            for k in entries_cold:
                self.assertEqual(entries_inc[k][1], entries_cold[k][1], f"Semantic hash mismatch on {k}")

    # ------------------------------------------------------------------
    # Polish #4: Chained dotted gateway prefixes in pricing.normalize_model_id
    # ------------------------------------------------------------------
    def test_13_chained_dotted_gateway_prefix_normalization(self) -> None:
        self.assertEqual(normalize_model_id("openrouter.google.gemini-2.5-pro"), "gemini-2.5-pro")
        self.assertEqual(normalize_model_id("us.bedrock.anthropic.claude-opus-4-6"), "claude-opus-4-6")
        self.assertEqual(normalize_model_id("azure.openai.gpt-6.2-sol"), "gpt-6.2-sol")
        self.assertEqual(normalize_model_id("vertex_ai.google.gemini-3.8-flash"), "gemini-3.8-flash")
        self.assertEqual(normalize_model_id("litellm.openrouter.deepseek.deepseek-r1:free"), "deepseek-r1:free")
        self.assertEqual(normalize_model_id("fireworks.together.qwen.qwen3.5-plus"), "qwen3.5-plus")
        self.assertEqual(normalize_model_id("groq.meta.gpt-5.4"), "gpt-5.4")
        # Version dots & colon tags remain completely intact
        self.assertEqual(normalize_model_id("gpt-5.4"), "gpt-5.4")
        self.assertEqual(normalize_model_id("claude-3.5-haiku"), "claude-3.5-haiku")
        self.assertEqual(normalize_model_id("openrouter.anthropic.claude-opus-4-6:thinking"), "claude-opus-4-6:thinking")

        # Pricing, service-tier, long-context, and 2027 switch all resolve cleanly on chained dotted gateways
        self.assertEqual(lookup_rate("openrouter.google.gemini-2.5-pro").input_per_1m, 1.25)
        self.assertEqual(service_tier_multiplier("priority", "openrouter.google.gemini-2.5-pro"), 1.8)
        self.assertEqual(long_context_multipliers("openrouter.google.gemini-2.5-pro", 250_000), (2.0, 1.5))
        self.assertEqual(lookup_rate("us.bedrock.anthropic.claude-opus-4-6").output_per_1m, 25.00)
        self.assertEqual(long_context_multipliers("azure.openai.gpt-6.2-sol", 300_000), (2.0, 1.5))
        c_2027, _ = compute_cost_and_savings("vertex_ai.google.gemini-3.8-flash", 1_000_000, 0, 0, 1_000_000, call_ts=1798761600.0)
        self.assertAlmostEqual(c_2027, 1.50 + 7.50, places=6)
        self.assertEqual(lookup_rate("litellm.openrouter.deepseek.deepseek-r1:free").output_per_1m, 2.19)


if __name__ == "__main__":
    unittest.main()
