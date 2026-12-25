"""Regression tests for large active WAL third-party SQLite reads, T3 anti-washout,
auth-table exclusion, and zero-rescan index.sqlite self-healing."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from agent_confluo.aggregator import build_live_snapshot
from agent_confluo.cache import TelemetryStore, _META_T3_RECONCILE
from agent_confluo.parsers.common import open_third_party_sqlite_ro_with_state
from agent_confluo.parsers.t3_code import (
    T3LoadResult,
    _T3_MAP_CACHE,
    _is_eligible_table,
    load_t3_session_map,
    load_t3_session_state,
)


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


class TestT3WalResilienceAndSelfHealing(unittest.TestCase):
    def setUp(self) -> None:
        _T3_MAP_CACHE.clear()

    def tearDown(self) -> None:
        _T3_MAP_CACHE.clear()

    # ------------------------------------------------------------------
    # Layer 1: 4-tier open_third_party_sqlite_ro_with_state
    # ------------------------------------------------------------------
    def test_tier2_live_wal_shm_zero_copy_broken_shm_fallback_and_degraded_orphan_wal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            db = root / "statev2.sqlite"
            wal = db.with_name(f"{db.name}-wal")
            shm = db.with_name(f"{db.name}-shm")

            # Keep an active writer open so WAL + SHM exist with uncommitted-to-main WAL frames
            writer = sqlite3.connect(str(db))
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT)")
            writer.execute("INSERT INTO items VALUES ('k1', 'checkpointed')")
            writer.commit()
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            # Write k2 into -wal without checkpointing into main DB
            writer.execute("INSERT INTO items VALUES ('k2', 'in_wal_only')")
            writer.commit()
            try:
                self.assertTrue(wal.exists() and wal.stat().st_size > 0)
                self.assertTrue(shm.exists() and shm.stat().st_size > 0)

                # Tier 2: Even with tiny max_bytes=1 (simulating >256 MiB), active WAL with -shm
                # opens zero-copy via ?mode=ro without calling shutil.copyfile and sees both k1 & k2!
                with mock.patch("agent_confluo.parsers.common.shutil.copyfile", side_effect=AssertionError("must not copy")):
                    with open_third_party_sqlite_ro_with_state(db, max_bytes=1) as (con, is_degraded):
                        self.assertIsNotNone(con)
                        self.assertFalse(is_degraded)
                        assert con is not None
                        rows = sorted(r[0] for r in con.execute("SELECT id FROM items").fetchall())
                        self.assertEqual(rows, ["k1", "k2"])

                # Snapshot DB + WAL before closing writer to simulate orphan WAL (no -shm) after crash
                orphan_dir = root / "orphan"
                orphan_dir.mkdir()
                orphan_db = orphan_dir / "statev2.sqlite"
                orphan_wal = orphan_dir / "statev2.sqlite-wal"
                shutil.copyfile(db, orphan_db)
                shutil.copyfile(wal, orphan_wal)
            finally:
                writer.close()

            # Tier 4: Oversized orphan WAL (sz > max_bytes, -wal present, NO -shm, NO -journal)
            # degrades to immutable=1 reading main DB (k1) and flags is_degraded=True!
            with open_third_party_sqlite_ro_with_state(orphan_db, max_bytes=1) as (con_deg, is_degraded):
                self.assertIsNotNone(con_deg)
                self.assertTrue(is_degraded)
                assert con_deg is not None
                rows_deg = sorted(r[0] for r in con_deg.execute("SELECT id FROM items").fetchall())
                self.assertEqual(rows_deg, ["k1"])

            # Tier 2 broken -shm fallback: corrupt/unreadable -shm triggers OperationalError on probe
            # and transparently falls back to Tier 3 temp copy (when sz <= max_bytes) seeing k1 + k2!
            broken_shm = orphan_dir / "statev2.sqlite-shm"
            broken_shm.write_bytes(b"\xff" * 4096)
            with open_third_party_sqlite_ro_with_state(orphan_db, max_bytes=10 * 1024 * 1024) as (con_fb, deg_fb):
                self.assertIsNotNone(con_fb)
                self.assertFalse(deg_fb)
                assert con_fb is not None
                rows_fb = sorted(r[0] for r in con_fb.execute("SELECT id FROM items").fetchall())
                self.assertEqual(rows_fb, ["k1", "k2"])
            broken_shm.unlink()

            # Active rollback -journal + oversized MUST NEVER use immutable=1 -> yields (None, False)
            j_dir = root / "journal"
            j_dir.mkdir()
            j_db = j_dir / "rollback.sqlite"
            shutil.copyfile(orphan_db, j_db)
            j_db.with_name(f"{j_db.name}-journal").write_bytes(b"\xd9\xd5\x05\xf9" + b"\x00" * 512)
            with open_third_party_sqlite_ro_with_state(j_db, max_bytes=1) as (con_j, deg_j):
                self.assertIsNone(con_j)
                self.assertFalse(deg_j)

    # ------------------------------------------------------------------
    # Layer 2: Hard-reject auth/pairing/device/credential/token & context_transfers
    # ------------------------------------------------------------------
    def test_t3_table_filter_excludes_auth_and_context_transfers_with_full_titles(self) -> None:
        self.assertFalse(_is_eligible_table("auth_sessions"))
        self.assertFalse(_is_eligible_table("auth_pairing_links"))
        self.assertFalse(_is_eligible_table("auth_connect_devices"))
        self.assertFalse(_is_eligible_table("device_sessions"))
        self.assertFalse(_is_eligible_table("user_token_sessions"))
        self.assertFalse(_is_eligible_table("credential_store_sessions"))
        self.assertFalse(_is_eligible_table("orchestration_v2_projection_context_transfers"))
        self.assertTrue(_is_eligible_table("orchestration_v2_projection_threads"))
        self.assertTrue(_is_eligible_table("orchestration_v2_projection_provider_threads"))
        self.assertTrue(_is_eligible_table("orchestration_v2_projection_provider_sessions"))
        self.assertTrue(_is_eligible_table("orchestration_v2_projection_nodes"))

        with tempfile.TemporaryDirectory() as td:
            t3_db = Path(td) / "statev2.sqlite"
            con = sqlite3.connect(str(t3_db))
            con.executescript(
                """
                CREATE TABLE auth_sessions (session_id TEXT, subject TEXT);
                CREATE TABLE auth_pairing_links (session_id TEXT, token TEXT);
                CREATE TABLE orchestration_v2_projection_context_transfers (
                    context_transfer_id TEXT, source_thread_id TEXT, target_thread_id TEXT, payload_json TEXT
                );
                CREATE TABLE orchestration_v2_projection_threads (
                    thread_id TEXT, title TEXT, payload_json TEXT
                );
                CREATE TABLE orchestration_v2_projection_provider_threads (
                    provider_thread_id TEXT, thread_id TEXT, provider_session_id TEXT, payload_json TEXT
                );
                """
            )
            auth_uuid = "23ac4737-615b-4c55-b000-000000000001"
            ct_uuid = "23ac4737-615b-4c55-b000-000000000002"
            imp_uuid = "23ac4737-615b-4c55-b000-000000000003"
            real_tid = "23ac4737-615b-4c55-b000-000000000010"
            real_psid = "23ac4737-615b-4c55-b000-000000000011"

            con.execute("INSERT INTO auth_sessions VALUES (?, 'owner')", (auth_uuid,))
            con.execute("INSERT INTO auth_pairing_links VALUES (?, 'tok')", (auth_uuid,))
            con.execute(
                "INSERT INTO orchestration_v2_projection_context_transfers VALUES ('ct1', ?, ?, '{}')",
                (ct_uuid, f"import:codex:{imp_uuid}"),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, 'Native Imported', '{\"importedTranscripts\":true}')",
                (f"import:codex:{imp_uuid}",),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_threads VALUES (?, 'Real T3 Task Title', '{}')",
                (real_tid,),
            )
            con.execute(
                "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?, ?, ?, '{}')",
                (real_psid, real_tid, real_psid),
            )
            con.commit()
            con.close()

            st = load_t3_session_state([t3_db])
            self.assertTrue(st.db_present)
            self.assertTrue(st.opened_ok)
            self.assertTrue(st.authoritative)
            self.assertNotIn(auth_uuid, st.mapping)
            self.assertNotIn(ct_uuid, st.mapping)
            self.assertNotIn(imp_uuid, st.mapping)
            self.assertEqual(st.mapping.get(real_tid), "Real T3 Task Title")
            self.assertEqual(st.mapping.get(real_psid), "Real T3 Task Title")
            self.assertTrue(all(bool(v) for v in st.mapping.values()))

            # Backwards-compatible wrapper still returns (True, mapping)
            det, legacy_map = load_t3_session_map([t3_db])
            self.assertTrue(det)
            self.assertEqual(legacy_map, st.mapping)

    # ------------------------------------------------------------------
    # Layer 3: Transient read failure & degraded read anti-washout
    # ------------------------------------------------------------------
    def test_transient_read_failure_and_degraded_read_prevent_t3_washout(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            pi_dir = root / "pi" / "sessions" / "proj"
            pi_dir.mkdir(parents=True)

            cdx_orig_sid = "aaaa0000-0000-0000-0000-000000000001"
            cdx_map_sid = "aaaa0000-0000-0000-0000-000000000002"
            pi_uuid = "bbbb0000-0000-0000-0000-000000000001"
            pi_sid_prefixed = f"2026-12-26T10-00-00_{pi_uuid}"
            pi_new_uuid = "bbbb0000-0000-0000-0000-000000000002"

            # Codex #1: originator='T3 Code' (self-attributed)
            f_cdx1 = cdx_dir / f"rollout-1-{cdx_orig_sid}.jsonl"
            f_cdx1.write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": _iso(now - 300), "type": "session_meta", "payload": {"id": cdx_orig_sid, "originator": "T3 Code"}}),
                        json.dumps({"timestamp": _iso(now - 295), "type": "token_usage_record", "payload": {"response_id": "c1", "usage": {"input_tokens": 2000, "cached_input_tokens": 1500, "output_tokens": 100}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Codex #2: normal originator, attributed via T3 statev2.sqlite
            f_cdx2 = cdx_dir / f"rollout-2-{cdx_map_sid}.jsonl"
            f_cdx2.write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": _iso(now - 280), "type": "session_meta", "payload": {"id": cdx_map_sid, "originator": "Codex"}}),
                        json.dumps({"timestamp": _iso(now - 275), "type": "token_usage_record", "payload": {"response_id": "c2", "usage": {"input_tokens": 2000, "cached_input_tokens": 1500, "output_tokens": 100}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Pi #1 (prefixed UUID) and Pi #2 (initially native, later promoted under degraded read)
            (pi_dir / f"{pi_sid_prefixed}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": pi_sid_prefixed, "cwd": "/tmp/p"}),
                        json.dumps({"type": "message", "id": "pm1", "timestamp": _iso(now - 250), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 500, "cacheRead": 2000, "output": 100, "cost": {"total": 0.01}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (pi_dir / f"{pi_new_uuid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": pi_new_uuid, "cwd": "/tmp/p"}),
                        json.dumps({"type": "message", "id": "pm2", "timestamp": _iso(now - 240), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 500, "cacheRead": 2000, "output": 100, "cost": {"total": 0.01}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            t3_db = root / "statev2.sqlite"
            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, title TEXT, payload_json TEXT)")
            tcon.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, 'Codex Mapped', '{}')", (cdx_map_sid,))
            tcon.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, 'Pi Prefixed', '{}')", (pi_uuid,))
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
            snap0 = build_live_snapshot(store, rng="7d", now_ts=now, include_turns=False)
            self.assertTrue(snap0["installed"]["T3"])
            by_id0 = {s["rawId"]: s["client"] for s in snap0["sessions"]}
            self.assertEqual(by_id0[cdx_orig_sid], "t3")
            self.assertEqual(by_id0[cdx_map_sid], "t3")
            self.assertEqual(by_id0[pi_sid_prefixed], "t3")
            self.assertEqual(by_id0[pi_new_uuid], "native")

            # Case A: Transient read failure (db_present=True, opened_ok=False) + file append -> ZERO washout!
            with f_cdx2.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps({"timestamp": _iso(now - 200), "type": "token_usage_record", "payload": {"response_id": "c2_app", "usage": {"input_tokens": 2500, "cached_input_tokens": 2000, "output_tokens": 120}}})
                    + "\n"
                )
            st2 = f_cdx2.stat()
            os.utime(f_cdx2, ns=(st2.st_atime_ns, st2.st_mtime_ns + 2_000_000_000))
            with mock.patch(
                "agent_confluo.cache.load_t3_session_state",
                return_value=T3LoadResult(db_present=True, opened_ok=False, authoritative=False, mapping={}),
            ):
                # Test BOTH warm store and cold-restarted store under transient read failure
                store.sync()
                cold_fail = TelemetryStore(
                    cache_dir=root / "cache",
                    agy_root=root / "no_agy",
                    codex_root=root / "codex",
                    claude_root=root / "no_cl",
                    pi_root=root / "pi",
                    t3_db_paths=[t3_db],
                )
                cold_fail.sync()

            snap_fail = build_live_snapshot(cold_fail, rng="7d", now_ts=now, include_turns=False)
            self.assertTrue(snap_fail["installed"]["T3"])
            by_id_fail = {s["rawId"]: s["client"] for s in snap_fail["sessions"]}
            self.assertEqual(by_id_fail[cdx_orig_sid], "t3")
            self.assertEqual(by_id_fail[cdx_map_sid], "t3")
            self.assertEqual(by_id_fail[pi_sid_prefixed], "t3")

            # Case B: Degraded read (opened_ok=True, authoritative=False) with partial map -> additive only, NO revoke!
            with mock.patch(
                "agent_confluo.cache.load_t3_session_state",
                return_value=T3LoadResult(
                    db_present=True,
                    opened_ok=True,
                    authoritative=False,
                    mapping={pi_new_uuid: "Pi Degraded Add"},
                ),
            ):
                cold_fail.sync()
            snap_deg = build_live_snapshot(cold_fail, rng="7d", now_ts=now, include_turns=False)
            by_id_deg = {s["rawId"]: s["client"] for s in snap_deg["sessions"]}
            self.assertEqual(by_id_deg[pi_new_uuid], "t3")       # Added!
            self.assertEqual(by_id_deg[cdx_map_sid], "t3")       # NOT revoked!
            self.assertEqual(by_id_deg[pi_sid_prefixed], "t3")   # NOT revoked!

            # Case C: Genuine T3 uninstall (db deleted) -> DB-mapped rows revoke to 'native',
            # while self-attributed originator='T3 Code' stays 't3' in SQLite and installed['T3'] == False!
            t3_db.unlink()
            cold_fail.sync()
            snap_del = build_live_snapshot(cold_fail, rng="7d", now_ts=now, include_turns=False)
            self.assertFalse(snap_del["installed"]["T3"])
            by_id_del = {s["rawId"]: s["client"] for s in snap_del["sessions"]}
            self.assertEqual(by_id_del[cdx_orig_sid], "t3")      # Self-attributed via originator='T3 Code'!
            self.assertEqual(by_id_del[cdx_map_sid], "native")   # Revoked!
            self.assertEqual(by_id_del[pi_sid_prefixed], "native")

    # ------------------------------------------------------------------
    # Layer 4: Automatic zero-rescan self-healing of washed-out index.sqlite
    # ------------------------------------------------------------------
    def test_self_healing_washed_out_index_sqlite_without_jsonl_rescan(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cdx_dir = root / "codex" / "sessions" / "2026" / "12"
            cdx_dir.mkdir(parents=True)
            cl_dir = root / "claude" / "projects" / "proj-heal"
            cl_dir.mkdir(parents=True)
            pi_dir = root / "pi" / "sessions" / "proj-heal"
            pi_dir.mkdir(parents=True)

            cdx_orig_sid = "cccc0000-0000-0000-0000-000000000001"
            cdx_child_sid = "cccc0000-0000-0000-0000-000000000002"
            cl_root_sid = "dddd0000-0000-0000-0000-000000000001"
            cl_sub_sid = "agent-sub-01"
            pi_uuid = "eeee0000-0000-0000-0000-000000000001"
            pi_prefixed = f"2026-12-26T12-00-00_{pi_uuid}"

            # Codex parent (originator='T3 Code') + Codex spawned child (linked via parent_thread_id)
            (cdx_dir / f"rollout-p-{cdx_orig_sid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": _iso(now - 600), "type": "session_meta", "payload": {"id": cdx_orig_sid, "originator": "T3 Code"}}),
                        json.dumps({"timestamp": _iso(now - 595), "type": "token_usage_record", "payload": {"response_id": "cp1", "usage": {"input_tokens": 3000, "cached_input_tokens": 2000, "output_tokens": 100}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (cdx_dir / f"rollout-c-{cdx_child_sid}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"timestamp": _iso(now - 590), "type": "session_meta", "payload": {"id": cdx_child_sid, "originator": "Codex", "source": {"subagent": {"thread_spawn": {"parent_thread_id": cdx_orig_sid}}}}}),
                        json.dumps({"timestamp": _iso(now - 585), "type": "token_usage_record", "payload": {"response_id": "cc1", "usage": {"input_tokens": 1500, "cached_input_tokens": 1000, "output_tokens": 80}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Claude root + subagent child
            (cl_dir / f"{cl_root_sid}.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": cl_root_sid, "requestId": "rq_r", "timestamp": _iso(now - 500), "message": {"id": "mr1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 300, "cache_read_input_tokens": 3000, "output_tokens": 120}, "content": [{"type": "text", "text": "ok"}]}}) + "\n",
                encoding="utf-8",
            )
            sub_dir = cl_dir / cl_root_sid / "subagents"
            sub_dir.mkdir(parents=True)
            (sub_dir / f"{cl_sub_sid}.jsonl").write_text(
                json.dumps({"type": "assistant", "sessionId": cl_root_sid, "isSidechain": True, "requestId": "rq_s", "timestamp": _iso(now - 490), "message": {"id": "ms1", "role": "assistant", "model": "claude-sonnet-4-6", "usage": {"input_tokens": 200, "cache_read_input_tokens": 1500, "output_tokens": 90}, "content": [{"type": "text", "text": "sub"}]}}) + "\n",
                encoding="utf-8",
            )
            # Pi prefixed UUID session
            (pi_dir / f"{pi_prefixed}.jsonl").write_text(
                "\n".join(
                    [
                        json.dumps({"type": "session", "id": pi_prefixed, "cwd": "/tmp/p"}),
                        json.dumps({"type": "message", "id": "ph1", "timestamp": _iso(now - 450), "message": {"role": "assistant", "provider": "anthropic", "model": "claude-sonnet-4-6", "usage": {"input": 400, "cacheRead": 3000, "output": 100, "cost": {"total": 0.01}}}}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            t3_db = root / "statev2.sqlite"
            tcon = sqlite3.connect(str(t3_db))
            tcon.execute("CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, title TEXT, payload_json TEXT)")
            tcon.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, 'Healed Claude Thread', '{}')", (cl_root_sid,))
            tcon.execute("INSERT INTO orchestration_v2_projection_threads VALUES (?, 'Healed Pi Thread', '{}')", (pi_uuid,))
            tcon.commit()
            tcon.close()

            store1 = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[t3_db],
            )
            store1.sync()
            store1.close()

            # Simulate the real production washout incident:
            # 1) All sessions & calls wiped to 'native'
            # 2) Legacy DB has NO __meta__:t3_reconcile yet, while __meta__:aux_sig ALREADY matches untouched statev2.sqlite!
            wcon = sqlite3.connect(str(store1.db_path))
            wcon.execute("UPDATE sessions SET client = 'native'")
            wcon.execute("UPDATE calls SET client = 'native'")
            wcon.execute("DELETE FROM indexed_files WHERE file_path = ?", (_META_T3_RECONCILE,))
            wcon.commit()
            wcon.close()

            # Restart Confluo with ZERO changes to statev2.sqlite and ZERO changes to JSONL files
            store_healed = TelemetryStore(
                cache_dir=root / "cache",
                agy_root=root / "no_agy",
                codex_root=root / "codex",
                claude_root=root / "claude",
                pi_root=root / "pi",
                t3_db_paths=[t3_db],
            )
            res_heal = store_healed.sync()
            self.assertEqual(res_heal["parsedFiles"], 0, "Self-healing must NOT reparse untouched JSONL files")
            self.assertTrue(res_heal["t3Detected"])

            # Verify every washed-out main session, child subagent, and call row was healed back to 't3'
            rcon = store_healed._connect(readonly=True)
            try:
                sess_clients = {
                    (str(r[0]), str(r[1])): str(r[2])
                    for r in rcon.execute("SELECT platform, session_id, client FROM sessions").fetchall()
                }
                call_clients = {
                    (str(r[0]), str(r[1])): str(r[2])
                    for r in rcon.execute("SELECT platform, session_id, client FROM calls").fetchall()
                }
                meta_t3 = rcon.execute(
                    "SELECT rate_limit_json FROM indexed_files WHERE file_path = ?",
                    (_META_T3_RECONCILE,),
                ).fetchone()
            finally:
                rcon.close()

            expected_healed = [
                ("Codex", cdx_orig_sid),
                ("Codex", cdx_child_sid),
                ("Claude Code", cl_root_sid),
                ("Claude Code", cl_sub_sid),
                ("Pi", pi_prefixed),
            ]
            for pk in expected_healed:
                self.assertEqual(sess_clients.get(pk), "t3", f"Session {pk} failed to self-heal")
                self.assertEqual(call_clients.get(pk), "t3", f"Calls for {pk} failed to self-heal")
            self.assertIsNotNone(meta_t3)

            snap_healed = build_live_snapshot(store_healed, rng="7d", now_ts=now, include_turns=False)
            self.assertTrue(snap_healed["installed"]["T3"])

            # Next warm sync hits zero-SQLite fast path (0 DB connects!)
            with mock.patch.object(store_healed, "_connect", side_effect=AssertionError("warm sync must be zero-SQLite")):
                res_warm = store_healed.sync()
            self.assertEqual(res_warm["parsedFiles"], 0)


if __name__ == "__main__":
    unittest.main()
