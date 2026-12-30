"""Regression tests for Wave 1 snapshot and sync behavior."""

import http.client
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from unittest.mock import patch

from agent_confluo import aggregator, server
from agent_confluo.cache import TelemetryStore
from agent_confluo.parsers.t3_code import t3_db_paths_signature


class Wave1Tests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = root = Path(tmp.name)
        self.t3 = root / "state.sqlite"
        self.store = TelemetryStore(
            cache_dir=root / "cache", agy_root=root / "agy", codex_root=root / "codex",
            claude_root=root / "claude", pi_root=root / "pi", skydive_root=root / "sky",
            t3_db_paths=[self.t3],
        )
        self.addCleanup(self.store.close)

    def test_sqlite_sidecars_and_direct_skydive_changes(self):
        store = self.store
        sky = self.root / "sky/Tasks/task/primary.sqlite3"
        sky.parent.mkdir(parents=True)
        for db in (sky, self.t3):
            with closing(sqlite3.connect(db)) as con:
                con.execute("CREATE TABLE sample (n INTEGER)")
        store.sync()
        rev = store.aux_revision

        def signatures():
            return store._aux_metadata_signature(), t3_db_paths_signature([self.t3])[1]

        base = signatures()
        wal, shm, journal = (Path(str(self.t3) + suffix) for suffix in ("-wal", "-shm", "-journal"))
        wal.touch()
        shm.write_bytes(b"reader")
        journal.touch()
        self.assertEqual(signatures(), base)
        store.sync()
        self.assertEqual(store.aux_revision, rev)
        journal.write_bytes(b"rollback")
        for before, after in zip(base, signatures()):
            self.assertNotEqual(before, after)
        journal.unlink()
        self.assertEqual(signatures(), base)
        wal.write_bytes(b"frames")
        live = signatures()
        os.utime(shm, (1, 1))
        self.assertEqual(signatures(), live)
        shm.unlink()
        for before, after in zip(live, signatures()):
            self.assertNotEqual(before, after)
        wal.unlink()
        os.utime(self.t3, (2, 2))
        store.sync()
        self.assertEqual(store.aux_revision, rev)
        with closing(sqlite3.connect(sky)) as con:
            con.execute("INSERT INTO sample VALUES (1)")
            con.commit()
        store.sync()
        self.assertEqual(store.aux_revision, rev + 1)
        store.sync()
        self.assertEqual(store.aux_revision, rev + 1)

    def _write_transcript(self):
        path = self.root / "agy/brain/c1/.system_generated/logs/transcript.jsonl"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(dict(
            type="PLANNER_RESPONSE", step_index=1, created_at=datetime.now(timezone.utc).isoformat(),
            model="gemini-4-neon", input_tokens=1000, output_tokens=100,
        )) + "\n", encoding="utf-8")

    def test_title_only_preserves_activity_and_unrelated_dimensions(self):
        self._write_transcript()
        s = self.store
        s.sync()
        with closing(sqlite3.connect(self.root / "agy/conversation_summaries.db")) as con:
            con.execute("CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, "
                        "preview TEXT, parent_conversation_id TEXT, workspace_uris TEXT, agent_name TEXT)")
            con.execute("INSERT INTO conversation_summaries VALUES ('c1','Renamed','','','','')")
            con.commit()
        s._annual_activity_cache[(1, "all")] = sentinel = object()
        s._annual_pf_sql_cache[("Antigravity",)] = sentinel
        s._codex_sids_cache = sentinel
        pfs, clients, floor = s.platform_revisions.copy(), s.client_revisions.copy(), s._dim_rev_floor
        s.sync()
        with closing(s._connect(readonly=True)) as con:
            self.assertEqual(con.execute("SELECT title FROM sessions WHERE session_id='c1'").fetchone()[0], "Renamed")
        pfs["Antigravity"] += 1
        self.assertEqual(s.platform_revisions, pfs)
        self.assertGreater(s.revision, clients["native"])
        clients.update(all=s.revision, native=s.revision)
        self.assertEqual(s.client_revisions, clients)
        self.assertEqual(s._dim_rev_floor, floor)
        for client in ("all", "native", "t3"):
            key = ("Antigravity", client)
            self.assertEqual(s.platform_client_revisions[key], s.revision)
            self.assertEqual(s._pf_dim_floor[key], s.revision)
        self.assertIs(s._annual_activity_cache[(1, "all")], sentinel)
        self.assertIs(s._annual_pf_sql_cache[("Antigravity",)], sentinel)
        self.assertIs(s._codex_sids_cache, sentinel)

    def test_reconcile_and_failed_publication(self):
        s = self.store
        s.sync()
        s.platform_revisions["other"] = 7
        pfs = s.platform_revisions.copy()
        epoch, meta, aux = s.db_epoch, s.meta_revision, s.aux_revision
        s._codex_sids_cache = marker = object()
        self._write_transcript()

        def fail_after_commit():
            self.assertTrue(s.wait_for_inproc_write(timeout=0))
            self.assertFalse(s._inproc_write_done.is_set())
            self.assertFalse(s.reconcile_external_db_gen(s._last_db_gen + 1))
            self.assertIs(s._codex_sids_cache, marker)
            raise RuntimeError("publication interrupted")

        with patch.object(s, "_bump_inproc_db_write_seq", side_effect=fail_after_commit):
            with self.assertRaisesRegex(RuntimeError, "publication interrupted"):
                s.sync()
        self.assertFalse(s.wait_for_inproc_write())
        self.assertTrue(s._inproc_write_done.is_set())
        self.assertTrue(s.reconcile_external_db_gen(s._last_db_gen + 1))
        self.assertIsNone(s._codex_sids_cache)
        self.assertEqual(s.platform_revisions, {p: v + 1 for p, v in pfs.items()})
        self.assertEqual((s.db_epoch, s.meta_revision, s.aux_revision), (epoch + 1, meta + 1, aux + 1))

    def test_coherent_snapshot_skips_all_pending_writes(self):
        s = self.store
        fit = {}
        snap = {"meta": {"revision": 1}}
        result = (snap, [("annual", 1)], {"fit": 2}, 4, {"turn": 3}, ("sig",))
        with (
            patch.object(s, "get_snapshot_state", side_effect=[(1, 0, 4), (2, 0, 5)]),
            patch.object(aggregator, "_build_live_snapshot_attempt", return_value=result) as build,
            patch.object(aggregator, "_put_cached_annual_activity_safe") as annual,
            patch.object(s, "put_cached_turns_ver") as turns,
        ):
            self.assertIs(aggregator.build_live_snapshot(s, mod_fit_cache=fit), snap)
        build.assert_called_once()
        annual.assert_not_called()
        turns.assert_not_called()
        self.assertEqual(fit, {})

    def test_unpublished_generation_waits_before_retry(self):
        s = self.store
        s.sync()
        self._write_transcript()
        committed = threading.Event()
        reader_waiting = threading.Event()
        bump = s._bump_inproc_db_write_seq
        wait = s._inproc_write_done.wait

        def pause_publication():
            committed.set()
            self.assertTrue(reader_waiting.wait(5))
            return bump()

        def wait_for_writer(timeout):
            self.assertTrue(s._inproc_write_inflight)
            reader_waiting.set()
            return wait(timeout)

        with (
            patch.object(s, "_bump_inproc_db_write_seq", side_effect=pause_publication),
            patch.object(s._inproc_write_done, "wait", side_effect=wait_for_writer) as waiter,
            patch.object(s, "reconcile_external_db_gen") as reconcile,
            ThreadPoolExecutor(max_workers=1) as executor,
        ):
            writer = executor.submit(s.sync)
            self.assertTrue(committed.wait(5))
            snap = aggregator.build_live_snapshot(s)
            writer.result(timeout=5)
        self.assertEqual(snap["meta"]["revision"], s.revision)
        waiter.assert_called_once_with(0.3)
        reconcile.assert_not_called()
        self.assertTrue(s._inproc_write_done.is_set())

    def test_prefetch_http_yields_without_sync_or_active_range_change(self):
        ctx = server.ConfluoContext(self.store)
        with (
            ThreadingHTTPServer(("127.0.0.1", 0), server._make_handler(ctx)) as srv,
            patch.object(ctx, "interactive_request") as interactive,
            patch.object(ctx, "yield_for_interactive") as pause,
            patch.object(ctx, "ensure_fresh_logs") as sync,
            patch.object(ctx, "get_snapshot_entry", wraps=ctx.get_snapshot_entry) as entry,
            patch.object(server, "_invoke_build_live_snapshot", return_value={}),
            closing(http.client.HTTPConnection(*srv.server_address, timeout=5)) as conn,
        ):
            ctx.bound_port = srv.server_port
            thread = threading.Thread(target=srv.handle_request, daemon=True)
            thread.start()
            conn.request("GET", "/api/snapshot?rng=30d", headers={"X-Confluo-Prefetch": "1"})
            response = conn.getresponse()
            self.assertEqual(response.status, 200, response.read())
            thread.join(5)
            interactive.assert_not_called()
            sync.assert_not_called()
            pause.assert_called_once_with(max_wait_sec=2.0)
            self.assertTrue(entry.call_args.kwargs["skip_sync"])
            self.assertFalse(entry.call_args.kwargs["update_active_rng"])
            self.assertEqual(ctx._last_active_rng, "7d")

    @unittest.skipUnless(hasattr(time, "tzset"), "requires tzset")
    def test_hour_slots_match_localtime(self):
        self.addCleanup(time.tzset)
        start = int(datetime(2026, 9, 20, tzinfo=timezone.utc).timestamp())
        end = start + 30 * 86400
        original = time.localtime
        for zone, dst in (("Asia/Kathmandu", False), ("Australia/Lord_Howe", True),
                          ("Pacific/Chatham", True)):
            with self.subTest(zone=zone), patch.dict(os.environ, TZ=zone):
                time.tzset()
                with patch.object(time, "localtime", wraps=original) as local:
                    slot = aggregator._hour_slot_lookup(start, end)
                    for q in range(start, end, 900):
                        for ts in (q, q + 0.125, q + 899.875):
                            self.assertEqual(slot(ts), original(ts).tm_hour >> 1)
                    self.assertEqual(local.call_count, 2880 if dst else 0)
