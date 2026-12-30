"""Lossless conversation decoding and incremental title synchronization."""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from agent_confluo import cache
from agent_confluo.parsers import antigravity as agy
from tests.test_wave_a_fixes import (
    _make_gen_metadata_blob, _make_step_meta_blob, _make_step_payload_thinking_end,
)


def _gm(idx, tokens=100):
    return _make_gen_metadata_blob(
        uncached_in=300, cache_read=50, output_tokens=tokens, ttft_sec=1, stream_sec=4,
        last_step_index=11 if idx == 11 else idx - 1, request_id=f"req-{idx}", retry_count=int(idx == 12),
    )


def _meta(idx, origin="fork", drift=0):
    t = 1_800_000_000 + idx * 10
    return _make_step_meta_blob(t1=t, t6=t + 1 + drift, t7=t + 5 + drift,
                                response_id=f"resp-{idx}", origin_cid=origin)


def _conversation(path, drift=0):
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE gen_metadata(idx INTEGER PRIMARY KEY, data BLOB)")
        db.execute("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB)")
        for i in range(1, 101):
            db.execute("INSERT INTO gen_metadata VALUES (?, ?)", (i, _gm(i)))
            db.execute("INSERT INTO steps VALUES (?, ?, ?, ?)",
                       (i, 23 if i == 15 else 1, _meta(i, drift=drift), _make_step_payload_thinking_end(2)))
        db.execute("INSERT INTO steps VALUES (110, 23, ?, NULL)", (_meta(110),))
        db.commit()


def _read(path):
    return agy._load_conv_db_metadata(path, include_step_ts=True, include_checkpoint_steps=True)


class Wave2Tests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "conv.db"
        agy.clear_conv_decode_cache()
        self.addCleanup(agy.clear_conv_decode_cache)

    def test_historical_edits_and_l1_copy_isolation(self):
        _conversation(self.db)
        first = _read(self.db)
        first[0][12][-1]["origin_cid"] = "caller"
        first[1].clear()
        first[2].clear()
        first[3][15].clear()
        with patch.object(agy, "open_third_party_sqlite_ro_with_state", wraps=agy.open_third_party_sqlite_ro_with_state) as opened:
            hit = _read(self.db)
            opened.assert_not_called()
            self.assertIs(hit[0][12][-1], hit[1][11])
            self.assertEqual(hit[1][11]["origin_cid"], "fork")
            self.assertIn(12, hit[2])
            self.assertTrue(hit[3][15]["is_checkpoint_step"])
            self.assertTrue(hit[3][110]["is_checkpoint_step"])
            other = agy._load_conv_db_metadata(self.db, extra_step_indices={11})
            opened.assert_called_once()
            self.assertFalse(other[2])
            self.assertIn(11, other[3])
            self.assertNotIn("is_checkpoint_step", other[3][15])
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE gen_metadata SET data=? WHERE idx=10", (_gm(10, 777),))
            db.execute("UPDATE steps SET metadata=?, step_payload=? WHERE idx=12",
                       (_meta(12, "edited"), _make_step_payload_thinking_end(3)))
            db.execute("DELETE FROM gen_metadata WHERE idx=25")
            db.execute("DELETE FROM steps WHERE idx=25")
            db.execute("INSERT INTO gen_metadata VALUES (101, ?)", (_gm(101),))
            db.execute("INSERT INTO steps VALUES (101, 1, ?, NULL)", (_meta(101),))
            db.commit()
        with patch.object(agy, "_decode_gen_metadata_blob", wraps=agy._decode_gen_metadata_blob) as decode:
            warm = _read(self.db)
            self.assertEqual(decode.call_count, 2)
        self.assertEqual(warm[0][10][0]["output_tokens"], 777)
        self.assertEqual([r["origin_cid"] for r in warm[0][12]], ["edited", "edited"])
        self.assertEqual(warm[0][12][-1]["thinking_end_sec"], 3)
        self.assertEqual(warm[0][12][-1]["response_id"], "resp-12")
        self.assertNotIn(25, warm[0])
        self.assertIn(101, warm[0])
        agy.clear_conv_decode_cache()
        self.assertEqual(warm, _read(self.db))
        # Change payload only, with no change in row count or GM bytes.
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE steps SET step_payload=? WHERE idx=12", (_make_step_payload_thinking_end(4),))
            db.commit()
        self.assertEqual(_read(self.db)[0][12][-1]["thinking_end_sec"], 4)

    def test_drift_never_mutates_shared_decodes(self):
        _conversation(self.db, drift=8)
        bad = _read(self.db)[0][12][-1]
        fields = ("ttft_sec", "stream_sec", "thinking_end_sec")
        self.assertEqual([bad[k] for k in fields], [None] * 3)
        normal = self.root / "normal.db"
        _conversation(normal)
        with patch.object(agy, "_decode_gen_metadata_blob", wraps=agy._decode_gen_metadata_blob) as decode:
            good = _read(normal)[0][12][-1]
            decode.assert_not_called()
        self.assertEqual([good[k] for k in fields], [1, 4, 2])

    def test_missing_step_fallback_replayed(self):
        _conversation(self.db)
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("DELETE FROM steps WHERE idx=1")
            db.execute("INSERT INTO steps VALUES (0, 1, ?, NULL)", (_meta(0),))
            db.commit()
        self.assertEqual(_read(self.db)[2][0], 1_800_000_000)
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE steps SET metadata=? WHERE idx=0", (_meta(42),))
            db.commit()
        self.assertEqual(_read(self.db)[2][0], 1_800_000_420)

    def _titles(self, root, count):
        root.mkdir(exist_ok=True)
        path = root / "conversation_summaries.db"
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, "
                       "preview TEXT, parent_conversation_id TEXT, workspace_uris TEXT, agent_name TEXT)")
            db.executemany("INSERT INTO conversation_summaries VALUES (?, ?, '', '', '', '')",
                           [(f"a{i}", f"Title {i}") for i in range(count)])
            db.commit()
        return path

    def test_empty_wal_and_shm_mtime(self):
        path = self._titles(self.root, 1)
        wal, shm = Path(str(path) + "-wal"), Path(str(path) + "-shm")
        base = agy.agy_file_stat_sig(path)
        with patch.object(agy, "open_third_party_sqlite_ro", wraps=agy.open_third_party_sqlite_ro) as opened:
            self.assertIn("a0", agy.load_agy_titles(self.root))
            wal.touch()
            shm.write_bytes(b"reader")
            os.utime(wal, (2_000_000_000, 2_000_000_000))
            self.assertEqual(agy.agy_file_stat_sig(path), base)
            agy.load_agy_titles(self.root)
            opened.assert_called_once()
            wal.write_bytes(b"non-empty")
            self.assertNotEqual(agy.agy_file_stat_sig(path), base)
            agy.load_agy_titles(self.root)
            self.assertEqual(opened.call_count, 2)
            os.utime(shm, (2, 2))
            agy.load_agy_titles(self.root)
            self.assertEqual(opened.call_count, 2)

    def test_title_sql_diff_and_new_session(self):
        root = self.root
        titles = self._titles(root / "agy", 100)
        index = root / "codex/session_index.jsonl"
        index.parent.mkdir()
        index.write_text("".join(json.dumps(dict(id=f"c{i}", thread_name=f"Codex {i}")) + "\n" for i in range(100)), encoding="utf-8")
        now = datetime.now(timezone.utc).isoformat()

        def transcript(sid):
            path = root / f"agy/brain/{sid}/.system_generated/logs/transcript.jsonl"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps(dict(type="PLANNER_RESPONSE", step_index=1, created_at=now,
                                            model="gemini-4-neon", input_tokens=1000, output_tokens=100)) + "\n", encoding="utf-8")

        transcript("a1")
        rollout = root / "codex/sessions/2026/12/01/rollout-test.jsonl"
        rollout.parent.mkdir(parents=True)
        rollout.write_text(json.dumps(dict(type="session_meta", timestamp=now, payload={"id": "c1"})) + "\n", encoding="utf-8")
        store = cache.TelemetryStore(cache_dir=root / "cache", agy_root=root / "agy", codex_root=index.parent,
                                     claude_root=root / "cl", pi_root=root / "pi", skydive_root=root / "sky", t3_db_paths=[])
        self.addCleanup(store.close)
        store.sync()
        self.assertEqual(len(store._last_synced_agy_titles), 100)
        self.assertEqual(len(store._last_synced_codex_titles), 100)
        with closing(sqlite3.connect(titles)) as db:
            db.execute("UPDATE conversation_summaries SET title='Renamed one' WHERE conversation_id='a1'")
            db.commit()
        queries = []
        connect = store._connect

        def traced(**kw):
            con = connect(**kw)
            con.set_trace_callback(queries.append)
            return con

        with patch.object(store, "_connect", side_effect=traced):
            store.sync()
            updates = [q for q in queries if q.strip().startswith("UPDATE sessions")]
            self.assertEqual(len(updates), 1, updates)
            self.assertIn("Renamed one", updates[0])
            queries.clear()
            transcript("a99")
            store.sync()
            self.assertTrue(any("UPDATE sessions SET title" in q and "'a99'" in q for q in queries))
        with closing(connect(readonly=True)) as db:
            self.assertEqual(dict(db.execute("SELECT session_id,title FROM sessions WHERE platform='Antigravity'")),
                             {"a1": "Renamed one", "a99": "Title 99"})
        store.reconcile_external_db_gen(store._last_db_gen + 1)
        self.assertFalse(store._last_synced_agy_titles or store._last_synced_codex_titles or store._last_synced_codex_parents)

    def test_t3_rename_and_rollback_recovery(self):
        root = self.root
        titles = self._titles(root / "agy", 1)
        sid = "agy-t3-session"
        with closing(sqlite3.connect(titles)) as db:
            db.execute("UPDATE conversation_summaries SET conversation_id=?", (sid,))
            db.commit()
        path = root / f"agy/brain/{sid}/.system_generated/logs/transcript.jsonl"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(dict(type="PLANNER_RESPONSE", step_index=1,
                                        created_at=datetime.now(timezone.utc).isoformat(),
                                        model="gemini-4-neon", input_tokens=1000, output_tokens=100)) + "\n", encoding="utf-8")
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("CREATE TABLE threads(id TEXT, session_id TEXT, title TEXT)")
            db.execute("INSERT INTO threads VALUES ('t1', ?, 'Mapped')", (sid,))
            db.commit()
        store = cache.TelemetryStore(cache_dir=root / "cache", agy_root=root / "agy", codex_root=root / "cdx",
                                     claude_root=root / "cl", pi_root=root / "pi", skydive_root=root / "sky",
                                     t3_db_paths=[self.db])
        self.addCleanup(store.close)
        store.sync()
        clients = store.client_revisions.copy()
        with closing(sqlite3.connect(titles)) as db:
            db.execute("UPDATE conversation_summaries SET title='New name'")
            db.commit()
        store.sync()
        clients.update(all=store.revision, t3=store.revision)
        self.assertEqual(store.client_revisions, clients)
        self.assertEqual(store._last_synced_agy_titles[sid], "New name")
        with closing(sqlite3.connect(titles)) as db:
            db.execute("UPDATE conversation_summaries SET title='Retry name'")
            db.commit()
        with patch.object(cache, "_clean_cached_title", side_effect=RuntimeError("interrupted")):
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                store.sync()
        self.assertFalse(store._last_synced_agy_titles)
        store.sync()
        with closing(store._connect(readonly=True)) as db:
            self.assertEqual(tuple(db.execute("SELECT title, client FROM sessions").fetchone()), ("Retry name", "t3"))
        store.close()
        self.assertFalse(store._last_synced_agy_titles)

    def test_row_cache_lru_entry_and_byte_limits(self):
        def add(blob):
            return agy._decode_conv_row("spayload", blob, agy._pb_decode_thinking_end_sec)

        with patch.object(agy, "_CONV_ROW_MAX_ENTRIES", 2):
            add(b"a")
            add(b"bb")
            add(b"a")
            add(b"ccc")
            self.assertEqual([k[2] for k in agy._CONV_ROW_DECODE_CACHE], [1, 3])
        budget = agy._CONV_ROW_BYTES // 2
        agy.clear_conv_decode_cache()
        with patch.object(agy, "_CONV_ROW_MAX_BYTES", budget):
            add(b"a")
            add(b"bb")
            self.assertEqual([k[2] for k in agy._CONV_ROW_DECODE_CACHE], [2])
            self.assertLessEqual(agy._CONV_ROW_BYTES, budget)
            agy._decode_conv_row("gm", _gm(1), agy._decode_gen_metadata_blob)
            self.assertEqual([k[2] for k in agy._CONV_ROW_DECODE_CACHE], [2])
