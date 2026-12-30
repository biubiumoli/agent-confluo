import contextlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from agent_confluo.aggregator import build_live_snapshot, get_session_all_turns
from agent_confluo.cache import TelemetryStore
from agent_confluo.demo_data import build_demo_snapshot
from agent_confluo.parsers.common import has_zstd_decoder, open_jsonl_stream
from agent_confluo.parsers.dsh import default_dsh_sessions_dir, discover_dsh_files, parse_dsh_file, parse_dsh_sqlite
from agent_confluo.themes import _normalize_theme_doc
from agent_confluo.pricing import format_model_label, lookup_rate


def lines(*rows):
    return b"".join(json.dumps(row).encode() + b"\n" for row in rows)


def frame(data):
    # Standard single-segment Zstd frame, one raw block. No compressor dependency.
    return (
        b"\x28\xb5\x2f\xfd\xa0" + len(data).to_bytes(4, "little") + (8 * len(data) + 1).to_bytes(3, "little") + data
    )


class DshTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.root = base / "sessions"
        self.path = self.root / "project/abc/session.v4.jsonl"
        self.path.parent.mkdir(parents=True)
        self.db = self.root / ".segments/sessions.sqlite"
        self.db.parent.mkdir()
        self.store = TelemetryStore(
            cache_dir=base / "cache",
            codex_root=base / "codex",
            pi_root=base / "pi",
            claude_root=base / "claude",
            agy_root=base / "agy",
            t3_db_paths=[],
            dsh_sessions_dir=self.root,
        )
        self.addCleanup(self.store.close)
        self.t = int(time.time() - 60) * 1000
        self.header = dict(
            type="session", id="abc", version=4, createdAt=self.t, cwd="/project", isSeeded=False, delegationDepth=0
        )
        self.usage = dict(
            inputTokens=70, cacheReadTokens=900, cacheWriteTokens=30, outputTokens=120, reasoningTokens=40
        )
        self.msg = self.ev(
            "assistant/message",
            2200,
            usage=self.usage,
            message={"source": {"model": "deepseek-flash"}},
            stream=[dict(type="text-chunks", time0=self.t + 200, dt=[], texts=["hello"])],
        )

    def ev(self, kind, ms, **data):
        return dict(type=kind, time=self.t + ms, data=dict(turn=1, step=1) | data)

    def test_isolated_dsh_home(self):
        with patch.dict(os.environ, DSH_HOME=str(self.root.parent)):
            for opts in (dict(t3_db_paths=[]), dict(codex_root=self.root / "codex")):
                store = TelemetryStore(cache_dir=self.root.parent / next(iter(opts)), **opts)
                self.addCleanup(store.close)
                self.assertEqual(store.dsh_sessions_dir, store.cache_dir / "dsh-sessions")

    def test_theme_defaults(self):
        for mode, colors in (("day", ("#0d8a9c", "#0a6473")), ("night", ("#38d2e6", "#5ce1f0"))):
            theme = _normalize_theme_doc({"mode": mode}, fallback_id="custom", theme_folder=None)
            self.assertEqual((theme["t"], theme["tTx"]), colors)

    def test_incomplete_first_frame(self):
        path = self.path.with_suffix(".jsonl.zstd")
        path.write_bytes(frame(lines(self.header))[:-1])
        with patch("tempfile.TemporaryDirectory", side_effect=AssertionError("unexpected temp file")):
            with open_jsonl_stream(path) as stream:
                self.assertEqual(stream.read(), b"")

    def test_generation_and_readonly(self):
        with patch.dict(os.environ, DSH_HOME=str(self.root.parent)):
            self.assertEqual(default_dsh_sessions_dir(), self.root)
        self.path.write_bytes(lines(self.header, self.msg))
        for name in ("session.jsonl", "session.v3.jsonl", "session.v5.jsonl.tmp", "session.v09.jsonl"):
            self.path.with_name(name).touch()
        for rel in ("~deleting-project/a", "project/abc~deleting-1"):
            directory = self.root / rel
            directory.mkdir(parents=True)
            (directory / "session.jsonl").touch()
        self.assertEqual(list(discover_dsh_files(self.root)), [self.path])
        self.assertEqual(self.store.sync()["totalCalls"], 1)
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        self.path.write_bytes(lines(self.header, self.msg, self.ev("compaction/summary", 3000, usage=self.usage)))
        self.assertEqual(self.store.sync()["totalCalls"], 2)
        self.path.unlink()
        self.assertEqual(self.store.sync()["totalCalls"], 0)

    def test_symlink_refusal(self):
        try:
            self.path.symlink_to(self.root.parent / ".credentials.yaml")
            (self.root / "link").symlink_to(self.root.parent, target_is_directory=True)
        except OSError:
            self.skipTest("symlinks unavailable")
        self.assertFalse(list(discover_dsh_files(self.root)))
        self.assertTrue(parse_dsh_file(self.path).io_error)

    def test_no_decoder_preserves_index(self):
        self.path.write_bytes(lines(self.header, self.msg))
        self.store.sync()
        self.path.rename(self.path.with_suffix(".jsonl.zstd"))
        with patch("agent_confluo.cache.has_zstd_decoder", return_value=False):
            self.assertEqual(self.store.sync()["totalCalls"], 1)
            _, sources = self.store.get_source_summary()
            self.assertIn(".zstd", next(s for s in sources if s["id"] == "DSH")["status"])

    @unittest.skipUnless(has_zstd_decoder(), "requires Zstd")
    def test_frames_and_incomplete_tail(self):
        path = self.path.with_suffix(".jsonl.zstd")
        last = frame(lines(self.ev("compaction/summary", 3300, usage=self.usage)))
        path.write_bytes(frame(lines(self.header)) + frame(lines(self.msg)) + last[:-2])
        self.assertEqual(self.store.sync()["totalCalls"], 1)
        with path.open("ab") as f:
            f.write(last[-2:])
        self.assertEqual(self.store.sync()["totalCalls"], 2)

    def test_native_steps(self):
        e, t = self.ev, self.t
        stream = [
            dict(type="reasoning-chunks", time0=t + 300, texts=["a", "b", "c"], dt=[40, 160]),
            dict(type="tool-call-chunks", time0=t + 600, name="read", args=[""]),
        ]
        self.path.write_bytes(
            lines(
                self.header
                | dict(origin="subagent", parentSession="root", agentPreset="reviewer", delegationDepth=1),
                e("request/context", 0, model="deepseek-v4-pro"),
                e("step/start", 0),
                e(
                    "assistant/attempt",
                    210,
                    stream=[dict(type="text-chunks", time0=t + 100, dt=[100], texts=["", "a"])],
                ),
                e("llm/retry", 250, failure={"message": "429 rate limit"}),
                e("assistant/message", 2200, stream=stream, usage=self.usage),
                e("tool/call", 2300, callId="a"),
                e("tool/call", 2400, callId="b"),
                e("tool/result", 2600, message={"source": {"callId": "a"}}),
                e("tool/result", 2800, message={"toolCallId": "b"}),
                e("compaction/summary", 3000, usage=self.usage, model="deepseek-flash"),
                e("compaction/prune", 3200),
                e("step/start", 3500, step=2),
                e(
                    "assistant/attempt",
                    3800,
                    step=2,
                    stream=[dict(type="chunk", time=t + 3600, chunk={"type": "tool-call-delta", "name": "read"})],
                ),
                e("session/title", 4000, title="Old"),
                e("session/title", 4100, title="Latest"),
            )
        )
        result = parse_dsh_file(self.path)
        s = result.session
        self.assertEqual((s.title, s.parent_session_id, s.role_label), ("Latest", "root", "reviewer"))
        c, summary, error = result.calls
        self.assertEqual((c.total_tokens, c.reasoning_tokens, c.retry_count, c.is_error), (1120, 40, 1, False))
        self.assertEqual(
            (c.duration_sec, c.ttft_sec, c.decode_sec, c.thinking_sec, c.tool_sec), (2.2, 0.2, 2, 0.2, 0.5)
        )
        self.assertEqual(c.model_display, "DeepSeek V4 Pro")
        self.assertTrue(c.has_native_timing and c.is_retry and summary.is_compaction and error.is_error)
        self.assertEqual(error.ttft_sec, 0.1)
        self.assertEqual(error.retry_count, 0)
        self.assertEqual(self.store.sync()["totalCalls"], 3)
        snap = build_live_snapshot(self.store, rng="1h", pf="DSH")
        self.assertTrue(snap["installed"]["DSH"])
        self.assertIn(60, snap["series"]["byPf"]["DSH"]["otps"])

    def test_implicit_retries_and_final_error(self):
        e = self.ev
        self.path.write_bytes(
            lines(
                self.header,
                e("request/header", 0, header={"config": {"model": "deepseek-v4-pro"}}),
                e("assistant/attempt", 100),
                e("assistant/attempt", 200),
                e("assistant/message", 300, usage=self.usage),
                e("llm/retry", 400, step=2, failure={"message": "429 rate limit"}),
                e("assistant/message", 500, step=2, finish={"reason": {"kind": "error", "message": "timeout"}}),
            )
        )
        first, last = parse_dsh_file(self.path).calls
        self.assertEqual((first.model_raw, first.retry_count, first.is_retry), ("deepseek-v4-pro", 2, True))
        self.assertEqual((last.retry_count, last.error_kind, last.is_error), (1, "timeout", True))

    def test_seed(self):
        self.path.write_bytes(lines(self.header, self.msg))
        child = self.path.parent.parent / "child/session.jsonl"
        child.parent.mkdir()
        header = self.header | dict(id="child", origin="side", parentSession="abc", isSeeded=True)
        marker = self.ev("session/end-seed", 3000, inherited=True)
        child.write_bytes(
            lines(header, self.msg, marker, self.ev("assistant/attempt", 100), self.msg, marker, self.msg)
        )
        parsed = parse_dsh_file(child)
        self.assertEqual(parsed.session.parent_session_id, "")
        self.assertEqual(parsed.calls[0].retry_count, 0)
        self.assertEqual(self.store.sync()["totalCalls"], 2)
        for key in ("seedLength", "inheritedEventCount"):
            child.write_bytes(lines(header | {key: 1}, self.msg, self.msg))
            self.assertEqual(len(parse_dsh_file(child).calls), 1)

    def make_db(self):
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                CREATE TABLE sessions(session_id,header,inherited_count);
                CREATE TABLE session_events(session_id,seq,type,time,codec,data);
                CREATE TABLE session_llm_calls(session_id,seq,time,turn,step,model,input_tokens,
                    output_tokens,cache_read_tokens,cache_write_tokens,reasoning_tokens);
                CREATE TABLE session_tools(session_id,seq,time,turn,step,duration_ms);
                CREATE TABLE session_compactions(session_id,seq,time,kind);
            """)
            db.execute("INSERT INTO sessions VALUES ('abc',?,1)", (json.dumps(self.header),))
            db.execute(
                "INSERT INTO session_llm_calls VALUES ('abc',3,?,1,2,'deepseek-v4-pro',9,100,50,2,5)",
                (self.t + 5000,),
            )
            db.execute("INSERT INTO session_tools VALUES ('abc',4,?,1,2,320)", (self.t + 5000,))
            for seq, codec in enumerate([0, 0, 0, 254, 254]):
                row = self.ev("step/start", 0) if seq == 1 else self.msg
                db.execute(
                    "INSERT INTO session_events VALUES ('abc',?,?,?,?,?)",
                    (seq, row["type"], row["time"], codec, json.dumps(row["data"]) if not codec else b""),
                )
            db.commit()

    def test_sqlite_inherited_metadata_only(self):
        self.make_db()
        rows = [
            ("user/message", 0, {"content": "Inherited prompt"}),
            ("session/title", 0, {"title": "Inherited title"}),
            ("request/context", 0, {"model": "deepseek-chat"}),
            ("request/header", 0, {"header": {"config": {"model": "deepseek-v4-pro"}}}),
            ("session/title", 254, {}),
            ("request/header", 1, {}),
            ("assistant/message", 0, self.msg["data"]),
            ("assistant/message", 0, {"turn": 2, "step": 1, "usage": self.usage}),
        ]
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            db.execute(
                "UPDATE sessions SET header=?, inherited_count=7", (json.dumps(self.header | {"isSeeded": True}),)
            )
            db.execute("DELETE FROM session_events")
            db.executemany(
                "INSERT INTO session_events VALUES ('abc',?,?,?,?,?)",
                [
                    (i, kind, self.t + i, codec, b"" if codec else json.dumps(data))
                    for i, (kind, codec, data) in enumerate(rows)
                ],
            )
            db.commit()
        with patch("agent_confluo.parsers.dsh.has_zstd_decoder", return_value=False):
            result = parse_dsh_sqlite(self.db)
        self.assertFalse(result.io_error)
        self.assertEqual(result.session.title, "Inherited title")
        self.assertEqual([c.model_raw for c in result.calls], ["deepseek-v4-pro"])

    def test_malformed_optional_fields(self):
        for stream in (
            42,
            [
                None,
                {"type": "text-chunks", "texts": 42},
                {"type": "text-chunks", "time0": self.t + 200, "texts": ["ok"], "dt": None},
            ],
        ):
            with self.subTest(stream=stream):
                self.path.write_bytes(
                    lines(
                        self.header,
                        self.ev("user/message", 0, content=None),
                        self.ev(
                            "user/message",
                            1,
                            content=[
                                None,
                                {"type": "image"},
                                {"type": "text", "text": 1},
                                {"type": "text", "text": "Valid prompt"},
                            ],
                        ),
                        self.ev("session/title", 2, title={"invalid": True}),
                        self.ev("step/start", 0),
                        self.ev("assistant/message", 2200, usage=self.usage, stream=stream),
                    )
                )
                result = parse_dsh_file(self.path)
                self.assertFalse(result.io_error)
                self.assertEqual(result.session.title, "Valid prompt")
                self.assertEqual([c.total_tokens for c in result.calls], [1120])
                self.assertEqual(result.calls[0].ttft_sec, 0.2 if isinstance(stream, list) else None)

    def test_sqlite_cold_and_takeover(self):
        self.path.write_bytes(lines(self.header, self.msg))
        self.assertEqual(self.store.sync()["totalCalls"], 1)
        self.make_db()
        first, cold = parse_dsh_sqlite(self.db).calls
        self.assertFalse(cold.has_native_timing)
        self.assertEqual((first.total_tokens, cold.total_tokens, cold.tool_sec), (1120, 161, 0.32))
        self.assertEqual(self.store.sync()["totalCalls"], 2)
        self.assertEqual(self.store.sync()["parsedFiles"], 0)
        fits = {}
        get_session_all_turns(self.store, "DSH", "abc", fit_cache=fits)
        build_live_snapshot(self.store, rng="1h", pf="DSH", mod_fit_cache=fits)
        self.assertEqual(fits, {})
        self.assertFalse(list(self.db.parent.glob("sessions.sqlite-*")))
        self.db.unlink()
        self.assertEqual(self.store.sync()["totalCalls"], 1)

    @unittest.skipUnless(has_zstd_decoder(), "requires Zstd")
    def test_sqlite_codec_one(self):
        self.make_db()
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE session_events SET codec=1,data=? WHERE seq=2", (frame(lines(self.msg["data"])),))
            db.commit()
        self.assertEqual(parse_dsh_sqlite(self.db).calls[0].ttft_sec, 0.2)

    def test_prices_and_demo(self):
        for model, price in [
            ("deepseek-flash", 0.3),
            ("deepseek-v4.1-flash", 0.3),
            ("deepseek-v4-pro", 1.32),
            ("deepseek-v4.1-pro", 1.32),
            ("deepseek-reasoner", 0.55),
            ("deepseek-chat", 0.28),
        ]:
            self.assertAlmostEqual(lookup_rate(model).input_per_1m, price)
            self.assertTrue(format_model_label(model, "DSH")[0].startswith("DeepSeek "))
        self.assertEqual(lookup_rate("openai/gpt-5.4"), lookup_rate("gpt-5.4"))
        self.assertEqual(format_model_label("openai/gpt-5.4", "DSH")[0], "GPT-5.4")
        snap = build_demo_snapshot(rng="7d")
        self.assertEqual(len(snap["harnesses"]), 6)
        self.assertIn("DSH", snap["series"]["byPf"])
        self.assertFalse(any(q["platform"] == "DSH" for q in snap["quotas"]))
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")
        for token in ("plat-cols-6 { grid-template-columns: repeat(3", "'--t':t.t", "'--t-tx':t.tTx", "id:'DSH'"):
            self.assertIn(token, html)

    def test_sqlite_derived_without_decoder_and_wal(self):
        self.make_db()
        with contextlib.closing(sqlite3.connect(self.db)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("UPDATE session_events SET codec=1,data=? WHERE seq=3", (frame(b"{}"),))
            db.commit()
            with patch("agent_confluo.parsers.dsh.has_zstd_decoder", return_value=False):
                calls = parse_dsh_sqlite(self.db).calls
                self.assertEqual([c.total_tokens for c in calls], [1120, 161])
                self.assertEqual(self.store.sync()["totalCalls"], 2)
                db.execute("UPDATE session_llm_calls SET output_tokens=200 WHERE seq=3")
                db.commit()
                self.assertGreater(self.store.sync()["parsedFiles"], 0)
                with contextlib.closing(self.store._connect(readonly=True)) as con:
                    self.assertEqual(con.execute("SELECT sum(output_tokens) FROM calls").fetchone()[0], 320)

    def test_first_text_finish_and_partial_write(self):
        e = self.ev
        self.path.write_bytes(
            lines(
                self.header,
                e(
                    "user/message",
                    0,
                    source={"kind": "runtime-context"},
                    content=[{"type": "text", "text": "ignore"}],
                ),
                e("user/message", 0, content=[{"type": "text", "text": "User title"}]),
                e("request/header", 0, header={"model": "deepseek-chat"}),
                e("step/start", 0),
                e(
                    "assistant/message",
                    1200,
                    usage=self.usage,
                    stream=[
                        dict(type="tool-call-chunks", time0=self.t + 200, args=["", "{}"], dt=[50]),
                        dict(
                            type="chunk", time=self.t + 1200, chunk={"type": "finish", "reason": {"kind": "aborted"}}
                        ),
                    ],
                ),
            )
            + b'{"type":"step/start"'
        )
        r = parse_dsh_file(self.path)
        self.assertEqual(r.session.title, "User title")
        self.assertEqual(r.session.format_version, 4)
        self.assertEqual(r.calls[0].ttft_sec, 0.25)
        self.assertEqual(r.calls[0].model_display, "DeepSeek Chat")
        self.assertTrue(r.calls[0].is_error)

    def test_cloud_entries(self):
        from agent_confluo.cloud_sync import build_cloud_entries, make_snapshot_key
        from agent_confluo.server import ConfluoContext

        _, entries = build_cloud_entries(ConfluoContext(None, demo=True))
        for rng in ("1h", "today", "1d", "7d", "14d", "30d"):
            payload, _ = entries[make_snapshot_key(rng, "DSH", "all")]
            self.assertIn("DSH", json.loads(payload)["series"]["byPf"])

    def test_offline_snapshots(self):
        import shutil
        import subprocess

        if not shutil.which("node"):
            self.skipTest("Node required")
        html = (Path(__file__).resolve().parents[1] / "agent_confluo/web/index.html").read_text(encoding="utf-8")

        def section(start, end):
            i = html.index(start)
            return html[i : html.index(end, i)]

        code = section("const HARNESSES =", "const urlParams =") + section("function pfCliFactor", "/* ===")
        code += section("function buildOfflineSnapshot", "let _lastQuotaRenderKey")
        code += """
const assert=require('node:assert/strict');
const ST={installed:Object.fromEntries(HARNESSES.map(h=>[h.id,true])),pf:'all',client:'all'};
for (const rng of Object.keys(DATA)) {
  ST.rng=rng;
  const result=buildOfflineSnapshot();
  assert.equal(result.harnesses.length,6);
  assert.ok(result.series.byPf.DSH.otps.some(Number.isFinite));
  assert.ok(!result.quotas.some(q=>q.platform==='DSH'));
}
"""
        subprocess.run(["node"], input=code, text=True, encoding="utf-8", check=True)
