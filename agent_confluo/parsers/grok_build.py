"""Read measured Cursor usage from T3 projections and standalone IDE bubbles."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import sys

from ..models import CallEvent, ParsedFileResult, SessionMeta
from ..pricing import format_model_label
from .common import clean_title, open_third_party_sqlite_ro_with_state, parse_ts, safe_int

_PLATFORM = "Grok Build"


def default_cursor_vscdb_paths() -> list[Path]:
    if sys.platform == "darwin":
        base = Path.home() / "Library/Application Support"
    elif sys.platform == "win32":
        base = Path(os.environ.get("APPDATA") or Path.home() / "AppData/Roaming")
    else:
        base = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    return [base / "Cursor/User/globalStorage/state.vscdb"]


def _obj(value: object) -> dict:
    if isinstance(value, (str, bytes)):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _union_seconds(intervals: list[tuple[float, float]]) -> float:
    total = end = 0.0
    for start, stop in sorted(intervals):
        total += max(0.0, stop - max(start, end))
        end = max(stop, end)
    return total


def _event(sid: str, cid: str, ts: float, model: str, client: str, usage: dict) -> CallEvent | None:
    inp = safe_int(usage.get("inputTokens"))
    out = safe_int(usage.get("outputTokens"))
    if not (inp or out) or not ts or not sid:
        return None
    read = safe_int(usage.get("cachedInputTokens"))
    write = safe_int(usage.get("cacheCreationTokens"))
    label, sub = format_model_label(model, _PLATFORM)
    return CallEvent(
        platform=_PLATFORM, session_id=sid, call_id=cid, ts=ts, model_raw=model,
        model_display=label, model_sub=sub, client=client,
        uncached_input=max(0, inp - read - write), cache_read_tokens=read,
        cache_write_tokens=write, output_tokens=out,
        reasoning_tokens=min(out, safe_int(usage.get("reasoningTokens"))),
    )


def _finish(result: ParsedFileResult, sessions: dict[str, SessionMeta]) -> ParsedFileResult:
    result.calls.sort(key=lambda call: (call.ts, call.call_id))
    counts: dict[str, int] = {}
    for call in result.calls:
        sid = call.session_id
        counts[sid] = counts.get(sid, 0) + 1
        call.turn_index = counts[sid]
        sessions[sid].updated_ts = call.ts
    result.extra_sessions = list(sessions.values())
    return result


def parse_t3_grok_build_db(db_path: Path) -> ParsedFileResult:
    result = ParsedFileResult(_PLATFORM, f"grok-build:t3:{db_path}", 0, 0)
    sessions: dict[str, SessionMeta] = {}
    with open_third_party_sqlite_ro_with_state(db_path) as (con, degraded):
        if con is None or degraded:
            result.io_error = True
            return result
        try:
            # Keep Cursor threads on the outer side so SQLite seeks turns by
            # provider_thread_id instead of walking every provider's turn payloads.
            rows = con.execute("""
                SELECT t.provider_turn_id, t.thread_id, t.started_at, t.completed_at,
                       t.payload_json, p.payload_json, r.payload_json, h.title, t.node_id, r.run_id
                FROM orchestration_v2_projection_provider_threads p
                CROSS JOIN orchestration_v2_projection_provider_turns t ON t.provider_thread_id=p.provider_thread_id
                JOIN orchestration_v2_projection_nodes root ON root.node_id=t.node_id
                JOIN orchestration_v2_projection_runs r ON r.run_id=root.run_id
                JOIN orchestration_v2_projection_threads h ON h.thread_id=t.thread_id
                WHERE p.driver='cursor' AND r.provider='cursor'
            """)
            for cid, thread, start, stop, raw, provider, run, title, node, run_id in rows:
                meta = _obj(provider)
                sid = str(_obj(meta.get("nativeThreadRef")).get("nativeId") or thread)
                model = str(_obj(_obj(run).get("modelSelection")).get("model") or "grok")
                usage = _obj(_obj(raw).get("turnTokenUsage"))
                begin, end = parse_ts(start), parse_ts(stop)
                call = _event(sid, cid, begin or end, model, "t3", usage)
                if not call:
                    continue
                if 0 < begin < end:
                    call.duration_sec = end - begin
                    # Native wall time only. Never fit single-step latency to an aggregate turn.
                    call.has_native_timing = True
                    spans: dict[str, list[tuple[float, float]]] = {"tool_call": [], "reasoning": []}
                    for kind, a, b in con.execute("""
                        SELECT kind, started_at, completed_at FROM orchestration_v2_projection_nodes
                        WHERE thread_id=? AND run_id=? AND parent_node_id=? AND kind IN ('tool_call','reasoning')
                    """, (thread, run_id, node)):
                        left, right = parse_ts(a), parse_ts(b)
                        if 0 < left < right:
                            spans[kind].append((max(begin, left), min(end, right)))
                    call.tool_sec = _union_seconds(spans["tool_call"])
                    call.thinking_sec = _union_seconds(spans["reasoning"])
                result.calls.append(call)
                sessions[sid] = SessionMeta(
                    _PLATFORM, sid, clean_title(title, fallback=f"Grok Build 会话 {sid[:12]}"),
                    client="t3", source_path=result.file_path, originator="t3",
                    cwd=str(_obj(meta.get("nativeMetadata")).get("cursorStoreCwd") or ""),
                )
        except sqlite3.Error as exc:
            result.io_error = "no such table" not in str(exc) and "no such column" not in str(exc)
            result.calls.clear()
            return result
    return _finish(result, sessions)


def parse_cursor_vscdb(db_path: Path, exclude_session_ids: set[str] | None = None) -> ParsedFileResult:
    result = ParsedFileResult(_PLATFORM, f"grok-build:cursor:{db_path}", 0, 0)
    sessions: dict[str, SessionMeta] = {}
    composers: dict[str, tuple[str, str, float]] = {}
    with open_third_party_sqlite_ro_with_state(db_path) as (con, degraded):
        if con is None or degraded:
            result.io_error = True
            return result
        try:
            for key, raw in con.execute("SELECT key,value FROM cursorDiskKV WHERE key GLOB 'composerData:*'"):
                data = _obj(raw)
                composers[key.partition(":")[2]] = (
                    str(data.get("name") or data.get("title") or ""),
                    str(_obj(data.get("modelConfig")).get("modelName") or ""),
                    parse_ts(data.get("createdAt")) or parse_ts(data.get("lastUpdatedAt")),
                )
            for key, raw in con.execute("SELECT key,value FROM cursorDiskKV WHERE key GLOB 'bubbleId:*'"):
                sid, _, cid = key[len("bubbleId:"):].partition(":")
                if not cid or (exclude_session_ids and sid in exclude_session_ids):
                    continue
                data = _obj(raw)
                title, default_model, created = composers.get(sid, ("", "", 0.0))
                model = str(
                    _obj(data.get("modelInfo")).get("modelName")
                    or data.get("modelName") or default_model or "composer"
                )
                ts = parse_ts(data.get("createdAt")) or created
                for field in ("tokenCount", "usageData"):
                    call = _event(sid, cid, ts, model, "native", _obj(data.get(field)))
                    if call:
                        result.calls.append(call)
                        sessions[sid] = SessionMeta(
                            _PLATFORM, sid, clean_title(title, fallback=f"Grok Build 会话 {sid[:12]}"),
                            source_path=result.file_path,
                        )
                        break
        except sqlite3.Error as exc:
            result.io_error = "no such table" not in str(exc)
            result.calls.clear()
            return result
    return _finish(result, sessions)
