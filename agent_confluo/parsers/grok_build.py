"""Read T3 Cursor protocol steps, SDK runs, IDE bubbles and Grok ACP telemetry."""

from __future__ import annotations

from datetime import datetime
from functools import lru_cache
import json
import os
import re
from pathlib import Path
import sqlite3
import sys

from ..models import CallEvent, ParsedFileResult, SessionMeta
from ..pricing import format_model_label, grok_fast_model
from .cursor_store import RunTiming, StoreReader, agent_stores, sdk_indexes, sdk_runs, timing_for
from .common import (
    clean_title, is_safe_regular_file, open_third_party_sqlite_ro_with_state,
    parse_ts, safe_int, scandir_safe_regular_files,
)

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
        except (ValueError, RecursionError):
            return {}
    return value if isinstance(value, dict) else {}


def _union_seconds(intervals: list[tuple[float, float]]) -> float:
    total = end = 0.0
    for start, stop in sorted(intervals):
        total += max(0.0, stop - max(start, end))
        end = max(stop, end)
    return total


def _fast_enabled(params) -> bool:
    if isinstance(params, (str, bytes)):
        try:
            params = json.loads(params)
        except (ValueError, RecursionError):
            return False
    for item in params if isinstance(params, list) else (params,):
        if isinstance(item, dict):
            value = item.get("value") if item.get("id") == "fast" else item.get("fast")
            if value is True or value == "true":
                return True
    return False


def _event(sid: str, cid: str, ts: float, model: str, client: str, usage: dict, *, fast=False) -> CallEvent | None:
    inp = safe_int(usage.get("inputTokens"))
    out = safe_int(usage.get("outputTokens"))
    if not (inp or out) or not ts or not sid or inp + out > 2**63 - 1:
        return None
    read = safe_int(usage.get("cachedInputTokens", usage.get("cacheReadTokens", usage.get("cachedReadTokens"))))
    write = safe_int(usage.get("cacheCreationTokens", usage.get("cacheWriteTokens")))
    if read + write + out > 2**63 - 1:
        return None
    label, sub = format_model_label(model, _PLATFORM)
    tier = "fast" if grok_fast_model(model, fast) else ""
    return CallEvent(
        platform=_PLATFORM, session_id=sid, call_id=cid, ts=ts, model_raw=model,
        model_display=label, model_sub=tier or sub, client=client, service_tier=tier,
        uncached_input=max(0, inp - read - write), cache_read_tokens=read,
        cache_write_tokens=write, output_tokens=out,
        reasoning_tokens=min(out, safe_int(usage.get("reasoningTokens"))),
    )


def _finish(result: ParsedFileResult, sessions: dict[str, SessionMeta], completed=None) -> ParsedFileResult:
    result.calls.sort(key=lambda call: (call.ts, call.call_id))
    counts: dict[str, int] = {}
    ends = {}
    for call in result.calls:
        sid = call.session_id
        counts[sid] = counts.get(sid, 0) + 1
        call.turn_index = counts[sid]
        if sid in ends:
            call.gap_sec = round(min(604800.0, max(0.0, call.ts - ends[sid])), 3)
        # Suppressed decode samples and capped tool spans still have a real wall-clock end.
        ends[sid] = (completed or {}).get((sid, call.call_id)) or call.ts + (call.duration_sec or 0) + call.tool_sec
        sessions[sid].updated_ts = call.ts
    result.extra_sessions = list(sessions.values())
    return result


def parse_t3_grok_build_db(db_path: Path, t3_provider_log_dirs=None, cursor_sdk_store_roots=None,
                           covered_run_ids=None, *, sdk_data=None) -> ParsedFileResult:
    roots = [db_path.parent / "logs/provider"] if t3_provider_log_dirs is None else t3_provider_log_dirs
    if cursor_sdk_store_roots is None:
        cursor_sdk_store_roots = [Path.home() / ".cursor/projects"] if db_path.parent == Path.home() / ".t3/userdata" else []
    if sdk_data is None:
        with StoreReader() as reader:
            runs, stores = {}, {}
            for index in sdk_indexes(cursor_sdk_store_roots):
                try:
                    runs.update(sdk_runs(index))
                    stores.update(agent_stores(index, reader))
                except sqlite3.Error:
                    continue
            return _parse_t3(db_path, roots, covered_run_ids, reader, runs, stores)
    return _parse_t3(db_path, roots, covered_run_ids, *sdk_data)


def _parse_t3(db_path, roots, covered_run_ids, reader, runs, stores):
    logs, completed = {}, {}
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
                selection = _obj(_obj(run).get("modelSelection"))
                model = str(selection.get("model") or "grok")
                turn = _obj(raw)
                rid = str(_obj(turn.get("nativeTurnRef")).get("nativeId") or run_id)
                if covered_run_ids is not None:
                    covered_run_ids.add(rid)
                if thread not in logs:
                    logs[thread] = _protocol(roots, thread)
                steps = logs[thread].get(rid, {})
                timing = timing_for(runs[rid], stores, reader) if steps and rid in runs else RunTiming()
                fast = (_fast_enabled(selection.get("options")) or _fast_enabled(selection)
                        or _fast_enabled(runs.get(rid, {}).get("model_params_json")))
                calls = list(_step_calls(steps, sid, model, timing, fast=fast))
                usage = _obj(turn.get("turnTokenUsage"))
                begin, end = parse_ts(start), parse_ts(stop)
                call = _event(sid, cid, begin or end, model, "t3", usage, fast=fast)
                if not calls and not call:
                    continue
                if calls:
                    result.calls.extend(calls)
                    for c in calls:
                        completed[sid, c.call_id] = steps[c.call_id]["end"]
                else:
                    call.has_native_timing = True
                    result.calls.append(call)
                if not calls and 0 < begin < end:
                    completed[sid, cid] = end
                    spans: dict[str, list[tuple[float, float]]] = {"tool_call": [], "reasoning": []}
                    for kind, a, b in con.execute("""
                        SELECT kind, started_at, completed_at FROM orchestration_v2_projection_nodes
                        WHERE thread_id=? AND run_id=? AND parent_node_id=? AND kind IN ('tool_call','reasoning')
                    """, (thread, run_id, node)):
                        left, right = parse_ts(a), parse_ts(b)
                        if 0 < left < right:
                            spans[kind].append((max(begin, left), min(end, right)))
                    _active_duration(call, begin, end, spans["tool_call"])
                    call.thinking_sec = _union_seconds(spans["reasoning"])
                sessions[sid] = SessionMeta(
                    _PLATFORM, sid, clean_title(title, fallback=f"Grok Build 会话 {sid[:12]}"),
                    client="t3", source_path=result.file_path, originator="t3",
                    cwd=str(_obj(meta.get("nativeMetadata")).get("cursorStoreCwd") or ""),
                )
        except (OSError, sqlite3.Error) as exc:
            result.io_error = "no such table" not in str(exc) and "no such column" not in str(exc)
            result.calls.clear()
            return result
    return _finish(result, sessions, completed)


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


def _lines(path, limit=64 << 20, *, strict=False):
    if not is_safe_regular_file(path):
        return
    try:
        with path.open("rb") as stream:
            end = path.stat().st_size
            if end > limit:
                stream.seek(-limit, 2)
                stream.readline(1 << 20)
            while stream.tell() < end:
                line = stream.readline(1 << 20)
                if not line:
                    break
                if line.endswith(b"\n") or len(line) < 1 << 20:
                    yield line
                else:
                    while stream.tell() < end and line and not line.endswith(b"\n"):
                        line = stream.readline(1 << 20)
    except OSError:
        if strict:
            raise


def provider_files(roots, thread):
    segment = re.sub(r"[^a-zA-Z0-9_.-]", "-", thread)
    for root in roots:
        if root.is_symlink():
            continue
        for i in range(9, -1, -1):
            path = root / (f"events.{segment}.log" + (f".{i}" if i else ""))
            if is_safe_regular_file(path, root=root):
                yield path


def _log_records(path, parse):
    stat = path.stat()
    return _cached_records(path, stat.st_mtime_ns, stat.st_size, parse)


@lru_cache(maxsize=256)
def _cached_records(path, mtime_ns, size, parse):
    return tuple(parse(path))


def _provider_records(path):
    for line in _lines(path, strict=True):
        if b"] NTIVE: " not in line or b'"cursor"' not in line:
            continue
        prefix, _, raw = line.partition(b"] NTIVE: ")
        record = _obj(raw)
        if record.get("provider") != "cursor":
            continue
        payload = _obj(_obj(record.get("event")).get("payload"))
        rid = payload.get("runId")
        update = _obj(payload.get("update"))
        kind = update.get("type")
        if not isinstance(rid, str) or kind not in (
            "step-started", "thinking-completed", "tool-requests-listed",
            "model-call-completed", "step-completed",
        ):
            continue
        ts = parse_ts(prefix[1:].decode("ascii", "ignore"))
        if not ts:
            continue
        # Keep only timing and accounting fields. A step may span rotated files.
        fields = {key: update[key] for key in ("stepId", "thinkingDurationMs", "stepDurationMs",
                                               "modelCallId", "usage") if key in update}
        yield rid, kind, ts, fields


def _protocol(roots, thread):
    active = {}
    runs = {}
    for path in provider_files(roots, thread):
        for rid, kind, ts, update in _log_records(path, _provider_records):
            if kind == "step-started":
                active[rid] = {"start": ts, "index": safe_int(update.get("stepId"), -1)}
            step = active.setdefault(rid, {})
            if kind == "thinking-completed":
                duration_ms = safe_int(update.get("thinkingDurationMs"))
                if 0 < duration_ms <= 3600000:
                    step.update(think_end=ts, think=duration_ms)
            elif kind == "tool-requests-listed":
                step.setdefault("tools", ts)
            elif kind == "model-call-completed":
                cid = update.get("modelCallId")
                if isinstance(cid, str) and cid:
                    if "end" in step:
                        step = active[rid] = {}
                    step.update(end=ts, usage=_obj(update.get("usage")))
                    runs.setdefault(rid, {}).setdefault(cid, step)
            elif kind == "step-completed":
                duration = safe_int(update.get("stepDurationMs"))
                if 0 < duration < ts * 1000:
                    step["duration"] = duration
                active.pop(rid, None)
    return runs


def _step_calls(steps, sid, model, timing, *, fast=False):
    offset = 0
    for ordinal, (cid, step) in enumerate(steps.items()):
        end = step["end"]
        start = step.get("start")
        tools = step.get("tools")
        think = step.get("think", 0)
        index = step.get("index", -1)
        if index < 0:
            index = ordinal if len(steps) == len(timing.ttft) else -1
        pos = index + offset if index >= 0 else -1
        if think and 0 <= pos < len(timing.ttft) and timing.thinking_ms[pos] != think:
            # Reconnects can leave a server-side step without a completion event.
            matches = [i for i in range(pos, min(pos + 8, len(timing.ttft))) if timing.thinking_ms[i] == think]
            pos = matches[0] if len(matches) == 1 else -1
            if pos >= 0:
                offset = pos - index
        ttft = timing.ttft[pos] if 0 <= pos < len(timing.ttft) else None
        if tools and think:
            raw = max(0, tools - step["think_end"]) + think / 1000
        elif tools:
            raw = tools - start if start else 0
        else:
            raw = step.get("duration", 0) / 1000 or (end - start if start else 0)
        raw = round(max(0, raw), 3)
        tool_wall = max(0, end - tools) if tools else 0.0
        duration = round((ttft or 0) + raw, 3)
        call = _event(sid, cid, round(end - tool_wall - duration, 3), model, "t3", step["usage"], fast=fast)
        if not call:
            continue
        valid = raw >= 0.2 and call.output_tokens >= 20 and call.output_tokens / raw <= 800
        call.has_native_timing = True
        call.ttft_sec = ttft
        call.decode_sec = raw if valid else 0.0
        call.duration_sec = duration if valid or (ttft and raw) else None
        call.tool_sec = round(min(3600, tool_wall), 3)
        if think and call.reasoning_tokens > 0 and call.reasoning_tokens >= 0.2 * call.output_tokens:
            call.thinking_sec = min(raw, think / 1000) if valid else think / 1000
        elif think:
            call.thinking_sec = 0.0
        yield call


def _active_duration(call, start, end, spans):
    call.has_native_timing = True
    call.tool_sec = round(_union_seconds(spans), 3)
    active = round(end - start - call.tool_sec, 3)
    call.duration_sec = active if start and active > 0.35 else None


def parse_sdk_index(path, excluded_run_ids=None, excluded_agents=None, *, sdk_data=None):
    if sdk_data is None:
        with StoreReader() as reader:
            try:
                sdk_data = reader, sdk_runs(path), agent_stores(path, reader)
            except sqlite3.Error:
                return ParsedFileResult(_PLATFORM, f"grok-build:sdk:{path}", 0, 0, io_error=True)
            return _parse_sdk(path, excluded_run_ids, excluded_agents, *sdk_data)
    return _parse_sdk(path, excluded_run_ids, excluded_agents, *sdk_data)


def _parse_sdk(path, excluded_run_ids, excluded_agents, reader, runs, stores):
    result = ParsedFileResult(_PLATFORM, f"grok-build:sdk:{path}", 0, 0)
    sessions = {}
    for rid, run in runs.items():
        sid = run["agent_id"]
        if run["status"] != "FINISHED" or rid in (excluded_run_ids or ()) or sid in (excluded_agents or ()):
            continue
        start, end = parse_ts(run["started_at"]), parse_ts(run["finished_at"])
        call = _event(sid, rid, start or end, run["model"] or "grok", "native", _obj(run["usage_json"]),
                      fast=_fast_enabled(run.get("model_params_json")))
        if call:
            timing = timing_for(run, stores, reader)
            _active_duration(call, start, end, timing.tools)
            result.calls.append(call)
            sessions[sid] = SessionMeta(_PLATFORM, sid, clean_title(run["name"], fallback=f"Grok Build 会话 {sid[:12]}"),
                                        source_path=result.file_path, cwd=run["workspace_ref"] or "")
    return _finish(result, sessions)


def desktop_files(log_roots):
    files = []
    for root in log_roots:
        files.extend((st.st_mtime_ns, path) for path, st in scandir_safe_regular_files(root, (".log",))
                     if path.name.startswith("Cursor Structured Logs"))
    return [path for _, path in sorted(files, reverse=True)[:24]]


def _desktop_records(path):
    for line in _lines(path, 4 << 20, strict=True):
        if b"agent.turn.outcome" not in line and b"Received first token" not in line:
            continue
        record = _obj(line[line.find(b"{"):])
        data = record | _obj(record.get("metadata")) | _obj(record.get("data")) | _obj(record.get("properties"))
        sid = data.get("conversation_id") or data.get("composerId")
        ts = parse_ts(data.get("timestamp"))
        if not ts:
            # Cursor prefixes the JSON with the desktop's local wall clock.
            try:
                ts = datetime.fromisoformat(line[:23].decode("ascii")).timestamp()
            except (ValueError, OSError, OverflowError):
                continue
        ms = safe_int(data.get("ttft_ms", data.get("timeToFirstTokenMs")))
        if isinstance(sid, str) and sid and ts and 10 <= ms <= 120000:
            yield sid, ts, ms, data.get("request_id") or data.get("requestId")


def load_cursor_desktop_ttft_map(log_roots):
    timings = {}
    for path in desktop_files(log_roots):
        for sid, ts, ms, request_id in _log_records(path, _desktop_records):
            timings[(sid, ts)] = {"ttft_sec": ms / 1000, "request_id": request_id}
    return timings


def load_grok_otel_timings(path):
    timings = {}
    for line in _lines(path, 8 << 20):
        row = _obj(line)
        if row.get("session") or row.get("prompt"):
            key = (row.get("session"), row.get("prompt"))
            if all(x is None or isinstance(x, int) for x in key):
                timings.setdefault(key, []).append(row)
    return timings


def _otel_ttft(timings, sid, prompt, ts):
    from ..otlp_receiver import grok_join_key

    session = grok_join_key(sid)
    turn = grok_join_key(prompt) if prompt else None
    for key in ((session, turn), (None, turn), (session, None)):
        matches = [r for r in timings.get(key, []) if r.get("ttft_ms")
                   and abs(parse_ts(r.get("ts")) - ts) <= (3600 if key[1] else 2)]
        if len(matches) == 1:
            ms = safe_int(matches[0]["ttft_ms"])
            if 10 <= ms <= 120000:
                return ms / 1000
    return None


def _cost_ticks(usage):
    value = usage.get("costUsdTicks")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value < 1e30:
        return value / 1e10
    return None


def parse_grok_cli(path, timings=None):
    result = ParsedFileResult(_PLATFORM, f"grok-build:cli:{path}", 0, 0)
    sessions = {}
    seen = set()
    for line in _lines(path):
        if b"turn_completed" not in line:
            continue
        record = _obj(line)
        params = _obj(record.get("params"))
        update = _obj(params.get("update"))
        if update.get("sessionUpdate") != "turn_completed":
            continue
        usage = _obj(update.get("usage"))
        sid = str(params.get("sessionId") or path.parent.name)
        ts = parse_ts(_obj(params.get("_meta")).get("agentTimestampMs")) or parse_ts(record.get("timestamp"))
        prompt = str(update.get("prompt_id") or "")
        calls = []
        for model, counts in _obj(usage.get("modelUsage")).items():
            if not model:
                continue
            call = _event(sid, f"{sid}:{prompt}:{ts}:{model}", ts, model, "native", _obj(counts))
            if call:
                call.native_cost_usd = _cost_ticks(_obj(counts))
                calls.append(call)
        if not calls:
            call = _event(sid, f"{sid}:{prompt}:{ts}:grok", ts, "grok", "native", usage)
            if not call:
                continue
            calls.append(call)
        cost = _cost_ticks(usage)
        remaining = sum(c.total_tokens for c in calls if c.native_cost_usd is None)
        if cost is not None and remaining:
            balance = max(0, cost - sum(c.native_cost_usd or 0 for c in calls))
            for call in calls:
                if call.native_cost_usd is None:
                    call.native_cost_usd = balance * call.total_tokens / remaining
        for call in calls:
            if call.call_id in seen:
                continue
            seen.add(call.call_id)
            call.has_native_timing = True
            if len(calls) == 1:
                call.ttft_sec = _otel_ttft(timings or {}, sid, prompt, ts)
            result.calls.append(call)
            sessions[sid] = SessionMeta(_PLATFORM, sid, f"Grok Build 会话 {sid[:12]}", source_path=result.file_path)
    return _finish(result, sessions)


def cursor_ownership(path):
    """Resolve log filenames and SDK ownership even before a turn has usage."""
    with open_third_party_sqlite_ro_with_state(path) as (con, degraded):
        if con is None or degraded:
            return None
        try:
            rows = con.execute("""
                SELECT t.thread_id,p.payload_json,t.payload_json,root.run_id
                FROM orchestration_v2_projection_provider_threads p
                CROSS JOIN orchestration_v2_projection_provider_turns t ON t.provider_thread_id=p.provider_thread_id
                LEFT JOIN orchestration_v2_projection_nodes root ON root.node_id=t.node_id
                WHERE p.driver='cursor'
            """)
            owners = set()
            for thread, provider, turn, run_id in rows:
                sid = _obj(_obj(provider).get("nativeThreadRef")).get("nativeId")
                rid = _obj(_obj(turn).get("nativeTurnRef")).get("nativeId")
                owners.add((str(thread), str(sid or ""), str(rid or run_id or "")))
            return owners
        except sqlite3.Error as exc:
            return set() if "no such" in str(exc) else None


def _desktop_session(result, sid):
    return SessionMeta(_PLATFORM, sid, f"Grok Build 会话 {sid[:12]}", client="native", source_path=result.file_path)


def parse_cursor_hooks(path, excluded_session_ids=None, log_roots=()):
    from ..cursor_hooks import EVENTS, TOKENS, safe_id

    result = ParsedFileResult(_PLATFORM, f"grok-build:hooks:{path}", 0, 0)
    groups, pending, sessions = {}, {}, {}
    for line in _lines(path, 4 << 20):
        row = _obj(line)
        sid, gid = safe_id(row.get("conversation_id")), safe_id(row.get("generation_id"))
        event, ts = row.get("event"), parse_ts(row.get("ts"))
        if not sid or sid in (excluded_session_ids or ()) or not ts or event not in EVENTS:
            continue
        if not gid:
            if event == "beforeSubmitPrompt":
                pending[sid] = str(ts)
            gid = pending.get(sid, str(ts))
            if event == "stop":
                pending.pop(sid, None)
        group = groups.setdefault((sid, gid), {})
        if _fast_enabled(row.get("model_params")):
            group["fast"] = True
        model = safe_id(row.get("model_id")) or safe_id(row.get("model"))
        if model:
            group["model"] = model
        if event == "beforeSubmitPrompt":
            group["start"] = ts
        elif event == "afterAgentThought":
            group["think"] = group.get("think", 0) + safe_int(row.get("duration_ms"))
        else:
            group[event] = ts
            if event == "subagentStop":
                group["start"] = ts - safe_int(row.get("duration_ms")) / 1000
            amounts = [safe_int(row.get(k)) for k in TOKENS]
            if any(amounts) and ("usage" not in group or event == "stop"):
                group["usage"] = amounts
    try:
        timings = load_cursor_desktop_ttft_map(log_roots)
    except OSError:
        result.io_error = True
        return result
    by_sid = {}
    for (sid, ts), data in timings.items():
        by_sid.setdefault(sid, []).append((ts, data["ttft_sec"]))
    for (sid, gid), group in groups.items():
        if "usage" not in group:
            continue
        end = group.get("stop") or group.get("afterAgentResponse") or group.get("subagentStop")
        start = group.get("start", end)
        dur = end - start
        if not 0.35 < dur <= 3600:
            start = end
        inp, out, read, write = group["usage"]
        call = _event(sid, f"hook:{sid}:{gid}", start, group.get("model", "grok"), "native",
                      dict(inputTokens=inp, outputTokens=out, cacheReadTokens=read, cacheWriteTokens=write),
                      fast=group.get("fast", False))
        if not call:
            continue
        call.has_native_timing = True
        if start < end:
            call.duration_sec = round(dur, 3)
        if "think" in group:
            call.thinking_sec = group["think"] / 1000
        candidates = by_sid.get(sid)
        if candidates:
            ts, ttft = min(candidates, key=lambda p: min(abs(p[0] - start), abs(p[0] - end)))
            if min(abs(ts - start), abs(ts - end)) <= 15:
                call.ttft_sec = ttft
                candidates.remove((ts, ttft))
        result.calls.append(call)
        sessions[sid] = _desktop_session(result, sid)
    return _finish(result, sessions)


def parse_cursor_account(path, local_windows):
    from ..cursor_account import read_cache
    from ..cursor_hooks import safe_id

    result = ParsedFileResult(_PLATFORM, f"grok-build:account:{path}", 0, 0)
    sessions = {}
    rows = read_cache(path)
    if not isinstance(rows, list):
        result.io_error = True
        return result
    for row in rows:
        row = _obj(row)
        ts = parse_ts(row.get("ts"))
        sid, cid = safe_id(row.get("conversation_id")), safe_id(row.get("id"))
        if not ts or not cid or any(a - 60 <= ts <= b + 60 for a, b in local_windows.get(sid, ())):
            continue
        sid = sid or f"cursor-account:{cid}"
        read, write = safe_int(row.get("cache_read")), safe_int(row.get("cache_write"))
        model = (safe_id(row.get("model")) or "cursor").removeprefix("cursor-")
        call = _event(sid, "account:" + cid, ts, model, "native", dict(
            inputTokens=safe_int(row.get("uncached_input")) + read + write, outputTokens=row.get("output_tokens"),
            cacheReadTokens=read, cacheWriteTokens=write))
        if call:
            cost = row.get("billed_cost_usd")
            if type(cost) in (float, int) and 0 < cost <= 1e10:
                call.billed_cost_usd = cost
            call.has_native_timing = True
            result.calls.append(call)
            sessions[sid] = _desktop_session(result, sid)
    _finish(result, sessions)
    # The sessions table has one row per platform/sid. Historical backfills
    # must never replace local titles, cwd, or T3 ownership.
    result.extra_sessions = [s for s in result.extra_sessions if s.session_id not in local_windows]
    return result
