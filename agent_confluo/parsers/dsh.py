"""Read DeepSeek Harness session logs and the optional segmented SQLite store."""

from __future__ import annotations

from collections import defaultdict
from itertools import chain
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile

from ..models import CallEvent, ParsedFileResult, SessionMeta
from ..pricing import format_model_label
from .common import (
    classify_and_sanitize_error,
    clean_title,
    has_zstd_decoder,
    is_safe_regular_file,
    iter_jsonl_bounded,
    open_jsonl_stream,
    open_third_party_sqlite_ro_with_state,
    safe_int,
)
from .cursor_store import safe_child
from .grok_build import _union_seconds

_NAME = re.compile(r"session(?:\.v([1-9][0-9]{0,15}))?\.jsonl(\.zstd)?")
_LIMIT = 32 << 20


def default_dsh_sessions_dir():
    return Path(os.environ.get("DSH_HOME") or "~/.dsh").expanduser() / "sessions"


def discover_dsh_files(root: Path):
    def directories(parent):
        return (
            p
            for p in parent.iterdir()
            if "~deleting-" not in p.name and p.name != ".segments" and not p.is_symlink() and p.is_dir()
        )

    if root.parent.is_symlink() or root.is_symlink() or not root.is_dir():
        return
    for project in directories(root):
        for folder in directories(project):
            choices = []
            for path in folder.iterdir():
                match = _NAME.fullmatch(path.name)
                if match and safe_child(path, root):
                    choices.append((int(match[1] or 0), not match[2], path))
            if choices:
                yield max(choices)[2]


def _obj(value):
    return value if isinstance(value, dict) else {}


def _stream(stream):
    first = None
    thinking = []
    finish = {}
    if not isinstance(stream, list):
        return first, 0, finish
    for record in stream:
        if not isinstance(record, dict):
            continue
        kind = record.get("type")
        if kind == "chunk":
            chunk = _obj(record.get("chunk"))
            typ = chunk.get("type")
            if typ == "finish":
                finish = _obj(chunk.get("reason"))
            token = (typ in ("text-delta", "reasoning-delta") and chunk.get("text")) or (
                typ == "tool-call-delta" and (chunk.get("argumentsDelta") or "name" in chunk)
            )
            stamp = safe_int(record.get("time")) if token else 0
        elif kind in ("text-chunks", "reasoning-chunks", "tool-call-chunks"):
            stamp = safe_int(record.get("time0"))
            dt_raw = record.get("dt")
            dt = [safe_int(v) for v in dt_raw] if isinstance(dt_raw, list) else []
            if kind == "reasoning-chunks" and stamp:
                thinking.append((stamp, stamp + sum(dt)))
            if not (kind == "tool-call-chunks" and "name" in record):
                parts = record.get("args" if kind == "tool-call-chunks" else "texts", [])
                if not isinstance(parts, list):
                    continue
                idx = next((i for i, part in enumerate(parts) if part), None)
                if idx is None:
                    continue
                stamp += sum(dt[:idx])
        else:
            continue
        if stamp:
            first = min(first or stamp, stamp)
    return first, _union_seconds(thinking), finish


def _user_text(data):
    msg = _obj(data.get("message")) or data
    if _obj(msg.get("source")).get("kind") in ("runtime-context", "time-context"):
        return ""
    content = msg.get("content", "")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        for b in content:
            if isinstance(b, dict) and b.get("type") == "text" and isinstance(b.get("text"), str) and b["text"]:
                return b["text"]
    return ""


def _fold(result, header, events):
    sid = header["id"]
    if not isinstance(sid, str) or not sid:
        raise ValueError("invalid DSH session id")
    if any(
        header.get(field) is not None and not isinstance(header[field], str)
        for field in ("origin", "agentPreset", "cwd", "parentSession")
    ):
        raise ValueError("invalid session metadata")
    title = prompt = model = ""
    seeded = header.get("isSeeded")
    cut = header.get("inheritedEventCount", header.get("seedLength")) if seeded else 0
    calls, attempts, starts, firsts, retries, errors, pending = {}, {}, {}, {}, defaultdict(int), {}, {}
    attempt_count = defaultdict(int)
    tools = defaultdict(list)
    key = (0, 0)
    prune = False
    updated = safe_int(header.get("createdAt"))
    for i, event in enumerate(events):
        kind, data = event["type"], _obj(event.get("data"))
        seq = safe_int(event.get("seq"), i)
        end = safe_int(event.get("time"))
        updated = max(updated, end)
        if kind == "session/title" and isinstance(data.get("title"), str):
            title = data.get("title") or title
        elif kind == "user/message" and not prompt:
            prompt = _user_text(data)
        elif kind in ("request/context", "request/header"):
            hdr = _obj(data.get("header"))
            model = data.get("model") or hdr.get("model") or _obj(hdr.get("config")).get("model") or model
        elif seeded and kind == "session/end-seed" and data.get("inherited") is True:
            # A fork of a fork may have multiple boundaries. Keep metadata only.
            cut = seq + 1
            for mapping in (calls, attempts, attempt_count, starts, firsts, retries, errors, pending, tools):
                mapping.clear()
            prune = False
        if cut is None or seq < cut:
            continue
        if "turn" in data and "step" in data:
            key = (data["turn"], data["step"])
        msg = _obj(data.get("message"))
        source = _obj(msg.get("source"))
        if kind == "step/start":
            starts[key] = end
        elif kind == "llm/retry":
            retries[key] += 1
            error = data.get("failure") or data.get("error") or data.get("message")
            reason = error if isinstance(error, str) else _obj(error).get("message") or _obj(error).get("kind")
            errors[key] = classify_and_sanitize_error(str(reason or "retry"), is_retry=True, platform="DSH")
        elif kind == "tool/call":
            if "duration_ms" in data:
                tools[key].append((end, end + safe_int(data["duration_ms"])))
            elif data.get("callId"):
                pending[data["callId"]] = (key, end)
        elif kind == "tool/result":
            pair = pending.pop(source.get("callId") or msg.get("toolCallId") or data.get("callId"), None)
            if pair:
                tools[pair[0]].append((pair[1], end))
        elif kind == "compaction/prune":
            prune = True
        elif kind in ("assistant/message", "assistant/attempt", "compaction/summary"):
            summary = kind == "compaction/summary"
            attempt = kind == "assistant/attempt"
            usage = _obj(data.get("usage"))
            if summary and not usage:
                continue
            k = ("summary", seq) if summary else key
            first, think, finish = _stream(data.get("stream"))
            if first:
                firsts[k] = min(firsts.get(k, first), first)
            first = firsts.get(k)
            start = starts.get(k)
            raw = source.get("model") or data.get("model") or model or "unknown"
            label, sub = format_model_label(raw, "DSH")
            reason = _obj(_obj(data.get("finish")).get("reason")) or finish
            failed = attempt or bool(data.get("interrupted")) or reason.get("kind") in ("error", "aborted")
            ttft = (first - start) / 1000 if first and start else 0
            decode = (end - first) / 1000 if first else 0
            dur = (end - start) / 1000 if start and end > start else None
            ttft_val = ttft if 0.005 <= ttft <= 600 else None
            dec_val = decode if decode > 0.01 else None
            tokens = [
                safe_int(usage.get(f))
                for f in ("inputTokens", "cacheReadTokens", "cacheWriteTokens", "outputTokens", "reasoningTokens")
            ]
            if sum(tokens) >= 2**63 or not 0 < end < 4102444800000:
                continue
            call = CallEvent(
                "DSH",
                sid,
                f"{sid}:{seq}",
                (start or end) / 1000,
                raw,
                label,
                sub,
                "native",
                *tokens,
                duration_sec=dur,
                ttft_sec=ttft_val,
                decode_sec=dec_val,
                thinking_sec=min(think / 1000, decode) if think and decode > 0.01 else None,
                has_native_timing=dur is not None or ttft_val is not None or dec_val is not None,
                is_error=failed,
                is_compaction=summary or prune,
            )
            if failed:
                call.error_kind, call.error_summary = classify_and_sanitize_error(
                    str(
                        _obj(reason.get("failure")).get("message")
                        or reason.get("message")
                        or reason.get("kind")
                        or "interrupted"
                    ),
                    is_error=True,
                    platform="DSH",
                )
            if attempt:
                attempt_count[k] += 1
                attempts[k] = call
            else:
                calls[k] = call
                prune = False

    meta = SessionMeta(
        "DSH",
        sid,
        clean_title(title or prompt, fallback=f"DSH 会话 {sid[:12]}"),
        source_path=result.file_path,
        cwd=header.get("cwd") or "",
        updated_ts=updated / 1000,
        format_version=safe_int(header.get("version")),
        delegation_depth=safe_int(header.get("delegationDepth")),
        originator=header.get("origin") or "",
        parent_session_id=(header.get("parentSession") or "") if header.get("origin") == "subagent" else "",
        role_label=header.get("agentPreset") or ("subagent" if header.get("origin") == "subagent" else ""),
    )
    if result.session is None:
        result.session = meta
    else:
        result.extra_sessions.append(meta)
    previous = 0
    for n, (k, call) in enumerate(sorted((attempts | calls).items(), key=lambda item: item[1].ts), 1):
        call.turn_index = n
        call.tool_sec = _union_seconds(tools[k]) / 1000
        call.retry_count = max(retries[k], attempt_count[k] if k in calls else 0)
        call.is_retry = bool(call.retry_count)
        if k in errors and not call.error_kind:
            call.error_kind, call.error_summary = errors[k]
        if previous:
            call.gap_sec = min(604800, max(0, call.ts - previous))
        previous = call.ts + (call.duration_sec or 0) + call.tool_sec
        result.calls.append(call)


def _records(path):
    for line, _, oversized in iter_jsonl_bounded(path, max_line_bytes=_LIMIT, complete_only=True):
        if oversized:
            raise ValueError("oversized DSH event")
        if line.strip():
            yield json.loads(line)


_ERRORS = (
    OSError,
    ValueError,
    KeyError,
    IndexError,
    TypeError,
    AttributeError,
    RecursionError,
    OverflowError,
    sqlite3.Error,
)


def parse_dsh_file(path: Path):
    result = ParsedFileResult("DSH", str(path), 0, 0)
    if not _NAME.fullmatch(path.name) or not safe_child(
        path, path.parents[2] if len(path.parents) >= 3 else path.parent
    ):
        result.io_error = True
        return result
    try:
        st = path.stat()
        result.mtime_ns, result.size_bytes = st.st_mtime_ns, st.st_size
        records = _records(path)
        header = next(records, {})
        if header.get("type") != "session" or not header.get("id"):
            raise ValueError("invalid session header")
        _fold(result, header, records)
    except _ERRORS:
        result.io_error = True
    return result


def _decode_blob(blob):
    import io
    from .common import zstd_decoder_name

    decoder = zstd_decoder_name()
    if decoder == "compression.zstd":
        from compression import zstd

        stream = zstd.open(io.BytesIO(blob), "rb")
    elif decoder == "zstandard":
        import zstandard

        stream = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(blob))
    elif decoder == "pyzstd":
        import pyzstd

        stream = pyzstd.open(io.BytesIO(blob), "rb")
    else:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "event.zst"
            path.write_bytes(blob)
            with open_jsonl_stream(path) as stream:
                return json.loads(stream.read(_LIMIT + 1))
    with stream:
        return json.loads(stream.read(_LIMIT + 1))


def _derived(con, sid, cut):
    events = {}
    for view in ("session_llm_calls", "session_tools", "session_compactions"):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name=?", (view,)).fetchone():
            if view == "session_llm_calls":
                raise ValueError("missing DSH usage view")
            continue
        for row in con.execute(f"SELECT * FROM {view} WHERE session_id=? AND seq>=?", (sid, cut)):
            r = dict(row)
            data = {}
            if view == "session_llm_calls":
                kind = "assistant/message" if r.get("turn") is not None else "compaction/summary"
                data = dict(
                    model=r["model"],
                    usage={
                        name + "Tokens": r.get(col + "_tokens")
                        for name, col in (
                            ("input", "input"),
                            ("output", "output"),
                            ("cacheRead", "cache_read"),
                            ("cacheWrite", "cache_write"),
                            ("reasoning", "reasoning"),
                        )
                    },
                )
            elif view == "session_tools":
                kind = "tool/call"
                data["duration_ms"] = r.get("duration_ms")
            elif r["kind"] == "prune":
                kind = "compaction/prune"
            else:
                continue
            if r.get("turn") is not None:
                data.update(turn=r["turn"], step=r["step"])
            events[r["seq"]] = dict(seq=r["seq"], type=kind, time=r["time"], data=data)
    return events


def _sqlite_events(con, sid, cut):
    decoder = has_zstd_decoder()
    # A result alone may be cold while its matching tool/call is still JSON.
    # Use the view for both halves in that case, preserving hot message timing.
    cold = con.execute(
        "SELECT 1 FROM session_events WHERE session_id=? AND seq>=? AND (codec=254 OR (codec=1 AND ?=0)) LIMIT 1",
        (sid, cut, decoder),
    ).fetchone()
    derived = _derived(con, sid, cut) if cold else {}
    inherited = ()
    if cut > 0:
        inherited = con.execute(
            "SELECT seq,type,time,codec,data FROM session_events WHERE session_id=? AND seq<? "
            "AND type IN ('session/title','user/message','request/context','request/header') ORDER BY seq",
            (sid, cut),
        )
    rows = con.execute(
        "SELECT seq,type,time,codec,data FROM session_events WHERE session_id=? AND seq>=? ORDER BY seq", (sid, cut)
    )
    for seq, kind, stamp, codec, raw in chain(inherited, rows):
        if codec == 254 or (codec == 1 and not decoder) or (kind == "tool/call" and seq in derived):
            if seq in derived:
                yield derived[seq]
            continue
        if codec not in (0, 1):
            raise ValueError("unsupported DSH codec")
        try:
            data = json.loads(raw) if codec == 0 else _decode_blob(raw)
        except Exception as exc:
            raise ValueError("invalid DSH event") from exc
        yield dict(type=kind, time=stamp, data=data, seq=seq)


def parse_dsh_sqlite(path: Path):
    result = ParsedFileResult("DSH", str(path), 0, 0)
    if path.name != "sessions.sqlite" or path.parent.is_symlink() or not is_safe_regular_file(path):
        result.io_error = True
        return result
    with open_third_party_sqlite_ro_with_state(path) as (con, degraded):
        if con is None or degraded:
            result.io_error = True
            return result
        try:
            con.row_factory = sqlite3.Row
            con.execute("BEGIN")
            for sid, raw, cut in con.execute("SELECT session_id,header,inherited_count FROM sessions"):
                header = json.loads(raw)
                header.update(id=sid, inheritedEventCount=cut)
                _fold(result, header, _sqlite_events(con, sid, cut))
        except _ERRORS:
            result.io_error = True
    return result
