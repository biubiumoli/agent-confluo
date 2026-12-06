"""Strictly read-only parser for Pi Coding Agent local session logs.

Reads ONLY:
  - ~/.pi/agent/sessions/**/*.jsonl (respects $PI_CODING_AGENT_DIR)
Respects native BYOK `usage.cost.total` recorded directly in Pi session JSONL.
"""

from __future__ import annotations

import json
import math
import os
import re
from pathlib import Path

from ..models import CallEvent, ParsedFileResult, SessionMeta
from ..pricing import format_model_label
from .common import clean_title, is_safe_regular_file, iter_jsonl_bounded, parse_ts, safe_int

_PI_LARGE_LINE = 262_144
_PI_TS_RE = re.compile(rb'"timestamp"\s*:\s*"?([0-9T:\-\.\+Z]+)"?')
_PI_ROLE_RE = re.compile(rb'"role"\s*:\s*"([^"]+)"')
_PI_TYPE_RE = re.compile(rb'"type"\s*:\s*"([^"]+)"')


def default_pi_root() -> Path:
    env_dir = os.environ.get("PI_CODING_AGENT_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".pi" / "agent"


def discover_pi_files(root: Path | None = None) -> list[Path]:
    base = (root or default_pi_root()) / "sessions"
    if not base.is_dir() or base.is_symlink():
        return []
    try:
        return sorted(p for p in base.rglob("*.jsonl") if is_safe_regular_file(p, root=base))
    except OSError:
        return []


def parse_pi_file(
    file_path: Path,
    t3_sessions: dict[str, str] | None = None,
) -> ParsedFileResult:
    """Parse one Pi Agent session JSONL file (zero synthetic durations, scoped call_id)."""
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(platform="Pi", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)

    session_id = file_path.stem
    t3_map = t3_sessions or {}
    cwd = ""
    first_user_prompt = ""
    calls: list[CallEvent] = []
    prev_ts = 0.0
    last_trigger_ts = 0.0
    error_count = 0
    checkpoint_count = 0
    pending_compaction = False

    try:
        for line_idx, (raw_line, tail_bytes, is_oversized) in enumerate(
            iter_jsonl_bounded(file_path, max_line_bytes=_PI_LARGE_LINE), start=1
        ):
            if not raw_line.strip():
                continue
            # Fast-path oversized lines (>256 KB, e.g. giant toolResult stdout / base64 images)
            if is_oversized:
                head = raw_line[:1024]
                tm = _PI_TYPE_RE.search(head)
                et_b = tm.group(1) if tm else b""
                if et_b == b"compaction":
                    pending_compaction = True
                    checkpoint_count += 1
                elif et_b == b"message":
                    rm = _PI_ROLE_RE.search(head)
                    if rm and rm.group(1) in (b"user", b"toolResult"):
                        tsm = _PI_TS_RE.search(head) or _PI_TS_RE.search(tail_bytes)
                        if tsm:
                            ts_v = parse_ts(tsm.group(1).decode("utf-8", "ignore"))
                            if ts_v > 0:
                                last_trigger_ts = ts_v
                continue
            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            etype = obj.get("type")
            if etype == "session":
                if isinstance(obj.get("id"), str) and obj["id"]:
                    session_id = obj["id"]
                if isinstance(obj.get("cwd"), str):
                    cwd = obj["cwd"]
                continue

            if etype == "compaction":
                pending_compaction = True
                checkpoint_count += 1
                continue

            if etype != "message":
                continue
            msg = obj.get("message")
            if not isinstance(msg, dict):
                continue
            role = msg.get("role")
            ev_ts = parse_ts(obj.get("timestamp") or msg.get("timestamp"))
            if role in ("user", "toolResult"):
                if ev_ts > 0:
                    last_trigger_ts = ev_ts
                if role == "user" and not first_user_prompt:
                    c = msg.get("content")
                    if isinstance(c, str):
                        first_user_prompt = c.strip()
                    elif isinstance(c, list):
                        for blk in c:
                            if isinstance(blk, dict) and blk.get("type") == "text" and blk.get("text"):
                                first_user_prompt = str(blk["text"]).strip()
                                break
                continue

            if role != "assistant":
                continue
            usage = msg.get("usage")
            if not isinstance(usage, dict):
                continue

            uncached = max(0, safe_int(usage.get("input")))
            c_read = max(0, safe_int(usage.get("cacheRead")))
            c_write = max(0, safe_int(usage.get("cacheWrite")))
            out_tok = max(0, safe_int(usage.get("output")))
            if uncached == 0 and c_read == 0 and c_write == 0 and out_tok == 0:
                continue

            ts = ev_ts if ev_ts > 0 else st.st_mtime
            model_raw = str(msg.get("model") or obj.get("model") or "unknown")
            mdisp, msub = format_model_label(model_raw, "Pi")
            cost_obj = usage.get("cost")
            native_cost = None
            if isinstance(cost_obj, dict) and cost_obj.get("total") is not None and not isinstance(cost_obj["total"], bool):
                try:
                    nc = float(cost_obj["total"])
                    if math.isfinite(nc) and nc >= 0.0:
                        native_cost = nc
                except (TypeError, ValueError):
                    native_cost = None

            cmd = "final"
            thinking_chars = 0
            content = msg.get("content")
            if isinstance(content, list):
                for blk in content:
                    if not isinstance(blk, dict):
                        continue
                    btype = blk.get("type")
                    if btype in ("toolCall", "tool_use") and blk.get("name") and cmd == "final":
                        cmd = str(blk["name"])[:64]
                    elif btype == "thinking" and isinstance(blk.get("thinking"), str):
                        thinking_chars += len(blk["thinking"])

            is_err = str(msg.get("stopReason") or "").lower() == "error"
            if is_err:
                error_count += 1

            gap_sec = 0.0
            if prev_ts > 0 and ts > prev_ts:
                gap_sec = min(604800.0, ts - prev_ts)

            # Strictly measured duration from preceding user/toolResult -> assistant; ZERO synthetic durations!
            dur_sec: float | None = None
            if last_trigger_ts > 0 and ts > last_trigger_ts:
                d_cand = ts - last_trigger_ts
                if 0.35 <= d_cand <= 180.0:
                    dur_sec = round(d_cand, 2)
            last_trigger_ts = 0.0

            reas_tok = min(int(thinking_chars / 3.6), int(out_tok * 0.78)) if thinking_chars else 0
            raw_cid = str(obj.get("id") or f"m:{line_idx}")
            calls.append(
                CallEvent(
                    platform="Pi",
                    session_id=session_id,
                    call_id=f"{session_id}:{raw_cid}:{len(calls) + 1}",
                    ts=ts,
                    model_raw=model_raw,
                    model_display=mdisp,
                    model_sub=msub,
                    client="native",
                    uncached_input=uncached,
                    cache_read_tokens=c_read,
                    cache_write_tokens=c_write,
                    output_tokens=out_tok,
                    reasoning_tokens=reas_tok,
                    duration_sec=dur_sec,
                    gap_sec=round(gap_sec, 1),
                    cmd=cmd,
                    is_error=is_err,
                    is_retry=is_err,
                    is_compaction=pending_compaction,
                    native_cost_usd=native_cost,
                    has_native_timing=False,
                    turn_index=len(calls) + 1,
                )
            )
            pending_compaction = False
            prev_ts = ts
    except OSError:
        return ParsedFileResult(
            platform="Pi",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    client = "t3" if session_id.lower() in t3_map else "native"
    for c in calls:
        c.session_id = session_id
        c.client = client

    title = clean_title(
        t3_map.get(session_id.lower()) or first_user_prompt or (Path(cwd).name if cwd else ""),
        fallback=f"Pi 会话 {session_id[:8]}",
    )
    session = SessionMeta(
        platform="Pi",
        session_id=session_id,
        title=title,
        client=client,
        source_path=str(file_path),
        cwd=cwd,
        originator="Pi",
        updated_ts=calls[-1].ts if calls else st.st_mtime,
    )
    return ParsedFileResult(
        platform="Pi",
        file_path=str(file_path),
        mtime_ns=st.st_mtime_ns,
        size_bytes=st.st_size,
        session=session,
        calls=calls,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )
