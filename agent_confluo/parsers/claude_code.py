"""Strictly read-only parser for Claude Code local project logs.

Reads ONLY:
  - ~/.claude/projects/**/*.jsonl (respects $CLAUDE_CONFIG_DIR)
  - Optional ~/.claude/statusline*.json passive quota snapshot (ZERO API/keychain reads)
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from ..models import CallEvent, ParsedFileResult, QuotaColumn, QuotaWindow, SessionMeta
from ..pricing import format_model_label
from .common import clean_title, format_reset_countdown, is_safe_regular_file, iter_jsonl_bounded, parse_ts, safe_int

_CL_LARGE_LINE = 262_144
_CL_TS_RE = re.compile(rb'"timestamp"\s*:\s*"([^"]+)"')
_CL_TYPE_RE = re.compile(rb'"type"\s*:\s*"([^"]+)"')
_CL_SUBTYPE_RE = re.compile(rb'"subtype"\s*:\s*"([^"]+)"')


def default_claude_root() -> Path:
    env_dir = os.environ.get("CLAUDE_CONFIG_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".claude"


def discover_claude_files(root: Path | None = None) -> list[Path]:
    base = (root or default_claude_root()) / "projects"
    if not base.is_dir() or base.is_symlink():
        return []
    try:
        return sorted(p for p in base.rglob("*.jsonl") if is_safe_regular_file(p, root=base))
    except OSError:
        return []


def parse_claude_file(
    file_path: Path,
    t3_sessions: dict[str, str] | None = None,
) -> ParsedFileResult:
    """Parse one Claude Code session JSONL file (zero synthetic durations, safe sidechain scoping).

    Token accounting invariant for Claude Code:
      - `input_tokens` is UNCACHED input ONLY.
      - `cache_read_input_tokens` and `cache_creation_input_tokens` are additive.
      - Streaming chunks share `message.id`; merge monotonically per `message.id` preserving thinking/tool blocks.
    """
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(platform="Claude Code", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)

    is_sidechain_file = file_path.stem.startswith("agent-")
    session_id = file_path.stem
    parent_session_id = ""
    t3_map = t3_sessions or {}
    first_user_prompt = ""
    cwd = ""
    error_count = 0
    checkpoint_count = 0
    pending_compaction = False
    last_trigger_ts = 0.0

    # Merge streaming chunks monotonically per message.id preserving encounter order
    msg_order: list[str] = []
    msg_map: dict[str, dict[str, Any]] = {}
    fallback_idx = 0

    try:
        for raw_line, tail_bytes, is_oversized in iter_jsonl_bounded(file_path, max_line_bytes=_CL_LARGE_LINE):
            if not raw_line.strip():
                continue
            # Fast-path oversized lines (>256 KB, e.g. pasted screenshots / huge tool_result blobs)
            if is_oversized:
                head = raw_line[:1024]
                tm = _CL_TYPE_RE.search(head)
                et_b = tm.group(1) if tm else b""
                if et_b == b"user":
                    tsm = _CL_TS_RE.search(head) or _CL_TS_RE.search(tail_bytes)
                    if tsm:
                        ts_v = parse_ts(tsm.group(1).decode("utf-8", "ignore"))
                        if ts_v > 0:
                            last_trigger_ts = ts_v
                elif et_b == b"system":
                    sm = _CL_SUBTYPE_RE.search(head)
                    if sm and sm.group(1) in (b"compact_boundary", b"microcompact_boundary"):
                        pending_compaction = True
                        checkpoint_count += 1
                continue
            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            sid = obj.get("sessionId")
            if obj.get("isSidechain") or is_sidechain_file:
                is_sidechain_file = True
                if isinstance(sid, str) and sid and sid != file_path.stem:
                    parent_session_id = sid
            elif isinstance(sid, str) and sid:
                session_id = sid
            if not cwd and isinstance(obj.get("cwd"), str):
                cwd = obj["cwd"]

            etype = obj.get("type")
            subtype = str(obj.get("subtype") or "")
            ev_ts = parse_ts(obj.get("timestamp"))
            if etype == "system" and subtype in ("compact_boundary", "microcompact_boundary"):
                pending_compaction = True
                checkpoint_count += 1
                continue

            if etype == "user":
                if ev_ts > 0:
                    last_trigger_ts = ev_ts
                if not first_user_prompt:
                    msg = obj.get("message")
                    if isinstance(msg, dict):
                        content = msg.get("content")
                        if isinstance(content, str):
                            first_user_prompt = content.strip()
                        elif isinstance(content, list):
                            for blk in content:
                                if isinstance(blk, dict) and blk.get("type") == "text" and blk.get("text"):
                                    first_user_prompt = str(blk["text"]).strip()
                                    break
                continue

            if obj.get("isApiErrorMessage"):
                error_count += 1

            msg = obj.get("message")
            if not isinstance(msg, dict) or msg.get("role") != "assistant":
                continue
            usage = msg.get("usage")
            if not isinstance(usage, dict):
                continue

            in_tok = max(0, safe_int(usage.get("input_tokens")))
            c_read = max(0, safe_int(usage.get("cache_read_input_tokens")))
            c_write = max(0, safe_int(usage.get("cache_creation_input_tokens")))
            out_tok = max(0, safe_int(usage.get("output_tokens")))
            if in_tok == 0 and c_read == 0 and c_write == 0 and out_tok == 0:
                continue

            raw_mid = str(msg.get("id") or "")
            if not raw_mid:
                fallback_idx += 1
                raw_mid = f"anon:{fallback_idx}"

            cmd = "final"
            thinking_chars = 0
            content = msg.get("content")
            if isinstance(content, list):
                for blk in content:
                    if not isinstance(blk, dict):
                        continue
                    btype = blk.get("type")
                    if btype == "tool_use" and blk.get("name"):
                        cmd = str(blk["name"])[:64]
                    elif btype == "thinking" and isinstance(blk.get("thinking"), str):
                        thinking_chars += len(blk["thinking"])

            ts = ev_ts if ev_ts > 0 else st.st_mtime
            reas_est = min(int(thinking_chars / 3.6), int(out_tok * 0.78)) if thinking_chars else 0
            if raw_mid not in msg_map:
                trig_ts = last_trigger_ts
                last_trigger_ts = 0.0
                meas_dur: float | None = None
                if trig_ts > 0 and ts > trig_ts:
                    d_cand = ts - trig_ts
                    if 0.35 <= d_cand <= 180.0:
                        meas_dur = d_cand
                msg_order.append(raw_mid)
                msg_map[raw_mid] = {
                    "raw_mid": raw_mid,
                    "ts": ts,
                    "trig_ts": trig_ts,
                    "dur": meas_dur,
                    "model_raw": str(msg.get("model") or "claude-sonnet-4-6"),
                    "uncached": in_tok,
                    "c_read": c_read,
                    "c_write": c_write,
                    "out": out_tok,
                    "reas": reas_est,
                    "cmd": cmd,
                    "is_err": bool(obj.get("isApiErrorMessage")),
                    "is_comp": pending_compaction,
                }
                pending_compaction = False
            else:
                prev = msg_map[raw_mid]
                prev["uncached"] = max(prev["uncached"], in_tok)
                prev["c_read"] = max(prev["c_read"], c_read)
                prev["c_write"] = max(prev["c_write"], c_write)
                prev["out"] = max(prev["out"], out_tok)
                prev["reas"] = min(max(prev["reas"], reas_est), prev["out"])
                if ts > prev["ts"]:
                    prev["ts"] = ts
                    pt = prev["trig_ts"]
                    if pt > 0 and ts > pt and 0.35 <= (ts - pt) <= 180.0:
                        prev["dur"] = ts - pt
                if cmd != "final" and prev["cmd"] == "final":
                    prev["cmd"] = cmd
                prev["is_err"] = prev["is_err"] or bool(obj.get("isApiErrorMessage"))
    except OSError:
        return ParsedFileResult(
            platform="Claude Code",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    client = "t3" if (session_id.lower() in t3_map or (parent_session_id and parent_session_id.lower() in t3_map)) else "native"
    calls: list[CallEvent] = []
    prev_ts = 0.0
    for idx, raw_mid in enumerate(msg_order, start=1):
        rec = msg_map[raw_mid]
        ts = rec["ts"]
        mdisp, msub = format_model_label(rec["model_raw"], "Claude Code")
        gap_sec = 0.0
        if prev_ts > 0 and ts > prev_ts:
            gap_sec = min(604800.0, ts - prev_ts)
        # Strictly measured duration from preceding user/tool_result -> assistant; NEVER fabricate synthetic durations!
        dur_sec = rec["dur"]
        calls.append(
            CallEvent(
                platform="Claude Code",
                session_id=session_id,
                call_id=f"{session_id}:{raw_mid}:{idx}",
                ts=ts,
                model_raw=rec["model_raw"],
                model_display=mdisp,
                model_sub=msub,
                client=client,
                uncached_input=rec["uncached"],
                cache_read_tokens=rec["c_read"],
                cache_write_tokens=rec["c_write"],
                output_tokens=rec["out"],
                reasoning_tokens=rec["reas"],
                duration_sec=round(dur_sec, 2) if dur_sec is not None else None,
                ttft_sec=None,
                gap_sec=round(gap_sec, 1),
                cmd=rec["cmd"],
                is_error=rec["is_err"],
                is_retry=rec["is_err"],
                is_compaction=bool(rec["is_comp"]),
                has_native_timing=False,
                turn_index=idx,
            )
        )
        prev_ts = ts

    title = clean_title(
        t3_map.get(session_id.lower()) or first_user_prompt or (Path(cwd).name if cwd else ""),
        fallback=f"Claude 会话 {session_id[:8]}",
    )
    session = SessionMeta(
        platform="Claude Code",
        session_id=session_id,
        title=title,
        client=client,
        source_path=str(file_path),
        cwd=cwd,
        originator="Claude Code",
        updated_ts=calls[-1].ts if calls else st.st_mtime,
        parent_session_id=parent_session_id,
        role_label="子代理" if parent_session_id else "",
    )
    return ParsedFileResult(
        platform="Claude Code",
        file_path=str(file_path),
        mtime_ns=st.st_mtime_ns,
        size_bytes=st.st_size,
        session=session,
        calls=calls,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )


def load_claude_statusline_quota(root: Path | None = None, now_ts: float | None = None) -> QuotaColumn | None:
    """Read optional passive Claude Code statusLine quota snapshot from disk."""
    base = root or default_claude_root()
    for cand in (
        base / "statusline_quota.json",
        base / "quota_snapshot.json",
    ):
        if not cand.is_file():
            continue
        try:
            raw = json.loads(cand.read_text(encoding="utf-8"))
            rl = raw.get("rate_limits") if isinstance(raw, dict) else None
            if not isinstance(rl, dict):
                continue
            w7 = rl.get("seven_day") or rl.get("weekly")
            w5 = rl.get("five_hour")
            if not isinstance(w7, dict):
                continue
            rem7 = max(0, min(100, int(round(100.0 - float(w7.get("used_percentage") or 0.0)))))
            rts7 = parse_ts(w7.get("resets_at"))
            w5_obj = None
            if isinstance(w5, dict):
                rem5 = max(0, min(100, int(round(100.0 - float(w5.get("used_percentage") or 0.0)))))
                rts5 = parse_ts(w5.get("resets_at"))
                w5_obj = QuotaWindow(
                    rem=rem5, est=rem5, reset=format_reset_countdown(rts5, rem5, now_ts=now_ts), reset_ts=rts5
                )
            return QuotaColumn(
                id="claude-main",
                platform="Claude Code",
                label="Claude Code",
                plan=str(raw.get("plan") or "Claude"),
                source="被动快照：Claude Code 官方 statusLine 本地落盘（零网络）",
                w7d=QuotaWindow(
                    rem=rem7, est=rem7, reset=format_reset_countdown(rts7, rem7, now_ts=now_ts), reset_ts=rts7
                ),
                w5h=w5_obj,
                can_sync=False,
                live_local=True,
                synced_ts=cand.stat().st_mtime,
            )
        except Exception:
            continue
    return None
