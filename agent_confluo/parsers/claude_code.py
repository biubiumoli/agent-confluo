"""Strictly read-only parser for Claude Code local project logs.

Reads ONLY:
  - ~/.claude/projects/**/*.jsonl & ~/.claude/transcripts/*.jsonl
  - ~/.config/claude/projects/**/*.jsonl (XDG path; respects multi-path $CLAUDE_CONFIG_DIR)
  - Optional ~/.claude/stats-cache.json (historical 52w heatmap beyond 30d transcript cleanup)
  - Optional ~/.claude/statusline*.json passive quota snapshot (ZERO API/keychain reads)
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

from ..models import CallEvent, ParsedFileResult, QuotaColumn, QuotaWindow, SessionMeta
from ..pricing import format_model_label
from .common import (
    classify_and_sanitize_error,
    clean_title,
    extract_json_object_after_key,
    extract_oversized_top_level_type,
    format_reset_countdown,
    is_safe_regular_file,
    iter_jsonl_bounded,
    jsonl_boundary_fingerprint,
    parse_ts,
    safe_int,
    scandir_safe_regular_files,
)

_CL_LARGE_LINE = 262_144
_CL_KEEP_BYTES = 4096
_CL_TS_RE = re.compile(rb'"timestamp"\s*:\s*"([^"]+)"')
_CL_TOP_TYPES = frozenset((b"assistant", b"user", b"system", b"progress", b"summary", b"custom-title"))
_CL_TOP_TYPE_RE = re.compile(rb'(?:(?<=^)|(?<=[{,\s]))"type"\s*:\s*"(assistant|user|system|progress|summary|custom-title)"')
_CL_ROLE_RE = re.compile(rb'"role"\s*:\s*"(assistant|user)"')
_CL_SUBTYPE_RE = re.compile(rb'"subtype"\s*:\s*"([^"]+)"')
_CL_SID_RE = re.compile(rb'"sessionId"\s*:\s*"([^"]+)"')
_CL_CWD_RE = re.compile(rb'"cwd"\s*:\s*"([^"]+)"')
_CL_MODEL_RE = re.compile(rb'"model"\s*:\s*"([^"]+)"')
_CL_REQ_ID_RE = re.compile(rb'"requestId"\s*:\s*"([^"]+)"')
_CL_MSG_ID_RE = re.compile(rb'"message"\s*:\s*\{.{0,512}?"id"\s*:\s*"([^"]+)"', re.S)
_CL_ANTH_ID_RE = re.compile(rb'"id"\s*:\s*"(msg_[^"]+)"')
_CL_TOOL_USE_RE = re.compile(
    rb'"type"\s*:\s*"tool_use"\s*,\s*(?:"id"\s*:\s*"[^"]*"\s*,\s*)?"name"\s*:\s*"([^"]+)"'
    rb'|"name"\s*:\s*"([^"]+)"\s*,\s*"type"\s*:\s*"tool_use"'
)
_CL_IS_META_RE = re.compile(rb'"isMeta"\s*:\s*true\b')
_CL_API_ERR_RE = re.compile(rb'"isApiErrorMessage"\s*:\s*true\b')
_CL_ERR_STR_RE = re.compile(rb'"error"\s*:\s*"((?:[^"\\]|\\.){1,512})"')
_CL_TEXT_SNIP_RE = re.compile(rb'"type"\s*:\s*"text"\s*,\s*"text"\s*:\s*"((?:[^"\\]|\\.){1,512})"')
_CL_DUR_MS_RE = re.compile(rb'"durationMs"\s*:\s*([0-9]+(?:\.[0-9]+)?)')
_CL_TOOL_RES_RE = re.compile(rb'"type"\s*:\s*"tool_result"')
_CL_NOISE_BLOCK_RE = re.compile(
    r"<(?:local-command-caveat|local-command-stdout|local-command-stderr|"
    r"command-name|command-message|command-args|system-reminder|"
    r"ide_opened_file|ide_selection)>.*?</(?:local-command-caveat|local-command-stdout|"
    r"local-command-stderr|command-name|command-message|command-args|system-reminder|"
    r"ide_opened_file|ide_selection)>",
    re.S | re.I,
)


def default_claude_root() -> Path:
    env_dir = os.environ.get("CLAUDE_CONFIG_DIR")
    if env_dir:
        first = env_dir.split(",")[0].strip()
        if first:
            return Path(first).expanduser()
    return Path.home() / ".claude"


def claude_config_roots(root: Path | None = None) -> list[Path]:
    """Return all Claude Code config directories (supports comma-separated `$CLAUDE_CONFIG_DIR` & XDG)."""
    if root is not None:
        return [root]
    cands: list[Path] = []
    env_dir = os.environ.get("CLAUDE_CONFIG_DIR")
    if env_dir:
        for part in env_dir.split(","):
            s = part.strip()
            if s:
                cands.append(Path(s).expanduser())
    if not cands:
        cands.append(Path.home() / ".claude")
        xdg = os.environ.get("XDG_CONFIG_HOME")
        if xdg and os.path.isabs(xdg):
            cands.append(Path(xdg).expanduser() / "claude")
        else:
            cands.append(Path.home() / ".config" / "claude")
    out: list[Path] = []
    seen: set[str] = set()
    for p in cands:
        key = str(p.expanduser())
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out


def discover_claude_files(root: Path | None = None) -> list[Path]:
    files: list[Path] = []
    seen_ids: set[tuple[int, int] | str] = set()
    for cfg_root in claude_config_roots(root):
        for sub, recursive in (("projects", True), ("transcripts", False)):
            base = cfg_root / sub
            for p, st in scandir_safe_regular_files(base, (".jsonl",), recursive=recursive):
                dedup_key: tuple[int, int] | str
                if st.st_ino:
                    dedup_key = (st.st_dev, st.st_ino)
                else:
                    try:
                        dedup_key = str(p.resolve())
                    except OSError:
                        dedup_key = str(p)
                if dedup_key not in seen_ids:
                    seen_ids.add(dedup_key)
                    files.append(p)
    return sorted(files)


def load_claude_historical_daily_tokens(root: Path | None = None) -> dict[tuple[int, int, int], int]:
    """Read historical daily token totals from Claude Code `stats-cache.json` (zero network).

    Preserves 52-week heatmap activity for sessions older than Claude Code's 30-day
    `cleanupPeriodDays` transcript pruning window.
    """
    daily: dict[tuple[int, int, int], int] = defaultdict(int)
    for cfg_root in claude_config_roots(root):
        sc_path = cfg_root / "stats-cache.json"
        if not is_safe_regular_file(sc_path, root=cfg_root):
            continue
        try:
            raw = json.loads(sc_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(raw, dict):
            continue
        entries = raw.get("dailyModelTokens")
        if not isinstance(entries, list):
            continue
        for item in entries:
            if not isinstance(item, dict):
                continue
            d_str = item.get("date")
            if not isinstance(d_str, str) or len(d_str) < 10:
                continue
            try:
                d_obj = date.fromisoformat(d_str[:10])
            except ValueError:
                continue
            tbm = item.get("tokensByModel")
            if not isinstance(tbm, dict):
                continue
            day_sum = 0
            for val in tbm.values():
                if isinstance(val, dict):
                    day_sum += (
                        safe_int(val.get("inputTokens"))
                        + safe_int(val.get("outputTokens"))
                        + safe_int(val.get("cacheReadInputTokens"))
                        + safe_int(val.get("cacheCreationInputTokens"))
                    )
                else:
                    day_sum += safe_int(val)
            if day_sum > 0:
                dk = (d_obj.year, d_obj.month, d_obj.day)
                daily[dk] = max(daily[dk], day_sum)
    return dict(daily)


def _extract_clean_user_prompt(content: Any) -> str:
    """Return usable user prompt text, stripping Claude Code internal command/caveat XML wrappers."""
    raw = ""
    if isinstance(content, str):
        raw = content
    elif isinstance(content, list):
        parts: list[str] = []
        for blk in content:
            if isinstance(blk, dict) and blk.get("type") == "text" and blk.get("text"):
                parts.append(str(blk["text"]))
        raw = "\n".join(parts)
    if not raw:
        return ""
    stripped = _CL_NOISE_BLOCK_RE.sub(" ", raw).strip()
    return stripped


def _extract_claude_usage(usage: dict[str, Any]) -> tuple[int, int, int, int, int]:
    """Extract `(uncached_input, cache_read, cache_write, cache_write_1h, output)` honoring nested 5m/1h TTL buckets."""
    in_tok = max(0, safe_int(usage.get("input_tokens")))
    c_read = max(0, safe_int(usage.get("cache_read_input_tokens")))
    c_write = max(0, safe_int(usage.get("cache_creation_input_tokens")))
    c_write_1h = 0
    cc_nested = usage.get("cache_creation")
    if isinstance(cc_nested, dict):
        eph_5m = max(0, safe_int(cc_nested.get("ephemeral_5m_input_tokens")))
        c_write_1h = max(0, safe_int(cc_nested.get("ephemeral_1h_input_tokens")))
        c_write = max(c_write, eph_5m + c_write_1h)
    out_tok = max(0, safe_int(usage.get("output_tokens")))
    return in_tok, c_read, c_write, c_write_1h, out_tok


def _decode_cl_json_str(raw: bytes) -> str:
    try:
        return str(json.loads(b'"' + raw + b'"')).strip()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return raw.decode("utf-8", errors="ignore").strip()


def _extract_claude_error_msg(obj: dict[str, Any], msg: dict[str, Any] | None) -> str:
    raw_err = obj.get("error")
    err_str = ""
    if isinstance(raw_err, str):
        err_str = raw_err.strip()
    elif isinstance(raw_err, dict):
        err_str = str(raw_err.get("message") or raw_err.get("type") or raw_err.get("error") or "").strip()
    text_snip = ""
    if isinstance(msg, dict):
        content = msg.get("content")
        if isinstance(content, str):
            text_snip = content.strip()[:300]
        elif isinstance(content, list):
            for blk in content:
                if isinstance(blk, dict) and blk.get("type") == "text" and isinstance(blk.get("text"), str):
                    t = blk["text"].strip()
                    if t:
                        text_snip = t[:300]
                        break
    if err_str and err_str.lower() not in ("unknown", "true", "error"):
        if text_snip and err_str.lower() not in text_snip.lower():
            return f"{err_str}: {text_snip}"
        return text_snip or err_str
    return text_snip or err_str


def parse_claude_file(
    file_path: Path,
    t3_sessions: dict[str, str] | None = None,
    otel_timings: dict[str, Any] | None = None,
    *,
    resume_state: dict[str, Any] | None = None,
    out_state: dict[str, Any] | None = None,
) -> ParsedFileResult:
    """Parse one Claude Code session JSONL file (zero synthetic durations, safe sidechain scoping).

    Token accounting invariant for Claude Code:
      - `input_tokens` is UNCACHED input ONLY.
      - `cache_read_input_tokens` and `cache_creation_input_tokens` are additive.
      - Streaming chunks share `message.id` (or `requestId`); merge monotonically preserving thinking/tool blocks.
    """
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(platform="Claude Code", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)

    is_subagent_path = file_path.stem.startswith("agent-") or "subagents" in file_path.parts
    t3_map = t3_sessions or {}
    start_offset = 0
    if resume_state is not None and not otel_timings:
        start_offset = int(resume_state["offset"])
        is_sidechain_file = bool(resume_state["is_sidechain_file"])
        saw_primary_entry = bool(resume_state["saw_primary_entry"])
        session_id = str(resume_state["session_id"])
        parent_session_id = str(resume_state["parent_session_id"])
        custom_title = str(resume_state["custom_title"])
        summary_title = str(resume_state["summary_title"])
        first_user_prompt = str(resume_state["first_user_prompt"])
        cwd = str(resume_state["cwd"])
        error_count = int(resume_state["error_count"])
        checkpoint_count = int(resume_state["checkpoint_count"])
        pending_compaction = bool(resume_state["pending_compaction"])
        last_trigger_ts = float(resume_state["last_trigger_ts"])
        msg_order: list[str] = list(resume_state["msg_order"])
        msg_map: dict[str, dict[str, Any]] = {k: dict(v) for k, v in resume_state["msg_map"].items()}
        fallback_idx = int(resume_state["fallback_idx"])
        turn_mids: list[str] = list(resume_state["turn_mids"])
        turn_has_tool = bool(resume_state["turn_has_tool"])
        is_fork_file = bool(resume_state.get("is_fork_file", False))
        fork_ts = float(resume_state.get("fork_ts", 0.0))
    else:
        is_sidechain_file = is_subagent_path
        saw_primary_entry = False
        session_id = file_path.stem
        parent_session_id = ""
        if is_subagent_path and file_path.parent.name == "subagents":
            cand_parent = file_path.parent.parent.name
            if cand_parent and cand_parent != file_path.stem:
                parent_session_id = cand_parent

        custom_title = ""
        summary_title = ""
        first_user_prompt = ""
        cwd = ""
        error_count = 0
        checkpoint_count = 0
        pending_compaction = False
        last_trigger_ts = 0.0

        # Merge streaming chunks monotonically per message.id / requestId preserving encounter order
        msg_order = []
        msg_map = {}
        fallback_idx = 0
        turn_mids = []
        turn_has_tool = False
        is_fork_file = False
        fork_ts = 0.0

    def _apply_turn_duration(dur_ms_val: object) -> None:
        nonlocal turn_mids, turn_has_tool
        if not turn_mids or dur_ms_val is None or isinstance(dur_ms_val, bool):
            turn_mids = []
            turn_has_tool = False
            return
        try:
            dur_s = float(dur_ms_val) / 1000.0
        except (TypeError, ValueError):
            turn_mids = []
            turn_has_tool = False
            return
        if not math.isfinite(dur_s) or not (0.1 <= dur_s <= 3600.0):
            turn_mids = []
            turn_has_tool = False
            return
        if len(turn_mids) == 1 and not turn_has_tool:
            rec = msg_map.get(turn_mids[0])
            if rec is not None and 0.35 <= dur_s <= 300.0:
                rec["dur"] = round(dur_s, 3)
        elif turn_has_tool:
            known_llm = sum(float(msg_map[m]["dur"] or 0.0) for m in turn_mids if m in msg_map)
            leftover = max(0.0, dur_s - known_llm)
            last_rec = msg_map.get(turn_mids[-1])
            if last_rec is not None and leftover > 0.1 and float(last_rec.get("tool_sec") or 0.0) == 0.0:
                last_rec["tool_sec"] = min(300.0, round(leftover, 2))
        turn_mids = []
        turn_has_tool = False

    def _record_assistant(
        *,
        raw_mid: str,
        req_id: str = "",
        ev_ts: float,
        model_raw: str,
        in_tok: int,
        c_read: int,
        c_write: int,
        c_write_1h: int = 0,
        out_tok: int,
        thinking_chars: int = 0,
        cmd: str,
        is_api_err: bool,
        err_msg: str = "",
        entry_sid: str = "",
        is_fork_copy: bool = False,
    ) -> None:
        nonlocal fallback_idx, last_trigger_ts, pending_compaction, turn_has_tool
        if not raw_mid:
            fallback_idx += 1
            raw_mid = f"anon:{fallback_idx}"
        has_ev_ts = ev_ts > 0.0
        ts = ev_ts if has_ev_ts else st.st_mtime
        if cmd != "final":
            turn_has_tool = True
        if raw_mid not in msg_map:
            trig_ts = last_trigger_ts
            last_trigger_ts = 0.0
            meas_dur: float | None = None
            if trig_ts > 0 and ts > trig_ts:
                d_cand = ts - trig_ts
                if 0.35 <= d_cand <= 180.0:
                    meas_dur = d_cand
            msg_order.append(raw_mid)
            turn_mids.append(raw_mid)
            msg_map[raw_mid] = {
                "raw_mid": raw_mid,
                "req_id": req_id,
                "ts": ts,
                "has_ev_ts": has_ev_ts,
                "entry_sid": entry_sid,
                "is_fork_copy": bool(is_fork_copy),
                "trig_ts": trig_ts,
                "dur": meas_dur,
                "ttft": None,
                "has_native": False,
                "tool_sec": 0.0,
                "model_raw": model_raw or "claude-sonnet-4-6",
                "uncached": in_tok,
                "c_read": c_read,
                "c_write": c_write,
                "c_write_1h": c_write_1h,
                "out": out_tok,
                "thinking_chars": max(0, int(thinking_chars)),
                "cmd": cmd,
                "is_err": is_api_err,
                "err_msg": err_msg,
                "is_comp": pending_compaction,
            }
            pending_compaction = False
        else:
            prev = msg_map[raw_mid]
            if req_id and not prev.get("req_id"):
                prev["req_id"] = req_id
            if entry_sid and not prev.get("entry_sid"):
                prev["entry_sid"] = entry_sid
            if is_fork_copy:
                prev["is_fork_copy"] = True
            if has_ev_ts:
                prev["has_ev_ts"] = True
            prev["uncached"] = max(prev["uncached"], in_tok)
            prev["c_read"] = max(prev["c_read"], c_read)
            prev["c_write"] = max(prev["c_write"], c_write)
            prev["c_write_1h"] = max(int(prev.get("c_write_1h") or 0), c_write_1h)
            prev["out"] = max(prev["out"], out_tok)
            prev["thinking_chars"] = int(prev.get("thinking_chars") or 0) + max(0, int(thinking_chars))
            if model_raw and prev["model_raw"] == "claude-sonnet-4-6":
                prev["model_raw"] = model_raw
            if ts > prev["ts"]:
                prev["ts"] = ts
                pt = prev["trig_ts"]
                if pt > 0 and ts > pt and 0.35 <= (ts - pt) <= 180.0:
                    prev["dur"] = ts - pt
            if cmd != "final" and prev["cmd"] == "final":
                prev["cmd"] = cmd
            prev["is_err"] = prev["is_err"] or is_api_err
            if err_msg and not prev.get("err_msg"):
                prev["err_msg"] = err_msg

    offset_tracker: list[int] | None = [] if (out_state is not None and not otel_timings) else None
    try:
        for raw_line, tail_bytes, is_oversized in iter_jsonl_bounded(
            file_path,
            max_line_bytes=_CL_LARGE_LINE,
            head_keep=_CL_KEEP_BYTES,
            tail_keep=_CL_KEEP_BYTES,
            start_offset=start_offset,
            offset_out=offset_tracker,
        ):
            if not raw_line.strip():
                continue
            # Fast-path oversized lines (>256 KB, e.g. pasted screenshots or huge Write/Edit tool_use calls)
            if is_oversized:
                head = raw_line
                et_b = extract_oversized_top_level_type(head, tail_bytes, allowed=_CL_TOP_TYPES)
                if not et_b:
                    tm_fb = _CL_TOP_TYPE_RE.search(tail_bytes) or _CL_TOP_TYPE_RE.search(head)
                    if tm_fb:
                        et_b = tm_fb.group(1)
                    else:
                        rm_fb = _CL_ROLE_RE.search(head) or _CL_ROLE_RE.search(tail_bytes)
                        if rm_fb:
                            et_b = rm_fb.group(1)
                if et_b == b"progress":
                    continue
                if not cwd:
                    cm = _CL_CWD_RE.search(head) or _CL_CWD_RE.search(tail_bytes)
                    if cm:
                        cwd = cm.group(1).decode("utf-8", "ignore")
                sid_m = _CL_SID_RE.search(head) or _CL_SID_RE.search(tail_bytes)
                ov_sid_val = ""
                if sid_m:
                    ov_sid = sid_m.group(1).decode("utf-8", "ignore")
                    ov_sid_val = ov_sid
                    if is_sidechain_file:
                        if ov_sid and ov_sid != file_path.stem:
                            parent_session_id = ov_sid
                    elif ov_sid and not saw_primary_entry and not is_subagent_path:
                        session_id = ov_sid
                if et_b == b"user":
                    if not (_CL_IS_META_RE.search(head) or _CL_IS_META_RE.search(tail_bytes)):
                        if _CL_TOOL_RES_RE.search(head) or _CL_TOOL_RES_RE.search(tail_bytes):
                            turn_has_tool = True
                        else:
                            turn_mids = []
                            turn_has_tool = False
                        tsm = _CL_TS_RE.search(head) or _CL_TS_RE.search(tail_bytes)
                        if tsm:
                            ts_v = parse_ts(tsm.group(1).decode("utf-8", "ignore"))
                            if ts_v > 0:
                                last_trigger_ts = ts_v
                elif et_b == b"system":
                    sm = _CL_SUBTYPE_RE.search(head) or _CL_SUBTYPE_RE.search(tail_bytes)
                    if sm and sm.group(1) in (b"compact_boundary", b"microcompact_boundary"):
                        pending_compaction = True
                        checkpoint_count += 1
                    elif sm and sm.group(1) == b"turn_duration":
                        dm = _CL_DUR_MS_RE.search(head) or _CL_DUR_MS_RE.search(tail_bytes)
                        if dm:
                            _apply_turn_duration(dm.group(1).decode("utf-8", "ignore"))
                elif et_b == b"assistant":
                    is_api_err = bool(_CL_API_ERR_RE.search(head) or _CL_API_ERR_RE.search(tail_bytes))
                    ov_err_msg = ""
                    if is_api_err:
                        error_count += 1
                        em_m = _CL_ERR_STR_RE.search(tail_bytes) or _CL_ERR_STR_RE.search(head)
                        tx_m = _CL_TEXT_SNIP_RE.search(head) or _CL_TEXT_SNIP_RE.search(tail_bytes)
                        em_s = _decode_cl_json_str(em_m.group(1)) if em_m else ""
                        tx_s = _decode_cl_json_str(tx_m.group(1))[:300] if tx_m else ""
                        if em_s and em_s.lower() not in ("unknown", "true", "error"):
                            ov_err_msg = f"{em_s}: {tx_s}" if (tx_s and em_s.lower() not in tx_s.lower()) else (tx_s or em_s)
                        else:
                            ov_err_msg = tx_s or em_s
                    usage_ov = extract_json_object_after_key(
                        tail_bytes, b"usage", from_end=True
                    ) or extract_json_object_after_key(head, b"usage", from_end=False)
                    if isinstance(usage_ov, dict):
                        in_tok, c_read, c_write, c_write_1h, out_tok = _extract_claude_usage(usage_ov)
                        if in_tok or c_read or c_write or out_tok:
                            mm_id = (
                                _CL_MSG_ID_RE.search(head)
                                or _CL_MSG_ID_RE.search(tail_bytes)
                                or _CL_ANTH_ID_RE.search(head)
                                or _CL_ANTH_ID_RE.search(tail_bytes)
                                or _CL_REQ_ID_RE.search(tail_bytes)
                                or _CL_REQ_ID_RE.search(head)
                            )
                            ov_mid = mm_id.group(1).decode("utf-8", "ignore") if mm_id else ""
                            rq_m = _CL_REQ_ID_RE.search(tail_bytes) or _CL_REQ_ID_RE.search(head)
                            ov_req_id = rq_m.group(1).decode("utf-8", "ignore") if rq_m else ""
                            mm_mod = _CL_MODEL_RE.search(head) or _CL_MODEL_RE.search(tail_bytes)
                            ov_mod = mm_mod.group(1).decode("utf-8", "ignore") if mm_mod else "claude-sonnet-4-6"
                            tsm = _CL_TS_RE.search(head) or _CL_TS_RE.search(tail_bytes)
                            ov_ts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                            tm_tool = _CL_TOOL_USE_RE.search(head) or _CL_TOOL_USE_RE.search(tail_bytes)
                            ov_cmd = (tm_tool.group(1) or tm_tool.group(2)).decode("utf-8", "ignore")[:64] if tm_tool else "final"
                            _record_assistant(
                                raw_mid=ov_mid,
                                req_id=ov_req_id,
                                ev_ts=ov_ts,
                                model_raw=ov_mod,
                                in_tok=in_tok,
                                c_read=c_read,
                                c_write=c_write,
                                c_write_1h=c_write_1h,
                                out_tok=out_tok,
                                thinking_chars=0,
                                cmd=ov_cmd,
                                is_api_err=is_api_err,
                                err_msg=ov_err_msg,
                                entry_sid=ov_sid_val,
                            )
                continue
            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            etype = obj.get("type")
            if etype == "progress":
                continue

            if etype == "summary":
                s_txt = obj.get("summary")
                if isinstance(s_txt, str) and s_txt.strip():
                    summary_title = s_txt.strip()
                continue

            if etype == "custom-title":
                ct_txt = obj.get("customTitle") or obj.get("title")
                if isinstance(ct_txt, str) and ct_txt.strip():
                    custom_title = ct_txt.strip()
                continue

            sid = obj.get("sessionId")
            entry_sid_str = sid.strip() if isinstance(sid, str) and sid.strip() else ""
            entry_has_fork_marker = bool(
                obj.get("forkedFrom")
                or obj.get("forked_from")
                or obj.get("parentSessionId")
                or obj.get("parent_session_id")
                or obj.get("isFork")
            )
            if entry_has_fork_marker:
                is_fork_file = True
                # Only derive fork_ts from explicit `forkedAt` or a non-turn header/system record
                # (never from an inherited `user`/`assistant` turn's own timestamp!)
                raw_fork_ts = (
                    obj.get("forkedAt")
                    if obj.get("forkedAt") is not None
                    else (obj.get("timestamp") if etype not in ("user", "assistant") else None)
                )
                fts = parse_ts(raw_fork_ts) if raw_fork_ts is not None else 0.0
                if fts > 0.0 and fork_ts <= 0.0:
                    fork_ts = fts
            entry_is_sidechain = bool(obj.get("isSidechain"))
            if is_sidechain_file:
                if isinstance(sid, str) and sid and sid != file_path.stem:
                    parent_session_id = sid
            elif entry_is_sidechain:
                # Only treat the whole file as a subagent if no primary turns were seen AND sid differs from filename
                if not saw_primary_entry and isinstance(sid, str) and sid and sid != file_path.stem:
                    is_sidechain_file = True
                    parent_session_id = sid
            else:
                if etype in ("user", "assistant") or (isinstance(sid, str) and sid):
                    saw_primary_entry = True
                if isinstance(sid, str) and sid:
                    session_id = sid

            if not cwd and isinstance(obj.get("cwd"), str):
                cwd = obj["cwd"]

            subtype = str(obj.get("subtype") or "")
            ev_ts = parse_ts(obj.get("timestamp"))
            if etype == "system" and subtype in ("compact_boundary", "microcompact_boundary"):
                pending_compaction = True
                checkpoint_count += 1
                continue
            if etype == "system" and subtype == "turn_duration":
                _apply_turn_duration(obj.get("durationMs"))
                continue

            if etype == "user":
                if not obj.get("isMeta"):
                    msg = obj.get("message")
                    content_u = msg.get("content") if isinstance(msg, dict) else None
                    is_tool_result_u = isinstance(content_u, list) and any(
                        isinstance(blk, dict) and blk.get("type") == "tool_result" for blk in content_u
                    )
                    if is_tool_result_u:
                        turn_has_tool = True
                    else:
                        turn_mids = []
                        turn_has_tool = False
                    if ev_ts > 0:
                        last_trigger_ts = ev_ts
                    if not first_user_prompt and isinstance(msg, dict):
                        cand = _extract_clean_user_prompt(content_u)
                        if cand:
                            first_user_prompt = cand
                continue

            is_api_err = bool(obj.get("isApiErrorMessage"))
            if is_api_err:
                error_count += 1

            msg = obj.get("message")
            if not isinstance(msg, dict) or msg.get("role") != "assistant":
                continue
            usage = msg.get("usage")
            if not isinstance(usage, dict):
                continue

            in_tok, c_read, c_write, c_write_1h, out_tok = _extract_claude_usage(usage)
            if in_tok == 0 and c_read == 0 and c_write == 0 and out_tok == 0:
                continue

            raw_mid = str(msg.get("id") or obj.get("requestId") or "")
            req_id_val = str(obj.get("requestId") or "")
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

            err_msg = _extract_claude_error_msg(obj, msg) if is_api_err else ""
            _record_assistant(
                raw_mid=raw_mid,
                req_id=req_id_val,
                ev_ts=ev_ts,
                model_raw=str(msg.get("model") or "claude-sonnet-4-6"),
                in_tok=in_tok,
                c_read=c_read,
                c_write=c_write,
                c_write_1h=c_write_1h,
                out_tok=out_tok,
                thinking_chars=thinking_chars,
                cmd=cmd,
                is_api_err=is_api_err,
                err_msg=err_msg,
                entry_sid=entry_sid_str,
                is_fork_copy=entry_has_fork_marker,
            )
    except OSError:
        return ParsedFileResult(
            platform="Claude Code",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    if out_state is not None and not otel_timings and offset_tracker and len(offset_tracker) == 2 and offset_tracker[1] == 0:
        end_off = offset_tracker[0]
        if end_off > 0:
            fp = jsonl_boundary_fingerprint(file_path, end_off)
            if fp is not None:
                out_state.clear()
                out_state.update(
                    {
                        "platform": "Claude Code",
                        "ino": st.st_ino,
                        "offset": end_off,
                        "fp": fp,
                        "is_sidechain_file": is_sidechain_file,
                        "saw_primary_entry": saw_primary_entry,
                        "session_id": session_id,
                        "parent_session_id": parent_session_id,
                        "custom_title": custom_title,
                        "summary_title": summary_title,
                        "first_user_prompt": first_user_prompt,
                        "cwd": cwd,
                        "error_count": error_count,
                        "checkpoint_count": checkpoint_count,
                        "pending_compaction": pending_compaction,
                        "last_trigger_ts": last_trigger_ts,
                        "msg_order": list(msg_order),
                        "msg_map": {k: dict(v) for k, v in msg_map.items()},
                        "fallback_idx": fallback_idx,
                        "turn_mids": list(turn_mids),
                        "turn_has_tool": turn_has_tool,
                        "is_fork_file": is_fork_file,
                        "fork_ts": fork_ts,
                    }
                )

    # Enrich with optional local loopback OTLP `claude_code.api_request` exact duration_ms (and future ttft_ms)
    if msg_order and otel_timings:
        by_req = otel_timings.get("by_req") or {}
        sess_otel = list((otel_timings.get("by_sess") or {}).get(session_id, []))
        used_otel: set[int] = set()
        for raw_mid in msg_order:
            rec = msg_map[raw_mid]
            rq = str(rec.get("req_id") or "")
            matched = by_req.get(rq) if rq else None
            if matched is None and sess_otel:
                best = None
                best_dt = 15.1
                for cand in sess_otel:
                    if id(cand) in used_otel:
                        continue
                    if cand["out"] > 0 and rec["out"] > 0 and cand["out"] != rec["out"]:
                        continue
                    dt = abs(cand["ts"] - rec["ts"]) if (cand["ts"] > 0 and rec["ts"] > 0) else 0.0
                    if dt < best_dt:
                        best_dt = dt
                        best = cand
                matched = best
            if matched is not None and id(matched) not in used_otel:
                used_otel.add(id(matched))
                odur = float(matched["dur_sec"])
                if 0.05 <= odur <= 600.0:
                    rec["dur"] = round(odur, 3)
                    ottft = matched.get("ttft_sec")
                    if ottft is not None and 0.01 <= float(ottft) < odur - 0.15:
                        rec["ttft"] = round(float(ottft), 3)
                        rec["has_native"] = True

    client = "t3" if (session_id.lower() in t3_map or (parent_session_id and parent_session_id.lower() in t3_map)) else "native"
    calls: list[CallEvent] = []
    prev_ts = 0.0
    has_per_turn_fork_markers = any(bool(msg_map[m].get("is_fork_copy")) for m in msg_order)
    for idx, raw_mid in enumerate(msg_order, start=1):
        rec = msg_map[raw_mid]
        ts = rec["ts"]
        mdisp, msub = format_model_label(rec["model_raw"], "Claude Code")
        gap_sec = 0.0
        if prev_ts > 0 and ts > prev_ts:
            gap_sec = min(604800.0, ts - prev_ts)
        # Strictly measured duration from OTLP / turn_duration / preceding user->assistant; NEVER fabricate synthetic!
        dur_sec = rec["dur"]
        err_kind, err_sum = classify_and_sanitize_error(
            str(rec.get("err_msg") or ""),
            is_error=bool(rec["is_err"]),
            is_retry=bool(rec["is_err"]),
            platform="Claude Code",
        )
        req_id_s = str(rec.get("req_id") or "").strip()
        has_real_mid = bool(raw_mid and not raw_mid.startswith("anon:"))
        primary_id = raw_mid if has_real_mid else req_id_s
        has_ev_ts_rec = bool(rec.get("has_ev_ts", True))
        if primary_id:
            if len(primary_id) >= 12:
                dkey = f"cl:{primary_id}" if has_real_mid else f"cl_req:{primary_id}"
            elif has_ev_ts_rec:
                dkey = f"cl_s:{primary_id}:{ts:.3f}:{rec['uncached']}:{rec['c_read']}:{rec['c_write']}:{rec['out']}"
            else:
                dkey = ""
        elif has_ev_ts_rec:
            fp_src = f"{ts:.3f}|{rec['model_raw'].lower()}|{rec['uncached']}|{rec['c_read']}|{rec['c_write']}|{rec['out']}|{rec['cmd']}"
            dkey = f"cl_fp:{hashlib.sha256(fp_src.encode('utf-8')).hexdigest()[:24]}"
        else:
            dkey = ""
        rec_esid = str(rec.get("entry_sid") or "")
        is_inherited_copy = bool(
            rec.get("is_fork_copy")
            or (rec_esid and rec_esid != session_id and not is_sidechain_file)
        )
        if not is_inherited_copy and is_fork_file:
            if fork_ts > 0.0:
                is_inherited_copy = ts < fork_ts
            elif not has_per_turn_fork_markers:
                is_inherited_copy = True
        drank = 1 if is_inherited_copy else 0
        thinking_chars_tot = int(rec.get("thinking_chars") or 0)
        out_tok_final = int(rec["out"])
        reas_final = (
            min(int(thinking_chars_tot / 3.6), int(out_tok_final * 0.78))
            if (thinking_chars_tot > 0 and out_tok_final > 0)
            else 0
        )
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
                output_tokens=out_tok_final,
                reasoning_tokens=reas_final,
                duration_sec=round(dur_sec, 3) if dur_sec is not None else None,
                ttft_sec=rec.get("ttft"),
                tool_sec=round(float(rec.get("tool_sec") or 0.0), 2),
                gap_sec=round(gap_sec, 1),
                cmd=rec["cmd"],
                is_error=rec["is_err"],
                is_retry=rec["is_err"],
                is_compaction=bool(rec["is_comp"]),
                has_native_timing=bool(rec.get("has_native")),
                turn_index=idx,
                error_kind=err_kind,
                error_summary=err_sum,
                cache_write_1h_tokens=min(rec["c_write"], int(rec.get("c_write_1h") or 0)),
                dedup_key=dkey,
                dedup_rank=drank,
            )
        )
        prev_ts = ts

    title = clean_title(
        t3_map.get(session_id.lower())
        or custom_title
        or summary_title
        or first_user_prompt
        or (Path(cwd).name if cwd else ""),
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


def _extract_quota_remaining_pct(win: dict[str, Any]) -> int | None:
    used = win.get("used_percentage")
    if used is not None and not isinstance(used, bool):
        try:
            return max(0, min(100, int(round(100.0 - float(used)))))
        except (TypeError, ValueError):
            pass
    rem = win.get("remaining_percentage")
    if rem is not None and not isinstance(rem, bool):
        try:
            return max(0, min(100, int(round(float(rem)))))
        except (TypeError, ValueError):
            pass
    return None


def load_claude_statusline_quota(root: Path | None = None, now_ts: float | None = None) -> QuotaColumn | None:
    """Read optional passive Claude Code statusLine quota snapshot from disk."""
    for base in claude_config_roots(root):
        for cand in (
            base / "statusline_quota.json",
            base / "quota_snapshot.json",
        ):
            if not is_safe_regular_file(cand, root=base):
                continue
            try:
                raw = json.loads(cand.read_text(encoding="utf-8"))
                rl = raw.get("rate_limits") if isinstance(raw, dict) else None
                if not isinstance(rl, dict):
                    continue
                w7 = rl.get("seven_day") or rl.get("weekly")
                w5 = rl.get("five_hour")
                w7_obj: QuotaWindow | None = None
                w5_obj: QuotaWindow | None = None
                if isinstance(w7, dict):
                    rem7 = _extract_quota_remaining_pct(w7)
                    if rem7 is not None:
                        rts7 = parse_ts(w7.get("resets_at"))
                        w7_obj = QuotaWindow(
                            rem=rem7,
                            est=rem7,
                            reset=format_reset_countdown(rts7, rem7, now_ts=now_ts),
                            reset_ts=rts7,
                        )
                if isinstance(w5, dict):
                    rem5 = _extract_quota_remaining_pct(w5)
                    if rem5 is not None:
                        rts5 = parse_ts(w5.get("resets_at"))
                        w5_obj = QuotaWindow(
                            rem=rem5,
                            est=rem5,
                            reset=format_reset_countdown(rts5, rem5, now_ts=now_ts),
                            reset_ts=rts5,
                        )
                if w7_obj is None and w5_obj is None:
                    continue
                return QuotaColumn(
                    id="claude-main",
                    platform="Claude Code",
                    label="Claude Code",
                    plan=str(raw.get("plan") or "Claude"),
                    source="被动快照：Claude Code 官方 statusLine 本地落盘（零网络）",
                    w7d=w7_obj,
                    w5h=w5_obj,
                    can_sync=False,
                    live_local=True,
                    synced_ts=cand.stat().st_mtime,
                )
            except Exception:
                continue
    return None
