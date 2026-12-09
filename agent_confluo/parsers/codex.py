"""Strictly read-only, byte-prefiltered parser for Codex local session logs.

Reads ONLY:
  - ~/.codex/sessions/**/*.jsonl (and archived_sessions/**/*.jsonl)
  - ~/.codex/session_index.jsonl (thread titles)
  - ~/.codex/state_5.sqlite (?mode=ro: parent-child spawn edges + pruned historical activity)
NEVER reads auth.json, credentials, cookies, or any secret file.
Extracts live subscription `rate_limits` directly from disk with ZERO network calls!
"""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from ..models import CallEvent, ParsedFileResult, QuotaColumn, QuotaWindow, SessionMeta
from ..pricing import format_model_label
from .common import (
    clean_title,
    format_reset_countdown,
    is_safe_regular_file,
    iter_jsonl_bounded,
    open_third_party_sqlite_ro,
    parse_ts,
    safe_int,
)


_LARGE_LINE_BYTES = 262_144
_B_TS_RE = re.compile(rb'"timestamp"\s*:\s*"([^"]+)"')
_B_CALL_ID_RE = re.compile(rb'"call_id"\s*:\s*"([^"]+)"')
_B_NAME_RE = re.compile(rb'"name"\s*:\s*"([^"]{1,64})"')
_B_COMPACTED_RE = re.compile(rb'"type"\s*:\s*"compacted"')
_B_PTYPE_RE = re.compile(rb'"payload"\s*:\s*\{[^}]{0,256}"type"\s*:\s*"([^"]+)"')


_NEEDLES = (
    b'"token_usage_record"',
    b'"token_count"',
    b'"item_completed"',
    b'"session_meta"',
    b'"turn_context"',
    b'"task_started"',
    b'"turn_aborted"',
    b'"custom_tool_call"',
    b'"function_call"',
    b'"custom_tool_call_output"',
    b'"function_call_output"',
    b'"context_compacted"',
    b'"compacted"',
    b'"compaction"',
)


def default_codex_home() -> Path:
    env_dir = os.environ.get("CODEX_HOME")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".codex"


def discover_codex_files(root: Path | None = None) -> list[Path]:
    base = root or default_codex_home()
    files: list[Path] = []
    for sub in ("sessions", "archived_sessions"):
        d = base / sub
        if not d.is_dir() or d.is_symlink():
            continue
        try:
            for p in d.rglob("*.jsonl"):
                if is_safe_regular_file(p, root=d):
                    files.append(p)
        except OSError:
            continue
    return sorted(files)


def load_codex_titles(root: Path | None = None) -> dict[str, str]:
    """Load thread_id -> thread_name from ~/.codex/session_index.jsonl & state_5.sqlite (zero source side effects)."""
    base = root or default_codex_home()
    out: dict[str, str] = {}
    idx_path = base / "session_index.jsonl"
    if is_safe_regular_file(idx_path, root=base):
        try:
            with idx_path.open("r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    sid = obj.get("id")
                    tname = obj.get("thread_name")
                    if isinstance(sid, str) and isinstance(tname, str) and tname.strip():
                        out[sid] = tname.strip()
        except OSError:
            pass

    state_db = base / "state_5.sqlite"
    if is_safe_regular_file(state_db, root=base):
        try:
            with open_third_party_sqlite_ro(state_db, root=base) as con:
                if con is not None:
                    for tid, title, nickname, apath in con.execute(
                        "SELECT id, title, agent_nickname, agent_path FROM threads"
                    ):
                        if not tid:
                            continue
                        if tid not in out:
                            if nickname and apath:
                                out[str(tid)] = f"{nickname} · {apath}"
                            elif title and str(title).strip():
                                out[str(tid)] = str(title).strip()
        except Exception:
            pass
    return out


def load_codex_parent_edges(root: Path | None = None) -> dict[str, str]:
    """Load child_thread_id -> parent_thread_id from ~/.codex/state_5.sqlite (zero source side effects)."""
    base = root or default_codex_home()
    state_db = base / "state_5.sqlite"
    if not is_safe_regular_file(state_db, root=base):
        return {}
    out: dict[str, str] = {}
    try:
        with open_third_party_sqlite_ro(state_db, root=base) as con:
            if con is None:
                return out
            for parent_id, child_id in con.execute(
                "SELECT parent_thread_id, child_thread_id FROM thread_spawn_edges"
            ):
                if parent_id and child_id and parent_id != child_id:
                    out[str(child_id)] = str(parent_id)
    except Exception:
        return out
    return out


def load_codex_historical_daily_tokens(
    existing_session_ids: set[str],
    root: Path | None = None,
    discovered_paths: set[str] | None = None,
) -> dict[tuple[int, int, int], int]:
    """Read pruned historical Codex threads from state_5.sqlite (zero source side effects) for 52w heatmap.

    Only includes threads whose rollout JSONL files were pruned/rotated by Codex
    (i.e. NOT present in `existing_session_ids` or `discovered_paths`), with fork-safe
    deduplication and exact remainder distribution so zero tokens are lost.
    """
    base = root or default_codex_home()
    state_db = base / "state_5.sqlite"
    if not is_safe_regular_file(state_db, root=base):
        return {}

    daily_toks: dict[tuple[int, int, int], int] = defaultdict(int)
    known_paths = discovered_paths if discovered_paths is not None else {str(p) for p in discover_codex_files(base)}
    known_resolved: set[str] = set()
    for kp in known_paths:
        known_resolved.add(kp)
        try:
            known_resolved.add(str(Path(kp).resolve()))
        except OSError:
            pass

    try:
        with open_third_party_sqlite_ro(state_db, root=base) as con:
            if con is None:
                return daily_toks
            parent_map: dict[str, str] = {}
            try:
                for pid, cid in con.execute("SELECT parent_thread_id, child_thread_id FROM thread_spawn_edges"):
                    if pid and cid:
                        parent_map[str(cid)] = str(pid)
            except sqlite3.OperationalError:
                pass

            rows = con.execute(
                "SELECT id, rollout_path, created_at, updated_at, tokens_used, thread_source "
                "FROM threads WHERE tokens_used > 0"
            ).fetchall()

            tok_by_id: dict[str, int] = {str(r[0]): safe_int(r[4]) for r in rows}
            existing_lower = {s.lower() for s in existing_session_ids}

            for tid, rpath, created_at, updated_at, tokens_used, tsrc in rows:
                sid = str(tid)
                if sid in existing_session_ids or sid.lower() in existing_lower:
                    continue
                # Never probe arbitrary DB strings on disk/UNC — check strictly against discovered_paths!
                if rpath and str(rpath) in known_resolved:
                    continue

                tok = safe_int(tokens_used)
                if tok <= 0:
                    continue
                c_ts = parse_ts(created_at)
                u_ts = parse_ts(updated_at) or c_ts
                if c_ts <= 0:
                    continue
                span_s = max(60.0, u_ts - c_ts)

                is_sub = str(tsrc or "").lower() in ("subagent", "guardian_review")
                if is_sub:
                    pid = parent_map.get(sid)
                    p_tok = tok_by_id.get(pid, 0) if pid else 0
                    if p_tok >= 50_000_000 and tok >= p_tok * 0.45:
                        tok = min(tok, int(max(300_000, min(4_000_000, span_s * 6_000))))

                # Attribute historical tokens cleanly across DST-aware local calendar days (zero remainder loss)
                d_start = datetime.fromtimestamp(c_ts).astimezone().date()
                d_end = datetime.fromtimestamp(u_ts).astimezone().date()
                n_days = (d_end - d_start).days + 1
                if n_days <= 1 or n_days > 14:
                    daily_toks[(d_start.year, d_start.month, d_start.day)] += tok
                else:
                    per_day, rem = divmod(tok, n_days)
                    for i in range(n_days):
                        d = d_start + timedelta(days=i)
                        daily_toks[(d.year, d.month, d.day)] += per_day + (1 if i < rem else 0)
    except Exception:
        return daily_toks
    return daily_toks


def _extract_codex_cmd(payload: dict[str, Any]) -> str:
    name = str(payload.get("name") or "")
    if name:
        return name
    ptype = str(payload.get("type") or "")
    if "tool" in ptype or "function" in ptype:
        return "exec"
    return "step"


def parse_codex_file(
    file_path: Path,
    titles_map: dict[str, str] | None = None,
    t3_sessions: dict[str, str] | None = None,
    parent_edges: dict[str, str] | None = None,
) -> ParsedFileResult:
    """Fast streaming parser for one Codex rollout JSONL file.

    Token accounting invariant for Codex:
      - `usage.input_tokens` ALREADY INCLUDES `cached_input_tokens` and `cache_write_input_tokens`.
      - `usage.output_tokens` ALREADY INCLUDES `reasoning_output_tokens`.
      - Deduplicates by `payload.response_id` on `token_usage_record`; falls back
        to strictly increasing `total_token_usage.total_tokens` on `event_msg:token_count`.
      - Preserves each thread's OWN `payload["id"]` as `session_id` and records
        `parent_session_id` for subagent & `guardian_review` (`codex-auto-review`) child threads!
    """
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(
            platform="Codex",
            file_path=str(file_path),
            mtime_ns=0,
            size_bytes=0,
            io_error=True,
        )
    import re as _re

    _m_uuid = _re.search(
        r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$",
        file_path.stem,
    )
    session_id = _m_uuid.group(1).lower() if _m_uuid else file_path.stem
    parent_session_id = ""
    seen_first_meta = False
    thread_source = "user"
    agent_nickname = ""
    agent_path = ""
    cwd = ""
    originator = "Codex"
    cur_model = "gpt-6.2-astra"
    cur_effort = ""

    tur_calls: list[CallEvent] = []
    tc_calls: list[CallEvent] = []
    seen_response_ids: set[str] = set()
    prev_tc_total = 0

    latest_rate_limits: dict[str, Any] | None = None
    latest_rl_ts = 0.0
    error_count = 0
    checkpoint_count = 0

    last_event_ts = 0.0
    last_call_ts = 0.0
    tc_last_call_ts = 0.0
    pending_first_stream_ts = 0.0
    tool_starts: dict[str, float] = {}
    tool_stack: list[float] = []
    seen_tool_ids: set[str] = set()
    pending_tool_sec = 0.0
    pending_cmd = "exec"
    pending_retry = False
    pending_compaction = False
    tc_pending_cmd = "exec"
    tc_pending_retry = False
    tc_pending_compaction = False
    turn_idx = 0

    t3_map = t3_sessions or {}

    try:
        for raw_line, tail_bytes, is_oversized in iter_jsonl_bounded(file_path, max_line_bytes=_LARGE_LINE_BYTES):
            head = raw_line[:1024]
            # Fast-path 1: top-level `"type":"compacted"` lines can exceed 100 MB
            # (embedded `replacement_history`); detect from header bytes with ZERO json.loads!
            if _B_COMPACTED_RE.search(head[:256]):
                if not pending_compaction:
                    checkpoint_count += 1
                pending_compaction = True
                tc_pending_compaction = True
                continue

            # Fast-path 2: oversized lines (>256 KB) never allocate full megabytes in RAM!
            if is_oversized:
                if b'"response_item"' in head[:256]:
                    pm = _B_PTYPE_RE.search(head)
                    pt_b = pm.group(1) if pm else b""
                    if pt_b == b"compaction":
                        if not pending_compaction:
                            checkpoint_count += 1
                        pending_compaction = True
                        tc_pending_compaction = True
                    elif pt_b in (b"custom_tool_call", b"function_call", b"custom_tool_call_output", b"function_call_output"):
                        ts_m = _B_TS_RE.search(head[:256])
                        ts_val = parse_ts(ts_m.group(1).decode("utf-8", "ignore")) if ts_m else 0.0
                        cid_m = _B_CALL_ID_RE.search(head) or _B_CALL_ID_RE.search(tail_bytes)
                        tc_id = cid_m.group(1).decode("utf-8", "ignore") if cid_m else ""
                        if pt_b in (b"custom_tool_call", b"function_call"):
                            nm_m = _B_NAME_RE.search(head)
                            cmd_name = nm_m.group(1).decode("utf-8", "ignore") if nm_m else "exec"
                            pending_cmd = cmd_name
                            tc_pending_cmd = cmd_name
                            if ts_val > 0:
                                if tc_id:
                                    tool_starts[tc_id] = ts_val
                                else:
                                    tool_stack.append(ts_val)
                        else:
                            if ts_val > 0:
                                start_ts = tool_starts.pop(tc_id, 0.0) if tc_id else 0.0
                                if start_ts <= 0 and tool_stack:
                                    start_ts = tool_stack.pop()
                                if start_ts > 0 and ts_val >= start_ts:
                                    pending_tool_sec += min(120.0, ts_val - start_ts)
                                if tc_id:
                                    seen_tool_ids.add(tc_id)
                                last_event_ts = ts_val
                                pending_first_stream_ts = 0.0
                continue

            if not any(n in raw_line for n in _NEEDLES):
                continue
            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            etype = obj.get("type")
            payload = obj.get("payload")
            if not isinstance(payload, dict):
                continue
            ts = parse_ts(obj.get("timestamp"))

            if etype == "session_meta":
                if seen_first_meta:
                    continue
                seen_first_meta = True
                # `payload["id"]` is THIS thread's UUID; `payload["session_id"]`
                # points to the root parent thread for subagents & guardian_review threads.
                own_id = payload.get("id") or payload.get("session_id")
                root_sid = payload.get("session_id")
                if not _m_uuid and isinstance(own_id, str) and own_id:
                    session_id = own_id
                elif isinstance(own_id, str) and own_id and own_id.lower() == session_id:
                    session_id = own_id
                if isinstance(payload.get("thread_source"), str) and payload["thread_source"]:
                    thread_source = payload["thread_source"]
                src = payload.get("source")
                if isinstance(src, dict):
                    sub = src.get("subagent")
                    if isinstance(sub, dict):
                        ts_obj = sub.get("thread_spawn")
                        if isinstance(ts_obj, dict):
                            ptid = ts_obj.get("parent_thread_id")
                            if isinstance(ptid, str) and ptid and ptid != session_id:
                                parent_session_id = ptid
                            if isinstance(ts_obj.get("agent_nickname"), str):
                                agent_nickname = ts_obj["agent_nickname"]
                            if isinstance(ts_obj.get("agent_path"), str):
                                agent_path = ts_obj["agent_path"]
                if not parent_session_id and isinstance(root_sid, str) and root_sid and root_sid != session_id:
                    parent_session_id = root_sid
                if isinstance(payload.get("cwd"), str):
                    cwd = payload["cwd"]
                if isinstance(payload.get("originator"), str) and payload["originator"]:
                    originator = payload["originator"]
                if ts > 0:
                    last_event_ts = ts
                continue

            if etype == "turn_context":
                m = payload.get("model")
                if isinstance(m, str) and m.strip():
                    cur_model = m.strip()
                eff = payload.get("effort")
                if isinstance(eff, str) and eff.strip():
                    cur_effort = eff.strip()
                if ts > 0:
                    last_event_ts = ts
                continue

            if etype == "compacted":
                if not pending_compaction:
                    checkpoint_count += 1
                pending_compaction = True
                tc_pending_compaction = True
                continue

            if etype == "response_item":
                pt = payload.get("type")
                if pt == "compaction":
                    if not pending_compaction:
                        checkpoint_count += 1
                    pending_compaction = True
                    tc_pending_compaction = True
                    continue
                if pt in ("custom_tool_call", "function_call"):
                    cmd_name = _extract_codex_cmd(payload)
                    pending_cmd = cmd_name
                    tc_pending_cmd = cmd_name
                    if ts > 0:
                        tc_id = str(payload.get("call_id") or "")
                        if tc_id:
                            tool_starts[tc_id] = ts
                        else:
                            tool_stack.append(ts)
                elif pt in ("custom_tool_call_output", "function_call_output"):
                    if ts > 0:
                        tc_id = str(payload.get("call_id") or "")
                        start_ts = tool_starts.pop(tc_id, 0.0) if tc_id else 0.0
                        if start_ts <= 0 and tool_stack:
                            start_ts = tool_stack.pop()
                        if start_ts > 0 and ts >= start_ts:
                            pending_tool_sec += min(120.0, ts - start_ts)
                        if tc_id:
                            seen_tool_ids.add(tc_id)
                        last_event_ts = ts
                        pending_first_stream_ts = 0.0
                continue

            if etype == "event_msg":
                pt = payload.get("type")
                if pt == "task_started":
                    if ts > 0:
                        last_event_ts = ts
                    pending_first_stream_ts = 0.0
                    continue
                if pt == "item_completed":
                    item = payload.get("item") if isinstance(payload.get("item"), dict) else {}
                    itype = str(item.get("type") or "")
                    s_ts = parse_ts(payload.get("started_at_ms") or item.get("started_at_ms"))
                    e_ts = parse_ts(payload.get("completed_at_ms") or item.get("completed_at_ms"))
                    if itype == "UserMessage":
                        u_ts = e_ts or ts
                        if u_ts > 0:
                            last_event_ts = u_ts
                        pending_first_stream_ts = 0.0
                    elif itype in ("Reasoning", "AgentMessage"):
                        if s_ts > 0 and (pending_first_stream_ts == 0.0 or s_ts < pending_first_stream_ts):
                            pending_first_stream_ts = s_ts
                    elif itype in ("McpToolCall", "CommandExecution", "FileChange", "WebSearch"):
                        it_id = str(item.get("id") or "")
                        if s_ts > 0 and e_ts >= s_ts and (not it_id or it_id not in seen_tool_ids):
                            pending_tool_sec += min(120.0, e_ts - s_ts)
                            if it_id:
                                seen_tool_ids.add(it_id)
                        t_end = e_ts or ts
                        if t_end > last_event_ts:
                            last_event_ts = t_end
                        pending_first_stream_ts = 0.0
                    continue
                if pt == "turn_aborted":
                    error_count += 1
                    pending_retry = True
                    tc_pending_retry = True
                    if ts > 0:
                        last_event_ts = ts
                    pending_first_stream_ts = 0.0
                    continue
                if pt == "context_compacted":
                    if not pending_compaction:
                        checkpoint_count += 1
                    pending_compaction = True
                    tc_pending_compaction = True
                    continue
                if pt == "token_count":
                    rl = payload.get("rate_limits")
                    if isinstance(rl, dict) and (rl.get("primary") or rl.get("secondary")):
                        rl_ts = ts if ts > 0 else st.st_mtime
                        if rl_ts >= latest_rl_ts:
                            latest_rl_ts = rl_ts
                            latest_rate_limits = rl

                    info = payload.get("info")
                    if isinstance(info, dict):
                        tot_u = info.get("total_token_usage") or {}
                        last_u = info.get("last_token_usage") or {}
                        tot_val = safe_int(tot_u.get("total_tokens"))
                        if tot_val > prev_tc_total and isinstance(last_u, dict):
                            prev_tc_total = tot_val
                            in_tok = safe_int(last_u.get("input_tokens"))
                            c_read = min(in_tok, safe_int(last_u.get("cached_input_tokens")))
                            c_write = min(max(0, in_tok - c_read), safe_int(last_u.get("cache_write_input_tokens")))
                            out_tok = safe_int(last_u.get("output_tokens"))
                            reas_tok = min(out_tok, safe_int(last_u.get("reasoning_output_tokens")))
                            uncached = max(0, in_tok - c_read - c_write)
                            if in_tok > 0 or out_tok > 0:
                                tc_ts = ts if ts > 0 else st.st_mtime
                                tc_gap = 0.0
                                if tc_last_call_ts > 0 and tc_ts > tc_last_call_ts:
                                    tc_gap = max(0.0, min(604800.0, tc_ts - tc_last_call_ts))
                                mdisp, msub = format_model_label(cur_model, "Codex", cur_effort)
                                tc_calls.append(
                                    CallEvent(
                                        platform="Codex",
                                        session_id=session_id,
                                        call_id=f"{session_id}:tc:{tot_val}:{len(tc_calls) + 1}",
                                        ts=tc_ts,
                                        model_raw=cur_model,
                                        model_display=mdisp,
                                        model_sub=msub,
                                        client="native",
                                        uncached_input=uncached,
                                        cache_read_tokens=c_read,
                                        cache_write_tokens=c_write,
                                        output_tokens=out_tok,
                                        reasoning_tokens=reas_tok,
                                        duration_sec=None,
                                        gap_sec=round(tc_gap, 1),
                                        cmd=tc_pending_cmd,
                                        is_retry=tc_pending_retry,
                                        is_compaction=tc_pending_compaction,
                                        turn_index=len(tc_calls) + 1,
                                    )
                                )
                                tc_last_call_ts = tc_ts
                                tc_pending_cmd = "exec"
                                tc_pending_retry = False
                                tc_pending_compaction = False
                continue

            if etype == "token_usage_record":
                resp_id = str(payload.get("response_id") or "")
                if resp_id and resp_id in seen_response_ids:
                    continue
                if resp_id:
                    seen_response_ids.add(resp_id)
                usage = payload.get("usage")
                if not isinstance(usage, dict):
                    continue
                in_tok = safe_int(usage.get("input_tokens"))
                c_read = min(in_tok, safe_int(usage.get("cached_input_tokens")))
                c_write = min(max(0, in_tok - c_read), safe_int(usage.get("cache_write_input_tokens")))
                out_tok = safe_int(usage.get("output_tokens"))
                reas_tok = min(out_tok, safe_int(usage.get("reasoning_output_tokens")))
                if in_tok == 0 and out_tok == 0:
                    continue
                uncached = max(0, in_tok - c_read - c_write)
                turn_idx += 1

                call_ts = ts if ts > 0 else st.st_mtime
                dur_sec: float | None = None
                ttft_sec: float | None = None
                has_native_timing = False
                if last_event_ts > 0 and call_ts > last_event_ts:
                    delta = call_ts - last_event_ts
                    if 0.35 <= delta <= 300.0 and (out_tok / delta) <= 800.0:
                        dur_sec = round(delta, 3)
                        if pending_first_stream_ts > last_event_ts:
                            cand_ttft = pending_first_stream_ts - last_event_ts
                            cand_dec = delta - cand_ttft
                            if 0.05 <= cand_ttft <= 120.0 and cand_dec >= 0.15 and (out_tok / cand_dec) <= 1000.0:
                                ttft_sec = round(cand_ttft, 3)
                                has_native_timing = True
                pending_first_stream_ts = 0.0

                gap_sec = 0.0
                if last_call_ts > 0 and call_ts > last_call_ts:
                    raw_gap = call_ts - last_call_ts - (dur_sec or 0.0)
                    gap_sec = max(0.0, min(604800.0, raw_gap))

                # Native compaction events ONLY — never infer compaction from gap < 300s!
                is_compaction = pending_compaction
                pending_compaction = False

                mdisp, msub = format_model_label(cur_model, "Codex", cur_effort)
                tur_calls.append(
                    CallEvent(
                        platform="Codex",
                        session_id=session_id,
                        call_id=f"{session_id}:{resp_id}" if resp_id else f"{session_id}:tur:{turn_idx}",
                        ts=call_ts,
                        model_raw=cur_model,
                        model_display=mdisp,
                        model_sub=msub,
                        client="native",
                        uncached_input=uncached,
                        cache_read_tokens=c_read,
                        cache_write_tokens=c_write,
                        output_tokens=out_tok,
                        reasoning_tokens=reas_tok,
                        duration_sec=dur_sec,
                        ttft_sec=ttft_sec,
                        tool_sec=round(pending_tool_sec, 2),
                        gap_sec=round(gap_sec, 1),
                        cmd=pending_cmd,
                        is_error=False,
                        is_retry=pending_retry,
                        is_compaction=is_compaction,
                        has_native_timing=has_native_timing,
                        turn_index=turn_idx,
                    )
                )
                pending_tool_sec = 0.0
                pending_cmd = "exec"
                pending_retry = False
                last_call_ts = call_ts
                last_event_ts = call_ts
    except OSError:
        return ParsedFileResult(
            platform="Codex",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    if tur_calls and tc_calls:
        first_tur_ts = tur_calls[0].ts
        pre_tc = [c for c in tc_calls if c.ts < first_tur_ts - 5.0]
        calls = pre_tc + tur_calls
        if pre_tc:
            for i, c in enumerate(calls, start=1):
                c.turn_index = i
    else:
        calls = tur_calls if tur_calls else tc_calls
    if not parent_session_id and parent_edges:
        pe = parent_edges.get(session_id, "")
        if pe and pe != session_id:
            parent_session_id = pe

    client = "t3" if (session_id.lower() in t3_map or "t3" in originator.lower()) else "native"
    for c in calls:
        c.session_id = session_id
        c.client = client
    if calls and calls[-1].cmd == "exec" and not calls[-1].is_retry:
        calls[-1].cmd = "final"

    role_label = ""
    if thread_source == "guardian_review" or cur_model.lower() == "codex-auto-review":
        role_label = "安全审查"
        raw_title = "Codex 安全审查 (Auto-Review)"
    elif parent_session_id or thread_source == "subagent":
        role_label = "子代理"
        sub_lbl = f"{agent_nickname} · {agent_path}" if (agent_nickname and agent_path) else (agent_nickname or agent_path)
        raw_title = sub_lbl or (titles_map or {}).get(session_id) or (Path(cwd).name if cwd else "")
    else:
        raw_title = (
            (titles_map or {}).get(session_id)
            or t3_map.get(session_id.lower())
            or (Path(cwd).name if cwd else "")
        )

    title = clean_title(raw_title, fallback=f"Codex 会话 {session_id[:8]}")
    updated_ts = calls[-1].ts if calls else st.st_mtime
    extra_tag = role_label or ("Bridge" if "bridge" in originator.lower() else "")

    session = SessionMeta(
        platform="Codex",
        session_id=session_id,
        title=title,
        client=client,
        source_path=str(file_path),
        cwd=cwd,
        originator=originator,
        updated_ts=updated_ts,
        extra_tag=extra_tag,
        parent_session_id=parent_session_id,
        role_label=role_label,
    )
    return ParsedFileResult(
        platform="Codex",
        file_path=str(file_path),
        mtime_ns=st.st_mtime_ns,
        size_bytes=st.st_size,
        session=session,
        calls=calls,
        rate_limit_json=json.dumps(latest_rate_limits) if latest_rate_limits else None,
        rate_limit_ts=latest_rl_ts,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )


def build_codex_quota_column(
    rate_limits: dict[str, Any] | None,
    synced_ts: float,
    now_ts: float | None = None,
) -> QuotaColumn | None:
    """Convert Codex local JSONL `rate_limits` into a Plan B QuotaColumn (ZERO network!)."""
    if not isinstance(rate_limits, dict):
        return None
    primary = rate_limits.get("primary")
    secondary = rate_limits.get("secondary")
    if not isinstance(primary, dict) and not isinstance(secondary, dict):
        return None

    w7_data: dict[str, Any] | None = None
    w5_data: dict[str, Any] | None = None
    for slot in (primary, secondary):
        if not isinstance(slot, dict):
            continue
        win_min = safe_int(slot.get("window_minutes"))
        if win_min >= 1440:
            w7_data = slot
        elif win_min > 0:
            w5_data = slot
        elif w7_data is None:
            w7_data = slot

    def _to_win(d: dict[str, Any] | None) -> QuotaWindow | None:
        if not isinstance(d, dict):
            return None
        used_raw = d.get("used_percent")
        if used_raw is None or isinstance(used_raw, bool):
            return None
        try:
            used = float(used_raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(used):
            return None
        rem = max(0, min(100, int(round(100.0 - used))))
        rts = parse_ts(d.get("resets_at"))
        return QuotaWindow(
            rem=rem,
            est=rem,
            reset=format_reset_countdown(rts, rem, now_ts=now_ts),
            reset_ts=rts or None,
        )

    w7_win = _to_win(w7_data)
    w5_win = _to_win(w5_data)
    if w7_win is None and w5_win is None:
        return None

    plan_raw = str(rate_limits.get("plan_type") or "Codex").strip()
    plan_map = {"prolite": "ProLite", "pro": "Pro", "plus": "Plus", "team": "Team"}
    plan = plan_map.get(plan_raw.lower(), plan_raw.capitalize() if plan_raw else "Codex")

    return QuotaColumn(
        id="codex-main",
        platform="Codex",
        label="Codex",
        plan=plan,
        source="实时直读：本地 ~/.codex/sessions JSONL 原生 rate_limits（零网络请求）",
        w7d=w7_win,
        w5h=w5_win,
        can_sync=False,
        live_local=True,
        synced_ts=synced_ts,
    )
