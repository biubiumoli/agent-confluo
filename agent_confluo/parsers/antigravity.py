"""Strictly read-only parser for Antigravity local telemetry & official CLI quota.

Reads ONLY:
  - ~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl
  - ~/.gemini/antigravity/conversation_summaries.db (?mode=ro)
  - Official `agy usage --json` ONLY when explicitly requested or past cooldown
    (ZERO background timers, ZERO credential/auth/keychain file access).
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import time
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


def default_agy_root() -> Path:
    env_dir = os.environ.get("ANTIGRAVITY_HOME")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".gemini" / "antigravity"


def discover_agy_files(root: Path | None = None) -> list[Path]:
    base = (root or default_agy_root()) / "brain"
    if not base.is_dir() or base.is_symlink():
        return []
    files: list[Path] = []
    try:
        for entry in base.iterdir():
            if entry.is_symlink() or not entry.is_dir():
                continue
            cand = entry / ".system_generated" / "logs" / "transcript.jsonl"
            if is_safe_regular_file(cand, root=base):
                files.append(cand)
    except OSError:
        return []
    return sorted(files)


def load_agy_titles(root: Path | None = None) -> dict[str, dict[str, str]]:
    """Read conversation titles & parent links from conversation_summaries.db (zero source side effects)."""
    agy_root = root or default_agy_root()
    db_path = agy_root / "conversation_summaries.db"
    if not is_safe_regular_file(db_path, root=agy_root):
        return {}
    out: dict[str, dict[str, str]] = {}
    try:
        with open_third_party_sqlite_ro(db_path, root=agy_root) as con:
            if con is None:
                return out
            rows = con.execute(
                "SELECT conversation_id, title, preview, parent_conversation_id, workspace_uris, agent_name "
                "FROM conversation_summaries"
            ).fetchall()
            for cid, title, preview, parent_id, ws, agent_name in rows:
                if not cid:
                    continue
                out[str(cid)] = {
                    "title": str(title or "").strip(),
                    "preview": str(preview or "").strip(),
                    "parent_id": str(parent_id or "").strip(),
                    "workspace": str(ws or "").strip(),
                    "agent_name": str(agent_name or "").strip(),
                }
            # Merge conversation_parents table if present
            try:
                for cid, pid in con.execute("SELECT conversation_id, parent_id FROM conversation_parents"):
                    if cid and pid:
                        entry = out.setdefault(
                            str(cid),
                            {"title": "", "preview": "", "parent_id": "", "workspace": "", "agent_name": ""},
                        )
                        if not entry["parent_id"]:
                            entry["parent_id"] = str(pid).strip()
            except sqlite3.OperationalError:
                pass
    except Exception:
        return out
    return out


def parse_agy_file(
    file_path: Path,
    titles_map: dict[str, dict[str, str]] | None = None,
    t3_sessions: dict[str, str] | None = None,
) -> ParsedFileResult:
    """Parse one Antigravity transcript.jsonl into normalized CallEvents.

    Token accounting invariant for Antigravity:
      - `input_tokens` is UNCACHED input ONLY.
      - `cache_read_tokens` is cached input.
      - `total_input = input_tokens + cache_read_tokens`.
      - `output_tokens` is output (incl. thinking).
    """
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(platform="Antigravity", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)
    # brain/<conversation_id>/.system_generated/logs/transcript.jsonl
    try:
        session_id = file_path.parents[2].name
    except IndexError:
        session_id = file_path.stem

    t3_map = t3_sessions or {}
    client = "t3" if session_id.lower() in t3_map else "native"

    meta_info = (titles_map or {}).get(session_id, {})
    title = meta_info.get("title") or t3_map.get(session_id.lower()) or ""
    first_user_text = ""

    import re as _re
    _completed_re = _re.compile(r"Completed At:\s*([0-9T:\-\.\+Z]+)")
    _b_type_re = _re.compile(rb'"type"\s*:\s*"([^"]+)"')
    _b_ts_re = _re.compile(rb'"created_at"\s*:\s*"([^"]+)"')
    _b_completed_re = _re.compile(rb"Completed At:\s*([0-9T:\-\.\+Z]+)")
    _LARGE_LINE = 262_144

    calls: list[CallEvent] = []
    error_count = 0
    checkpoint_count = 0
    prev_planner_end_ts = 0.0
    pending_error = False
    pending_compaction = False
    turn_idx = 0
    # O(1) streaming state for up to 11 consecutive GENERIC steps following a PLANNER_RESPONSE
    pending_gen: dict[str, Any] | None = None

    def _finalize_pending_gen() -> None:
        nonlocal pending_gen, prev_planner_end_ts
        if pending_gen is None:
            return
        c: CallEvent = pending_gen["call"]
        if pending_gen["gen_start_ts"] > 0 and pending_gen["max_comp_ts"] > pending_gen["gen_start_ts"]:
            c.tool_sec = min(120.0, round(pending_gen["max_comp_ts"] - pending_gen["gen_start_ts"], 2))
        if pending_gen["ts"] > 0:
            prev_planner_end_ts = pending_gen["ts"] + (c.duration_sec if c.duration_sec is not None else 0.0)
        pending_gen = None

    try:
        for raw_line, _tail_bytes, is_oversized in iter_jsonl_bounded(file_path, max_line_bytes=_LARGE_LINE):
            if not raw_line.strip():
                continue

            # Fast-path for oversized (>256 KB) lines — never buffers giant base64/tool outputs in RAM!
            if is_oversized:
                head = raw_line[:1024]
                tm = _b_type_re.search(head)
                stype_b = tm.group(1) if tm else b""
                if stype_b == b"GENERIC":
                    if pending_gen is not None and pending_gen["gen_count"] < 11:
                        pending_gen["gen_count"] += 1
                        if pending_gen["gen_count"] == 1:
                            tsm = _b_ts_re.search(head)
                            nts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                            if nts > pending_gen["ts"]:
                                delta = nts - pending_gen["ts"]
                                pending_gen["gen_start_ts"] = nts
                                pending_gen["max_comp_ts"] = nts
                                if 1.0 <= delta <= 180.0:
                                    out_t = pending_gen["out_tok"]
                                    if not (delta < 2.0 and out_t > 600) and (out_t / delta) <= 450.0:
                                        pending_gen["call"].duration_sec = delta
                        for m_ts in _b_completed_re.findall(head):
                            cts = parse_ts(m_ts.decode("utf-8", "ignore"))
                            if cts > pending_gen["max_comp_ts"]:
                                pending_gen["max_comp_ts"] = cts
                    continue
                _finalize_pending_gen()
                if stype_b == b"ERROR_MESSAGE":
                    error_count += 1
                    pending_error = True
                elif stype_b == b"CHECKPOINT":
                    checkpoint_count += 1
                    pending_compaction = True
                continue

            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            stype = obj.get("type")
            if stype == "GENERIC":
                if pending_gen is not None and pending_gen["gen_count"] < 11:
                    pending_gen["gen_count"] += 1
                    if pending_gen["gen_count"] == 1:
                        nts = parse_ts(obj.get("created_at"))
                        if nts > pending_gen["ts"]:
                            delta = nts - pending_gen["ts"]
                            pending_gen["gen_start_ts"] = nts
                            pending_gen["max_comp_ts"] = nts
                            if 1.0 <= delta <= 180.0:
                                out_t = pending_gen["out_tok"]
                                if not (delta < 2.0 and out_t > 600) and (out_t / delta) <= 450.0:
                                    pending_gen["call"].duration_sec = delta
                    gcontent = str(obj.get("content") or "")[:256]
                    for m_ts in _completed_re.findall(gcontent):
                        cts = parse_ts(m_ts)
                        if cts > pending_gen["max_comp_ts"]:
                            pending_gen["max_comp_ts"] = cts
                continue

            _finalize_pending_gen()

            if stype == "USER_INPUT":
                if not first_user_text:
                    content = obj.get("content")
                    if isinstance(content, str) and content.strip():
                        first_user_text = content.strip()
                continue
            if stype == "ERROR_MESSAGE":
                error_count += 1
                pending_error = True
                continue
            if stype == "CHECKPOINT":
                checkpoint_count += 1
                pending_compaction = True
                continue
            if stype != "PLANNER_RESPONSE":
                continue

            ts = parse_ts(obj.get("created_at"))
            uncached_in = max(0, safe_int(obj.get("input_tokens")))
            cache_read = max(0, safe_int(obj.get("cache_read_tokens")))
            cache_write = max(0, safe_int(obj.get("cache_write_tokens")))
            out_tok = max(0, safe_int(obj.get("output_tokens")))
            if uncached_in == 0 and cache_read == 0 and cache_write == 0 and out_tok == 0:
                if obj.get("error"):
                    pending_error = True
                    error_count += 1
                continue

            turn_idx += 1
            model_raw = str(obj.get("model") or "gemini-4-neon-xhigh")
            model_disp, model_sub = format_model_label(model_raw, platform="Antigravity")

            if obj.get("thinking_tokens") is not None:
                reas_tok = min(out_tok, max(0, safe_int(obj.get("thinking_tokens"))))
            else:
                thinking_txt = obj.get("thinking")
                if isinstance(thinking_txt, str) and thinking_txt:
                    est = int(len(thinking_txt) / 3.6)
                    reas_tok = min(est, int(out_tok * 0.78))
                else:
                    reas_tok = 0

            tool_calls = obj.get("tool_calls")
            cmd = "final"
            if isinstance(tool_calls, list) and tool_calls:
                names = [
                    str(tc.get("name"))[:64]
                    for tc in tool_calls
                    if isinstance(tc, dict) and tc.get("name")
                ]
                if names:
                    cmd = names[0]

            explicit_dur = obj.get("duration_seconds")
            has_native_timing = False
            dur_sec: float | None = None
            if isinstance(explicit_dur, (int, float)) and not isinstance(explicit_dur, bool) and explicit_dur > 0:
                dur_sec = float(explicit_dur)
                has_native_timing = True

            gap_sec = 0.0
            if turn_idx > 1 and prev_planner_end_ts > 0 and ts > prev_planner_end_ts:
                gap_sec = min(604800.0, ts - prev_planner_end_ts)

            is_compaction = pending_compaction
            pending_compaction = False

            is_err = bool(obj.get("error"))
            is_retry = pending_error or is_err
            pending_error = False

            raw_step_idx = obj.get("step_index")
            step_key = raw_step_idx if raw_step_idx is not None else turn_idx
            call_id = f"{session_id}:{step_key}:{turn_idx}"
            ev = CallEvent(
                platform="Antigravity",
                session_id=session_id,
                call_id=call_id,
                ts=ts if ts > 0 else st.st_mtime,
                model_raw=model_raw,
                model_display=model_disp,
                model_sub=model_sub,
                client=client,
                uncached_input=uncached_in,
                cache_read_tokens=cache_read,
                cache_write_tokens=cache_write,
                output_tokens=out_tok,
                reasoning_tokens=reas_tok,
                duration_sec=dur_sec,
                ttft_sec=None,
                tool_sec=0.0,
                gap_sec=round(gap_sec, 1),
                cmd=cmd,
                is_error=is_err,
                is_retry=is_retry,
                is_compaction=is_compaction,
                has_native_timing=has_native_timing,
                turn_index=turn_idx,
            )
            calls.append(ev)
            if has_native_timing:
                if ts > 0:
                    prev_planner_end_ts = ts + (dur_sec if dur_sec is not None else 0.0)
            else:
                pending_gen = {
                    "call": ev,
                    "ts": ts,
                    "out_tok": out_tok,
                    "gen_start_ts": 0.0,
                    "max_comp_ts": 0.0,
                    "gen_count": 0,
                }
        _finalize_pending_gen()
    except OSError:
        return ParsedFileResult(
            platform="Antigravity",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    final_title = clean_title(
        title or meta_info.get("preview") or first_user_text,
        fallback=f"AGY 会话 {session_id[:8]}",
    )
    updated_ts = calls[-1].ts if calls else st.st_mtime
    parent_id = meta_info.get("parent_id", "")
    role_label = (meta_info.get("agent_name") or "子代理") if parent_id else ""
    extra_tag = role_label if parent_id else ""
    session = SessionMeta(
        platform="Antigravity",
        session_id=session_id,
        title=final_title,
        client=client,
        source_path=str(file_path),
        cwd=meta_info.get("workspace", ""),
        originator="Antigravity",
        updated_ts=updated_ts,
        extra_tag=extra_tag,
        parent_session_id=parent_id,
        role_label=role_label,
    )
    return ParsedFileResult(
        platform="Antigravity",
        file_path=str(file_path),
        mtime_ns=st.st_mtime_ns,
        size_bytes=st.st_size,
        session=session,
        calls=calls,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )


def _find_agy_binary() -> str | None:
    found = shutil.which("agy")
    if found:
        return found
    for cand in (
        Path.home() / ".local" / "bin" / "agy",
        Path("/usr/local/bin/agy"),
        Path("/opt/homebrew/bin/agy"),
    ):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return None


_LAST_AGY_FAIL_TS: float = 0.0


def parse_agy_usage_payload(
    payload: dict[str, Any],
    synced_ts: float,
    now_ts: float | None = None,
) -> list[QuotaColumn]:
    """Parse official `agy usage --json` JSON output into Plan B QuotaColumns."""
    if not isinstance(payload, dict):
        return []
    cols: list[QuotaColumn] = []
    cmd_obj = payload.get("command")
    data_obj = cmd_obj.get("data") if isinstance(cmd_obj, dict) else None
    groups = data_obj.get("groups", []) if isinstance(data_obj, dict) else []
    if isinstance(groups, list) and groups:
        for grp in groups:
            if not isinstance(grp, dict):
                continue
            gname = str(grp.get("name") or "")
            low = gname.lower()
            if "claude" in low or "gpt" in low:
                qid = "agy-claude"
                label = "AGY · Claude/GPT 池"
            elif "gemini" in low:
                qid = "agy-gemini"
                label = "AGY · Gemini 池"
            else:
                qid = f"agy-{low.replace(' ', '-')[:16]}"
                label = f"Antigravity · {gname}"

            w7_rem: int | None = None
            w7_ts: float | None = None
            w5_rem: int | None = None
            w5_ts: float | None = None
            for b in grp.get("buckets") or []:
                if not isinstance(b, dict):
                    continue
                bid = str(b.get("id") or "").lower()
                bname = str(b.get("name") or "").lower()
                pct = b.get("remaining_percent")
                if pct is None:
                    pct = b.get("remainingPercent")
                if pct is None:
                    pct = b.get("percent_remaining")
                if pct is None:
                    pct = b.get("percent")
                if pct is None or isinstance(pct, bool):
                    continue
                try:
                    pct_int = max(0, min(100, int(round(float(pct)))))
                except (TypeError, ValueError):
                    continue
                rts = parse_ts(b.get("reset_time") or b.get("resetTime") or b.get("resets_at"))
                if "week" in bid or "week" in bname or "7d" in bid:
                    w7_rem, w7_ts = pct_int, rts
                elif "5h" in bid or "five" in bname or "hour" in bname:
                    w5_rem, w5_ts = pct_int, rts

            # Fallback to TSV `response` string ONLY for windows not already populated from JSON buckets
            resp_txt = str(payload.get("response") or "")
            if resp_txt and (w7_rem is None or w5_rem is None):
                for line in resp_txt.splitlines():
                    parts = [p.strip() for p in line.split("\t")]
                    if len(parts) >= 4 and parts[0].lower() == low:
                        wname = parts[1].lower()
                        pct_str = parts[2].rstrip("%")
                        try:
                            pct_int = max(0, min(100, int(round(float(pct_str)))))
                        except ValueError:
                            continue
                        rts = parse_ts(parts[3])
                        if "week" in wname and w7_rem is None:
                            w7_rem, w7_ts = pct_int, rts
                        elif ("five" in wname or "5h" in wname) and w5_rem is None:
                            w5_rem, w5_ts = pct_int, rts

            if w7_rem is None and w5_rem is None:
                continue
            if w7_rem is None:
                w7_rem, w7_ts = w5_rem, w5_ts
                w5_rem, w5_ts = None, None

            cols.append(
                QuotaColumn(
                    id=qid,
                    platform="Antigravity",
                    label=label,
                    plan="Antigravity",
                    source="官方 CLI agy usage --json（零后台轮询，仅手动/超冷却期同步）",
                    w7d=QuotaWindow(
                        rem=w7_rem,
                        est=w7_rem,
                        reset=format_reset_countdown(w7_ts, w7_rem, now_ts=now_ts),
                        reset_ts=w7_ts,
                    ),
                    w5h=(
                        QuotaWindow(
                            rem=w5_rem,
                            est=w5_rem,
                            reset=format_reset_countdown(w5_ts, w5_rem, now_ts=now_ts),
                            reset_ts=w5_ts,
                        )
                        if w5_rem is not None
                        else None
                    ),
                    can_sync=True,
                    live_local=False,
                    synced_ts=synced_ts,
                )
            )
    elif isinstance(payload.get("response"), str):
        # Pure TSV fallback
        grouped: dict[str, dict[str, tuple[int, float]]] = {}
        for line in payload["response"].splitlines():
            parts = [p.strip() for p in line.split("\t")]
            if len(parts) < 4:
                continue
            gname, wname, pct_s, rts_s = parts[0], parts[1].lower(), parts[2].rstrip("%"), parts[3]
            try:
                pct_int = max(0, min(100, int(round(float(pct_s)))))
            except ValueError:
                continue
            grouped.setdefault(gname, {})["7d" if "week" in wname else "5h"] = (pct_int, parse_ts(rts_s))
        for gname, wins in grouped.items():
            low = gname.lower()
            qid = "agy-claude" if ("claude" in low or "gpt" in low) else "agy-gemini"
            label = "AGY · Claude/GPT 池" if qid == "agy-claude" else "AGY · Gemini 池"
            w7_rem, w7_ts = wins.get("7d", (100, 0.0))
            w5 = wins.get("5h")
            cols.append(
                QuotaColumn(
                    id=qid,
                    platform="Antigravity",
                    label=label,
                    plan="Antigravity",
                    source="官方 CLI agy usage --json（零后台轮询，仅手动/超冷却期同步）",
                    w7d=QuotaWindow(rem=w7_rem, est=w7_rem, reset=format_reset_countdown(w7_ts, w7_rem, now_ts=now_ts), reset_ts=w7_ts),
                    w5h=(
                        QuotaWindow(rem=w5[0], est=w5[0], reset=format_reset_countdown(w5[1], w5[0], now_ts=now_ts), reset_ts=w5[1])
                        if w5
                        else None
                    ),
                    can_sync=True,
                    live_local=False,
                    synced_ts=synced_ts,
                )
            )

    # Alphabetical pool ordering: Claude/GPT first, Gemini second
    cols.sort(key=lambda c: c.label.lower())
    return cols


def load_cached_agy_quota(cache_path: Path, now_ts: float | None = None) -> tuple[list[QuotaColumn], float]:
    """Load cached official AGY quota snapshot without invoking network."""
    if not is_safe_regular_file(cache_path):
        return [], 0.0
    try:
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return [], 0.0
        synced_ts = float(raw.get("synced_ts") or 0.0)
        pools = raw.get("pools")
        if isinstance(pools, list):
            cols: list[QuotaColumn] = []
            for p in pools:
                if not isinstance(p, dict) or not p.get("id"):
                    continue
                def _mk_win(d: Any) -> QuotaWindow | None:
                    if not isinstance(d, dict):
                        return None
                    rem_raw = d.get("rem")
                    rem = max(0, min(100, safe_int(rem_raw))) if rem_raw is not None else None
                    rts = parse_ts(d.get("reset_ts"))
                    reset = format_reset_countdown(rts, rem if rem is not None else 0, now_ts=now_ts) if rem is not None else "未知"
                    return QuotaWindow(rem=rem, est=rem, reset=reset, reset_ts=rts or None)

                w7 = _mk_win(p.get("w7d"))
                w5 = _mk_win(p.get("w5h"))
                if w7 is None and w5 is None:
                    continue
                cols.append(
                    QuotaColumn(
                        id=str(p["id"]),
                        platform="Antigravity",
                        label=str(p.get("label") or p["id"]),
                        plan=str(p.get("plan") or "Antigravity"),
                        source="官方 CLI `agy usage --json`（需安装 agy CLI；零后台轮询）",
                        w7d=w7,
                        w5h=w5,
                        can_sync=True,
                        live_local=False,
                        synced_ts=synced_ts,
                    )
                )
            cols.sort(key=lambda c: c.label.lower())
            return cols, synced_ts
        payload = raw.get("payload")
        if isinstance(payload, dict):
            return parse_agy_usage_payload(payload, synced_ts, now_ts=now_ts), synced_ts
    except Exception:
        return [], 0.0
    return [], 0.0


def sync_agy_quota(
    cache_path: Path,
    force: bool = False,
    min_cooldown_sec: int = 900,
) -> tuple[list[QuotaColumn], float, str]:
    """Invoke official `agy usage --json` respecting strict anti-spam cooldown & atomic cache write."""
    global _LAST_AGY_FAIL_TS
    cached_cols, cached_ts = load_cached_agy_quota(cache_path)
    now = time.time()
    if not force and cached_cols and 0.0 <= (now - cached_ts) < min_cooldown_sec:
        return cached_cols, cached_ts, "cached"

    # Failure backoff: avoid re-running a broken CLI on every page open
    if not force and _LAST_AGY_FAIL_TS > 0.0 and 0.0 <= (now - _LAST_AGY_FAIL_TS) < 60.0:
        return cached_cols, cached_ts, "fail_backoff"

    # Even on explicit click, enforce a 15s burst guard so double-clicks never spam CLI
    if force and cached_cols and 0.0 <= (now - cached_ts) < 15.0:
        return cached_cols, cached_ts, "cooldown_15s"

    agy_bin = _find_agy_binary()
    if not agy_bin:
        _LAST_AGY_FAIL_TS = now
        return cached_cols, cached_ts, "agy_not_found"

    try:
        run_kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "capture_output": True,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "timeout": 15,
            "check": False,
        }
        if os.name == "nt":
            run_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        proc = subprocess.run([agy_bin, "usage", "--json"], **run_kwargs)
        if proc.returncode != 0 or not proc.stdout.strip():
            _LAST_AGY_FAIL_TS = now
            return cached_cols, cached_ts, f"cli_rc_{proc.returncode}"
        payload = json.loads(proc.stdout)
        if not isinstance(payload, dict):
            _LAST_AGY_FAIL_TS = now
            return cached_cols, cached_ts, "invalid_payload"
        cols = parse_agy_usage_payload(payload, now, now_ts=now)
        if cols:
            if cache_path.is_symlink():
                _LAST_AGY_FAIL_TS = now
                return cached_cols, cached_ts, "unsafe_cache_path"
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(cache_path.parent, 0o700)
            except OSError:
                pass
            sanitized = {
                "synced_ts": now,
                "pools": [
                    {
                        "id": c.id,
                        "label": c.label,
                        "plan": c.plan,
                        "w7d": {"rem": c.w7d.rem, "reset_ts": c.w7d.reset_ts} if c.w7d else None,
                        "w5h": {"rem": c.w5h.rem, "reset_ts": c.w5h.reset_ts} if c.w5h else None,
                    }
                    for c in cols
                ],
            }
            tmp_path = cache_path.with_name(f".{cache_path.name}.{os.getpid()}.{time.time_ns()}.tmp")
            fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as tf:
                    json.dump(sanitized, tf, ensure_ascii=False)
            except Exception:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            os.replace(tmp_path, cache_path)
            _LAST_AGY_FAIL_TS = 0.0
            return cols, now, "synced"
        _LAST_AGY_FAIL_TS = now
        return cached_cols, cached_ts, "empty_payload"
    except Exception as exc:
        _LAST_AGY_FAIL_TS = now
        return cached_cols, cached_ts, f"error:{type(exc).__name__}"
