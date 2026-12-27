"""Strictly read-only, byte-prefiltered parser for Codex local session logs.

Reads ONLY:
  - ~/.codex/sessions/**/*.jsonl (and .jsonl.zst archives + archived_sessions/**)
  - ~/.codex/session_index.jsonl (thread titles)
  - ~/.codex/state_5.sqlite (?mode=ro: parent-child spawn edges + pruned historical activity)
NEVER reads auth.json, credentials, cookies, or any secret file.
Extracts live subscription `rate_limits` directly from disk with ZERO network calls!
"""

from __future__ import annotations

import json
import math
import os
import queue
import re
import shutil
import sqlite3
import stat
import subprocess
import threading
import time
from collections import OrderedDict, defaultdict
from dataclasses import replace as dc_replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from .. import __version__
from ..models import CallEvent, ParsedFileResult, QuotaColumn, QuotaWindow, SessionMeta
from ..pricing import format_model_label
from .common import (
    classify_and_sanitize_error,
    clean_title,
    extract_json_object_after_key,
    format_reset_countdown,
    has_zstd_decoder,
    is_safe_regular_file,
    iter_jsonl_bounded,
    jsonl_boundary_fingerprint,
    open_third_party_sqlite_ro,
    parse_ts,
    read_quota_cache_dict,
    safe_int,
    scandir_safe_regular_files,
    sqlite_header_change_counter,
    update_quota_cache_dict,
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
    b'"thread_settings_applied"',
    b'"service_tier"',
    b'"turn_aborted"',
    b'"type":"error"',
    b'"type": "error"',
    b'"custom_tool_call"',
    b'"function_call"',
    b'"custom_tool_call_output"',
    b'"function_call_output"',
    b'"context_compacted"',
    b'"compacted"',
    b'"compaction"',
)


_DEFAULT_CODEX_ZST_DAYS = 45.0


def default_codex_home() -> Path:
    env_dir = os.environ.get("CODEX_HOME")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".codex"


def _codex_zst_max_age_days(override: float | None = None) -> float:
    if override is not None:
        return float(override)
    raw = os.environ.get("AGENT_CONFLUO_CODEX_ZST_DAYS")
    if raw is not None and raw.strip():
        try:
            v = float(raw.strip())
            if math.isfinite(v):
                return v
        except ValueError:
            pass
    return _DEFAULT_CODEX_ZST_DAYS


def discover_codex_files_with_meta(
    root: Path | None = None,
    *,
    include_zst: bool | None = None,
    zst_max_age_days: float | None = None,
) -> tuple[list[tuple[Path, os.stat_result]], list[Path]]:
    """Single-pass discovery returning `(files_with_stats, recent_unpaired_zst_paths)`.

    When `include_zst` is False, `recent_unpaired_zst_paths` captures recent `.jsonl.zst` archives
    lacking an uncompressed `.jsonl` sibling in the same directory walk — eliminating a 2nd full
    recursive scan of `~/.codex/sessions` and `~/.codex/archived_sessions`.
    """
    base = root or default_codex_home()
    want_zst = has_zstd_decoder() if include_zst is None else bool(include_zst)
    max_days = _codex_zst_max_age_days(zst_max_age_days)
    cutoff_ts = (time.time() - max_days * 86400.0) if max_days > 0 else 0.0

    files: list[tuple[Path, os.stat_result]] = []
    plain_paths: set[str] = set()
    zst_cands: list[tuple[Path, os.stat_result]] = []
    for sub in ("sessions", "archived_sessions"):
        d = base / sub
        for p, st in scandir_safe_regular_files(d, (".jsonl", ".jsonl.zst"), recursive=True):
            sp = str(p)
            if sp.endswith(".jsonl"):
                files.append((p, st))
                plain_paths.add(sp)
            else:
                zst_cands.append((p, st))

    # Optional read-only T3 out-of-band Codex usage samples (e.g. post-turn prompt suggestion calls
    # captured on app-server that Codex CLI does not write to rollout.jsonl); isolated when `root` is passed.
    if root is None:
        from .t3_code import default_t3_codex_sample_dirs

        for sdir in default_t3_codex_sample_dirs():
            for p, st in scandir_safe_regular_files(sdir, (".jsonl",), recursive=True):
                sp = str(p)
                if sp not in plain_paths:
                    files.append((p, st))
                    plain_paths.add(sp)

    unindexed_recent_zst: list[Path] = []
    for p, st in zst_cands:
        # Prefer uncompressed sibling if both exist simultaneously during rotation
        if str(p)[:-4] in plain_paths:
            continue
        if cutoff_ts > 0.0 and st.st_mtime < cutoff_ts:
            continue
        if want_zst:
            files.append((p, st))
        else:
            unindexed_recent_zst.append(p)
    files.sort(key=lambda item: item[0])
    return files, unindexed_recent_zst


def discover_codex_files(
    root: Path | None = None,
    *,
    include_zst: bool | None = None,
    zst_max_age_days: float | None = None,
) -> list[Path]:
    """Discover Codex rollout JSONL files (plus recent `.jsonl.zst` archives when a zstd decoder is available)."""
    files_with_stats, _ = discover_codex_files_with_meta(
        root,
        include_zst=include_zst,
        zst_max_age_days=zst_max_age_days,
    )
    return [p for p, _ in files_with_stats]


def count_recent_codex_zst_files(
    root: Path | None = None,
    *,
    exclude_jsonl_paths: set[str] | None = None,
    zst_max_age_days: float | None = None,
) -> int:
    """Count recent `.jsonl.zst` archives lacking an uncompressed sibling or preserved cache entry."""
    base = root or default_codex_home()
    max_days = _codex_zst_max_age_days(zst_max_age_days)
    cutoff_ts = (time.time() - max_days * 86400.0) if max_days > 0 else 0.0
    excluded = exclude_jsonl_paths or set()
    cnt = 0
    for sub in ("sessions", "archived_sessions"):
        d = base / sub
        for p, st in scandir_safe_regular_files(d, (".jsonl.zst",), recursive=True):
            sib = str(p)[:-4]
            if sib in excluded or os.path.exists(sib):
                continue
            if cutoff_ts > 0.0 and st.st_mtime < cutoff_ts:
                continue
            cnt += 1
    return cnt


_CODEX_META_LOCK = threading.Lock()
_CODEX_STATE_DB_CACHE: OrderedDict[tuple[str, int, int, int, int, bytes], dict[str, Any]] = OrderedDict()
_CODEX_SESSION_INDEX_CACHE: OrderedDict[tuple[str, int, int], dict[str, str]] = OrderedDict()
_CODEX_META_CACHE_MAX = 8


def _load_codex_session_index_titles(base: Path) -> dict[str, str]:
    """Read thread_id -> thread_name from ~/.codex/session_index.jsonl with mtime/size caching."""
    idx_path = base / "session_index.jsonl"
    if not is_safe_regular_file(idx_path, root=base):
        return {}
    try:
        st = idx_path.stat()
    except OSError:
        return {}
    sig = (str(idx_path), st.st_mtime_ns, st.st_size)
    with _CODEX_META_LOCK:
        cached = _CODEX_SESSION_INDEX_CACHE.get(sig)
        if cached is not None:
            _CODEX_SESSION_INDEX_CACHE.move_to_end(sig)
            return dict(cached)

    out: dict[str, str] = {}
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
        return out

    with _CODEX_META_LOCK:
        _CODEX_SESSION_INDEX_CACHE[sig] = dict(out)
        _CODEX_SESSION_INDEX_CACHE.move_to_end(sig)
        while len(_CODEX_SESSION_INDEX_CACHE) > _CODEX_META_CACHE_MAX:
            _CODEX_SESSION_INDEX_CACHE.popitem(last=False)
    return out


def _load_codex_state_db_snapshot(base: Path) -> dict[str, Any] | None:
    """Read titles, spawn edges, and historical threads from `state_5.sqlite` in ONE cached snapshot.

    Deduplicates what previously took up to 3 separate `shutil.copyfile()` + SQLite opens across
    `load_codex_titles`, `load_codex_parent_edges`, and `load_codex_historical_daily_tokens`.
    """
    state_db = base / "state_5.sqlite"
    if not is_safe_regular_file(state_db, root=base):
        return None
    try:
        st = state_db.stat()
    except OSError:
        return None
    wal_path = base / "state_5.sqlite-wal"
    wal_mtime = 0
    wal_size = 0
    try:
        wst = wal_path.stat()
        wal_mtime = wst.st_mtime_ns
        wal_size = wst.st_size
    except OSError:
        pass
    sig = (
        str(state_db),
        st.st_mtime_ns,
        st.st_size,
        wal_mtime,
        wal_size,
        sqlite_header_change_counter(state_db),
    )
    with _CODEX_META_LOCK:
        cached = _CODEX_STATE_DB_CACHE.get(sig)
        if cached is not None:
            _CODEX_STATE_DB_CACHE.move_to_end(sig)
            return cached

    titles: dict[str, str] = {}
    parent_edges: dict[str, str] = {}
    all_spawn_edges: dict[str, str] = {}
    hist_threads: list[tuple[str, Any, Any, Any, int, Any]] = []
    opened = False

    try:
        with open_third_party_sqlite_ro(state_db, root=base) as con:
            if con is None:
                return None
            opened = True
            try:
                thread_cols = {str(r[1]) for r in con.execute("PRAGMA table_info(threads)").fetchall()}
            except sqlite3.OperationalError:
                thread_cols = set()

            if "id" in thread_cols:
                want_cols = (
                    "id",
                    "rollout_path",
                    "created_at",
                    "updated_at",
                    "tokens_used",
                    "thread_source",
                    "title",
                    "agent_nickname",
                    "agent_path",
                )
                sel_sql = ", ".join(c if c in thread_cols else "NULL" for c in want_cols)
                has_hist_cols = "tokens_used" in thread_cols and "created_at" in thread_cols
                has_title_cols = bool(thread_cols.intersection({"title", "agent_nickname", "agent_path"}))
                try:
                    for (
                        tid,
                        rpath,
                        created_at,
                        updated_at,
                        tokens_used,
                        tsrc,
                        title,
                        nickname,
                        apath,
                    ) in con.execute(f"SELECT {sel_sql} FROM threads"):
                        if not tid:
                            continue
                        tid_s = str(tid)
                        if has_title_cols and tid_s not in titles:
                            if nickname and apath:
                                titles[tid_s] = f"{nickname} · {apath}"
                            elif title and str(title).strip():
                                titles[tid_s] = str(title).strip()
                        if has_hist_cols:
                            tok = safe_int(tokens_used)
                            if tok > 0:
                                hist_threads.append((tid_s, rpath, created_at, updated_at, tok, tsrc))
                except sqlite3.OperationalError:
                    pass

            try:
                for parent_id, child_id in con.execute(
                    "SELECT parent_thread_id, child_thread_id FROM thread_spawn_edges"
                ):
                    if parent_id and child_id:
                        ps, cs = str(parent_id), str(child_id)
                        all_spawn_edges[cs] = ps
                        if ps != cs:
                            parent_edges[cs] = ps
            except sqlite3.OperationalError:
                pass
    except Exception:
        return None

    if not opened:
        return None

    snap = {
        "titles": titles,
        "parent_edges": parent_edges,
        "all_spawn_edges": all_spawn_edges,
        "hist_threads": hist_threads,
    }
    with _CODEX_META_LOCK:
        _CODEX_STATE_DB_CACHE[sig] = snap
        _CODEX_STATE_DB_CACHE.move_to_end(sig)
        while len(_CODEX_STATE_DB_CACHE) > _CODEX_META_CACHE_MAX:
            _CODEX_STATE_DB_CACHE.popitem(last=False)
    return snap


def load_codex_titles(root: Path | None = None) -> dict[str, str]:
    """Load thread_id -> thread_name from ~/.codex/session_index.jsonl & state_5.sqlite (zero source side effects)."""
    base = root or default_codex_home()
    out = _load_codex_session_index_titles(base)
    snap = _load_codex_state_db_snapshot(base)
    if snap is not None:
        for tid, tval in snap["titles"].items():
            if tid not in out:
                out[tid] = tval
    return out


def load_codex_parent_edges(root: Path | None = None) -> dict[str, str]:
    """Load child_thread_id -> parent_thread_id from ~/.codex/state_5.sqlite (zero source side effects)."""
    base = root or default_codex_home()
    snap = _load_codex_state_db_snapshot(base)
    return dict(snap["parent_edges"]) if snap is not None else {}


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
    snap = _load_codex_state_db_snapshot(base)
    if snap is None:
        return {}

    daily_toks: dict[tuple[int, int, int], int] = defaultdict(int)
    known_paths = discovered_paths if discovered_paths is not None else {str(p) for p in discover_codex_files(base)}
    base_str = str(base)
    try:
        resolved_base_str = str(base.resolve())
    except OSError:
        resolved_base_str = base_str
    base_prefix = base_str + os.sep
    known_resolved: set[str] = set()
    for kp in known_paths:
        known_resolved.add(kp)
        if kp.endswith(".jsonl.zst"):
            known_resolved.add(kp[:-4])
        if kp.startswith(base_prefix):
            if resolved_base_str != base_str:
                rk = resolved_base_str + kp[len(base_str) :]
                known_resolved.add(rk)
                if rk.endswith(".jsonl.zst"):
                    known_resolved.add(rk[:-4])
        else:
            try:
                rk = str(Path(kp).resolve())
                known_resolved.add(rk)
                if rk.endswith(".jsonl.zst"):
                    known_resolved.add(rk[:-4])
            except OSError:
                pass

    try:
        parent_map: dict[str, str] = snap["all_spawn_edges"]
        rows = snap["hist_threads"]
        tok_by_id: dict[str, int] = {r[0]: r[4] for r in rows}
        existing_lower = {s.lower() for s in existing_session_ids}

        for sid, rpath, created_at, updated_at, tok, tsrc in rows:
            if sid in existing_session_ids or sid.lower() in existing_lower:
                continue
            # Never probe arbitrary DB strings on disk/UNC — check strictly against discovered_paths!
            if rpath and str(rpath) in known_resolved:
                continue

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


def _extract_codex_err_msg(payload: dict[str, Any], default: str = "") -> str:
    for key in ("reason", "message", "error", "detail"):
        val = payload.get(key)
        if isinstance(val, dict):
            val = val.get("message") or val.get("error") or val.get("code") or ""
        if isinstance(val, str) and val.strip():
            return val.strip()
    return default


def _parse_codex_service_tier(val: object, current: str) -> str:
    """Update Codex `service_tier` when explicitly present in an event (`null`/`""`/`default`/`standard` clears it)."""
    if val is None:
        return ""
    if isinstance(val, str):
        s = val.strip().lower()
        if not s or s in ("default", "standard"):
            return ""
        return s
    return current


def parse_codex_file(
    file_path: Path,
    titles_map: dict[str, str] | None = None,
    t3_sessions: dict[str, str] | None = None,
    parent_edges: dict[str, str] | None = None,
    *,
    resume_state: dict[str, Any] | None = None,
    out_state: dict[str, Any] | None = None,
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
    is_zst = file_path.name.endswith(".zst")
    if is_zst and not has_zstd_decoder():
        return ParsedFileResult(
            platform="Codex",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    base_stem = file_path.name[:-10] if file_path.name.endswith(".jsonl.zst") else file_path.stem
    _m_uuid = re.search(
        r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$",
        base_stem,
    )
    start_offset = 0
    if resume_state is not None and not is_zst:
        start_offset = int(resume_state["offset"])
        session_id = str(resume_state["session_id"])
        parent_session_id = str(resume_state["parent_session_id"])
        seen_first_meta = bool(resume_state["seen_first_meta"])
        thread_source = str(resume_state["thread_source"])
        agent_nickname = str(resume_state["agent_nickname"])
        agent_path = str(resume_state["agent_path"])
        cwd = str(resume_state["cwd"])
        originator = str(resume_state["originator"])
        cur_model = str(resume_state["cur_model"])
        cur_effort = str(resume_state["cur_effort"])
        cur_service_tier = str(resume_state["cur_service_tier"])
        tur_calls: list[CallEvent] = list(resume_state["tur_calls"])
        tc_calls: list[CallEvent] = list(resume_state["tc_calls"])
        seen_response_ids: set[str] = set(resume_state["seen_response_ids"])
        prev_tc_total = int(resume_state["prev_tc_total"])
        prev_tc_in = int(resume_state.get("prev_tc_in", 0))
        prev_tc_out = int(resume_state.get("prev_tc_out", 0))
        tc_reset_armed = bool(resume_state.get("tc_reset_armed", False))
        latest_rate_limits: dict[str, Any] | None = resume_state["latest_rate_limits"]
        latest_rl_ts = float(resume_state["latest_rl_ts"])
        error_count = int(resume_state["error_count"])
        checkpoint_count = int(resume_state["checkpoint_count"])
        last_event_ts = float(resume_state["last_event_ts"])
        last_call_ts = float(resume_state["last_call_ts"])
        tc_last_call_ts = float(resume_state["tc_last_call_ts"])
        pending_first_stream_ts = float(resume_state["pending_first_stream_ts"])
        tool_starts: dict[str, float] = dict(resume_state["tool_starts"])
        tool_stack: list[float] = list(resume_state["tool_stack"])
        seen_tool_ids: set[str] = set(resume_state["seen_tool_ids"])
        pending_tool_sec = float(resume_state["pending_tool_sec"])
        pending_cmd = str(resume_state["pending_cmd"])
        pending_retry = bool(resume_state["pending_retry"])
        pending_error_msg = str(resume_state["pending_error_msg"])
        pending_compaction = bool(resume_state["pending_compaction"])
        tc_pending_cmd = str(resume_state["tc_pending_cmd"])
        tc_pending_retry = bool(resume_state["tc_pending_retry"])
        tc_pending_error_msg = str(resume_state["tc_pending_error_msg"])
        tc_pending_compaction = bool(resume_state["tc_pending_compaction"])
        turn_idx = int(resume_state["turn_idx"])
    else:
        session_id = _m_uuid.group(1).lower() if _m_uuid else base_stem
        parent_session_id = ""
        seen_first_meta = False
        thread_source = "user"
        agent_nickname = ""
        agent_path = ""
        cwd = ""
        originator = "Codex"
        cur_model = "gpt-6.2-astra"
        cur_effort = ""
        cur_service_tier = ""

        tur_calls = []
        tc_calls = []
        seen_response_ids = set()
        prev_tc_total = 0
        prev_tc_in = 0
        prev_tc_out = 0
        tc_reset_armed = False

        latest_rate_limits = None
        latest_rl_ts = 0.0
        error_count = 0
        checkpoint_count = 0

        last_event_ts = 0.0
        last_call_ts = 0.0
        tc_last_call_ts = 0.0
        pending_first_stream_ts = 0.0
        tool_starts = {}
        tool_stack = []
        seen_tool_ids = set()
        pending_tool_sec = 0.0
        pending_cmd = "exec"
        pending_retry = False
        pending_error_msg = ""
        pending_compaction = False
        tc_pending_cmd = "exec"
        tc_pending_retry = False
        tc_pending_error_msg = ""
        tc_pending_compaction = False
        turn_idx = 0

    t3_map = t3_sessions or {}
    offset_tracker: list[int] | None = [] if (out_state is not None and not is_zst) else None

    try:
        for raw_line, tail_bytes, is_oversized in iter_jsonl_bounded(
            file_path,
            max_line_bytes=_LARGE_LINE_BYTES,
            start_offset=start_offset,
            offset_out=offset_tracker,
        ):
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
            ts = parse_ts(obj.get("timestamp"))
            payload = obj.get("payload")
            if etype == "error":
                err_src = payload if isinstance(payload, dict) else obj
                em = _extract_codex_err_msg(err_src, default="error")
                error_count += 1
                pending_retry = True
                tc_pending_retry = True
                if em:
                    pending_error_msg = em
                    tc_pending_error_msg = em
                if ts > 0:
                    last_event_ts = ts
                pending_first_stream_ts = 0.0
                continue
            if not isinstance(payload, dict):
                continue

            if etype == "session_meta":
                if seen_first_meta:
                    # A subsequent session_meta indicates a resumed Codex process whose in-memory
                    # cumulative token_count accumulator restarts from 0.
                    tc_reset_armed = True
                    if ts > 0:
                        last_event_ts = ts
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
                if "service_tier" in payload:
                    cur_service_tier = _parse_codex_service_tier(payload.get("service_tier"), cur_service_tier)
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
                if pt == "thread_settings_applied":
                    tset = payload.get("thread_settings")
                    if isinstance(tset, dict):
                        tm = tset.get("model")
                        if isinstance(tm, str) and tm.strip():
                            cur_model = tm.strip()
                        teff = tset.get("reasoning_effort") or tset.get("effort")
                        if isinstance(teff, str) and teff.strip():
                            cur_effort = teff.strip()
                        if "service_tier" in tset:
                            cur_service_tier = _parse_codex_service_tier(tset.get("service_tier"), cur_service_tier)
                    continue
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
                    ab_msg = str(payload.get("reason") or payload.get("message") or "interrupted").strip() or "interrupted"
                    pending_error_msg = ab_msg
                    tc_pending_error_msg = ab_msg
                    if ts > 0:
                        last_event_ts = ts
                    pending_first_stream_ts = 0.0
                    continue
                if pt == "error":
                    error_count += 1
                    pending_retry = True
                    tc_pending_retry = True
                    em = _extract_codex_err_msg(payload, default="error")
                    if em:
                        pending_error_msg = em
                        tc_pending_error_msg = em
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
                        tot_in = safe_int(tot_u.get("input_tokens")) if isinstance(tot_u, dict) else 0
                        tot_out = safe_int(tot_u.get("output_tokens")) if isinstance(tot_u, dict) else 0
                        tot_val = safe_int(tot_u.get("total_tokens")) if isinstance(tot_u, dict) else 0
                        if tot_val <= 0 and (tot_in > 0 or tot_out > 0):
                            tot_val = tot_in + tot_out
                        if tot_val > 0 and isinstance(last_u, dict):
                            in_tok = safe_int(last_u.get("input_tokens"))
                            out_tok = safe_int(last_u.get("output_tokens"))
                            last_tot = safe_int(last_u.get("total_tokens")) or (in_tok + out_tok)
                            tc_ts = ts if ts > 0 else st.st_mtime
                            is_monotonic_advance = tot_val > prev_tc_total
                            is_explicit_reset = tc_reset_armed and (tot_val < prev_tc_total or (last_tot > 0 and tot_val == last_tot))
                            is_implicit_reset = (
                                prev_tc_total > 0
                                and tot_val < prev_tc_total
                                and last_tot > 0
                                and (
                                    tot_val == last_tot
                                    or (
                                        (
                                            (prev_tc_in == 0 and prev_tc_out == 0)
                                            or tot_in < prev_tc_in
                                            or tot_out < prev_tc_out
                                        )
                                        and (tc_last_call_ts <= 0.0 or tc_ts >= tc_last_call_ts)
                                    )
                                )
                            )
                            if is_monotonic_advance or is_explicit_reset or is_implicit_reset:
                                prev_tc_total = tot_val
                                prev_tc_in = tot_in
                                prev_tc_out = tot_out
                                tc_reset_armed = False
                                c_read = min(in_tok, safe_int(last_u.get("cached_input_tokens")))
                                c_write = min(max(0, in_tok - c_read), safe_int(last_u.get("cache_write_input_tokens")))
                                reas_tok = min(out_tok, safe_int(last_u.get("reasoning_output_tokens")))
                                uncached = max(0, in_tok - c_read - c_write)
                                if in_tok > 0 or out_tok > 0:
                                    tc_gap = 0.0
                                    if tc_last_call_ts > 0 and tc_ts > tc_last_call_ts:
                                        tc_gap = max(0.0, min(604800.0, tc_ts - tc_last_call_ts))
                                    mdisp, msub = format_model_label(cur_model, "Codex", cur_effort)
                                    if cur_service_tier in ("priority", "fast") and "fast" not in msub.lower():
                                        msub = f"{msub} · fast" if msub and msub != "std" else "fast"
                                    tc_err_kind, tc_err_sum = classify_and_sanitize_error(
                                        tc_pending_error_msg,
                                        is_error=False,
                                        is_retry=tc_pending_retry,
                                        platform="Codex",
                                    )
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
                                            service_tier=cur_service_tier,
                                            turn_index=len(tc_calls) + 1,
                                            error_kind=tc_err_kind,
                                            error_summary=tc_err_sum,
                                        )
                                    )
                                    tc_last_call_ts = tc_ts
                                    tc_pending_cmd = "exec"
                                    tc_pending_retry = False
                                    tc_pending_error_msg = ""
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
                if cur_service_tier in ("priority", "fast") and "fast" not in msub.lower():
                    msub = f"{msub} · fast" if msub and msub != "std" else "fast"
                tur_payload_err = payload.get("error")
                tur_is_err = bool(tur_payload_err)
                if isinstance(tur_payload_err, dict):
                    tur_err_raw = str(
                        tur_payload_err.get("message") or tur_payload_err.get("error") or tur_payload_err
                    ).strip()
                elif isinstance(tur_payload_err, str) and tur_payload_err.strip():
                    tur_err_raw = tur_payload_err.strip()
                else:
                    tur_err_raw = pending_error_msg
                tur_err_kind, tur_err_sum = classify_and_sanitize_error(
                    tur_err_raw,
                    is_error=tur_is_err,
                    is_retry=pending_retry or tur_is_err,
                    platform="Codex",
                )
                is_t3_sample_file = "codex-samples" in file_path.parts
                tur_calls.append(
                    CallEvent(
                        platform="Codex",
                        session_id=session_id,
                        call_id=(
                            f"{session_id}:sample:{resp_id or turn_idx}"
                            if is_t3_sample_file
                            else (f"{session_id}:{resp_id}" if resp_id else f"{session_id}:tur:{turn_idx}")
                        ),
                        ts=call_ts,
                        model_raw=cur_model,
                        model_display=mdisp,
                        model_sub=msub,
                        client="t3" if is_t3_sample_file else "native",
                        uncached_input=uncached,
                        cache_read_tokens=c_read,
                        cache_write_tokens=c_write,
                        output_tokens=out_tok,
                        reasoning_tokens=reas_tok,
                        duration_sec=dur_sec,
                        ttft_sec=ttft_sec,
                        tool_sec=round(pending_tool_sec, 2),
                        gap_sec=round(gap_sec, 1),
                        cmd="prompt_suggestion" if is_t3_sample_file else pending_cmd,
                        is_error=tur_is_err,
                        is_retry=pending_retry or tur_is_err,
                        is_compaction=is_compaction,
                        has_native_timing=has_native_timing,
                        turn_index=turn_idx,
                        error_kind=tur_err_kind,
                        error_summary=tur_err_sum,
                        service_tier=cur_service_tier,
                        dedup_key=f"cdx:{resp_id}" if resp_id else "",
                        dedup_rank=1 if is_t3_sample_file else 0,
                    )
                )
                pending_tool_sec = 0.0
                pending_cmd = "exec"
                pending_retry = False
                pending_error_msg = ""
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

    if out_state is not None and offset_tracker and len(offset_tracker) == 2 and offset_tracker[1] == 0:
        end_off = offset_tracker[0]
        if end_off > 0:
            fp = jsonl_boundary_fingerprint(file_path, end_off)
            if fp is not None:
                out_state.clear()
                out_state.update(
                    {
                        "platform": "Codex",
                        "ino": st.st_ino,
                        "offset": end_off,
                        "fp": fp,
                        "session_id": session_id,
                        "parent_session_id": parent_session_id,
                        "seen_first_meta": seen_first_meta,
                        "thread_source": thread_source,
                        "agent_nickname": agent_nickname,
                        "agent_path": agent_path,
                        "cwd": cwd,
                        "originator": originator,
                        "cur_model": cur_model,
                        "cur_effort": cur_effort,
                        "cur_service_tier": cur_service_tier,
                        "tur_calls": list(tur_calls),
                        "tc_calls": list(tc_calls),
                        "seen_response_ids": set(seen_response_ids),
                        "prev_tc_total": prev_tc_total,
                        "prev_tc_in": prev_tc_in,
                        "prev_tc_out": prev_tc_out,
                        "tc_reset_armed": tc_reset_armed,
                        "latest_rate_limits": latest_rate_limits,
                        "latest_rl_ts": latest_rl_ts,
                        "error_count": error_count,
                        "checkpoint_count": checkpoint_count,
                        "last_event_ts": last_event_ts,
                        "last_call_ts": last_call_ts,
                        "tc_last_call_ts": tc_last_call_ts,
                        "pending_first_stream_ts": pending_first_stream_ts,
                        "tool_starts": dict(tool_starts),
                        "tool_stack": list(tool_stack),
                        "seen_tool_ids": set(seen_tool_ids),
                        "pending_tool_sec": pending_tool_sec,
                        "pending_cmd": pending_cmd,
                        "pending_retry": pending_retry,
                        "pending_error_msg": pending_error_msg,
                        "pending_compaction": pending_compaction,
                        "tc_pending_cmd": tc_pending_cmd,
                        "tc_pending_retry": tc_pending_retry,
                        "tc_pending_error_msg": tc_pending_error_msg,
                        "tc_pending_compaction": tc_pending_compaction,
                        "turn_idx": turn_idx,
                    }
                )

    if tur_calls and tc_calls:
        first_tur_ts = tur_calls[0].ts
        pre_tc = [c for c in tc_calls if c.ts < first_tur_ts - 5.0]
        if pre_tc:
            calls = [dc_replace(c, turn_index=i) for i, c in enumerate(pre_tc + tur_calls, start=1)]
        else:
            calls = list(tur_calls)
    else:
        calls = list(tur_calls) if tur_calls else list(tc_calls)
    if not parent_session_id and parent_edges:
        pe = parent_edges.get(session_id, "")
        if pe and pe != session_id:
            parent_session_id = pe

    is_t3_sample_file = "codex-samples" in file_path.parts
    client = "t3" if (is_t3_sample_file or session_id.lower() in t3_map or "t3" in originator.lower()) else "native"
    calls = [
        dc_replace(c, session_id=session_id, client=client) if (c.session_id != session_id or c.client != client) else c
        for c in calls
    ]
    if is_t3_sample_file:
        # Auxiliary T3 sample files attach calls to the parent Codex session without overwriting its SessionMeta
        return ParsedFileResult(
            platform="Codex",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            session=None,
            calls=calls,
            error_count=error_count,
            checkpoint_count=checkpoint_count,
        )
    if calls and calls[-1].cmd == "exec" and not calls[-1].is_retry:
        calls[-1] = dc_replace(calls[-1], cmd="final")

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


_CODEX_RESET_EXPIRED_GRACE_SEC = 120.0
_CODEX_STALE_AFTER_SEC = 86400.0
_LAST_CODEX_FAIL_TS: float = 0.0


def _find_codex_binary() -> str | None:
    found = shutil.which("codex")
    if found:
        return found
    names = ("codex.exe", "codex.cmd", "codex") if os.name == "nt" else ("codex",)
    dirs = [
        Path.home() / ".local" / "bin",
        Path("/opt/homebrew/bin"),
        Path("/usr/local/bin"),
    ]
    for d in dirs:
        for name in names:
            cand = d / name
            if cand.is_file() and os.access(cand, os.X_OK):
                return str(cand)
    return None


def _normalize_codex_rate_slot(raw_slot: Any) -> dict[str, Any] | None:
    """Normalize one Codex quota window from either JSONL snake_case or app-server camelCase."""
    if not isinstance(raw_slot, dict):
        return None
    used_raw = raw_slot.get("used_percent")
    if used_raw is None:
        used_raw = raw_slot.get("usedPercent")
    if used_raw is None or isinstance(used_raw, bool):
        return None
    try:
        used = float(used_raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(used):
        return None

    wm_raw = raw_slot.get("window_minutes")
    if wm_raw is None:
        wm_raw = raw_slot.get("windowDurationMins")
    if wm_raw is None:
        wm_raw = raw_slot.get("windowMinutes")
    wm = safe_int(wm_raw)

    resets_raw = raw_slot.get("resets_at")
    if resets_raw is None:
        resets_raw = raw_slot.get("resetsAt")
    rts = parse_ts(resets_raw) if resets_raw is not None else 0.0

    out: dict[str, Any] = {
        "used_percent": max(0.0, min(100.0, used)),
        "window_minutes": wm if wm > 0 else 0,
    }
    if rts > 0.0:
        out["resets_at"] = int(round(rts))
    return out


def normalize_codex_app_server_rate_limits(payload: Any) -> dict[str, Any] | None:
    """Normalize `codex app-server` `account/rateLimits/read` result into local JSONL shape.

    Intentionally strips account IDs, billing balances, and all non-quota metadata.
    """
    if not isinstance(payload, dict):
        return None
    src: dict[str, Any] | None = None
    if isinstance(payload.get("rateLimits"), dict):
        src = payload["rateLimits"]
    elif isinstance(payload.get("rateLimitsByLimitId"), dict):
        by_id = payload["rateLimitsByLimitId"]
        if isinstance(by_id.get("codex"), dict):
            src = by_id["codex"]
        else:
            for val in by_id.values():
                if isinstance(val, dict) and ("primary" in val or "secondary" in val):
                    src = val
                    break
    elif "primary" in payload or "secondary" in payload:
        src = payload

    if not isinstance(src, dict):
        return None

    pri = _normalize_codex_rate_slot(src.get("primary"))
    sec = _normalize_codex_rate_slot(src.get("secondary"))
    if pri is None and sec is None:
        return None

    plan_raw = src.get("plan_type")
    if not plan_raw:
        plan_raw = src.get("planType")
    plan_clean = str(plan_raw or "").strip()[:32]
    out: dict[str, Any] = {}
    if plan_clean:
        out["plan_type"] = plan_clean
    if pri is not None:
        out["primary"] = pri
    if sec is not None:
        out["secondary"] = sec
    return out


def _split_codex_rate_slots(rate_limits: dict[str, Any] | None) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Return `(w7_slot, w5_slot)` from a Codex `rate_limits` dict."""
    if not isinstance(rate_limits, dict):
        return None, None
    primary = rate_limits.get("primary")
    secondary = rate_limits.get("secondary")
    if not isinstance(primary, dict) and not isinstance(secondary, dict):
        return None, None

    w7_data: dict[str, Any] | None = None
    w5_data: dict[str, Any] | None = None
    for slot in (primary, secondary):
        if not isinstance(slot, dict):
            continue
        win_min = safe_int(slot.get("window_minutes"))
        if win_min <= 0:
            win_min = safe_int(slot.get("windowDurationMins") or slot.get("windowMinutes"))
        if win_min >= 1440:
            w7_data = slot
        elif win_min > 0:
            w5_data = slot
        elif w7_data is None:
            w7_data = slot
    return w7_data, w5_data


def is_codex_rate_limits_expired(
    rate_limits: dict[str, Any] | None,
    now_ts: float | None = None,
    *,
    grace_sec: float = _CODEX_RESET_EXPIRED_GRACE_SEC,
) -> tuple[bool, bool]:
    """Return `(w7_expired, w5_expired)` when a snapshot's `resets_at` has already passed."""
    now = time.time() if now_ts is None else now_ts
    w7_data, w5_data = _split_codex_rate_slots(rate_limits)

    def _slot_expired(slot: dict[str, Any] | None) -> bool:
        if not isinstance(slot, dict):
            return False
        rts_raw = slot.get("resets_at")
        if rts_raw is None:
            rts_raw = slot.get("resetsAt")
        rts = parse_ts(rts_raw) if rts_raw is not None else 0.0
        return rts > 86400.0 and rts <= (now - grace_sec)

    return _slot_expired(w7_data), _slot_expired(w5_data)


def is_codex_quota_stale(
    rate_limits: dict[str, Any] | None,
    synced_ts: float,
    now_ts: float | None = None,
    *,
    stale_after_sec: float = _CODEX_STALE_AFTER_SEC,
    grace_sec: float = _CODEX_RESET_EXPIRED_GRACE_SEC,
) -> tuple[bool, bool]:
    """Return `(is_expired, is_stale)` for a Codex quota snapshot."""
    now = time.time() if now_ts is None else now_ts
    w7_exp, w5_exp = is_codex_rate_limits_expired(rate_limits, now_ts=now, grace_sec=grace_sec)
    expired = bool(w7_exp or w5_exp)
    aged = bool(synced_ts > 0.0 and (now - synced_ts) >= stale_after_sec)
    return expired, bool(expired or aged)


def load_cached_codex_quota(cache_path: Path) -> tuple[dict[str, Any] | None, float]:
    """Load cached Codex quota synced via official `codex app-server` (zero network)."""
    raw = read_quota_cache_dict(cache_path)
    cdx = raw.get("codex")
    if not isinstance(cdx, dict):
        return None, 0.0
    try:
        synced_ts = float(cdx.get("synced_ts") or 0.0)
    except (TypeError, ValueError):
        return None, 0.0
    if not math.isfinite(synced_ts) or synced_ts <= 0.0:
        return None, 0.0
    rl = normalize_codex_app_server_rate_limits(cdx.get("rate_limits"))
    if rl is None:
        return None, 0.0
    return rl, synced_ts


def select_freshest_codex_rate_limits(
    jsonl_rl: dict[str, Any] | None,
    jsonl_ts: float,
    rpc_rl: dict[str, Any] | None,
    rpc_ts: float,
) -> tuple[dict[str, Any] | None, float, str]:
    """Pick the fresher valid Codex rate-limit snapshot between local JSONL and app-server cache."""
    has_jsonl = isinstance(jsonl_rl, dict) and (
        isinstance(jsonl_rl.get("primary"), dict) or isinstance(jsonl_rl.get("secondary"), dict)
    )
    has_rpc = isinstance(rpc_rl, dict) and (
        isinstance(rpc_rl.get("primary"), dict) or isinstance(rpc_rl.get("secondary"), dict)
    )
    if has_jsonl and has_rpc:
        if float(rpc_ts or 0.0) > float(jsonl_ts or 0.0):
            return rpc_rl, float(rpc_ts), "app_server"
        return jsonl_rl, float(jsonl_ts), "local_jsonl"
    if has_jsonl:
        return jsonl_rl, float(jsonl_ts or 0.0), "local_jsonl"
    if has_rpc:
        return rpc_rl, float(rpc_ts or 0.0), "app_server"
    return None, 0.0, ""


def _query_codex_app_server_rate_limits(
    codex_bin: str,
    *,
    timeout_sec: float = 8.0,
) -> tuple[dict[str, Any] | None, str]:
    """Run a one-shot official `codex app-server` stdio JSON-RPC `account/rateLimits/read`."""
    popen_kwargs: dict[str, Any] = {
        "stdin": subprocess.PIPE,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.DEVNULL,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "bufsize": 1,
    }
    if os.name == "nt":
        popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)

    proc: subprocess.Popen[str] | None = None
    try:
        proc = subprocess.Popen([codex_bin, "app-server"], **popen_kwargs)
        assert proc.stdin is not None and proc.stdout is not None
        line_q: queue.Queue[str | None] = queue.Queue(maxsize=128)

        def _reader(stream: Any) -> None:
            try:
                for _ in range(128):
                    line = stream.readline(524_288)
                    if not line:
                        break
                    try:
                        line_q.put_nowait(line)
                    except queue.Full:
                        break
            except Exception:
                pass
            finally:
                try:
                    line_q.put_nowait(None)
                except queue.Full:
                    pass

        t = threading.Thread(target=_reader, args=(proc.stdout,), daemon=True)
        t.start()

        deadline = time.monotonic() + max(1.0, float(timeout_sec))

        def _await_id(req_id: int) -> tuple[dict[str, Any] | None, str]:
            for _ in range(64):
                rem = deadline - time.monotonic()
                if rem <= 0.0:
                    return None, "timeout"
                try:
                    raw_line = line_q.get(timeout=rem)
                except queue.Empty:
                    return None, "timeout"
                if raw_line is None:
                    return None, "eof"
                s = raw_line.strip()
                if not s:
                    continue
                try:
                    msg = json.loads(s)
                except json.JSONDecodeError:
                    continue
                if isinstance(msg, dict) and msg.get("id") == req_id:
                    return msg, "ok"
            return None, "too_many_events"

        init_req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"clientInfo": {"name": "agent-confluo", "version": __version__}},
        }
        proc.stdin.write(json.dumps(init_req) + "\n")
        proc.stdin.flush()
        init_resp, init_err = _await_id(1)
        if init_resp is None:
            return None, f"init_{init_err}"
        if "error" in init_resp:
            return None, "rpc_init_error"

        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "initialized"}) + "\n")
        proc.stdin.write(
            json.dumps({"jsonrpc": "2.0", "id": 2, "method": "account/rateLimits/read", "params": {}}) + "\n"
        )
        proc.stdin.flush()
        rl_resp, rl_err = _await_id(2)
        if rl_resp is None:
            return None, f"read_{rl_err}"
        if "error" in rl_resp:
            return None, "rpc_rate_limits_error"

        norm = normalize_codex_app_server_rate_limits(rl_resp.get("result"))
        if norm is None:
            return None, "empty_payload"
        return norm, "synced"
    except Exception as exc:
        return None, f"error:{type(exc).__name__}"
    finally:
        if proc is not None:
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except Exception:
                pass
            try:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=1.5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=1.5)
            except Exception:
                pass
            try:
                if proc.stdout is not None:
                    proc.stdout.close()
            except Exception:
                pass


def sync_codex_quota(
    cache_path: Path,
    *,
    force: bool = False,
    min_cooldown_sec: int = 900,
    local_jsonl_ts: float = 0.0,
    local_jsonl_rl: dict[str, Any] | None = None,
    timeout_sec: float = 8.0,
) -> tuple[dict[str, Any] | None, float, str]:
    """On-demand sync of Codex quota via official `codex app-server` (zero credentials, zero polling)."""
    global _LAST_CODEX_FAIL_TS
    cached_rl, cached_ts = load_cached_codex_quota(cache_path)
    now = time.time()

    if not force:
        # Short-circuit with ZERO subprocess/network when local JSONL snapshot is already fresh & in-cycle.
        if isinstance(local_jsonl_rl, dict) and local_jsonl_ts > 0.0:
            w7_exp, w5_exp = is_codex_rate_limits_expired(local_jsonl_rl, now_ts=now)
            if not w7_exp and not w5_exp and 0.0 <= (now - local_jsonl_ts) < min_cooldown_sec:
                return None, local_jsonl_ts, "local_fresh"
        if cached_rl is not None:
            c_w7_exp, c_w5_exp = is_codex_rate_limits_expired(cached_rl, now_ts=now)
            if not c_w7_exp and not c_w5_exp and 0.0 <= (now - cached_ts) < min_cooldown_sec:
                return cached_rl, cached_ts, "cached"
        if _LAST_CODEX_FAIL_TS > 0.0 and 0.0 <= (now - _LAST_CODEX_FAIL_TS) < 60.0:
            return cached_rl, cached_ts, "fail_backoff"

    if force and cached_rl is not None and 0.0 <= (now - cached_ts) < 15.0:
        return cached_rl, cached_ts, "cooldown_15s"

    codex_bin = _find_codex_binary()
    if not codex_bin:
        _LAST_CODEX_FAIL_TS = now
        return cached_rl, cached_ts, "codex_not_found"

    norm_rl, note = _query_codex_app_server_rate_limits(codex_bin, timeout_sec=timeout_sec)
    if norm_rl is not None and note == "synced":
        if not update_quota_cache_dict(cache_path, {"codex": {"synced_ts": now, "rate_limits": norm_rl}}):
            _LAST_CODEX_FAIL_TS = now
            return cached_rl, cached_ts, "unsafe_cache_path"
        _LAST_CODEX_FAIL_TS = 0.0
        return norm_rl, now, "synced"

    _LAST_CODEX_FAIL_TS = now
    return cached_rl, cached_ts, note


def build_codex_quota_column(
    rate_limits: dict[str, Any] | None,
    synced_ts: float,
    now_ts: float | None = None,
    *,
    source_kind: str = "local_jsonl",
) -> QuotaColumn | None:
    """Convert Codex `rate_limits` (local JSONL or `codex app-server` cache) into a Plan B QuotaColumn."""
    w7_data, w5_data = _split_codex_rate_slots(rate_limits)
    if w7_data is None and w5_data is None:
        return None
    now = time.time() if now_ts is None else now_ts

    def _to_win(d: dict[str, Any] | None) -> QuotaWindow | None:
        if not isinstance(d, dict):
            return None
        used_raw = d.get("used_percent")
        if used_raw is None:
            used_raw = d.get("usedPercent")
        if used_raw is None or isinstance(used_raw, bool):
            return None
        try:
            used = float(used_raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(used):
            return None
        rem = max(0, min(100, int(round(100.0 - used))))
        rts_raw = d.get("resets_at")
        if rts_raw is None:
            rts_raw = d.get("resetsAt")
        rts = parse_ts(rts_raw) if rts_raw is not None else 0.0
        if rts > 86400.0 and rts <= (now - _CODEX_RESET_EXPIRED_GRACE_SEC):
            reset_str = "周期已过 · 待同步"
        else:
            reset_str = format_reset_countdown(rts, rem, now_ts=now)
        return QuotaWindow(
            rem=rem,
            est=rem,
            reset=reset_str,
            reset_ts=rts or None,
        )

    w7_win = _to_win(w7_data)
    w5_win = _to_win(w5_data)
    if w7_win is None and w5_win is None:
        return None

    plan_raw = str((rate_limits or {}).get("plan_type") or (rate_limits or {}).get("planType") or "Codex").strip()
    plan_map = {"prolite": "ProLite", "pro": "Pro", "plus": "Plus", "team": "Team"}
    plan = plan_map.get(plan_raw.lower(), plan_raw.capitalize() if plan_raw else "Codex")

    is_rpc = source_kind == "app_server"
    source_desc = (
        "官方 CLI `codex app-server` 按需同步（零凭证读取、零后台轮询；本机新对话优先直读本地 JSONL）"
        if is_rpc
        else "本地 ~/.codex/sessions JSONL 原生 rate_limits（零网络请求；跨设备滞后可点「↻ 同步额度」）"
    )

    return QuotaColumn(
        id="codex-main",
        platform="Codex",
        label="Codex",
        plan=plan,
        source=source_desc,
        w7d=w7_win,
        w5h=w5_win,
        can_sync=True,
        live_local=not is_rpc,
        synced_ts=synced_ts,
    )


# ---------------------------------------------------------------------------
# Ephemeral `codex-bridge` usage recovery (strictly read-only fallback)
# ---------------------------------------------------------------------------
# When `codex-bridge` runs `codex exec --ephemeral` (e.g. one-off `codex_review`
# with `show_in_codex_app=false`), Codex CLI discards the rollout JSONL without
# writing to `~/.codex/sessions/` or `state_5.sqlite`. The only surviving token
# accounting lives in `~/.codex/antigravity_bridge_sessions.json` (or an optional
# `antigravity_bridge_usage.jsonl` ledger) and Antigravity's own tool-response
# transcripts. Real `~/.codex/sessions/` rollouts ALWAYS take precedence by
# `thread_id` so zero calls are ever double-counted.

_BRIDGE_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_BRIDGE_MODES = frozenset(
    {"review", "discuss", "execute", "reply:discuss", "reply:execute", "reply:review_feedback"}
)
_BRIDGE_COMPLETED_RE = re.compile(r"^Completed At:\s*(\S+)", re.M)
_BRIDGE_DIRECT_JSON_RE = re.compile(r'(?:^|\n)\{\s*\n\s*"ok"\s*:')
_BRIDGE_NUMBERED_JSON_RE = re.compile(r'(?:^|\n)1:\s*\{\s*\n2:\s+"ok"\s*:')
_BRIDGE_LINENUM_RE = re.compile(r"(?m)^\s*\d+:\s?")
_BRIDGE_HEADER_STR_RE = {
    k: re.compile(rf'"{k}"\s*:\s*"([^"]*)"')
    for k in ("mode", "transport", "thread_id", "model", "reasoning_effort", "working_dir")
}
_BRIDGE_SHOW_BOOL_RE = re.compile(r'"show_in_codex_app"\s*:\s*(true|false)')
_BRIDGE_DUR_RE = re.compile(r'"duration_seconds"\s*:\s*([0-9]+(?:\.[0-9]+)?)')


def _parse_bridge_usage_dict(usage_obj: Any) -> tuple[int, int, int, int, int] | None:
    """Normalize codex-bridge CLI or app-server usage dicts into `(uncached, c_read, c_write, out, reas)`."""
    if not isinstance(usage_obj, dict):
        return None
    src: dict[str, Any]
    if isinstance(usage_obj.get("total"), dict):
        src = usage_obj["total"]
    else:
        src = usage_obj

    in_tok = safe_int(src.get("input_tokens") if "input_tokens" in src else src.get("inputTokens"))
    c_read = min(
        in_tok,
        safe_int(src.get("cached_input_tokens") if "cached_input_tokens" in src else src.get("cachedInputTokens")),
    )
    c_write = min(
        max(0, in_tok - c_read),
        safe_int(
            src.get("cache_write_input_tokens")
            if "cache_write_input_tokens" in src
            else src.get("cacheWriteInputTokens")
        ),
    )
    out_tok = safe_int(src.get("output_tokens") if "output_tokens" in src else src.get("outputTokens"))
    reas_tok = min(
        out_tok,
        safe_int(
            src.get("reasoning_output_tokens")
            if "reasoning_output_tokens" in src
            else src.get("reasoningOutputTokens")
        ),
    )
    if in_tok == 0 and out_tok == 0:
        return None
    uncached = max(0, in_tok - c_read - c_write)
    return uncached, c_read, c_write, out_tok, reas_tok


def _extract_bridge_payload_from_content(content: str) -> dict[str, Any] | None:
    """Strictly parse a genuine codex-bridge MCP tool result embedded in Antigravity `GENERIC` content.

    Rejects `run_command` stdout, planner prose, and arbitrary text to eliminate false positives.
    """
    if not content.startswith("Created At:"):
        return None
    prefix = content[:512]
    if "Command exited with code" in prefix:
        return None
    if '"show_in_codex_app"' not in content and '"thread_id"' not in content:
        return None

    m_dir = _BRIDGE_DIRECT_JSON_RE.search(content, 0, min(len(content), 1024))
    json_text = ""
    if m_dir is not None:
        brace_pos = content.find("{", m_dir.start())
        if brace_pos >= 0:
            json_text = content[brace_pos:]
    else:
        m_num = _BRIDGE_NUMBERED_JSON_RE.search(content, 0, min(len(content), 1024))
        if m_num is not None:
            start_pos = m_num.start()
            if content[start_pos] == "\n":
                start_pos += 1
            stripped = _BRIDGE_LINENUM_RE.sub("", content[start_pos:])
            brace_pos = stripped.find("{")
            if brace_pos >= 0:
                json_text = stripped[brace_pos:]

    if not json_text:
        return None

    parsed: dict[str, Any] | None = None
    try:
        obj, _ = json.JSONDecoder().raw_decode(json_text)
        if isinstance(obj, dict):
            parsed = obj
    except (json.JSONDecodeError, ValueError):
        # Oversized line truncated past head_keep: recover the small top header fields cleanly.
        head = json_text[:4096]
        show_m = _BRIDGE_SHOW_BOOL_RE.search(head)
        usage_d = extract_json_object_after_key(head.encode("utf-8", "ignore"), b"usage", from_end=False)
        if show_m and usage_d:
            hdr: dict[str, Any] = {
                "show_in_codex_app": show_m.group(1) == "true",
                "usage": usage_d,
            }
            for k, rx in _BRIDGE_HEADER_STR_RE.items():
                mm = rx.search(head)
                if mm:
                    hdr[k] = mm.group(1)
            dm = _BRIDGE_DUR_RE.search(head)
            if dm:
                try:
                    hdr["duration_seconds"] = float(dm.group(1))
                except ValueError:
                    pass
            parsed = hdr

    if not isinstance(parsed, dict):
        return None
    if not isinstance(parsed.get("show_in_codex_app"), bool):
        return None
    if parsed.get("transport") not in ("cli", "app_server"):
        return None
    mode = str(parsed.get("mode") or "").strip()
    if mode not in _BRIDGE_MODES:
        return None
    tid = str(parsed.get("thread_id") or "").strip()
    if not _BRIDGE_UUID_RE.fullmatch(tid):
        return None
    return parsed


def file_contains_bytes(path: Path, needle: bytes, *, start_offset: int = 0, chunk_size: int = 65_536) -> bool:
    """Fast O(1)-RAM C-level substring scan over a file (optionally from `start_offset`)."""
    if not needle:
        return True
    overlap = max(0, len(needle) - 1)
    with path.open("rb") as f:
        if start_offset > 0:
            f.seek(start_offset)
        prev = b""
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                return False
            buf = prev + chunk if prev else chunk
            if needle in buf:
                return True
            prev = buf[-overlap:] if overlap and len(buf) >= overlap else buf


def discover_codex_bridge_files(
    codex_root: Path | None = None,
    agy_root: Path | None = None,
    *,
    include_agy_transcripts: bool = True,
) -> list[tuple[str, Path]]:
    """Discover read-only codex-bridge ledger files and Antigravity transcripts for ephemeral Codex recovery."""
    from .antigravity import default_agy_root

    out: list[tuple[str, Path]] = []
    cdx_base = codex_root or default_codex_home()
    for kind, fname in (
        ("bridge_ledger", "antigravity_bridge_sessions.json"),
        ("bridge_usage", "antigravity_bridge_usage.jsonl"),
    ):
        p = cdx_base / fname
        if is_safe_regular_file(p, root=cdx_base):
            out.append((kind, p))

    if not include_agy_transcripts:
        return out

    agy_base = agy_root or default_agy_root()
    brain_dir = agy_base / "brain"
    try:
        brain_ok = stat.S_ISDIR(os.lstat(brain_dir).st_mode)
    except OSError:
        brain_ok = False
    if brain_ok:
        try:
            with os.scandir(brain_dir) as it:
                conv_entries = sorted(it, key=lambda e: e.name)
            for conv in conv_entries:
                try:
                    if conv.is_symlink() or not conv.is_dir(follow_symlinks=False):
                        continue
                    sg_dir = os.path.join(conv.path, ".system_generated")
                    if not stat.S_ISDIR(os.lstat(sg_dir).st_mode):
                        continue
                    logs_dir = os.path.join(sg_dir, "logs")
                    if not stat.S_ISDIR(os.lstat(logs_dir).st_mode):
                        continue
                    full_p = os.path.join(logs_dir, "transcript_full.jsonl")
                    try:
                        if stat.S_ISREG(os.lstat(full_p).st_mode):
                            out.append(("agy_transcript", Path(full_p)))
                            continue
                    except OSError:
                        pass
                    comp_p = os.path.join(logs_dir, "transcript.jsonl")
                    try:
                        if stat.S_ISREG(os.lstat(comp_p).st_mode):
                            out.append(("agy_transcript", Path(comp_p)))
                    except OSError:
                        pass
                except OSError:
                    continue
        except OSError:
            pass
    return out


def parse_codex_bridge_file(
    kind: str,
    file_path: Path,
    *,
    virtual_file_path: str | None = None,
    skip_session_ids: set[str] | None = None,
) -> ParsedFileResult:
    """Parse ephemeral codex-bridge usage records strictly read-only, skipping any real rollout `thread_id`."""
    vpath = virtual_file_path or f"codex-bridge:{file_path}"
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(
            platform="Codex",
            file_path=vpath,
            mtime_ns=0,
            size_bytes=0,
            io_error=True,
        )

    skip_lower = {s.lower() for s in (skip_session_ids or set())}
    sessions_by_id: dict[str, SessionMeta] = {}
    calls: list[CallEvent] = []
    seen_sig: set[tuple[str, int, int]] = set()
    turn_counts: dict[str, int] = defaultdict(int)

    def _add_record(
        *,
        tid: str,
        ts_val: float,
        mode: str,
        model_raw: str,
        effort: str,
        cwd: str,
        dur_wall: float,
        usage_tuple: tuple[int, int, int, int, int],
        raw_title: str,
    ) -> None:
        tid_l = tid.lower()
        if tid_l in skip_lower:
            return
        uncached, c_read, c_write, out_tok, reas_tok = usage_tuple
        in_tot = uncached + c_read + c_write
        sig = (tid_l, in_tot, out_tok)
        if sig in seen_sig:
            return
        seen_sig.add(sig)

        turn_counts[tid_l] += 1
        t_idx = turn_counts[tid_l]
        clean_model = model_raw.strip() or "gpt-6.2-sol"
        mdisp, msub = format_model_label(clean_model, "Codex", effort.strip())
        mode_base = mode.split(":", 1)[0].strip().lower() or "bridge"
        mode_lbl = {"review": "Review", "discuss": "Discuss", "execute": "Execute"}.get(mode_base, "Bridge")
        tag = f"Bridge · {mode_lbl}" if mode_lbl != "Bridge" else "Bridge"
        wall_sec = round(min(3600.0, max(0.0, dur_wall)), 2) if math.isfinite(dur_wall) and dur_wall > 0 else 0.0

        calls.append(
            CallEvent(
                platform="Codex",
                session_id=tid,
                call_id=f"{tid}:bridge:{t_idx}",
                ts=ts_val if ts_val > 0 else st.st_mtime,
                model_raw=clean_model,
                model_display=mdisp,
                model_sub=msub,
                client="native",
                uncached_input=uncached,
                cache_read_tokens=c_read,
                cache_write_tokens=c_write,
                output_tokens=out_tok,
                reasoning_tokens=reas_tok,
                # Wall-clock includes unknown local shell/diff execution across multiple steps:
                # keep duration_sec=None so per-step OTPS/TTFT stays unpolluted, and preserve wall time in tool_sec.
                duration_sec=None,
                ttft_sec=None,
                tool_sec=wall_sec,
                gap_sec=0.0,
                cmd=mode_base[:24],
                has_native_timing=False,
                turn_index=t_idx,
            )
        )
        prev = sessions_by_id.get(tid_l)
        eff_ts = ts_val if ts_val > 0 else st.st_mtime
        if prev is None:
            proj = Path(cwd).name if cwd else ""
            fallback_t = f"[Bridge {mode_lbl}] {proj}" if proj else f"Codex Bridge {tid[:8]}"
            sessions_by_id[tid_l] = SessionMeta(
                platform="Codex",
                session_id=tid,
                title=clean_title(raw_title or fallback_t, fallback=fallback_t),
                client="native",
                source_path=vpath,
                cwd=cwd,
                originator="codex-bridge",
                updated_ts=eff_ts,
                extra_tag=tag,
            )
        elif eff_ts > prev.updated_ts:
            prev.updated_ts = eff_ts

    try:
        if kind == "bridge_ledger":
            raw_obj = json.loads(file_path.read_text(encoding="utf-8", errors="replace"))
            if isinstance(raw_obj, dict):
                for key_tid, entry in raw_obj.items():
                    if not isinstance(entry, dict):
                        continue
                    tid = str(entry.get("thread_id") or key_tid or "").strip()
                    if not _BRIDGE_UUID_RE.fullmatch(tid):
                        continue
                    u = _parse_bridge_usage_dict(entry.get("last_usage") or entry.get("usage"))
                    if u is None:
                        continue
                    ts_val = parse_ts(entry.get("updated_at") or entry.get("created_at")) or st.st_mtime
                    mode = str(entry.get("mode") or "discuss").strip()
                    model_raw = str(entry.get("model") or "gpt-6.2-sol")
                    effort = str(entry.get("reasoning_effort") or "")
                    cwd = str(entry.get("working_dir") or "")
                    label = str(entry.get("label") or "").strip()
                    summary = str(entry.get("last_summary") or "").strip()
                    raw_title = label or summary
                    dur_val = float(entry.get("duration_seconds") or 0.0) if isinstance(entry.get("duration_seconds"), (int, float)) else 0.0
                    _add_record(
                        tid=tid,
                        ts_val=ts_val,
                        mode=mode,
                        model_raw=model_raw,
                        effort=effort,
                        cwd=cwd,
                        dur_wall=dur_val,
                        usage_tuple=u,
                        raw_title=raw_title,
                    )
        elif kind == "bridge_usage":
            for raw_line, _tail, is_oversized in iter_jsonl_bounded(file_path, max_line_bytes=_LARGE_LINE_BYTES):
                if is_oversized or b"thread_id" not in raw_line:
                    continue
                try:
                    entry = json.loads(raw_line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if not isinstance(entry, dict):
                    continue
                tid = str(entry.get("thread_id") or "").strip()
                if not _BRIDGE_UUID_RE.fullmatch(tid):
                    continue
                u = _parse_bridge_usage_dict(entry.get("usage") or entry.get("last_usage"))
                if u is None:
                    continue
                ts_val = parse_ts(entry.get("ts") or entry.get("updated_at") or entry.get("timestamp")) or st.st_mtime
                dur_raw = entry.get("duration_seconds")
                dur_val = float(dur_raw) if isinstance(dur_raw, (int, float)) else 0.0
                _add_record(
                    tid=tid,
                    ts_val=ts_val,
                    mode=str(entry.get("mode") or "bridge"),
                    model_raw=str(entry.get("model") or "gpt-6.2-sol"),
                    effort=str(entry.get("reasoning_effort") or ""),
                    cwd=str(entry.get("working_dir") or ""),
                    dur_wall=dur_val,
                    usage_tuple=u,
                    raw_title=str(entry.get("label") or entry.get("summary") or "").strip(),
                )
        elif kind == "agy_transcript":
            if not file_contains_bytes(file_path, b"show_in_codex_app"):
                return ParsedFileResult(
                    platform="Codex",
                    file_path=vpath,
                    mtime_ns=st.st_mtime_ns,
                    size_bytes=st.st_size,
                )
            for raw_line, _tail, is_oversized in iter_jsonl_bounded(
                file_path,
                max_line_bytes=_LARGE_LINE_BYTES,
                head_keep=8192,
                tail_keep=256,
            ):
                if b"show_in_codex_app" not in raw_line or b"thread_id" not in raw_line:
                    continue
                if b"input_tokens" not in raw_line and b"inputTokens" not in raw_line:
                    continue

                content = ""
                created_ts = 0.0
                if not is_oversized:
                    try:
                        obj = json.loads(raw_line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if not isinstance(obj, dict):
                        continue
                    if obj.get("type") != "GENERIC" or obj.get("status") != "DONE":
                        continue
                    content = str(obj.get("content") or "")
                    created_ts = parse_ts(obj.get("created_at"))
                else:
                    if b'"type":"GENERIC"' not in raw_line[:512] and b'"type": "GENERIC"' not in raw_line[:512]:
                        continue
                    if b'"status":"DONE"' not in raw_line[:512] and b'"status": "DONE"' not in raw_line[:512]:
                        continue
                    # Extract the JSON-escaped `"content": "..."` string prefix safely via raw_decode
                    head_txt = raw_line.decode("utf-8", errors="ignore")
                    c_m = re.search(r'"created_at"\s*:\s*"([^"]+)"', head_txt[:512])
                    if c_m:
                        created_ts = parse_ts(c_m.group(1))
                    cm = re.search(r'"content"\s*:\s*"', head_txt[:512])
                    if not cm:
                        continue
                    # Reconstruct truncated JSON string safely
                    frag = head_txt[cm.end() - 1 :]
                    try:
                        content, _ = json.JSONDecoder().raw_decode(frag)
                    except json.JSONDecodeError:
                        # Unterminated due to head_keep truncation: unescape up to last safe char
                        raw_body = frag[1:]
                        if raw_body.endswith("\\"):
                            raw_body = raw_body[:-1]
                        try:
                            content = json.loads(f'"{raw_body}"')
                        except json.JSONDecodeError:
                            continue

                payload = _extract_bridge_payload_from_content(content)
                if payload is None:
                    continue
                u = _parse_bridge_usage_dict(payload.get("usage"))
                if u is None:
                    continue
                tid = str(payload["thread_id"]).strip()
                comp_m = _BRIDGE_COMPLETED_RE.search(content[:256])
                ts_val = (parse_ts(comp_m.group(1)) if comp_m else 0.0) or created_ts or st.st_mtime
                dur_raw = payload.get("duration_seconds")
                dur_val = float(dur_raw) if isinstance(dur_raw, (int, float)) else 0.0
                mode = str(payload.get("mode") or "review")
                cwd = str(payload.get("working_dir") or "")
                _add_record(
                    tid=tid,
                    ts_val=ts_val,
                    mode=mode,
                    model_raw=str(payload.get("model") or "gpt-6.2-sol"),
                    effort=str(payload.get("reasoning_effort") or ""),
                    cwd=cwd,
                    dur_wall=dur_val,
                    usage_tuple=u,
                    raw_title="",
                )
    except (OSError, json.JSONDecodeError):
        return ParsedFileResult(
            platform="Codex",
            file_path=vpath,
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    sessions_list = list(sessions_by_id.values())
    return ParsedFileResult(
        platform="Codex",
        file_path=vpath,
        mtime_ns=st.st_mtime_ns,
        size_bytes=st.st_size,
        session=sessions_list[0] if sessions_list else None,
        extra_sessions=sessions_list[1:],
        calls=calls,
    )
