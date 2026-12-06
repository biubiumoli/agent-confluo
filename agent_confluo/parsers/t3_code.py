"""Read-only T3 Code session-entry attribution detector.

T3 Code is a multi-harness client shell that launches Antigravity, Claude Code,
Codex, or Pi sessions underneath. Agent Confluo reads ONLY session ID / thread
title mappings from isolated read-only snapshots of `<T3_HOME>/userdata/statev2.sqlite`
(falling back to legacy `state.sqlite`) to tag `client="t3"` vs `client="native"` —
NEVER double-counting tokens or cost.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from .common import is_safe_regular_file, open_third_party_sqlite_ro


_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_SKIP_TABLE_WORDS = ("event", "message", "checkpoint", "activity", "artifact", "turn", "item", "log", "blob", "migration")
_EXPLICIT_SID_COL_WORDS = (
    "session_id",
    "provider_session",
    "external_session",
    "native_thread",
    "thread_ref",
    "conversation_id",
    "rollout_id",
)
_JSON_COL_WORDS = ("cursor", "resume", "runtime", "metadata", "payload", "state", "data")
_JSON_SID_KEYS = frozenset(
    {
        "sessionid",
        "session_id",
        "providersessionid",
        "provider_session_id",
        "externalsessionid",
        "external_session_id",
        "nativethreadref",
        "native_thread_ref",
        "conversationid",
        "conversation_id",
        "rolloutid",
        "rollout_id",
        "resumesessionid",
        "clisessionid",
        "threadid",
        "thread_id",
    }
)
_NON_ID_LITERALS = frozenset(
    {"running", "active", "completed", "pending", "failed", "error", "idle", "closed", "claude", "codex", "antigravity", "pi", "native", "default"}
)
_MAX_JSON_CELL = 65_536


def _qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _candidate_t3_dirs() -> list[Path]:
    """Return candidate T3 Code userdata directories across macOS, Linux, and Windows."""
    dirs: list[Path] = []
    for env_key in ("T3CODE_HOME", "T3_HOME"):
        val = os.environ.get(env_key)
        if val:
            base = Path(val).expanduser()
            dirs.append(base / "userdata")
            dirs.append(base)
    home = Path.home()
    dirs.extend(
        [
            home / ".t3" / "userdata",
            home / "Library" / "Application Support" / "T3 Code" / "userdata",
            home / "Library" / "Application Support" / "T3 Code (Alpha)" / "userdata",
            home / ".config" / "t3-code" / "userdata",
            home / ".config" / "T3 Code" / "userdata",
        ]
    )
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        dirs.append(Path(xdg).expanduser() / "t3-code" / "userdata")
        dirs.append(Path(xdg).expanduser() / "T3 Code" / "userdata")
    appdata = os.environ.get("APPDATA")
    if appdata:
        dirs.append(Path(appdata) / "T3 Code" / "userdata")
        dirs.append(Path(appdata) / "T3 Code (Alpha)" / "userdata")
    localapp = os.environ.get("LOCALAPPDATA")
    if localapp:
        dirs.append(Path(localapp) / "T3 Code" / "userdata")
    return list(dict.fromkeys(dirs))


def candidate_t3_db_paths() -> list[Path]:
    """Return all candidate T3 Code SQLite paths (`statev2.sqlite` + legacy `state.sqlite`)."""
    out: list[Path] = []
    for d in _candidate_t3_dirs():
        out.append(d / "statev2.sqlite")
        out.append(d / "state.sqlite")
    return list(dict.fromkeys(out))


def default_t3_db_paths() -> list[Path]:
    """Return existing T3 Code SQLite DBs, preferring `statev2.sqlite` over `state.sqlite` per dir."""
    found: list[Path] = []
    for d in _candidate_t3_dirs():
        v2 = d / "statev2.sqlite"
        if is_safe_regular_file(v2):
            found.append(v2)
            continue
        v1 = d / "state.sqlite"
        if is_safe_regular_file(v1):
            found.append(v1)
    return found


def _is_clean_non_uuid_sid(val: str) -> bool:
    s = val.strip()
    if len(s) < 6 or len(s) > 128 or any(ch.isspace() for ch in s):
        return False
    if s.isdigit() or s.lower() in _NON_ID_LITERALS:
        return False
    if s.startswith("{") or s.startswith("[") or "/" in s or "\\" in s:
        return False
    return True


def _extract_sids_from_json(obj: Any, out: set[str], depth: int = 0) -> None:
    if depth > 5:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            k_low = str(k).lower()
            if isinstance(v, str):
                if k_low in _JSON_SID_KEYS:
                    for m in _UUID_RE.findall(v):
                        out.add(m.lower())
                    if _is_clean_non_uuid_sid(v):
                        out.add(v.strip().lower())
                elif "session" in k_low or "thread" in k_low or "cursor" in k_low:
                    for m in _UUID_RE.findall(v):
                        out.add(m.lower())
            elif isinstance(v, (dict, list)):
                _extract_sids_from_json(v, out, depth + 1)
    elif isinstance(obj, list):
        for item in obj[:64]:
            if isinstance(item, (dict, list)):
                _extract_sids_from_json(item, out, depth + 1)


def _is_eligible_table(tbl: str) -> bool:
    low = tbl.lower()
    if not any(k in low for k in ("thread", "session", "projection")):
        return False
    if "session" not in low and any(w in low for w in _SKIP_TABLE_WORDS):
        return False
    return True


def load_t3_session_map(db_paths: list[Path] | None = None) -> tuple[bool, dict[str, str]]:
    """Return `(detected, {session_id_lower: thread_title})`.

    Performs a 2-pass read over isolated read-only SQLite snapshots:
      1. Collects `thread_id -> title` from thread tables (e.g. `orchestration_v2_projection_threads`).
      2. Extracts provider session IDs from direct columns AND JSON cursor/payload columns
         (e.g. `orchestration_v2_projection_provider_sessions`, `resume_cursor_json`), joining
         thread titles via `thread_id` so normalized v2 schemas preserve both attribution and titles.
    """
    paths = default_t3_db_paths() if db_paths is None else [p for p in db_paths if is_safe_regular_file(p)]
    if not paths:
        return False, {}

    mapping: dict[str, str] = {}
    opened_any = False
    for db_path in paths:
        try:
            with open_third_party_sqlite_ro(db_path, max_bytes=256 * 1024 * 1024) as con:
                if con is None:
                    continue
                opened_any = True
                tables = [
                    str(r[0])
                    for r in con.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                    if _is_eligible_table(str(r[0]))
                ]
                table_cols: dict[str, list[str]] = {}
                for tbl in tables:
                    cols = [str(r[1]) for r in con.execute(f"PRAGMA table_info({_qident(tbl)})").fetchall()]
                    if cols:
                        table_cols[tbl] = cols

                # Pass 1: Collect thread_id -> title lookup across thread projection tables
                thread_titles: dict[str, str] = {}
                for tbl, cols in table_cols.items():
                    title_col = next((c for c in cols if c.lower() in ("title", "name", "thread_name")), None)
                    id_col = next((c for c in cols if c.lower() == "thread_id"), None) or next(
                        (c for c in cols if c.lower() == "id"), None
                    )
                    if not title_col or not id_col:
                        continue
                    q = f"SELECT {_qident(id_col)}, {_qident(title_col)} FROM {_qident(tbl)} ORDER BY rowid DESC LIMIT 20000"
                    for tid_val, title_val in con.execute(q):
                        if not isinstance(title_val, str) or not title_val.strip():
                            continue
                        if not isinstance(tid_val, str) or not tid_val.strip():
                            continue
                        t_clean = title_val.strip()
                        k_raw = tid_val.strip().lower()
                        thread_titles.setdefault(k_raw, t_clean)
                        for m in _UUID_RE.findall(tid_val):
                            thread_titles.setdefault(m.lower(), t_clean)

                # Pass 2: Extract provider session IDs & join titles across tables + JSON cursor columns
                for tbl, cols in table_cols.items():
                    title_col = next((c for c in cols if c.lower() in ("title", "name", "thread_name")), None)
                    fk_col = next((c for c in cols if c.lower() == "thread_id"), None) or next(
                        (c for c in cols if c.lower() == "id"), None
                    )
                    direct_cols = [
                        c
                        for c in cols
                        if c != title_col
                        and (
                            c.lower() == "id"
                            or any(k in c.lower() for k in ("session", "external", "provider", "thread_id", "native", "ref"))
                        )
                    ]
                    json_cols = [
                        c
                        for c in cols
                        if c != title_col
                        and c not in direct_cols
                        and any(k in c.lower() for k in _JSON_COL_WORDS)
                    ]
                    if not direct_cols and not json_cols:
                        continue

                    sel_cols = list(
                        dict.fromkeys(
                            direct_cols
                            + json_cols
                            + ([fk_col] if fk_col else [])
                            + ([title_col] if title_col else [])
                        )
                    )
                    qcols = ", ".join(_qident(c) for c in sel_cols)
                    title_idx = sel_cols.index(title_col) if title_col else -1
                    fk_idx = sel_cols.index(fk_col) if fk_col else -1
                    direct_set = set(direct_cols)
                    json_set = set(json_cols)

                    for row in con.execute(f"SELECT {qcols} FROM {_qident(tbl)} ORDER BY rowid DESC LIMIT 20000"):
                        row_title = ""
                        if title_idx >= 0 and isinstance(row[title_idx], str):
                            row_title = row[title_idx].strip()
                        if not row_title and fk_idx >= 0 and isinstance(row[fk_idx], str):
                            fk_raw = row[fk_idx].strip().lower()
                            row_title = thread_titles.get(fk_raw, "")
                            if not row_title:
                                for um in _UUID_RE.findall(row[fk_idx]):
                                    if um.lower() in thread_titles:
                                        row_title = thread_titles[um.lower()]
                                        break

                        extracted: set[str] = set()
                        for ci, val in enumerate(row):
                            if ci == title_idx or not isinstance(val, str) or not val:
                                continue
                            cname = sel_cols[ci]
                            clow = cname.lower()
                            if cname in direct_set:
                                for m in _UUID_RE.findall(val):
                                    extracted.add(m.lower())
                                if any(w in clow for w in _EXPLICIT_SID_COL_WORDS) and _is_clean_non_uuid_sid(val):
                                    extracted.add(val.strip().lower())
                                if len(val) <= _MAX_JSON_CELL and val.lstrip().startswith(("{", "[")):
                                    try:
                                        _extract_sids_from_json(json.loads(val), extracted)
                                    except json.JSONDecodeError:
                                        pass
                            elif cname in json_set:
                                if len(val) > _MAX_JSON_CELL:
                                    continue
                                s_trim = val.lstrip()
                                if s_trim.startswith(("{", "[")):
                                    try:
                                        _extract_sids_from_json(json.loads(s_trim), extracted)
                                    except json.JSONDecodeError:
                                        if any(k in clow for k in ("cursor", "resume", "session")):
                                            for m in _UUID_RE.findall(val):
                                                extracted.add(m.lower())
                                elif any(k in clow for k in ("cursor", "resume", "session")):
                                    for m in _UUID_RE.findall(val):
                                        extracted.add(m.lower())

                        for sid_key in extracted:
                            prev = mapping.get(sid_key)
                            if prev is None or (not prev and row_title):
                                mapping[sid_key] = row_title
        except Exception:
            continue
    return opened_any, mapping
