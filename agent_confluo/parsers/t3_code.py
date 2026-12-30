"""Read-only T3 Code session-entry attribution detector.

T3 Code is a multi-harness client shell that launches Antigravity, Claude Code,
Codex, or Pi sessions underneath. Agent Confluo reads ONLY session ID / thread
title mappings from isolated read-only snapshots of `<T3_HOME>/userdata/statev2.sqlite`
(falling back to legacy `state.sqlite`) to tag `client="t3"` vs `client="native"` —
NEVER double-counting tokens or cost.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import json
import os
import re
import threading
import time
from pathlib import Path
from typing import Any

from .common import (
    is_safe_regular_file,
    open_third_party_sqlite_ro_with_state,
    sqlite_header_change_counter,
)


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


def default_t3_antigravity_conv_dirs() -> list[Path]:
    """Discover T3-managed Antigravity ACP conversation DB dirs (`providers/antigravity/*/antigravity-acp/conversations`)."""
    out: list[Path] = []
    seen: set[str] = set()
    for d in _candidate_t3_dirs():
        prov_root = d / "providers" / "antigravity"
        if not prov_root.is_dir() or prov_root.is_symlink():
            continue
        try:
            for child in sorted(prov_root.iterdir()):
                if child.is_symlink() or not child.is_dir():
                    continue
                cdir = child / "antigravity-acp" / "conversations"
                if cdir.is_dir() and not cdir.is_symlink():
                    key = str(cdir)
                    if key not in seen:
                        seen.add(key)
                        out.append(cdir)
        except OSError:
            continue
    return out


def default_t3_codex_sample_dirs() -> list[Path]:
    """Discover T3-captured Codex out-of-band usage sample dirs (`<T3_HOME>/userdata/usage/codex-samples`)."""
    out: list[Path] = []
    seen: set[str] = set()
    for d in _candidate_t3_dirs():
        sdir = d / "usage" / "codex-samples"
        if sdir.is_dir() and not sdir.is_symlink():
            key = str(sdir)
            if key not in seen:
                seen.add(key)
                out.append(sdir)
    return out


def _is_imported_t3_thread_id(val: Any) -> bool:
    return isinstance(val, str) and val.strip().lower().startswith("import:")


def _payload_marks_imported_transcript(raw: Any) -> bool:
    if not isinstance(raw, str) or not raw:
        return False
    if '"importedTranscripts"' in raw:
        return True
    if '"createdBy":"system"' in raw and '"creationSource":"server"' in raw and '"import:' in raw:
        return True
    return False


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


_FORBIDDEN_TABLE_TOKENS = frozenset(
    {"auth", "pairing", "device", "devices", "credential", "credentials", "token", "tokens", "secret", "secrets"}
)


def _is_eligible_table(tbl: str) -> bool:
    low = tbl.lower()
    if low.startswith("auth_") or "context_transfer" in low:
        return False
    if set(low.split("_")) & _FORBIDDEN_TABLE_TOKENS:
        return False
    if not any(k in low for k in ("thread", "session", "projection")):
        return False
    if "session" not in low and any(w in low for w in _SKIP_TABLE_WORDS):
        return False
    return True


@dataclass(frozen=True, slots=True)
class T3LoadResult:
    """Structured T3 SQLite discovery & read result distinguishing uninstall from read failures."""

    db_present: bool
    opened_ok: bool
    authoritative: bool
    mapping: dict[str, str]


_T3_CACHE_LOCK = threading.Lock()
_T3_MAP_CACHE: OrderedDict[tuple[tuple[str, int, int, int, int, int, int, int, int, bytes], ...], tuple[float, T3LoadResult]] = OrderedDict()
_T3_MAP_CACHE_MAX = 8
_T3_DEGRADED_RETRY_COOLDOWN_SEC = 30.0


def t3_db_paths_signature(
    db_paths: list[Path] | None = None,
) -> tuple[list[Path], tuple[tuple[str, int, int, int, int, int, int, int, int, bytes], ...]]:
    """Resolve safe T3 SQLite DB paths and compute a lightweight `(db, wal, shm, journal, change_counter)` signature."""
    paths = default_t3_db_paths() if db_paths is None else [p for p in db_paths if is_safe_regular_file(p)]
    sig_parts: list[tuple[str, int, int, int, int, int, int, int, int, bytes]] = []
    valid_paths: list[Path] = []
    for db_path in paths:
        try:
            st = db_path.stat()
        except OSError:
            continue
        wal_path = db_path.with_name(f"{db_path.name}-wal")
        wal_mtime = 0
        wal_size = 0
        try:
            wst = wal_path.stat()
            wal_mtime = wst.st_mtime_ns if wst.st_size else 0
            wal_size = wst.st_size
        except OSError:
            pass
        shm_path = db_path.with_name(f"{db_path.name}-shm")
        shm_present = 0
        if wal_size:
            try:
                shm_present = int(shm_path.stat().st_size > 0)
            except OSError:
                pass
        journal_path = db_path.with_name(f"{db_path.name}-journal")
        journal_mtime = 0
        journal_size = 0
        try:
            jst = journal_path.stat()
            journal_mtime = jst.st_mtime_ns if jst.st_size else 0
            journal_size = jst.st_size
        except OSError:
            pass
        valid_paths.append(db_path)
        sig_parts.append(
            (
                str(db_path),
                st.st_mtime_ns,
                st.st_size,
                wal_mtime,
                wal_size,
                0,
                shm_present,
                journal_mtime,
                journal_size,
                sqlite_header_change_counter(db_path),
            )
        )
    return valid_paths, tuple(sig_parts)


def load_t3_session_state(db_paths: list[Path] | None = None) -> T3LoadResult:
    """Load T3 Code session mappings with explicit `(db_present, opened_ok, authoritative)` state.

    Performs a 2-pass read over isolated/zero-copy read-only SQLite snapshots:
      - Clean authoritative reads are cached indefinitely while `(db, wal, shm, change_counter)` matches.
      - Degraded / failed reads are cached under the same stat signature for a bounded retry cooldown
        (`_T3_DEGRADED_RETRY_COOLDOWN_SEC`), preserving `authoritative=False` anti-overwrite semantics
        while avoiding repeated full-DB scans on unchanged oversized orphan WAL files.
    """
    paths, sig = t3_db_paths_signature(db_paths)
    if not paths:
        return T3LoadResult(db_present=False, opened_ok=False, authoritative=True, mapping={})

    now_mono = time.monotonic()
    with _T3_CACHE_LOCK:
        entry = _T3_MAP_CACHE.get(sig)
        if entry is not None:
            cached_at, cached = entry
            if cached.authoritative or (now_mono - cached_at) < _T3_DEGRADED_RETRY_COOLDOWN_SEC:
                _T3_MAP_CACHE.move_to_end(sig)
                return T3LoadResult(
                    db_present=cached.db_present,
                    opened_ok=cached.opened_ok,
                    authoritative=cached.authoritative,
                    mapping=dict(cached.mapping),
                )
            _T3_MAP_CACHE.pop(sig, None)

    mapping: dict[str, str] = {}
    opened_any = False
    all_authoritative = True
    for db_path in paths:
        try:
            with open_third_party_sqlite_ro_with_state(db_path, max_bytes=256 * 1024 * 1024) as (con, is_degraded):
                if con is None:
                    all_authoritative = False
                    continue
                if is_degraded:
                    all_authoritative = False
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

                # Pass 1: Collect thread_id -> title lookup AND detect imported native history threads (`import:*`)
                # so T3's auto-imported native Codex/Claude/AGY transcripts are NEVER misattributed as T3 sessions!
                thread_titles: dict[str, str] = {}
                imported_thread_ids: set[str] = set()
                for tbl, cols in table_cols.items():
                    title_col = next((c for c in cols if c.lower() in ("title", "name", "thread_name")), None)
                    id_col = next((c for c in cols if c.lower() == "thread_id"), None) or next(
                        (c for c in cols if c.lower() == "id"), None
                    )
                    p_col = next((c for c in cols if c.lower() in ("payload_json", "runtime_payload_json")), None)
                    if not id_col:
                        continue
                    sel_p1 = [id_col]
                    if title_col:
                        sel_p1.append(title_col)
                    if p_col and p_col not in sel_p1:
                        sel_p1.append(p_col)
                    q = f"SELECT {', '.join(_qident(c) for c in sel_p1)} FROM {_qident(tbl)} ORDER BY rowid DESC LIMIT 20000"
                    t_i = sel_p1.index(title_col) if title_col else -1
                    p_i = sel_p1.index(p_col) if p_col else -1
                    for r_p1 in con.execute(q):
                        tid_val = r_p1[0]
                        if not isinstance(tid_val, str) or not tid_val.strip():
                            continue
                        k_raw = tid_val.strip().lower()
                        p_raw = r_p1[p_i] if p_i >= 0 else None
                        if _is_imported_t3_thread_id(tid_val) or _payload_marks_imported_transcript(p_raw):
                            imported_thread_ids.add(k_raw)
                            continue
                        if t_i >= 0 and isinstance(r_p1[t_i], str) and r_p1[t_i].strip():
                            t_clean = r_p1[t_i].strip()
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
                        if fk_idx >= 0 and isinstance(row[fk_idx], str):
                            fk_norm = row[fk_idx].strip().lower()
                            if _is_imported_t3_thread_id(row[fk_idx]) or fk_norm in imported_thread_ids:
                                continue
                        # Also skip any row whose JSON column explicitly records imported native transcripts
                        if any(
                            sel_cols[ci] in json_set and _payload_marks_imported_transcript(val)
                            for ci, val in enumerate(row)
                        ):
                            continue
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
                opened_any = True
        except Exception:
            all_authoritative = False
            continue

    result = T3LoadResult(
        db_present=True,
        opened_ok=opened_any,
        authoritative=bool(opened_any and all_authoritative),
        mapping=mapping,
    )
    with _T3_CACHE_LOCK:
        _T3_MAP_CACHE[sig] = (
            time.monotonic(),
            T3LoadResult(
                db_present=result.db_present,
                opened_ok=result.opened_ok,
                authoritative=result.authoritative,
                mapping=dict(mapping),
            ),
        )
        _T3_MAP_CACHE.move_to_end(sig)
        while len(_T3_MAP_CACHE) > _T3_MAP_CACHE_MAX:
            _T3_MAP_CACHE.popitem(last=False)
    return result


def load_t3_session_map(db_paths: list[Path] | None = None) -> tuple[bool, dict[str, str]]:
    """Return `(detected, {session_id_lower: thread_title})` (backwards-compatible wrapper)."""
    st = load_t3_session_state(db_paths)
    return st.opened_ok, st.mapping
