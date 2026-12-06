"""Read-only T3 Code session-entry attribution detector.

T3 Code is a multi-harness client shell that launches Antigravity, Claude Code,
Codex, or Pi sessions underneath. Agent Confluo reads ONLY session UUID mappings
from `<T3_HOME>/userdata/statev2.sqlite` (`?mode=ro`) to tag `client="t3"` vs
`client="native"` — NEVER double-counting tokens or cost.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

from .common import is_safe_regular_file, open_third_party_sqlite_ro


_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


def _qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def candidate_t3_db_paths() -> list[Path]:
    """Return all candidate T3 Code SQLite paths across macOS, Linux, and Windows."""
    candidates: list[Path] = []
    env_home = os.environ.get("T3_HOME")
    if env_home:
        candidates.append(Path(env_home).expanduser() / "userdata" / "statev2.sqlite")
    home = Path.home()
    candidates.extend(
        [
            home / ".t3" / "userdata" / "statev2.sqlite",
            home / "Library" / "Application Support" / "T3 Code" / "userdata" / "statev2.sqlite",
            home / ".config" / "t3-code" / "userdata" / "statev2.sqlite",
        ]
    )
    appdata = os.environ.get("APPDATA")
    if appdata:
        candidates.append(Path(appdata) / "T3 Code" / "userdata" / "statev2.sqlite")
    return candidates


def default_t3_db_paths() -> list[Path]:
    return [p for p in candidate_t3_db_paths() if is_safe_regular_file(p)]


def load_t3_session_map(db_paths: list[Path] | None = None) -> tuple[bool, dict[str, str]]:
    """Return `(detected, {session_uuid: thread_title})`.

    Uses strictly read-only isolated snapshot copies (zero side effects in T3's
    directory) and fails open with an empty map if T3 Code is not installed.
    """
    paths = default_t3_db_paths() if db_paths is None else [p for p in db_paths if is_safe_regular_file(p)]
    if not paths:
        return False, {}

    mapping: dict[str, str] = {}
    opened_any = False
    for db_path in paths:
        try:
            with open_third_party_sqlite_ro(db_path) as con:
                if con is None:
                    continue
                opened_any = True
                tables = [
                    r[0]
                    for r in con.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                ]
                for tbl in tables:
                    low = tbl.lower()
                    if not any(k in low for k in ("thread", "session", "projection")):
                        continue
                    cols = [r[1] for r in con.execute(f"PRAGMA table_info({_qident(tbl)})").fetchall()]
                    if not cols:
                        continue
                    title_col = next((c for c in cols if c.lower() in ("title", "name", "thread_name")), None)
                    sid_cols = [
                        c
                        for c in cols
                        if c != title_col
                        and any(k in c.lower() for k in ("session", "external", "provider", "thread_id", "id"))
                    ]
                    if not sid_cols:
                        continue
                    sel_cols = list(dict.fromkeys(sid_cols + ([title_col] if title_col else [])))
                    qcols = ", ".join(_qident(c) for c in sel_cols)
                    title_idx = sel_cols.index(title_col) if title_col else -1
                    for row in con.execute(f"SELECT {qcols} FROM {_qident(tbl)} ORDER BY rowid DESC LIMIT 20000"):
                        title_val = ""
                        if title_idx >= 0 and isinstance(row[title_idx], str):
                            title_val = row[title_idx].strip()
                        for ci, val in enumerate(row):
                            if ci == title_idx or not isinstance(val, str):
                                continue
                            for m in _UUID_RE.findall(val):
                                mapping.setdefault(m.lower(), title_val)
        except Exception:
            continue
    return opened_any, mapping
