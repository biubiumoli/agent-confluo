"""Incremental read-only telemetry SQLite cache for Agent Confluo.

Stores normalized CallEvents and SessionMeta under ~/.cache/agent-confluo/index.sqlite
(keyed by file_path, mtime_ns, size_bytes) so 1.7+ GB of local logs refresh in <50ms warm.
"""

from __future__ import annotations

from collections import OrderedDict
import json
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .models import HARNESS_REGISTRY, ParsedFileResult
from .otlp_receiver import load_claude_otel_timings
from .parsers import (
    agy_file_stat_sig,
    claude_config_roots,
    discover_agy_files,
    discover_claude_files,
    discover_codex_bridge_files,
    discover_pi_files,
    load_agy_titles,
    load_claude_historical_daily_tokens,
    load_codex_historical_daily_tokens,
    load_codex_parent_edges,
    load_codex_titles,
    load_pi_sidecar_timings,
    load_t3_session_map,
    parse_agy_file,
    parse_claude_file,
    parse_codex_bridge_file,
    parse_codex_file,
    parse_pi_file,
    pi_session_dirs,
    pi_sidecar_paths,
)
from .parsers.antigravity import default_agy_root
from .parsers.claude_code import default_claude_root
from .parsers.codex import (
    default_codex_home,
    discover_codex_files_with_meta,
    file_contains_bytes,
)
from .parsers.common import (
    clean_title,
    has_zstd_decoder,
    is_safe_regular_file,
    parse_ts,
    sqlite_header_change_counter,
)
from .parsers.pi_agent import default_pi_sessions_dir
from .parsers.t3_code import candidate_t3_db_paths
from .pricing import compute_cost_and_savings


SCHEMA_VERSION = 12
_APP_ID = 0x4143464C  # 'ACFL' — Agent Confluo SQLite application_id
_OWNED_TABLES = frozenset({"indexed_files", "sessions", "calls"})
_META_PLATFORM = "_meta"
_META_CLAUDE_OTEL = "__meta__:claude_otel"
_META_PI_SIDECARS = "__meta__:pi_sidecars"


def default_cache_dir() -> Path:
    env_dir = os.environ.get("AGENT_CONFLUO_CACHE_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    if os.name == "nt":
        local_app = os.environ.get("LOCALAPPDATA")
        if local_app:
            return Path(local_app) / "agent-confluo" / "cache"
    else:
        xdg = os.environ.get("XDG_CACHE_HOME")
        if xdg and os.path.isabs(xdg):
            return Path(xdg) / "agent-confluo"
    return Path.home() / ".cache" / "agent-confluo"


def _format_display_path(path: Path) -> str:
    """Format a directory path for UI display, collapsing $HOME to ~ for readability and privacy."""
    expanded = path.expanduser()
    try:
        rel = expanded.relative_to(Path.home())
        base = "~" if str(rel) == "." else f"~/{rel.as_posix()}"
    except ValueError:
        base = expanded.as_posix()
    return base if base.endswith("/") else f"{base}/"


class TelemetryStore:
    """Thread-safe incremental SQLite index over local agent logs."""

    def __init__(
        self,
        cache_dir: Path | None = None,
        *,
        agy_root: Path | None = None,
        codex_root: Path | None = None,
        claude_root: Path | None = None,
        pi_root: Path | None = None,
        t3_db_paths: list[Path] | None = None,
    ) -> None:
        self.cache_dir = cache_dir or default_cache_dir()
        if self.cache_dir.is_symlink():
            raise RuntimeError(f"Refusing to use symlinked cache directory: {self.cache_dir}")
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.cache_dir, 0o700)
        except OSError:
            pass
        self.db_path = self.cache_dir / "index.sqlite"
        if self.db_path.is_symlink():
            raise RuntimeError(f"Refusing to open symlinked cache database: {self.db_path}")
        self.quota_cache_path = self.cache_dir / "quota_cache.json"
        self.claude_otel_path = self.cache_dir / "claude_otel_timings.jsonl"

        self.agy_root = agy_root
        self.codex_root = codex_root
        self.claude_root = claude_root
        self.pi_root = pi_root
        self.t3_db_paths = t3_db_paths

        self._sync_lock = threading.RLock()
        self._mem_cache_lock = threading.RLock()
        self.last_scan_ms: float = 0.0
        self.last_scan_ts: float = 0.0
        self.revision: int = 0
        self.platform_revisions: dict[str, int] = {h["id"]: 0 for h in HARNESS_REGISTRY}
        self.meta_revision: int = 0
        self.t3_detected: bool = False
        self._has_synced_once: bool = False
        self._known_installed_pfs: set[str] | None = None
        self._aux_sig: tuple[tuple[str, int, int, bytes], ...] | None = None
        self._cached_t3_detected: bool = False
        self._cached_t3_map: dict[str, str] | None = None
        self._codex_hist_cache: tuple[tuple[Any, ...], dict[tuple[int, int, int], int]] | None = None
        self._claude_hist_cache: tuple[tuple[Any, ...], dict[tuple[int, int, int], int]] | None = None
        self._annual_activity_cache: OrderedDict[
            tuple[Any, ...], tuple[list[dict[str, Any]], list[dict[str, Any]], bool]
        ] = OrderedDict()
        self._source_summary_cache: tuple[tuple[Any, ...], dict[str, bool], list[dict[str, Any]]] | None = None
        self._discovered_codex_paths: set[str] = set()
        self._unindexed_codex_zst_count: int = 0
        # Incremental sync state (owned strictly by _sync_lock)
        self._existing_files: dict[str, tuple[str, int, int]] | None = None
        self._meta_rows: dict[str, tuple[int, int, str]] = {}
        self._total_files_cached: int = 0
        self._total_calls_cached: int = 0
        self._has_codex_bridge_originator: bool = False
        self._claude_otel_offset: int = 0
        self._pi_sc_offsets: dict[str, int] = {}
        self._bridge_clean_tail: dict[str, tuple[int, int, int]] = {}
        self._init_db()

    def close(self) -> None:
        """Release in-memory caches cleanly (all SQLite connections are already closed per operation)."""
        with self._mem_cache_lock:
            self._annual_activity_cache.clear()
            self._source_summary_cache = None
            self._codex_hist_cache = None
            self._claude_hist_cache = None

    def _connect(self, *, readonly: bool = False) -> sqlite3.Connection:
        if self.db_path.is_symlink():
            raise RuntimeError(f"Refusing to open symlinked cache database: {self.db_path}")
        con = sqlite3.connect(str(self.db_path), timeout=15.0)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA busy_timeout=15000")
        con.execute("PRAGMA cache_size=-16000")
        con.execute("PRAGMA temp_store=MEMORY")
        if readonly:
            con.execute("PRAGMA query_only=ON")
        else:
            con.execute("PRAGMA synchronous=NORMAL")
        return con

    def _init_db(self) -> None:
        with self._sync_lock:
            existed = self.db_path.exists()
            con = self._connect()
            try:
                app_id = int(con.execute("PRAGMA application_id").fetchone()[0])
                existing_tables = {
                    str(r[0])
                    for r in con.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                    ).fetchall()
                }
                if existed and app_id != _APP_ID:
                    if app_id != 0 or (existing_tables and not existing_tables.issubset(_OWNED_TABLES)):
                        raise RuntimeError(
                            f"Refusing to overwrite non-Agent-Confluo SQLite database at {self.db_path}"
                        )
                con.execute(f"PRAGMA application_id = {_APP_ID}")
                con.execute("PRAGMA journal_mode=WAL")
                cur_ver = con.execute("PRAGMA user_version").fetchone()[0]
                if cur_ver != SCHEMA_VERSION:
                    con.executescript(
                        """
                        DROP TABLE IF EXISTS calls;
                        DROP TABLE IF EXISTS sessions;
                        DROP TABLE IF EXISTS indexed_files;
                        """
                    )
                    con.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

                con.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS indexed_files (
                        file_path TEXT PRIMARY KEY,
                        platform TEXT NOT NULL,
                        mtime_ns INTEGER NOT NULL,
                        size_bytes INTEGER NOT NULL,
                        error_count INTEGER NOT NULL DEFAULT 0,
                        checkpoint_count INTEGER NOT NULL DEFAULT 0,
                        rate_limit_json TEXT,
                        rate_limit_ts REAL NOT NULL DEFAULT 0
                    );

                    CREATE TABLE IF NOT EXISTS sessions (
                        platform TEXT NOT NULL,
                        session_id TEXT NOT NULL,
                        file_path TEXT NOT NULL,
                        title TEXT NOT NULL,
                        client TEXT NOT NULL DEFAULT 'native',
                        cwd TEXT NOT NULL DEFAULT '',
                        originator TEXT NOT NULL DEFAULT '',
                        updated_ts REAL NOT NULL DEFAULT 0,
                        extra_tag TEXT NOT NULL DEFAULT '',
                        parent_session_id TEXT NOT NULL DEFAULT '',
                        role_label TEXT NOT NULL DEFAULT '',
                        PRIMARY KEY (platform, session_id)
                    );

                    CREATE TABLE IF NOT EXISTS calls (
                        platform TEXT NOT NULL,
                        session_id TEXT NOT NULL,
                        call_id TEXT NOT NULL,
                        file_path TEXT NOT NULL,
                        ts REAL NOT NULL,
                        model_raw TEXT NOT NULL,
                        model_display TEXT NOT NULL,
                        model_sub TEXT NOT NULL,
                        client TEXT NOT NULL DEFAULT 'native',
                        uncached_input INTEGER NOT NULL,
                        cache_read INTEGER NOT NULL,
                        cache_write INTEGER NOT NULL,
                        output_tokens INTEGER NOT NULL,
                        reasoning_tokens INTEGER NOT NULL,
                        total_input INTEGER NOT NULL,
                        total_tokens INTEGER NOT NULL,
                        cost_usd REAL NOT NULL,
                        saved_usd REAL NOT NULL,
                        duration_sec REAL,
                        ttft_sec REAL,
                        tool_sec REAL NOT NULL DEFAULT 0,
                        gap_sec REAL NOT NULL DEFAULT 0,
                        cmd TEXT NOT NULL DEFAULT 'step',
                        is_error INTEGER NOT NULL DEFAULT 0,
                        is_retry INTEGER NOT NULL DEFAULT 0,
                        is_compaction INTEGER NOT NULL DEFAULT 0,
                        has_native_timing INTEGER NOT NULL DEFAULT 0,
                        turn_index INTEGER NOT NULL DEFAULT 1,
                        retry_count INTEGER NOT NULL DEFAULT 0,
                        decode_sec REAL,
                        thinking_sec REAL,
                        PRIMARY KEY (platform, call_id)
                    );

                    CREATE INDEX IF NOT EXISTS idx_calls_ts ON calls(ts);
                    CREATE INDEX IF NOT EXISTS idx_calls_pf_ts ON calls(platform, ts);
                    CREATE INDEX IF NOT EXISTS idx_calls_file ON calls(file_path);
                    CREATE INDEX IF NOT EXISTS idx_calls_sess ON calls(platform, session_id, turn_index);
                    CREATE INDEX IF NOT EXISTS idx_calls_client ON calls(client);
                    CREATE INDEX IF NOT EXISTS idx_calls_pf_sess_ts ON calls(platform, session_id, ts);
                    CREATE INDEX IF NOT EXISTS idx_indexed_files_pf_mtime ON indexed_files(platform, mtime_ns);
                    CREATE INDEX IF NOT EXISTS idx_indexed_files_pf_rl ON indexed_files(platform, rate_limit_ts DESC) WHERE rate_limit_json IS NOT NULL;
                    """
                )
                con.commit()
                try:
                    os.chmod(self.db_path, 0o600)
                except OSError:
                    pass
            finally:
                con.close()

    def _aux_metadata_signature(self) -> tuple[tuple[str, int, int, bytes], ...]:
        """Lightweight (mtime_ns, size, sqlite_change_counter) signature of external title/parent/T3 metadata files."""
        agy_root = self.agy_root or default_agy_root()
        cdx_root = self.codex_root or default_codex_home()
        candidates: list[Path] = [
            agy_root / "conversation_summaries.db",
            agy_root / "conversation_summaries.db-wal",
            cdx_root / "session_index.jsonl",
            cdx_root / "state_5.sqlite",
            cdx_root / "state_5.sqlite-wal",
        ]
        t3_list = list(self.t3_db_paths) if self.t3_db_paths is not None else candidate_t3_db_paths()
        for tp in t3_list:
            candidates.append(tp)
            candidates.append(tp.with_name(f"{tp.name}-wal"))
        sig: list[tuple[str, int, int, bytes]] = []
        for p in candidates:
            try:
                st = p.stat()
                chg = sqlite_header_change_counter(p) if p.suffix in (".sqlite", ".db") else b""
                sig.append((str(p), st.st_mtime_ns, st.st_size, chg))
            except OSError:
                continue
        return tuple(sig)

    def _extract_claude_otel_delta(self, prev_offset: int, cur_size: int) -> tuple[set[str], list[float]] | None:
        """Read only newly appended Claude OTLP timing lines to find affected session IDs without full re-indexing."""
        if prev_offset <= 0 or cur_size <= prev_offset:
            return None
        sids: set[str] = set()
        unscoped_ts: list[float] = []
        try:
            with self.claude_otel_path.open("rb") as f:
                f.seek(prev_offset)
                raw = f.read(cur_size - prev_offset)
        except OSError:
            return None
        for line in raw.splitlines():
            if not line.strip():
                continue
            try:
                obj = json.loads(line.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                continue
            if not isinstance(obj, dict):
                continue
            sid = str(obj.get("session_id") or "").strip()
            if sid:
                sids.add(sid)
            else:
                unscoped_ts.append(parse_ts(obj.get("ts")))
        return sids, unscoped_ts

    def _extract_pi_sidecar_delta(
        self,
        sc_items: list[tuple[Path, int, int]],
    ) -> tuple[set[str], list[float]] | None:
        """Read newly appended Pi timing sidecar lines when files grew monotonically."""
        if not self._pi_sc_offsets:
            return None
        sids: set[str] = set()
        unscoped_ts: list[float] = []
        for p, _mtime, cur_size in sc_items:
            sp = str(p)
            prev_off = self._pi_sc_offsets.get(sp, 0)
            if cur_size < prev_off:
                return None
            if cur_size == prev_off:
                continue
            try:
                with p.open("rb") as f:
                    if prev_off > 0:
                        f.seek(prev_off)
                    raw = f.read(cur_size - prev_off)
            except OSError:
                return None
            file_sid = ""
            for line in raw.splitlines():
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line.decode("utf-8", errors="replace"))
                except json.JSONDecodeError:
                    continue
                if not isinstance(obj, dict):
                    continue
                if obj.get("type") == "session" and isinstance(obj.get("id"), str):
                    file_sid = obj["id"].strip()
                    continue
                sid = str(obj.get("sessionId") or file_sid or "").strip()
                if sid:
                    sids.add(sid)
                else:
                    if prev_off > 0:
                        return None
                    unscoped_ts.append(parse_ts(obj.get("ts") or obj.get("timestamp")))
        return sids, unscoped_ts

    @staticmethod
    def _resolve_sidecar_target_paths(
        con: sqlite3.Connection,
        platform: str,
        sids: set[str],
        unscoped_ts: list[float],
        discovered_files: dict[str, tuple[Path, int, int]],
    ) -> set[str]:
        """Resolve only the session file paths affected by changed OTLP/Pi timing sidecars."""
        matched: set[str] = set()
        if sids:
            sid_list = sorted(sids)
            for off in range(0, len(sid_list), 500):
                chunk = sid_list[off : off + 500]
                ph = ",".join("?" for _ in chunk)
                for row in con.execute(
                    f"SELECT DISTINCT file_path FROM sessions WHERE platform = ? AND session_id IN ({ph})",
                    [platform, *chunk],
                ):
                    fp = str(row[0])
                    if fp in discovered_files:
                        matched.add(fp)
            for sp, (p, _m, _s) in discovered_files.items():
                if p.stem in sids:
                    matched.add(sp)
        if unscoped_ts:
            pos_ts = [t for t in unscoped_ts if t > 0.0]
            if pos_ts:
                lo_ts = min(pos_ts) - 600.0
                hi_ts = max(pos_ts) + 600.0
                for row in con.execute(
                    "SELECT DISTINCT file_path FROM sessions WHERE platform = ? AND updated_ts >= ? AND updated_ts <= ?",
                    (platform, lo_ts, hi_ts),
                ):
                    fp = str(row[0])
                    if fp in discovered_files:
                        matched.add(fp)
                for sp, (_p, mtime_ns, _sz) in discovered_files.items():
                    m_sec = mtime_ns / 1_000_000_000.0
                    if lo_ts <= m_sec <= hi_ts:
                        matched.add(sp)
            else:
                cutoff_ns = int((time.time() - 86400.0) * 1_000_000_000)
                for sp, (_p, mtime_ns, _sz) in discovered_files.items():
                    if mtime_ns >= cutoff_ns:
                        matched.add(sp)
        return matched

    def _root_unreadable(self, base: Path) -> bool:
        """Return True if a harness directory exists on disk yet cannot be listed due to transient I/O error."""
        if not base.exists():
            return False
        try:
            if base.is_dir() and not base.is_symlink():
                os.listdir(base)
            return False
        except OSError:
            return True

    def sync(self) -> dict[str, Any]:
        """Incrementally scan local harness log files and update SQLite cache."""
        t0 = time.perf_counter()
        with self._sync_lock:
            was_synced = self._has_synced_once
            new_aux_sig = self._aux_metadata_signature()
            aux_changed = self._aux_sig is not None and new_aux_sig != self._aux_sig

            prev_t3_detected = self.t3_detected
            if not was_synced or aux_changed or self._cached_t3_map is None:
                t3_detected, t3_map = load_t3_session_map(self.t3_db_paths)
                self._cached_t3_detected = t3_detected
                self._cached_t3_map = t3_map
            else:
                t3_detected, t3_map = self._cached_t3_detected, self._cached_t3_map
            with self._mem_cache_lock:
                self.t3_detected = t3_detected
            changed_platforms: set[str] = set()
            meta_global_changed = was_synced and (t3_detected != prev_t3_detected)

            unreadable_pfs: set[str] = set()
            agy_root_eff = self.agy_root or default_agy_root()
            codex_root = self.codex_root or default_codex_home()
            if self._root_unreadable(agy_root_eff / "brain") or self._root_unreadable(agy_root_eff / "conversations"):
                unreadable_pfs.add("Antigravity")
            if any(
                self._root_unreadable(cr / "projects") or self._root_unreadable(cr / "transcripts")
                for cr in claude_config_roots(self.claude_root)
            ):
                unreadable_pfs.add("Claude Code")
            if self._root_unreadable(codex_root / "sessions") or self._root_unreadable(codex_root / "archived_sessions"):
                unreadable_pfs.add("Codex")
            if any(self._root_unreadable(pd) for pd in pi_session_dirs(self.pi_root)):
                unreadable_pfs.add("Pi")

            discovered: list[tuple[str, Path, os.stat_result | None]] = []
            for p in discover_agy_files(self.agy_root):
                discovered.append(("Antigravity", p, None))
            for p in discover_claude_files(self.claude_root):
                discovered.append(("Claude Code", p, None))
            zstd_avail = has_zstd_decoder()
            cdx_files_with_stats, recent_unpaired_zst = discover_codex_files_with_meta(
                self.codex_root,
                include_zst=zstd_avail,
            )
            for p, cst in cdx_files_with_stats:
                discovered.append(("Codex", p, cst))
            discovered_codex_paths = {str(p) for p, _ in cdx_files_with_stats}
            for p in discover_pi_files(self.pi_root):
                discovered.append(("Pi", p, None))

            con: sqlite3.Connection | None = None
            try:
                if self._existing_files is None or not was_synced:
                    con = self._connect()
                    existing: dict[str, tuple[str, int, int]] = {}
                    meta_rows: dict[str, tuple[int, int, str]] = {}
                    for row in con.execute(
                        "SELECT file_path, platform, mtime_ns, size_bytes, rate_limit_json FROM indexed_files"
                    ):
                        fp_s = str(row["file_path"])
                        pf_s = str(row["platform"])
                        if pf_s == _META_PLATFORM:
                            meta_rows[fp_s] = (
                                int(row["mtime_ns"]),
                                int(row["size_bytes"]),
                                str(row["rate_limit_json"] or ""),
                            )
                        else:
                            existing[fp_s] = (pf_s, int(row["mtime_ns"]), int(row["size_bytes"]))
                    self._existing_files = existing
                    self._meta_rows = meta_rows
                    self._has_codex_bridge_originator = (
                        con.execute(
                            "SELECT 1 FROM sessions WHERE platform = 'Codex' AND LOWER(originator) LIKE '%bridge%' LIMIT 1"
                        ).fetchone()
                        is not None
                    )
                else:
                    existing = self._existing_files
                    meta_rows = self._meta_rows

                # Gate expensive Antigravity `transcript_full.jsonl` rescans when no codex-bridge traces exist
                bridge_ledgers = discover_codex_bridge_files(
                    self.codex_root,
                    self.agy_root,
                    include_agy_transcripts=False,
                )
                has_bridge_traces = bool(
                    bridge_ledgers
                    or self._has_codex_bridge_originator
                    or any(fp.startswith("codex-bridge:") for fp in existing)
                    or os.environ.get("AGENT_CONFLUO_SCAN_CODEX_BRIDGE") == "1"
                )
                bridge_sources = (
                    discover_codex_bridge_files(
                        self.codex_root,
                        self.agy_root,
                        include_agy_transcripts=True,
                    )
                    if has_bridge_traces
                    else bridge_ledgers
                )

                # Track OTLP / Pi timing sidecars independently (NEVER pollute every file's mtime/size!)
                claude_otel_mtime_ns = 0
                claude_otel_size = 0
                try:
                    if self.claude_otel_path.is_file() and not self.claude_otel_path.is_symlink():
                        ost = self.claude_otel_path.stat()
                        claude_otel_mtime_ns = ost.st_mtime_ns
                        claude_otel_size = ost.st_size
                except OSError:
                    pass
                prev_otel_meta = meta_rows.get(_META_CLAUDE_OTEL)
                prev_otel_sig = (prev_otel_meta[0], prev_otel_meta[1]) if prev_otel_meta else (0, 0)
                cur_otel_sig = (claude_otel_mtime_ns, claude_otel_size)
                claude_otel_changed = cur_otel_sig != prev_otel_sig

                pi_sc_items: list[tuple[Path, int, int]] = []
                pi_sc_mtime_ns = 0
                pi_sc_size = 0
                for psc in pi_sidecar_paths(self.pi_root):
                    try:
                        pst = psc.stat()
                        pi_sc_items.append((psc, pst.st_mtime_ns, pst.st_size))
                        if pst.st_mtime_ns > pi_sc_mtime_ns:
                            pi_sc_mtime_ns = pst.st_mtime_ns
                        pi_sc_size += pst.st_size
                    except OSError:
                        continue
                cur_pi_sc_json = json.dumps(
                    [[str(p), m, s] for p, m, s in pi_sc_items],
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                prev_pi_meta = meta_rows.get(_META_PI_SIDECARS)
                prev_pi_json = prev_pi_meta[2] if prev_pi_meta else "[]"
                pi_sc_changed = cur_pi_sc_json != prev_pi_json

                current_paths: set[str] = set()
                to_parse: list[tuple[str, Path, int, int]] = []
                to_parse_paths: set[str] = set()
                claude_discovered: dict[str, tuple[Path, int, int]] = {}
                pi_discovered: dict[str, tuple[Path, int, int]] = {}
                for pf, path, pre_st in discovered:
                    sp = str(path)
                    if pf == "Antigravity":
                        sig = agy_file_stat_sig(path)
                        if sig is None:
                            continue
                        cur_mtime_ns, cur_size = sig
                    else:
                        if pre_st is not None:
                            st = pre_st
                        else:
                            try:
                                st = path.stat()
                            except OSError:
                                continue
                        cur_mtime_ns, cur_size = st.st_mtime_ns, st.st_size
                        if pf == "Claude Code":
                            claude_discovered[sp] = (path, cur_mtime_ns, cur_size)
                        elif pf == "Pi":
                            pi_discovered[sp] = (path, cur_mtime_ns, cur_size)
                    current_paths.add(sp)
                    prev = existing.get(sp)
                    if prev is None or prev[1] != cur_mtime_ns or prev[2] != cur_size:
                        to_parse.append((pf, path, cur_mtime_ns, cur_size))
                        to_parse_paths.add(sp)

                bridge_to_parse: list[tuple[str, Path, str, int, int, int]] = []
                for bkind, bpath in bridge_sources:
                    vpath = f"codex-bridge:{bpath}"
                    try:
                        bst = bpath.stat()
                    except OSError:
                        continue
                    current_paths.add(vpath)
                    prev = existing.get(vpath)
                    if prev is not None and prev[1] == bst.st_mtime_ns and prev[2] == bst.st_size:
                        continue
                    # Fast incremental tail-check for active Antigravity transcripts previously confirmed bridge-free
                    if bkind == "agy_transcript":
                        clean = self._bridge_clean_tail.get(vpath)
                        if clean is not None:
                            c_ino, c_mtime, c_size = clean
                            ino_ok = c_ino == 0 or bst.st_ino == 0 or c_ino == bst.st_ino
                            if ino_ok and c_mtime == bst.st_mtime_ns and c_size == bst.st_size:
                                continue
                            if ino_ok and bst.st_size >= c_size:
                                try:
                                    if not file_contains_bytes(
                                        bpath,
                                        b"show_in_codex_app",
                                        start_offset=max(0, c_size - 32),
                                    ):
                                        self._bridge_clean_tail[vpath] = (bst.st_ino, bst.st_mtime_ns, bst.st_size)
                                        continue
                                except OSError:
                                    continue
                        self._bridge_clean_tail.pop(vpath, None)
                    bridge_to_parse.append((bkind, bpath, vpath, bst.st_mtime_ns, bst.st_size, bst.st_ino))

                removed: list[tuple[str, str]] = []
                preserved_codex_jsonl: set[str] = set()
                for fp, (pf_old, _m, _s) in existing.items():
                    if fp in current_paths or pf_old in unreadable_pfs or pf_old == _META_PLATFORM:
                        continue
                    if fp.startswith("codex-bridge:") and "Antigravity" in unreadable_pfs:
                        continue
                    # Rotation-safe cache preservation: when Codex compresses a 7d+ rollout
                    # `.jsonl` -> `.jsonl.zst` and no local zstd decoder is installed, retain
                    # the already-parsed exact calls/session instead of dropping them!
                    if pf_old == "Codex" and not zstd_avail and fp.endswith(".jsonl"):
                        zst_sibling = Path(fp + ".zst")
                        if is_safe_regular_file(zst_sibling, root=codex_root):
                            preserved_codex_jsonl.add(fp)
                            continue
                    removed.append((fp, pf_old))
                if preserved_codex_jsonl:
                    discovered_codex_paths.update(preserved_codex_jsonl)
                unindexed_zst_count = (
                    0
                    if zstd_avail
                    else sum(1 for zp in recent_unpaired_zst if str(zp)[:-4] not in preserved_codex_jsonl)
                )
                with self._mem_cache_lock:
                    self._discovered_codex_paths = discovered_codex_paths
                    prev_unindexed = self._unindexed_codex_zst_count
                    self._unindexed_codex_zst_count = unindexed_zst_count
                    if prev_unindexed != unindexed_zst_count:
                        self._source_summary_cache = None

                # Zero-SQLite fast path on warm no-op syncs (zero DB connect, zero queries, zero disk writes!)
                if (
                    con is None
                    and was_synced
                    and not to_parse
                    and not bridge_to_parse
                    and not removed
                    and not aux_changed
                    and not claude_otel_changed
                    and not pi_sc_changed
                    and not meta_global_changed
                ):
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    with self._mem_cache_lock:
                        self.last_scan_ms = round(elapsed_ms, 1)
                        self.last_scan_ts = time.time()
                    return {
                        "parsedFiles": 0,
                        "removedFiles": 0,
                        "totalFiles": self._total_files_cached,
                        "totalCalls": self._total_calls_cached,
                        "scanMs": self.last_scan_ms,
                        "t3Detected": t3_detected,
                    }

                if con is None:
                    con = self._connect()

                # Targeted OTLP / Pi sidecar re-parse: ONLY re-parse the exact affected session files!
                claude_otel_loaded: dict[str, Any] | None = None
                if claude_otel_changed and claude_otel_size > 0 and claude_discovered:
                    claude_otel_loaded = load_claude_otel_timings(self.claude_otel_path)
                    delta = self._extract_claude_otel_delta(self._claude_otel_offset, claude_otel_size)
                    if delta is not None:
                        aff_sids, unscoped_ts = delta
                    else:
                        aff_sids = set((claude_otel_loaded.get("by_sess") or {}).keys())
                        unscoped_ts = [
                            float(r.get("ts") or 0.0)
                            for r in (claude_otel_loaded.get("by_req") or {}).values()
                            if not r.get("session_id")
                        ]
                    for fp in self._resolve_sidecar_target_paths(
                        con, "Claude Code", aff_sids, unscoped_ts, claude_discovered
                    ):
                        if fp not in to_parse_paths:
                            p_obj, cm, cs = claude_discovered[fp]
                            to_parse.append(("Claude Code", p_obj, cm, cs))
                            to_parse_paths.add(fp)

                pi_sidecars_loaded: dict[str, Any] | None = None
                if pi_sc_changed and pi_sc_size > 0 and pi_discovered:
                    pi_sidecars_loaded = load_pi_sidecar_timings(self.pi_root)
                    delta_pi = self._extract_pi_sidecar_delta(pi_sc_items)
                    if delta_pi is not None:
                        aff_pi_sids, unscoped_pi_ts = delta_pi
                    else:
                        aff_pi_sids = set((pi_sidecars_loaded.get("by_sess") or {}).keys())
                        unscoped_pi_ts = [
                            float(r.get("ts") or 0.0) for r in (pi_sidecars_loaded.get("global") or [])
                        ]
                    for fp in self._resolve_sidecar_target_paths(
                        con, "Pi", aff_pi_sids, unscoped_pi_ts, pi_discovered
                    ):
                        if fp not in to_parse_paths:
                            p_obj, pm, ps = pi_discovered[fp]
                            to_parse.append(("Pi", p_obj, pm, ps))
                            to_parse_paths.add(fp)

                if removed:
                    for fp, pf_old in removed:
                        con.execute("DELETE FROM calls WHERE file_path = ?", (fp,))
                        con.execute("DELETE FROM sessions WHERE file_path = ?", (fp,))
                        con.execute("DELETE FROM indexed_files WHERE file_path = ?", (fp,))
                        self._bridge_clean_tail.pop(fp, None)
                        changed_platforms.add(pf_old)

                agy_titles = (
                    load_agy_titles(self.agy_root)
                    if (aux_changed or any(pf == "Antigravity" for pf, _, _, _ in to_parse))
                    else {}
                )
                codex_titles = (
                    load_codex_titles(self.codex_root)
                    if (aux_changed or any(pf == "Codex" for pf, _, _, _ in to_parse))
                    else {}
                )
                codex_parents = (
                    load_codex_parent_edges(self.codex_root)
                    if (aux_changed or any(pf == "Codex" for pf, _, _, _ in to_parse))
                    else {}
                )
                claude_otel = (
                    claude_otel_loaded
                    if claude_otel_loaded is not None
                    else (
                        load_claude_otel_timings(self.claude_otel_path)
                        if (claude_otel_size > 0 and any(pf == "Claude Code" for pf, _, _, _ in to_parse))
                        else None
                    )
                )
                pi_sidecars = (
                    pi_sidecars_loaded
                    if pi_sidecars_loaded is not None
                    else (
                        load_pi_sidecar_timings(self.pi_root)
                        if (pi_sc_size > 0 and any(pf == "Pi" for pf, _, _, _ in to_parse))
                        else None
                    )
                )

                parsed_count = 0
                newly_found_bridge_orig = False
                for pf, path, _eff_mtime_ns, _eff_size in to_parse:
                    try:
                        res: ParsedFileResult
                        if pf == "Antigravity":
                            res = parse_agy_file(path, titles_map=agy_titles, t3_sessions=t3_map)
                        elif pf == "Codex":
                            res = parse_codex_file(
                                path,
                                titles_map=codex_titles,
                                t3_sessions=t3_map,
                                parent_edges=codex_parents,
                            )
                            if res.session is not None and "bridge" in (res.session.originator or "").lower():
                                newly_found_bridge_orig = True
                        elif pf == "Claude Code":
                            res = parse_claude_file(path, t3_sessions=t3_map, otel_timings=claude_otel)
                        else:
                            res = parse_pi_file(path, t3_sessions=t3_map, sidecar_timings=pi_sidecars)
                        if res.io_error:
                            continue
                        con.execute("SAVEPOINT sp_file")
                        try:
                            data_changed = self._upsert_file_result(con, res)
                        except Exception:
                            con.execute("ROLLBACK TO SAVEPOINT sp_file")
                            con.execute("RELEASE SAVEPOINT sp_file")
                            continue
                        else:
                            con.execute("RELEASE SAVEPOINT sp_file")
                        parsed_count += 1
                        if data_changed:
                            changed_platforms.add(pf)
                    except Exception:
                        # Isolate single corrupt/rotated file so other harnesses still sync cleanly
                        continue

                if newly_found_bridge_orig and not has_bridge_traces:
                    self._has_codex_bridge_originator = True
                    for bkind, bpath in discover_codex_bridge_files(
                        self.codex_root,
                        self.agy_root,
                        include_agy_transcripts=True,
                    ):
                        if bkind != "agy_transcript":
                            continue
                        vpath = f"codex-bridge:{bpath}"
                        if vpath in current_paths:
                            continue
                        try:
                            bst = bpath.stat()
                        except OSError:
                            continue
                        current_paths.add(vpath)
                        prev = existing.get(vpath)
                        if prev is None or prev[1] != bst.st_mtime_ns or prev[2] != bst.st_size:
                            bridge_to_parse.append((bkind, bpath, vpath, bst.st_mtime_ns, bst.st_size, bst.st_ino))

                # Reconcile & index ephemeral `codex-bridge` fallback sources strictly AFTER real Codex rollouts
                # so authoritative `~/.codex/sessions/` files always win by `thread_id` with zero double-counting.
                # Skip the expensive UNION scan on warm no-op syncs when no real Codex files changed.
                need_bridge_prune = (not was_synced) or ("Codex" in changed_platforms)
                bridge_pruned = 0
                real_codex_sids: set[str] = set()
                if need_bridge_prune or bridge_to_parse:
                    real_codex_sids = {
                        str(r[0]).lower()
                        for r in con.execute(
                            "SELECT session_id FROM sessions WHERE platform = 'Codex' AND file_path NOT LIKE 'codex-bridge:%'"
                        ).fetchall()
                    }
                if need_bridge_prune and real_codex_sids:
                    existing_bridge_sids = [
                        str(r[0])
                        for r in con.execute(
                            """
                            SELECT DISTINCT session_id FROM calls
                            WHERE platform = 'Codex' AND file_path LIKE 'codex-bridge:%'
                            UNION
                            SELECT DISTINCT session_id FROM sessions
                            WHERE platform = 'Codex' AND file_path LIKE 'codex-bridge:%'
                            """
                        ).fetchall()
                    ]
                    stale_bridge_sids = [s for s in existing_bridge_sids if s.lower() in real_codex_sids]
                    for stale_sid in stale_bridge_sids:
                        c1 = con.execute(
                            "DELETE FROM calls WHERE platform = 'Codex' AND session_id = ? AND file_path LIKE 'codex-bridge:%'",
                            (stale_sid,),
                        )
                        c2 = con.execute(
                            "DELETE FROM sessions WHERE platform = 'Codex' AND session_id = ? AND file_path LIKE 'codex-bridge:%'",
                            (stale_sid,),
                        )
                        bridge_pruned += c1.rowcount + c2.rowcount
                    if bridge_pruned > 0:
                        changed_platforms.add("Codex")

                if bridge_to_parse:
                    reparsing_vpaths = {vp for _, _, vp, _, _, _ in bridge_to_parse}
                    covered_sids = set(real_codex_sids)
                    for row_b in con.execute(
                        "SELECT session_id, file_path FROM sessions WHERE platform = 'Codex' AND file_path LIKE 'codex-bridge:%'"
                    ).fetchall():
                        if str(row_b["file_path"]) not in reparsing_vpaths:
                            covered_sids.add(str(row_b["session_id"]).lower())

                    # Process ledger/usage files before transcripts so rich bridge labels win on ties
                    kind_order = {"bridge_ledger": 0, "bridge_usage": 1, "agy_transcript": 2}
                    bridge_to_parse.sort(key=lambda item: (kind_order.get(item[0], 9), item[2]))
                    for bkind, bpath, vpath, bm, bs, bino in bridge_to_parse:
                        try:
                            bres = parse_codex_bridge_file(
                                bkind,
                                bpath,
                                virtual_file_path=vpath,
                                skip_session_ids=covered_sids,
                            )
                            if bres.io_error:
                                continue
                            con.execute("SAVEPOINT sp_bridge")
                            try:
                                bridge_data_changed = self._upsert_file_result(con, bres)
                            except Exception:
                                con.execute("ROLLBACK TO SAVEPOINT sp_bridge")
                                con.execute("RELEASE SAVEPOINT sp_bridge")
                                continue
                            else:
                                con.execute("RELEASE SAVEPOINT sp_bridge")
                            if bkind == "agy_transcript" and not bres.calls and bres.session is None and not bres.extra_sessions:
                                self._bridge_clean_tail[vpath] = (bino, bm, bs)
                            else:
                                self._bridge_clean_tail.pop(vpath, None)
                            if bres.session is not None:
                                covered_sids.add(bres.session.session_id.lower())
                            for xs in bres.extra_sessions:
                                covered_sids.add(xs.session_id.lower())
                            parsed_count += 1
                            if bridge_data_changed:
                                changed_platforms.add("Codex")
                        except Exception:
                            continue

                meta_updated = bridge_pruned
                if aux_changed:
                    for sid, info in agy_titles.items():
                        t_txt = clean_title(info.get("title") or "", fallback="")
                        if t_txt:
                            cur = con.execute(
                                "UPDATE sessions SET title = ? WHERE platform = 'Antigravity' AND session_id = ? AND title != ?",
                                (t_txt, sid, t_txt),
                            )
                            if cur.rowcount:
                                meta_updated += cur.rowcount
                                changed_platforms.add("Antigravity")
                    for sid, raw_t_txt in codex_titles.items():
                        t_txt = clean_title(raw_t_txt, fallback="")
                        if t_txt:
                            cur = con.execute(
                                "UPDATE sessions SET title = ? WHERE platform = 'Codex' AND session_id = ? AND title != ?",
                                (t_txt, sid, t_txt),
                            )
                            if cur.rowcount:
                                meta_updated += cur.rowcount
                                changed_platforms.add("Codex")
                    for cid, pid in codex_parents.items():
                        if not pid:
                            continue
                        cur = con.execute(
                            """
                            UPDATE sessions
                            SET parent_session_id = ?,
                                role_label = CASE WHEN role_label = '' THEN '子代理' ELSE role_label END
                            WHERE platform = 'Codex' AND session_id = ? AND parent_session_id != ?
                            """,
                            (pid, cid, pid),
                        )
                        if cur.rowcount:
                            meta_updated += cur.rowcount
                            changed_platforms.add("Codex")
                    # Reconcile T3 attribution bidirectionally (including subagent child sessions!)
                    cur_t3_rows = [
                        (str(r[0]), str(r[1]), str(r[2] or ""))
                        for r in con.execute(
                            "SELECT platform, session_id, parent_session_id FROM sessions WHERE client = 't3'"
                        ).fetchall()
                    ]
                    t3_lower = {k.lower() for k in t3_map}
                    for t3_sid, t3_title in t3_map.items():
                        t3_key = t3_sid.lower()
                        matched_rows = [
                            (str(r[0]), str(r[1]))
                            for r in con.execute(
                                """
                                SELECT platform, session_id FROM sessions
                                WHERE (LOWER(session_id) = ? OR LOWER(parent_session_id) = ?)
                                  AND client != 't3'
                                """,
                                (t3_key, t3_key),
                            ).fetchall()
                        ]
                        for mpf, msid in matched_rows:
                            cur = con.execute(
                                "UPDATE sessions SET client = 't3' WHERE platform = ? AND session_id = ? AND client != 't3'",
                                (mpf, msid),
                            )
                            if cur.rowcount:
                                con.execute(
                                    "UPDATE calls SET client = 't3' WHERE platform = ? AND session_id = ? AND client != 't3'",
                                    (mpf, msid),
                                )
                                meta_updated += cur.rowcount
                                changed_platforms.add(mpf)
                                meta_global_changed = True
                        safe_t3_title = clean_title(t3_title, fallback="") if t3_title else ""
                        if safe_t3_title:
                            cur_t = con.execute(
                                """
                                UPDATE sessions
                                SET title = ?
                                WHERE LOWER(session_id) = ?
                                  AND (title LIKE '%会话 %' OR title = '')
                                  AND title != ?
                                """,
                                (safe_t3_title, t3_key, safe_t3_title),
                            )
                            if cur_t.rowcount:
                                meta_updated += cur_t.rowcount
                                meta_global_changed = True
                    for stale_pf, stale_sid, stale_pid in cur_t3_rows:
                        if stale_sid.lower() not in t3_lower and (not stale_pid or stale_pid.lower() not in t3_lower):
                            cur = con.execute(
                                "UPDATE sessions SET client = 'native' WHERE platform = ? AND session_id = ? AND client = 't3'",
                                (stale_pf, stale_sid),
                            )
                            if cur.rowcount:
                                con.execute(
                                    "UPDATE calls SET client = 'native' WHERE platform = ? AND session_id = ? AND client = 't3'",
                                    (stale_pf, stale_sid),
                                )
                                meta_updated += cur.rowcount
                                changed_platforms.add(stale_pf)
                                meta_global_changed = True

                meta_persisted = False
                if claude_otel_changed:
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, ?, ?, 0, 0, NULL, 0)
                        """,
                        (_META_CLAUDE_OTEL, _META_PLATFORM, claude_otel_mtime_ns, claude_otel_size),
                    )
                    meta_persisted = True
                if pi_sc_changed:
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, ?, ?, 0, 0, ?, 0)
                        """,
                        (_META_PI_SIDECARS, _META_PLATFORM, pi_sc_mtime_ns, pi_sc_size, cur_pi_sc_json),
                    )
                    meta_persisted = True

                did_write = bool(removed or parsed_count or meta_updated or meta_persisted)
                if did_write:
                    con.commit()

                # Advance sidecar offsets strictly after commit succeeds
                self._claude_otel_offset = claude_otel_size
                self._pi_sc_offsets = {str(p): s for p, _m, s in pi_sc_items}

                cur_installed: set[str] | None = None
                if removed or changed_platforms or meta_updated or self._known_installed_pfs is None:
                    cur_installed = {str(r[0]) for r in con.execute("SELECT DISTINCT platform FROM calls")}
                    if (
                        (removed or changed_platforms or meta_updated)
                        and self._known_installed_pfs is not None
                        and cur_installed != self._known_installed_pfs
                    ):
                        meta_global_changed = True

                # Refresh in-memory indexed_files snapshot after DB mutations (keeps SAVEPOINT rollbacks exact)
                if did_write or not was_synced:
                    fresh_existing: dict[str, tuple[str, int, int]] = {}
                    fresh_meta: dict[str, tuple[int, int, str]] = {}
                    for row in con.execute(
                        "SELECT file_path, platform, mtime_ns, size_bytes, rate_limit_json FROM indexed_files"
                    ):
                        fp_s = str(row["file_path"])
                        pf_s = str(row["platform"])
                        if pf_s == _META_PLATFORM:
                            fresh_meta[fp_s] = (
                                int(row["mtime_ns"]),
                                int(row["size_bytes"]),
                                str(row["rate_limit_json"] or ""),
                            )
                        else:
                            fresh_existing[fp_s] = (pf_s, int(row["mtime_ns"]), int(row["size_bytes"]))
                    self._existing_files = fresh_existing
                    self._meta_rows = fresh_meta
                    self._total_files_cached = len(fresh_existing)
                    self._total_calls_cached = int(con.execute("SELECT COUNT(*) FROM calls").fetchone()[0])
                    if newly_found_bridge_orig:
                        self._has_codex_bridge_originator = True

                total_files = self._total_files_cached
                total_calls = self._total_calls_cached

                # Advance aux signature strictly AFTER transaction commit succeeds
                self._aux_sig = new_aux_sig
                elapsed_ms = (time.perf_counter() - t0) * 1000.0

                with self._mem_cache_lock:
                    if removed or changed_platforms or meta_updated:
                        self.revision += 1
                        for cpf in changed_platforms:
                            self.platform_revisions[cpf] = self.platform_revisions.get(cpf, 0) + 1
                        if cur_installed is not None:
                            self._known_installed_pfs = cur_installed
                        self._annual_activity_cache.clear()
                        self._source_summary_cache = None
                    elif cur_installed is not None and self._known_installed_pfs is None:
                        self._known_installed_pfs = cur_installed
                    if meta_global_changed:
                        self.meta_revision += 1
                        self._source_summary_cache = None
                    if not was_synced:
                        self._source_summary_cache = None
                    self._has_synced_once = True
                    self.last_scan_ms = round(elapsed_ms, 1)
                    self.last_scan_ts = time.time()
            except Exception:
                self._existing_files = None
                raise
            finally:
                if con is not None:
                    con.close()

            return {
                "parsedFiles": parsed_count,
                "removedFiles": len(removed),
                "totalFiles": total_files,
                "totalCalls": total_calls,
                "scanMs": self.last_scan_ms,
                "t3Detected": t3_detected,
            }

    def _upsert_file_result(self, con: sqlite3.Connection, res: ParsedFileResult) -> bool:
        """Upsert parsed file data, returning True ONLY if semantic DB content actually changed."""
        all_sessions = ([res.session] if res.session is not None else []) + list(res.extra_sessions)
        sess_by_pk: dict[tuple[str, str], tuple[Any, ...]] = {}
        for s in all_sessions:
            sess_by_pk[(s.platform, s.session_id)] = (
                s.platform,
                s.session_id,
                s.title,
                s.client,
                s.cwd,
                s.originator,
                float(s.updated_ts),
                s.extra_tag,
                s.parent_session_id,
                s.role_label,
            )
        new_sess_cmp = [sess_by_pk[k] for k in sorted(sess_by_pk.keys())]

        insert_call_rows: list[tuple[Any, ...]] = []
        call_cmp_by_pk: dict[tuple[str, str], tuple[Any, ...]] = {}
        for c in res.calls:
            cost, saved = compute_cost_and_savings(
                c.model_raw,
                c.uncached_input,
                c.cache_read_tokens,
                c.cache_write_tokens,
                c.output_tokens,
                native_cost_usd=c.native_cost_usd,
            )
            dur_v = float(c.duration_sec) if c.duration_sec is not None else None
            ttft_v = float(c.ttft_sec) if c.ttft_sec is not None else None
            dec_v = float(c.decode_sec) if c.decode_sec is not None else None
            thk_v = float(c.thinking_sec) if c.thinking_sec is not None else None
            err_i = 1 if c.is_error else 0
            ret_i = 1 if c.is_retry else 0
            cmp_i = 1 if c.is_compaction else 0
            nat_i = 1 if c.has_native_timing else 0
            rcnt_i = int(c.retry_count or 0)
            insert_call_rows.append(
                (
                    c.platform,
                    c.session_id,
                    c.call_id,
                    res.file_path,
                    float(c.ts),
                    c.model_raw,
                    c.model_display,
                    c.model_sub,
                    c.client,
                    int(c.uncached_input),
                    int(c.cache_read_tokens),
                    int(c.cache_write_tokens),
                    int(c.output_tokens),
                    int(c.reasoning_tokens),
                    int(c.total_input),
                    int(c.total_tokens),
                    float(cost),
                    float(saved),
                    dur_v,
                    ttft_v,
                    float(c.tool_sec),
                    float(c.gap_sec),
                    c.cmd,
                    err_i,
                    ret_i,
                    cmp_i,
                    nat_i,
                    int(c.turn_index),
                    rcnt_i,
                    dec_v,
                    thk_v,
                )
            )
            call_cmp_by_pk[(c.platform, c.call_id)] = (
                c.platform,
                c.session_id,
                c.call_id,
                float(c.ts),
                c.model_raw,
                c.model_display,
                c.model_sub,
                c.client,
                int(c.uncached_input),
                int(c.cache_read_tokens),
                int(c.cache_write_tokens),
                int(c.output_tokens),
                int(c.reasoning_tokens),
                int(c.total_input),
                int(c.total_tokens),
                float(cost),
                float(saved),
                dur_v,
                ttft_v,
                float(c.tool_sec),
                float(c.gap_sec),
                c.cmd,
                err_i,
                ret_i,
                cmp_i,
                nat_i,
                int(c.turn_index),
                rcnt_i,
                dec_v,
                thk_v,
            )
        new_calls_cmp = [call_cmp_by_pk[k] for k in sorted(call_cmp_by_pk.keys())]
        new_meta = (
            int(res.error_count),
            int(res.checkpoint_count),
            res.rate_limit_json,
            float(res.rate_limit_ts),
        )

        old_meta_row = con.execute(
            "SELECT error_count, checkpoint_count, rate_limit_json, rate_limit_ts "
            "FROM indexed_files WHERE file_path = ?",
            (res.file_path,),
        ).fetchone()
        if old_meta_row is not None:
            old_meta = (
                int(old_meta_row[0]),
                int(old_meta_row[1]),
                old_meta_row[2],
                float(old_meta_row[3]),
            )
            if old_meta == new_meta:
                old_sess_cmp = [
                    tuple(r)
                    for r in con.execute(
                        """
                        SELECT platform, session_id, title, client, cwd, originator,
                               updated_ts, extra_tag, parent_session_id, role_label
                        FROM sessions WHERE file_path = ?
                        ORDER BY platform, session_id
                        """,
                        (res.file_path,),
                    ).fetchall()
                ]
                if old_sess_cmp == new_sess_cmp:
                    old_calls_cmp = [
                        tuple(r)
                        for r in con.execute(
                            """
                            SELECT platform, session_id, call_id, ts,
                                   model_raw, model_display, model_sub, client,
                                   uncached_input, cache_read, cache_write, output_tokens, reasoning_tokens,
                                   total_input, total_tokens, cost_usd, saved_usd,
                                   duration_sec, ttft_sec, tool_sec, gap_sec,
                                   cmd, is_error, is_retry, is_compaction, has_native_timing, turn_index,
                                   retry_count, decode_sec, thinking_sec
                            FROM calls WHERE file_path = ?
                            ORDER BY platform, call_id
                            """,
                            (res.file_path,),
                        ).fetchall()
                    ]
                    if old_calls_cmp == new_calls_cmp:
                        con.execute(
                            "UPDATE indexed_files SET mtime_ns = ?, size_bytes = ? WHERE file_path = ?",
                            (res.mtime_ns, res.size_bytes, res.file_path),
                        )
                        return False

        con.execute("DELETE FROM calls WHERE file_path = ?", (res.file_path,))
        con.execute("DELETE FROM sessions WHERE file_path = ?", (res.file_path,))
        con.execute(
            """
            INSERT OR REPLACE INTO indexed_files
            (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                res.file_path,
                res.platform,
                res.mtime_ns,
                res.size_bytes,
                res.error_count,
                res.checkpoint_count,
                res.rate_limit_json,
                res.rate_limit_ts,
            ),
        )
        for s in all_sessions:
            con.execute(
                """
                INSERT OR REPLACE INTO sessions
                (platform, session_id, file_path, title, client, cwd, originator, updated_ts, extra_tag, parent_session_id, role_label)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    s.platform,
                    s.session_id,
                    res.file_path,
                    s.title,
                    s.client,
                    s.cwd,
                    s.originator,
                    s.updated_ts,
                    s.extra_tag,
                    s.parent_session_id,
                    s.role_label,
                ),
            )

        if insert_call_rows:
            con.executemany(
                """
                INSERT OR REPLACE INTO calls (
                    platform, session_id, call_id, file_path, ts,
                    model_raw, model_display, model_sub, client,
                    uncached_input, cache_read, cache_write, output_tokens, reasoning_tokens,
                    total_input, total_tokens, cost_usd, saved_usd,
                    duration_sec, ttft_sec, tool_sec, gap_sec,
                    cmd, is_error, is_retry, is_compaction, has_native_timing, turn_index,
                    retry_count, decode_sec, thinking_sec
                ) VALUES (
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?
                )
                """,
                insert_call_rows,
            )
        if old_meta_row is None and res.file_path.startswith("codex-bridge:") and not new_calls_cmp and not new_sess_cmp:
            return False
        return True

    def codex_hist_file_sig(self) -> tuple[tuple[str, int, int], ...]:
        cdx_root = self.codex_root or default_codex_home()
        parts: list[tuple[str, int, int]] = []
        for fname in ("state_5.sqlite", "state_5.sqlite-wal"):
            p = cdx_root / fname
            try:
                st = p.stat()
                parts.append((fname, st.st_mtime_ns, st.st_size))
            except OSError:
                parts.append((fname, 0, 0))
        return tuple(parts)

    def claude_hist_file_sig(self) -> tuple[tuple[str, int, int], ...]:
        parts: list[tuple[str, int, int]] = []
        for cr in claude_config_roots(self.claude_root):
            p = cr / "stats-cache.json"
            try:
                st = p.stat()
                parts.append((str(p), st.st_mtime_ns, st.st_size))
            except OSError:
                parts.append((str(p), 0, 0))
        return tuple(parts)

    def get_cached_annual_activity(
        self,
        key: tuple[Any, ...],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool] | None:
        with self._mem_cache_lock:
            hit = self._annual_activity_cache.get(key)
            if hit is not None:
                self._annual_activity_cache.move_to_end(key)
            return hit

    def put_cached_annual_activity(
        self,
        key: tuple[Any, ...],
        value: tuple[list[dict[str, Any]], list[dict[str, Any]], bool],
    ) -> None:
        with self._mem_cache_lock:
            self._annual_activity_cache[key] = value
            self._annual_activity_cache.move_to_end(key)
            while len(self._annual_activity_cache) > 8:
                self._annual_activity_cache.popitem(last=False)

    set_cached_annual_activity = put_cached_annual_activity

    def get_codex_historical_daily_tokens(self, existing_session_ids: set[str]) -> dict[tuple[int, int, int], int]:
        """Cached zero-side-effect read of pruned Codex historical daily tokens (decoupled from non-Codex revisions)."""
        with self._mem_cache_lock:
            cdx_rev = self.platform_revisions.get("Codex", 0)
            discovered = set(self._discovered_codex_paths)
        sig_key = (
            cdx_rev,
            len(existing_session_ids),
            self.codex_hist_file_sig(),
        )
        with self._mem_cache_lock:
            if self._codex_hist_cache is not None and self._codex_hist_cache[0] == sig_key:
                return self._codex_hist_cache[1]
        res = load_codex_historical_daily_tokens(
            existing_session_ids,
            root=self.codex_root,
            discovered_paths=discovered,
        )
        with self._mem_cache_lock:
            self._codex_hist_cache = (sig_key, res)
        return res

    def get_claude_historical_daily_tokens(self) -> dict[tuple[int, int, int], int]:
        """Cached read of Claude Code `stats-cache.json` historical daily tokens (decoupled from SQLite revision)."""
        sig_key = self.claude_hist_file_sig()
        with self._mem_cache_lock:
            if self._claude_hist_cache is not None and self._claude_hist_cache[0] == sig_key:
                return self._claude_hist_cache[1]
        res = load_claude_historical_daily_tokens(root=self.claude_root)
        with self._mem_cache_lock:
            self._claude_hist_cache = (sig_key, res)
        return res

    def get_latest_codex_rate_limits(self, con: sqlite3.Connection | None = None) -> tuple[dict[str, Any] | None, float]:
        if con is not None:
            try:
                row = con.execute(
                    """
                    SELECT rate_limit_json, rate_limit_ts FROM indexed_files
                    WHERE platform = 'Codex' AND rate_limit_json IS NOT NULL
                    ORDER BY rate_limit_ts DESC LIMIT 1
                    """
                ).fetchone()
                if not row:
                    return None, 0.0
                return json.loads(row["rate_limit_json"]), float(row["rate_limit_ts"])
            except Exception:
                return None, 0.0
        own = self._connect(readonly=True)
        try:
            return self.get_latest_codex_rate_limits(con=own)
        finally:
            own.close()

    def get_source_summary(self, con: sqlite3.Connection | None = None) -> tuple[dict[str, bool], list[dict[str, Any]]]:
        """Return installed booleans + per-platform discovery metadata (revision-cached, zero sync-lock blocking)."""
        zstd_avail = has_zstd_decoder()
        with self._mem_cache_lock:
            cache_key = (
                self._has_synced_once,
                self.revision,
                self.meta_revision,
                self.t3_detected,
                self._unindexed_codex_zst_count,
                zstd_avail,
            )
            cached = self._source_summary_cache
            if cached is not None and cached[0] == cache_key:
                return dict(cached[1]), [dict(s) for s in cached[2]]
            unindexed_zst = self._unindexed_codex_zst_count
            t3_det = self.t3_detected

        def _query(c: sqlite3.Connection) -> tuple[dict[str, int], dict[str, int], int]:
            f_counts = {
                r["platform"]: int(r["cnt"])
                for r in c.execute(
                    """
                    SELECT platform, COUNT(*) AS cnt FROM indexed_files
                    WHERE platform != ?
                      AND (
                          file_path NOT LIKE 'codex-bridge:%'
                          OR file_path IN (SELECT DISTINCT file_path FROM calls WHERE platform = 'Codex')
                      )
                    GROUP BY platform
                    """,
                    (_META_PLATFORM,),
                )
            }
            c_counts = {
                r["platform"]: int(r["cnt"])
                for r in c.execute("SELECT platform, COUNT(*) AS cnt FROM calls GROUP BY platform")
            }
            t3_calls = c.execute("SELECT COUNT(*) FROM calls WHERE client = 't3'").fetchone()[0]
            return f_counts, c_counts, int(t3_calls)

        if con is not None:
            f_counts, c_counts, t3_calls = _query(con)
        else:
            own = self._connect(readonly=True)
            try:
                f_counts, c_counts, t3_calls = _query(own)
            finally:
                own.close()

        resolved_paths = {
            "Antigravity": _format_display_path((self.agy_root or default_agy_root()) / "brain"),
            "Claude Code": _format_display_path((self.claude_root or default_claude_root()) / "projects"),
            "Codex": _format_display_path((self.codex_root or default_codex_home()) / "sessions"),
            "Pi": _format_display_path(default_pi_sessions_dir(self.pi_root)),
        }
        installed: dict[str, bool] = {}
        sources: list[dict[str, Any]] = []
        for h in HARNESS_REGISTRY:
            pid = h["id"]
            fc = f_counts.get(pid, 0)
            cc = c_counts.get(pid, 0)
            det = cc > 0 or fc > 0
            installed[pid] = cc > 0
            if cc > 0:
                status_txt = f"已索引 {fc} 文件 · {cc:,} 次调用"
            elif fc > 0:
                status_txt = f"已发现 {fc} 文件 · 0 次有效调用"
            else:
                status_txt = "本机未检测到日志"
            if pid == "Codex" and unindexed_zst > 0 and not zstd_avail:
                det = True
                if cc > 0 or fc > 0:
                    status_txt += f" · 另有 {unindexed_zst} 个 .zst 归档（装 zstd 或 Python 3.14+ 可解）"
                else:
                    status_txt = f"已发现 {unindexed_zst} 个 .zst 归档（装 zstd 或 Python 3.14+ 可解）"
            sources.append(
                {
                    "id": pid,
                    "short": h["short"],
                    "path": resolved_paths.get(pid, h["path"]),
                    "colKey": h["colKey"],
                    "txKey": h["txKey"],
                    "detected": det,
                    "fileCount": fc,
                    "callCount": cc,
                    "status": status_txt,
                }
            )
        installed["T3"] = bool(t3_det and t3_calls > 0)

        with self._mem_cache_lock:
            cur_key = (
                self._has_synced_once,
                self.revision,
                self.meta_revision,
                self.t3_detected,
                self._unindexed_codex_zst_count,
                zstd_avail,
            )
            if cur_key == cache_key:
                self._source_summary_cache = (
                    cache_key,
                    dict(installed),
                    [dict(s) for s in sources],
                )
        return installed, sources
