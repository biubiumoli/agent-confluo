"""Incremental read-only telemetry SQLite cache for Agent Confluo.

Stores normalized CallEvents and SessionMeta under ~/.cache/agent-confluo/index.sqlite
(keyed by file_path, mtime_ns, size_bytes) so 1.7+ GB of local logs refresh in <50ms warm.
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import datetime
from functools import lru_cache
import hashlib
import json
import os
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .paths import default_cache_dir
from .models import HARNESS_REGISTRY, ParsedFileResult
from .otlp_receiver import load_claude_otel_timings
from .parsers import (
    T3LoadResult,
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
    default_cursor_vscdb_paths,
    parse_cursor_vscdb,
    parse_t3_grok_build_db,
    load_t3_session_map,
    load_t3_session_state,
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
    jsonl_boundary_fingerprint,
    parse_ts,
    sqlite_header_change_counter,
    scandir_safe_regular_files,
)
from .parsers.cursor_store import StoreReader, safe_child, sdk_indexes, sdk_runs, store_agent_id
from .parsers.dsh import default_dsh_sessions_dir, discover_dsh_files, parse_dsh_file, parse_dsh_sqlite
from .parsers.grok_build import (
    cursor_ownership, desktop_files, load_grok_otel_timings, parse_cursor_account, parse_cursor_hooks,
    parse_grok_cli, parse_sdk_index, provider_files,
)
from .parsers.pi_agent import default_pi_sessions_dir
from .parsers.skydive import default_skydive_activity_db, discover_skydive_dbs
from .parsers.t3_code import candidate_t3_db_paths, t3_db_paths_signature
from .pricing import compute_cost_and_savings


@lru_cache(maxsize=4096)
def _clean_cached_title(raw: str) -> str:
    return clean_title(raw, fallback="")


SCHEMA_VERSION = 20
_APP_ID = 0x4143464C  # 'ACFL' — Agent Confluo SQLite application_id
_OWNED_TABLES = frozenset({"indexed_files", "sessions", "calls"})
_META_PLATFORM = "_meta"
_META_CLAUDE_OTEL = "__meta__:claude_otel"
_META_PI_SIDECARS = "__meta__:pi_sidecars"
_META_AUX_SIG = "__meta__:aux_sig"
_META_T3_RECONCILE = "__meta__:t3_reconcile"
_META_DB_GEN = "__meta__:db_generation"
_T3_RECONCILE_VER = 1
_T3_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_SIDECAR_HASH_WINDOW = 65_536
_SIDECAR_METADATA_FASTPATH_MIN_BYTES = 262_144  # Skip full SHA-256 on unchanged sidecars > 256 KiB
_SIDECAR_MAX_TRACKED_SIDS = 500
_TAIL_PARSE_CACHE_MAX = 32
_ORIG_PARSE_CODEX_FILE = parse_codex_file
_ORIG_PARSE_CLAUDE_FILE = parse_claude_file
_ORIG_PARSE_PI_FILE = parse_pi_file
_DB_WRITE_SEQ_LOCK = threading.Lock()
_DB_WRITE_SEQ: OrderedDict[str, int] = OrderedDict()
_DB_WRITE_SEQ_MAX = 64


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
        dsh_sessions_dir: Path | None = None,
        t3_db_paths: list[Path] | None = None,
        cursor_vscdb_paths: list[Path] | None = None,
        t3_provider_log_dirs: list[Path] | None = None,
        cursor_sdk_store_roots: list[Path] | None = None,
        grok_cli_roots: list[Path] | None = None,
        cursor_log_roots: list[Path] | None = None,
        t3_cursor_cache_paths: list[Path] | None = None,
        cursor_hooks_file: Path | None = None,
        cursor_desktop_roots: list[Path] | None = None,
        cursor_hook_events_path: Path | None = None,
        cursor_account_usage_path: Path | None = None,
        skydive_root: Path | None = None,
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
        self._db_path_key: str = os.path.normcase(os.path.realpath(str(self.db_path)))
        self.quota_cache_path = self.cache_dir / "quota_cache.json"
        self.claude_otel_path = self.cache_dir / "claude_otel_timings.jsonl"

        self.agy_root = agy_root
        self.codex_root = codex_root
        self.claude_root = claude_root
        self.pi_root = pi_root
        self.dsh_sessions_dir = dsh_sessions_dir or (
            default_dsh_sessions_dir() if t3_db_paths is None and codex_root is None
            else self.cache_dir / "dsh-sessions"
        )
        self._dsh_db_ids = set()
        self._dsh_ids = {}
        self._dsh_shadowed = {}
        self._dsh_missing = 0
        self.t3_db_paths = t3_db_paths
        if t3_cursor_cache_paths is None:
            candidates = t3_db_paths if t3_db_paths is not None else candidate_t3_db_paths()
            t3_cursor_cache_paths = list(dict.fromkeys(
                p.parent.parent / "caches/cursor.json" for p in candidates if p.parent.name == "userdata"
            ))
        self.t3_cursor_cache_paths = t3_cursor_cache_paths
        if cursor_vscdb_paths is None:
            cursor_vscdb_paths = default_cursor_vscdb_paths() if t3_db_paths is None and codex_root is None else []
        self.cursor_vscdb_paths = cursor_vscdb_paths
        self.grok_otel_path = self.cache_dir / "grok_otel_timings.jsonl"
        self.t3_provider_log_dirs = t3_provider_log_dirs
        if t3_db_paths is None and codex_root is None:
            if cursor_sdk_store_roots is None:
                cursor_sdk_store_roots = [Path.home() / ".cursor/projects"]
            if grok_cli_roots is None:
                grok_cli_roots = [Path.home() / ".grok"]
                if os.getenv("GROK_HOME"):
                    grok_cli_roots.append(Path(os.environ["GROK_HOME"]).expanduser())
            if cursor_log_roots is None:
                cursor_log_roots = [default_cursor_vscdb_paths()[0].parents[2] / "logs"]
        else:
            cursor_hooks_file = cursor_hooks_file or self.cache_dir / "cursor_hooks.json"
            cursor_desktop_roots = cursor_desktop_roots or []
        self.cursor_sdk_store_roots = cursor_sdk_store_roots or []
        self.grok_cli_roots = grok_cli_roots or []
        self.cursor_hooks_file = cursor_hooks_file or Path.home() / ".cursor/hooks.json"
        self.cursor_desktop_roots = cursor_desktop_roots
        self.cursor_log_roots = cursor_log_roots or []
        self.cursor_hook_events_path = cursor_hook_events_path or self.cache_dir / "cursor_hook_events.jsonl"
        self.cursor_account_usage_path = cursor_account_usage_path or self.cache_dir / "cursor_account_usage.json"
        self.cursor_quota_path = self.cache_dir / "cursor_quota_cache.json"
        self._cursor_owners = {}
        self._sdk_runs = {}
        self._store_agents = {}
        self._empty_grok_stamps: dict[str, int] = {}
        self._grok_windows: dict[str, list[tuple[str, float, float]]] = {}
        # Keep isolated test stores hermetically sealed from host Skydive DB unless explicitly set
        if skydive_root is not None:
            self.skydive_root: Path | None = skydive_root
        elif codex_root is not None:
            self.skydive_root = codex_root / "_skydive_disabled"
        else:
            self.skydive_root = None

        self._sync_lock = threading.RLock()
        self._mem_cache_lock = threading.RLock()
        self._reset_title_maps()
        self._inproc_write_inflight = False
        self._inproc_write_done = threading.Event()
        self._inproc_write_done.set()
        self._skydive_sig: tuple[tuple[str, int, int, bytes], ...] | None = None
        self._cursor_quota_sig = None
        self._cursor_files_sig = None
        self.last_scan_ms: float = 0.0
        self.last_scan_ts: float = 0.0
        self.revision: int = 0
        self.platform_revisions: dict[str, int] = {h["id"]: 0 for h in HARNESS_REGISTRY}
        self.meta_revision: int = 0
        self.aux_revision: int = 0
        self.db_epoch: int = 0
        self._dim_rev_floor: int = 0
        self.client_revisions: dict[str, int] = {"all": 0, "native": 0, "t3": 0}
        self.platform_client_revisions: dict[tuple[str, str], int] = {}
        self._pf_dim_floor: dict[tuple[str, str], int] = {}
        self.model_client_revisions: dict[tuple[str, str, str], int] = {}
        self._db_file_id: tuple[int, int] | None = None
        self.t3_detected: bool = False
        self._has_synced_once: bool = False
        self._known_installed_pfs: set[str] | None = None
        self._aux_sig: tuple[tuple[str, int, int, bytes], ...] | None = None
        self._last_degraded_aux_sig: tuple[tuple[str, int, int, bytes], ...] | None = None
        self._last_reconciled_t3_digest: str = ""
        self._cached_t3_detected: bool = False
        self._cached_t3_map: dict[str, str] | None = None
        self._cached_t3_state: T3LoadResult | None = None
        self._cached_t3_authoritative: bool = True
        self._cached_t3_failed: bool = False
        self._codex_hist_cache: tuple[tuple[Any, ...], dict[tuple[int, int, int], int]] | None = None
        self._claude_hist_cache: tuple[tuple[Any, ...], dict[tuple[int, int, int], int]] | None = None
        self._annual_activity_cache: OrderedDict[
            tuple[Any, ...], tuple[list[dict[str, Any]], list[dict[str, Any]], bool]
        ] = OrderedDict()
        self._window_parts: OrderedDict[tuple[Any, ...], tuple[Any, int]] = OrderedDict()
        self._window_part_bytes = 0
        self._annual_pf_sql_cache: OrderedDict[tuple[str, str, str, int, int], dict[tuple[int, int, int], int]] = OrderedDict()
        self._codex_sids_cache: tuple[tuple[int, int], set[str]] | None = None
        self._archive_hist_epoch: int = 0
        self._archive_hist_cache: tuple[tuple[Any, ...], list[dict[str, Any]]] | None = None
        self._turns_ver_cache: dict[tuple[str, str], str] = {}
        self._turns_ver_sig: tuple[int, Any] | None = None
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
        self._tail_parse_cache: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._last_db_gen: int = 0
        self._last_db_sig: tuple[bytes, int, int, int, int, bytes, int] | None = None
        self._init_db()

    def _reset_title_maps(self) -> None:
        # Replace, never mutate, baselines a sync may already be comparing.
        with self._mem_cache_lock:
            self._last_synced_agy_titles: dict[str, str] = {}
            self._last_synced_codex_titles: dict[str, str] = {}
            self._last_synced_codex_parents: dict[str, str] = {}

    def close(self) -> None:
        """Release in-memory caches cleanly and run a best-effort passive WAL checkpoint."""
        with self._sync_lock:
            self.clear_window_parts()
            self._reset_title_maps()
            self._tail_parse_cache.clear()
            try:
                wal_path = self.db_path.with_name(f"{self.db_path.name}-wal")
                if self.db_path.exists() and not self.db_path.is_symlink() and wal_path.exists() and wal_path.stat().st_size > 0:
                    con = sqlite3.connect(str(self.db_path), timeout=1.0)
                    try:
                        con.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    finally:
                        con.close()
            except Exception:
                pass
        with self._mem_cache_lock:
            self._annual_activity_cache.clear()
            self._annual_pf_sql_cache.clear()
            self._codex_sids_cache = None
            self._archive_hist_cache = None
            self._turns_ver_cache.clear()
            self._turns_ver_sig = None
            self._source_summary_cache = None
            self._codex_hist_cache = None
            self._claude_hist_cache = None

    def _connect(self, *, readonly: bool = False) -> sqlite3.Connection:
        if self.db_path.is_symlink():
            raise RuntimeError(f"Refusing to open symlinked cache database: {self.db_path}")
        con = sqlite3.connect(str(self.db_path), timeout=15.0)
        if hasattr(con, "setconfig") and hasattr(sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE"):
            try:
                con.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
            except Exception:
                pass
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA busy_timeout=15000")
        con.execute("PRAGMA cache_size=-16000")
        con.execute("PRAGMA temp_store=MEMORY")
        if readonly:
            con.execute("PRAGMA query_only=ON")
        else:
            con.execute("PRAGMA synchronous=NORMAL")
        return con

    def _current_db_file_id(self) -> tuple[int, int] | None:
        try:
            st = self.db_path.stat()
            return (int(st.st_dev), int(st.st_ino))
        except OSError:
            return None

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
                cur_ver = int(con.execute("PRAGMA user_version").fetchone()[0])
                needs_reset = cur_ver != SCHEMA_VERSION
                needs_ddl = needs_reset or not _OWNED_TABLES.issubset(existing_tables)

                ddl_stmts: list[str] = []
                if needs_reset:
                    ddl_stmts.extend(
                        [
                            "DROP TABLE IF EXISTS calls",
                            "DROP TABLE IF EXISTS sessions",
                            "DROP TABLE IF EXISTS indexed_files",
                        ]
                    )
                ddl_stmts.extend(
                    [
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
                        )
                        """,
                        """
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
                        )
                        """,
                        """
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
                            error_kind TEXT NOT NULL DEFAULT '',
                            error_summary TEXT NOT NULL DEFAULT '',
                            dedup_key TEXT NOT NULL DEFAULT '',
                            dedup_rank INTEGER NOT NULL DEFAULT 0,
                            PRIMARY KEY (platform, call_id)
                        )
                        """,
                        "CREATE INDEX IF NOT EXISTS idx_sessions_file ON sessions(file_path)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_ts_turn ON calls(ts, turn_index)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_pf_ts ON calls(platform, ts)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_pf_ts_turn ON calls(platform, ts, turn_index)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_client_ts_turn ON calls(client, ts, turn_index)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_pf_client_ts ON calls(platform, client, ts)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_file ON calls(file_path)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_sess ON calls(platform, session_id, turn_index)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_pf_sess_ts_turn ON calls(platform, session_id, ts, turn_index)",
                        "CREATE INDEX IF NOT EXISTS idx_calls_dedup ON calls(platform, dedup_key) WHERE dedup_key != ''",
                        "CREATE INDEX IF NOT EXISTS idx_indexed_files_pf_mtime ON indexed_files(platform, mtime_ns)",
                        "CREATE INDEX IF NOT EXISTS idx_indexed_files_pf_rl ON indexed_files(platform, rate_limit_ts DESC) WHERE rate_limit_json IS NOT NULL",
                    ]
                )

                # Execute all schema drops, table/index creations, and PRAGMA user_version atomically
                # inside ONE BEGIN IMMEDIATE ... COMMIT transaction (zero executescript() auto-commits!).
                prev_iso = con.isolation_level
                con.isolation_level = None
                try:
                    con.execute("BEGIN IMMEDIATE")
                    try:
                        for stmt in ddl_stmts:
                            con.execute(stmt)
                        if needs_reset:
                            con.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
                        con.execute("COMMIT")
                    except Exception:
                        if con.in_transaction:
                            try:
                                con.execute("ROLLBACK")
                            except Exception:
                                pass
                        raise
                finally:
                    con.isolation_level = prev_iso

                row_gen = con.execute(
                    "SELECT mtime_ns FROM indexed_files WHERE file_path = ?",
                    (_META_DB_GEN,),
                ).fetchone()
                init_db_gen = int(row_gen[0]) if row_gen is not None else 0
                cur_fid = self._current_db_file_id()
                with self._mem_cache_lock:
                    self._last_db_gen = init_db_gen
                    self._db_file_id = cur_fid
                    if needs_ddl or self.db_epoch == 0:
                        self.db_epoch += 1
                        self.clear_window_parts()
                try:
                    os.chmod(self.db_path, 0o600)
                except OSError:
                    pass
            finally:
                con.close()

    def _aux_metadata_signature(
        self, skydive_sig: tuple[tuple[str, int, int, bytes], ...] | None = None,
    ) -> tuple[tuple[str, int, int, bytes], ...]:
        """Lightweight (mtime_ns, size, sqlite_change_counter) signature of external title/parent/T3/Skydive metadata files."""
        agy_root = self.agy_root or default_agy_root()
        cdx_root = self.codex_root or default_codex_home()
        dbs = [agy_root / "conversation_summaries.db", cdx_root / "state_5.sqlite"]
        dbs.extend(self.t3_db_paths if self.t3_db_paths is not None else candidate_t3_db_paths())
        files = [cdx_root / "session_index.jsonl"]
        files.extend(p for p in self.t3_cursor_cache_paths if is_safe_regular_file(p) and not p.parent.is_symlink())
        if skydive_sig is None:
            skydive_sig = self._skydive_metadata_signature()
        return self._metadata_signature(dbs, files) + skydive_sig

    def _skydive_metadata_signature(self) -> tuple[tuple[str, int, int, bytes], ...]:
        dbs = list(discover_skydive_dbs(self.skydive_root))
        sky_act = default_skydive_activity_db(self.skydive_root)
        if sky_act is not None:
            dbs.append(sky_act)
        return self._metadata_signature(dbs, [])

    @staticmethod
    def _metadata_signature(dbs: list[Path], files: list[Path]) -> tuple[tuple[str, int, int, bytes], ...]:
        sig: list[tuple[str, int, int, bytes]] = []
        for db in dbs:
            files.extend((db, db.with_name(db.name + "-wal"), db.with_name(db.name + "-journal")))
        for p in files:
            try:
                st = p.stat()
                if p.name.endswith(("-wal", "-journal")) and not st.st_size:
                    continue
                if p.name.endswith("-wal"):
                    shm = p.with_name(p.name[:-4] + "-shm")
                    try:
                        present = int(shm.stat().st_size > 0)
                    except OSError:
                        present = 0
                    sig.append((str(shm), 0, present, b""))
                chg = sqlite_header_change_counter(p) if p.suffix in (".sqlite", ".sqlite3", ".db") else b""
                sig.append((str(p), st.st_mtime_ns, st.st_size, chg))
            except OSError:
                continue
        return tuple(sig)

    def _bump_inproc_db_write_seq(self) -> int:
        with _DB_WRITE_SEQ_LOCK:
            nxt = _DB_WRITE_SEQ.get(self._db_path_key, 0) + 1
            _DB_WRITE_SEQ[self._db_path_key] = nxt
            _DB_WRITE_SEQ.move_to_end(self._db_path_key)
            while len(_DB_WRITE_SEQ) > _DB_WRITE_SEQ_MAX:
                _DB_WRITE_SEQ.popitem(last=False)
            return nxt

    def _get_inproc_db_write_seq(self) -> int:
        with _DB_WRITE_SEQ_LOCK:
            return _DB_WRITE_SEQ.get(self._db_path_key, 0)

    def _db_external_sig(self) -> tuple[bytes, int, int, int, int, bytes, int]:
        """Stat + SQLite header change-counter + WAL signature (zero persistent handles).

        Empty 0-byte `-wal` files created transiently by read-only WAL transactions carry
        zero WAL frames and are normalized identically to an absent `-wal` file so reader
        timestamps never invalidate `turnsVer` or warm sync caches.
        """
        chg = sqlite_header_change_counter(self.db_path)
        try:
            st = self.db_path.stat()
            db_m, db_s = st.st_mtime_ns, st.st_size
        except OSError:
            db_m, db_s = 0, 0
        wal_path = self.db_path.with_name(f"{self.db_path.name}-wal")
        wal_m, wal_s, wal_hdr = 0, 0, b""
        try:
            wst = wal_path.stat()
            if wst.st_size > 0:
                wal_m, wal_s = wst.st_mtime_ns, wst.st_size
                with wal_path.open("rb") as wf:
                    wal_hdr = wf.read(32)
        except OSError:
            wal_m, wal_s, wal_hdr = 0, 0, b""
        return (chg, db_m, db_s, wal_m, wal_s, wal_hdr, self._get_inproc_db_write_seq())

    @staticmethod
    def _serialize_aux_sig(sig: tuple[tuple[str, int, int, bytes], ...]) -> str:
        """Canonical JSON representation of `_aux_metadata_signature()` for SQLite persistence."""
        return json.dumps(
            [[p, m, s, chg.hex()] for p, m, s, chg in sig],
            ensure_ascii=False,
            separators=(",", ":"),
        )

    @staticmethod
    def _t3_map_digest(mapping: dict[str, str]) -> str:
        h = hashlib.sha256()
        for k, v in sorted((str(k).lower(), str(v)) for k, v in mapping.items()):
            h.update(k.encode("utf-8"))
            h.update(b"\x00")
            h.update(v.encode("utf-8"))
            h.update(b"\n")
        return h.hexdigest()[:32]

    @staticmethod
    def _serialize_t3_reconcile_state(t3_res: T3LoadResult) -> str:
        """Canonical JSON digest of authoritative T3 attribution state (empty string if non-authoritative)."""
        if not t3_res.authoritative:
            return ""
        if not t3_res.db_present:
            return json.dumps({"v": _T3_RECONCILE_VER, "state": "absent"}, separators=(",", ":"))
        return json.dumps(
            {"v": _T3_RECONCILE_VER, "state": "ok", "digest": TelemetryStore._t3_map_digest(t3_res.mapping)},
            separators=(",", ":"),
        )

    def _resolve_t3_load(self) -> tuple[bool, dict[str, str], T3LoadResult, bool]:
        """Load T3 session state while protecting against transient read failures & degraded snapshots."""
        t3_res = load_t3_session_state(self.t3_db_paths)
        if t3_res.db_present and not t3_res.opened_ok:
            # Transient read failure: freeze existing cached state (never flip t3_detected -> False!)
            if self._cached_t3_map is not None:
                eff_det = bool(self._cached_t3_detected or True)
                eff_map = self._cached_t3_map
            else:
                eff_det = True
                eff_map = {}
            self._cached_t3_detected = eff_det
            self._cached_t3_state = t3_res
            self._cached_t3_authoritative = False
            self._cached_t3_failed = True
            return eff_det, eff_map, t3_res, True

        if t3_res.db_present and t3_res.opened_ok and not t3_res.authoritative:
            # Degraded read (e.g. immutable=1 skipping orphan -wal): additive merge only, never revoke!
            merged = dict(self._cached_t3_map or {})
            merged.update(t3_res.mapping)
            self._cached_t3_detected = True
            self._cached_t3_map = merged
            self._cached_t3_state = t3_res
            self._cached_t3_authoritative = False
            self._cached_t3_failed = False
            return True, merged, t3_res, False

        if not t3_res.db_present:
            self._cached_t3_detected = False
            self._cached_t3_map = {}
            self._cached_t3_state = t3_res
            self._cached_t3_authoritative = True
            self._cached_t3_failed = False
            return False, {}, t3_res, False

        # Clean authoritative read
        self._cached_t3_detected = True
        self._cached_t3_map = t3_res.mapping
        self._cached_t3_state = t3_res
        self._cached_t3_authoritative = True
        self._cached_t3_failed = False
        return True, t3_res.mapping, t3_res, False

    @staticmethod
    def _hash_file_content(path: Path, size: int) -> str:
        """Compute full streaming SHA-256 fingerprint of bytes [0:size] of a sidecar file."""
        if size <= 0:
            return ""
        h = hashlib.sha256()
        got = 0
        with path.open("rb") as f:
            rem = size
            while rem > 0:
                chunk = f.read(min(_SIDECAR_HASH_WINDOW, rem))
                if not chunk:
                    break
                h.update(chunk)
                got += len(chunk)
                rem -= len(chunk)
        if got != size:
            h.update(f":short:{got}:{size}".encode("ascii"))
        return f"full:{h.hexdigest()}"

    @staticmethod
    def _hash_file_prefix(path: Path, offset: int) -> str:
        """Compute full streaming SHA-256 fingerprint of bytes [0:offset] to verify monotonic sidecar appends."""
        if offset <= 0:
            return "empty"
        h = hashlib.sha256()
        try:
            with path.open("rb") as f:
                rem = offset
                got = 0
                while rem > 0:
                    chunk = f.read(min(_SIDECAR_HASH_WINDOW, rem))
                    if not chunk:
                        break
                    h.update(chunk)
                    got += len(chunk)
                    rem -= len(chunk)
            if got != offset:
                return ""
            return f"pfull:{h.hexdigest()}"
        except OSError:
            return ""

    @staticmethod
    def _hash_file_prefix_and_full(path: Path, prefix_offset: int, full_size: int) -> tuple[str, str]:
        """Compute `(prefix_hash(prefix_offset), full_hash(full_size))` in ONE streaming read pass."""
        if full_size <= 0:
            return "empty", ""
        h = hashlib.sha256()
        prefix_hex: str | None = "empty" if prefix_offset <= 0 else None
        got = 0
        try:
            with path.open("rb") as f:
                rem = full_size
                while rem > 0:
                    want = min(_SIDECAR_HASH_WINDOW, rem)
                    if prefix_hex is None and got < prefix_offset < got + want:
                        want = prefix_offset - got
                    chunk = f.read(want)
                    if not chunk:
                        break
                    h.update(chunk)
                    got += len(chunk)
                    rem -= len(chunk)
                    if prefix_hex is None and got == prefix_offset:
                        prefix_hex = f"pfull:{h.hexdigest()}"
        except OSError:
            return "", ""
        if got != full_size:
            h.update(f":short:{got}:{full_size}".encode("ascii"))
        return (prefix_hex or ""), f"full:{h.hexdigest()}"

    @staticmethod
    def _parse_otel_meta_row(row: tuple[int, int, str] | None) -> dict[str, Any]:
        if row is None:
            return {
                "mtime_ns": 0,
                "size": 0,
                "ino": 0,
                "ctime_ns": 0,
                "hash": "",
                "offset": 0,
                "prefix_hash": "empty",
                "sids": [],
                "unscoped": False,
            }
        mtime_ns, size_bytes, raw_json = row
        if raw_json:
            try:
                obj = json.loads(raw_json)
                if isinstance(obj, dict):
                    return {
                        "mtime_ns": int(mtime_ns),
                        "size": int(size_bytes),
                        "ino": int(obj.get("ino") or 0),
                        "ctime_ns": int(obj.get("ctime_ns") or 0),
                        "hash": str(obj.get("hash") or ""),
                        "offset": max(0, int(obj.get("offset") or 0)),
                        "prefix_hash": str(obj.get("prefix_hash") or ""),
                        "sids": [str(x) for x in (obj.get("sids") or []) if isinstance(x, str)],
                        "unscoped": bool(obj.get("unscoped", False)),
                    }
            except (ValueError, TypeError):
                pass
        return {
            "mtime_ns": int(mtime_ns),
            "size": int(size_bytes),
            "ino": 0,
            "ctime_ns": 0,
            "hash": "",
            "offset": 0,
            "prefix_hash": "",
            "sids": [],
            "unscoped": bool(size_bytes > 0),
        }

    @staticmethod
    def _parse_pi_meta_row(row: tuple[int, int, str] | None) -> dict[str, dict[str, Any]]:
        if row is None or not row[2]:
            return {}
        try:
            parsed = json.loads(row[2])
        except (ValueError, TypeError):
            return {}
        out: dict[str, dict[str, Any]] = {}
        if isinstance(parsed, dict):
            files_map = parsed.get("files")
            if isinstance(files_map, dict):
                for sp, info in files_map.items():
                    if not isinstance(sp, str) or not isinstance(info, dict):
                        continue
                    out[sp] = {
                        "mtime_ns": int(info.get("mtime_ns") or 0),
                        "size": int(info.get("size") or 0),
                        "ino": int(info.get("ino") or 0),
                        "ctime_ns": int(info.get("ctime_ns") or 0),
                        "hash": str(info.get("hash") or ""),
                        "offset": max(0, int(info.get("offset") or 0)),
                        "prefix_hash": str(info.get("prefix_hash") or ""),
                        "file_sid": str(info.get("file_sid") or ""),
                        "sids": [str(x) for x in (info.get("sids") or []) if isinstance(x, str)],
                        "unscoped": bool(info.get("unscoped", False)),
                    }
            return out
        if isinstance(parsed, list):
            for item in parsed:
                if isinstance(item, list) and len(item) >= 3:
                    sp = str(item[0])
                    sz = int(item[2] or 0)
                    out[sp] = {
                        "mtime_ns": int(item[1] or 0),
                        "size": sz,
                        "ino": 0,
                        "ctime_ns": 0,
                        "hash": "",
                        "offset": 0,
                        "prefix_hash": "",
                        "file_sid": "",
                        "sids": [],
                        "unscoped": bool(sz > 0),
                    }
        return out

    @staticmethod
    def _load_index_snapshot(
        con: sqlite3.Connection,
    ) -> tuple[dict[str, tuple[str, int, int]], dict[str, tuple[int, int, str]], int]:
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
        gen_row = meta_rows.get(_META_DB_GEN)
        db_gen = int(gen_row[0]) if gen_row is not None else 0
        return existing, meta_rows, db_gen

    @staticmethod
    def _scan_claude_otel_file(
        path: Path,
        start_offset: int,
        max_end: int,
    ) -> tuple[set[str], list[float], int, bool] | None:
        """Scan Claude OTLP JSONL bytes in [start_offset, max_end), advancing offset strictly past valid '\\n'-terminated JSON lines."""
        if max_end <= start_offset:
            return set(), [], start_offset, False
        sids: set[str] = set()
        unscoped_ts: list[float] = []
        had_unscoped = False
        last_good = start_offset
        cur_off = start_offset
        try:
            with path.open("rb") as f:
                if start_offset > 0:
                    f.seek(start_offset)
                while cur_off < max_end:
                    line = f.readline(max_end - cur_off)
                    if not line:
                        break
                    cur_off += len(line)
                    has_nl = line.endswith(b"\n")
                    stripped = line.strip()
                    if not stripped:
                        continue
                    try:
                        obj = json.loads(stripped.decode("utf-8"))
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if not isinstance(obj, dict):
                        continue
                    sid = str(obj.get("session_id") or "").strip()
                    if sid:
                        sids.add(sid)
                    else:
                        had_unscoped = True
                        unscoped_ts.append(parse_ts(obj.get("ts")))
                    if has_nl:
                        last_good = cur_off
        except OSError:
            return None
        return sids, unscoped_ts, last_good, had_unscoped

    @staticmethod
    def _scan_pi_sidecar_file(
        path: Path,
        start_offset: int,
        max_end: int,
        *,
        init_file_sid: str = "",
    ) -> tuple[set[str], list[float], int, bool, str] | None:
        """Scan Pi timing sidecar bytes in [start_offset, max_end), advancing offset strictly past valid '\\n'-terminated JSON lines."""
        if max_end <= start_offset:
            return set(), [], start_offset, False, init_file_sid
        sids: set[str] = set()
        unscoped_ts: list[float] = []
        had_unscoped = False
        file_sid = init_file_sid
        last_good = start_offset
        cur_off = start_offset
        try:
            with path.open("rb") as f:
                if start_offset > 0:
                    f.seek(start_offset)
                while cur_off < max_end:
                    line = f.readline(max_end - cur_off)
                    if not line:
                        break
                    cur_off += len(line)
                    has_nl = line.endswith(b"\n")
                    stripped = line.strip()
                    if not stripped:
                        continue
                    try:
                        obj = json.loads(stripped.decode("utf-8"))
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if not isinstance(obj, dict):
                        continue
                    if obj.get("type") == "session" and isinstance(obj.get("id"), str):
                        file_sid = obj["id"].strip()
                        if has_nl:
                            last_good = cur_off
                        continue
                    if obj.get("type") == "custom" and obj.get("customType") not in ("tps", "pi-tps", "confluo_timing"):
                        if has_nl:
                            last_good = cur_off
                        continue
                    sid = str(obj.get("sessionId") or file_sid or "").strip()
                    if sid:
                        sids.add(sid)
                    else:
                        had_unscoped = True
                        unscoped_ts.append(parse_ts(obj.get("ts") or obj.get("timestamp")))
                    if has_nl:
                        last_good = cur_off
        except OSError:
            return None
        return sids, unscoped_ts, last_good, had_unscoped, file_sid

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
            unscoped_matched: set[str] = set()
            pos_ts = sorted(t for t in unscoped_ts if t > 0.0)
            if pos_ts:
                windows: list[tuple[float, float]] = []
                for t in pos_ts:
                    lo = t - 600.0
                    hi = t + 600.0
                    if windows and lo <= windows[-1][1]:
                        windows[-1] = (windows[-1][0], max(windows[-1][1], hi))
                    else:
                        windows.append((lo, hi))
                for lo_ts, hi_ts in windows:
                    for row in con.execute(
                        "SELECT DISTINCT file_path FROM calls WHERE platform = ? AND ts BETWEEN ? AND ?",
                        (platform, lo_ts, hi_ts),
                    ):
                        fp = str(row[0])
                        if fp in discovered_files:
                            unscoped_matched.add(fp)
                    for row in con.execute(
                        "SELECT DISTINCT file_path FROM sessions WHERE platform = ? AND updated_ts BETWEEN ? AND ?",
                        (platform, lo_ts, hi_ts),
                    ):
                        fp = str(row[0])
                        if fp in discovered_files:
                            unscoped_matched.add(fp)
                    for sp, (_p, mtime_ns, _sz) in discovered_files.items():
                        m_sec = mtime_ns / 1_000_000_000.0
                        if lo_ts <= m_sec <= hi_ts:
                            unscoped_matched.add(sp)
            if not unscoped_matched:
                # Bounded fallback to most recently indexed files (e.g., delayed sessionless OTLP export)
                for row in con.execute(
                    """
                    SELECT file_path FROM indexed_files
                    WHERE platform = ?
                    ORDER BY mtime_ns DESC
                    LIMIT 32
                    """,
                    (platform,),
                ):
                    fp = str(row[0])
                    if fp in discovered_files:
                        unscoped_matched.add(fp)
                if not unscoped_matched:
                    for sp, _ in sorted(
                        discovered_files.items(),
                        key=lambda kv: kv[1][1],
                        reverse=True,
                    )[:32]:
                        unscoped_matched.add(sp)
            matched.update(unscoped_matched)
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

    def _scan_dsh_sources(self, existing, current_paths, decoder):
        root = self.dsh_sessions_dir
        db = root / ".segments/sessions.sqlite"
        results = []
        live = set()
        owners = set()
        try:
            if root.parent.is_symlink() or self._root_unreadable(root):
                raise OSError("unreadable DSH root")
            if safe_child(db, root):
                _, sigs = t3_db_paths_signature([db])
                if not sigs:
                    raise OSError("unavailable DSH database")
                sig = sigs[0]
                stamp = int.from_bytes(hashlib.blake2b(repr((sig, decoder)).encode(), digest_size=8).digest(),
                                       "big", signed=True)
                if existing.get(str(db)) != ("DSH", stamp, sig[2]):
                    result = parse_dsh_sqlite(db)
                    if result.io_error:
                        raise OSError("incomplete DSH snapshot")
                    result.mtime_ns, result.size_bytes = stamp, sig[2]
                    results.append((db, result))
                    owners = {s.session_id for s in [result.session, *result.extra_sessions] if s}
                else:
                    owners = self._dsh_db_ids
                live.add(str(db))
            missing = 0
            ids, shadowed = {}, {}
            previous = {Path(fp).parent: (fp, sid) for fp, sid in self._dsh_ids.items()} if not decoder else {}
            for path in discover_dsh_files(root):
                st = path.stat()
                fp = str(path)
                sig = ("DSH", st.st_mtime_ns, st.st_size)
                if path.suffix == ".zstd" and not decoder:
                    missing += 1
                    old, sid = previous.get(path.parent, (None, None))
                    if old and sid not in owners:
                        live.add(old)
                        ids[old] = sid
                    continue
                if existing.get(fp) == sig and fp in self._dsh_ids:
                    sid = self._dsh_ids[fp]
                elif self._dsh_shadowed.get(fp, (None,))[0] == sig and self._dsh_shadowed[fp][1] in owners:
                    shadowed[fp] = self._dsh_shadowed[fp]
                    continue
                else:
                    result = parse_dsh_file(path)
                    if result.io_error:
                        # A damaged or still-opening log cannot block other sessions.
                        if fp in self._dsh_ids and self._dsh_ids[fp] not in owners:
                            live.add(fp)
                            ids[fp] = self._dsh_ids[fp]
                        continue
                    sid = result.session.session_id
                    if sid in owners:
                        shadowed[fp] = (sig, sid)
                        continue
                    results.append((path, result))
                if sid not in owners:
                    ids[fp] = sid
                    live.add(fp)
        except OSError:
            current_paths.update(fp for fp, info in existing.items() if info[0] == "DSH")
            return []
        self._dsh_db_ids, self._dsh_ids = owners, ids
        self._dsh_shadowed = shadowed
        self._dsh_missing = missing
        current_paths.update(live)
        return results

    def _scan_grok_sources(
        self,
        existing: dict[str, tuple[str, int, int]],
        current_paths: set[str],
        con: sqlite3.Connection | None,
        reader: StoreReader,
    ) -> list[tuple[Path, ParsedFileResult]]:
        """Index local sources before account backfills, including ownership and timing dependencies."""
        t3_paths, t3_sig = t3_db_paths_signature(self.t3_db_paths)
        cursor_paths, cursor_sig = t3_db_paths_signature(self.cursor_vscdb_paths)
        indexes, index_sig = t3_db_paths_signature(sdk_indexes(self.cursor_sdk_store_roots))
        # Keep only the latest metadata per live file, including WAL changes.
        sdk, agents, stores = {}, {}, {}
        try:
            for index, sig in zip(indexes, index_sig):
                runs = self._sdk_runs.get(sig)
                if runs is None:
                    runs = sdk_runs(index)
                sdk[sig] = runs
                stores[index] = {}
                paths = sorted(p for p in index.parent.glob("agents/*/store.db") if safe_child(p, index.parent))
                files, signatures = t3_db_paths_signature(paths)
                for file, store_sig in zip(files, signatures):
                    sid = self._store_agents.get(store_sig) or store_agent_id(file, reader)
                    if sid:
                        agents[store_sig] = sid
                        stores[index][sid] = (file, store_sig)
        except sqlite3.Error:
            current_paths.update(fp for fp in existing if fp.startswith("grok-build:"))
            return []
        self._sdk_runs, self._store_agents = sdk, agents
        cli_paths = sorted({path for root in self.grok_cli_roots if not root.is_symlink()
                            for path, _ in scandir_safe_regular_files(
                                root if root.name == "sessions" else root / "sessions", ("updates.jsonl",))
                            if path.name == "updates.jsonl"})
        cli_paths, cli_sig = t3_db_paths_signature(cli_paths)
        _, otel_sig = t3_db_paths_signature([self.grok_otel_path])
        timings = None
        excluded_runs = set()
        owned_agents = set()
        log_dirs = {}
        log_sigs = {}
        for path, sig in zip(t3_paths, t3_sig):
            if path not in self._cursor_owners or self._cursor_owners[path][0] != sig:
                owners = cursor_ownership(path)
                if owners is None:
                    current_paths.update(fp for fp in existing if fp.startswith("grok-build:"))
                    return []
                self._cursor_owners[path] = (sig, owners)
            owners = self._cursor_owners[path][1]
            excluded_runs.update(rid for _, _, rid in owners if rid)
            owned_agents.update(sid for _, sid, _ in owners if sid)
            dirs = self.t3_provider_log_dirs
            log_dirs[path] = [path.parent / "logs/provider"] if dirs is None else dirs
            logs = {file for thread in {t for t, _, _ in owners} for file in provider_files(log_dirs[path], thread)}
            log_sigs[path] = t3_db_paths_signature(sorted(logs))[1]
        hooks, hook_sig = t3_db_paths_signature([self.cursor_hook_events_path])
        account, account_sig = t3_db_paths_signature([self.cursor_account_usage_path])
        desktop_sig = t3_db_paths_signature(desktop_files(self.cursor_log_roots))[1] if hooks else ()
        if con is not None:
            self._grok_windows.clear()
            for fp, sid, ts, wall in con.execute(
                "SELECT file_path, session_id, ts, COALESCE(duration_sec,0)+COALESCE(tool_sec,0) "
                "FROM calls WHERE platform='Grok Build' AND file_path NOT LIKE 'grok-build:account:%'"
            ):
                self._grok_windows.setdefault(fp, []).append((sid, ts, ts + wall))
        excluded: set[str] = set()
        local = {}
        local_stamps = []
        results = []
        for kind, paths, signatures in (
            ("t3", t3_paths, t3_sig), ("sdk", indexes, index_sig), ("hooks", hooks, hook_sig),
            ("cursor", cursor_paths, cursor_sig), ("cli", cli_paths, cli_sig), ("account", account, account_sig),
        ):
            for path, sig in zip(paths, signatures):
                fp = f"grok-build:{kind}:{path}"
                current_paths.add(fp)
                if kind == "t3":
                    owners = self._cursor_owners[path][1]
                    sids = {sid for _, sid, _ in owners if sid}
                    rids = {rid for _, _, rid in owners if rid}
                    related, runs, files = [], {}, {}
                    for index, key in zip(indexes, index_sig):
                        matches = {rid: run for rid, run in sdk[key].items()
                                   if rid in rids or run["agent_id"] in sids}
                        relevant = sids | {run["agent_id"] for run in matches.values()}
                        selected = {sid: pair for sid, pair in stores[index].items() if sid in relevant}
                        if matches or selected:
                            related.append((key, [pair[1] for pair in selected.values()]))
                            runs.update(matches)
                            files.update((sid, pair[0]) for sid, pair in selected.items())
                    dependencies = (log_sigs[path], related)
                elif kind == "sdk":
                    runs = sdk[sig]
                    files = {sid: pair[0] for sid, pair in stores[path].items()}
                    dependencies = ([pair[1] for pair in stores[path].values()], sorted(excluded_runs.intersection(runs)),
                                    sorted(owned_agents.intersection(run["agent_id"] for run in runs.values())))
                elif kind == "hooks":
                    dependencies = (sorted(excluded), desktop_sig)
                elif kind == "account":
                    dependencies = local_stamps
                elif kind == "cursor":
                    dependencies = sorted(excluded)
                else:
                    dependencies = otel_sig
                identity = ("v3", sig, dependencies)
                digest = hashlib.blake2b(repr(identity).encode(), digest_size=8).digest()
                stamp = int.from_bytes(digest, "big", signed=True)
                if fp not in existing and self._empty_grok_stamps.get(fp) == stamp:
                    continue
                if existing.get(fp) == ("Grok Build", stamp, sig[2]):
                    if kind != "account":
                        local_stamps.append((fp, stamp))
                        for sid, start, end in self._grok_windows.get(fp, ()):
                            excluded.add(sid)
                            local.setdefault(sid, []).append((start, end))
                    continue
                if kind == "t3":
                    result = parse_t3_grok_build_db(path, log_dirs[path], sdk_data=(reader, runs, files))
                elif kind == "sdk":
                    result = parse_sdk_index(path, excluded_runs, owned_agents, sdk_data=(reader, runs, files))
                elif kind == "hooks":
                    result = parse_cursor_hooks(path, excluded, self.cursor_log_roots)
                elif kind == "account":
                    result = parse_cursor_account(path, local)
                elif kind == "cli":
                    if timings is None:
                        timings = load_grok_otel_timings(self.grok_otel_path)
                    result = parse_grok_cli(path, timings)
                else:
                    result = parse_cursor_vscdb(path, excluded)
                if result.io_error or reader.io_error:
                    # Keep ownership and its native exclusions together on transient read failures.
                    if kind in ("cursor", "t3", "sdk", "hooks"):
                        current_paths.update(key for key in existing if key.startswith("grok-build:"))
                        return []
                    continue
                if kind != "account" and result.calls:
                    local_stamps.append((fp, stamp))
                    for call in result.calls:
                        excluded.add(call.session_id)
                        local.setdefault(call.session_id, []).append(
                            (call.ts, call.ts + (call.duration_sec or 0) + call.tool_sec)
                        )
                if not result.calls and fp not in existing:
                    self._empty_grok_stamps[fp] = stamp
                    continue
                self._empty_grok_stamps.pop(fp, None)
                result.mtime_ns, result.size_bytes = stamp, sig[2]
                results.append((path, result))
        return results

    def sync(self) -> dict[str, Any]:
        """Incrementally scan local harness log files and update SQLite cache."""
        t0 = time.perf_counter()
        with self._sync_lock:
            was_synced = self._has_synced_once
            title_epoch = self.get_db_epoch()
            skydive_sig = self._skydive_metadata_signature()
            skydive_aux_changed = was_synced and skydive_sig != self._skydive_sig
            new_aux_sig = self._aux_metadata_signature(skydive_sig)
            # Cursor quota is read directly by snapshots. Ignore file touches and countdown drift.
            cursor_quota_sig = self._cursor_quota_sig
            if self.t3_cursor_cache_paths and new_aux_sig != self._aux_sig:
                from .cursor_account import t3_cursor_quota_column
                cursor_quota_sig = t3_cursor_quota_column(self.t3_cursor_cache_paths, 0.0)
            # The separate cursor CLI can sign in/out or refresh without a SQLite write.
            from .cursor_account import default_cursor_auth_path
            cursor_files_sig = []
            for file in (default_cursor_auth_path(), self.cursor_quota_path):
                try:
                    st = file.lstat()
                    cursor_files_sig.append((st.st_ino, st.st_mtime_ns, st.st_size))
                except OSError:
                    cursor_files_sig.append(None)
            cursor_quota_changed = was_synced and (
                cursor_quota_sig != self._cursor_quota_sig or cursor_files_sig != self._cursor_files_sig
            )
            new_aux_sig_json = self._serialize_aux_sig(new_aux_sig)
            aux_changed = self._aux_sig is not None and new_aux_sig != self._aux_sig

            # Detect external mutations or DB file replacement (dev/ino) before warm no-op fast path
            cur_db_fid = self._current_db_file_id()
            db_file_replaced = (
                self._db_file_id is not None
                and cur_db_fid is not None
                and cur_db_fid != self._db_file_id
            )
            cur_db_sig = self._db_external_sig()
            db_externally_changed = was_synced and (
                db_file_replaced or self._last_db_sig is None or cur_db_sig != self._last_db_sig
            )

            prev_t3_detected = self.t3_detected
            prev_t3_map_snap = dict(self._cached_t3_map) if self._cached_t3_map is not None else None
            t3_loaded_this_sync = False
            if (
                not was_synced
                or aux_changed
                or self._cached_t3_map is None
                or self._cached_t3_state is None
                or self._cached_t3_failed
                or not self._cached_t3_authoritative
            ):
                t3_detected, t3_map, t3_res, t3_failed_this_sync = self._resolve_t3_load()
                t3_loaded_this_sync = True
            else:
                t3_detected = self._cached_t3_detected
                t3_map = self._cached_t3_map
                t3_res = self._cached_t3_state
                t3_failed_this_sync = False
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
            db_reloaded_this_sync = False
            external_db_gen_advanced = False
            observed_db_gen = self._last_db_gen
            try:
                if self._existing_files is None or not was_synced or db_externally_changed:
                    con = self._connect()
                    existing, meta_rows, observed_db_gen = self._load_index_snapshot(con)
                    self._existing_files = existing
                    self._meta_rows = meta_rows
                    db_reloaded_this_sync = True
                    self._reset_title_maps()
                    if observed_db_gen > self._last_db_gen:
                        external_db_gen_advanced = True
                    self._has_codex_bridge_originator = (
                        con.execute(
                            "SELECT 1 FROM sessions WHERE platform = 'Codex' AND LOWER(originator) LIKE '%bridge%' LIMIT 1"
                        ).fetchone()
                        is not None
                    )
                else:
                    existing = self._existing_files
                    meta_rows = self._meta_rows

                # Reconcile persisted aux metadata signature across restarts & legacy DB upgrades
                persisted_aux_row = meta_rows.get(_META_AUX_SIG)
                persisted_aux_json = persisted_aux_row[2] if persisted_aux_row is not None else None
                aux_sig_mismatch = persisted_aux_json != new_aux_sig_json
                degraded_aux_already_reconciled = (
                    was_synced
                    and not db_reloaded_this_sync
                    and t3_res.opened_ok
                    and not t3_res.authoritative
                    and self._last_degraded_aux_sig is not None
                    and new_aux_sig == self._last_degraded_aux_sig
                )
                if aux_sig_mismatch and existing and not degraded_aux_already_reconciled:
                    aux_changed = True
                elif degraded_aux_already_reconciled:
                    aux_changed = False
                if aux_changed and not t3_loaded_this_sync:
                    t3_detected, t3_map, t3_res, t3_failed_this_sync = self._resolve_t3_load()
                    t3_loaded_this_sync = True
                    with self._mem_cache_lock:
                        self.t3_detected = t3_detected
                    if was_synced and t3_detected != prev_t3_detected:
                        meta_global_changed = True

                # Self-healing T3 reconciliation digest: detects upgrades from washed-out index.sqlite
                # even when statev2.sqlite mtime/size did not change since the failed sync!
                persisted_t3_row = meta_rows.get(_META_T3_RECONCILE)
                persisted_t3_json = persisted_t3_row[2] if persisted_t3_row is not None else None
                cur_t3_reconcile_json = self._serialize_t3_reconcile_state(t3_res)
                cur_t3_map_digest = self._t3_map_digest(t3_map) if t3_map else ""
                t3_reconcile_mismatch = bool(cur_t3_reconcile_json) and (persisted_t3_json != cur_t3_reconcile_json)
                t3_can_revoke = bool(t3_res.authoritative)
                degraded_t3_needs_pass = (
                    t3_res.opened_ok
                    and not t3_res.authoritative
                    and bool(t3_map)
                    and (
                        db_reloaded_this_sync
                        or not was_synced
                        or cur_t3_map_digest != self._last_reconciled_t3_digest
                    )
                )
                t3_reconcile_needed = bool(existing) and (
                    t3_reconcile_mismatch
                    or (aux_changed and (t3_res.opened_ok or not t3_res.db_present))
                    or degraded_t3_needs_pass
                )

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

                # Track OTLP / Pi timing sidecars independently using metadata fast-path for >256 KiB files
                # and full SHA-256 verification whenever metadata changes or file <= 256 KiB.
                prev_otel_info = self._parse_otel_meta_row(meta_rows.get(_META_CLAUDE_OTEL))
                claude_otel_mtime_ns = 0
                claude_otel_size = 0
                claude_otel_ino = 0
                claude_otel_ctime_ns = 0
                claude_otel_hash = ""
                claude_otel_pref_at_prev = ""
                try:
                    if is_safe_regular_file(self.claude_otel_path, root=self.claude_otel_path.parent):
                        ost = self.claude_otel_path.stat()
                        claude_otel_mtime_ns = ost.st_mtime_ns
                        claude_otel_size = ost.st_size
                        claude_otel_ino = int(ost.st_ino)
                        claude_otel_ctime_ns = int(ost.st_ctime_ns)
                        if (
                            claude_otel_size > _SIDECAR_METADATA_FASTPATH_MIN_BYTES
                            and prev_otel_info["hash"]
                            and prev_otel_info["mtime_ns"] == claude_otel_mtime_ns
                            and prev_otel_info["size"] == claude_otel_size
                            and prev_otel_info["ino"] == claude_otel_ino
                            and prev_otel_info["ctime_ns"] == claude_otel_ctime_ns
                        ):
                            claude_otel_hash = prev_otel_info["hash"]
                        elif claude_otel_size > 0:
                            prev_off_cand = (
                                self._claude_otel_offset
                                if (was_synced and not db_reloaded_this_sync)
                                else prev_otel_info["offset"]
                            )
                            if (
                                prev_off_cand > 0
                                and claude_otel_size > prev_off_cand
                                and bool(prev_otel_info["prefix_hash"])
                            ):
                                claude_otel_pref_at_prev, claude_otel_hash = self._hash_file_prefix_and_full(
                                    self.claude_otel_path, prev_off_cand, claude_otel_size
                                )
                            else:
                                claude_otel_hash = self._hash_file_content(self.claude_otel_path, claude_otel_size)
                except OSError:
                    claude_otel_mtime_ns = 0
                    claude_otel_size = 0
                    claude_otel_ino = 0
                    claude_otel_ctime_ns = 0
                    claude_otel_hash = ""
                    claude_otel_pref_at_prev = ""
                cur_otel_sig = (claude_otel_mtime_ns, claude_otel_size, claude_otel_hash)
                prev_otel_sig = (prev_otel_info["mtime_ns"], prev_otel_info["size"], prev_otel_info["hash"])
                claude_otel_changed = cur_otel_sig != prev_otel_sig

                prev_pi_files = self._parse_pi_meta_row(meta_rows.get(_META_PI_SIDECARS))
                pi_sc_items: list[tuple[Path, int, int, int, int, str, str]] = []
                cur_pi_files: dict[str, tuple[Path, int, int, str]] = {}
                pi_sc_mtime_ns = 0
                pi_sc_size = 0
                for psc in pi_sidecar_paths(self.pi_root):
                    try:
                        pst = psc.stat()
                        sp_sc = str(psc)
                        pinfo_sc = prev_pi_files.get(sp_sc)
                        p_ino = int(pst.st_ino)
                        p_ctime = int(pst.st_ctime_ns)
                        p_pref_at_prev = ""
                        if (
                            pinfo_sc is not None
                            and pst.st_size > _SIDECAR_METADATA_FASTPATH_MIN_BYTES
                            and pinfo_sc["hash"]
                            and pinfo_sc["mtime_ns"] == pst.st_mtime_ns
                            and pinfo_sc["size"] == pst.st_size
                            and pinfo_sc["ino"] == p_ino
                            and pinfo_sc["ctime_ns"] == p_ctime
                        ):
                            phash = pinfo_sc["hash"]
                        elif pst.st_size > 0:
                            prev_off_pi = (
                                self._pi_sc_offsets.get(sp_sc, pinfo_sc["offset"] if pinfo_sc else 0)
                                if (was_synced and not db_reloaded_this_sync)
                                else (pinfo_sc["offset"] if pinfo_sc else 0)
                            )
                            if (
                                pinfo_sc is not None
                                and prev_off_pi > 0
                                and pst.st_size > prev_off_pi
                                and bool(pinfo_sc["prefix_hash"])
                            ):
                                p_pref_at_prev, phash = self._hash_file_prefix_and_full(psc, prev_off_pi, pst.st_size)
                            else:
                                phash = self._hash_file_content(psc, pst.st_size)
                        else:
                            phash = ""
                        pi_sc_items.append((psc, pst.st_mtime_ns, pst.st_size, p_ino, p_ctime, phash, p_pref_at_prev))
                        cur_pi_files[sp_sc] = (psc, pst.st_mtime_ns, pst.st_size, phash)
                        if pst.st_mtime_ns > pi_sc_mtime_ns:
                            pi_sc_mtime_ns = pst.st_mtime_ns
                        pi_sc_size += pst.st_size
                    except OSError:
                        continue
                pi_sc_changed = (
                    set(cur_pi_files.keys()) != set(prev_pi_files.keys())
                    or any(
                        (
                            prev_pi_files[sp]["mtime_ns"],
                            prev_pi_files[sp]["size"],
                            prev_pi_files[sp]["hash"],
                        )
                        != (m, s, h)
                        for sp, (_p, m, s, h) in cur_pi_files.items()
                    )
                )

                current_paths: set[str] = set()
                to_parse: list[tuple[str, Path, int, int]] = []
                to_parse_paths: set[str] = set()
                surviving_by_pf: dict[str, list[tuple[Path, int, int]]] = {}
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
                    surviving_by_pf.setdefault(pf, []).append((path, cur_mtime_ns, cur_size))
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

                if db_reloaded_this_sync:
                    self._dsh_db_ids.clear()
                    self._dsh_ids.clear()
                    for fp, sid in con.execute("SELECT file_path, session_id FROM sessions WHERE platform='DSH'"):
                        if fp.endswith(".sqlite"):
                            self._dsh_db_ids.add(sid)
                        else:
                            self._dsh_ids[fp] = sid
                prev_missing = self._dsh_missing
                dsh_results = self._scan_dsh_sources(existing, current_paths, zstd_avail)
                if prev_missing != self._dsh_missing:
                    aux_changed = True
                with StoreReader() as reader:
                    grok_results = self._scan_grok_sources(existing, current_paths, con, reader)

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
                need_persist_aux_sig = bool(aux_sig_mismatch and not t3_failed_this_sync and t3_res.authoritative)
                if (
                    con is None
                    and was_synced
                    and not db_externally_changed
                    and not to_parse
                    and not dsh_results
                    and not grok_results
                    and not bridge_to_parse
                    and not removed
                    and not aux_changed
                    and not skydive_aux_changed
                    and not cursor_quota_changed
                    and not need_persist_aux_sig
                    and not t3_reconcile_needed
                    and not t3_reconcile_mismatch
                    and not t3_failed_this_sync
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
                    row_gen = con.execute(
                        "SELECT mtime_ns FROM indexed_files WHERE file_path = ?",
                        (_META_DB_GEN,),
                    ).fetchone()
                    observed_db_gen = int(row_gen[0]) if row_gen is not None else 0
                    if observed_db_gen > self._last_db_gen:
                        external_db_gen_advanced = True

                # Restore shared calls when a deleted canonical file carried non-empty `dedup_key`s:
                # enqueue surviving candidate files on affected platform(s) BEFORE Phase 1 so that once
                # Phase 2 deletes `removed`, surviving forks/samples re-materialize the shared calls
                # deterministically (matching a cold rebuild!).
                dedup_reparse_paths: set[str] = set()
                if removed:
                    rem_fps_all = [fp for fp, _ in removed]
                    dedup_affected_pfs: set[str] = set()
                    for off_r in range(0, len(rem_fps_all), 500):
                        chunk_r = rem_fps_all[off_r : off_r + 500]
                        ph_r = ",".join("?" for _ in chunk_r)
                        for row_dp in con.execute(
                            f"SELECT DISTINCT platform FROM calls WHERE file_path IN ({ph_r}) AND dedup_key != ''",
                            chunk_r,
                        ).fetchall():
                            dedup_affected_pfs.add(str(row_dp[0]))
                    for pf_aff in sorted(dedup_affected_pfs):
                        for cand_p, cand_m, cand_s in surviving_by_pf.get(pf_aff, ()):
                            sp_cand = str(cand_p)
                            if sp_cand not in to_parse_paths:
                                to_parse.append((pf_aff, cand_p, cand_m, cand_s))
                                to_parse_paths.add(sp_cand)
                                dedup_reparse_paths.add(sp_cand)

                def _ensure_write_tx() -> None:
                    assert con is not None
                    if not con.in_transaction:
                        con.execute("BEGIN IMMEDIATE")

                # Targeted OTLP / Pi sidecar re-parse (handles monotonic appends, partial trailing lines,
                # same-length in-place overwrites, truncations, and deletions without gating on size > 0!)
                claude_otel_loaded: dict[str, Any] | None = None
                claude_sidecar_targets: set[str] = set()
                next_claude_otel_offset = prev_otel_info["offset"]
                cur_otel_meta_json = ""
                if claude_otel_changed:
                    aff_sids: set[str] = set()
                    unscoped_ts: list[float] = []
                    need_claude_db_fallback = False
                    if claude_otel_size <= 0:
                        # Deleted or truncated to empty: clear stale OTLP timings from previously enriched sessions
                        if prev_otel_info["size"] > 0:
                            aff_sids.update(prev_otel_info["sids"])
                            if prev_otel_info["unscoped"]:
                                need_claude_db_fallback = True
                        next_claude_otel_offset = 0
                        next_otel_prefix = "empty"
                        next_otel_sids: list[str] = []
                        next_otel_unscoped = False
                    else:
                        if claude_discovered:
                            claude_otel_loaded = load_claude_otel_timings(self.claude_otel_path, bypass_cache=True)
                        prev_off = (
                            self._claude_otel_offset
                            if (was_synced and not db_reloaded_this_sync)
                            else prev_otel_info["offset"]
                        )
                        pref_check = (
                            claude_otel_pref_at_prev
                            if claude_otel_pref_at_prev
                            else (
                                self._hash_file_prefix(self.claude_otel_path, prev_off)
                                if (prev_off > 0 and claude_otel_size > prev_off and bool(prev_otel_info["prefix_hash"]))
                                else ""
                            )
                        )
                        is_monotonic = (
                            prev_off > 0
                            and claude_otel_size > prev_off
                            and bool(prev_otel_info["prefix_hash"])
                            and pref_check == prev_otel_info["prefix_hash"]
                        )
                        scan_delta = (
                            self._scan_claude_otel_file(self.claude_otel_path, prev_off, claude_otel_size)
                            if is_monotonic
                            else None
                        )
                        if scan_delta is not None:
                            d_sids, d_unscoped_ts, new_off, d_unscoped = scan_delta
                            aff_sids.update(d_sids)
                            unscoped_ts.extend(d_unscoped_ts)
                            next_claude_otel_offset = new_off
                            next_otel_prefix = (
                                f"pfull:{claude_otel_hash[5:]}"
                                if (new_off == claude_otel_size and claude_otel_hash.startswith("full:"))
                                else self._hash_file_prefix(self.claude_otel_path, new_off)
                            )
                            merged_sids = set(prev_otel_info["sids"]) | d_sids
                            if len(merged_sids) > _SIDECAR_MAX_TRACKED_SIDS:
                                next_otel_sids = []
                                next_otel_unscoped = True
                            else:
                                next_otel_sids = sorted(merged_sids)
                                next_otel_unscoped = bool(prev_otel_info["unscoped"] or d_unscoped)
                        else:
                            # New file, same-length in-place overwrite, prefix edit, shrink/rotation, or legacy upgrade
                            full_scan = self._scan_claude_otel_file(self.claude_otel_path, 0, claude_otel_size)
                            if full_scan is not None:
                                c_sids, c_unscoped_ts, new_off, c_unscoped = full_scan
                            else:
                                c_sids, c_unscoped_ts, new_off, c_unscoped = set(), [], 0, True
                            aff_sids.update(prev_otel_info["sids"])
                            aff_sids.update(c_sids)
                            unscoped_ts.extend(c_unscoped_ts)
                            if prev_otel_info["size"] > 0 and prev_otel_info["unscoped"]:
                                need_claude_db_fallback = True
                            next_claude_otel_offset = new_off
                            next_otel_prefix = (
                                f"pfull:{claude_otel_hash[5:]}"
                                if (new_off == claude_otel_size and claude_otel_hash.startswith("full:"))
                                else self._hash_file_prefix(self.claude_otel_path, new_off)
                            )
                            if len(c_sids) > _SIDECAR_MAX_TRACKED_SIDS:
                                next_otel_sids = []
                                next_otel_unscoped = True
                            else:
                                next_otel_sids = sorted(c_sids)
                                next_otel_unscoped = bool(c_unscoped)
                    cur_otel_meta_json = json.dumps(
                        {
                            "ino": claude_otel_ino,
                            "ctime_ns": claude_otel_ctime_ns,
                            "hash": claude_otel_hash,
                            "offset": next_claude_otel_offset,
                            "prefix_hash": next_otel_prefix,
                            "sids": next_otel_sids,
                            "unscoped": next_otel_unscoped,
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                    if claude_discovered:
                        if need_claude_db_fallback:
                            for row in con.execute(
                                "SELECT DISTINCT file_path FROM calls WHERE platform = 'Claude Code' AND (duration_sec IS NOT NULL OR has_native_timing = 1)"
                            ):
                                fp = str(row[0])
                                if fp in claude_discovered:
                                    claude_sidecar_targets.add(fp)
                        claude_sidecar_targets.update(
                            self._resolve_sidecar_target_paths(
                                con, "Claude Code", aff_sids, unscoped_ts, claude_discovered
                            )
                        )
                        for fp in claude_sidecar_targets:
                            if fp not in to_parse_paths:
                                p_obj, cm, cs = claude_discovered[fp]
                                to_parse.append(("Claude Code", p_obj, cm, cs))
                                to_parse_paths.add(fp)

                pi_sidecars_loaded: dict[str, Any] | None = None
                pi_sidecar_targets: set[str] = set()
                next_pi_files_meta: dict[str, dict[str, Any]] = {}
                next_pi_sc_offsets: dict[str, int] = dict(self._pi_sc_offsets)
                cur_pi_meta_json = ""
                if pi_sc_changed:
                    aff_pi_sids: set[str] = set()
                    unscoped_pi_ts: list[float] = []
                    need_pi_native_fallback = False
                    if pi_sc_size > 0 and pi_discovered:
                        pi_sidecars_loaded = load_pi_sidecar_timings(self.pi_root, bypass_cache=True)
                    # Handle deleted Pi sidecars
                    for sp, pinfo in prev_pi_files.items():
                        if sp not in cur_pi_files:
                            if pinfo["size"] > 0:
                                aff_pi_sids.update(pinfo["sids"])
                                if pinfo["unscoped"]:
                                    need_pi_native_fallback = True
                    # Handle existing, modified, truncated, or newly created Pi sidecars
                    for psc, pm, ps, pino, pctime, phash, p_pref_at_prev in pi_sc_items:
                        sp = str(psc)
                        pinfo = prev_pi_files.get(sp)
                        if (
                            pinfo is not None
                            and pinfo["mtime_ns"] == pm
                            and pinfo["size"] == ps
                            and pinfo["hash"] == phash
                        ):
                            next_pi_files_meta[sp] = {**pinfo, "ino": pino, "ctime_ns": pctime}
                            continue
                        if ps <= 0:
                            if pinfo is not None and pinfo["size"] > 0:
                                aff_pi_sids.update(pinfo["sids"])
                                if pinfo["unscoped"]:
                                    need_pi_native_fallback = True
                            next_pi_files_meta[sp] = {
                                "mtime_ns": pm,
                                "size": 0,
                                "ino": pino,
                                "ctime_ns": pctime,
                                "hash": "",
                                "offset": 0,
                                "prefix_hash": "empty",
                                "file_sid": "",
                                "sids": [],
                                "unscoped": False,
                            }
                            continue
                        prev_off = (
                            self._pi_sc_offsets.get(sp, pinfo["offset"] if pinfo else 0)
                            if (was_synced and not db_reloaded_this_sync)
                            else (pinfo["offset"] if pinfo else 0)
                        )
                        pref_pi_check = (
                            p_pref_at_prev
                            if p_pref_at_prev
                            else (
                                self._hash_file_prefix(psc, prev_off)
                                if (pinfo is not None and prev_off > 0 and ps > prev_off and bool(pinfo["prefix_hash"]))
                                else ""
                            )
                        )
                        is_monotonic = (
                            pinfo is not None
                            and prev_off > 0
                            and ps > prev_off
                            and bool(pinfo["prefix_hash"])
                            and pref_pi_check == pinfo["prefix_hash"]
                        )
                        scan_pi_delta = (
                            self._scan_pi_sidecar_file(
                                psc,
                                prev_off,
                                ps,
                                init_file_sid=pinfo["file_sid"],
                            )
                            if is_monotonic
                            else None
                        )
                        if scan_pi_delta is not None and pinfo is not None:
                            d_sids, d_ts, new_off, d_unscoped, new_fsid = scan_pi_delta
                            aff_pi_sids.update(d_sids)
                            unscoped_pi_ts.extend(d_ts)
                            merged_sids = set(pinfo["sids"]) | d_sids
                            if len(merged_sids) > _SIDECAR_MAX_TRACKED_SIDS:
                                stored_sids: list[str] = []
                                stored_unscoped = True
                            else:
                                stored_sids = sorted(merged_sids)
                                stored_unscoped = bool(pinfo["unscoped"] or d_unscoped)
                            next_pi_files_meta[sp] = {
                                "mtime_ns": pm,
                                "size": ps,
                                "ino": pino,
                                "ctime_ns": pctime,
                                "hash": phash,
                                "offset": new_off,
                                "prefix_hash": (
                                    f"pfull:{phash[5:]}"
                                    if (new_off == ps and phash.startswith("full:"))
                                    else self._hash_file_prefix(psc, new_off)
                                ),
                                "file_sid": new_fsid,
                                "sids": stored_sids,
                                "unscoped": stored_unscoped,
                            }
                        else:
                            full_pi_scan = self._scan_pi_sidecar_file(psc, 0, ps)
                            if full_pi_scan is not None:
                                c_sids, c_ts, new_off, c_unscoped, new_fsid = full_pi_scan
                            else:
                                c_sids, c_ts, new_off, c_unscoped, new_fsid = set(), [], 0, True, ""
                            if pinfo is not None and pinfo["size"] > 0:
                                aff_pi_sids.update(pinfo["sids"])
                                if pinfo["unscoped"]:
                                    need_pi_native_fallback = True
                            aff_pi_sids.update(c_sids)
                            unscoped_pi_ts.extend(c_ts)
                            if len(c_sids) > _SIDECAR_MAX_TRACKED_SIDS:
                                stored_sids = []
                                stored_unscoped = True
                            else:
                                stored_sids = sorted(c_sids)
                                stored_unscoped = bool(c_unscoped)
                            next_pi_files_meta[sp] = {
                                "mtime_ns": pm,
                                "size": ps,
                                "ino": pino,
                                "ctime_ns": pctime,
                                "hash": phash,
                                "offset": new_off,
                                "prefix_hash": (
                                    f"pfull:{phash[5:]}"
                                    if (new_off == ps and phash.startswith("full:"))
                                    else self._hash_file_prefix(psc, new_off)
                                ),
                                "file_sid": new_fsid,
                                "sids": stored_sids,
                                "unscoped": stored_unscoped,
                            }
                    next_pi_sc_offsets = {sp: info["offset"] for sp, info in next_pi_files_meta.items()}
                    cur_pi_meta_json = json.dumps(
                        {"v": 2, "files": next_pi_files_meta},
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                    if pi_discovered:
                        if need_pi_native_fallback:
                            for row in con.execute(
                                "SELECT DISTINCT file_path FROM calls WHERE platform = 'Pi' AND has_native_timing = 1"
                            ):
                                fp = str(row[0])
                                if fp in pi_discovered:
                                    pi_sidecar_targets.add(fp)
                        pi_sidecar_targets.update(
                            self._resolve_sidecar_target_paths(
                                con, "Pi", aff_pi_sids, unscoped_pi_ts, pi_discovered
                            )
                        )
                        for fp in pi_sidecar_targets:
                            if fp not in to_parse_paths:
                                p_obj, pm, ps = pi_discovered[fp]
                                to_parse.append(("Pi", p_obj, pm, ps))
                                to_parse_paths.add(fp)

                # Phase 1: Perform ALL external metadata loading and file parsing I/O BEFORE acquiring
                # SQLite's `BEGIN IMMEDIATE` write lock so concurrent readers & writers never stall!
                compare_titles = aux_changed or not was_synced
                agy_titles = (
                    load_agy_titles(self.agy_root)
                    if (compare_titles or any(pf == "Antigravity" for pf, _, _, _ in to_parse))
                    else {}
                )
                agy_raw = {sid: info.get("title") or "" for sid, info in agy_titles.items()}
                codex_titles = (
                    load_codex_titles(self.codex_root)
                    if (compare_titles or bridge_to_parse or any(pf == "Codex" for pf, _, _, _ in to_parse))
                    else {}
                )
                codex_parents = (
                    load_codex_parent_edges(self.codex_root)
                    if (compare_titles or bridge_to_parse or any(pf == "Codex" for pf, _, _, _ in to_parse))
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

                # Selectively evict `_tail_parse_cache` entries whose session's T3 attribution actually changed
                if prev_t3_map_snap is not None and t3_map != prev_t3_map_snap and self._tail_parse_cache:
                    changed_t3_keys = {
                        str(k).lower()
                        for k in (set(prev_t3_map_snap.keys()) | set(t3_map.keys()))
                        if prev_t3_map_snap.get(k) != t3_map.get(k)
                    }
                    if changed_t3_keys:
                        evict_fps: list[str] = []
                        for c_fp, c_st in self._tail_parse_cache.items():
                            c_sid = str(c_st.get("session_id") or "").lower()
                            c_pid = str(c_st.get("parent_session_id") or "").lower()
                            hit_t3 = (c_sid in changed_t3_keys) or (bool(c_pid) and c_pid in changed_t3_keys)
                            if not hit_t3 and c_st.get("platform") == "Pi" and c_sid:
                                um_c = _T3_UUID_RE.search(c_sid)
                                if um_c and um_c.group(0) in changed_t3_keys:
                                    hit_t3 = True
                            if hit_t3:
                                evict_fps.append(c_fp)
                        for c_fp in evict_fps:
                            self._tail_parse_cache.pop(c_fp, None)

                can_use_tail_cache = not db_reloaded_this_sync
                parsed_files: list[tuple[str, Path, ParsedFileResult, dict[str, Any] | None, dict[str, Any] | None]] = []
                for path, result in grok_results + dsh_results:
                    parsed_files.append((result.platform, path, result, None, None))
                newly_found_bridge_orig = False
                for pf, path, _eff_mtime_ns, _eff_size in to_parse:
                    sp_p = str(path)
                    use_tail_for_file = can_use_tail_cache and (sp_p not in dedup_reparse_paths)
                    resume_st: dict[str, Any] | None = None
                    out_st: dict[str, Any] | None = None
                    try:
                        res: ParsedFileResult
                        if pf == "Antigravity":
                            res = parse_agy_file(path, titles_map=agy_titles, t3_sessions=t3_map)
                        elif pf == "Codex":
                            if parse_codex_file is _ORIG_PARSE_CODEX_FILE and not path.name.endswith(".zst"):
                                out_st = {}
                                if use_tail_for_file:
                                    cand_st = self._tail_parse_cache.get(sp_p)
                                    if cand_st is not None and cand_st.get("platform") == "Codex":
                                        try:
                                            cst_now = path.stat()
                                            c_off = int(cand_st["offset"])
                                            if (
                                                cst_now.st_ino == cand_st["ino"]
                                                and cst_now.st_size >= c_off
                                                and jsonl_boundary_fingerprint(path, c_off) == cand_st["fp"]
                                            ):
                                                resume_st = cand_st
                                        except OSError:
                                            resume_st = None
                                res = parse_codex_file(
                                    path,
                                    titles_map=codex_titles,
                                    t3_sessions=t3_map,
                                    parent_edges=codex_parents,
                                    resume_state=resume_st,
                                    out_state=out_st,
                                )
                            else:
                                res = parse_codex_file(
                                    path,
                                    titles_map=codex_titles,
                                    t3_sessions=t3_map,
                                    parent_edges=codex_parents,
                                )
                            if res.session is not None and "bridge" in (res.session.originator or "").lower():
                                newly_found_bridge_orig = True
                        elif pf == "Claude Code":
                            if parse_claude_file is _ORIG_PARSE_CLAUDE_FILE and not claude_otel and not claude_otel_changed:
                                out_st = {}
                                if use_tail_for_file:
                                    cand_st = self._tail_parse_cache.get(sp_p)
                                    if cand_st is not None and cand_st.get("platform") == "Claude Code":
                                        try:
                                            cst_now = path.stat()
                                            c_off = int(cand_st["offset"])
                                            if (
                                                cst_now.st_ino == cand_st["ino"]
                                                and cst_now.st_size >= c_off
                                                and jsonl_boundary_fingerprint(path, c_off) == cand_st["fp"]
                                            ):
                                                resume_st = cand_st
                                        except OSError:
                                            resume_st = None
                                res = parse_claude_file(
                                    path,
                                    t3_sessions=t3_map,
                                    otel_timings=claude_otel,
                                    resume_state=resume_st,
                                    out_state=out_st,
                                )
                            else:
                                res = parse_claude_file(path, t3_sessions=t3_map, otel_timings=claude_otel)
                        else:
                            if parse_pi_file is _ORIG_PARSE_PI_FILE and not pi_sidecars and not pi_sc_changed:
                                out_st = {}
                                if use_tail_for_file:
                                    cand_st = self._tail_parse_cache.get(sp_p)
                                    if cand_st is not None and cand_st.get("platform") == "Pi":
                                        try:
                                            cst_now = path.stat()
                                            c_off = int(cand_st["offset"])
                                            if (
                                                cst_now.st_ino == cand_st["ino"]
                                                and cst_now.st_size >= c_off
                                                and jsonl_boundary_fingerprint(path, c_off) == cand_st["fp"]
                                            ):
                                                resume_st = cand_st
                                        except OSError:
                                            resume_st = None
                                res = parse_pi_file(
                                    path,
                                    t3_sessions=t3_map,
                                    sidecar_timings=pi_sidecars,
                                    resume_state=resume_st,
                                    out_state=out_st,
                                )
                            else:
                                res = parse_pi_file(path, t3_sessions=t3_map, sidecar_timings=pi_sidecars)
                    except Exception:
                        # Isolate single corrupt/rotated file so other harnesses still sync cleanly
                        continue
                    if res.io_error:
                        continue
                    parsed_files.append((pf, path, res, resume_st, out_st if (out_st and "offset" in out_st) else None))

                if newly_found_bridge_orig and not has_bridge_traces:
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

                # Pre-parse ephemeral codex-bridge files BEFORE entering `BEGIN IMMEDIATE` write tx
                # (compute authoritative real_codex_sids from DB minus removed files plus newly parsed Codex files).
                parsed_bridge_files: list[tuple[str, str, int, int, int, ParsedFileResult]] = []
                if bridge_to_parse:
                    removed_fps = {fp for fp, _ in removed}
                    reparsing_real_fps = {res.file_path for pf_i, _, res, _, _ in parsed_files if pf_i == "Codex"}
                    covered_sids: set[str] = set()
                    for row_r in con.execute(
                        "SELECT session_id, file_path FROM sessions WHERE platform = 'Codex' AND file_path NOT LIKE 'codex-bridge:%'"
                    ).fetchall():
                        rfp = str(row_r["file_path"])
                        if rfp not in removed_fps and rfp not in reparsing_real_fps:
                            covered_sids.add(str(row_r["session_id"]).lower())
                    for pf_i, _, res, _, _ in parsed_files:
                        if pf_i == "Codex":
                            if res.session is not None:
                                covered_sids.add(res.session.session_id.lower())
                            for xs in res.extra_sessions:
                                covered_sids.add(xs.session_id.lower())
                    reparsing_vpaths = {vp for _, _, vp, _, _, _ in bridge_to_parse}
                    for row_b in con.execute(
                        "SELECT session_id, file_path FROM sessions WHERE platform = 'Codex' AND file_path LIKE 'codex-bridge:%'"
                    ).fetchall():
                        bfp = str(row_b["file_path"])
                        if bfp not in reparsing_vpaths and bfp not in removed_fps:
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
                        except Exception:
                            continue
                        if bres.io_error:
                            continue
                        if bres.session is not None:
                            covered_sids.add(bres.session.session_id.lower())
                        for xs in bres.extra_sessions:
                            covered_sids.add(xs.session_id.lower())
                        parsed_bridge_files.append((bkind, vpath, bm, bs, bino, bres))

                # Phase 2: Tight atomic SQLite write transaction (`BEGIN IMMEDIATE`) containing pure DB mutations!
                removed_bridge_clean: list[str] = []
                if removed:
                    _ensure_write_tx()
                    for fp, pf_old in removed:
                        con.execute("DELETE FROM calls WHERE file_path = ?", (fp,))
                        con.execute("DELETE FROM sessions WHERE file_path = ?", (fp,))
                        con.execute("DELETE FROM indexed_files WHERE file_path = ?", (fp,))
                        removed_bridge_clean.append(fp)
                        changed_platforms.add(pf_old)

                parsed_count = 0
                upserted_sids: dict[str, set[str]] = {"Antigravity": set(), "Codex": set()}

                def remember_sessions(result: ParsedFileResult) -> None:
                    if result.session and result.session.platform in upserted_sids:
                        upserted_sids[result.session.platform].add(result.session.session_id)
                    for session in result.extra_sessions:
                        if session.platform in upserted_sids:
                            upserted_sids[session.platform].add(session.session_id)

                touched_turn_keys: set[tuple[str, str]] = set()
                changed_dims: set[tuple[str, str, str]] = set()
                t3_calls_mutated = False
                succeeded_parse_paths: set[str] = set()
                pending_tail_updates: dict[str, dict[str, Any]] = {}
                failed_tail_paths: set[str] = set()
                self._active_tail_hints: dict[str, dict[str, Any]] = {}
                self._pending_tail_committed: dict[str, tuple[Any, Any, Any]] = {}
                self._pending_displaced_turn_keys: set[tuple[str, str]] = set()
                self._pending_changed_dims: set[tuple[str, str, str]] = set()
                self._pending_min_mutated_ts: float | None = None
                min_mutated_ts: float | None = None
                parent_edges_mutated = False
                try:
                    for pf, path, res, resume_st, out_st in parsed_files:
                        _ensure_write_tx()
                        # Preserve existing client='t3' in SQLite if a file updates during a transient T3 read outage
                        if t3_failed_this_sync:
                            existing_t3_sids = {
                                (str(r[0]), str(r[1]))
                                for r in con.execute(
                                    "SELECT platform, session_id FROM sessions WHERE file_path = ? AND client = 't3'",
                                    (res.file_path,),
                                ).fetchall()
                            }
                            if existing_t3_sids:
                                if res.session is not None and (res.session.platform, res.session.session_id) in existing_t3_sids:
                                    res.session.client = "t3"
                                for xs in res.extra_sessions:
                                    if (xs.platform, xs.session_id) in existing_t3_sids:
                                        xs.client = "t3"
                                for c in res.calls:
                                    if (c.platform, c.session_id) in existing_t3_sids:
                                        c.client = "t3"
                        if resume_st is not None and "_committed" in resume_st:
                            self._active_tail_hints[res.file_path] = resume_st
                        old_file_sids = (
                            list(resume_st["_committed"][1].keys())
                            if (resume_st is not None and "_committed" in resume_st)
                            else [
                                (str(r[0]), str(r[1]))
                                for r in con.execute(
                                    "SELECT DISTINCT platform, session_id FROM calls WHERE file_path = ?",
                                    (res.file_path,),
                                ).fetchall()
                            ]
                        )
                        con.execute("SAVEPOINT sp_file")
                        try:
                            data_changed = self._upsert_file_result(con, res)
                        except Exception:
                            con.execute("ROLLBACK TO SAVEPOINT sp_file")
                            con.execute("RELEASE SAVEPOINT sp_file")
                            if pf in ("Grok Build", "DSH"):
                                raise
                            failed_tail_paths.add(res.file_path)
                            continue
                        else:
                            con.execute("RELEASE SAVEPOINT sp_file")
                        remember_sessions(res)
                        parsed_count += 1
                        succeeded_parse_paths.add(str(path))
                        if out_st is not None:
                            committed_snap = self._pending_tail_committed.get(res.file_path)
                            if committed_snap is not None:
                                out_st["_committed"] = committed_snap
                            pending_tail_updates[res.file_path] = out_st
                        else:
                            failed_tail_paths.add(res.file_path)
                        if data_changed:
                            changed_platforms.add(pf)
                            touched_turn_keys.update(old_file_sids)
                            if res.session is not None:
                                touched_turn_keys.add((res.session.platform, res.session.session_id))
                            for xs in res.extra_sessions:
                                touched_turn_keys.add((xs.platform, xs.session_id))
                            for c in res.calls:
                                touched_turn_keys.add((c.platform, c.session_id))
                finally:
                    if self._pending_displaced_turn_keys:
                        touched_turn_keys.update(self._pending_displaced_turn_keys)
                    if self._pending_changed_dims:
                        changed_dims.update(self._pending_changed_dims)
                    min_mutated_ts = self._pending_min_mutated_ts
                    self._active_tail_hints = {}
                    self._pending_tail_committed = {}
                    self._pending_displaced_turn_keys = set()
                    self._pending_changed_dims = set()
                    self._pending_min_mutated_ts = None

                # Reconcile & index ephemeral `codex-bridge` fallback sources strictly AFTER real Codex rollouts
                # so authoritative `~/.codex/sessions/` files always win by `thread_id` with zero double-counting.
                # Skip the expensive UNION scan on warm no-op syncs when no real Codex files changed.
                need_bridge_prune = (not was_synced) or ("Codex" in changed_platforms)
                bridge_pruned = 0
                real_codex_sids: set[str] = set()
                if need_bridge_prune:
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
                    if stale_bridge_sids:
                        _ensure_write_tx()
                    for stale_sid in stale_bridge_sids:
                        row_min_b = con.execute(
                            "SELECT MIN(ts) FROM calls WHERE platform = 'Codex' AND session_id = ? AND file_path LIKE 'codex-bridge:%'",
                            (stale_sid,),
                        ).fetchone()
                        if row_min_b is not None and row_min_b[0] is not None:
                            b_ts_v = float(row_min_b[0])
                            if min_mutated_ts is None or b_ts_v < min_mutated_ts:
                                min_mutated_ts = b_ts_v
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

                bridge_clean_set: dict[str, tuple[int, int, int]] = {}
                bridge_clean_del: set[str] = set()
                if parsed_bridge_files:
                    self._pending_min_mutated_ts = min_mutated_ts
                    try:
                        for bkind, vpath, bm, bs, bino, bres in parsed_bridge_files:
                            _ensure_write_tx()
                            old_bridge_sids = [
                                (str(r[0]), str(r[1]))
                                for r in con.execute(
                                    "SELECT DISTINCT platform, session_id FROM calls WHERE file_path = ?",
                                    (bres.file_path,),
                                ).fetchall()
                            ]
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
                                bridge_clean_set[vpath] = (bino, bm, bs)
                                bridge_clean_del.discard(vpath)
                            else:
                                bridge_clean_del.add(vpath)
                                bridge_clean_set.pop(vpath, None)
                            remember_sessions(bres)
                            parsed_count += 1
                            if bridge_data_changed:
                                changed_platforms.add("Codex")
                                changed_dims.add(("Codex", "*", "*"))
                                touched_turn_keys.update(old_bridge_sids)
                                if bres.session is not None:
                                    touched_turn_keys.add((bres.session.platform, bres.session.session_id))
                                for xs in bres.extra_sessions:
                                    touched_turn_keys.add((xs.platform, xs.session_id))
                                for c in bres.calls:
                                    touched_turn_keys.add((c.platform, c.session_id))
                    finally:
                        min_mutated_ts = self._pending_min_mutated_ts
                        self._pending_min_mutated_ts = None

                activity_changed_pfs = changed_platforms.copy()
                title_updated_pfs: set[str] = set()
                meta_updated = bridge_pruned
                attr_mutated_files: set[str] = set()
                title_clients: set[str] = set()
                if aux_changed or any(upserted_sids.values()):
                    _ensure_write_tx()
                    # A competing writer may have committed while Phase 1 was parsing.
                    if aux_changed:
                        gen_row = con.execute(
                            "SELECT mtime_ns FROM indexed_files WHERE file_path = ?", (_META_DB_GEN,),
                        ).fetchone()
                        if gen_row and int(gen_row[0]) > observed_db_gen:
                            observed_db_gen = int(gen_row[0])
                            external_db_gen_advanced = True
                    with self._mem_cache_lock:
                        if external_db_gen_advanced or db_file_replaced:
                            self._reset_title_maps()
                        old_agy = self._last_synced_agy_titles
                        old_codex = self._last_synced_codex_titles
                        old_parents = self._last_synced_codex_parents

                    for platform, current, previous in (
                        ("Antigravity", agy_raw, old_agy), ("Codex", codex_titles, old_codex),
                    ):
                        fresh = upserted_sids[platform]
                        for sid in (current if aux_changed else fresh):
                            raw = current.get(sid)
                            if not raw or (sid not in fresh and previous.get(sid) == raw):
                                continue
                            title = _clean_cached_title(raw)
                            if not title:
                                continue
                            cur = con.execute(
                                "UPDATE sessions SET title = ? WHERE platform = ? AND session_id = ? AND title != ?",
                                (title, platform, sid, title),
                            )
                            if cur.rowcount:
                                meta_updated += cur.rowcount
                                title_updated_pfs.add(platform)
                                changed_platforms.add(platform)
                                client, fp = con.execute(
                                    "SELECT client, file_path FROM sessions WHERE platform = ? AND session_id = ?",
                                    (platform, sid),
                                ).fetchone()
                                title_clients.add(client)
                                if platform == "Codex":
                                    attr_mutated_files.add(fp)
                    fresh_codex = upserted_sids["Codex"]
                    for cid in (codex_parents if aux_changed else fresh_codex):
                        pid = codex_parents.get(cid)
                        if not pid or (cid not in fresh_codex and old_parents.get(cid) == pid):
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
                            parent_edges_mutated = True
                            changed_platforms.add("Codex")
                            for rf_row in con.execute(
                                "SELECT file_path FROM sessions WHERE platform = 'Codex' AND session_id = ?",
                                (cid,),
                            ).fetchall():
                                attr_mutated_files.add(str(rf_row[0]))

                # Reconcile & self-heal T3 attribution cleanly in one table scan + bounded multi-hop child propagation
                if t3_reconcile_needed:
                    all_sess_rows = [
                        (
                            str(r[0]),
                            str(r[1]),
                            str(r[2] or ""),
                            str(r[3] or "native"),
                            str(r[4] or ""),
                            str(r[5] or ""),
                            str(r[6] or ""),
                        )
                        for r in con.execute(
                            "SELECT platform, session_id, parent_session_id, client, originator, file_path, title FROM sessions WHERE platform NOT IN ('Grok Build', 'DSH')"
                        ).fetchall()
                    ]
                    t3_lower_map = {str(k).lower(): str(v) for k, v in t3_map.items()}

                    def _match_t3_key(pf_v: str, sid_v: str) -> str | None:
                        sl = sid_v.lower()
                        if sl in t3_lower_map:
                            return sl
                        if pf_v == "Pi":
                            um = _T3_UUID_RE.search(sl)
                            if um and um.group(0) in t3_lower_map:
                                return um.group(0)
                        return None

                    def _is_self_t3(orig_v: str, fp_v: str) -> bool:
                        return ("antigravity-acp" in fp_v) or ("t3" in orig_v.lower())

                    target_t3_pks: set[tuple[str, str]] = set()
                    matched_t3_keys: dict[tuple[str, str], str] = {}
                    t3_sids_by_pf: dict[str, set[str]] = {}
                    for s_pf, s_sid, s_pid, s_cli, s_orig, s_fp, _s_title in all_sess_rows:
                        pk = (s_pf, s_sid)
                        mk = _match_t3_key(s_pf, s_sid)
                        if mk is not None:
                            target_t3_pks.add(pk)
                            matched_t3_keys[pk] = mk
                            t3_sids_by_pf.setdefault(s_pf, set()).add(s_sid.lower())
                        elif _is_self_t3(s_orig, s_fp):
                            target_t3_pks.add(pk)
                            t3_sids_by_pf.setdefault(s_pf, set()).add(s_sid.lower())
                        elif s_pid and _match_t3_key(s_pf, s_pid) is not None:
                            target_t3_pks.add(pk)
                            t3_sids_by_pf.setdefault(s_pf, set()).add(s_sid.lower())
                        elif not t3_can_revoke and s_cli == "t3":
                            t3_sids_by_pf.setdefault(s_pf, set()).add(s_sid.lower())

                    # Bounded multi-hop parent_session_id -> child subagent propagation (max 8 hops)
                    for _hop in range(8):
                        added_hop = False
                        for s_pf, s_sid, s_pid, _s_cli, _s_orig, _s_fp, _s_title in all_sess_rows:
                            if not s_pid:
                                continue
                            pk = (s_pf, s_sid)
                            if pk in target_t3_pks:
                                continue
                            pf_set = t3_sids_by_pf.get(s_pf)
                            if pf_set and s_pid.lower() in pf_set:
                                target_t3_pks.add(pk)
                                pf_set.add(s_sid.lower())
                                added_hop = True
                        if not added_hop:
                            break

                    # 1. Promote matched / self-attributed / child sessions & calls to client='t3'
                    for s_pf, s_sid, _s_pid, s_cli, _s_orig, s_fp, s_title in all_sess_rows:
                        pk = (s_pf, s_sid)
                        if pk in target_t3_pks and s_cli != "t3":
                            _ensure_write_tx()
                            cur = con.execute(
                                "UPDATE sessions SET client = 't3' WHERE platform = ? AND session_id = ? AND client != 't3'",
                                (s_pf, s_sid),
                            )
                            if cur.rowcount:
                                con.execute(
                                    "UPDATE calls SET client = 't3' WHERE platform = ? AND session_id = ? AND client != 't3'",
                                    (s_pf, s_sid),
                                )
                                t3_calls_mutated = True
                                meta_updated += cur.rowcount
                                changed_platforms.add(s_pf)
                                meta_global_changed = True
                                if s_fp:
                                    attr_mutated_files.add(s_fp)
                        t3_k = matched_t3_keys.get(pk)
                        if t3_k is not None:
                            raw_t3_title = t3_lower_map.get(t3_k, "")
                            if not raw_t3_title or (s_title and "会话 " not in s_title):
                                continue
                            safe_t3_title = _clean_cached_title(raw_t3_title)
                            if safe_t3_title and s_title != safe_t3_title:
                                _ensure_write_tx()
                                cur_t = con.execute(
                                    """
                                    UPDATE sessions
                                    SET title = ?
                                    WHERE platform = ? AND session_id = ?
                                      AND (title LIKE '%会话 %' OR title = '')
                                      AND title != ?
                                    """,
                                    (safe_t3_title, s_pf, s_sid, safe_t3_title),
                                )
                                if cur_t.rowcount:
                                    meta_updated += cur_t.rowcount
                                    changed_platforms.add(s_pf)
                                    title_updated_pfs.add(s_pf)
                                    title_clients.add("t3")
                                    if s_fp:
                                        attr_mutated_files.add(s_fp)

                    # Repair any split-brain calls whose session is already client='t3'
                    if target_t3_pks:
                        orphan_rows = con.execute(
                            """
                            SELECT DISTINCT c.platform, c.file_path FROM calls c
                            JOIN sessions s ON s.platform = c.platform AND s.session_id = c.session_id
                            WHERE s.client = 't3' AND c.client != 't3'
                            """
                        ).fetchall()
                        if orphan_rows:
                            _ensure_write_tx()
                            cur_oc = con.execute(
                                """
                                UPDATE calls SET client = 't3'
                                WHERE client != 't3'
                                  AND EXISTS (
                                      SELECT 1 FROM sessions s
                                      WHERE s.platform = calls.platform
                                        AND s.session_id = calls.session_id
                                        AND s.client = 't3'
                                  )
                                """
                            )
                            if cur_oc.rowcount:
                                t3_calls_mutated = True
                                meta_updated += cur_oc.rowcount
                                for orow in orphan_rows:
                                    changed_platforms.add(str(orow[0]))
                                    if orow[1]:
                                        attr_mutated_files.add(str(orow[1]))
                                meta_global_changed = True

                    # 2. Revoke stale client='t3' ONLY when T3 state is authoritative (never on transient fail / degraded read!)
                    if t3_can_revoke:
                        for s_pf, s_sid, _s_pid, s_cli, s_orig, s_fp, _s_title in all_sess_rows:
                            if s_cli != "t3":
                                continue
                            if _is_self_t3(s_orig, s_fp):
                                continue
                            if (s_pf, s_sid) not in target_t3_pks:
                                _ensure_write_tx()
                                cur = con.execute(
                                    "UPDATE sessions SET client = 'native' WHERE platform = ? AND session_id = ? AND client = 't3'",
                                    (s_pf, s_sid),
                                )
                                if cur.rowcount:
                                    con.execute(
                                        "UPDATE calls SET client = 'native' WHERE platform = ? AND session_id = ? AND client = 't3'",
                                        (s_pf, s_sid),
                                    )
                                    t3_calls_mutated = True
                                    meta_updated += cur.rowcount
                                    changed_platforms.add(s_pf)
                                    meta_global_changed = True
                                    if s_fp:
                                        attr_mutated_files.add(s_fp)

                claude_reparse_ok = claude_sidecar_targets.issubset(succeeded_parse_paths)
                pi_reparse_ok = pi_sidecar_targets.issubset(succeeded_parse_paths)

                meta_persisted = False
                if claude_otel_changed and claude_reparse_ok:
                    _ensure_write_tx()
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, ?, ?, 0, 0, ?, 0)
                        """,
                        (_META_CLAUDE_OTEL, _META_PLATFORM, claude_otel_mtime_ns, claude_otel_size, cur_otel_meta_json),
                    )
                    meta_persisted = True
                if pi_sc_changed and pi_reparse_ok:
                    _ensure_write_tx()
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, ?, ?, 0, 0, ?, 0)
                        """,
                        (_META_PI_SIDECARS, _META_PLATFORM, pi_sc_mtime_ns, pi_sc_size, cur_pi_meta_json),
                    )
                    meta_persisted = True
                if aux_sig_mismatch and not t3_failed_this_sync and t3_res.authoritative:
                    _ensure_write_tx()
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, 0, 0, 0, 0, ?, 0)
                        """,
                        (_META_AUX_SIG, _META_PLATFORM, new_aux_sig_json),
                    )
                    meta_persisted = True
                if t3_reconcile_mismatch and t3_res.authoritative and cur_t3_reconcile_json:
                    _ensure_write_tx()
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, 0, 0, 0, 0, ?, 0)
                        """,
                        (_META_T3_RECONCILE, _META_PLATFORM, cur_t3_reconcile_json),
                    )
                    meta_persisted = True

                semantic_mutated = bool(removed or changed_platforms or meta_updated or meta_global_changed)
                new_db_gen = observed_db_gen
                if semantic_mutated:
                    _ensure_write_tx()
                    row_gen_tx = con.execute(
                        "SELECT mtime_ns FROM indexed_files WHERE file_path = ?",
                        (_META_DB_GEN,),
                    ).fetchone()
                    db_gen_in_tx = int(row_gen_tx[0]) if row_gen_tx is not None else 0
                    if db_gen_in_tx > observed_db_gen:
                        observed_db_gen = db_gen_in_tx
                        if observed_db_gen > self._last_db_gen:
                            external_db_gen_advanced = True
                    new_db_gen = max(observed_db_gen, self._last_db_gen) + 1
                    con.execute(
                        """
                        INSERT OR REPLACE INTO indexed_files
                        (file_path, platform, mtime_ns, size_bytes, error_count, checkpoint_count, rate_limit_json, rate_limit_ts)
                        VALUES (?, ?, ?, 0, 0, 0, NULL, 0)
                        """,
                        (_META_DB_GEN, _META_PLATFORM, new_db_gen),
                    )
                    meta_persisted = True

                did_write = bool(removed or parsed_count or meta_updated or meta_persisted)
                if did_write:
                    with self._mem_cache_lock:
                        self._inproc_write_inflight = True
                        self._inproc_write_done.clear()
                    con.commit()
                    if semantic_mutated:
                        self._bump_inproc_db_write_seq()
                elif con.in_transaction:
                    con.rollback()

                # Strictly AFTER commit succeeds, verify latest DB generation & advance in-memory state
                if not semantic_mutated:
                    row_gen_post = con.execute(
                        "SELECT mtime_ns FROM indexed_files WHERE file_path = ?",
                        (_META_DB_GEN,),
                    ).fetchone()
                    post_gen = int(row_gen_post[0]) if row_gen_post is not None else 0
                    if post_gen > observed_db_gen:
                        observed_db_gen = post_gen
                    if observed_db_gen > self._last_db_gen:
                        external_db_gen_advanced = True
                    new_db_gen = max(new_db_gen, observed_db_gen)

                for _, result in grok_results:
                    if not result.file_path.startswith("grok-build:account:"):
                        self._grok_windows[result.file_path] = [
                            (c.session_id, c.ts, c.ts + (c.duration_sec or 0) + c.tool_sec) for c in result.calls
                        ]
                for fp in removed_bridge_clean:
                    self._grok_windows.pop(fp, None)
                    self._bridge_clean_tail.pop(fp, None)
                    self._tail_parse_cache.pop(fp, None)
                for vp in bridge_clean_del:
                    self._bridge_clean_tail.pop(vp, None)
                self._bridge_clean_tail.update(bridge_clean_set)

                if external_db_gen_advanced or claude_otel_changed or pi_sc_changed:
                    self._tail_parse_cache.clear()
                else:
                    for fp_fail in failed_tail_paths | attr_mutated_files:
                        self._tail_parse_cache.pop(fp_fail, None)
                    for fp_ok, st_ok in pending_tail_updates.items():
                        if fp_ok in attr_mutated_files:
                            continue
                        self._tail_parse_cache[fp_ok] = st_ok
                        self._tail_parse_cache.move_to_end(fp_ok)
                    while len(self._tail_parse_cache) > _TAIL_PARSE_CACHE_MAX:
                        self._tail_parse_cache.popitem(last=False)

                cur_installed: set[str] | None = None
                if (
                    removed
                    or changed_platforms
                    or meta_updated
                    or external_db_gen_advanced
                    or self._known_installed_pfs is None
                ):
                    cur_installed = {str(r[0]) for r in con.execute("SELECT DISTINCT platform FROM calls")}
                    if (
                        (removed or changed_platforms or meta_updated or external_db_gen_advanced)
                        and self._known_installed_pfs is not None
                        and cur_installed != self._known_installed_pfs
                    ):
                        meta_global_changed = True

                # Refresh in-memory indexed_files snapshot & committed sidecar offsets after mutations or external advance
                if did_write or not was_synced or db_reloaded_this_sync or external_db_gen_advanced:
                    fresh_existing, fresh_meta, fresh_db_gen = self._load_index_snapshot(con)
                    self._existing_files = fresh_existing
                    self._meta_rows = fresh_meta
                    self._total_files_cached = len(fresh_existing)
                    self._total_calls_cached = int(con.execute("SELECT COUNT(*) FROM calls").fetchone()[0])
                    self._claude_otel_offset = self._parse_otel_meta_row(fresh_meta.get(_META_CLAUDE_OTEL))["offset"]
                    self._pi_sc_offsets = {
                        sp: info["offset"]
                        for sp, info in self._parse_pi_meta_row(fresh_meta.get(_META_PI_SIDECARS)).items()
                    }
                    if newly_found_bridge_orig:
                        self._has_codex_bridge_originator = True
                    elif external_db_gen_advanced:
                        self._has_codex_bridge_originator = (
                            con.execute(
                                "SELECT 1 FROM sessions WHERE platform = 'Codex' AND LOWER(originator) LIKE '%bridge%' LIMIT 1"
                            ).fetchone()
                            is not None
                        )
                    if fresh_db_gen > new_db_gen:
                        external_db_gen_advanced = True
                    new_db_gen = max(new_db_gen, fresh_db_gen)

                total_files = self._total_files_cached
                total_calls = self._total_calls_cached

                # Close connection BEFORE recording external DB sig so post-close WAL checkpoint is captured!
                con.close()
                con = None
                self._last_db_sig = self._db_external_sig()

                # Advance aux signature strictly AFTER transaction commit succeeds (and only if T3 read was authoritative)
                if not t3_failed_this_sync and t3_res.authoritative:
                    self._aux_sig = new_aux_sig
                    self._last_degraded_aux_sig = None
                    self._last_reconciled_t3_digest = cur_t3_map_digest
                elif t3_res.opened_ok and not t3_res.authoritative:
                    self._last_degraded_aux_sig = new_aux_sig
                    self._last_reconciled_t3_digest = cur_t3_map_digest
                elapsed_ms = (time.perf_counter() - t0) * 1000.0

                with self._mem_cache_lock:
                    if external_db_gen_advanced or db_file_replaced or self.db_epoch != title_epoch:
                        self._reset_title_maps()
                    elif compare_titles:
                        self._last_synced_agy_titles = agy_raw
                        self._last_synced_codex_titles = codex_titles
                        self._last_synced_codex_parents = codex_parents
                    if cur_db_fid is not None:
                        self._db_file_id = cur_db_fid
                    if db_file_replaced or external_db_gen_advanced:
                        self.db_epoch += 1
                        self.clear_window_parts()
                    if removed or changed_platforms or meta_updated or external_db_gen_advanced or db_file_replaced:
                        self.revision += 1
                        cur_rev = self.revision
                        if external_db_gen_advanced or db_file_replaced:
                            for h in HARNESS_REGISTRY:
                                pid = h["id"]
                                self.platform_revisions[pid] = self.platform_revisions.get(pid, 0) + 1
                            for cpf in changed_platforms:
                                if cpf not in self.platform_revisions:
                                    self.platform_revisions[cpf] = 1
                        else:
                            for cpf in changed_platforms:
                                self.platform_revisions[cpf] = self.platform_revisions.get(cpf, 0) + 1

                        # Update fine-grained client / platform+client / model+client revisions
                        global_dim_bump = bool(
                            external_db_gen_advanced
                            or db_file_replaced
                            or removed
                            or bridge_pruned > 0
                            or t3_calls_mutated
                            or parent_edges_mutated
                            or meta_global_changed
                            or not was_synced
                        )
                        if global_dim_bump:
                            self._dim_rev_floor = cur_rev
                            self.client_revisions["all"] = cur_rev
                            self.client_revisions["native"] = cur_rev
                            self.client_revisions["t3"] = cur_rev
                        else:
                            if title_updated_pfs:
                                self.client_revisions["all"] = cur_rev
                                for client in title_clients:
                                    self.client_revisions[client] = cur_rev
                            for cpf in title_updated_pfs:
                                for c_name in ("all", "native", "t3"):
                                    self.platform_client_revisions[(cpf, c_name)] = cur_rev
                                    self._pf_dim_floor[(cpf, c_name)] = cur_rev
                            # Track exact mutated (platform, model_display, client) dimensions
                            if changed_dims:
                                for d_pf, d_mod, d_cli in changed_dims:
                                    clis = ("all", "native", "t3") if d_cli == "*" else ("all", d_cli)
                                    for c_name in clis:
                                        self.client_revisions[c_name] = cur_rev
                                        self.platform_client_revisions[(d_pf, c_name)] = cur_rev
                                        if d_mod == "*":
                                            self._pf_dim_floor[(d_pf, c_name)] = cur_rev
                                        else:
                                            self.model_client_revisions[(d_pf, d_mod, c_name)] = cur_rev
                            else:
                                # Fallback conservative bump for any changed platform without recorded call diffs
                                for cpf in activity_changed_pfs:
                                    for c_name in ("all", "native", "t3"):
                                        self.client_revisions[c_name] = cur_rev
                                        self.platform_client_revisions[(cpf, c_name)] = cur_rev
                                        self._pf_dim_floor[(cpf, c_name)] = cur_rev

                        if cur_installed is not None:
                            self._known_installed_pfs = cur_installed
                        if global_dim_bump:
                            self._annual_activity_cache.clear()
                            self._annual_pf_sql_cache.clear()
                            self._codex_sids_cache = None
                        elif activity_changed_pfs:
                            # Platform-scoped & client-scoped invalidation: preserve untouched platforms/clients!
                            for ak in [k for k in self._annual_pf_sql_cache if k[0] in activity_changed_pfs]:
                                self._annual_pf_sql_cache.pop(ak, None)
                            if "Codex" in activity_changed_pfs:
                                self._codex_sids_cache = None
                            touched_clients = {"all"}
                            if changed_dims:
                                for _dpf, _dmod, dcli in changed_dims:
                                    if dcli == "*":
                                        touched_clients.update(("native", "t3"))
                                    else:
                                        touched_clients.add(dcli)
                            else:
                                touched_clients.update(("native", "t3"))
                            for ak in [
                                k for k in self._annual_activity_cache
                                if len(k) < 2 or k[1] in touched_clients
                            ]:
                                self._annual_activity_cache.pop(ak, None)
                        now_dt_m = datetime.fromtimestamp(time.time())
                        cur_month_start_ts = datetime(now_dt_m.year, now_dt_m.month, 1).timestamp()
                        if (
                            external_db_gen_advanced
                            or db_file_replaced
                            or removed
                            or bridge_pruned > 0
                            or t3_calls_mutated
                            or parent_edges_mutated
                            or not was_synced
                            or (min_mutated_ts is not None and min_mutated_ts < cur_month_start_ts)
                        ):
                            self._archive_hist_epoch += 1
                            self._archive_hist_cache = None
                        self._source_summary_cache = None
                    elif cur_installed is not None and self._known_installed_pfs is None:
                        self._known_installed_pfs = cur_installed
                    if meta_global_changed or external_db_gen_advanced:
                        self.meta_revision += 1
                        self._source_summary_cache = None
                    self._skydive_sig = skydive_sig
                    self._cursor_quota_sig = cursor_quota_sig
                    self._cursor_files_sig = cursor_files_sig
                    # Directly displayed quota metadata has no SQLite row to update.
                    if cursor_quota_changed:
                        meta_updated += 1
                    if (
                        skydive_aux_changed or t3_calls_mutated or meta_updated > 0
                        or external_db_gen_advanced or db_file_replaced
                    ):
                        self.aux_revision += 1
                    if not was_synced:
                        self._annual_activity_cache.clear()
                        self._annual_pf_sql_cache.clear()
                        self._codex_sids_cache = None
                        self._archive_hist_cache = None
                        self._source_summary_cache = None
                    prev_db_gen = int(self._last_db_gen)
                    if (
                        external_db_gen_advanced
                        or removed
                        or bridge_pruned > 0
                        or t3_calls_mutated
                        or not was_synced
                        or self._turns_ver_sig is None
                        or self._turns_ver_sig[0] != prev_db_gen
                    ):
                        self._turns_ver_cache.clear()
                    else:
                        for tk in touched_turn_keys:
                            self._turns_ver_cache.pop(tk, None)
                    self._turns_ver_sig = (int(new_db_gen), self._last_db_sig)
                    self._last_db_gen = new_db_gen
                    self._inproc_write_inflight = False
                    self._inproc_write_done.set()
                    self._has_synced_once = True
                    self.last_scan_ms = round(elapsed_ms, 1)
                    self.last_scan_ts = time.time()
            except Exception:
                if con is not None:
                    try:
                        if con.in_transaction:
                            con.rollback()
                    except Exception:
                        pass
                self._reset_title_maps()
                self._existing_files = None
                self._last_db_sig = None
                self._tail_parse_cache.clear()
                raise
            finally:
                with self._mem_cache_lock:
                    if self._inproc_write_inflight:
                        self._inproc_write_inflight = False
                        self._inproc_write_done.set()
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
        """Upsert parsed file data differentially, returning True ONLY if semantic DB content changed."""
        all_sessions = ([res.session] if res.session is not None else []) + list(res.extra_sessions)
        sess_by_pk: dict[tuple[str, str], tuple[Any, ...]] = {}
        sess_obj_by_pk: dict[tuple[str, str], Any] = {}
        for s in all_sessions:
            spk = (s.platform, s.session_id)
            sess_by_pk[spk] = (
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
            sess_obj_by_pk[spk] = s

        # Cross-session & cross-file global deduplication by provider response_id/request_id (`dedup_key`):
        # - Intra-file: keep the best-ranked (lowest `(dedup_rank, ts, turn_index)`) event per `dedup_key`.
        # - Cross-file: canonical origin (`dedup_rank=0`, e.g. parent AGY session or primary Codex rollout)
        #   always beats secondary copies (`dedup_rank=1`, e.g. forked AGY history or T3 codex-samples).
        deduped_calls = list(res.calls)
        intra_best: dict[str, tuple[tuple[int, float, int], int]] = {}
        for idx_c, c in enumerate(deduped_calls):
            dk = str(c.dedup_key or "")
            if not dk:
                continue
            rk = (int(c.dedup_rank or 0), float(c.ts), int(c.turn_index))
            prev = intra_best.get(dk)
            if prev is None or rk < prev[0]:
                intra_best[dk] = (rk, idx_c)
        if intra_best:
            keep_idxs = {v[1] for v in intra_best.values()}
            deduped_calls = [
                c for idx_c, c in enumerate(deduped_calls)
                if not c.dedup_key or idx_c in keep_idxs
            ]

        displaced_other_rows: list[tuple[str, str, str]] = []
        cand_dkeys = sorted({str(c.dedup_key) for c in deduped_calls if c.dedup_key})
        if cand_dkeys:
            other_by_dk: dict[str, list[tuple[str, str, int, float, str]]] = {}
            for off in range(0, len(cand_dkeys), 500):
                chunk = cand_dkeys[off : off + 500]
                ph = ",".join("?" for _ in chunk)
                for dk_r, fp_r, cid_r, rk_r, ts_r, sid_r in con.execute(
                    f"SELECT dedup_key, file_path, call_id, dedup_rank, ts, session_id "
                    f"FROM calls WHERE platform = ? AND dedup_key != '' AND dedup_key IN ({ph}) AND file_path != ?",
                    (res.platform, *chunk, res.file_path),
                ).fetchall():
                    other_by_dk.setdefault(str(dk_r), []).append(
                        (str(fp_r), str(cid_r), int(rk_r), float(ts_r), str(sid_r))
                    )
            if other_by_dk:
                kept_after_global = []
                for c in deduped_calls:
                    dk = str(c.dedup_key or "")
                    others = other_by_dk.get(dk) if dk else None
                    if not others:
                        kept_after_global.append(c)
                        continue
                    cand_ord = (int(c.dedup_rank or 0), float(c.ts), str(c.session_id))
                    best_other_ord = min((o[2], o[3], o[4]) for o in others)
                    if best_other_ord <= cand_ord:
                        # Another file already owns the canonical record for this provider call ID
                        continue
                    # This file holds the higher-priority canonical record -> displace stale copies
                    displaced_tkeys = getattr(self, "_pending_displaced_turn_keys", None)
                    for o_fp, o_cid, _, _, o_sid in others:
                        displaced_other_rows.append((res.platform, o_cid, o_fp))
                        if isinstance(displaced_tkeys, set):
                            displaced_tkeys.add((res.platform, o_sid))
                    kept_after_global.append(c)
                deduped_calls = kept_after_global

        insert_call_by_pk: dict[tuple[str, str], tuple[Any, ...]] = {}
        call_cmp_by_pk: dict[tuple[str, str], tuple[Any, ...]] = {}
        for c in deduped_calls:
            cost, saved = compute_cost_and_savings(
                c.model_raw,
                c.uncached_input,
                c.cache_read_tokens,
                c.cache_write_tokens,
                c.output_tokens,
                native_cost_usd=c.native_cost_usd,
                service_tier=c.service_tier,
                platform=c.platform,
                cache_write_1h=c.cache_write_1h_tokens,
                call_ts=c.ts,
                native_input_cost_usd=c.native_input_cost_usd,
                native_cache_read_cost_usd=c.native_cache_read_cost_usd,
                native_cache_write_cost_usd=c.native_cache_write_cost_usd,
            )
            if c.billed_cost_usd is not None and c.billed_cost_usd > 0:
                cost = c.billed_cost_usd
            dur_v = float(c.duration_sec) if c.duration_sec is not None else None
            ttft_v = float(c.ttft_sec) if c.ttft_sec is not None else None
            dec_v = float(c.decode_sec) if c.decode_sec is not None else None
            thk_v = float(c.thinking_sec) if c.thinking_sec is not None else None
            err_i = 1 if c.is_error else 0
            ret_i = 1 if c.is_retry else 0
            cmp_i = 1 if c.is_compaction else 0
            nat_i = 1 if c.has_native_timing else 0
            rcnt_i = int(c.retry_count or 0)
            ek_s = str(c.error_kind or "")
            es_s = str(c.error_summary or "")
            dk_s = str(c.dedup_key or "")
            dr_i = int(c.dedup_rank or 0)
            cpk = (c.platform, c.call_id)
            insert_call_by_pk[cpk] = (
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
                ek_s,
                es_s,
                dk_s,
                dr_i,
            )
            call_cmp_by_pk[cpk] = (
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
                ek_s,
                es_s,
                dk_s,
                dr_i,
            )
        if displaced_other_rows:
            con.executemany(
                "DELETE FROM calls WHERE platform = ? AND call_id = ? AND file_path = ?",
                displaced_other_rows,
            )
        new_meta = (
            int(res.error_count),
            int(res.checkpoint_count),
            res.rate_limit_json,
            float(res.rate_limit_ts),
        )
        pending_map = getattr(self, "_pending_tail_committed", None)
        if isinstance(pending_map, dict):
            pending_map[res.file_path] = (new_meta, sess_by_pk, call_cmp_by_pk)

        old_meta_row = con.execute(
            "SELECT error_count, checkpoint_count, rate_limit_json, rate_limit_ts "
            "FROM indexed_files WHERE file_path = ?",
            (res.file_path,),
        ).fetchone()

        _INSERT_CALL_SQL = """
                INSERT OR REPLACE INTO calls (
                    platform, session_id, call_id, file_path, ts,
                    model_raw, model_display, model_sub, client,
                    uncached_input, cache_read, cache_write, output_tokens, reasoning_tokens,
                    total_input, total_tokens, cost_usd, saved_usd,
                    duration_sec, ttft_sec, tool_sec, gap_sec,
                    cmd, is_error, is_retry, is_compaction, has_native_timing, turn_index,
                    retry_count, decode_sec, thinking_sec, error_kind, error_summary,
                    dedup_key, dedup_rank
                ) VALUES (
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?
                )
                """
        _INSERT_SESS_SQL = """
                INSERT OR REPLACE INTO sessions
                (platform, session_id, file_path, title, client, cwd, originator, updated_ts, extra_tag, parent_session_id, role_label)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """

        if old_meta_row is not None:
            old_meta = (
                int(old_meta_row[0]),
                int(old_meta_row[1]),
                old_meta_row[2],
                float(old_meta_row[3]),
            )
            old_sess_by_pk: dict[tuple[str, str], tuple[Any, ...]] | None = None
            old_calls_by_pk: dict[tuple[str, str], tuple[Any, ...]] | None = None

            # Fast in-memory differential comparison for validated incremental tail appends
            hints_map = getattr(self, "_active_tail_hints", None)
            hint_st = hints_map.get(res.file_path) if isinstance(hints_map, dict) else None
            if hint_st is not None and "_committed" in hint_st:
                h_meta, h_sess_by_pk, h_calls_by_pk = hint_st["_committed"]
                if old_meta == h_meta:
                    db_cnt = int(
                        con.execute(
                            "SELECT COUNT(*) FROM calls WHERE file_path = ?",
                            (res.file_path,),
                        ).fetchone()[0]
                    )
                    if db_cnt == len(h_calls_by_pk):
                        old_sess_by_pk = h_sess_by_pk
                        old_calls_by_pk = h_calls_by_pk

            if old_sess_by_pk is None or old_calls_by_pk is None:
                old_sess_by_pk = {}
                for r in con.execute(
                    """
                    SELECT platform, session_id, title, client, cwd, originator,
                           updated_ts, extra_tag, parent_session_id, role_label
                    FROM sessions WHERE file_path = ?
                    """,
                    (res.file_path,),
                ).fetchall():
                    t = tuple(r)
                    old_sess_by_pk[(str(t[0]), str(t[1]))] = t
                old_calls_by_pk = {}
                for r in con.execute(
                    """
                    SELECT platform, session_id, call_id, ts,
                           model_raw, model_display, model_sub, client,
                           uncached_input, cache_read, cache_write, output_tokens, reasoning_tokens,
                           total_input, total_tokens, cost_usd, saved_usd,
                           duration_sec, ttft_sec, tool_sec, gap_sec,
                           cmd, is_error, is_retry, is_compaction, has_native_timing, turn_index,
                           retry_count, decode_sec, thinking_sec, error_kind, error_summary,
                           dedup_key, dedup_rank
                    FROM calls WHERE file_path = ?
                    """,
                    (res.file_path,),
                ).fetchall():
                    t = tuple(r)
                    old_calls_by_pk[(str(t[0]), str(t[2]))] = t

            if not displaced_other_rows and old_meta == new_meta and old_sess_by_pk == sess_by_pk and old_calls_by_pk == call_cmp_by_pk:
                con.execute(
                    "UPDATE indexed_files SET mtime_ns = ?, size_bytes = ? WHERE file_path = ?",
                    (res.mtime_ns, res.size_bytes, res.file_path),
                )
                return False

            # Apply minimal differential deletes & upserts (no full DELETE + re-INSERT of unchanged rows!)
            def _note_mutated_ts(ts_val: float) -> None:
                cur_m = getattr(self, "_pending_min_mutated_ts", None)
                if cur_m is None or ts_val < cur_m:
                    self._pending_min_mutated_ts = ts_val

            dims_out = getattr(self, "_pending_changed_dims", None)
            if displaced_other_rows:
                _note_mutated_ts(0.0)
                if isinstance(dims_out, set):
                    dims_out.add((res.platform, "*", "*"))
            del_call_pks = [pk for pk in old_calls_by_pk if pk not in call_cmp_by_pk]
            if del_call_pks:
                for dpk in del_call_pks:
                    oc = old_calls_by_pk[dpk]
                    _note_mutated_ts(float(oc[3]))
                    if isinstance(dims_out, set):
                        dims_out.add((str(oc[0]), str(oc[5]), str(oc[7])))
                con.executemany(
                    "DELETE FROM calls WHERE platform = ? AND call_id = ? AND file_path = ?",
                    [(pk[0], pk[1], res.file_path) for pk in del_call_pks],
                )
            del_sess_pks = [pk for pk in old_sess_by_pk if pk not in sess_by_pk]
            if del_sess_pks:
                _note_mutated_ts(0.0)
                if isinstance(dims_out, set):
                    for dspk in del_sess_pks:
                        os_r = old_sess_by_pk[dspk]
                        dims_out.add((str(os_r[0]), "*", str(os_r[3])))
                con.executemany(
                    "DELETE FROM sessions WHERE platform = ? AND session_id = ? AND file_path = ?",
                    [(pk[0], pk[1], res.file_path) for pk in del_sess_pks],
                )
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
            sess_meta_changed = False
            for spk, sval in sess_by_pk.items():
                old_sv = old_sess_by_pk.get(spk)
                if old_sv != sval:
                    # Only treat non-updated_ts session metadata changes (e.g. title/client/parent) as platform-wide;
                    # normal updated_ts bumps from appended calls are already covered by exact call diffs below!
                    if old_sv is None or old_sv[:6] != sval[:6] or old_sv[7:] != sval[7:]:
                        sess_meta_changed = True
                        if old_sv is None or old_sv[8] != sval[8]:
                            _note_mutated_ts(0.0)
                        if isinstance(dims_out, set):
                            dims_out.add((str(sval[0]), "*", str(sval[3])))
                            if old_sv is not None and old_sv[3] != sval[3]:
                                dims_out.add((str(old_sv[0]), "*", str(old_sv[3])))
                    s = sess_obj_by_pk[spk]
                    con.execute(
                        _INSERT_SESS_SQL,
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
            diff_call_rows: list[tuple[Any, ...]] = []
            for cpk, ccmp in call_cmp_by_pk.items():
                old_cc = old_calls_by_pk.get(cpk)
                if old_cc != ccmp:
                    diff_call_rows.append(insert_call_by_pk[cpk])
                    _note_mutated_ts(float(ccmp[3]))
                    if old_cc is not None:
                        _note_mutated_ts(float(old_cc[3]))
                    if isinstance(dims_out, set):
                        dims_out.add((str(ccmp[0]), str(ccmp[5]), str(ccmp[7])))
                        if old_cc is not None and (old_cc[5] != ccmp[5] or old_cc[7] != ccmp[7]):
                            dims_out.add((str(old_cc[0]), str(old_cc[5]), str(old_cc[7])))
            if not diff_call_rows and not del_call_pks and not sess_meta_changed and not displaced_other_rows and isinstance(dims_out, set):
                # Metadata-only change (e.g., Codex rate_limit_json or error_count updated on indexed_files)
                dims_out.add((res.platform, "*", "*"))
            if diff_call_rows:
                con.executemany(_INSERT_CALL_SQL, diff_call_rows)
            return True

        # New file not yet in indexed_files
        cur_min_ts = getattr(self, "_pending_min_mutated_ts", None)
        if displaced_other_rows:
            cur_min_ts = 0.0
        for ccmp in call_cmp_by_pk.values():
            cts = float(ccmp[3])
            if cur_min_ts is None or cts < cur_min_ts:
                cur_min_ts = cts
        if cur_min_ts is not None:
            self._pending_min_mutated_ts = cur_min_ts
        dims_out = getattr(self, "_pending_changed_dims", None)
        if isinstance(dims_out, set):
            if displaced_other_rows:
                dims_out.add((res.platform, "*", "*"))
            for ccmp in call_cmp_by_pk.values():
                dims_out.add((str(ccmp[0]), str(ccmp[5]), str(ccmp[7])))
            if not call_cmp_by_pk:
                for sval in sess_by_pk.values():
                    dims_out.add((str(sval[0]), "*", str(sval[3])))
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
                _INSERT_SESS_SQL,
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

        if insert_call_by_pk:
            con.executemany(_INSERT_CALL_SQL, list(insert_call_by_pk.values()))
        if res.file_path.startswith("codex-bridge:") and not call_cmp_by_pk and not sess_by_pk:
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

    def get_committed_db_gen(self) -> int:
        """Return the last SQLite DB generation published to memory under `_mem_cache_lock`."""
        with self._mem_cache_lock:
            return int(self._last_db_gen)

    def get_db_epoch(self) -> int:
        """Return DB rebuild/external-mutation epoch (stable across normal in-process incremental syncs)."""
        with self._mem_cache_lock:
            return int(self.db_epoch)

    def get_cloud_slice_revs(
        self,
    ) -> tuple[
        int,
        int,
        int,
        int,
        int,
        dict[str, int],
        dict[tuple[str, str], int],
        dict[tuple[str, str], int],
        dict[tuple[str, str, str], int],
    ]:
        """Atomically snapshot fine-grained revisions for cloud slice/turn cache invalidation."""
        with self._mem_cache_lock:
            return (
                int(self.db_epoch),
                int(self.revision),
                int(self.meta_revision),
                int(self.aux_revision),
                int(self._dim_rev_floor),
                dict(self.client_revisions),
                dict(self.platform_client_revisions),
                dict(self._pf_dim_floor),
                dict(self.model_client_revisions),
            )

    def get_snapshot_generation(self) -> tuple[int, int]:
        """Return `(revision, meta_revision)` atomically under `_mem_cache_lock`."""
        with self._mem_cache_lock:
            return (self.revision, self.meta_revision)

    def get_snapshot_state(self) -> tuple[int, int, int]:
        """Return `(revision, meta_revision, committed_db_gen)` atomically under `_mem_cache_lock`."""
        with self._mem_cache_lock:
            return (self.revision, self.meta_revision, int(self._last_db_gen))

    def wait_for_inproc_write(self, timeout: float = 0.3) -> bool:
        with self._mem_cache_lock:
            if not self._inproc_write_inflight:
                return False
        self._inproc_write_done.wait(timeout)
        return True

    def reconcile_external_db_gen(self, observed_db_gen: int) -> bool:
        """Advance in-memory `db_gen` and clear stale caches when another process updated SQLite."""
        obs = int(observed_db_gen)
        with self._mem_cache_lock:
            if self._inproc_write_inflight:
                return False
            if obs > int(self._last_db_gen):
                self._reset_title_maps()
                for pid in self.platform_revisions.keys() | {h["id"] for h in HARNESS_REGISTRY}:
                    self.platform_revisions[pid] = self.platform_revisions.get(pid, 0) + 1
                self.meta_revision += 1
                self.aux_revision += 1
                self._last_db_gen = obs
                self.revision += 1
                self.db_epoch += 1
                self.clear_window_parts()
                self._archive_hist_epoch += 1
                self._archive_hist_cache = None
                self._dim_rev_floor = self.revision
                self.client_revisions["all"] = self.revision
                self.client_revisions["native"] = self.revision
                self.client_revisions["t3"] = self.revision
                self._annual_activity_cache.clear()
                self._annual_pf_sql_cache.clear()
                self._codex_sids_cache = None
                self._turns_ver_cache.clear()
                self._turns_ver_sig = None
                self._source_summary_cache = None
                return True
        return False

    def get_cached_turns_ver(
        self,
        keys: set[tuple[str, str]] | list[tuple[str, str]],
        *,
        expected_db_gen: int,
        db_sig: Any,
    ) -> dict[tuple[str, str], str]:
        """Return cached canonical `turnsVer` digests only when `(db_gen, external_db_sig)` strictly match."""
        sig = (int(expected_db_gen), db_sig)
        with self._mem_cache_lock:
            if self._turns_ver_sig != sig or not self._turns_ver_cache:
                return {}
            cache = self._turns_ver_cache
            return {k: cache[k] for k in keys if k in cache}

    def put_cached_turns_ver(
        self,
        entries: dict[tuple[str, str], str],
        *,
        expected_db_gen: int,
        db_sig: Any,
    ) -> bool:
        """Persist freshly computed `turnsVer` digests strictly for matching `(db_gen, external_db_sig)`."""
        if not entries:
            return False
        sig = (int(expected_db_gen), db_sig)
        with self._mem_cache_lock:
            if int(self._last_db_gen) != int(expected_db_gen):
                return False
            if self._turns_ver_sig != sig:
                self._turns_ver_cache.clear()
                self._turns_ver_sig = sig
            if len(self._turns_ver_cache) + len(entries) > 8192:
                self._turns_ver_cache.clear()
            self._turns_ver_cache.update(entries)
            return True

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
        *,
        expected_rev: int | None = None,
        expected_db_gen: int | None = None,
    ) -> bool:
        with self._mem_cache_lock:
            if expected_rev is not None and self.revision != expected_rev:
                return False
            if expected_db_gen is not None and self._last_db_gen != expected_db_gen:
                return False
            self._annual_activity_cache[key] = value
            self._annual_activity_cache.move_to_end(key)
            while len(self._annual_activity_cache) > 8:
                self._annual_activity_cache.popitem(last=False)
            return True

    set_cached_annual_activity = put_cached_annual_activity

    def clear_window_parts(self) -> None:
        with self._mem_cache_lock:
            self._window_parts.clear()
            self._window_part_bytes = 0

    def get_window_part(self, key: tuple[Any, ...]) -> Any:
        with self._mem_cache_lock:
            entry = self._window_parts.get(key)
            if entry is not None:
                self._window_parts.move_to_end(key)
                return entry[0]
            return None

    def put_window_part(self, key: tuple[Any, ...], part: Any, size: int) -> None:
        with self._mem_cache_lock:
            if key in self._window_parts or size > 24 * 1024 * 1024:
                return
            self._window_parts[key] = (part, size)
            self._window_part_bytes += size
            while len(self._window_parts) > 48 or self._window_part_bytes > 24 * 1024 * 1024:
                _, (_, cost) = self._window_parts.popitem(last=False)
                self._window_part_bytes -= cost

    def get_cached_annual_pf_sql(
        self,
        key: tuple[str, str, str, int, int],
    ) -> dict[tuple[int, int, int], int] | None:
        with self._mem_cache_lock:
            hit = self._annual_pf_sql_cache.get(key)
            if hit is not None:
                self._annual_pf_sql_cache.move_to_end(key)
                return dict(hit)
            return None

    def put_cached_annual_pf_sql(
        self,
        key: tuple[str, str, str, int, int],
        value: dict[tuple[int, int, int], int],
    ) -> None:
        with self._mem_cache_lock:
            self._annual_pf_sql_cache[key] = dict(value)
            self._annual_pf_sql_cache.move_to_end(key)
            while len(self._annual_pf_sql_cache) > 32:
                self._annual_pf_sql_cache.popitem(last=False)

    def get_cached_codex_sids(self, cdx_rev: int, db_epoch: int) -> set[str] | None:
        with self._mem_cache_lock:
            hit = self._codex_sids_cache
            if hit is not None and hit[0] == (cdx_rev, db_epoch):
                return set(hit[1])
            return None

    def put_cached_codex_sids(self, cdx_rev: int, db_epoch: int, sids: set[str]) -> None:
        with self._mem_cache_lock:
            self._codex_sids_cache = ((cdx_rev, db_epoch), set(sids))

    def get_cached_archive_hist(self, key: tuple[Any, ...]) -> list[dict[str, Any]] | None:
        with self._mem_cache_lock:
            hit = self._archive_hist_cache
            if hit is not None and hit[0] == key:
                return [
                    {**m, "byPf": dict(m.get("byPf") or {})}
                    for m in hit[1]
                ]
            return None

    def put_cached_archive_hist(self, key: tuple[Any, ...], months: list[dict[str, Any]]) -> None:
        with self._mem_cache_lock:
            self._archive_hist_cache = (
                key,
                [{**m, "byPf": dict(m.get("byPf") or {})} for m in months],
            )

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
                self._last_db_gen,
                self.t3_detected,
                self._unindexed_codex_zst_count,
                self._dsh_missing,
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
            "DSH": _format_display_path(self.dsh_sessions_dir),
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
            if pid == "DSH" and self._dsh_missing:
                det = True
                status_txt = (status_txt + " · " if fc else "") + f"{self._dsh_missing} 个 .jsonl.zstd 文件待解码（需 zstd 或 Python 3.14+）"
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
                self._last_db_gen,
                self.t3_detected,
                self._unindexed_codex_zst_count,
                self._dsh_missing,
                zstd_avail,
            )
            if cur_key == cache_key:
                self._source_summary_cache = (
                    cache_key,
                    dict(installed),
                    [dict(s) for s in sources],
                )
        return installed, sources
