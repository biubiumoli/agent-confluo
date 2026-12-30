"""Strictly loopback (127.0.0.1) zero-dependency HTTP server for Agent Confluo."""

from __future__ import annotations

import base64
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
import contextlib
import copy
import errno
import gzip
import hashlib
import inspect
import json
import re
import socket
import socketserver
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from . import __version__
from .aggregator import (
    _MOD_FIT_CACHE_LOCK,
    build_live_snapshot,
    get_archive_month_sessions,
    get_session_all_turns,
    list_archive_months,
)
try:
    from .aggregator import snapshot_cache_slot as _aggregator_snapshot_cache_slot
except ImportError:
    _aggregator_snapshot_cache_slot = None
from .cache import TelemetryStore
from .demo_data import build_demo_snapshot
from .otlp_receiver import (
    MAX_OTLP_RAW_BYTES,
    append_otlp_records,
    decode_otlp_body,
    extract_claude_otlp_timing_records,
    extract_grok_otlp_timing_records,
)
from .parsers import sync_agy_quota, sync_codex_quota
from .parsers.common import is_safe_regular_file
from .themes import default_themes_dir, load_external_themes, read_theme_asset
from .updater import check_for_updates, default_update_cache_path, load_cached_update_status


WEB_INDEX_PATH = Path(__file__).resolve().parent / "web" / "index.html"
WEB_ASSETS_CN_DIR = (Path(__file__).resolve().parent / "web" / "assets" / "cn").resolve()
_CN_ASSET_NAME_RE = re.compile(r"^[a-z0-9_-]{1,48}\.webp$")
_ART_ASSET_NAME_RE = re.compile(r"^[a-f0-9]{16}\.(?:webp|png|jpg)$")
_INLINE_ART_DATA_URI_RE = re.compile(rb"data:image/(webp|png|jpeg|jpg);base64,([A-Za-z0-9+/=]+)")
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_ADDR_IN_USE_ERRNOS = frozenset(
    code
    for code in (getattr(errno, "EADDRINUSE", None), getattr(errno, "WSAEADDRINUSE", None), 48, 98, 10048)
    if isinstance(code, int)
)
_AUTO_PORT_SCAN_LIMIT = 50
_MAX_POST_BYTES = 65536
_MAX_CONTENT_LENGTH_DIGITS = 16
_SNAPSHOT_CACHE_MAX = 32
_PRIMARY_RANGES: tuple[str, ...] = ("today", "1h", "1d", "7d", "14d", "30d")
_FAST_PRIMARY_RANGES: tuple[str, ...] = ("today", "1h", "1d", "7d", "14d")
_TURNS_CACHE_MAX = 32
_TURNS_CACHE_MAX_BYTES = 16 * 1024 * 1024
_ARCHIVE_CACHE_MAX = 32
_SCRIPT_TAG_RE = re.compile(rb"<script(?:\s[^>]*)?>(.*?)</script>", re.S | re.I)
_ETAG_TOKEN_RE = re.compile(r'(?:^|,)\s*(\*|(?:W/)?"[^"]*")\s*(?=,|$)')


def snapshot_cache_slot(rng: str, now_ts: float) -> Any:
    """Return a hashable cache slot aligned to the exact snapshot time-bucket grid."""
    if _aggregator_snapshot_cache_slot is not None:
        return _aggregator_snapshot_cache_slot(rng, now_ts)
    lt = time.localtime(now_ts)
    if rng == "1h":
        return (lt.tm_year, lt.tm_mon, lt.tm_mday, lt.tm_hour, lt.tm_min, lt.tm_isdst)
    return (lt.tm_year, lt.tm_mon, lt.tm_mday, lt.tm_hour, lt.tm_min // 10, lt.tm_isdst)


def _variant_etag(base_etag: str, *, gzipped: bool) -> str:
    """Return encoding-specific strong ETag (`\"<hash>-gz\"` for gzip vs `\"<hash>\"` for identity)."""
    if not gzipped or not base_etag:
        return base_etag
    if base_etag.startswith('"') and base_etag.endswith('"') and len(base_etag) >= 2:
        return f'{base_etag[:-1]}-gz"'
    return f"{base_etag}-gz"


def _etag_matches(inm_header: str, etag: str) -> bool:
    """Return True if an `If-None-Match` header matches `etag` via RFC 9110 §13.1.2 weak comparison."""
    raw = (inm_header or "").strip()
    if not raw or not etag:
        return False
    if raw == "*":
        return True
    target = etag[2:] if etag.startswith("W/") else etag
    for m in _ETAG_TOKEN_RE.finditer(raw):
        tok = m.group(1)
        if tok == "*":
            return True
        if tok.startswith("W/"):
            tok = tok[2:]
        if tok == target:
            return True
    return False


def _accepts_gzip(accept_encoding: str) -> bool:
    """Return True if an `Accept-Encoding` header allows gzip with q > 0."""
    if not accept_encoding:
        return False
    for part in accept_encoding.lower().split(","):
        item = part.strip()
        if not item:
            continue
        enc, *params = [p.strip() for p in item.split(";")]
        if enc != "gzip":
            continue
        q = 1.0
        for p in params:
            if p.startswith("q="):
                try:
                    q = float(p[2:])
                except ValueError:
                    q = 0.0
        if q > 0.0:
            return True
    return False


def _page_int(qs: dict[str, list[str]], name: str, default: int, cap: int = 2**31 - 1) -> int:
    try:
        return max(1, min(cap, int(qs.get(name, [str(default)])[0])))
    except ValueError:
        return default


def _pack_snapshot_entry(raw_bytes: bytes) -> tuple[bytes, bytes | None, str]:
    etag = f'"{hashlib.sha256(raw_bytes).hexdigest()[:16]}"'
    return raw_bytes, None, etag


def _pack_cached_json_entry(raw_bytes: bytes) -> tuple[bytes, bytes | None, str]:
    gz_bytes = gzip.compress(raw_bytes, compresslevel=5, mtime=0) if len(raw_bytes) >= 1024 else None
    etag = f'"{hashlib.sha256(raw_bytes).hexdigest()[:16]}"'
    return raw_bytes, gz_bytes, etag


def _unpack_snapshot_entry(entry: Any) -> tuple[bytes, bytes | None, str]:
    if isinstance(entry, tuple) and len(entry) == 3:
        return entry
    if isinstance(entry, (bytes, bytearray)):
        return _pack_snapshot_entry(bytes(entry))
    raise TypeError(f"Unsupported snapshot cache entry type: {type(entry)!r}")


_BUILD_SNAP_SIG_CACHE: tuple[Any, bool, bool] | None = None


def _invoke_build_live_snapshot(
    store: TelemetryStore,
    *,
    rng: str,
    pf: str,
    client: str,
    mod: str | None,
    mod_pf: str | None,
    include_turns: bool,
    quota_rev: int,
    mod_fit_cache: dict[tuple[str, str], dict[str, Any] | None],
    sessions_page: int | None = None,
    sessions_page_size: int = 8,
    fold_batch: bool = True,
) -> dict[str, Any]:
    """Call `build_live_snapshot`, forwarding `quota_rev`/`mod_fit_cache` when supported."""
    global _BUILD_SNAP_SIG_CACHE
    fn = build_live_snapshot
    cached = _BUILD_SNAP_SIG_CACHE
    if cached is not None and cached[0] is fn:
        has_qrev, has_fit = cached[1], cached[2]
    else:
        try:
            params = inspect.signature(fn).parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            has_qrev = has_var_kw or ("quota_rev" in params)
            has_fit = has_var_kw or ("mod_fit_cache" in params)
        except (TypeError, ValueError):
            has_qrev = False
            has_fit = False
        _BUILD_SNAP_SIG_CACHE = (fn, has_qrev, has_fit)

    kwargs: dict[str, Any] = {
        "rng": rng,
        "pf": pf,
        "client": client,
        "mod": mod,
        "mod_pf": mod_pf,
        "include_turns": include_turns,
    }
    if sessions_page is not None:
        kwargs.update(sessions_page=sessions_page, sessions_page_size=sessions_page_size, fold_batch=fold_batch)
    if has_qrev:
        kwargs["quota_rev"] = quota_rev
    if has_fit:
        kwargs["mod_fit_cache"] = mod_fit_cache
    return fn(store, **kwargs)


def _compute_html_csp(html_bytes: bytes) -> str:
    """Compute strict SHA-256 script-src CSP (zero 'unsafe-inline' for scripts)."""
    hashes: list[str] = []
    for m in _SCRIPT_TAG_RE.finditer(html_bytes):
        digest = base64.b64encode(hashlib.sha256(m.group(1)).digest()).decode("ascii")
        hashes.append(f"'sha256-{digest}'")
    script_src = " ".join(hashes) if hashes else "'none'"
    return (
        f"default-src 'self'; script-src {script_src}; style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; connect-src 'self'; font-src 'self' data:; base-uri 'none'; frame-ancestors 'none'"
    )


def _is_valid_host_header(host_headers: list[str], bound_port: int) -> bool:
    """Reject missing, duplicate, malformed, non-loopback, or wrong-port Host headers."""
    if len(host_headers) != 1:
        return False
    h = host_headers[0].strip().lower()
    if not h or any(c.isspace() for c in h):
        return False

    host: str
    port_str: str | None = None
    if h.startswith("["):
        end = h.find("]")
        if end < 0:
            return False
        host = h[1:end]
        rest = h[end + 1 :]
        if rest:
            if not rest.startswith(":"):
                return False
            port_str = rest[1:]
    elif ":" in h:
        host, port_str = h.rsplit(":", 1)
    else:
        host = h

    if host not in _LOOPBACK_HOSTS:
        return False
    if port_str is not None:
        if not port_str.isascii() or not port_str.isdigit() or len(port_str) > _MAX_CONTENT_LENGTH_DIGITS:
            return False
        try:
            return int(port_str) == bound_port
        except (ValueError, OverflowError):
            return False
    return bound_port == 80


def _is_same_origin(origin_header: str, bound_port: int) -> bool:
    """Require exact http://<loopback>:<bound_port> match for browser Origin headers."""
    try:
        parsed = urlparse(origin_header.strip())
        if parsed.scheme != "http":
            return False
        if parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
            return False
        host = (parsed.hostname or "").lower()
        if host not in _LOOPBACK_HOSTS:
            return False
        eff_port = parsed.port if parsed.port is not None else 80
        return eff_port == bound_port
    except Exception:
        return False


class ConfluoContext:
    def __init__(
        self,
        store: TelemetryStore | None,
        demo: bool = False,
        bound_port: int = 7890,
        themes_dir: Path | None = None,
    ) -> None:
        self.store = store
        self.demo = demo
        self.requested_port = bound_port
        self.bound_port = bound_port
        self.port_fallback_from: int | None = None
        self.themes_dir = themes_dir if themes_dir is not None else default_themes_dir()
        self._sync_lock = threading.Lock()
        self._bg_sync_lock = threading.Lock()
        self._bg_sync_running: bool = False
        self._bg_sync_thread: threading.Thread | None = None
        self._warm_lock = threading.Lock()
        self._warm_running: bool = False
        self._warm_pending: tuple[tuple[int, int, int], tuple[str, ...]] | None = None
        self._warm_thread: threading.Thread | None = None
        self._last_30d_warm_ts: float = 0.0
        self._last_active_rng: str = "7d"
        self._interactive_lock = threading.Lock()
        self._interactive_inflight: int = 0
        self._interactive_idle = threading.Event()
        self._interactive_idle.set()
        from .cursor_account import CursorBrowserLoginManager
        self._quota_lock = threading.Lock()
        self.cursor_login = CursorBrowserLoginManager(on_authenticated=self._cursor_authenticated)
        self._update_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._fit_lock = threading.Lock()
        self._snap_fit_lock = _MOD_FIT_CACHE_LOCK
        self._html_lock = threading.Lock()
        self._themes_lock = threading.Lock()
        self._quota_rev: int = 0
        self._snap_gzip_lock = threading.Lock()
        self._snap_cache: OrderedDict[tuple[Any, ...], Any] = OrderedDict()
        self._inflight: dict[tuple[Any, ...], threading.Event] = {}
        self._turns_cache: OrderedDict[tuple[Any, ...], tuple[bytes, bytes | None, str]] = OrderedDict()
        self._turns_cache_bytes: int = 0
        self._turns_inflight: dict[tuple[Any, ...], threading.Event] = {}
        self._archive_cache: OrderedDict[tuple[Any, ...], tuple[bytes, bytes | None, str, bool]] = OrderedDict()
        self._model_fit_rev: dict[str, tuple[Any, ...]] = {}
        self._model_fit_cache: dict[str, dict[tuple[str, str, int], dict[str, Any] | None]] = {}
        self._snap_fit_meta: tuple[int, int] = (-1, -1)
        self._snap_fit_pf_revs: dict[str, int] = {}
        self._snap_fit_cache: dict[tuple[str, str], dict[str, Any] | None] = {}
        self._html_cache: tuple[int, int, bytes, bytes, str, str] | None = None
        self._html_etag: str = ""
        self._art_assets: dict[str, tuple[bytes, str, str]] = {}
        self._cn_asset_cache: dict[str, tuple[int, int, bytes, str]] = {}
        self._theme_asset_roots: dict[str, Path] = {}

    def get_builtin_art_asset(self, filename: str) -> tuple[bytes, str, str] | None:
        """Serve extracted in-memory built-in illustration assets with 1-year immutable caching."""
        if not _ART_ASSET_NAME_RE.fullmatch(filename):
            return None
        with self._html_lock:
            hit = self._art_assets.get(filename)
        if hit is not None:
            return hit
        self.get_index_html_bundle()
        with self._html_lock:
            return self._art_assets.get(filename)

    def get_builtin_cn_asset(self, filename: str) -> tuple[bytes, str] | None:
        """Serve built-in Chinese theme WebP assets safely with mtime-validated ETag caching."""
        if not _CN_ASSET_NAME_RE.fullmatch(filename):
            return None
        target = (WEB_ASSETS_CN_DIR / filename).resolve()
        try:
            target.relative_to(WEB_ASSETS_CN_DIR)
        except ValueError:
            return None
        if not is_safe_regular_file(target):
            return None
        try:
            st = target.stat()
        except OSError:
            return None
        cached = self._cn_asset_cache.get(filename)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2], cached[3]
        try:
            raw = target.read_bytes()
        except OSError:
            return None
        if len(raw) < 12 or raw[:4] != b"RIFF" or raw[8:12] != b"WEBP":
            return None
        etag = f'"{hashlib.sha256(raw).hexdigest()[:16]}"'
        self._cn_asset_cache[filename] = (st.st_mtime_ns, st.st_size, raw, etag)
        return raw, etag

    def get_external_themes(self) -> dict[str, Any]:
        """Discover validated custom local themes on demand (zero restart required)."""
        themes, roots = load_external_themes(self.themes_dir)
        with self._themes_lock:
            self._theme_asset_roots = roots
        return {
            "ok": True,
            "themesDir": str(self.themes_dir),
            "themes": themes,
        }

    def get_theme_asset(self, theme_id: str, rel_path: str) -> tuple[bytes, str] | None:
        with self._themes_lock:
            roots = dict(self._theme_asset_roots)
        if theme_id not in roots:
            _, fresh_roots = load_external_themes(self.themes_dir)
            with self._themes_lock:
                self._theme_asset_roots = fresh_roots
                roots = dict(fresh_roots)
        return read_theme_asset(roots, theme_id, rel_path)

    def get_html_etag(self) -> str:
        """Return mtime/size-validated ETag for the served UI bundle so on-disk edits reflect immediately."""
        bundle = self.get_index_html_bundle()
        return bundle[1] if bundle is not None else ""

    def get_version_info(self) -> dict[str, Any]:
        """Ultra-lightweight (~150B) change-detection heartbeat for near-real-time UI updates."""
        html_etag = self.get_html_etag()
        if self.demo or self.store is None:
            return {
                "ok": True,
                "mode": "demo",
                "version": __version__,
                "htmlEtag": html_etag,
                "revision": 0,
                "auxRev": 0,
                "quotaRev": 0,
                "scanMs": 0.0,
                "lastScanTs": time.time(),
            }
        self.ensure_fresh_logs(max_age_sec=2.5, blocking=False)
        return {
            "ok": True,
            "mode": "live",
            "version": __version__,
            "htmlEtag": html_etag,
            "revision": self.store.revision,
            "auxRev": self.store.aux_revision,
            "quotaRev": self._quota_rev,
            "scanMs": self.store.last_scan_ms,
            "lastScanTs": self.store.last_scan_ts,
        }

    def get_index_html_bundle_with_gzip(self) -> tuple[bytes, bytes, str, str] | None:
        """Return cached slim `(html_bytes, html_gz_bytes, etag, strict_csp)`, auto-extracting inline art."""
        try:
            st = WEB_INDEX_PATH.stat()
        except OSError:
            return None
        with self._html_lock:
            if self._html_cache is not None and self._html_cache[0] == st.st_mtime_ns and self._html_cache[1] == st.st_size:
                return self._html_cache[2], self._html_cache[3], self._html_cache[4], self._html_cache[5]
        try:
            raw = WEB_INDEX_PATH.read_bytes()
        except OSError:
            return None

        extracted_art: dict[str, tuple[bytes, str, str]] = {}

        def _extract(match: re.Match[bytes]) -> bytes:
            fmt = match.group(1).decode("ascii").lower()
            ext = "jpg" if fmt == "jpeg" else fmt
            mime = "image/jpeg" if ext == "jpg" else f"image/{ext}"
            img_bytes = base64.b64decode(match.group(2))
            digest = hashlib.sha256(img_bytes).hexdigest()[:16]
            fname = f"{digest}.{ext}"
            if fname not in extracted_art:
                extracted_art[fname] = (img_bytes, mime, f'"{digest}"')
            return f"/assets/art/{fname}".encode("ascii")

        slim = _INLINE_ART_DATA_URI_RE.sub(_extract, raw)
        if not self.demo and self.store is not None:
            slim = slim.replace(b"<html ", b'<html data-local-live="1" ', 1)
        slim_gz = gzip.compress(slim, compresslevel=5, mtime=0)
        etag = f'"{hashlib.sha256(slim).hexdigest()[:16]}"'
        csp = _compute_html_csp(slim)
        with self._html_lock:
            self._art_assets = extracted_art
            self._html_etag = etag
            self._html_cache = (st.st_mtime_ns, st.st_size, slim, slim_gz, etag, csp)
        return slim, slim_gz, etag, csp

    def get_index_html_bundle(self) -> tuple[bytes, str, str] | None:
        """Return cached slim (html_bytes, etag, strict_csp), auto-extracting inline base64 art into RAM.

        Extracting the 73 inline data:image/* illustrations into `/assets/art/<hash>.<ext>` shrinks
        the HTML served on localhost from ~6.7 MB down to ~600 KB (11x faster browser parse on refresh)
        while keeping `agent_confluo/web/index.html` 100% self-contained single-file on disk.
        """
        bundle = self.get_index_html_bundle_with_gzip()
        if bundle is None:
            return None
        return bundle[0], bundle[2], bundle[3]

    def get_index_html(self) -> bytes:
        bundle = self.get_index_html_bundle()
        return bundle[0] if bundle is not None else b"<h1>Agent Confluo UI missing</h1>"

    def refresh_logs(self) -> dict[str, Any]:
        if self.demo or self.store is None:
            return {"mode": "demo", "parsedFiles": 0, "scanMs": 0.1}
        with self._sync_lock:
            res = self.store.sync()
        with self._cache_lock:
            self._snap_cache.clear()
            self._turns_cache.clear()
            self._turns_cache_bytes = 0
            self._archive_cache.clear()
        with self._fit_lock:
            self._model_fit_rev.clear()
            self._model_fit_cache.clear()
        with self._snap_fit_lock:
            self._snap_fit_meta = (-1, -1)
            self._snap_fit_pf_revs = {}
            self._snap_fit_cache = {}
        return res

    def _cur_rev_scope(self) -> tuple[str, int, int, int]:
        assert self.store is not None
        return ("all", self.store.revision, self.store.meta_revision, self.store.aux_revision)

    @staticmethod
    def _fit_cache_key_platform(key: Any) -> str | None:
        if not isinstance(key, tuple) or not key:
            return None
        tag = key[0]
        if tag == "scope" and len(key) >= 8:
            return str(key[7])
        if tag == "fallback30d" and len(key) >= 6:
            return str(key[5])
        return str(tag)

    def _get_snap_fit_cache(self) -> dict[tuple[Any, ...], Any]:
        """Return a platform-scoped `mod_fit_cache` dict shared across all time ranges.

        Synchronized on `_MOD_FIT_CACHE_LOCK` (the exact lock `aggregator.py` holds during reads
        and updates) and evicts only keys whose platform matches `changed_pfs`, supporting
        `("scope", ..., mpf, mdisp)`, `("fallback30d", ..., mpf, mdisp, bucket)`, and `(mpf, mdisp)`.
        """
        if self.store is None:
            return {}
        meta_sig = (int(self.store.meta_revision), int(getattr(self.store, "db_epoch", 0)))
        cur_pf_revs = dict(self.store.platform_revisions)
        with self._snap_fit_lock:
            if self._snap_fit_meta != meta_sig:
                self._snap_fit_meta = meta_sig
                self._snap_fit_pf_revs = cur_pf_revs
                self._snap_fit_cache = {}
            elif self._snap_fit_pf_revs != cur_pf_revs:
                changed_pfs = {
                    pf_id
                    for pf_id in (set(cur_pf_revs.keys()) | set(self._snap_fit_pf_revs.keys()))
                    if cur_pf_revs.get(pf_id) != self._snap_fit_pf_revs.get(pf_id)
                }
                if changed_pfs:
                    for ck in [k for k in self._snap_fit_cache if self._fit_cache_key_platform(k) in changed_pfs]:
                        self._snap_fit_cache.pop(ck, None)
                self._snap_fit_pf_revs = cur_pf_revs
            return self._snap_fit_cache

    @staticmethod
    def _is_protected_primary_key(
        key: Any,
        cur_rev: int,
        cur_meta_rev: int,
        cur_aux_rev: int,
        cur_qrev: int,
    ) -> bool:
        """Protect current-revision primary local range slices from eviction by CloudSyncWorker."""
        return (
            isinstance(key, tuple)
            and len(key) in (9, 12)
            and key[0] == ("all", cur_rev, cur_meta_rev, cur_aux_rev)
            and key[1] == cur_qrev
            and key[3] in _PRIMARY_RANGES
            and key[4] == "all"
            and key[5] == "all"
            and key[6] == ""
            and key[7] == ""
            and key[8] is False
        )

    @contextlib.contextmanager
    def interactive_request(self):
        """Mark an active interactive browser request so background warmers/cloud-sync yield the GIL."""
        with self._interactive_lock:
            self._interactive_inflight += 1
            self._interactive_idle.clear()
        try:
            yield
        finally:
            with self._interactive_lock:
                self._interactive_inflight = max(0, self._interactive_inflight - 1)
                if self._interactive_inflight == 0:
                    self._interactive_idle.set()

    def yield_for_interactive(self, max_wait_sec: float = 2.0) -> None:
        """Pause background work briefly whenever a foreground HTTP request is in flight."""
        if not self._interactive_idle.is_set():
            self._interactive_idle.wait(timeout=max_wait_sec)

    def _evict_snap_cache_locked(self) -> None:
        cur_rev = self.store.revision if self.store is not None else 0
        cur_meta_rev = self.store.meta_revision if self.store is not None else 0
        cur_aux_rev = self.store.aux_revision if self.store is not None else 0
        cur_qrev = self._quota_rev
        # Drop stale-revision snapshot entries immediately so background log writes never bloat RAM
        if self.store is not None:
            cur_scope = ("all", cur_rev, cur_meta_rev, cur_aux_rev)
            stale_keys = [
                k
                for k in self._snap_cache
                if isinstance(k, tuple)
                and len(k) in (9, 12)
                and isinstance(k[0], tuple)
                and len(k[0]) == 4
                and k[0] != cur_scope
            ]
            for sk in stale_keys:
                self._snap_cache.pop(sk, None)
        while len(self._snap_cache) > _SNAPSHOT_CACHE_MAX:
            evict_key = None
            for cand in self._snap_cache:
                if not self._is_protected_primary_key(cand, cur_rev, cur_meta_rev, cur_aux_rev, cur_qrev):
                    evict_key = cand
                    break
            if evict_key is None:
                self._snap_cache.popitem(last=False)
            else:
                del self._snap_cache[evict_key]

    def _select_incremental_warm_ranges(self) -> tuple[str, ...]:
        """Select hot range(s) to pre-warm on live incremental updates while strictly throttling 30d to >=45s."""
        now_w = time.time()
        allow_30d = self._last_30d_warm_ts <= 0.0 or (now_w - self._last_30d_warm_ts) >= 45.0
        active_rng = self._last_active_rng if self._last_active_rng in _PRIMARY_RANGES else "7d"
        rngs: list[str] = []
        if active_rng != "30d" or allow_30d:
            rngs.append(active_rng)
        if "7d" not in rngs:
            rngs.append("7d")
        if allow_30d and "30d" not in rngs:
            rngs.append("30d")
        return tuple(rngs)

    def warm_primary_ranges_async(self, *, ranges: tuple[str, ...] = _PRIMARY_RANGES) -> None:
        """Coalesced single-flight background warmer for primary local time ranges (`include_turns=False`)."""
        if self.demo or self.store is None:
            return
        target_rev = (self.store.revision, self.store.meta_revision, self.store.aux_revision, self._quota_rev)
        with self._warm_lock:
            self._warm_pending = (target_rev, ranges)
            if self._warm_running:
                return
            self._warm_running = True

        def _warm_worker() -> None:
            completed_cleanly = False
            try:
                while True:
                    with self._warm_lock:
                        if self._warm_pending is None or self.store is None:
                            self._warm_running = False
                            completed_cleanly = True
                            return
                        work_rev, work_ranges = self._warm_pending
                        self._warm_pending = None
                    for rng in work_ranges:
                        if self.store is None:
                            with self._warm_lock:
                                self._warm_pending = None
                                self._warm_running = False
                                completed_cleanly = True
                            return
                        cur_rev = (
                            self.store.revision,
                            self.store.meta_revision,
                            self.store.aux_revision,
                            self._quota_rev,
                        )
                        if cur_rev != work_rev:
                            # Respect 45s 30d cooldown & hot active range instead of restarting all 6 ranges blindly
                            next_rngs = self._select_incremental_warm_ranges()
                            with self._warm_lock:
                                if self._warm_pending is None:
                                    self._warm_pending = (cur_rev, next_rngs)
                            break
                        if rng == "30d" and self._last_30d_warm_ts > 0.0 and (time.time() - self._last_30d_warm_ts) < 45.0:
                            continue
                        try:
                            self.yield_for_interactive(max_wait_sec=2.0)
                            self.get_snapshot_entry(
                                rng=rng,
                                pf="all",
                                client="all",
                                mod=None,
                                mod_pf=None,
                                include_turns=False,
                                sessions_page=1,
                                blocking_sync=False,
                                skip_sync=True,
                            )
                            if rng == "30d":
                                self._last_30d_warm_ts = time.time()
                        except Exception:
                            continue
            finally:
                if not completed_cleanly:
                    with self._warm_lock:
                        self._warm_running = False

        try:
            t = threading.Thread(target=_warm_worker, name="confluo-warm-ranges", daemon=True)
            self._warm_thread = t
            t.start()
        except Exception:
            with self._warm_lock:
                self._warm_running = False

    def ensure_fresh_logs(self, max_age_sec: float = 2.0, *, blocking: bool = True) -> None:
        """Auto-run incremental local disk scan if stale.

        - `blocking=True` (default): synchronous scan for CLI/cloud/unit tests requiring immediate freshness.
        - `blocking=False`: stale-while-revalidate for interactive HTTP requests — triggers at most one
          on-demand background daemon thread when stale (zero idle polling timers, zero request blocking).
        """
        if self.demo or self.store is None:
            return
        now = time.time()
        if self.store.last_scan_ts > 0.0 and (now - self.store.last_scan_ts) < max_age_sec:
            return
        if blocking or self.store.last_scan_ts <= 0.0:
            with self._sync_lock:
                if self.store.last_scan_ts <= 0.0 or (time.time() - self.store.last_scan_ts) >= max_age_sec:
                    self.store.sync()
            return

        with self._bg_sync_lock:
            if self._bg_sync_running:
                return
            self._bg_sync_running = True

        def _bg_worker() -> None:
            rev_changed = False
            try:
                self.yield_for_interactive(max_wait_sec=2.0)
                with self._sync_lock:
                    if self.store is not None and (time.time() - self.store.last_scan_ts) >= max_age_sec:
                        prev_rev = (self.store.revision, self.store.meta_revision, self.store.aux_revision)
                        self.store.sync()
                        cur_rev = (self.store.revision, self.store.meta_revision, self.store.aux_revision)
                        rev_changed = cur_rev != prev_rev
            except Exception:
                pass
            finally:
                with self._bg_sync_lock:
                    self._bg_sync_running = False
            if rev_changed:
                self.warm_primary_ranges_async(ranges=self._select_incremental_warm_ranges())

        try:
            t = threading.Thread(target=_bg_worker, name="confluo-bg-sync", daemon=True)
            self._bg_sync_thread = t
            t.start()
        except Exception:
            with self._bg_sync_lock:
                self._bg_sync_running = False

    def get_snapshot_entry(
        self,
        *,
        rng: str,
        pf: str,
        client: str,
        mod: str | None,
        mod_pf: str | None = None,
        include_turns: bool = True,
        blocking_sync: bool = False,
        skip_sync: bool = False,
        update_active_rng: bool = True,
        cache_store: bool = True,
        sessions_page: int | None = None,
        sessions_page_size: int = 8,
        fold_batch: bool = True,
    ) -> tuple[bytes, bytes | None, str]:
        """Return cached `(raw_utf8_json, gzip_json, etag)` with single-flight deduplication and protected LRU."""
        if self.demo or self.store is None:
            snap = build_demo_snapshot(rng=rng, pf=pf, client=client, mod=mod, mod_pf=mod_pf)
            raw = json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            return _pack_snapshot_entry(raw)

        if not skip_sync:
            if update_active_rng and rng in _PRIMARY_RANGES:
                self._last_active_rng = rng
            self.ensure_fresh_logs(max_age_sec=5.0, blocking=blocking_sync)
        now = time.time()
        # Full snapshots always include global harnesses, sources, actDays, quotas, Skydive, and meta.revision,
        # so ALL platform scopes must key on global (revision, meta_revision, aux_revision).
        rev_scope: tuple[Any, ...] = self._cur_rev_scope()
        qrev = self._quota_rev
        key = (
            rev_scope,
            qrev,
            snapshot_cache_slot(rng, now),
            rng,
            pf,
            client,
            mod or "",
            mod_pf or "",
            include_turns,
        )

        if sessions_page is not None:
            key += (sessions_page, sessions_page_size, fold_batch)
        if not cache_store:
            with self._cache_lock:
                cached = self._snap_cache.get(key)
                if cached is not None:
                    self._snap_cache.move_to_end(key)
                    return _unpack_snapshot_entry(cached)
            snap_fit_cache = self._get_snap_fit_cache()
            snap = _invoke_build_live_snapshot(
                self.store,
                rng=rng,
                pf=pf,
                client=client,
                mod=mod,
                mod_pf=mod_pf,
                include_turns=include_turns,
                quota_rev=qrev,
                mod_fit_cache=snap_fit_cache,
                sessions_page=sessions_page, sessions_page_size=sessions_page_size, fold_batch=fold_batch,
            )
            encoded = json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            return _pack_snapshot_entry(encoded)

        while True:
            wait_ev: threading.Event | None = None
            with self._cache_lock:
                cached = self._snap_cache.get(key)
                if cached is not None:
                    self._snap_cache.move_to_end(key)
                    return _unpack_snapshot_entry(cached)
                wait_ev = self._inflight.get(key)
                if wait_ev is None:
                    my_ev = threading.Event()
                    self._inflight[key] = my_ev
                    break
            wait_ev.wait(timeout=15.0)

        try:
            snap_fit_cache = self._get_snap_fit_cache()
            snap = _invoke_build_live_snapshot(
                self.store,
                rng=rng,
                pf=pf,
                client=client,
                mod=mod,
                mod_pf=mod_pf,
                include_turns=include_turns,
                quota_rev=qrev,
                mod_fit_cache=snap_fit_cache,
                sessions_page=sessions_page, sessions_page_size=sessions_page_size, fold_batch=fold_batch,
            )
            encoded = json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            entry = _pack_snapshot_entry(encoded)
            with self._cache_lock:
                self._snap_cache[key] = entry
                self._snap_cache.move_to_end(key)
                self._evict_snap_cache_locked()
            return entry
        finally:
            with self._cache_lock:
                ev = self._inflight.pop(key, None)
                if ev is not None:
                    ev.set()

    def gzip_snapshot(self, raw: bytes, etag: str) -> bytes:
        # Serialize first compressions without holding the shared cache lock over gzip.
        with self._snap_gzip_lock:
            with self._cache_lock:
                key = next((k for k, v in self._snap_cache.items() if v[0] is raw), None)
                if key is not None and self._snap_cache[key][1] is not None:
                    return self._snap_cache[key][1]
            compressed = gzip.compress(raw, compresslevel=1, mtime=0)
            with self._cache_lock:
                if key in self._snap_cache and self._snap_cache[key][0] is raw:
                    self._snap_cache[key] = raw, compressed, etag
            return compressed

    def session_page(self, qs: dict[str, list[str]]) -> dict[str, Any]:
        store = self.store
        if store is None or self.demo:
            return {"ok": False, "error": "live_only"}

        def state():
            with store._mem_cache_lock:
                return dict(revision=store.revision, dbGen=store._last_db_gen, auxRev=store.aux_revision)

        before = state()
        for arg, field in (("rev", "revision"), ("db_gen", "dbGen"), ("aux_rev", "auxRev")):
            if arg in qs and qs[arg][0] != str(before[field]):
                return {"ok": False, "stale": True, **before}
        rng = qs.get("rng", ["7d"])[0]
        if rng not in _PRIMARY_RANGES:
            rng = "7d"
        now = time.time()
        if "slot" in qs and qs["slot"][0] != str(snapshot_cache_slot(rng, now)):
            return {"ok": False, "stale": True, **before}
        try:
            result = build_live_snapshot(
                store, rng=rng, now_ts=now, pf=qs.get("pf", ["all"])[0], client=qs.get("client", ["all"])[0],
                mod=qs.get("mod", [None])[0], mod_pf=qs.get("mod_pf", [None])[0], include_turns=False,
                sessions_only=True, sessions_page=_page_int(qs, "page", 1),
                sessions_page_size=_page_int(qs, "page_size", 8, 50), fold_batch=qs.get("fold_batch", ["1"])[0] != "0",
                batch_key=qs.get("batch_key", [None])[0], batch_page=_page_int(qs, "batch_page", 1),
                batch_page_size=_page_int(qs, "batch_page_size", 10, 50), mod_fit_cache=self._get_snap_fit_cache(),
            )
        except RuntimeError as exc:
            if "snapshot_generation_conflict" not in str(exc):
                raise
            return {"ok": False, "stale": True, **state()}
        after = state()
        if before != after:
            return {"ok": False, "stale": True, **after}
        return result

    def get_snapshot_bytes(
        self,
        *,
        rng: str,
        pf: str,
        client: str,
        mod: str | None,
        mod_pf: str | None = None,
        include_turns: bool = True,
        blocking_sync: bool = False,
        skip_sync: bool = False,
        update_active_rng: bool = True,
        cache_store: bool = True,
    ) -> bytes:
        """Return pre-encoded UTF-8 JSON bytes with single-flight deduplication and LRU caching."""
        if not cache_store and not self.demo and self.store is not None:
            if not skip_sync:
                if update_active_rng and rng in _PRIMARY_RANGES:
                    self._last_active_rng = rng
                self.ensure_fresh_logs(max_age_sec=5.0, blocking=blocking_sync)
            now = time.time()
            rev_scope: tuple[Any, ...] = self._cur_rev_scope()
            qrev = self._quota_rev
            key = (
                rev_scope,
                qrev,
                snapshot_cache_slot(rng, now),
                rng,
                pf,
                client,
                mod or "",
                mod_pf or "",
                include_turns,
            )
            with self._cache_lock:
                cached = self._snap_cache.get(key)
                if cached is not None:
                    self._snap_cache.move_to_end(key)
                    return _unpack_snapshot_entry(cached)[0]
            snap_fit_cache = self._get_snap_fit_cache()
            snap = _invoke_build_live_snapshot(
                self.store,
                rng=rng,
                pf=pf,
                client=client,
                mod=mod,
                mod_pf=mod_pf,
                include_turns=include_turns,
                quota_rev=qrev,
                mod_fit_cache=snap_fit_cache,
            )
            return json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
        return self.get_snapshot_entry(
            rng=rng,
            pf=pf,
            client=client,
            mod=mod,
            mod_pf=mod_pf,
            include_turns=include_turns,
            blocking_sync=blocking_sync,
            skip_sync=skip_sync,
            update_active_rng=update_active_rng,
            cache_store=cache_store,
        )[0]

    def get_snapshot_dict(
        self,
        *,
        rng: str,
        pf: str,
        client: str,
        mod: str | None,
        mod_pf: str | None = None,
        include_turns: bool = True,
        blocking_sync: bool = False,
        skip_sync: bool = False,
        cache_store: bool = True,
    ) -> dict[str, Any]:
        """Return a mutable snapshot dict without redundant JSON encode/decode round-trips on cache misses."""
        if self.demo or self.store is None:
            return build_demo_snapshot(rng=rng, pf=pf, client=client, mod=mod, mod_pf=mod_pf)
        if not skip_sync:
            if rng in _PRIMARY_RANGES:
                self._last_active_rng = rng
            self.ensure_fresh_logs(max_age_sec=5.0, blocking=blocking_sync)
        now = time.time()
        rev_scope: tuple[Any, ...] = self._cur_rev_scope()
        qrev = self._quota_rev
        key = (
            rev_scope,
            qrev,
            snapshot_cache_slot(rng, now),
            rng,
            pf,
            client,
            mod or "",
            mod_pf or "",
            include_turns,
        )
        with self._cache_lock:
            cached = self._snap_cache.get(key)
            if cached is not None:
                self._snap_cache.move_to_end(key)
                raw_bytes = _unpack_snapshot_entry(cached)[0]
                return json.loads(raw_bytes.decode("utf-8"))
        snap_fit_cache = self._get_snap_fit_cache()
        snap = _invoke_build_live_snapshot(
            self.store,
            rng=rng,
            pf=pf,
            client=client,
            mod=mod,
            mod_pf=mod_pf,
            include_turns=include_turns,
            quota_rev=qrev,
            mod_fit_cache=snap_fit_cache,
        )
        if cache_store:
            encoded = json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            entry = _pack_snapshot_entry(encoded)
            with self._cache_lock:
                self._snap_cache[key] = entry
                self._snap_cache.move_to_end(key)
                self._evict_snap_cache_locked()
        # Cloud pack builders can mutate the result. Do not expose nested partition data.
        if pf != "all" or mod:
            for field in ("harnesses", "models", "series", "kpi", "diagnostics"):
                if field in snap:
                    snap[field] = copy.deepcopy(snap[field])
        return snap

    def get_session_turns_entry(
        self,
        pf: str,
        sid: str,
        *,
        blocking_sync: bool = False,
    ) -> tuple[bytes, bytes | None, str]:
        """Return cached `(raw_utf8_json, precompressed_gzip_or_none, etag)` for one session's turns."""
        if self.demo or self.store is None:
            raw_demo = b'{"ok":true,"demo":true,"turns":null}'
            return _pack_cached_json_entry(raw_demo)

        self.ensure_fresh_logs(max_age_sec=2.5, blocking=blocking_sync)
        now = time.time()
        if pf in self.store.platform_revisions:
            rev_scope: tuple[Any, ...] = (pf, self.store.platform_revisions[pf])
        else:
            rev_scope = ("all", self.store.revision)
        key = (rev_scope, int(now // 120), pf, sid)

        while True:
            wait_ev: threading.Event | None = None
            with self._cache_lock:
                cached = self._turns_cache.get(key)
                if cached is not None:
                    self._turns_cache.move_to_end(key)
                    return cached
                wait_ev = self._turns_inflight.get(key)
                if wait_ev is None:
                    my_ev = threading.Event()
                    self._turns_inflight[key] = my_ev
                    break
            wait_ev.wait(timeout=15.0)

        try:
            with self._fit_lock:
                if self._model_fit_rev.get(pf) != rev_scope:
                    self._model_fit_rev[pf] = rev_scope
                    self._model_fit_cache[pf] = {}
                pf_fit_cache = self._model_fit_cache[pf]
            data = get_session_all_turns(
                self.store,
                pf,
                sid,
                now_ts=now,
                fit_cache=pf_fit_cache,
                fit_lock=self._fit_lock,
            )
            encoded = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            entry = _pack_cached_json_entry(encoded)
            entry_bytes = len(entry[0]) + (len(entry[1]) if entry[1] is not None else 0)
            with self._cache_lock:
                prev = self._turns_cache.pop(key, None)
                if prev is not None:
                    self._turns_cache_bytes -= len(prev[0]) + (len(prev[1]) if prev[1] is not None else 0)
                if entry_bytes <= _TURNS_CACHE_MAX_BYTES:
                    self._turns_cache[key] = entry
                    self._turns_cache.move_to_end(key)
                    self._turns_cache_bytes += entry_bytes
                    while (
                        len(self._turns_cache) > _TURNS_CACHE_MAX
                        or self._turns_cache_bytes > _TURNS_CACHE_MAX_BYTES
                    ) and self._turns_cache:
                        _, evicted = self._turns_cache.popitem(last=False)
                        self._turns_cache_bytes -= len(evicted[0]) + (len(evicted[1]) if evicted[1] is not None else 0)
            return entry
        finally:
            with self._cache_lock:
                ev = self._turns_inflight.pop(key, None)
                if ev is not None:
                    ev.set()

    def get_session_turns_bytes(self, pf: str, sid: str, *, blocking_sync: bool = False) -> bytes:
        """Return pre-encoded UTF-8 JSON bytes for a single session's turns with LRU & single-flight caching."""
        return self.get_session_turns_entry(pf, sid, blocking_sync=blocking_sync)[0]

    def _put_archive_cache_locked(self, key: tuple[Any, ...], val: tuple[bytes, bytes | None, str, bool]) -> None:
        cur_rev = (
            (self.store.revision, self.store.meta_revision, self.store.aux_revision)
            if self.store is not None
            else (0, 0, 0)
        )
        stale_keys = [k for k in self._archive_cache if k[0] != cur_rev]
        for sk in stale_keys:
            self._archive_cache.pop(sk, None)
        self._archive_cache[key] = val
        self._archive_cache.move_to_end(key)
        while len(self._archive_cache) > _ARCHIVE_CACHE_MAX:
            self._archive_cache.popitem(last=False)

    def get_archive_months_entry(self) -> tuple[bytes, bytes | None, str]:
        if self.demo or self.store is None:
            raw_demo = json.dumps({"ok": True, "months": []}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            return _pack_cached_json_entry(raw_demo)
        rev_sig = (self.store.revision, self.store.meta_revision, self.store.aux_revision)
        key: tuple[Any, ...] = (rev_sig, "months")
        with self._cache_lock:
            cached = self._archive_cache.get(key)
            if cached is not None:
                self._archive_cache.move_to_end(key)
                return cached[0], cached[1], cached[2]
        months = list_archive_months(self.store)
        raw = json.dumps({"ok": True, "months": months}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        raw_b, gz_b, etag = _pack_cached_json_entry(raw)
        with self._cache_lock:
            self._put_archive_cache_locked(key, (raw_b, gz_b, etag, True))
        return raw_b, gz_b, etag

    def get_archive_months_bytes(self) -> bytes:
        return self.get_archive_months_entry()[0]

    def get_archive_month_entry(
        self,
        month: str,
        *,
        pf: str = "all",
        client: str = "all",
        q: str = "",
        page: int = 1,
        page_size: int = 20,
    ) -> tuple[bytes, bytes | None, str, bool]:
        if self.demo or self.store is None:
            payload = {"ok": True, "month": month, "total": 0, "page": 1, "pageSize": page_size, "summary": {"sessions": 0, "calls": 0, "totTokM": 0.0, "costUsd": 0.0}, "sessions": []}
            raw_demo = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            raw_b, gz_b, etag = _pack_cached_json_entry(raw_demo)
            return raw_b, gz_b, etag, True
        rev_sig = (self.store.revision, self.store.meta_revision, self.store.aux_revision)
        key: tuple[Any, ...] = (rev_sig, "month", month, pf, client, q, page, page_size)
        with self._cache_lock:
            cached = self._archive_cache.get(key)
            if cached is not None:
                self._archive_cache.move_to_end(key)
                return cached
        data = get_archive_month_sessions(
            self.store,
            month,
            pf=pf,
            client=client,
            q=q,
            page=page,
            page_size=page_size,
            include_titles=True,
            paginate=True,
        )
        ok = bool(data.get("ok"))
        raw = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
        raw_b, gz_b, etag = _pack_cached_json_entry(raw)
        val = (raw_b, gz_b, etag, ok)
        if ok:
            with self._cache_lock:
                self._put_archive_cache_locked(key, val)
        return val

    def get_archive_month_bytes(
        self,
        month: str,
        *,
        pf: str = "all",
        client: str = "all",
        q: str = "",
        page: int = 1,
        page_size: int = 20,
    ) -> tuple[bytes, bool]:
        raw_b, _gz_b, _etag, ok = self.get_archive_month_entry(
            month,
            pf=pf,
            client=client,
            q=q,
            page=page,
            page_size=page_size,
        )
        return raw_b, ok

    def _get_update_cache_path(self) -> Path:
        if self.store is not None:
            return self.store.cache_dir / "update_cache.json"
        return default_update_cache_path()

    def get_update_status(self) -> dict[str, Any]:
        """Return locally cached update status (strictly zero network calls)."""
        if self.demo:
            return {
                "ok": True,
                "mode": "demo",
                "checked": False,
                "checkedAt": 0.0,
                "status": "demo",
                "currentVersion": __version__,
                "currentCommit": "",
                "latestVersion": "",
                "latestCommit": "",
                "hasUpdate": False,
                "source": "",
                "summary": "",
                "publishedAt": "",
                "releaseUrl": "https://github.com/biubiumoli/agent-confluo",
                "repoUrl": "https://github.com/biubiumoli/agent-confluo",
                "installMethod": "demo",
                "upgradeCommand": "confluo update",
                "rawCommand": "confluo update",
            }
        return load_cached_update_status(self._get_update_cache_path())

    def check_updates(self, *, force: bool = False, policy: str = "manual") -> dict[str, Any]:
        """Opt-in GitHub update check (respects 24h cooldown; zero calls when manual & not forced)."""
        if self.demo:
            return self.get_update_status()
        if policy == "manual" and not force:
            return self.get_update_status()
        with self._update_lock:
            return check_for_updates(self._get_update_cache_path(), force=force)

    def get_cursor_auth_status(self):
        return self.cursor_login.get_status()

    def _invalidate_cursor(self):
        self._quota_rev += 1
        with self._cache_lock:
            self._snap_cache.clear()

    def _cursor_authenticated(self):
        from .cursor_account import clear_cursor_auth
        with self._quota_lock:
            if self.cursor_login.get_status()["phase"] != "syncing":
                return
            clear_cursor_auth(self.store.cursor_quota_path)
            self._invalidate_cursor()
        res = self.sync_quotas(force=True)
        if not res.get("cursorOk"):
            raise RuntimeError("cursor_sync_failed")

    def logout_cursor(self):
        with self._quota_lock:
            result = self.cursor_login.logout(self.store.cache_dir)
            self._invalidate_cursor()
            return result

    def sync_quotas(
        self,
        force: bool = True,
        policy: str = "open15m",
        *,
        min_cooldown_sec: int | None = None,
    ) -> dict[str, Any]:
        if self.demo or self.store is None:
            return {"status": "demo_synced", "synced": True, "refreshed": True, "syncedTs": time.time()}
        if policy == "manual" and not force:
            return {"status": "skipped_manual", "synced": False, "refreshed": False, "syncedTs": 0.0}
        cooldown = min_cooldown_sec if min_cooldown_sec is not None else (600 if policy == "active10m" else 900)
        installed, _ = self.store.get_source_summary()
        cdx_installed = bool(installed.get("Codex"))
        jsonl_rl: dict[str, Any] | None = None
        jsonl_ts = 0.0
        if cdx_installed:
            jsonl_rl, jsonl_ts = self.store.get_latest_codex_rate_limits()
        with self._quota_lock:
            cdx_ts = 0.0
            cdx_note = "not_installed"
            from .cursor_account import auth_status, sync_cursor
            auth = auth_status()
            cursor_configured = auth["configured"]
            with ThreadPoolExecutor(max_workers=3, thread_name_prefix="confluo-quota") as pool:
                fut_agy = pool.submit(sync_agy_quota, self.store.quota_cache_path, force=force,
                                      min_cooldown_sec=cooldown)
                if cdx_installed:
                    fut_cdx = pool.submit(sync_codex_quota, self.store.quota_cache_path, force=force,
                                          min_cooldown_sec=cooldown, local_jsonl_ts=jsonl_ts,
                                          local_jsonl_rl=jsonl_rl)
                if cursor_configured:
                    fut_cursor = pool.submit(sync_cursor, self.store.cache_dir, force=force, cooldown=cooldown)
                cols, agy_ts, agy_note = fut_agy.result()
                if cdx_installed:
                    _, cdx_ts, cdx_note = fut_cdx.result()
                cursor_note, cursor_ts = fut_cursor.result() if cursor_configured else ("not_configured", 0.0)
            did_refresh = "synced" in (agy_note, cdx_note, cursor_note)
            if did_refresh:
                self._quota_rev += 1
        if did_refresh:
            # Quota CLIs update `quota_cache.json` directly (zero SQLite log mutations), so bumping
            # `_quota_rev` and clearing stale snapshot entries refreshes quotas without blocking on `store.sync()`.
            with self._cache_lock:
                self._snap_cache.clear()
        agy_ok = agy_note in ("synced", "cached", "cooldown_15s")
        cdx_ok = cdx_note in ("synced", "cached", "cooldown_15s", "local_fresh")
        cursor_ok = cursor_note in ("synced", "cached")
        synced_ok = agy_ok or cdx_ok or cursor_ok
        agy_installed = bool(installed.get("Antigravity"))
        agy_failed = not agy_ok and not (
            agy_note == "agy_not_found" and not agy_installed and len(cols) == 0 and (cdx_ok or cursor_ok)
        )
        cdx_failed = cdx_installed and not cdx_ok
        partial_error = bool(synced_ok and (agy_failed or cdx_failed or (cursor_configured and not cursor_ok)))
        if did_refresh:
            status = "synced"
        elif agy_ok:
            status = agy_note
        elif cdx_ok:
            status = cdx_note
        elif cursor_ok or (cursor_configured and not agy_installed and not cdx_installed):
            status = cursor_note
        elif installed.get("Antigravity") or not installed.get("Codex"):
            status = agy_note
        else:
            status = cdx_note
        return {
            "status": status,
            "synced": synced_ok,
            "refreshed": did_refresh,
            "agyMissing": agy_note == "agy_not_found",
            "agyStatus": agy_note,
            "codexStatus": cdx_note,
            "codexSynced": cdx_note == "synced",
            "codexMissing": cdx_note == "codex_not_found",
            "cursorConfigured": cursor_configured,
            "cursorSource": auth["source"],
            "cursorAuthExpired": cursor_note == "error:auth",
            "cursorStatus": cursor_note,
            "cursorOk": cursor_ok,
            "syncedTs": max(agy_ts, cdx_ts, cursor_ts),
            "agyPools": len(cols),
            "agyInstalled": agy_installed,
            "codexInstalled": cdx_installed,
            "agyOk": agy_ok,
            "codexOk": cdx_ok,
            "partialError": partial_error,
        }


def _make_handler(ctx: ConfluoContext) -> type[BaseHTTPRequestHandler]:
    class ConfluoHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True
        timeout = 15

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def handle_one_request(self) -> None:
            try:
                super().handle_one_request()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
                self.close_connection = True

        def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
            self.close_connection = True
            super().send_error(code, message, explain)

        def _check_host(self) -> bool:
            hosts = self.headers.get_all("Host") or []
            if not _is_valid_host_header(hosts, ctx.bound_port):
                self._send_json({"error": "forbidden_host"}, status=HTTPStatus.FORBIDDEN)
                return False
            return True

        def _check_csrf(self) -> bool:
            origins = self.headers.get_all("Origin") or []
            if len(origins) > 1:
                self._send_json({"error": "forbidden_origin"}, status=HTTPStatus.FORBIDDEN)
                return False
            if origins and not _is_same_origin(origins[0], ctx.bound_port):
                self._send_json({"error": "forbidden_origin"}, status=HTTPStatus.FORBIDDEN)
                return False
            sfs = (self.headers.get("Sec-Fetch-Site") or "").strip().lower()
            if sfs and sfs not in ("same-origin", "none"):
                self._send_json({"error": "forbidden_cross_site"}, status=HTTPStatus.FORBIDDEN)
                return False
            if self.headers.get("X-Confluo-Request") != "1":
                self._send_json({"error": "missing_csrf_header"}, status=HTTPStatus.FORBIDDEN)
                return False
            return True

        def _validate_request_framing(self, *, allow_body: bool) -> int | None:
            """Validate HTTP/1.1 framing strictly so keep-alive sockets can never desynchronize."""
            te_headers = self.headers.get_all("Transfer-Encoding") or []
            if te_headers:
                self._send_json(
                    {"error": "transfer_encoding_not_supported"},
                    status=HTTPStatus.NOT_IMPLEMENTED,
                    close_conn=True,
                )
                return None

            cl_headers = self.headers.get_all("Content-Length") or []
            clen = 0
            if cl_headers:
                parsed_lengths: list[int] = []
                for hdr in cl_headers:
                    for part in hdr.split(","):
                        tok = part.strip()
                        if (
                            not tok
                            or not tok.isascii()
                            or not tok.isdigit()
                            or len(tok) > _MAX_CONTENT_LENGTH_DIGITS
                        ):
                            self._send_json(
                                {"error": "invalid_content_length"},
                                status=HTTPStatus.BAD_REQUEST,
                                close_conn=True,
                            )
                            return None
                        try:
                            parsed_lengths.append(int(tok))
                        except (ValueError, OverflowError):
                            self._send_json(
                                {"error": "invalid_content_length"},
                                status=HTTPStatus.BAD_REQUEST,
                                close_conn=True,
                            )
                            return None
                if not parsed_lengths or len(set(parsed_lengths)) != 1:
                    self._send_json(
                        {"error": "conflicting_content_length"},
                        status=HTTPStatus.BAD_REQUEST,
                        close_conn=True,
                    )
                    return None
                clen = parsed_lengths[0]

            if not allow_body and clen > 0:
                self._send_json(
                    {"error": "request_body_not_allowed"},
                    status=HTTPStatus.BAD_REQUEST,
                    close_conn=True,
                )
                return None
            return clen

        def _read_exact_body(self, clen: int, max_bytes: int) -> bytes | None:
            """Read exact `clen` bytes bounded by `max_bytes`, closing connection on oversized or short reads."""
            if clen < 0:
                self._send_json({"error": "invalid_content_length"}, status=HTTPStatus.BAD_REQUEST, close_conn=True)
                return None
            if clen > max_bytes:
                self._send_json(
                    {"error": "payload_too_large"},
                    status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    close_conn=True,
                )
                return None
            if clen == 0:
                return b""
            chunks: list[bytes] = []
            remaining = clen
            while remaining > 0:
                chunk = self.rfile.read(remaining)
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            raw = b"".join(chunks)
            if len(raw) < clen:
                self._send_json(
                    {"error": "incomplete_request_body"},
                    status=HTTPStatus.BAD_REQUEST,
                    close_conn=True,
                )
                return None
            return raw

        def _send_bytes(
            self,
            body: bytes,
            content_type: str,
            status: int = HTTPStatus.OK,
            cache_ctl: str = "no-store",
            *,
            etag: str | None = None,
            csp: str | None = None,
            content_encoding: str | None = None,
            vary: str | None = None,
            allow: str | None = None,
            close_conn: bool = False,
        ) -> None:
            try:
                status_int = int(status)
                is_no_body = status_int in (HTTPStatus.NOT_MODIFIED, HTTPStatus.NO_CONTENT)
                if close_conn or status_int >= 400:
                    self.close_connection = True
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                # RFC 9110 §8.6: omit Content-Length on 304 Not Modified / 204 No Content
                if not is_no_body:
                    self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", cache_ctl)
                if etag:
                    self.send_header("ETag", etag)
                if content_encoding:
                    self.send_header("Content-Encoding", content_encoding)
                if vary:
                    self.send_header("Vary", vary)
                if allow:
                    self.send_header("Allow", allow)
                self.send_header("Connection", "close" if self.close_connection else "keep-alive")
                if not self.close_connection:
                    self.send_header("Keep-Alive", "timeout=15")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Referrer-Policy", "no-referrer")
                self.send_header(
                    "Content-Security-Policy",
                    csp or "default-src 'none'; frame-ancestors 'none'; base-uri 'none'",
                )
                self.end_headers()
                if body and not is_no_body and self.command != "HEAD":
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
                self.close_connection = True
                return

        def _send_json(
            self,
            payload: dict[str, Any],
            status: int = HTTPStatus.OK,
            *,
            allow: str | None = None,
            close_conn: bool = False,
        ) -> None:
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            self._send_bytes(
                body,
                "application/json; charset=utf-8",
                status=status,
                allow=allow,
                close_conn=close_conn,
            )

        def _handle_get_or_head(self) -> None:
            try:
                if self._validate_request_framing(allow_body=False) is None:
                    return
                if not self._check_host():
                    return
                parsed = urlparse(self.path)
                path = parsed.path
                qs = parse_qs(parsed.query)

                if path in ("/", "/index.html"):
                    bundle = ctx.get_index_html_bundle_with_gzip()
                    if bundle is None:
                        self._send_bytes(
                            b"<h1>Agent Confluo UI asset missing</h1>",
                            "text/html; charset=utf-8",
                            status=HTTPStatus.INTERNAL_SERVER_ERROR,
                        )
                        return
                    raw_html, gz_html, base_etag, csp = bundle
                    use_gzip = _accepts_gzip(self.headers.get("Accept-Encoding") or "")
                    rep_etag = _variant_etag(base_etag, gzipped=use_gzip)
                    inm = (self.headers.get("If-None-Match") or "").strip()
                    if _etag_matches(inm, rep_etag):
                        self._send_bytes(
                            b"",
                            "text/html; charset=utf-8",
                            status=HTTPStatus.NOT_MODIFIED,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            csp=csp,
                            vary="Accept-Encoding",
                        )
                        return
                    if use_gzip:
                        self._send_bytes(
                            gz_html,
                            "text/html; charset=utf-8",
                            status=HTTPStatus.OK,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            csp=csp,
                            content_encoding="gzip",
                            vary="Accept-Encoding",
                        )
                    else:
                        self._send_bytes(
                            raw_html,
                            "text/html; charset=utf-8",
                            status=HTTPStatus.OK,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            csp=csp,
                            vary="Accept-Encoding",
                        )
                    return

                if path == "/api/cursor/auth/status":
                    if ctx.demo or ctx.store is None:
                        self._send_json({"ok": True, "supported": False})
                    else:
                        self._send_json({"ok": True, "supported": True, **ctx.get_cursor_auth_status()})
                    return

                if path == "/api/health":
                    self._send_json(
                        {
                            "ok": True,
                            "version": __version__,
                            "mode": "demo" if ctx.demo else "live",
                        }
                    )
                    return

                if path == "/api/version":
                    self._send_json(ctx.get_version_info())
                    return

                if path == "/api/themes":
                    self._send_json(ctx.get_external_themes())
                    return

                if path == "/api/update":
                    self._send_json(ctx.get_update_status())
                    return

                if path.startswith("/assets/art/"):
                    fname = unquote(path[len("/assets/art/") :])
                    asset = ctx.get_builtin_art_asset(fname)
                    if asset is None:
                        self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
                        return
                    raw_img, mime, etag = asset
                    inm = (self.headers.get("If-None-Match") or "").strip()
                    if _etag_matches(inm, etag):
                        self._send_bytes(
                            b"",
                            mime,
                            status=HTTPStatus.NOT_MODIFIED,
                            cache_ctl="private, max-age=31536000, immutable",
                            etag=etag,
                        )
                        return
                    self._send_bytes(
                        raw_img,
                        mime,
                        status=HTTPStatus.OK,
                        cache_ctl="private, max-age=31536000, immutable",
                        etag=etag,
                    )
                    return

                if path.startswith("/assets/cn/"):
                    fname = unquote(path[len("/assets/cn/") :])
                    asset = ctx.get_builtin_cn_asset(fname)
                    if asset is None:
                        self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
                        return
                    raw_webp, etag = asset
                    inm = (self.headers.get("If-None-Match") or "").strip()
                    if _etag_matches(inm, etag):
                        self._send_bytes(
                            b"",
                            "image/webp",
                            status=HTTPStatus.NOT_MODIFIED,
                            cache_ctl="private, max-age=604800",
                            etag=etag,
                        )
                        return
                    self._send_bytes(
                        raw_webp,
                        "image/webp",
                        status=HTTPStatus.OK,
                        cache_ctl="private, max-age=604800",
                        etag=etag,
                    )
                    return

                if path.startswith("/api/themes/asset/"):
                    rest = path[len("/api/themes/asset/") :]
                    parts = rest.split("/", 1)
                    if len(parts) != 2 or not parts[0] or not parts[1]:
                        self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
                        return
                    tid = unquote(parts[0])
                    rel_file = unquote(parts[1])
                    asset = ctx.get_theme_asset(tid, rel_file)
                    if asset is None:
                        self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
                        return
                    data, mime = asset
                    self._send_bytes(data, mime, status=HTTPStatus.OK, cache_ctl="private, max-age=3600")
                    return

                if path == "/api/sessions":
                    with ctx.interactive_request():
                        self._send_json(ctx.session_page(qs))
                    return

                if path == "/api/snapshot":
                    rng = (qs.get("rng") or ["7d"])[0]
                    pf = (qs.get("pf") or ["all"])[0]
                    client = (qs.get("client") or ["all"])[0]
                    mod = (qs.get("mod") or [""])[0] or None
                    mod_pf = (qs.get("mod_pf") or [""])[0] or None
                    want_turns = (qs.get("turns") or ["0"])[0] == "1"
                    is_prefetch = (self.headers.get("X-Confluo-Prefetch") or "").strip() == "1"
                    try:
                        if is_prefetch:
                            ctx.yield_for_interactive(max_wait_sec=2.0)
                        with contextlib.nullcontext() if is_prefetch else ctx.interactive_request():
                            raw_body, gz_body, base_etag = ctx.get_snapshot_entry(
                                rng=rng,
                                pf=pf,
                                client=client,
                                mod=mod,
                                mod_pf=mod_pf,
                                include_turns=want_turns,
                                blocking_sync=False,
                                skip_sync=is_prefetch,
                                update_active_rng=not is_prefetch,
                                sessions_page=_page_int(qs, "sess_page", 1) if "sess_page" in qs else None,
                                sessions_page_size=_page_int(qs, "sess_page_size", 8, 50),
                                fold_batch=qs.get("fold_batch", ["1"])[0] != "0",
                            )
                    except RuntimeError as exc:
                        if "snapshot_generation_conflict" in str(exc):
                            self._send_json(
                                {"ok": False, "error": "snapshot_busy_retry"},
                                status=HTTPStatus.SERVICE_UNAVAILABLE,
                            )
                            return
                        raise
                    use_gzip = _accepts_gzip(self.headers.get("Accept-Encoding") or "")
                    rep_etag = _variant_etag(base_etag, gzipped=use_gzip)
                    inm = (self.headers.get("If-None-Match") or "").strip()
                    if _etag_matches(inm, rep_etag):
                        self._send_bytes(
                            b"",
                            "application/json; charset=utf-8",
                            status=HTTPStatus.NOT_MODIFIED,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            vary="Accept-Encoding",
                        )
                        return
                    if use_gzip:
                        if gz_body is None:
                            gz_body = ctx.gzip_snapshot(raw_body, base_etag)
                        self._send_bytes(
                            gz_body,
                            "application/json; charset=utf-8",
                            status=HTTPStatus.OK,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            content_encoding="gzip",
                            vary="Accept-Encoding",
                        )
                    else:
                        self._send_bytes(
                            raw_body,
                            "application/json; charset=utf-8",
                            status=HTTPStatus.OK,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            vary="Accept-Encoding",
                        )
                    return

                if path == "/api/session/turns":
                    pf_arg = (qs.get("pf") or [""])[0]
                    sid_arg = (qs.get("sid") or [""])[0]
                    if not pf_arg or not sid_arg:
                        self._send_json({"ok": False, "error": "missing_params"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    with ctx.interactive_request():
                        raw_body, gz_body, base_etag = ctx.get_session_turns_entry(pf_arg, sid_arg, blocking_sync=False)
                    use_gzip = gz_body is not None and _accepts_gzip(self.headers.get("Accept-Encoding") or "")
                    rep_etag = _variant_etag(base_etag, gzipped=use_gzip)
                    inm = (self.headers.get("If-None-Match") or "").strip()
                    if _etag_matches(inm, rep_etag):
                        self._send_bytes(
                            b"",
                            "application/json; charset=utf-8",
                            status=HTTPStatus.NOT_MODIFIED,
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            vary="Accept-Encoding",
                        )
                        return
                    if use_gzip and gz_body is not None:
                        self._send_bytes(
                            gz_body,
                            "application/json; charset=utf-8",
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            content_encoding="gzip",
                            vary="Accept-Encoding",
                        )
                    else:
                        self._send_bytes(
                            raw_body,
                            "application/json; charset=utf-8",
                            cache_ctl="no-cache",
                            etag=rep_etag,
                            vary="Accept-Encoding",
                        )
                    return

                if path == "/api/sessions/archive":
                    month_arg = (qs.get("month") or [""])[0].strip()
                    list_arg = (qs.get("list") or [""])[0].strip().lower()
                    with ctx.interactive_request():
                        if not month_arg or list_arg in ("1", "true", "yes"):
                            raw_body, gz_body, base_etag = ctx.get_archive_months_entry()
                            ok_arch = True
                        else:
                            pf_arg = (qs.get("pf") or ["all"])[0]
                            cl_arg = (qs.get("client") or ["all"])[0]
                            q_arg = (qs.get("q") or [""])[0]
                            try:
                                pg_arg = int((qs.get("page") or ["1"])[0])
                            except ValueError:
                                pg_arg = 1
                            try:
                                ps_arg = int((qs.get("page_size") or ["20"])[0])
                            except ValueError:
                                ps_arg = 20
                            raw_body, gz_body, base_etag, ok_arch = ctx.get_archive_month_entry(
                                month_arg,
                                pf=pf_arg,
                                client=cl_arg,
                                q=q_arg,
                                page=pg_arg,
                                page_size=ps_arg,
                            )
                    status_code = HTTPStatus.OK if ok_arch else HTTPStatus.BAD_REQUEST
                    use_gzip = gz_body is not None and _accepts_gzip(self.headers.get("Accept-Encoding") or "")
                    if ok_arch:
                        rep_etag = _variant_etag(base_etag, gzipped=use_gzip)
                        inm = (self.headers.get("If-None-Match") or "").strip()
                        if _etag_matches(inm, rep_etag):
                            self._send_bytes(
                                b"",
                                "application/json; charset=utf-8",
                                status=HTTPStatus.NOT_MODIFIED,
                                cache_ctl="no-cache",
                                etag=rep_etag,
                                vary="Accept-Encoding",
                            )
                            return
                        if use_gzip and gz_body is not None:
                            self._send_bytes(
                                gz_body,
                                "application/json; charset=utf-8",
                                status=status_code,
                                cache_ctl="no-cache",
                                etag=rep_etag,
                                content_encoding="gzip",
                                vary="Accept-Encoding",
                            )
                        else:
                            self._send_bytes(
                                raw_body,
                                "application/json; charset=utf-8",
                                status=status_code,
                                cache_ctl="no-cache",
                                etag=rep_etag,
                                vary="Accept-Encoding",
                            )
                    elif use_gzip and gz_body is not None:
                        self._send_bytes(
                            gz_body,
                            "application/json; charset=utf-8",
                            status=status_code,
                            content_encoding="gzip",
                            vary="Accept-Encoding",
                        )
                    else:
                        self._send_bytes(raw_body, "application/json; charset=utf-8", status=status_code, vary="Accept-Encoding")
                    return

                self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
                self.close_connection = True
                return
            except Exception as exc:
                self._send_json({"error": "internal_error", "detail": str(exc)[:160]}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

        def do_GET(self) -> None:  # noqa: N802
            self._handle_get_or_head()

        def do_HEAD(self) -> None:  # noqa: N802
            self._handle_get_or_head()

        def do_OPTIONS(self) -> None:  # noqa: N802
            try:
                if self._validate_request_framing(allow_body=False) is None:
                    return
                if not self._check_host():
                    return
                self._send_json(
                    {"error": "method_not_allowed"},
                    status=HTTPStatus.METHOD_NOT_ALLOWED,
                    allow="GET, HEAD, POST",
                    close_conn=True,
                )
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
                self.close_connection = True
                return
            except Exception as exc:
                self._send_json(
                    {"error": "internal_error", "detail": str(exc)[:160]},
                    status=HTTPStatus.INTERNAL_SERVER_ERROR,
                    close_conn=True,
                )

        def _handle_otlp_post(self, path: str, clen: int) -> None:
            """Accept pure-local loopback OTLP/HTTP JSON telemetry (strictly blocks browser CSRF)."""
            # Reject any browser-originated request (Origin / Sec-Fetch-* headers)
            if (
                self.headers.get("Origin")
                or self.headers.get("Sec-Fetch-Site")
                or self.headers.get("Sec-Fetch-Mode")
            ):
                self._send_json({"error": "forbidden_browser_otlp"}, status=HTTPStatus.FORBIDDEN, close_conn=True)
                return
            ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ctype != "application/json":
                self._send_json(
                    {
                        "error": "unsupported_media_type",
                        "hint": "Set OTEL_EXPORTER_OTLP_PROTOCOL=http/json for Agent Confluo local OTLP receiver",
                    },
                    status=HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
                    close_conn=True,
                )
                return
            raw_bytes = self._read_exact_body(clen, MAX_OTLP_RAW_BYTES)
            if raw_bytes is None:
                return
            if path == "/v1/traces":
                self._send_json({"partialSuccess": {}})
                return
            try:
                payload = decode_otlp_body(raw_bytes or b"{}", self.headers.get("Content-Encoding") or "")
            except ValueError as exc:
                st = HTTPStatus.REQUEST_ENTITY_TOO_LARGE if "too_large" in str(exc) else HTTPStatus.BAD_REQUEST
                self._send_json({"error": str(exc)}, status=st, close_conn=True)
                return
            except Exception:
                self._send_json({"error": "invalid_otlp_json"}, status=HTTPStatus.BAD_REQUEST, close_conn=True)
                return
            if ctx.demo or ctx.store is None:
                self._send_json({"partialSuccess": {}})
                return
            grok_records = extract_grok_otlp_timing_records(payload)
            if grok_records:
                append_otlp_records(ctx.store.grok_otel_path, grok_records)
            recs = extract_claude_otlp_timing_records(payload) if path == "/v1/logs" else []
            if recs:
                append_otlp_records(ctx.store.claude_otel_path, recs)
            self._send_json({"partialSuccess": {}})

        def do_POST(self) -> None:  # noqa: N802
            try:
                clen = self._validate_request_framing(allow_body=True)
                if clen is None:
                    return
                if not self._check_host():
                    return
                parsed = urlparse(self.path)
                path = parsed.path
                if path in ("/v1/logs", "/v1/metrics", "/v1/traces"):
                    self._handle_otlp_post(path, clen)
                    return
                if not self._check_csrf():
                    return

                raw_body = self._read_exact_body(clen, _MAX_POST_BYTES)
                if raw_body is None:
                    return

                body_obj: dict[str, Any] = {}
                if raw_body:
                    try:
                        decoded = json.loads(raw_body.decode("utf-8"))
                    except Exception:
                        self._send_json({"error": "invalid_json"}, status=HTTPStatus.BAD_REQUEST, close_conn=True)
                        return
                    if not isinstance(decoded, dict):
                        self._send_json(
                            {"error": "json_body_must_be_object"},
                            status=HTTPStatus.BAD_REQUEST,
                            close_conn=True,
                        )
                        return
                    body_obj = decoded

                if path in ("/api/cursor/login/start", "/api/cursor/login/cancel", "/api/cursor/logout"):
                    if ctx.demo or ctx.store is None:
                        self._send_json({"ok": False, "supported": False}, status=HTTPStatus.FORBIDDEN)
                        return
                    try:
                        action = {"/api/cursor/login/start": ctx.cursor_login.start_login,
                                  "/api/cursor/login/cancel": ctx.cursor_login.cancel,
                                  "/api/cursor/logout": ctx.logout_cursor}[path]
                        self._send_json({"ok": True, "supported": True, **action()})
                    except (OSError, ValueError):
                        self._send_json({"ok": False, "error": "cursor_auth_io"}, status=HTTPStatus.BAD_REQUEST)
                    return

                if path == "/api/refresh":
                    res = ctx.refresh_logs()
                    ctx.warm_primary_ranges_async()
                    self._send_json({"ok": True, **res})
                    return

                if path == "/api/quota/sync":
                    force = bool(body_obj.get("force", True))
                    policy = str(body_obj.get("policy") or "open15m")
                    res = ctx.sync_quotas(force=force, policy=policy)
                    if res.get("refreshed"):
                        ctx.warm_primary_ranges_async()
                    self._send_json({"ok": True, **res})
                    return

                if path == "/api/update/check":
                    force = bool(body_obj.get("force", False))
                    policy = str(body_obj.get("policy") or "manual")
                    res = ctx.check_updates(force=force, policy=policy)
                    self._send_json(res)
                    return

                self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
                self.close_connection = True
                return
            except Exception as exc:
                self._send_json({"error": "internal_error", "detail": str(exc)[:160]}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

    return ConfluoHandler


class _ConfluoThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False
    request_queue_size = 64

    def server_bind(self) -> None:
        """Bind listening socket directly without `socket.getfqdn()` startup DNS stalls."""
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = int(port)


class _IPv6ThreadingHTTPServer(_ConfluoThreadingHTTPServer):
    address_family = socket.AF_INET6


def is_loopback_port_listening(bind_host: str, port: int, timeout: float = 0.15) -> bool:
    """Return True if any local process is already accepting TCP connections on (bind_host, port).

    Catches wildcard (0.0.0.0 / ::) listeners on macOS/Windows where SO_REUSEADDR might
    otherwise permit a second loopback bind without raising EADDRINUSE.
    """
    if port <= 0:
        return False
    family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        sock.settimeout(timeout)
        return sock.connect_ex((bind_host, port)) == 0
    except OSError:
        return False
    finally:
        sock.close()


def create_server(
    host: str = "127.0.0.1",
    port: int = 7890,
    *,
    demo: bool = False,
    store: TelemetryStore | None = None,
    cache_dir: Path | None = None,
    themes_dir: Path | None = None,
    auto_fallback_port: bool = False,
    on_port_fallback: Callable[[int, int], None] | None = None,
) -> tuple[ThreadingHTTPServer, ConfluoContext]:
    """Create a loopback ThreadingHTTPServer ready to serve Agent Confluo."""
    if host not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError(
            f"Refusing to bind non-loopback address {host!r} for local telemetry privacy."
        )
    if not isinstance(port, int) or isinstance(port, bool) or not (0 <= port <= 65535):
        raise ValueError(f"Invalid port {port!r}: expected an integer between 0 and 65535.")

    bind_host = "127.0.0.1" if host == "localhost" else host
    ctx = ConfluoContext(store=None, demo=demo, bound_port=port, themes_dir=themes_dir)
    ctx.requested_port = port
    server_cls = _IPv6ThreadingHTTPServer if ":" in bind_host else _ConfluoThreadingHTTPServer
    handler_cls = _make_handler(ctx)

    candidates: list[int] = [port]
    if auto_fallback_port and port > 0:
        end_port = min(65535, port + _AUTO_PORT_SCAN_LIMIT)
        candidates.extend(range(port + 1, end_port + 1))
        candidates.append(0)

    # Bind BEFORE initializing/scanning disk cache so port conflicts resolve/fail immediately!
    server: ThreadingHTTPServer | None = None
    fallback_from: int | None = None
    last_os_err: OSError | None = None
    for idx, cand_port in enumerate(candidates):
        if auto_fallback_port and cand_port > 0 and is_loopback_port_listening(bind_host, cand_port):
            if idx == 0:
                fallback_from = port
            last_os_err = OSError(errno.EADDRINUSE, f"Port {cand_port} is already in use")
            continue
        try:
            server = server_cls((bind_host, cand_port), handler_cls)
            break
        except OSError as exc:
            port_conflict = exc.errno in _ADDR_IN_USE_ERRNOS or (
                os.name == "nt" and getattr(exc, "winerror", None) == 10013
            )
            if auto_fallback_port and port > 0 and port_conflict:
                if idx == 0:
                    fallback_from = port
                last_os_err = exc
                continue
            raise

    if server is None:
        raise last_os_err or OSError(errno.EADDRINUSE, f"Port {port} is already in use")

    server.daemon_threads = True
    actual_port = int(server.server_address[1])
    ctx.bound_port = actual_port
    if fallback_from is not None and actual_port != fallback_from:
        ctx.port_fallback_from = fallback_from
        if on_port_fallback is not None:
            on_port_fallback(fallback_from, actual_port)
    try:
        active_store = None if demo else (store or TelemetryStore(cache_dir=cache_dir))
        if active_store is not None:
            active_store.sync()
        ctx.store = active_store
    except Exception:
        server.server_close()
        raise
    return server, ctx
