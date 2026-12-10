"""Strictly loopback (127.0.0.1) zero-dependency HTTP server for Agent Confluo."""

from __future__ import annotations

import base64
from collections import OrderedDict
from collections.abc import Callable
import errno
import hashlib
import json
import re
import socket
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from . import __version__
from .aggregator import build_live_snapshot, get_session_all_turns
from .cache import TelemetryStore
from .demo_data import build_demo_snapshot
from .otlp_receiver import (
    MAX_OTLP_RAW_BYTES,
    append_claude_otlp_records,
    decode_otlp_body,
    extract_claude_otlp_timing_records,
)
from .parsers import sync_agy_quota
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
_SNAPSHOT_CACHE_MAX = 32
_TURNS_CACHE_MAX = 48
_TURNS_CACHE_MAX_BYTES = 24 * 1024 * 1024
_SCRIPT_TAG_RE = re.compile(rb"<script(?:\s[^>]*)?>(.*?)</script>", re.S | re.I)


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
        if not port_str.isdigit():
            return False
        return int(port_str) == bound_port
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
        self._quota_lock = threading.Lock()
        self._update_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._fit_lock = threading.Lock()
        self._html_lock = threading.Lock()
        self._themes_lock = threading.Lock()
        self._quota_rev: int = 0
        self._snap_cache: OrderedDict[tuple[Any, ...], bytes] = OrderedDict()
        self._inflight: dict[tuple[Any, ...], threading.Event] = {}
        self._turns_cache: OrderedDict[tuple[Any, ...], bytes] = OrderedDict()
        self._turns_cache_bytes: int = 0
        self._turns_inflight: dict[tuple[Any, ...], threading.Event] = {}
        self._model_fit_rev: dict[str, tuple[Any, ...]] = {}
        self._model_fit_cache: dict[str, dict[tuple[str, str, int], dict[str, Any] | None]] = {}
        self._html_cache: tuple[int, int, bytes, str, str] | None = None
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

    def get_version_info(self) -> dict[str, Any]:
        """Ultra-lightweight (~100B) change-detection heartbeat for near-real-time UI updates."""
        if self.demo or self.store is None:
            return {
                "ok": True,
                "mode": "demo",
                "revision": 0,
                "quotaRev": 0,
                "scanMs": 0.0,
                "lastScanTs": time.time(),
            }
        self.ensure_fresh_logs(max_age_sec=2.5, blocking=False)
        return {
            "ok": True,
            "mode": "live",
            "revision": self.store.revision,
            "quotaRev": self._quota_rev,
            "scanMs": self.store.last_scan_ms,
            "lastScanTs": self.store.last_scan_ts,
        }

    def get_index_html_bundle(self) -> tuple[bytes, str, str] | None:
        """Return cached slim (html_bytes, etag, strict_csp), auto-extracting inline base64 art into RAM.

        Extracting the 73 inline data:image/* illustrations into `/assets/art/<hash>.<ext>` shrinks
        the HTML served on localhost from ~6.7 MB down to ~600 KB (11x faster browser parse on refresh)
        while keeping `agent_confluo/web/index.html` 100% self-contained single-file on disk.
        """
        try:
            st = WEB_INDEX_PATH.stat()
        except OSError:
            return None
        with self._html_lock:
            if self._html_cache is not None and self._html_cache[0] == st.st_mtime_ns and self._html_cache[1] == st.st_size:
                return self._html_cache[2], self._html_cache[3], self._html_cache[4]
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
        etag = f'"{hashlib.sha256(slim).hexdigest()[:16]}"'
        csp = _compute_html_csp(slim)
        with self._html_lock:
            self._art_assets = extracted_art
            self._html_cache = (st.st_mtime_ns, st.st_size, slim, etag, csp)
        return slim, etag, csp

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
        with self._fit_lock:
            self._model_fit_rev.clear()
            self._model_fit_cache.clear()
        return res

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
            try:
                with self._sync_lock:
                    if self.store is not None and (time.time() - self.store.last_scan_ts) >= max_age_sec:
                        self.store.sync()
            except Exception:
                pass
            finally:
                with self._bg_sync_lock:
                    self._bg_sync_running = False

        try:
            t = threading.Thread(target=_bg_worker, name="confluo-bg-sync", daemon=True)
            self._bg_sync_thread = t
            t.start()
        except Exception:
            with self._bg_sync_lock:
                self._bg_sync_running = False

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
    ) -> bytes:
        """Return pre-encoded UTF-8 JSON bytes with single-flight deduplication and LRU caching."""
        if self.demo or self.store is None:
            snap = build_demo_snapshot(rng=rng, pf=pf, client=client, mod=mod, mod_pf=mod_pf)
            return json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")

        self.ensure_fresh_logs(max_age_sec=5.0, blocking=blocking_sync)
        now = time.time()
        slot_sec = 60 if rng == "1h" else (120 if rng == "today" else (180 if rng == "1d" else 300))
        if pf in self.store.platform_revisions:
            rev_scope: tuple[Any, ...] = (pf, self.store.platform_revisions[pf], self.store.meta_revision)
        else:
            rev_scope = ("all", self.store.revision, self.store.meta_revision)
        key = (
            rev_scope,
            self._quota_rev,
            int(now // slot_sec),
            rng,
            pf,
            client,
            mod or "",
            mod_pf or "",
            include_turns,
        )

        while True:
            wait_ev: threading.Event | None = None
            with self._cache_lock:
                cached = self._snap_cache.get(key)
                if cached is not None:
                    self._snap_cache.move_to_end(key)
                    return cached
                wait_ev = self._inflight.get(key)
                if wait_ev is None:
                    my_ev = threading.Event()
                    self._inflight[key] = my_ev
                    break
            wait_ev.wait(timeout=15.0)

        try:
            snap = build_live_snapshot(
                self.store,
                rng=rng,
                pf=pf,
                client=client,
                mod=mod,
                mod_pf=mod_pf,
                include_turns=include_turns,
            )
            encoded = json.dumps(snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            with self._cache_lock:
                self._snap_cache[key] = encoded
                self._snap_cache.move_to_end(key)
                while len(self._snap_cache) > _SNAPSHOT_CACHE_MAX:
                    self._snap_cache.popitem(last=False)
            return encoded
        finally:
            with self._cache_lock:
                ev = self._inflight.pop(key, None)
                if ev is not None:
                    ev.set()

    def get_session_turns_bytes(self, pf: str, sid: str, *, blocking_sync: bool = False) -> bytes:
        """Return pre-encoded UTF-8 JSON bytes for a single session's turns with LRU & single-flight caching."""
        if self.demo or self.store is None:
            return b'{"ok":true,"demo":true,"turns":null}'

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
            with self._cache_lock:
                prev = self._turns_cache.pop(key, None)
                if prev is not None:
                    self._turns_cache_bytes -= len(prev)
                if len(encoded) <= _TURNS_CACHE_MAX_BYTES:
                    self._turns_cache[key] = encoded
                    self._turns_cache.move_to_end(key)
                    self._turns_cache_bytes += len(encoded)
                    while (
                        len(self._turns_cache) > _TURNS_CACHE_MAX
                        or self._turns_cache_bytes > _TURNS_CACHE_MAX_BYTES
                    ) and self._turns_cache:
                        _, evicted = self._turns_cache.popitem(last=False)
                        self._turns_cache_bytes -= len(evicted)
            return encoded
        finally:
            with self._cache_lock:
                ev = self._turns_inflight.pop(key, None)
                if ev is not None:
                    ev.set()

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

    def sync_quotas(
        self,
        force: bool = True,
        policy: str = "open15m",
        *,
        min_cooldown_sec: int | None = None,
    ) -> dict[str, Any]:
        if self.demo or self.store is None:
            return {"status": "demo_synced", "synced": True, "syncedTs": time.time()}
        if policy == "manual" and not force:
            return {"status": "skipped_manual", "synced": False, "syncedTs": 0.0}
        cooldown = min_cooldown_sec if min_cooldown_sec is not None else (600 if policy == "active10m" else 900)
        with self._quota_lock:
            cols, ts, note = sync_agy_quota(
                self.store.quota_cache_path,
                force=force,
                min_cooldown_sec=cooldown,
            )
            did_refresh = note == "synced"
            if did_refresh:
                self._quota_rev += 1
        if did_refresh or force:
            with self._sync_lock:
                self.store.sync()
            with self._cache_lock:
                self._snap_cache.clear()
        synced_ok = note in ("synced", "cached", "cooldown_15s")
        return {
            "status": note,
            "synced": synced_ok,
            "refreshed": did_refresh,
            "agyMissing": note == "agy_not_found",
            "syncedTs": ts,
            "agyPools": len(cols),
        }


def _make_handler(ctx: ConfluoContext) -> type[BaseHTTPRequestHandler]:
    class ConfluoHandler(BaseHTTPRequestHandler):
        timeout = 15

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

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

        def _send_bytes(
            self,
            body: bytes,
            content_type: str,
            status: int = HTTPStatus.OK,
            cache_ctl: str = "no-store",
            *,
            etag: str | None = None,
            csp: str | None = None,
        ) -> None:
            try:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", cache_ctl)
                if etag:
                    self.send_header("ETag", etag)
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Referrer-Policy", "no-referrer")
                self.send_header(
                    "Content-Security-Policy",
                    csp or "default-src 'none'; frame-ancestors 'none'; base-uri 'none'",
                )
                self.end_headers()
                if body:
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                return

        def _send_json(self, payload: dict[str, Any], status: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            self._send_bytes(body, "application/json; charset=utf-8", status=status)

        def do_GET(self) -> None:  # noqa: N802
            try:
                if not self._check_host():
                    return
                parsed = urlparse(self.path)
                path = parsed.path
                qs = parse_qs(parsed.query)

                if path in ("/", "/index.html"):
                    bundle = ctx.get_index_html_bundle()
                    if bundle is None:
                        self._send_bytes(
                            b"<h1>Agent Confluo UI asset missing</h1>",
                            "text/html; charset=utf-8",
                            status=HTTPStatus.INTERNAL_SERVER_ERROR,
                        )
                        return
                    raw_html, etag, csp = bundle
                    inm = (self.headers.get("If-None-Match") or "").strip()
                    if inm and inm == etag:
                        self._send_bytes(
                            b"",
                            "text/html; charset=utf-8",
                            status=HTTPStatus.NOT_MODIFIED,
                            cache_ctl="no-cache",
                            etag=etag,
                            csp=csp,
                        )
                        return
                    self._send_bytes(
                        raw_html,
                        "text/html; charset=utf-8",
                        status=HTTPStatus.OK,
                        cache_ctl="no-cache",
                        etag=etag,
                        csp=csp,
                    )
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
                    if inm and inm == etag:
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
                    if inm and inm == etag:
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

                if path == "/api/snapshot":
                    rng = (qs.get("rng") or ["7d"])[0]
                    pf = (qs.get("pf") or ["all"])[0]
                    client = (qs.get("client") or ["all"])[0]
                    mod = (qs.get("mod") or [""])[0] or None
                    mod_pf = (qs.get("mod_pf") or [""])[0] or None
                    want_turns = (qs.get("turns") or ["0"])[0] == "1"
                    body = ctx.get_snapshot_bytes(
                        rng=rng,
                        pf=pf,
                        client=client,
                        mod=mod,
                        mod_pf=mod_pf,
                        include_turns=want_turns,
                        blocking_sync=False,
                    )
                    self._send_bytes(body, "application/json; charset=utf-8")
                    return

                if path == "/api/session/turns":
                    pf_arg = (qs.get("pf") or [""])[0]
                    sid_arg = (qs.get("sid") or [""])[0]
                    if not pf_arg or not sid_arg:
                        self._send_json({"ok": False, "error": "missing_params"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    body = ctx.get_session_turns_bytes(pf_arg, sid_arg, blocking_sync=False)
                    self._send_bytes(body, "application/json; charset=utf-8")
                    return

                self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                return
            except Exception as exc:
                self._send_json({"error": "internal_error", "detail": str(exc)[:160]}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

        def _handle_otlp_post(self, path: str) -> None:
            """Accept pure-local loopback OTLP/HTTP JSON telemetry (strictly blocks browser CSRF)."""
            # Reject any browser-originated request (Origin / Sec-Fetch-* headers)
            if (
                self.headers.get("Origin")
                or self.headers.get("Sec-Fetch-Site")
                or self.headers.get("Sec-Fetch-Mode")
            ):
                self._send_json({"error": "forbidden_browser_otlp"}, status=HTTPStatus.FORBIDDEN)
                return
            ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ctype != "application/json":
                self._send_json(
                    {
                        "error": "unsupported_media_type",
                        "hint": "Set OTEL_EXPORTER_OTLP_PROTOCOL=http/json for Agent Confluo local OTLP receiver",
                    },
                    status=HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
                )
                return
            raw_clen = self.headers.get("Content-Length")
            try:
                clen = int(raw_clen) if raw_clen is not None else 0
            except ValueError:
                self._send_json({"error": "invalid_content_length"}, status=HTTPStatus.BAD_REQUEST)
                return
            if clen < 0 or clen > MAX_OTLP_RAW_BYTES:
                self._send_json({"error": "payload_too_large"}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
                return
            raw_bytes = self.rfile.read(clen) if clen > 0 else b"{}"
            if path in ("/v1/metrics", "/v1/traces"):
                self._send_json({"partialSuccess": {}})
                return
            try:
                payload = decode_otlp_body(raw_bytes, self.headers.get("Content-Encoding") or "")
            except ValueError as exc:
                st = HTTPStatus.REQUEST_ENTITY_TOO_LARGE if "too_large" in str(exc) else HTTPStatus.BAD_REQUEST
                self._send_json({"error": str(exc)}, status=st)
                return
            except Exception:
                self._send_json({"error": "invalid_otlp_json"}, status=HTTPStatus.BAD_REQUEST)
                return
            if ctx.demo or ctx.store is None:
                self._send_json({"partialSuccess": {}})
                return
            recs = extract_claude_otlp_timing_records(payload)
            if recs:
                append_claude_otlp_records(ctx.store.claude_otel_path, recs)
            self._send_json({"partialSuccess": {}})

        def do_POST(self) -> None:  # noqa: N802
            try:
                if not self._check_host():
                    return
                parsed = urlparse(self.path)
                path = parsed.path
                if path in ("/v1/logs", "/v1/metrics", "/v1/traces"):
                    self._handle_otlp_post(path)
                    return
                if not self._check_csrf():
                    return

                raw_clen = self.headers.get("Content-Length")
                clen = 0
                if raw_clen is not None:
                    try:
                        clen = int(raw_clen)
                    except ValueError:
                        self._send_json({"error": "invalid_content_length"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if clen < 0:
                        self._send_json({"error": "invalid_content_length"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if clen > _MAX_POST_BYTES:
                        self._send_json({"error": "payload_too_large"}, status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE)
                        return

                body_obj: dict[str, Any] = {}
                if clen > 0:
                    try:
                        decoded = json.loads(self.rfile.read(clen).decode("utf-8"))
                    except Exception:
                        self._send_json({"error": "invalid_json"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if not isinstance(decoded, dict):
                        self._send_json({"error": "json_body_must_be_object"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    body_obj = decoded

                if path == "/api/refresh":
                    res = ctx.refresh_logs()
                    self._send_json({"ok": True, **res})
                    return

                if path == "/api/quota/sync":
                    force = bool(body_obj.get("force", True))
                    policy = str(body_obj.get("policy") or "open15m")
                    res = ctx.sync_quotas(force=force, policy=policy)
                    self._send_json({"ok": True, **res})
                    return

                if path == "/api/update/check":
                    force = bool(body_obj.get("force", False))
                    policy = str(body_obj.get("policy") or "manual")
                    res = ctx.check_updates(force=force, policy=policy)
                    self._send_json(res)
                    return

                self._send_json({"error": "not_found"}, status=HTTPStatus.NOT_FOUND)
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                return
            except Exception as exc:
                self._send_json({"error": "internal_error", "detail": str(exc)[:160]}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

    return ConfluoHandler


class _IPv6ThreadingHTTPServer(ThreadingHTTPServer):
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
    server_cls = _IPv6ThreadingHTTPServer if ":" in bind_host else ThreadingHTTPServer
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
            if auto_fallback_port and port > 0 and exc.errno in _ADDR_IN_USE_ERRNOS:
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
