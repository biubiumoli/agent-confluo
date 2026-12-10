"""Optional, opt-in cloud snapshot publisher for Agent Confluo (strictly OFF by default).

Architecture (2-key indexed binary pack + zero-parse edge slicing + SHA-256 diffing):
  - Packs `meta` + all pre-rendered dashboard slices (`snap:...`) into ONE KV key
    (`pack:snaps`) and recent full session turns (`turn:...`) into ONE KV key
    (`pack:turns`) using a tiny length-prefixed binary index (`CFP1` + uint32 header_len
    + JSON offset map + concatenated UTF-8 JSON payloads).
  - Edge Workers parse ONLY the ~1 KB index header (<0.1 ms CPU) and slice the exact
    JSON payload zero-copy, while cutting KV writes from 25–83 writes/sync down to
    at most 1–2 KV writes/sync — staying comfortably within Cloudflare KV's 1,000
    writes/day Free tier even during 16+ hours/day of continuous Agent coding.
  - Uploads ONLY packs whose semantic SHA-256 hash changed (ignoring wall-clock age
    fields), gzip-compressed in transit and stored uncompressed in edge KV.

Security & privacy invariants:
  - Makes ZERO network calls unless explicitly configured & enabled in user's local
    `cloud.json` (mode 0600, outside any repository) or environment variables.
  - Strictly requires `https://` endpoints (refuses plaintext HTTP).
  - Never follows HTTP redirects (prevents leaking Access or Bearer credentials).
  - Never uploads raw conversation text, prompts, code snippets, or local credentials.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import gzip
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import sys
import threading
import time
import urllib.error
from urllib.parse import urlencode, urlparse
import urllib.request
from typing import Any

from . import __version__
from .aggregator import get_session_all_turns
from .cache import default_cache_dir
from .server import ConfluoContext, create_server
from .updater import load_cached_update_status


_MAX_TURNS_SESSIONS = 160
_MAX_TOP_MODELS_PER_RANGE = 6
_RANGES = ("1h", "today", "1d", "7d", "30d")


def default_cloud_config_path() -> Path:
    env_p = os.environ.get("AGENT_CONFLUO_CLOUD_CONFIG")
    if env_p:
        return Path(env_p).expanduser()
    if sys.platform == "win32":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "agent-confluo" / "cloud.json"
        return Path.home() / "AppData" / "Roaming" / "agent-confluo" / "cloud.json"
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg).expanduser() / "agent-confluo" / "cloud.json"
    return Path.home() / ".config" / "agent-confluo" / "cloud.json"


def default_cloud_state_path() -> Path:
    return default_cache_dir() / "cloud_push_hashes.json"


@dataclass(frozen=True)
class CloudSyncConfig:
    enabled: bool
    endpoint: str
    sync_token: str
    cf_access_client_id: str = ""
    cf_access_client_secret: str = ""
    host_label: str = "Mac"
    min_interval_sec: int = 180
    include_titles: bool = True
    quota_sync_interval_sec: int = 900

    def endpoint_host(self) -> str:
        return (urlparse(self.endpoint).hostname or "").lower()


def validate_cloud_endpoint(endpoint: str) -> str:
    url = (endpoint or "").strip()
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("Cloud sync endpoint must be a valid https:// URL without embedded credentials.")
    return url


def load_cloud_config(config_path: Path | None = None) -> CloudSyncConfig | None:
    """Load optional cloud sync configuration. Returns None when unconfigured or disabled."""
    path = config_path if config_path is not None else default_cloud_config_path()
    raw: dict[str, Any] = {}
    if path.is_file():
        try:
            obj = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(obj, dict):
                raw = obj
        except Exception:
            return None

    endpoint = (os.environ.get("AGENT_CONFLUO_CLOUD_URL") or str(raw.get("endpoint") or "")).strip()
    sync_token = (os.environ.get("AGENT_CONFLUO_CLOUD_TOKEN") or str(raw.get("sync_token") or "")).strip()
    cf_id = (os.environ.get("AGENT_CONFLUO_CF_ACCESS_ID") or str(raw.get("cf_access_client_id") or "")).strip()
    cf_sec = (os.environ.get("AGENT_CONFLUO_CF_ACCESS_SECRET") or str(raw.get("cf_access_client_secret") or "")).strip()

    if not endpoint or not sync_token:
        return None
    enabled = bool(raw.get("enabled", True)) if raw else True
    if not enabled:
        return None

    try:
        clean_ep = validate_cloud_endpoint(endpoint)
    except ValueError:
        return None

    default_host = socket.gethostname().split(".")[0] or "Workstation"
    host_label = str(raw.get("host_label") or default_host).strip()[:32] or "Workstation"
    try:
        min_int = max(60, min(3600, int(raw.get("min_interval_sec", 180))))
    except (TypeError, ValueError):
        min_int = 180
    include_titles = bool(raw.get("include_titles", True))
    try:
        raw_qint = int(raw.get("quota_sync_interval_sec", 900))
        quota_sync_int = 0 if raw_qint <= 0 else max(300, min(86400, raw_qint))
    except (TypeError, ValueError):
        quota_sync_int = 900

    return CloudSyncConfig(
        enabled=True,
        endpoint=clean_ep,
        sync_token=sync_token,
        cf_access_client_id=cf_id,
        cf_access_client_secret=cf_sec,
        host_label=host_label,
        min_interval_sec=min_int,
        include_titles=include_titles,
        quota_sync_interval_sec=quota_sync_int,
    )


def _redact_snapshot_titles(snap: dict[str, Any]) -> None:
    for s in snap.get("sessions") or []:
        if isinstance(s, dict):
            s["title"] = f"{s.get('pf') or 'Agent'} Session"
            if "cwd" in s:
                s["cwd"] = ""
            for ch in s.get("children") or []:
                if isinstance(ch, dict):
                    ch["title"] = f"{ch.get('roleLabel') or 'Subagent'} Session"
                    if "cwd" in ch:
                        ch["cwd"] = ""


def _strip_embedded_turns_for_cloud(snap: dict[str, Any]) -> None:
    """Strip bulky embedded turn arrays from cloud list snapshots (full turns live in `pack:turns`).

    Collapsed session rows render strictly from `rollup` and per-child summary stats, while
    expanding any session lazily fetches full turns from `/api/session/turns`. Stripping
    duplicated embedded turns shrinks `pack:snaps` by ~6-9x for fast mobile/cross-border loads.
    """
    for s in snap.get("sessions") or []:
        if not isinstance(s, dict):
            continue
        if isinstance(s.get("turns"), list) and s["turns"]:
            s["turns"] = []
            s["truncated"] = True
        for ch in s.get("children") or []:
            if isinstance(ch, dict) and isinstance(ch.get("turns"), list) and ch["turns"]:
                ch["turns"] = []
                ch["truncated"] = True


def make_snapshot_key(rng: str, pf: str, client: str, mod: str | None = None, mod_pf: str | None = None) -> str:
    return f"snap:{rng}|{pf}|{client}|{mod or ''}|{mod_pf or ''}"


def make_turn_key(pf: str, sid: str) -> str:
    return f"turn:{pf}|{sid}"


def _json_bytes(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


_VOLATILE_HASH_KEYS = frozenset(
    {
        "generatedAt",
        "lastScanTs",
        "scanMs",
        "ageH",
        "ageHours",
        "when",
        "rel",
        "reset",
        "syncedReset",
        "quotaSyncTime",
        "quotaSyncedTs",
        "syncedTs",
        "syncedAt",
        "revision",
        "quotaRev",
    }
)


def _strip_volatile(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _strip_volatile(v) for k, v in obj.items() if k not in _VOLATILE_HASH_KEYS}
    if isinstance(obj, list):
        return [_strip_volatile(x) for x in obj]
    return obj


def _semantic_hash(key: str, obj: dict[str, Any]) -> str:
    """Stable content hash ignoring wall-clock relative fields so unchanged slices/turns skip KV writes."""
    if key.startswith("turn:"):
        turns = obj.get("turns") or []
        last_t = turns[-1] if turns and isinstance(turns[-1], dict) else {}
        sig = {
            "pf": obj.get("pf"),
            "sid": obj.get("sid"),
            "n": len(turns),
            "lastTs": last_t.get("tsFull") or last_t.get("tsStr") or "",
            "lastOut": last_t.get("out") or 0,
            "lastTot": last_t.get("tot") or 0,
        }
        return _sha256_hex(_json_bytes(sig))
    return _sha256_hex(_json_bytes(_strip_volatile(obj)))


def build_cloud_entries(
    ctx: ConfluoContext,
    *,
    host_label: str = "Mac",
    include_titles: bool = True,
) -> tuple[dict[str, Any], dict[str, tuple[bytes, str]]]:
    """Build ready-to-serve JSON byte entries + stable semantic hashes keyed for edge KV streaming."""
    ctx.ensure_fresh_logs()
    ver = ctx.get_version_info()
    synced_at = int(time.time())
    cloud_meta_block = {
        "enabled": True,
        "hostLabel": host_label,
        "syncedAt": synced_at,
        "revision": str(ver.get("revision") or ""),
        "quotaRev": int(ver.get("quotaRev") or 0),
    }

    base_7d = json.loads(
        ctx.get_snapshot_bytes(
            rng="7d",
            pf="all",
            client="all",
            mod=None,
            mod_pf=None,
            include_turns=ctx.demo,
        ).decode("utf-8")
    )
    installed = base_7d.get("installed") or {}
    active_pfs = [k for k, v in installed.items() if v and k != "T3 Code"]
    has_t3 = bool(installed.get("T3 Code"))
    clients = ("all", "native", "t3") if has_t3 else ("all",)

    entries: dict[str, tuple[bytes, str]] = {}
    session_refs: list[tuple[str, str]] = []
    seen_refs: set[tuple[str, str]] = set()
    slice_count = 0

    def _add_slice(rng: str, pf: str, client: str, mod: str | None = None, mod_pf: str | None = None) -> dict[str, Any]:
        nonlocal slice_count
        key = make_snapshot_key(rng, pf, client, mod, mod_pf)
        raw = json.loads(
            ctx.get_snapshot_bytes(
                rng=rng,
                pf=pf,
                client=client,
                mod=mod,
                mod_pf=mod_pf,
                include_turns=ctx.demo,
            ).decode("utf-8")
        )
        if not include_titles:
            _redact_snapshot_titles(raw)
        if not ctx.demo:
            _strip_embedded_turns_for_cloud(raw)
        if isinstance(raw.get("meta"), dict):
            raw["meta"]["cloud"] = cloud_meta_block
        if key not in entries:
            entries[key] = (_json_bytes(raw), _semantic_hash(key, raw))
            slice_count += 1
        for s in raw.get("sessions") or []:
            if isinstance(s, dict) and s.get("pf") and s.get("rawId"):
                ref = (str(s["pf"]), str(s["rawId"]))
                if ref not in seen_refs:
                    seen_refs.add(ref)
                    session_refs.append(ref)
            for ch in (s.get("children") or []) if isinstance(s, dict) else ():
                if isinstance(ch, dict) and ch.get("pf") and ch.get("rawId"):
                    cref = (str(ch["pf"]), str(ch["rawId"]))
                    if cref not in seen_refs:
                        seen_refs.add(cref)
                        session_refs.append(cref)
        return raw

    for rng in _RANGES:
        for client in clients:
            all_slice = _add_slice(rng, "all", client)
            for pf in active_pfs:
                _add_slice(rng, pf, client)
            if client == "all" and rng in ("7d", "30d"):
                top_models = (all_slice.get("models") or [])[:_MAX_TOP_MODELS_PER_RANGE]
                for m in top_models:
                    if isinstance(m, dict) and m.get("id"):
                        _add_slice(rng, "all", "all", str(m["id"]), str(m.get("pf") or ""))

    turns_count = 0
    if not ctx.demo and ctx.store is not None:
        for pf_id, sid in session_refs[:_MAX_TURNS_SESSIONS]:
            try:
                t_data = get_session_all_turns(ctx.store, pf_id, sid)
                if isinstance(t_data, dict) and t_data.get("ok"):
                    tkey = make_turn_key(pf_id, sid)
                    entries[tkey] = (_json_bytes(t_data), _semantic_hash(tkey, t_data))
                    turns_count += 1
            except Exception:
                continue

    upd = load_cached_update_status(
        (ctx.store.cache_dir / "update_cache.json") if (not ctx.demo and ctx.store is not None) else None
    )
    meta = {
        "ok": True,
        "mode": "cloud",
        "cloud": True,
        "schema": "confluo-cloud-v1",
        "version": __version__,
        "revision": str(ver.get("revision") or ""),
        "quotaRev": int(ver.get("quotaRev") or 0),
        "lastScanTs": float(ver.get("lastScanTs") or synced_at),
        "syncedAt": synced_at,
        "hostLabel": host_label,
        "sliceCount": slice_count,
        "turnsCount": turns_count,
        "update": {
            "currentVersion": str(upd.get("currentVersion") or __version__),
            "currentCommit": str(upd.get("currentCommit") or ""),
            "checked": bool(upd.get("checked")),
            "checkedAt": float(upd.get("checkedAt") or 0.0),
            "hasUpdate": bool(upd.get("hasUpdate")),
            "source": str(upd.get("source") or ""),
            "latestVersion": str(upd.get("latestVersion") or ""),
            "latestCommit": str(upd.get("latestCommit") or ""),
            "summary": str(upd.get("summary") or ""),
            "publishedAt": str(upd.get("publishedAt") or ""),
            "releaseUrl": str(upd.get("releaseUrl") or "https://github.com/biubiumoli/agent-confluo"),
            "installMethod": str(upd.get("installMethod") or ""),
            "upgradeCommand": str(upd.get("upgradeCommand") or "confluo update"),
        },
    }
    return meta, entries


_PACK_MAGIC = b"CFP1"


def pack_binary_entries(items: dict[str, bytes]) -> bytes:
    """Pack multiple raw UTF-8 JSON blobs into one indexed binary value (`CFP1`).

    Layout:
      - 4 bytes ASCII magic: b"CFP1"
      - 4 bytes big-endian uint32: byte length of UTF-8 JSON index header
      - JSON index: { key: [offset, byte_length], ... }
      - Concatenated raw JSON byte slices
    """
    index: dict[str, list[int]] = {}
    chunks: list[bytes] = []
    offset = 0
    for key in sorted(items.keys()):
        raw = items[key]
        index[key] = [offset, len(raw)]
        chunks.append(raw)
        offset += len(raw)
    header = json.dumps(index, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return _PACK_MAGIC + struct.pack(">I", len(header)) + header + b"".join(chunks)


def unpack_binary_entries(blob: bytes) -> dict[str, bytes]:
    """Decode a `CFP1` binary pack back into `{key: raw_json_bytes}`."""
    if len(blob) < 12 or blob[:4] != _PACK_MAGIC:
        raise ValueError("Invalid CFP1 pack header")
    header_len = struct.unpack(">I", blob[4:8])[0]
    body_start = 8 + header_len
    if header_len < 2 or body_start > len(blob):
        raise ValueError("Corrupt CFP1 pack length")
    index = json.loads(blob[8:body_start].decode("utf-8"))
    if not isinstance(index, dict):
        raise ValueError("Corrupt CFP1 pack index")
    out: dict[str, bytes] = {}
    for k, span in index.items():
        if isinstance(span, list) and len(span) == 2:
            off, ln = int(span[0]), int(span[1])
            if off >= 0 and ln > 0 and body_start + off + ln <= len(blob):
                out[str(k)] = blob[body_start + off : body_start + off + ln]
    return out


def build_cloud_packs(
    ctx: ConfluoContext,
    *,
    host_label: str = "Mac",
    include_titles: bool = True,
) -> tuple[dict[str, Any], dict[str, tuple[bytes, str]]]:
    """Build at most TWO KV keys (`pack:turns` and `pack:snaps`) to minimize KV writes."""
    meta, entries = build_cloud_entries(ctx, host_label=host_label, include_titles=include_titles)

    snap_items: dict[str, bytes] = {"meta": _json_bytes(meta)}
    # Include a 30-min quota-sync freshness bucket so cloud quotaSyncTime stays fresh even if % didn't change,
    # while any actual quota % change updates immediately via the slice payloads themselves.
    quota_ts_bucket = 0
    base_snap_raw = entries.get(make_snapshot_key("7d", "all", "all"))
    if base_snap_raw:
        try:
            q_ts = float((json.loads(base_snap_raw[0].decode("utf-8")).get("meta") or {}).get("quotaSyncedTs") or 0.0)
            if q_ts > 0:
                quota_ts_bucket = int(q_ts // 1800)
        except Exception:
            quota_ts_bucket = 0
    snap_sig_parts: list[tuple[str, str]] = [("quotaTsBucket", str(quota_ts_bucket))]
    turn_items: dict[str, bytes] = {}
    turn_sig_parts: list[tuple[str, str]] = []

    for key, (payload, sem_hash) in entries.items():
        if key.startswith("turn:"):
            turn_items[key] = payload
            turn_sig_parts.append((key, sem_hash))
        else:
            snap_items[key] = payload
            snap_sig_parts.append((key, sem_hash))

    packs: dict[str, tuple[bytes, str]] = {}
    if turn_items:
        turn_sig_parts.sort()
        turn_hash = _sha256_hex(_json_bytes({"t": turn_sig_parts}))
        packs["pack:turns"] = (pack_binary_entries(turn_items), turn_hash)

    snap_sig_parts.sort()
    snap_hash = _sha256_hex(_json_bytes({"s": snap_sig_parts}))
    packs["pack:snaps"] = (pack_binary_entries(snap_items), snap_hash)
    return meta, packs


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Never follow HTTP redirects so Access/Bearer credentials cannot leak cross-origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise urllib.error.HTTPError(req.full_url, code, f"Refused redirect to {newurl}", headers, fp)


def _load_pushed_hashes(state_path: Path, endpoint_host: str) -> dict[str, str]:
    if not state_path.is_file():
        return {}
    try:
        obj = json.loads(state_path.read_text(encoding="utf-8"))
        if isinstance(obj, dict) and obj.get("host") == endpoint_host and isinstance(obj.get("hashes"), dict):
            return {str(k): str(v) for k, v in obj["hashes"].items()}
    except Exception:
        pass
    return {}


def _save_pushed_hashes(state_path: Path, endpoint_host: str, hashes: dict[str, str]) -> None:
    try:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = state_path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"host": endpoint_host, "hashes": hashes}, ensure_ascii=False),
            encoding="utf-8",
        )
        os.replace(tmp, state_path)
    except Exception:
        pass


def _upload_single_key(
    opener: urllib.request.OpenerDirector,
    cfg: CloudSyncConfig,
    key: str,
    raw_json: bytes,
    *,
    timeout: float = 20.0,
) -> tuple[bool, int, str]:
    endpoint = validate_cloud_endpoint(cfg.endpoint)
    sep = "&" if "?" in endpoint else "?"
    url = f"{endpoint}{sep}{urlencode({'key': key})}"
    gz_body = gzip.compress(raw_json, compresslevel=6)
    headers = {
        "Authorization": f"Bearer {cfg.sync_token}",
        "Content-Type": "application/octet-stream",
        "X-Confluo-Encoding": "gzip",
        "User-Agent": f"AgentConfluo/{__version__}",
    }
    if cfg.cf_access_client_id and cfg.cf_access_client_secret:
        headers["CF-Access-Client-Id"] = cfg.cf_access_client_id
        headers["CF-Access-Client-Secret"] = cfg.cf_access_client_secret

    last_err = ""
    for attempt in range(3):
        req = urllib.request.Request(url, data=gz_body, headers=headers, method="POST")
        try:
            with opener.open(req, timeout=timeout) as resp:
                status = getattr(resp, "status", 200)
                if 200 <= status < 300:
                    return True, len(gz_body), ""
                last_err = f"HTTP {status}"
                if status < 500 and status != 429:
                    return False, 0, last_err
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read(300).decode("utf-8", "replace")
            except Exception:
                pass
            last_err = f"HTTP {exc.code}: {err_body or exc.reason}"
            if exc.code == 429 or "limit exceeded" in err_body.lower():
                return False, 0, last_err
            if exc.code < 500:
                return False, 0, last_err
        except Exception as exc:
            last_err = str(exc)[:160]
        if attempt < 2:
            time.sleep(0.6 * (attempt + 1))
    return False, 0, last_err


def push_cloud_snapshot(
    cfg: CloudSyncConfig,
    ctx: ConfluoContext,
    *,
    force_all: bool = False,
    state_path: Path | None = None,
    timeout: float = 30.0,
) -> tuple[bool, str]:
    """Build packed blobs (`pack:turns`, `pack:snaps`) and upload ONLY changed packs (max 2 KV writes)."""
    validate_cloud_endpoint(cfg.endpoint)
    meta, packs = build_cloud_packs(
        ctx,
        host_label=cfg.host_label,
        include_titles=cfg.include_titles,
    )
    sp = state_path if state_path is not None else default_cloud_state_path()
    host = cfg.endpoint_host()
    prev_hashes = {} if force_all else _load_pushed_hashes(sp, host)
    next_hashes = dict(prev_hashes)
    opener = urllib.request.build_opener(_NoRedirectHandler())

    uploaded = 0
    skipped = 0
    total_gz = 0
    # Upload `pack:turns` first, then `pack:snaps` (which atomically carries `meta`) last.
    for key in ("pack:turns", "pack:snaps"):
        if key not in packs:
            continue
        payload, h = packs[key]
        if not force_all and prev_hashes.get(key) == h:
            skipped += 1
            continue
        ok, gz_len, err = _upload_single_key(opener, cfg, key, payload, timeout=timeout)
        if not ok:
            _save_pushed_hashes(sp, host, next_hashes)
            return False, f"key={key} failed ({err})"
        next_hashes[key] = h
        uploaded += 1
        total_gz += gz_len

    _save_pushed_hashes(sp, host, next_hashes)
    return True, (
        f"uploaded {uploaded} pack(s) ({total_gz / 1024:.1f}KB gz), skipped {skipped} unchanged "
        f"[slices={meta['sliceCount']}, turns={meta['turnsCount']}]"
    )


class CloudSyncWorker(threading.Thread):
    """Low-overhead background daemon thread that pushes packed cloud snapshots only on local changes."""

    def __init__(self, ctx: ConfluoContext, cfg: CloudSyncConfig) -> None:
        super().__init__(name="confluo-cloud-sync", daemon=True)
        self._ctx = ctx
        self._cfg = cfg
        self._stop = threading.Event()
        self._last_sig: tuple[str, int] | None = None
        self._pending_sig: tuple[str, int] | None = None
        self._pending_since: float = 0.0
        self._last_push_ts: float = 0.0
        self._backoff_until: float = 0.0
        self._next_quota_check_ts: float = 0.0

    def stop(self) -> None:
        self._stop.set()

    def _maybe_refresh_quotas(self, now: float) -> None:
        q_int = self._cfg.quota_sync_interval_sec
        if q_int <= 0 or now < self._next_quota_check_ts or self._ctx.demo:
            return
        try:
            res = self._ctx.sync_quotas(force=False, policy="open15m", min_cooldown_sec=q_int)
            if res.get("agyMissing"):
                self._next_quota_check_ts = now + 3600.0
            else:
                self._next_quota_check_ts = now + 60.0
        except Exception:
            self._next_quota_check_ts = now + 300.0

    def run(self) -> None:
        if self._stop.wait(4.0):
            return
        while not self._stop.is_set():
            try:
                now = time.time()
                if now < self._backoff_until:
                    if self._stop.wait(30.0):
                        break
                    continue
                self._maybe_refresh_quotas(now)
                ver = self._ctx.get_version_info()
                sig = (str(ver.get("revision") or ""), int(ver.get("quotaRev") or 0))
                need_push = self._last_sig is None or sig != self._last_sig
                if need_push and (self._last_push_ts == 0.0 or (now - self._last_push_ts) >= self._cfg.min_interval_sec):
                    # Brief trailing settle (15s quiet or 45s max) so a multi-call Agent turn lands in ONE complete push.
                    if self._last_sig is not None:
                        if self._pending_sig != sig:
                            self._pending_sig = sig
                            if self._pending_since == 0.0:
                                self._pending_since = now
                            if (now - self._pending_since) < 45.0:
                                if self._stop.wait(15.0):
                                    break
                                continue
                    ok, msg = push_cloud_snapshot(self._cfg, self._ctx)
                    self._last_push_ts = time.time()
                    self._pending_sig = None
                    self._pending_since = 0.0
                    if ok:
                        self._last_sig = sig
                        print(f"[Agent Confluo] Cloud sync -> {self._cfg.endpoint_host()}: {msg}", flush=True)
                    else:
                        if "HTTP 429" in msg or "limit exceeded" in msg.lower():
                            self._backoff_until = time.time() + 1800.0
                            print(
                                f"[Agent Confluo] Cloud sync paused 30m (KV daily quota reached): {msg}",
                                flush=True,
                            )
                        else:
                            print(f"[Agent Confluo] Cloud sync warning ({self._cfg.endpoint_host()}): {msg}", flush=True)
                else:
                    self._pending_sig = None
                    self._pending_since = 0.0
            except Exception as exc:
                print(f"[Agent Confluo] Cloud sync error: {str(exc)[:160]}", flush=True)
            if self._stop.wait(15.0):
                break


def build_cloud_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-confluo cloud",
        description="Optional cloud snapshot sync commands (strictly off by default unless cloud.json is configured).",
    )
    sub = p.add_subparsers(dest="action", required=True)
    p_push = sub.add_parser("push", help="Build and push snapshot entries to your configured cloud endpoint now")
    p_push.add_argument("--force", action="store_true", help="Upload all slices and turns even if hashes match")
    sub.add_parser("status", help="Show local cloud sync configuration status (never prints secrets)")
    return p


def run_cloud_cli(argv: list[str]) -> int:
    args = build_cloud_parser().parse_args(argv)
    cfg_path = default_cloud_config_path()
    cfg = load_cloud_config(cfg_path)

    if args.action == "status":
        print(f"[Agent Confluo] Cloud config: {cfg_path} ({'exists' if cfg_path.is_file() else 'absent'})")
        if cfg is None:
            print("[Agent Confluo] Cloud sync:   disabled (local-only mode)")
            return 0
        print(f"[Agent Confluo] Cloud sync:   enabled -> {cfg.endpoint_host()}")
        print(f"[Agent Confluo] Host label:   {cfg.host_label}")
        print(f"[Agent Confluo] Min interval: {cfg.min_interval_sec}s (change-gated)")
        print(f"[Agent Confluo] Quota sync:   {'off' if cfg.quota_sync_interval_sec <= 0 else f'every {cfg.quota_sync_interval_sec}s'}")
        print(f"[Agent Confluo] Titles:       {'included' if cfg.include_titles else 'redacted'}")
        print(f"[Agent Confluo] Access token: {'configured' if cfg.cf_access_client_id else 'none'}")
        return 0

    if args.action == "push":
        if cfg is None:
            print(
                f"[Agent Confluo] Cloud sync is not configured. Create {cfg_path} first.",
                file=sys.stderr,
            )
            return 2
        server, ctx = create_server(host="127.0.0.1", port=0, demo=False)
        try:
            if cfg.quota_sync_interval_sec > 0:
                try:
                    ctx.sync_quotas(
                        force=bool(args.force),
                        policy="open15m",
                        min_cooldown_sec=cfg.quota_sync_interval_sec,
                    )
                except Exception:
                    pass
            ok, msg = push_cloud_snapshot(cfg, ctx, force_all=bool(args.force))
        finally:
            server.server_close()
        if ok:
            print(f"[Agent Confluo] Cloud push OK ({cfg.endpoint_host()}): {msg}")
            return 0
        print(f"[Agent Confluo] Cloud push failed ({cfg.endpoint_host()}): {msg}", file=sys.stderr)
        return 1

    return 2
