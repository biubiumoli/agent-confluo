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
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import socket
import ssl
import struct
import sys
import tempfile
import threading
import time
import urllib.error
from urllib.parse import urlencode, urlparse
import urllib.request
from typing import Any

from . import __version__
from .aggregator import get_archive_month_sessions, get_session_all_turns, list_archive_months
from .cache import default_cache_dir
from .parsers.skydive import discover_skydive_dbs
from .server import ConfluoContext, create_server, snapshot_cache_slot
from .updater import load_cached_update_status

_ORIG_GET_SESSION_ALL_TURNS = get_session_all_turns
_CANON_JSON_ENCODER = json.JSONEncoder(
    ensure_ascii=False,
    separators=(",", ":"),
    sort_keys=True,
    allow_nan=False,
)


_MAX_TURNS_SESSIONS = 320
_TURN_BUCKET_MAX_RAW_BYTES = 5 * 1024 * 1024
_TURN_BUCKET_MAX_GZ_BYTES = 2 * 1024 * 1024
_MAX_TURN_BUCKETS = 4
_MAX_ARCHIVE_MONTHS = 24
_MAX_ARCHIVE_MONTH_RAW_BYTES = 4 * 1024 * 1024
MAX_PACK_RAW_BYTES = 18 * 1024 * 1024
MAX_PACK_GZ_BYTES = 7 * 1024 * 1024
_RANGES = ("1h", "today", "1d", "7d", "14d", "30d")
_RANGE_PRIORITY = {"7d": 0, "14d": 1, "1d": 2, "today": 3, "1h": 4, "30d": 5}
_CLIENT_PRIORITY = {"all": 0, "native": 1, "t3": 2}
_SLIM_MODEL_STRIP_KEYS = ("actDays", "actMonthCols", "quotas", "sources")
_CLOSED_ARCHIVE_CACHE_LOCK = threading.Lock()
_CLOSED_ARCHIVE_CACHE: OrderedDict[tuple[Any, ...], tuple[bytes, str, dict[str, Any]]] = OrderedDict()
_CLOSED_ARCHIVE_CACHE_MAX = 64
_PRECOMPRESSED_GZ_LOCK = threading.Lock()
_PRECOMPRESSED_GZ_CACHE: OrderedDict[tuple[int, str], bytes] = OrderedDict()
_PRECOMPRESSED_GZ_MAX = 16
_CLOUD_SLICE_CACHE_LOCK = threading.Lock()
# logical_key -> cache entry dict (overwritten in-place per logical slice, zero cross-slice eviction)
_CLOUD_SLICE_CACHE: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()
_CLOUD_SLICE_CACHE_BYTES: int = 0
_CLOUD_SLICE_CACHE_MAX = 256
_CLOUD_SLICE_CACHE_MAX_BYTES = 32 * 1024 * 1024
_CLOUD_TURN_CACHE_LOCK = threading.Lock()
# key -> (payload_bytes, sem_hash)
_CLOUD_TURN_CACHE: OrderedDict[tuple[Any, ...], tuple[bytes, str]] = OrderedDict()
_CLOUD_TURN_CACHE_BYTES: int = 0
_CLOUD_TURN_CACHE_MAX = 384
_CLOUD_TURN_CACHE_MAX_BYTES = 16 * 1024 * 1024


def _slice_entry_byte_size(entry: dict[str, Any]) -> int:
    sz = len(entry.get("body_tail") or b"")
    ms = entry.get("master_sections")
    if isinstance(ms, dict):
        for v in ms.values():
            if isinstance(v, (bytes, bytearray)):
                sz += len(v)
    sp = entry.get("splice")
    if isinstance(sp, dict):
        for v in sp.values():
            if isinstance(v, (bytes, bytearray)):
                sz += len(v)
            elif isinstance(v, list):
                for item in v:
                    if isinstance(item, tuple) and len(item) == 2 and isinstance(item[1], (bytes, bytearray)):
                        sz += len(item[1])
    return sz


def _put_cloud_slice_cache(
    logical_key: tuple[Any, ...],
    entry: dict[str, Any],
) -> None:
    global _CLOUD_SLICE_CACHE_BYTES
    entry_sz = _slice_entry_byte_size(entry)
    if entry_sz > _CLOUD_SLICE_CACHE_MAX_BYTES // 2:
        return
    with _CLOUD_SLICE_CACHE_LOCK:
        prev = _CLOUD_SLICE_CACHE.pop(logical_key, None)
        if prev is not None:
            _CLOUD_SLICE_CACHE_BYTES -= _slice_entry_byte_size(prev)
        _CLOUD_SLICE_CACHE[logical_key] = entry
        _CLOUD_SLICE_CACHE.move_to_end(logical_key)
        _CLOUD_SLICE_CACHE_BYTES += entry_sz
        while (
            len(_CLOUD_SLICE_CACHE) > _CLOUD_SLICE_CACHE_MAX
            or _CLOUD_SLICE_CACHE_BYTES > _CLOUD_SLICE_CACHE_MAX_BYTES
        ) and _CLOUD_SLICE_CACHE:
            _, ev = _CLOUD_SLICE_CACHE.popitem(last=False)
            _CLOUD_SLICE_CACHE_BYTES -= _slice_entry_byte_size(ev)


def _get_cloud_slice_cache(logical_key: tuple[Any, ...]) -> dict[str, Any] | None:
    with _CLOUD_SLICE_CACHE_LOCK:
        hit = _CLOUD_SLICE_CACHE.get(logical_key)
        if hit is not None:
            _CLOUD_SLICE_CACHE.move_to_end(logical_key)
        return hit


def _put_cloud_turn_cache(cache_key: tuple[Any, ...], payload: bytes, sem_hash: str) -> None:
    global _CLOUD_TURN_CACHE_BYTES
    entry_sz = len(payload)
    if entry_sz > _CLOUD_TURN_CACHE_MAX_BYTES // 2:
        return
    with _CLOUD_TURN_CACHE_LOCK:
        prev = _CLOUD_TURN_CACHE.pop(cache_key, None)
        if prev is not None:
            _CLOUD_TURN_CACHE_BYTES -= len(prev[0])
        _CLOUD_TURN_CACHE[cache_key] = (payload, sem_hash)
        _CLOUD_TURN_CACHE.move_to_end(cache_key)
        _CLOUD_TURN_CACHE_BYTES += entry_sz
        while (
            len(_CLOUD_TURN_CACHE) > _CLOUD_TURN_CACHE_MAX
            or _CLOUD_TURN_CACHE_BYTES > _CLOUD_TURN_CACHE_MAX_BYTES
        ) and _CLOUD_TURN_CACHE:
            _, ev = _CLOUD_TURN_CACHE.popitem(last=False)
            _CLOUD_TURN_CACHE_BYTES -= len(ev[0])


def _get_cloud_turn_cache(cache_key: tuple[Any, ...]) -> tuple[bytes, str] | None:
    with _CLOUD_TURN_CACHE_LOCK:
        hit = _CLOUD_TURN_CACHE.get(cache_key)
        if hit is not None:
            _CLOUD_TURN_CACHE.move_to_end(cache_key)
        return hit


def _clear_cloud_caches() -> None:
    global _CLOUD_SLICE_CACHE_BYTES, _CLOUD_TURN_CACHE_BYTES
    with _CLOUD_SLICE_CACHE_LOCK:
        _CLOUD_SLICE_CACHE.clear()
        _CLOUD_SLICE_CACHE_BYTES = 0
    with _CLOUD_TURN_CACHE_LOCK:
        _CLOUD_TURN_CACHE.clear()
        _CLOUD_TURN_CACHE_BYTES = 0


def _cache_precompressed_gz(raw_blob: bytes, gz_bytes: bytes) -> None:
    sig = (len(raw_blob), hashlib.sha256(raw_blob[:4096] + raw_blob[-4096:]).hexdigest())
    with _PRECOMPRESSED_GZ_LOCK:
        _PRECOMPRESSED_GZ_CACHE[sig] = gz_bytes
        _PRECOMPRESSED_GZ_CACHE.move_to_end(sig)
        while len(_PRECOMPRESSED_GZ_CACHE) > _PRECOMPRESSED_GZ_MAX:
            _PRECOMPRESSED_GZ_CACHE.popitem(last=False)


def _get_precompressed_gz(raw_blob: bytes) -> bytes | None:
    sig = (len(raw_blob), hashlib.sha256(raw_blob[:4096] + raw_blob[-4096:]).hexdigest())
    with _PRECOMPRESSED_GZ_LOCK:
        hit = _PRECOMPRESSED_GZ_CACHE.get(sig)
        if hit is not None:
            _PRECOMPRESSED_GZ_CACHE.move_to_end(sig)
        return hit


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
            if s.get("isSkydive"):
                s["title"] = "Skydive Session"
                sky = s.get("skydive")
                if isinstance(sky, dict) and isinstance(sky.get("tasks"), list):
                    for ti, task in enumerate(sky["tasks"], 1):
                        if isinstance(task, dict):
                            task["title"] = f"Skydive Task #{ti}"
            else:
                s["title"] = f"{s.get('pf') or 'Agent'} Session"
            if "cwd" in s:
                s["cwd"] = ""
            for ch in s.get("children") or []:
                if isinstance(ch, dict):
                    ch["title"] = f"{ch.get('roleLabel') or 'Subagent'} Session"
                    if "cwd" in ch:
                        ch["cwd"] = ""
    for q in snap.get("quotas") or []:
        if isinstance(q, dict) and isinstance(q.get("skydive"), dict):
            for ri, run in enumerate(q["skydive"].get("runs") or [], 1):
                if isinstance(run, dict):
                    run["title"] = f"Skydive Session #{ri}"
    for h in snap.get("harnesses") or []:
        if isinstance(h, dict) and isinstance(h.get("skydive"), dict):
            for ri, run in enumerate(h["skydive"].get("runs") or [], 1):
                if isinstance(run, dict):
                    run["title"] = f"Skydive Session #{ri}"
    ser = snap.get("series")
    if isinstance(ser, dict):
        ct = ser.get("callTimeline")
        if isinstance(ct, dict) and isinstance(ct.get("sess"), list):
            ct["sess"] = [f"Session #{i + 1}" for i in range(len(ct["sess"]))]


def _strip_cursor_auth_for_cloud(raw: dict[str, Any]) -> None:
    # Account identity and local login controls never belong in a cloud pack.
    for src in raw.get("sources") or []:
        if src.get("id") == "Grok Build":
            for field in ("accountEmail", "accountSource", "accountCanLogout", "accountConfigured"):
                src.pop(field, None)
    for quota in raw.get("quotas") or []:
        quota.pop("needsLogin", None)
        quota.pop("canUpgradeAuth", None)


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


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False).encode("utf-8")


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _as_int_revision(val: Any) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return 0


_VOLATILE_HASH_KEYS = frozenset(
    {
        "generatedAt",
        "lastScanTs",
        "scanMs",
        "ageH",
        "ageSec",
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
_TURN_VOLATILE_HASH_KEYS = frozenset({"ageSec", "ageH"})


def _strip_keys(obj: Any, drop_keys: frozenset[str]) -> Any:
    """Copy-on-write volatile key filter: reuses unchanged subtrees by reference with zero deepcopy."""
    t = type(obj)
    if t is dict:
        out: dict[Any, Any] | None = None
        for k, v in obj.items():
            if k in drop_keys:
                if out is None:
                    out = {}
                    for pk, pv in obj.items():
                        if pk == k:
                            break
                        out[pk] = pv
                continue
            vt = type(v)
            nv = _strip_keys(v, drop_keys) if (vt is dict or vt is list) else v
            if nv is not v:
                if out is None:
                    out = {}
                    for pk, pv in obj.items():
                        if pk == k:
                            break
                        out[pk] = pv
                out[k] = nv
            elif out is not None:
                out[k] = v
        return obj if out is None else out
    if t is list:
        out_l: list[Any] | None = None
        for idx, x in enumerate(obj):
            xt = type(x)
            if xt is dict or xt is list:
                nx = _strip_keys(x, drop_keys)
                if nx is not x:
                    if out_l is None:
                        out_l = obj[:idx]
                    out_l.append(nx)
                elif out_l is not None:
                    out_l.append(x)
            elif out_l is not None:
                out_l.append(x)
        return obj if out_l is None else out_l
    return obj


def _strip_volatile(obj: Any) -> Any:
    return _strip_keys(obj, _VOLATILE_HASH_KEYS)


def _semantic_hash(key: str, obj: dict[str, Any]) -> str:
    """Stable content hash ignoring wall-clock relative fields with zero deep-copy of unchanged subtrees."""
    drop = _TURN_VOLATILE_HASH_KEYS if key.startswith("turn:") else _VOLATILE_HASH_KEYS
    h = hashlib.sha256()
    if type(obj) is dict:
        # Stream top-level sorted entries directly into SHA-256 so giant snapshots never allocate one monolithic JSON buffer
        h.update(b"{")
        first = True
        for k in sorted(obj.keys()):
            if k in drop:
                continue
            if not first:
                h.update(b",")
            first = False
            v = obj[k]
            vt = type(v)
            cleaned = _strip_keys(v, drop) if (vt is dict or vt is list) else v
            h.update(_CANON_JSON_ENCODER.encode(k).encode("utf-8"))
            h.update(b":")
            h.update(_CANON_JSON_ENCODER.encode(cleaned).encode("utf-8"))
        h.update(b"}")
        return h.hexdigest()
    cleaned_root = _strip_keys(obj, drop)
    h.update(_CANON_JSON_ENCODER.encode(cleaned_root).encode("utf-8"))
    return h.hexdigest()


def _estimate_pack_raw_bytes(items: dict[str, bytes]) -> int:
    """Compute exact CFP1 raw byte length for `items` without copying payload bytes."""
    if not items:
        return 10  # 4 magic + 4 len + b"{}"
    index: dict[str, list[int]] = {}
    offset = 0
    for key in sorted(items.keys()):
        ln = len(items[key])
        index[key] = [offset, ln]
        offset += ln
    header_len = len(json.dumps(index, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    return 8 + header_len + offset


def _gzip_compress_cached(data: bytes) -> bytes:
    hit = _get_precompressed_gz(data)
    if hit is not None:
        return hit
    gz = gzip.compress(data, compresslevel=6)
    _cache_precompressed_gz(data, gz)
    return gz


def _gzip_len(data: bytes) -> int:
    return len(_gzip_compress_cached(data))


def _max_raw_prefix_turns(turn_entries: list[tuple[str, bytes, str]], max_raw: int) -> int:
    """Find largest prefix k whose exact CFP1 raw size <= max_raw with ZERO payload copying or gzip."""
    if not turn_entries:
        return 0
    # Upper-bound raw length incrementally: header overhead per key is len(json(key)) + ~18 bytes
    running_payload = 0
    running_hdr_est = 10  # 4 magic + 4 len + "{}"
    cand_k = 0
    for idx, (k, payload, _) in enumerate(turn_entries, start=1):
        running_payload += len(payload)
        running_hdr_est += len(k.encode("utf-8")) + 20
        if running_payload + running_hdr_est <= max_raw:
            cand_k = idx
        else:
            # Verify exact raw size before stopping
            exact = _estimate_pack_raw_bytes({key: pl for key, pl, _ in turn_entries[:idx]})
            if exact <= max_raw:
                cand_k = idx
            else:
                break
    return cand_k


def _fit_turns_within_budgets(
    turn_entries: list[tuple[str, bytes, str]],
    *,
    max_raw: int,
    max_gz: int,
) -> tuple[list[tuple[str, bytes, str]], bytes | None]:
    """Return the longest recency-ordered prefix of `turn_entries` fitting both raw and gzip budgets."""
    if not turn_entries:
        return [], None

    max_raw_k = _max_raw_prefix_turns(turn_entries, max_raw)
    if max_raw_k <= 0:
        return [], None

    def _pack_prefix(k: int) -> tuple[bytes, int]:
        if k <= 0:
            return b"", 0
        items = {key: payload for key, payload, _ in turn_entries[:k]}
        blob = pack_binary_entries(items)
        return blob, _gzip_len(blob)

    # Test the largest raw-fitting prefix first (succeeds in 1 gzip call in >95% of cases!)
    top_blob, top_gz = _pack_prefix(max_raw_k)
    if len(top_blob) <= max_raw and top_gz <= max_gz:
        return turn_entries[:max_raw_k], top_blob

    lo, hi = 1, max_raw_k - 1
    best_k = 0
    best_blob: bytes | None = None
    while lo <= hi:
        mid = (lo + hi) // 2
        blob, gz_sz = _pack_prefix(mid)
        if len(blob) <= max_raw and gz_sz <= max_gz:
            best_k = mid
            best_blob = blob
            lo = mid + 1
        else:
            hi = mid - 1
    return turn_entries[:best_k], best_blob


def _pack_turns_into_buckets(
    turn_entries: list[tuple[str, bytes, str]],
    *,
    bucket_max_raw: int,
    bucket_max_gz: int,
    max_buckets: int = _MAX_TURN_BUCKETS,
) -> tuple[list[tuple[str, bytes, str]], dict[str, tuple[bytes, str]], dict[str, str]]:
    """Split recency-ordered session turns into hot `pack:turns` + deterministic overflow shards `pack:turns:1..N`.

    Bucket 0 (`pack:turns`) holds the newest recency-ordered hot sessions within budget.
    Overflow sessions are deterministically hashed (`sha256(turn_key) % (max_buckets - 1)`)
    into stable overflow buckets `pack:turns:1..N` (with cross-shard spillover if a single
    shard fills while sibling shards still have headroom). Adding 1 new session updates
    `pack:turns` and at most 1 overflow target shard instead of cascading across all buckets.
    """
    if not turn_entries:
        return [], {}, {}

    n_buckets = max(1, int(max_buckets))

    def _can_fit_single(entry: tuple[str, bytes, str]) -> bool:
        k, pl, _ = entry
        est_raw = len(pl) + len(k.encode("utf-8")) + 64
        # Fast path: an entry whose uncompressed size is already <= both raw and gzip caps
        # is guaranteed to fit without calling gzip.compress or polluting `_PRECOMPRESSED_GZ_CACHE`.
        if est_raw <= bucket_max_raw and est_raw <= bucket_max_gz:
            return True
        if est_raw > bucket_max_raw and _estimate_pack_raw_bytes({k: pl}) > bucket_max_raw:
            return False
        blob_s = pack_binary_entries({k: pl})
        return len(blob_s) <= bucket_max_raw and _gzip_len(blob_s) <= bucket_max_gz

    kept_all: list[tuple[str, bytes, str]] = []
    packs_out: dict[str, tuple[bytes, str]] = {}
    overflow_map: dict[str, str] = {}

    # 1. Pack hot bucket 0 (`pack:turns`) from the recency-ordered front (skipping individual oversized outliers)
    remaining = list(turn_entries)
    kept0: list[tuple[str, bytes, str]] = []
    blob0: bytes | None = None
    while remaining:
        kept0, blob0 = _fit_turns_within_budgets(
            remaining,
            max_raw=bucket_max_raw,
            max_gz=bucket_max_gz,
        )
        if kept0 and blob0 is not None:
            remaining = remaining[len(kept0) :]
            break
        # Front entry alone exceeds bucket budget; skip outlier so subsequent sessions can pack
        remaining = remaining[1:]

    if kept0 and blob0 is not None:
        sig0 = sorted((k, h) for k, _, h in kept0)
        packs_out["pack:turns"] = (blob0, _sha256_hex(_canonical_json_bytes({"t": sig0})))
        kept_all.extend(kept0)

    n_overflow = n_buckets - 1
    if not remaining or n_overflow <= 0:
        return kept_all, packs_out, overflow_map

    # 2. Deterministically route overflow sessions to stable shards 0..(n_overflow-1) -> `pack:turns:1..N`
    shard_candidates: list[list[tuple[str, bytes, str]]] = [[] for _ in range(n_overflow)]
    for entry in remaining:
        k = entry[0]
        s_idx = int.from_bytes(hashlib.sha256(k.encode("utf-8")).digest()[:4], "big") % n_overflow
        shard_candidates[s_idx].append(entry)

    shard_kept: list[list[tuple[str, bytes, str]]] = [[] for _ in range(n_overflow)]
    shard_blobs: list[bytes | None] = [None] * n_overflow
    spilled: list[tuple[int, tuple[str, bytes, str]]] = []
    for s_idx in range(n_overflow):
        cands = shard_candidates[s_idx]
        if not cands:
            continue
        # Drop single-session outliers larger than a single bucket before fitting prefix
        valid_cands = [e for e in cands if _can_fit_single(e)]
        if not valid_cands:
            continue
        k_s, b_s = _fit_turns_within_budgets(
            valid_cands,
            max_raw=bucket_max_raw,
            max_gz=bucket_max_gz,
        )
        if k_s and b_s is not None:
            shard_kept[s_idx] = list(k_s)
            shard_blobs[s_idx] = b_s
            for extra_e in valid_cands[len(k_s) :]:
                spilled.append((s_idx, extra_e))
        else:
            for extra_e in valid_cands:
                spilled.append((s_idx, extra_e))

    # 3. Batched spillover to sibling overflow shards (estimate raw headroom first, then pack once per modified shard)
    if spilled and n_overflow > 1:
        shard_raw_est = [
            len(shard_blobs[s_i]) if shard_blobs[s_i] is not None else 10
            for s_i in range(n_overflow)
        ]
        shard_spill_batches: list[list[tuple[str, bytes, str]]] = [[] for _ in range(n_overflow)]
        for pref_s, entry in spilled:
            ent_est = len(entry[1]) + len(entry[0].encode("utf-8")) + 24
            for step in range(1, n_overflow):
                alt_s = (pref_s + step) % n_overflow
                if shard_raw_est[alt_s] + ent_est <= bucket_max_raw:
                    shard_spill_batches[alt_s].append(entry)
                    shard_raw_est[alt_s] += ent_est
                    break
        for alt_s in range(n_overflow):
            batch = shard_spill_batches[alt_s]
            if not batch:
                continue
            combined = shard_kept[alt_s] + batch
            k_new, b_new = _fit_turns_within_budgets(
                combined,
                max_raw=bucket_max_raw,
                max_gz=bucket_max_gz,
            )
            if k_new and b_new is not None and len(k_new) > len(shard_kept[alt_s]):
                shard_kept[alt_s] = list(k_new)
                shard_blobs[alt_s] = b_new

    # 4. Finalize non-empty overflow shards
    for s_idx in range(n_overflow):
        k_s = shard_kept[s_idx]
        b_s = shard_blobs[s_idx]
        if not k_s or b_s is None:
            continue
        bkey = f"pack:turns:{s_idx + 1}"
        sig_parts = sorted((k, h) for k, _, h in k_s)
        bhash = _sha256_hex(_canonical_json_bytes({"t": sig_parts}))
        packs_out[bkey] = (b_s, bhash)
        kept_all.extend(k_s)
        for k, _, _ in k_s:
            overflow_map[k] = bkey

    return kept_all, packs_out, overflow_map


def _extract_sparse_t3_activity(act_days: Any) -> dict[str, dict[str, float]]:
    """Extract only non-zero daily T3 token entries `{YYYY-MM-DD: {pf: tokM}}` (~1–3 KB total)."""
    out: dict[str, dict[str, float]] = {}
    if not isinstance(act_days, list):
        return out
    for day in act_days:
        if not isinstance(day, dict):
            continue
        d_str = str(day.get("d") or "")
        by_pf = day.get("byPf")
        if not d_str or not isinstance(by_pf, dict):
            continue
        nz: dict[str, float] = {}
        for k, v in by_pf.items():
            try:
                fv = float(v or 0.0)
            except (TypeError, ValueError):
                fv = 0.0
            if fv > 0.0:
                nz[str(k)] = round(fv, 4)
        if nz:
            out[d_str] = nz
    return out


def _fit_snaps_within_budgets(
    base_snaps: list[tuple[str, bytes, str]],
    model_snaps: list[tuple[str, bytes, str]],
    *,
    total_model_candidates: int,
    build_meta_bytes: Any,
    shared_bytes: bytes | None = None,
    max_raw: int,
    max_gz: int,
) -> tuple[list[tuple[str, bytes, str]], bytes, int]:
    """Always keep `meta`, `shared`, and all base slices; greedily pack priority slim model slices."""

    def _build_items(k: int) -> tuple[dict[str, bytes], int]:
        dropped = max(0, total_model_candidates - k)
        slice_cnt = len(base_snaps) + k
        items: dict[str, bytes] = {"meta": build_meta_bytes(slice_cnt, dropped)}
        if shared_bytes:
            items["shared"] = shared_bytes
        for key, payload, _ in base_snaps:
            items[key] = payload
        for key, payload, _ in model_snaps[:k]:
            items[key] = payload
        return items, dropped

    def _pack_prefix(k: int) -> tuple[bytes, int, int]:
        items, dropped = _build_items(k)
        blob = pack_binary_entries(items)
        return blob, _gzip_len(blob), dropped

    # Trim k to the largest prefix fitting max_raw WITHOUT packing or gzipping oversized buffers!
    max_raw_k = 0
    if model_snaps:
        items_full, _ = _build_items(len(model_snaps))
        if _estimate_pack_raw_bytes(items_full) <= max_raw:
            max_raw_k = len(model_snaps)
        else:
            lo_r, hi_r = 0, len(model_snaps) - 1
            while lo_r <= hi_r:
                mid_r = (lo_r + hi_r) // 2
                items_m, _ = _build_items(mid_r)
                if _estimate_pack_raw_bytes(items_m) <= max_raw:
                    max_raw_k = mid_r
                    lo_r = mid_r + 1
                else:
                    hi_r = mid_r - 1

    if max_raw_k > 0:
        top_blob, top_gz, top_dropped = _pack_prefix(max_raw_k)
        if len(top_blob) <= max_raw and top_gz <= max_gz:
            return model_snaps[:max_raw_k], top_blob, top_dropped

    base_blob, base_gz, base_dropped = _pack_prefix(0)
    raw_len = len(base_blob)
    if raw_len > max_raw or base_gz > max_gz:
        raise ValueError(
            f"Base cloud snapshot pack exceeds Worker budget ({raw_len} B raw / {base_gz} B gz)"
        )
    if max_raw_k <= 1:
        return [], base_blob, base_dropped

    lo, hi = 1, max_raw_k - 1
    best_k = 0
    best_blob = base_blob
    best_dropped = base_dropped
    while lo <= hi:
        mid = (lo + hi) // 2
        blob, gz_sz, dropped = _pack_prefix(mid)
        if len(blob) <= max_raw and gz_sz <= max_gz:
            best_k = mid
            best_blob = blob
            best_dropped = dropped
            lo = mid + 1
        else:
            hi = mid - 1
    return model_snaps[:best_k], best_blob, best_dropped


def _build_cloud_snapshot_bundle(
    ctx: ConfluoContext,
    *,
    host_label: str = "Mac",
    include_titles: bool = True,
    max_pack_raw_bytes: int | None = None,
    max_pack_gz_bytes: int | None = None,
) -> tuple[dict[str, Any], dict[str, tuple[bytes, str]], dict[str, tuple[bytes, str]]]:
    """Build budget-bounded cloud entries AND packed CFP1 blobs in one pass."""
    raw_limit = MAX_PACK_RAW_BYTES if max_pack_raw_bytes is None else max(1, int(max_pack_raw_bytes))
    gz_limit = MAX_PACK_GZ_BYTES if max_pack_gz_bytes is None else max(1, int(max_pack_gz_bytes))

    yield_fn = getattr(ctx, "yield_for_interactive", None)
    if callable(yield_fn):
        yield_fn(max_wait_sec=2.0)
    ctx.ensure_fresh_logs(max_age_sec=2.0, blocking=True)
    ver = ctx.get_version_info()
    now_f = time.time()
    synced_at = int(now_f)
    rev_int = _as_int_revision(ver.get("revision"))
    quota_rev_int = int(ver.get("quotaRev") or 0)
    store_obj = None if ctx.demo else ctx.store
    store_db_key = getattr(store_obj, "_db_path_key", str(getattr(store_obj, "db_path", ""))) if store_obj is not None else ""
    if store_obj is not None and callable(getattr(store_obj, "get_cloud_slice_revs", None)):
        (
            db_epoch_int,
            store_rev_int,
            meta_rev_int,
            aux_rev_int,
            dim_floor_int,
            client_revs,
            pf_cli_revs,
            pf_dim_floor,
            mod_cli_revs,
        ) = store_obj.get_cloud_slice_revs()
        if rev_int != store_rev_int:
            # Synchronize with store_rev_int so dep signatures stay monotonic
            rev_int = store_rev_int
    else:
        db_epoch_int = int(getattr(store_obj, "db_epoch", 0)) if store_obj is not None else 0
        meta_rev_int = int(getattr(store_obj, "meta_revision", 0)) if store_obj is not None else 0
        aux_rev_int = int(getattr(store_obj, "aux_revision", 0)) if store_obj is not None else 0
        dim_floor_int = rev_int
        client_revs = {"all": rev_int, "native": rev_int, "t3": rev_int}
        pf_cli_revs = {}
        pf_dim_floor = {}
        mod_cli_revs = {}

    can_cache_cloud = store_obj is not None and not ctx.demo
    has_skydive = bool(discover_skydive_dbs(getattr(store_obj, "skydive_root", None))) if can_cache_cloud else False
    logical_prefix: tuple[Any, ...] = (
        id(ctx),
        id(store_obj),
        store_db_key,
        bool(include_titles),
        host_label,
    )
    cloud_meta_block = {
        "enabled": True,
        "hostLabel": host_label,
        "syncedAt": synced_at,
        "revision": rev_int,
        "quotaRev": quota_rev_int,
    }

    get_dict_fn = getattr(ctx, "get_snapshot_dict", None)

    def _eff_client_rev(c: str) -> int:
        if c == "all":
            return max(dim_floor_int, rev_int)
        return max(dim_floor_int, client_revs.get(c, 0))

    def _eff_pf_cli_rev(p: str, c: str) -> int:
        return max(dim_floor_int, pf_dim_floor.get((p, c), 0), pf_cli_revs.get((p, c), 0))

    def _eff_mod_cli_rev(p: str, m: str, c: str) -> int:
        return max(dim_floor_int, pf_dim_floor.get((p, c), 0), mod_cli_revs.get((p, m, c), 0))

    def _canon_encode(v: Any) -> bytes:
        return _CANON_JSON_ENCODER.encode(v).encode("utf-8")

    def _assemble_payload(meta_template: dict[str, Any] | None, body_tail: bytes) -> bytes:
        if meta_template is None:
            return body_tail
        m_cur = dict(meta_template)
        m_cur["revision"] = rev_int
        m_cur["quotaRev"] = quota_rev_int
        if isinstance(m_cur.get("cloud"), dict):
            c_cur = dict(m_cur["cloud"])
            c_cur["syncedAt"] = synced_at
            c_cur["revision"] = rev_int
            c_cur["quotaRev"] = quota_rev_int
            m_cur["cloud"] = c_cur
        return b'{"meta":' + _json_bytes(m_cur) + body_tail

    def _split_meta_and_tail(raw: dict[str, Any]) -> tuple[dict[str, Any] | None, bytes]:
        meta_obj = raw.get("meta")
        if not isinstance(meta_obj, dict):
            return None, _json_bytes(raw)
        meta_tpl = dict(meta_obj)
        if isinstance(meta_tpl.get("cloud"), dict):
            meta_tpl["cloud"] = dict(meta_tpl["cloud"])
        rest = {k: v for k, v in raw.items() if k != "meta"}
        rest_b = _json_bytes(rest)
        body_tail = (b"," + rest_b[1:]) if len(rest_b) > 2 else b"}"
        return meta_tpl, body_tail

    _SPLICE_EXPECTED_KEYS = frozenset({"meta", "installed", "kpi", "harnesses", "series", "models", "diagnostics"})

    def _build_master_sections(raw: dict[str, Any]) -> dict[str, bytes] | None:
        if not isinstance(raw.get("series"), dict) or not isinstance(raw.get("diagnostics"), dict):
            return None
        if "byPf" not in raw["series"] or "gapBins" not in raw["diagnostics"]:
            return None
        return {
            "harnesses": _canon_encode(_strip_keys(raw.get("harnesses"), _VOLATILE_HASH_KEYS)),
            "models": _canon_encode(_strip_keys(raw.get("models"), _VOLATILE_HASH_KEYS)),
            "series_byPf": _canon_encode(_strip_keys(raw["series"]["byPf"], _VOLATILE_HASH_KEYS)),
            "gapBins": _canon_encode(_strip_keys(raw["diagnostics"]["gapBins"], _VOLATILE_HASH_KEYS)),
        }

    def _build_splice_parts(raw: dict[str, Any], *, is_model_slice: bool) -> dict[str, Any] | None:
        if set(raw.keys()) != _SPLICE_EXPECTED_KEYS:
            return None
        meta_obj = raw.get("meta")
        if not isinstance(meta_obj, dict):
            return None
        meta_sem = _canon_encode(_strip_keys(meta_obj, _VOLATILE_HASH_KEYS))
        inst_b = _canon_encode(_strip_keys(raw["installed"], _VOLATILE_HASH_KEYS))
        kpi_b = _canon_encode(_strip_keys(raw["kpi"], _VOLATILE_HASH_KEYS))
        if is_model_slice:
            return {
                "kind": "model",
                "meta_sem": meta_sem,
                "installed": inst_b,
                "kpi": kpi_b,
                "series": _canon_encode(_strip_keys(raw["series"], _VOLATILE_HASH_KEYS)),
                "diagnostics": _canon_encode(_strip_keys(raw["diagnostics"], _VOLATILE_HASH_KEYS)),
            }
        ser = raw.get("series")
        diag = raw.get("diagnostics")
        if not isinstance(ser, dict) or not isinstance(diag, dict) or "byPf" not in ser or "gapBins" not in diag:
            return None
        ser_own = [
            (str(sk), _canon_encode(_strip_keys(sv, _VOLATILE_HASH_KEYS)))
            for sk, sv in sorted(ser.items())
            if sk != "byPf"
        ]
        diag_own = [
            (str(dk), _canon_encode(_strip_keys(dv, _VOLATILE_HASH_KEYS)))
            for dk, dv in sorted(diag.items())
            if dk != "gapBins"
        ]
        return {
            "kind": "platform",
            "meta_sem": meta_sem,
            "installed": inst_b,
            "kpi": kpi_b,
            "models": _canon_encode(_strip_keys(raw["models"], _VOLATILE_HASH_KEYS)),
            "ser_own": ser_own,
            "diag_own": diag_own,
        }

    def _merge_sorted_json_pairs(own_pairs: list[tuple[str, bytes]], extra_key: str, extra_val: bytes) -> bytes:
        parts: list[bytes] = [b"{"]
        inserted = False
        first = True
        for k, vb in own_pairs:
            if not inserted and extra_key < k:
                if not first:
                    parts.append(b",")
                parts.append(_canon_encode(extra_key) + b":" + extra_val)
                inserted = True
                first = False
            if not first:
                parts.append(b",")
            parts.append(_canon_encode(k) + b":" + vb)
            first = False
        if not inserted:
            if not first:
                parts.append(b",")
            parts.append(_canon_encode(extra_key) + b":" + extra_val)
        parts.append(b"}")
        return b"".join(parts)

    def _splice_cached_slice(
        sp: dict[str, Any],
        ms: dict[str, bytes],
    ) -> tuple[bytes, str]:
        if sp["kind"] == "model":
            diag_b = sp["diagnostics"]
            har_b = ms["harnesses"]
            inst_b = sp["installed"]
            kpi_b = sp["kpi"]
            mod_b = ms["models"]
            ser_b = sp["series"]
        else:
            diag_b = _merge_sorted_json_pairs(sp["diag_own"], "gapBins", ms["gapBins"])
            har_b = ms["harnesses"]
            inst_b = sp["installed"]
            kpi_b = sp["kpi"]
            mod_b = sp["models"]
            ser_b = _merge_sorted_json_pairs(sp["ser_own"], "byPf", ms["series_byPf"])

        body_tail = (
            b',"installed":'
            + inst_b
            + b',"kpi":'
            + kpi_b
            + b',"harnesses":'
            + har_b
            + b',"series":'
            + ser_b
            + b',"models":'
            + mod_b
            + b',"diagnostics":'
            + diag_b
            + b"}"
        )
        # Bit-for-bit identical canonical SHA-256 to `_semantic_hash(key, raw)` (sorted top-level keys)
        h = hashlib.sha256()
        h.update(b'{"diagnostics":')
        h.update(diag_b)
        h.update(b',"harnesses":')
        h.update(har_b)
        h.update(b',"installed":')
        h.update(inst_b)
        h.update(b',"kpi":')
        h.update(kpi_b)
        h.update(b',"meta":')
        h.update(sp["meta_sem"])
        h.update(b',"models":')
        h.update(mod_b)
        h.update(b',"series":')
        h.update(ser_b)
        h.update(b"}")
        return body_tail, h.hexdigest()

    def _fetch_snap_dict(
        *,
        rng: str,
        pf: str,
        client: str,
        mod: str | None,
        mod_pf: str | None,
        cache_store: bool,
    ) -> dict[str, Any]:
        if callable(get_dict_fn):
            return get_dict_fn(
                rng=rng,
                pf=pf,
                client=client,
                mod=mod,
                mod_pf=mod_pf,
                include_turns=ctx.demo,
                skip_sync=True,
                cache_store=cache_store,
            )
        raw_b = ctx.get_snapshot_bytes(
            rng=rng,
            pf=pf,
            client=client,
            mod=mod,
            mod_pf=mod_pf,
            include_turns=ctx.demo,
            skip_sync=True,
            cache_store=cache_store,
        )
        return json.loads(raw_b.decode("utf-8"))

    def _extract_slice_meta(raw: dict[str, Any], *, is_root_boot: bool, is_7d_t3: bool) -> dict[str, Any]:
        models_meta: list[tuple[str, str, float, int]] = []
        for m in raw.get("models") or []:
            if isinstance(m, dict) and m.get("id"):
                models_meta.append(
                    (
                        str(m["id"]),
                        str(m.get("pf") or ""),
                        float(m.get("totTok") or 0.0),
                        int(m.get("calls") or 0),
                    )
                )
        sess_refs: list[tuple[str, str, float, str]] = []
        for s in raw.get("sessions") or []:
            if not isinstance(s, dict):
                continue
            if s.get("pf") and s.get("rawId"):
                sess_refs.append(
                    (str(s["pf"]), str(s["rawId"]), float(s.get("lastTs") or 0.0), str(s.get("turnsVer") or ""))
                )
            for ch in s.get("children") or ():
                if isinstance(ch, dict) and ch.get("pf") and ch.get("rawId"):
                    sess_refs.append(
                        (
                            str(ch["pf"]),
                            str(ch["rawId"]),
                            float(ch.get("lastTs") or s.get("lastTs") or 0.0),
                            str(ch.get("turnsVer") or ""),
                        )
                    )
        smeta: dict[str, Any] = {
            "models": tuple(models_meta),
            "sess_refs": tuple(sess_refs),
        }
        if is_root_boot:
            smeta["installed"] = dict(raw.get("installed") or {})
            smeta["quotas_json"] = _json_bytes({"q": raw.get("quotas") or []})
            smeta["sources_json"] = _json_bytes({"s": raw.get("sources") or []})
            try:
                q_ts = float((raw.get("meta") or {}).get("quotaSyncedTs") or 0.0)
                smeta["quota_ts_bucket"] = int(q_ts // 1800) if q_ts > 0 else 0
            except Exception:
                smeta["quota_ts_bucket"] = 0
        if is_7d_t3:
            smeta["act_t3"] = _extract_sparse_t3_activity(raw.get("actDays"))
        return smeta

    base_snaps: list[tuple[str, bytes, str]] = []
    seen_snap_keys: set[str] = set()
    session_recency: dict[tuple[str, str], tuple[float, int, str]] = {}
    first_seen_counter = 0
    shared_act_t3: dict[str, dict[str, float]] = {}
    master_shared_sections: dict[tuple[str, str], dict[str, bytes]] = {}
    installed_sig: tuple[tuple[str, bool], ...] = ()

    def _record_session_refs(sess_refs: tuple[tuple[str, str, float, str], ...]) -> None:
        nonlocal first_seen_counter
        for spf, srid, last_ts, tver in sess_refs:
            ref = (spf, srid)
            prev = session_recency.get(ref)
            if prev is None:
                session_recency[ref] = (last_ts, first_seen_counter, tver)
                first_seen_counter += 1
            elif last_ts > prev[0] or (tver and not prev[2]):
                session_recency[ref] = (max(last_ts, prev[0]), prev[1], tver or prev[2])

    def _render_slice(
        rng: str,
        pf: str,
        client: str,
        mod: str | None = None,
        mod_pf: str | None = None,
    ) -> tuple[str, dict[str, Any], bytes, str]:
        nonlocal shared_act_t3
        key = make_snapshot_key(rng, pf, client, mod, mod_pf)
        is_root_boot = rng == "7d" and pf == "all" and client == "all" and mod is None and mod_pf is None
        is_range_master = pf == "all" and client == "all" and mod is None and mod_pf is None
        is_all_client_master = pf == "all" and mod is None
        is_7d_t3 = rng == "7d" and pf == "all" and client == "t3" and mod is None

        logical_ck: tuple[Any, ...] | None = None
        own_dep_sig: tuple[Any, ...] = ()
        master_dep_sig: tuple[Any, ...] = ()
        if can_cache_cloud:
            slot = snapshot_cache_slot(rng, now_f)
            base_g = (db_epoch_int, meta_rev_int, aux_rev_int, slot, installed_sig)
            sky_q_rev = quota_rev_int if has_skydive else 0
            master_dep_sig = (*base_g, _eff_client_rev(client), sky_q_rev)
            if is_root_boot:
                own_dep_sig = (*base_g, rev_int, quota_rev_int)
            elif is_all_client_master:
                own_dep_sig = master_dep_sig
            elif mod is None:
                own_dep_sig = (*base_g, _eff_pf_cli_rev(pf, client))
            elif mod_pf:
                own_dep_sig = (*base_g, _eff_mod_cli_rev(mod_pf, mod, client))
            else:
                own_dep_sig = master_dep_sig

            logical_ck = (*logical_prefix, key)
            hit = _get_cloud_slice_cache(logical_ck)
            if hit is not None:
                if hit["own_sig"] == own_dep_sig and hit["master_sig"] == master_dep_sig:
                    # Path 1: Full cache hit (steady-state warm, quota refresh for non-root slices, or unaffected client!)
                    if is_all_client_master and isinstance(hit.get("master_sections"), dict):
                        master_shared_sections[(rng, client)] = hit["master_sections"]
                    c_smeta = hit["smeta"]
                    if is_7d_t3 and "act_t3" in c_smeta:
                        shared_act_t3 = c_smeta["act_t3"]
                    _record_session_refs(c_smeta["sess_refs"])
                    payload_hit = _assemble_payload(hit["meta_template"], hit["body_tail"])
                    return key, c_smeta, payload_hit, hit["sem_hash"]
                if (
                    not is_all_client_master
                    and hit["own_sig"] == own_dep_sig
                    and isinstance(hit.get("splice"), dict)
                    and (rng, client) in master_shared_sections
                ):
                    ms_cur = master_shared_sections[(rng, client)]
                    # Avoid splicing Codex platform slice when Skydive runs are active on Codex (sessionsTotal may vary)
                    skip_codex_sky = (
                        mod is None
                        and pf == "Codex"
                        and client in ("all", "native")
                        and (has_skydive or b'"skydive":' in ms_cur["harnesses"])
                    )
                    if not skip_codex_sky:
                        # Path 2: Own data unchanged; splice fresh shared master sections in ~0.05 ms (0 SQLite!)
                        new_body_tail, new_sem_hash = _splice_cached_slice(hit["splice"], ms_cur)
                        updated_entry = {
                            **hit,
                            "master_sig": master_dep_sig,
                            "body_tail": new_body_tail,
                            "sem_hash": new_sem_hash,
                        }
                        _put_cloud_slice_cache(logical_ck, updated_entry)
                        c_smeta = hit["smeta"]
                        _record_session_refs(c_smeta["sess_refs"])
                        payload_sp = _assemble_payload(hit["meta_template"], new_body_tail)
                        return key, c_smeta, payload_sp, new_sem_hash

        if callable(yield_fn):
            yield_fn()
        is_primary_base = mod is None and pf == "all" and client == "all"
        raw: dict[str, Any] | None = None
        for _attempt in range(2):
            try:
                raw = _fetch_snap_dict(
                    rng=rng,
                    pf=pf,
                    client=client,
                    mod=mod,
                    mod_pf=mod_pf,
                    cache_store=is_primary_base,
                )
                break
            except RuntimeError as exc:
                if "snapshot_generation_conflict" in str(exc) and _attempt == 0:
                    time.sleep(0.05)
                    continue
                raise
        assert raw is not None
        _strip_cursor_auth_for_cloud(raw)
        if not include_titles:
            _redact_snapshot_titles(raw)
        if not ctx.demo:
            _strip_embedded_turns_for_cloud(raw)
        smeta = _extract_slice_meta(raw, is_root_boot=is_root_boot, is_7d_t3=is_7d_t3)
        if is_7d_t3 and "act_t3" in smeta:
            shared_act_t3 = smeta["act_t3"]
        _record_session_refs(smeta["sess_refs"])

        is_slim = mod is not None
        uses_shared = not is_root_boot
        sessions_from_all = not is_range_master
        sess_total = len(raw.get("sessions") or [])
        if uses_shared:
            for strip_key in _SLIM_MODEL_STRIP_KEYS:
                raw.pop(strip_key, None)
        if sessions_from_all:
            raw.pop("sessions", None)
        if isinstance(raw.get("meta"), dict):
            cblock = dict(cloud_meta_block)
            if is_slim:
                cblock["slimSlice"] = True
            if uses_shared:
                cblock["usesShared"] = True
            if sessions_from_all:
                cblock["sessionsFromAll"] = True
                cblock["sessionsTotal"] = sess_total
            raw["meta"]["cloud"] = cblock
        meta_tpl, body_tail = _split_meta_and_tail(raw)
        payload = _assemble_payload(meta_tpl, body_tail)
        sem_hash = _semantic_hash(key, raw)
        m_secs = _build_master_sections(raw) if is_all_client_master else None
        if m_secs is not None:
            master_shared_sections[(rng, client)] = m_secs
        splice_parts = (
            _build_splice_parts(raw, is_model_slice=(mod is not None))
            if (can_cache_cloud and not is_all_client_master)
            else None
        )
        if logical_ck is not None:
            _put_cloud_slice_cache(
                logical_ck,
                {
                    "own_sig": own_dep_sig,
                    "master_sig": master_dep_sig,
                    "meta_template": meta_tpl,
                    "body_tail": body_tail,
                    "sem_hash": sem_hash,
                    "smeta": smeta,
                    "master_sections": m_secs,
                    "splice": splice_parts,
                },
            )
        return key, smeta, payload, sem_hash

    # Boot from `7d|all|all||` first (reused as the 7d base slice — zero duplicate render!)
    boot_key, boot_smeta, boot_payload, boot_hash = _render_slice("7d", "all", "all")
    installed = dict(boot_smeta.get("installed") or {})
    installed_sig = tuple(sorted((str(k), bool(v)) for k, v in installed.items()))
    shared_quotas = json.loads(boot_smeta["quotas_json"].decode("utf-8"))["q"] if "quotas_json" in boot_smeta else []
    shared_sources = json.loads(boot_smeta["sources_json"].decode("utf-8"))["s"] if "sources_json" in boot_smeta else []
    has_t3 = bool(installed.get("T3"))
    active_pfs = [k for k, v in installed.items() if v and k != "T3"]
    clients = ("all", "native", "t3") if has_t3 else ("all",)

    # 1. Always build ALL base (rng, all/pf, client) slices first (100% full and self-contained).
    model_candidates: list[tuple[str, str, str, str, float, int]] = []
    seen_model_keys: set[str] = set()
    quota_ts_bucket = int(boot_smeta.get("quota_ts_bucket") or 0)

    for rng in _RANGES:
        for client in clients:
            if rng == "7d" and client == "all":
                key, all_smeta, payload, sem_hash = boot_key, boot_smeta, boot_payload, boot_hash
            else:
                key, all_smeta, payload, sem_hash = _render_slice(rng, "all", client)
            if key not in seen_snap_keys:
                seen_snap_keys.add(key)
                base_snaps.append((key, payload, sem_hash))
            for mod_id, mod_pf, tot_tok, calls in all_smeta.get("models") or ():
                mkey = make_snapshot_key(rng, "all", client, mod_id, mod_pf)
                if mkey in seen_model_keys:
                    continue
                seen_model_keys.add(mkey)
                model_candidates.append((rng, client, mod_id, mod_pf, tot_tok, calls))
            for pf in active_pfs:
                pf_key, _, pf_payload, pf_hash = _render_slice(rng, pf, client)
                if pf_key not in seen_snap_keys:
                    seen_snap_keys.add(pf_key)
                    base_snaps.append((pf_key, pf_payload, pf_hash))

    # 2. Sort candidate model slices globally by usage (tokens/calls descending) across all platforms.
    model_candidates.sort(
        key=lambda c: (
            -c[4],
            -c[5],
            _RANGE_PRIORITY.get(c[0], 9),
            _CLIENT_PRIORITY.get(c[1], 9),
            c[3].lower(),
            c[2].lower(),
        )
    )
    total_model_candidates = len(model_candidates)

    upd = load_cached_update_status(
        (ctx.store.cache_dir / "update_cache.json") if (not ctx.demo and ctx.store is not None) else None
    )

    shared_obj: dict[str, Any] = {
        "quotas": shared_quotas,
        "sources": shared_sources,
        "installed": installed,
        "actT3": shared_act_t3,
    }
    shared_bytes = _json_bytes(shared_obj)
    shared_sem_hash = _semantic_hash("shared", shared_obj)

    # 3. Build monthly read-only historical archives (`pack:archive:YYYY-MM`) strictly for closed past months,
    # caching immutable closed months keyed by (db_path, ym, include_titles, stats_sig, aux_revision).
    archive_months_meta: list[dict[str, Any]] = []
    archive_packs: dict[str, tuple[bytes, str]] = {}
    if not ctx.demo and ctx.store is not None:
        cur_ym = datetime.fromtimestamp(synced_at).strftime("%Y-%m")
        all_months = list_archive_months(ctx.store)
        past_months = [m for m in all_months if str(m.get("month") or "") < cur_ym][:_MAX_ARCHIVE_MONTHS]
        store_db_key = getattr(ctx.store, "_db_path_key", str(getattr(ctx.store, "db_path", "")))
        aux_rev = int(getattr(ctx.store, "aux_revision", 0))
        for m_info in past_months:
            ym = str(m_info["month"])
            arch_cache_key: tuple[Any, ...] = (
                store_db_key,
                ym,
                bool(include_titles),
                int(m_info.get("sessions") or 0),
                int(m_info.get("calls") or 0),
                float(m_info.get("totTokM") or 0.0),
                float(m_info.get("costUsd") or 0.0),
                tuple(sorted((str(k), int(v)) for k, v in (m_info.get("byPf") or {}).items())),
                aux_rev,
            )
            with _CLOSED_ARCHIVE_CACHE_LOCK:
                cached_arch = _CLOSED_ARCHIVE_CACHE.get(arch_cache_key)
                if cached_arch is not None:
                    _CLOSED_ARCHIVE_CACHE.move_to_end(arch_cache_key)
            if cached_arch is not None:
                c_payload, c_hash, c_meta = cached_arch
                archive_packs[f"pack:archive:{ym}"] = (c_payload, c_hash)
                archive_months_meta.append(dict(c_meta))
                continue

            if callable(yield_fn):
                yield_fn()
            m_data = get_archive_month_sessions(
                ctx.store,
                ym,
                include_titles=include_titles,
                paginate=False,
            )
            if not m_data.get("ok") or not m_data.get("sessions"):
                continue
            m_sessions = list(m_data["sessions"])
            m_payload = _json_bytes(m_data)
            m_info_out = dict(m_info)
            if len(m_payload) > _MAX_ARCHIVE_MONTH_RAW_BYTES:
                # Trim oldest tail only if an extreme single month exceeds 4 MB raw
                lo_a, hi_a = 1, len(m_sessions)
                best_a = m_payload
                best_n = 0
                while lo_a <= hi_a:
                    mid_a = (lo_a + hi_a) // 2
                    cand = {**m_data, "sessions": m_sessions[:mid_a], "truncated": True}
                    cb = _json_bytes(cand)
                    if len(cb) <= _MAX_ARCHIVE_MONTH_RAW_BYTES:
                        best_a = cb
                        best_n = mid_a
                        lo_a = mid_a + 1
                    else:
                        hi_a = mid_a - 1
                m_payload = best_a
                m_info_out = {**m_info_out, "truncated": True, "archivedSessions": best_n}
            m_hash = _sha256_hex(m_payload)
            with _CLOSED_ARCHIVE_CACHE_LOCK:
                _CLOSED_ARCHIVE_CACHE[arch_cache_key] = (m_payload, m_hash, dict(m_info_out))
                _CLOSED_ARCHIVE_CACHE.move_to_end(arch_cache_key)
                while len(_CLOSED_ARCHIVE_CACHE) > _CLOSED_ARCHIVE_CACHE_MAX:
                    _CLOSED_ARCHIVE_CACHE.popitem(last=False)
            archive_packs[f"pack:archive:{ym}"] = (m_payload, m_hash)
            archive_months_meta.append(m_info_out)

    def _make_meta_dict(
        slice_count: int,
        turns_count: int,
        dropped_models: int,
        turns_overflow_map: dict[str, str] | None = None,
        turns_bucket_count: int = 0,
    ) -> dict[str, Any]:
        meta_out: dict[str, Any] = {
            "ok": True,
            "mode": "cloud",
            "cloud": True,
            "schema": "confluo-cloud-v2",
            "version": __version__,
            "revision": rev_int,
            "quotaRev": quota_rev_int,
            "lastScanTs": float(ver.get("lastScanTs") or synced_at),
            "syncedAt": synced_at,
            "hostLabel": host_label,
            "sliceCount": slice_count,
            "turnsCount": turns_count,
            "turnsBuckets": turns_bucket_count,
            "droppedModelSlices": dropped_models,
            "archiveMonths": archive_months_meta,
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
        if turns_overflow_map:
            meta_out["turnsOverflowMap"] = turns_overflow_map
        return meta_out

    # 4. Build `pack:turns` buckets (`pack:turns`, `pack:turns:1`, ...) in session recency order,
    # reusing a SINGLE read-only SQLite connection across all cache misses and caching unchanged sessions by `turnsVer`.
    ordered_refs = sorted(
        session_recency.keys(),
        key=lambda ref: (-session_recency[ref][0], session_recency[ref][1]),
    )
    bucket_raw_cap = min(_TURN_BUCKET_MAX_RAW_BYTES, raw_limit)
    bucket_gz_cap = min(_TURN_BUCKET_MAX_GZ_BYTES, gz_limit)
    total_turn_raw_cap = bucket_raw_cap * _MAX_TURN_BUCKETS
    turn_entries_raw: list[tuple[str, bytes, str]] = []
    if not ctx.demo and ctx.store is not None:
        turn_fit_cache: dict[tuple[str, str, int], dict[str, Any] | None] = {}
        running_turn_raw = 10
        turn_slot = int(now_f // 600)
        can_use_native_turns = get_session_all_turns is _ORIG_GET_SESSION_ALL_TURNS
        shared_ro_con: Any = None
        try:
            for idx_t, (pf_id, sid) in enumerate(ordered_refs[:_MAX_TURNS_SESSIONS]):
                if running_turn_raw >= total_turn_raw_cap:
                    break
                if idx_t % 8 == 0 and callable(yield_fn):
                    yield_fn()
                tkey = make_turn_key(pf_id, sid)
                tver = session_recency[(pf_id, sid)][2]
                t_ck: tuple[Any, ...] | None = (
                    (id(ctx.store), store_db_key, db_epoch_int, pf_id, sid, tver, turn_slot)
                    if (can_use_native_turns and tver)
                    else None
                )
                cached_turn = _get_cloud_turn_cache(t_ck) if t_ck is not None else None
                if cached_turn is not None:
                    t_payload, t_sem_hash = cached_turn
                    est_add = len(t_payload) + len(tkey.encode("utf-8")) + 32
                    if running_turn_raw + est_add > total_turn_raw_cap:
                        break
                    running_turn_raw += est_add
                    turn_entries_raw.append((tkey, t_payload, t_sem_hash))
                    continue
                try:
                    if can_use_native_turns:
                        if shared_ro_con is None:
                            shared_ro_con = ctx.store._connect(readonly=True)
                            shared_ro_con.execute("BEGIN")
                        t_data = get_session_all_turns(
                            ctx.store,
                            pf_id,
                            sid,
                            now_ts=now_f,
                            fit_cache=turn_fit_cache,
                            con=shared_ro_con,
                        )
                    else:
                        t_data = get_session_all_turns(ctx.store, pf_id, sid, fit_cache=turn_fit_cache)
                    if isinstance(t_data, dict) and t_data.get("ok"):
                        t_payload = _json_bytes(t_data)
                        est_add = len(t_payload) + len(tkey.encode("utf-8")) + 32
                        if running_turn_raw + est_add > total_turn_raw_cap:
                            break
                        running_turn_raw += est_add
                        t_sem_hash = _semantic_hash(tkey, t_data)
                        if t_ck is not None:
                            _put_cloud_turn_cache(t_ck, t_payload, t_sem_hash)
                        turn_entries_raw.append((tkey, t_payload, t_sem_hash))
                except Exception:
                    continue
        finally:
            if shared_ro_con is not None:
                try:
                    shared_ro_con.close()
                except Exception:
                    pass

    kept_turns, turn_packs, turns_overflow_map = _pack_turns_into_buckets(
        turn_entries_raw,
        bucket_max_raw=bucket_raw_cap,
        bucket_max_gz=bucket_gz_cap,
        max_buckets=_MAX_TURN_BUCKETS,
    )
    turns_count = len(kept_turns)
    turns_bucket_count = len(turn_packs)

    # 5. Build slim model slices greedily in priority order while respecting raw byte budget.
    probe_meta_bytes = _json_bytes(
        _make_meta_dict(
            len(base_snaps) + total_model_candidates,
            turns_count,
            total_model_candidates,
            turns_overflow_map=turns_overflow_map,
            turns_bucket_count=turns_bucket_count,
        )
    )
    snap_raw_items: dict[str, bytes] = {"meta": probe_meta_bytes, "shared": shared_bytes}
    for key, payload, _ in base_snaps:
        snap_raw_items[key] = payload
    running_snap_raw = _estimate_pack_raw_bytes(snap_raw_items)

    model_snaps_raw: list[tuple[str, bytes, str]] = []
    for rng, client, mod_id, mod_pf, _tot_tok, _calls in model_candidates:
        mkey = make_snapshot_key(rng, "all", client, mod_id, mod_pf)
        if mkey in seen_snap_keys:
            continue
        if running_snap_raw >= raw_limit:
            break
        _, _, m_payload, m_hash = _render_slice(rng, "all", client, mod_id, mod_pf)
        est_add = len(m_payload) + len(mkey.encode("utf-8")) + 32
        if running_snap_raw + est_add > raw_limit:
            snap_raw_items[mkey] = m_payload
            exact_raw = _estimate_pack_raw_bytes(snap_raw_items)
            if exact_raw > raw_limit:
                del snap_raw_items[mkey]
                break
            running_snap_raw = exact_raw
        else:
            snap_raw_items[mkey] = m_payload
            running_snap_raw += est_add
        seen_snap_keys.add(mkey)
        model_snaps_raw.append((mkey, m_payload, m_hash))

    # 6. Finalize `pack:snaps` enforcing BOTH raw & gzip budgets strictly with exact final `meta`.
    kept_models, snaps_pack_blob, dropped_model_slices = _fit_snaps_within_budgets(
        base_snaps,
        model_snaps_raw,
        total_model_candidates=total_model_candidates,
        build_meta_bytes=lambda sc, dr: _json_bytes(
            _make_meta_dict(
                sc,
                turns_count,
                dr,
                turns_overflow_map=turns_overflow_map,
                turns_bucket_count=turns_bucket_count,
            )
        ),
        shared_bytes=shared_bytes,
        max_raw=raw_limit,
        max_gz=gz_limit,
    )

    final_slice_count = len(base_snaps) + len(kept_models)
    meta = _make_meta_dict(
        final_slice_count,
        turns_count,
        dropped_model_slices,
        turns_overflow_map=turns_overflow_map,
        turns_bucket_count=turns_bucket_count,
    )

    entries: dict[str, tuple[bytes, str]] = {}
    snap_sig_parts: list[tuple[str, str]] = [
        ("quotaTsBucket", str(quota_ts_bucket)),
        ("droppedModelSlices", str(dropped_model_slices)),
        ("shared", shared_sem_hash),
        ("archiveMonths", _sha256_hex(_canonical_json_bytes(archive_months_meta))),
        ("turnsOverflowMap", _sha256_hex(_canonical_json_bytes(turns_overflow_map))),
    ]
    for key, payload, sem_hash in base_snaps:
        entries[key] = (payload, sem_hash)
        snap_sig_parts.append((key, sem_hash))
    for key, payload, sem_hash in kept_models:
        entries[key] = (payload, sem_hash)
        snap_sig_parts.append((key, sem_hash))

    for key, payload, sem_hash in kept_turns:
        entries[key] = (payload, sem_hash)

    packs: dict[str, tuple[bytes, str]] = {}
    snap_sig_parts.sort()
    snap_hash = _sha256_hex(_canonical_json_bytes({"s": snap_sig_parts}))
    packs["pack:snaps"] = (snaps_pack_blob, snap_hash)

    for bkey, bval in turn_packs.items():
        packs[bkey] = bval
    for akey, aval in archive_packs.items():
        packs[akey] = aval

    return meta, entries, packs


def build_cloud_entries(
    ctx: ConfluoContext,
    *,
    host_label: str = "Mac",
    include_titles: bool = True,
    max_pack_raw_bytes: int | None = None,
    max_pack_gz_bytes: int | None = None,
) -> tuple[dict[str, Any], dict[str, tuple[bytes, str]]]:
    """Build ready-to-serve JSON byte entries + stable semantic hashes keyed for edge KV streaming."""
    meta, entries, _ = _build_cloud_snapshot_bundle(
        ctx,
        host_label=host_label,
        include_titles=include_titles,
        max_pack_raw_bytes=max_pack_raw_bytes,
        max_pack_gz_bytes=max_pack_gz_bytes,
    )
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
    max_pack_raw_bytes: int | None = None,
    max_pack_gz_bytes: int | None = None,
) -> tuple[dict[str, Any], dict[str, tuple[bytes, str]]]:
    """Build at most TWO KV keys (`pack:snaps` and `pack:turns`) strictly within raw/gzip byte budgets."""
    meta, _, packs = _build_cloud_snapshot_bundle(
        ctx,
        host_label=host_label,
        include_titles=include_titles,
        max_pack_raw_bytes=max_pack_raw_bytes,
        max_pack_gz_bytes=max_pack_gz_bytes,
    )
    return meta, packs


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Never follow HTTP redirects so Access/Bearer credentials cannot leak cross-origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise urllib.error.HTTPError(req.full_url, code, f"Refused redirect to {newurl}", headers, fp)


class _PooledHTTPSUploader:
    """Thread-safe keep-alive HTTPS uploader (strict https://, zero redirects, TLS reuse)."""

    def __init__(self, endpoint: str) -> None:
        clean_ep = validate_cloud_endpoint(endpoint)
        parsed = urlparse(clean_ep)
        self._host = parsed.hostname or ""
        self._port = parsed.port or 443
        self._base_path = parsed.path or "/"
        self._base_query = parsed.query or ""
        self._ssl_ctx = ssl.create_default_context()
        self._local = threading.local()
        self._conns_lock = threading.Lock()
        self._all_conns: list[http.client.HTTPSConnection] = []

    def _get_conn(self, timeout: float) -> http.client.HTTPSConnection:
        conn: http.client.HTTPSConnection | None = getattr(self._local, "conn", None)
        if conn is None:
            conn = http.client.HTTPSConnection(
                self._host,
                self._port,
                timeout=timeout,
                context=self._ssl_ctx,
            )
            self._local.conn = conn
            with self._conns_lock:
                self._all_conns.append(conn)
        else:
            conn.timeout = timeout
        return conn

    def _reset_local_conn(self) -> None:
        conn: http.client.HTTPSConnection | None = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    def request_post(
        self,
        key: str,
        gz_body: bytes,
        headers: dict[str, str],
        *,
        timeout: float = 20.0,
    ) -> tuple[int, str]:
        q_part = urlencode({"key": key})
        full_q = f"{self._base_query}&{q_part}" if self._base_query else q_part
        target = f"{self._base_path}?{full_q}"
        req_headers = {**headers, "Content-Length": str(len(gz_body)), "Connection": "keep-alive"}
        for conn_try in range(2):
            conn = self._get_conn(timeout)
            try:
                conn.request("POST", target, body=gz_body, headers=req_headers)
                resp = conn.getresponse()
                status = int(resp.status)
                raw_err = resp.read(4096)
                # Ensure socket is fully drained before keep-alive reuse
                if len(raw_err) == 4096 and resp.read(1):
                    self._reset_local_conn()
                if 300 <= status < 400:
                    loc = resp.getheader("Location") or ""
                    self._reset_local_conn()
                    return status, f"Refused redirect to {loc}"
                if (resp.getheader("Connection") or "").lower() == "close":
                    self._reset_local_conn()
                return status, raw_err[:300].decode("utf-8", "replace")
            except (http.client.RemoteDisconnected, http.client.CannotSendRequest, ConnectionResetError, BrokenPipeError):
                self._reset_local_conn()
                if conn_try == 0:
                    continue
                raise
            except Exception:
                self._reset_local_conn()
                raise
        raise OSError("HTTPS keep-alive connection retry exhausted")

    def close(self) -> None:
        with self._conns_lock:
            conns = list(self._all_conns)
            self._all_conns.clear()
        for conn in conns:
            try:
                conn.close()
            except Exception:
                pass
        self._local.conn = None


def _load_pushed_hashes(state_path: Path, endpoint_host: str) -> dict[str, str]:
    try:
        if state_path.is_symlink() or state_path.parent.is_symlink() or not state_path.is_file():
            return {}
        obj = json.loads(state_path.read_text(encoding="utf-8"))
        if isinstance(obj, dict) and obj.get("host") == endpoint_host and isinstance(obj.get("hashes"), dict):
            return {str(k): str(v) for k, v in obj["hashes"].items()}
    except Exception:
        pass
    return {}


def _save_pushed_hashes(state_path: Path, endpoint_host: str, hashes: dict[str, str]) -> None:
    tmp_path: str | None = None
    try:
        if state_path.is_symlink() or state_path.parent.is_symlink():
            return
        state_path.parent.mkdir(parents=True, exist_ok=True)
        if state_path.is_symlink() or state_path.parent.is_symlink():
            return
        payload = json.dumps({"host": endpoint_host, "hashes": hashes}, ensure_ascii=False).encode("utf-8")
        fd, tmp_path = tempfile.mkstemp(
            prefix=f".{state_path.name}.",
            suffix=".tmp",
            dir=str(state_path.parent),
        )
        fd_owned = True
        try:
            try:
                os.chmod(tmp_path, 0o600)
            except OSError:
                pass
            f_obj = os.fdopen(fd, "wb")
            fd_owned = False
            with f_obj as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
        except Exception:
            if fd_owned:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise
        if state_path.is_symlink():
            raise OSError("Refusing to overwrite symlink state path")
        os.replace(tmp_path, state_path)
        tmp_path = None
    except Exception:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def _upload_single_key(
    opener: Any,
    cfg: CloudSyncConfig,
    key: str,
    raw_json: bytes,
    *,
    timeout: float = 20.0,
) -> tuple[bool, int, str]:
    endpoint = validate_cloud_endpoint(cfg.endpoint)
    gz_body = _gzip_compress_cached(raw_json)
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
    if isinstance(opener, _PooledHTTPSUploader):
        for attempt in range(3):
            try:
                status, err_body = opener.request_post(key, gz_body, headers, timeout=timeout)
                if 200 <= status < 300:
                    return True, len(gz_body), ""
                last_err = f"HTTP {status}: {err_body}" if err_body else f"HTTP {status}"
                if status == 429 or "limit exceeded" in err_body.lower():
                    return False, 0, last_err
                if status < 500:
                    return False, 0, last_err
            except Exception as exc:
                last_err = str(exc)[:160]
            if attempt < 2:
                time.sleep(0.6 * (attempt + 1))
        return False, 0, last_err

    sep = "&" if "?" in endpoint else "?"
    url = f"{endpoint}{sep}{urlencode({'key': key})}"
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
    """Build packed blobs (`pack:snaps`, `pack:turns`, `pack:archive:*`) and upload ONLY changed packs.

    Uploads `pack:snaps` FIRST so dashboard snapshots are never blocked by secondary pack failures,
    persists `pack:snaps`'s hash immediately, and then uploads changed secondary packs over pooled
    keep-alive HTTPS connections (concurrently when multiple packs changed).
    """
    validate_cloud_endpoint(cfg.endpoint)
    try:
        meta, packs = build_cloud_packs(
            ctx,
            host_label=cfg.host_label,
            include_titles=cfg.include_titles,
        )
    except ValueError as exc:
        msg = str(exc)
        if "exceeds Worker budget" in msg or "exceeds budget" in msg.lower():
            return False, f"base pack exceeds budget ({msg})"
        raise
    sp = state_path if state_path is not None else default_cloud_state_path()
    host = cfg.endpoint_host()
    prev_hashes = {} if force_all else _load_pushed_hashes(sp, host)
    next_hashes = dict(prev_hashes)
    uploader = _PooledHTTPSUploader(cfg.endpoint)

    uploaded = 0
    skipped = 0
    total_gz = 0
    snaps_ok = True

    try:
        # 1. Upload `pack:snaps` FIRST (carries `meta` + all dashboard slices) and persist its hash immediately.
        if "pack:snaps" in packs:
            payload, h = packs["pack:snaps"]
            if not force_all and prev_hashes.get("pack:snaps") == h:
                skipped += 1
            else:
                ok, gz_len, err = _upload_single_key(uploader, cfg, "pack:snaps", payload, timeout=timeout)
                if not ok:
                    _save_pushed_hashes(sp, host, next_hashes)
                    return False, f"key=pack:snaps failed ({err})"
                next_hashes["pack:snaps"] = h
                _save_pushed_hashes(sp, host, next_hashes)
                uploaded += 1
                total_gz += gz_len

        # 2. Upload `pack:turns` buckets and monthly `pack:archive:YYYY-MM` — isolated so transient errors never block `pack:snaps`.
        secondary_keys = [
            k for k in packs.keys() if k == "pack:turns"
        ] + sorted(
            k for k in packs.keys() if k.startswith("pack:turns:")
        ) + sorted(
            (k for k in packs.keys() if k.startswith("pack:archive:")),
            reverse=True,
        )
        pending_secondary: list[tuple[str, bytes, str]] = []
        for skey in secondary_keys:
            payload, h = packs[skey]
            if not force_all and prev_hashes.get(skey) == h:
                skipped += 1
                continue
            pending_secondary.append((skey, payload, h))

        secondary_errs: list[str] = []
        if len(pending_secondary) == 1:
            skey, payload, h = pending_secondary[0]
            ok, gz_len, err = _upload_single_key(uploader, cfg, skey, payload, timeout=timeout)
            if ok:
                next_hashes[skey] = h
                _save_pushed_hashes(sp, host, next_hashes)
                uploaded += 1
                total_gz += gz_len
            else:
                secondary_errs.append(f"key={skey} failed ({err})")
        elif len(pending_secondary) > 1:
            state_lock = threading.Lock()

            def _do_upload(item: tuple[str, bytes, str]) -> tuple[str, bool, int, str, str]:
                sk, pl, sh = item
                ok_i, gz_i, err_i = _upload_single_key(uploader, cfg, sk, pl, timeout=timeout)
                if ok_i:
                    with state_lock:
                        next_hashes[sk] = sh
                return sk, ok_i, gz_i, err_i, sh

            with ThreadPoolExecutor(max_workers=min(3, len(pending_secondary))) as pool:
                for sk, ok_i, gz_i, err_i, _sh in pool.map(_do_upload, pending_secondary):
                    if ok_i:
                        uploaded += 1
                        total_gz += gz_i
                    else:
                        secondary_errs.append(f"key={sk} failed ({err_i})")
    finally:
        uploader.close()

    _save_pushed_hashes(sp, host, next_hashes)
    dropped = int(meta.get("droppedModelSlices") or 0)
    dropped_sfx = f", droppedModels={dropped}" if dropped > 0 else ""
    arch_cnt = len(meta.get("archiveMonths") or [])
    arch_sfx = f", archives={arch_cnt}" if arch_cnt > 0 else ""
    if secondary_errs:
        return False, (
            f"partial: uploaded {uploaded} pack(s) ({total_gz / 1024:.1f}KB gz), skipped {skipped} unchanged; "
            f"{'; '.join(secondary_errs[:3])} "
            f"[slices={meta['sliceCount']}, turns={meta['turnsCount']}{dropped_sfx}{arch_sfx}]"
        )
    return snaps_ok, (
        f"uploaded {uploaded} pack(s) ({total_gz / 1024:.1f}KB gz), skipped {skipped} unchanged "
        f"[slices={meta['sliceCount']}, turns={meta['turnsCount']}{dropped_sfx}{arch_sfx}]"
    )


class CloudSyncWorker(threading.Thread):
    """Low-overhead background daemon thread that pushes packed cloud snapshots only on local changes."""

    def __init__(self, ctx: ConfluoContext, cfg: CloudSyncConfig) -> None:
        super().__init__(name="confluo-cloud-sync", daemon=True)
        self._ctx = ctx
        self._cfg = cfg
        self._stop = threading.Event()
        self._last_sig: tuple[int, int] | None = None
        self._pending_sig: tuple[int, int] | None = None
        self._pending_since: float = 0.0
        self._last_push_ts: float = 0.0
        self._backoff_until: float = 0.0
        self._fail_streak: int = 0
        self._budget_failed_sig: tuple[int, int] | None = None
        self._next_quota_check_ts: float = 0.0

    def stop(self) -> None:
        self._stop.set()

    def _maybe_refresh_quotas(self, now: float) -> None:
        q_int = self._cfg.quota_sync_interval_sec
        if q_int <= 0 or now < self._next_quota_check_ts or self._ctx.demo:
            return
        try:
            res = self._ctx.sync_quotas(force=False, policy="open15m", min_cooldown_sec=q_int)
            if res.get("agyMissing") and not res.get("codexSynced"):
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
                sig = (_as_int_revision(ver.get("revision")), int(ver.get("quotaRev") or 0))
                if self._budget_failed_sig is not None and sig == self._budget_failed_sig:
                    if self._stop.wait(30.0):
                        break
                    continue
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
                        self._fail_streak = 0
                        self._budget_failed_sig = None
                        self._backoff_until = 0.0
                        print(f"[Agent Confluo] Cloud sync -> {self._cfg.endpoint_host()}: {msg}", flush=True)
                    else:
                        self._fail_streak += 1
                        if "HTTP 429" in msg or "limit exceeded" in msg.lower():
                            self._backoff_until = time.time() + 1800.0
                            print(
                                f"[Agent Confluo] Cloud sync paused 30m (KV daily quota reached): {msg}",
                                flush=True,
                            )
                        elif "exceeds budget" in msg.lower() or "exceeds worker budget" in msg.lower():
                            wait_s = min(3600.0, 900.0 * (2 ** min(self._fail_streak - 1, 2)))
                            self._budget_failed_sig = sig
                            self._backoff_until = time.time() + wait_s
                            print(
                                f"[Agent Confluo] Cloud sync paused {int(wait_s // 60)}m ({self._cfg.endpoint_host()}): {msg}",
                                flush=True,
                            )
                        else:
                            wait_s = min(1800.0, 120.0 * (2 ** min(self._fail_streak - 1, 4)))
                            self._backoff_until = time.time() + wait_s
                            print(
                                f"[Agent Confluo] Cloud sync warning ({self._cfg.endpoint_host()}, retry in {int(wait_s // 60)}m): {msg}",
                                flush=True,
                            )
                else:
                    self._pending_sig = None
                    self._pending_since = 0.0
            except Exception as exc:
                self._fail_streak += 1
                wait_s = min(1800.0, 120.0 * (2 ** min(self._fail_streak - 1, 4)))
                self._backoff_until = time.time() + wait_s
                print(f"[Agent Confluo] Cloud sync error (retry in {int(wait_s // 60)}m): {str(exc)[:160]}", flush=True)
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
