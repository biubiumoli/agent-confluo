"""Strictly read-only parser for Antigravity local logs, native DB timings & official CLI quota.

Reads ONLY:
  - ~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl
  - ~/.gemini/antigravity/conversations/*.db (isolated temp snapshot, PRAGMA query_only=ON)
  - ~/.gemini/antigravity-cli/conversations/*.db (isolated temp snapshot, PRAGMA query_only=ON)
  - ~/.gemini/antigravity/conversation_summaries.db (isolated temp snapshot, PRAGMA query_only=ON)
  - Official `agy usage --json` ONLY when explicitly requested or past cooldown
    (ZERO background timers, ZERO credential/auth/keychain file access).
"""

from __future__ import annotations

from collections import OrderedDict
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable

from ..models import CallEvent, ParsedFileResult, QuotaColumn, QuotaWindow, SessionMeta
from ..pricing import format_model_label
from .common import (
    classify_and_sanitize_error,
    clean_title,
    extract_oversized_top_level_type,
    format_reset_countdown,
    is_safe_regular_file,
    iter_jsonl_bounded,
    open_third_party_sqlite_ro,
    open_third_party_sqlite_ro_with_state,
    parse_ts,
    safe_int,
    scandir_safe_regular_files,
    sqlite_header_change_counter,
    update_quota_cache_dict,
)

_AGY_TITLES_CACHE_LOCK = threading.Lock()
_AGY_TITLES_CACHE: OrderedDict[tuple[Any, ...], dict[str, dict[str, str]]] = OrderedDict()
_AGY_TITLES_CACHE_MAX = 8

_MAX_VALID_TS = 4_102_444_800.0
# Tier 1 (hard single-chunk / severe buffered tail flush -> suppress BOTH ttft_sec & decode_sec)
_MIN_NATIVE_TTFT_STREAM_SEC = 0.15
_TAIL_FLUSH_MAX_STREAM_SEC = 1.50
_TAIL_FLUSH_MAX_RATIO = 0.06
_TAIL_FLUSH_MIN_OUT_TOKENS = 500
# Tier 2 (noisy/spiky short decode -> KEEP valid native ttft_sec, suppress ONLY decode_sec)
_MIN_NATIVE_DECODE_STREAM_SEC = 0.20
_MIN_NATIVE_DECODE_OUT_TOKENS = 20
_MAX_NATIVE_DECODE_TPS = 800.0
_MIN_NATIVE_STREAM_SEC = _MIN_NATIVE_TTFT_STREAM_SEC
# Defensive O(1)-RAM cap for per-row step_payload BLOB decoding & DB-level schema-drift guard
_MAX_STEP_PAYLOAD_BYTES = 2 * 1024 * 1024
_SCHEMA_DRIFT_MIN_SAMPLES = 3
_SCHEMA_DRIFT_MAX_MEDIAN_SEC = 1.0
# Verified Antigravity `gen_metadata` protobuf model enum fallbacks (used only when string model field is empty)
_AGY_MODEL_ENUM_MAP: dict[int, str] = {
    1438: "gemini-4-carbon-low",
    1527: "gemini-4-hydrogen-low",
    1528: "gemini-4-hydrogen-xhigh",
    1530: "gemini-4-hydrogen-tiered-high",
    1531: "gemini-4-hydrogen-tiered-xhigh",
    1532: "gemini-4-neon",
    1533: "gemini-4-neon",
    1535: "gemini-4-neon-xhigh",
    1556: "gemini-4-helium",
}


def _pb_read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    """Decode an unsigned Protobuf base-128 varint with strict bounds checking."""
    res = 0
    shift = 0
    n = len(buf)
    while pos < n and shift <= 63:
        b = buf[pos]
        pos += 1
        res |= (b & 0x7F) << shift
        if not (b & 0x80):
            return res, pos
        shift += 7
    raise ValueError("invalid or truncated protobuf varint")


def _pb_iter_fields(buf: bytes) -> list[tuple[int, int, int | bytes]]:
    """Decode top-level fields of a raw Protobuf wire message safely (stdlib-only)."""
    pos = 0
    n = len(buf)
    out: list[tuple[int, int, int | bytes]] = []
    while pos < n:
        tag, pos = _pb_read_varint(buf, pos)
        field_num = tag >> 3
        wire_type = tag & 7
        if field_num <= 0:
            raise ValueError("invalid protobuf field number")
        if wire_type == 0:
            val, pos = _pb_read_varint(buf, pos)
            out.append((field_num, 0, val))
        elif wire_type == 1:
            if pos + 8 > n:
                raise ValueError("truncated fixed64")
            out.append((field_num, 1, buf[pos : pos + 8]))
            pos += 8
        elif wire_type == 2:
            ln, pos = _pb_read_varint(buf, pos)
            if ln < 0 or pos + ln > n:
                raise ValueError("truncated length-delimited field")
            out.append((field_num, 2, buf[pos : pos + ln]))
            pos += ln
        elif wire_type == 5:
            if pos + 4 > n:
                raise ValueError("truncated fixed32")
            out.append((field_num, 5, buf[pos : pos + 4]))
            pos += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire_type}")
    return out


def _pb_to_signed64(v: int) -> int:
    return v - (1 << 64) if v >= (1 << 63) else v


def _pb_decode_duration_sec(buf: bytes) -> float | None:
    """Decode a `google.protobuf.Duration` message into non-negative seconds."""
    try:
        sec = 0
        nanos = 0
        for fn, wt, v in _pb_iter_fields(buf):
            if wt != 0 or not isinstance(v, int):
                continue
            if fn == 1:
                sec = _pb_to_signed64(v)
            elif fn == 2:
                nanos = _pb_to_signed64(v)
        val = sec + nanos / 1_000_000_000.0
        if not math.isfinite(val) or val < 0.0:
            return None
        return val
    except ValueError:
        return None


def _pb_decode_timestamp_sec(buf: bytes) -> float:
    """Decode a `google.protobuf.Timestamp` message into finite UTC epoch seconds."""
    try:
        sec = 0
        nanos = 0
        for fn, wt, v in _pb_iter_fields(buf):
            if wt != 0 or not isinstance(v, int):
                continue
            if fn == 1:
                sec = _pb_to_signed64(v)
            elif fn == 2:
                nanos = _pb_to_signed64(v)
        val = sec + nanos / 1_000_000_000.0
        if math.isfinite(val) and 0.0 < val <= _MAX_VALID_TS:
            return val
        return 0.0
    except ValueError:
        return 0.0


def _pb_find_bytes_field(buf: bytes, target_fn: int) -> bytes | None:
    """Scan a raw Protobuf wire message in O(1) extra memory and return bytes for `target_fn`."""
    pos = 0
    n = len(buf)
    while pos < n:
        tag, pos = _pb_read_varint(buf, pos)
        field_num = tag >> 3
        wire_type = tag & 7
        if field_num <= 0:
            raise ValueError("invalid protobuf field number")
        if wire_type == 0:
            _, pos = _pb_read_varint(buf, pos)
        elif wire_type == 1:
            if pos + 8 > n:
                raise ValueError("truncated fixed64")
            pos += 8
        elif wire_type == 2:
            ln, pos = _pb_read_varint(buf, pos)
            if ln < 0 or pos + ln > n:
                raise ValueError("truncated length-delimited field")
            if field_num == target_fn:
                return buf[pos : pos + ln]
            pos += ln
        elif wire_type == 5:
            if pos + 4 > n:
                raise ValueError("truncated fixed32")
            pos += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire_type}")
    return None


def _pb_decode_step_metadata(buf: bytes) -> dict[str, Any]:
    """Decode `steps.metadata` protobuf: timestamps (`t1/t6/t7/t8`), usage/response_id (`f9`), and fork origin (`f20.f4`)."""
    out: dict[str, Any] = {
        "t1": 0.0,
        "t6": 0.0,
        "t7": 0.0,
        "t8": 0.0,
        "model_enum": 0,
        "model": "",
        "uncached_in": 0,
        "output_tokens": 0,
        "cache_read": 0,
        "thinking_tokens": 0,
        "visible_tokens": 0,
        "response_id": "",
        "origin_cid": "",
    }
    if not buf or len(buf) > 65_536:
        return out
    try:
        for fn, wt, val in _pb_iter_fields(buf):
            if wt != 2 or not isinstance(val, bytes):
                continue
            if fn == 1:
                out["t1"] = _pb_decode_timestamp_sec(val)
            elif fn == 6:
                out["t6"] = _pb_decode_timestamp_sec(val)
            elif fn == 7:
                out["t7"] = _pb_decode_timestamp_sec(val)
            elif fn == 8:
                out["t8"] = _pb_decode_timestamp_sec(val)
            elif fn == 9:
                has_f9 = False
                has_f10 = False
                try:
                    for ufn, uwt, uv in _pb_iter_fields(val):
                        if uwt == 0 and isinstance(uv, int):
                            if ufn == 1 and uv > 0:
                                out["model_enum"] = uv
                            elif ufn == 2:
                                out["uncached_in"] = max(0, uv)
                            elif ufn == 3:
                                out["output_tokens"] = max(0, uv)
                            elif ufn == 5:
                                out["cache_read"] = max(0, uv)
                            elif ufn == 9:
                                out["thinking_tokens"] = max(0, uv)
                                has_f9 = True
                            elif ufn == 10:
                                out["visible_tokens"] = max(0, uv)
                                has_f10 = True
                        elif uwt == 2 and isinstance(uv, bytes):
                            if ufn in (11, 7, 12) and not out["response_id"]:
                                rid = uv.decode("utf-8", errors="ignore").strip()
                                if rid:
                                    out["response_id"] = rid
                    if out["output_tokens"] > 0 and (has_f9 or has_f10):
                        if (out["thinking_tokens"] + out["visible_tokens"]) != out["output_tokens"]:
                            out["thinking_tokens"] = 0
                except ValueError:
                    pass
            elif fn == 20:
                try:
                    for sfn, swt, sv in _pb_iter_fields(val):
                        if sfn == 4 and swt == 2 and isinstance(sv, bytes):
                            oc = sv.decode("utf-8", errors="ignore").strip()
                            if oc:
                                out["origin_cid"] = oc
                except ValueError:
                    pass
    except ValueError:
        pass
    if out["model_enum"] in _AGY_MODEL_ENUM_MAP:
        out["model"] = _AGY_MODEL_ENUM_MAP[out["model_enum"]]
    return out


def _pb_decode_step_timestamps(buf: bytes) -> tuple[float, float, float]:
    """Extract `(t1_created, t6_first_token, t7_completed)` UTC epoch seconds from `steps.metadata`."""
    sm = _pb_decode_step_metadata(buf)
    return float(sm["t1"]), float(sm["t6"]), float(sm["t7"])


def _pb_decode_thinking_end_sec(buf: bytes) -> float | None:
    """Extract `steps.step_payload` `f20 -> f11` (Duration from t1 to thinking-end milestone)."""
    if not buf or len(buf) > _MAX_STEP_PAYLOAD_BYTES:
        return None
    try:
        p20 = _pb_find_bytes_field(buf, 20)
        if not p20:
            return None
        p11 = _pb_find_bytes_field(p20, 11)
        if not p11:
            return None
        return _pb_decode_duration_sec(p11)
    except ValueError:
        return None


def _decode_gen_metadata_blob(blob: bytes) -> dict[str, Any] | None:
    """Decode one `gen_metadata.data` Protobuf BLOB (unencrypted wire serialization).

    Known Antigravity `gen_metadata` wire layout:
      - top-level field 1 (message): chat generation metadata container
        - subfield 4 (message): token usage (2=uncached_in, 3=out, 5=cache_read, 9=thinking, 10=visible)
        - subfield 11 (Duration): native TTFT (includes internal RPC retry backoff when retries > 0)
        - subfield 12 (Duration): native streaming decode duration
        - subfield 14 (varint): internal RPC retry count (0 omitted in proto3)
        - subfield 19 (string): served model identifier
        - subfield 20 (map<string,string>): metadata tags incl. `last_step_index`, `request_id`
      - top-level field 5 (string): terminal stream/transport error message (when errored)
    """
    if not blob:
        return None
    try:
        top = _pb_iter_fields(blob)
    except ValueError:
        return None

    chat_bytes: bytes | None = None
    error_msg = ""
    for fn, wt, val in top:
        if wt != 2 or not isinstance(val, bytes):
            continue
        if fn == 1 and chat_bytes is None:
            chat_bytes = val
        elif fn == 5 and not error_msg:
            error_msg = val.decode("utf-8", errors="ignore").strip()

    if chat_bytes is None and not error_msg:
        return None
    sub: list[tuple[int, int, Any]] = []
    if chat_bytes is not None:
        try:
            sub = _pb_iter_fields(chat_bytes)
        except ValueError:
            if not error_msg:
                return None
            sub = []

    rec: dict[str, Any] = {
        "uncached_in": 0,
        "cache_read": 0,
        "output_tokens": 0,
        "thinking_tokens": 0,
        "visible_tokens": 0,
        "usage_sum_ok": True,
        "ttft_sec": None,
        "stream_sec": None,
        "retry_count": 0,
        "error_msg": error_msg,
        "model": "",
        "model_enum": 0,
        "last_step_index": None,
        "request_id": "",
    }
    for sfn, swt, sv in sub:
        if swt == 0 and isinstance(sv, int):
            if sfn == 14:
                signed_v = _pb_to_signed64(sv)
                if signed_v > 0:
                    rec["retry_count"] = signed_v
            continue
        if swt != 2 or not isinstance(sv, bytes):
            continue
        if sfn == 4:
            try:
                has_f9 = False
                has_f10 = False
                for ufn, uwt, uv in _pb_iter_fields(sv):
                    if uwt != 0 or not isinstance(uv, int):
                        continue
                    if ufn == 1 and uv > 0:
                        rec["model_enum"] = uv
                    elif ufn == 2:
                        rec["uncached_in"] = max(0, uv)
                    elif ufn == 3:
                        rec["output_tokens"] = max(0, uv)
                    elif ufn == 5:
                        rec["cache_read"] = max(0, uv)
                    elif ufn == 9:
                        rec["thinking_tokens"] = max(0, uv)
                        has_f9 = True
                    elif ufn == 10:
                        rec["visible_tokens"] = max(0, uv)
                        has_f10 = True
                if rec["output_tokens"] > 0 and (has_f9 or has_f10):
                    if (rec["thinking_tokens"] + rec["visible_tokens"]) != rec["output_tokens"]:
                        rec["usage_sum_ok"] = False
                        rec["thinking_tokens"] = 0
            except ValueError:
                pass
        elif sfn == 11:
            rec["ttft_sec"] = _pb_decode_duration_sec(sv)
        elif sfn == 12:
            rec["stream_sec"] = _pb_decode_duration_sec(sv)
        elif sfn == 19:
            rec["model"] = sv.decode("utf-8", errors="ignore").strip()
        elif sfn == 20:
            try:
                k_str = ""
                v_str = ""
                for kfn, kwt, kv in _pb_iter_fields(sv):
                    if kwt == 2 and isinstance(kv, bytes):
                        if kfn == 1:
                            k_str = kv.decode("utf-8", errors="ignore")
                        elif kfn == 2:
                            v_str = kv.decode("utf-8", errors="ignore")
                if k_str == "last_step_index" and v_str.isdigit():
                    rec["last_step_index"] = int(v_str)
                elif k_str == "request_id" and v_str:
                    rec["request_id"] = v_str
            except ValueError:
                pass
    if not rec["model"] and rec["model_enum"] in _AGY_MODEL_ENUM_MAP:
        rec["model"] = _AGY_MODEL_ENUM_MAP[rec["model_enum"]]
    if (
        rec["ttft_sec"] is not None
        or rec["stream_sec"] is not None
        or rec["output_tokens"] > 0
        or rec["uncached_in"] > 0
        or rec["cache_read"] > 0
        or bool(rec["error_msg"])
        or rec["retry_count"] > 0
    ):
        return rec
    return None


_ConvMetadata = tuple[dict[int, list[dict[str, Any]]], list[dict[str, Any]], dict[int, float], dict[int, dict[str, Any]]]
_CONV_CACHE_LOCK = threading.Lock()
_CONV_DB_CACHE: OrderedDict[str, tuple[tuple[Any, ...], _ConvMetadata]] = OrderedDict()
_CONV_DB_CACHE_MAX = 16
_CONV_DECODER_VER = 1
_CONV_ROW_DECODE_CACHE: OrderedDict[tuple[int, str, int, bytes], tuple[Any, int]] = OrderedDict()
_CONV_ROW_MAX_BYTES = 48 * 1024 * 1024
_CONV_ROW_MAX_ENTRIES = 65_536
_CONV_ROW_BYTES = 0


def clear_conv_decode_cache() -> None:
    """Drop both conversation cache levels."""
    global _CONV_ROW_BYTES
    with _CONV_CACHE_LOCK:
        _CONV_DB_CACHE.clear()
        _CONV_ROW_DECODE_CACHE.clear()
        _CONV_ROW_BYTES = 0


def _decode_conv_row(kind: str, blob: bytes, decode: Callable[[bytes], Any]) -> Any:
    """Cache only flat, decoder-owned values. No blob or caller-owned dictionary is retained."""
    global _CONV_ROW_BYTES
    key = (_CONV_DECODER_VER, kind, len(blob), hashlib.blake2b(blob, digest_size=16).digest())
    with _CONV_CACHE_LOCK:
        hit = _CONV_ROW_DECODE_CACHE.get(key)
        if hit is not None:
            _CONV_ROW_DECODE_CACHE.move_to_end(key)
            value = hit[0]
            return dict(value) if isinstance(value, MappingProxyType) else value

    value = decode(blob)
    # Charge key, digest, OrderedDict node and entry tuple plus decoded scalars/strings.
    cost = 384 + sys.getsizeof(value)
    if isinstance(value, dict):
        cost += sum(map(sys.getsizeof, value.values()))
        value = MappingProxyType(value)
        cost += sys.getsizeof(value)
    elif isinstance(value, tuple):
        cost += sum(map(sys.getsizeof, value))
    if cost <= _CONV_ROW_MAX_BYTES:
        with _CONV_CACHE_LOCK:
            if key not in _CONV_ROW_DECODE_CACHE:
                _CONV_ROW_DECODE_CACHE[key] = (value, cost)
                _CONV_ROW_BYTES += cost
                while len(_CONV_ROW_DECODE_CACHE) > _CONV_ROW_MAX_ENTRIES or _CONV_ROW_BYTES > _CONV_ROW_MAX_BYTES:
                    _, (_, evicted) = _CONV_ROW_DECODE_CACHE.popitem(last=False)
                    _CONV_ROW_BYTES -= evicted
    return dict(value) if isinstance(value, MappingProxyType) else value


def _agy_db_signature(db_path: Path) -> tuple[Any, ...]:
    st = db_path.stat()
    wal = db_path.with_name(db_path.name + "-wal")
    wal_m = wal_s = 0
    wal_hdr = b""
    try:
        wst = wal.lstat()
        if stat.S_ISREG(wst.st_mode) and wst.st_size:
            with wal.open("rb") as f:
                wal_hdr = f.read(32)
            wal_m, wal_s = wst.st_mtime_ns, wst.st_size
    except FileNotFoundError:
        pass
    return (str(db_path.resolve()), st.st_ino, st.st_mtime_ns, st.st_size,
            sqlite_header_change_counter(db_path), wal_m, wal_s, wal_hdr)


def _copy_conv_metadata(data: _ConvMetadata) -> _ConvMetadata:
    # Preserve the shared records between ordered and by_step within each independent copy.
    _, ordered, timestamps, steps = data
    records = [dict(r) for r in ordered]
    by_step: dict[int, list[dict[str, Any]]] = {}
    for rec in records:
        lsi = rec.get("last_step_index")
        if isinstance(lsi, int) and lsi >= 0:
            by_step.setdefault(lsi + 1, []).append(rec)
    return by_step, records, timestamps.copy(), {idx: dict(sm) for idx, sm in steps.items()}


def _load_conv_db_metadata(
    db_path: Path,
    *,
    root: Path | None = None,
    include_step_ts: bool = False,
    extra_step_indices: set[int] | None = None,
    include_checkpoint_steps: bool = False,
) -> _ConvMetadata:
    """Read native `gen_metadata` + filtered `steps` (`t1/t6/t7/t8`, `response_id`, `origin_cid`, `p20.11`) via read-only snapshot."""
    by_step: dict[int, list[dict[str, Any]]] = {}
    ordered: list[dict[str, Any]] = []
    step_ts: dict[int, float] = {}
    step_meta_by_idx: dict[int, dict[str, Any]] = {}
    if not is_safe_regular_file(db_path, root=root):
        return by_step, ordered, step_ts, step_meta_by_idx
    try:
        db_sig = _agy_db_signature(db_path)
    except OSError:
        db_sig = None
    cache_key = (db_sig, include_step_ts, tuple(sorted(extra_step_indices or ())), include_checkpoint_steps)
    if db_sig is not None:
        with _CONV_CACHE_LOCK:
            hit = _CONV_DB_CACHE.get(db_sig[0])
            cached = hit[1] if hit is not None and hit[0] == cache_key else None
            if cached is not None:
                _CONV_DB_CACHE.move_to_end(db_sig[0])
        if cached is not None:
            return _copy_conv_metadata(cached)

    try:
        with open_third_party_sqlite_ro_with_state(
            db_path, root=root, max_bytes=256 * 1024 * 1024,
        ) as (con, degraded):
            complete = not degraded
            if con is None:
                return by_step, ordered, step_ts, step_meta_by_idx
            # Pin all step lookups to the same SQLite snapshot as the streamed GM rows.
            con.execute("BEGIN")
            try:
                rows = con.execute("SELECT idx, data FROM gen_metadata ORDER BY idx ASC")
            except sqlite3.OperationalError:
                return by_step, ordered, step_ts, step_meta_by_idx
            for idx, blob in rows:
                if not isinstance(blob, (bytes, bytearray)):
                    continue
                rec = _decode_conv_row("gm", bytes(blob), _decode_gen_metadata_blob)
                if rec is None:
                    continue
                rec["gm_idx"] = safe_int(idx)
                rec["thinking_end_sec"] = None
                ordered.append(rec)
                lsi = rec.get("last_step_index")
                if isinstance(lsi, int) and lsi >= 0:
                    # Antigravity records the step index immediately preceding the PLANNER_RESPONSE step;
                    # retain ALL generation attempts sharing the same step index without overwriting earlier retries.
                    by_step.setdefault(lsi + 1, []).append(rec)

            # Inspect `steps` columns once (<0.02ms) so older/minimal DBs without `steps` or `step_payload` work cleanly
            step_cols: set[str] = set()
            try:
                step_cols = {str(r[1]) for r in con.execute("PRAGMA table_info(steps)").fetchall()}
            except sqlite3.OperationalError:
                complete = False
                step_cols = set()

            has_meta = "metadata" in step_cols
            has_payload = "step_payload" in step_cols
            has_step_type = "step_type" in step_cols
            t6_drifts: list[float] = []
            t7_drifts: list[float] = []

            target_idx_set = set(by_step.keys())
            if extra_step_indices:
                target_idx_set.update(int(x) for x in extra_step_indices if isinstance(x, int) and x >= 0)
            if target_idx_set and (has_meta or has_payload):
                target_idxs = sorted(target_idx_set)
                sel_cols = "idx, metadata, step_payload" if (has_meta and has_payload) else (
                    "idx, metadata, NULL" if has_meta else "idx, NULL, step_payload"
                )
                for off in range(0, len(target_idxs), 500):
                    chunk = target_idxs[off : off + 500]
                    ph = ",".join("?" for _ in chunk)
                    try:
                        cur = con.execute(f"SELECT {sel_cols} FROM steps WHERE idx IN ({ph})", chunk)
                        for sidx, smeta, spl in cur:
                            sidx_int = safe_int(sidx)
                            recs = by_step.get(sidx_int) or []
                            if isinstance(smeta, (bytes, bytearray)) and smeta:
                                sm = _decode_conv_row("smeta", bytes(smeta), _pb_decode_step_metadata)
                                step_meta_by_idx[sidx_int] = sm
                                t1 = float(sm["t1"])
                                t6 = float(sm["t6"])
                                t7 = float(sm["t7"])
                                if include_step_ts and t1 > 0.0:
                                    step_ts[sidx_int] = t1
                                if recs:
                                    # Propagate fork origin_cid to ALL attempts at this step so retries retain fork rank
                                    if sm["origin_cid"]:
                                        for r_i in recs:
                                            r_i["origin_cid"] = sm["origin_cid"]
                                    # Associate step-level response_id with the committed/final attempt (and any earlier
                                    # attempt lacking its own distinct request_id only if single-attempt)
                                    if sm["response_id"]:
                                        recs[-1]["response_id"] = sm["response_id"]
                                    final_rec = recs[-1]
                                    ttft_v = final_rec.get("ttft_sec")
                                    stm_v = final_rec.get("stream_sec")
                                    if ttft_v is not None and stm_v is not None:
                                        if t1 > 0.0 and t6 > 0.0:
                                            t6_drifts.append(abs((t6 - t1) - float(ttft_v)))
                                        if t1 > 0.0 and t7 > 0.0:
                                            t7_drifts.append(abs((t7 - t1) - (float(ttft_v) + float(stm_v))))
                            if recs and isinstance(spl, (bytes, bytearray)) and spl:
                                te_s = _decode_conv_row("spayload", bytes(spl), _pb_decode_thinking_end_sec)
                                if te_s is not None:
                                    if len(recs) == 1:
                                        recs[0]["thinking_end_sec"] = te_s
                                    else:
                                        matched_te = False
                                        for r_i in reversed(recs):
                                            tv_i = r_i.get("ttft_sec")
                                            sv_i = r_i.get("stream_sec")
                                            if tv_i is not None and sv_i is not None and (float(tv_i) - 0.05) <= te_s <= (float(tv_i) + float(sv_i) + 0.05):
                                                r_i["thinking_end_sec"] = te_s
                                                matched_te = True
                                                break
                                        if not matched_te:
                                            recs[-1]["thinking_end_sec"] = te_s
                    except sqlite3.OperationalError:
                        complete = False
                        break

            # Capture ALL CHECKPOINT steps (step_type = 23) from `steps.metadata` (including 0-token compaction markers!)
            if include_checkpoint_steps and has_meta and has_step_type:
                try:
                    for sidx, smeta in con.execute("SELECT idx, metadata FROM steps WHERE step_type = 23 ORDER BY idx ASC"):
                        sidx_int = safe_int(sidx)
                        if sidx_int in step_meta_by_idx:
                            step_meta_by_idx[sidx_int]["is_checkpoint_step"] = True
                            continue
                        sm = _decode_conv_row("smeta", bytes(smeta), _pb_decode_step_metadata) if (isinstance(smeta, (bytes, bytearray)) and smeta) else {
                            "t1": 0.0, "t6": 0.0, "t7": 0.0, "t8": 0.0, "model_enum": 0, "model": "",
                            "uncached_in": 0, "output_tokens": 0, "cache_read": 0, "thinking_tokens": 0,
                            "visible_tokens": 0, "response_id": "", "origin_cid": "",
                        }
                        sm["is_checkpoint_step"] = True
                        step_meta_by_idx[sidx_int] = sm
                        if include_step_ts and float(sm["t1"]) > 0.0:
                            step_ts[sidx_int] = float(sm["t1"])
                except sqlite3.OperationalError:
                    complete = False
                    pass

            # Standalone DB fallback timestamps for preceding step indices `lsi` (metadata ONLY, zero step_payload I/O)
            if include_step_ts and has_meta and ordered:
                missing_lsi = sorted({
                    int(r["last_step_index"])
                    for r in ordered
                    if isinstance(r.get("last_step_index"), int)
                    and int(r["last_step_index"]) >= 0
                    and (int(r["last_step_index"]) + 1) not in step_ts
                    and int(r["last_step_index"]) not in step_ts
                })
                for off in range(0, len(missing_lsi), 500):
                    chunk = missing_lsi[off : off + 500]
                    ph = ",".join("?" for _ in chunk)
                    try:
                        for sidx, smeta in con.execute(f"SELECT idx, metadata FROM steps WHERE idx IN ({ph})", chunk):
                            if isinstance(smeta, (bytes, bytearray)) and smeta:
                                t1, _, _ = _decode_conv_row("sts", bytes(smeta), _pb_decode_step_timestamps)
                                if t1 > 0.0:
                                    step_ts[safe_int(sidx)] = t1
                    except sqlite3.OperationalError:
                        complete = False
                        break

            # DB-level schema-drift guard: suppress native timings ONLY when median drift across >=3 matched
            # steps exceeds 1.0s (catches protobuf tag shifts with 0% false positives on scheduler/GC jitter).
            schema_drift = False
            if len(t6_drifts) >= _SCHEMA_DRIFT_MIN_SAMPLES:
                if statistics.median(t6_drifts) > _SCHEMA_DRIFT_MAX_MEDIAN_SEC:
                    schema_drift = True
            if not schema_drift and len(t7_drifts) >= _SCHEMA_DRIFT_MIN_SAMPLES:
                if statistics.median(t7_drifts) > _SCHEMA_DRIFT_MAX_MEDIAN_SEC:
                    schema_drift = True
            if schema_drift:
                for rec in ordered:
                    rec["ttft_sec"] = None
                    rec["stream_sec"] = None
                    rec["thinking_end_sec"] = None
    except Exception:
        return {}, [], {}, {}
    result = by_step, ordered, step_ts, step_meta_by_idx
    if complete and db_sig is not None:
        try:
            if _agy_db_signature(db_path) == db_sig:
                with _CONV_CACHE_LOCK:
                    _CONV_DB_CACHE[db_sig[0]] = (cache_key, result)
                    _CONV_DB_CACHE.move_to_end(db_sig[0])
                    while len(_CONV_DB_CACHE) > _CONV_DB_CACHE_MAX:
                        _CONV_DB_CACHE.popitem(last=False)
                return _copy_conv_metadata(result)
        except OSError:
            pass
    return result


def _conv_db_for_transcript(file_path: Path) -> tuple[Path | None, Path | None]:
    """Return `(conv_db_path, conv_dir)` for a `brain/<cid>/.system_generated/logs/transcript.jsonl`."""
    try:
        cid = file_path.parents[2].name
        agy_root = file_path.parents[4]
    except IndexError:
        return None, None
    conv_dir = agy_root / "conversations"
    cand = conv_dir / f"{cid}.db"
    if is_safe_regular_file(cand, root=conv_dir):
        return cand, conv_dir
    return None, None


def agy_file_stat_sig(file_path: Path) -> tuple[int, int] | None:
    """Return combined `(mtime_ns, size_bytes)` incorporating sibling conversation `.db` & `-wal`.

    Uses direct `os.lstat()` with strict symlink & path-component guards (zero `Path.resolve()` calls).
    """
    try:
        st = os.lstat(file_path)
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode):
        return None
    mtime_ns = st.st_mtime_ns
    size_bytes = st.st_size
    extras: list[Path] = []
    if file_path.suffix == ".db":
        extras.append(file_path.with_name(f"{file_path.name}-wal"))
    else:
        try:
            cid = file_path.parents[2].name
            agy_root = file_path.parents[4]
        except IndexError:
            cid = ""
            agy_root = None
        if cid and cid not in (".", "..") and "/" not in cid and "\\" not in cid and agy_root is not None:
            conv_dir = agy_root / "conversations"
            try:
                dst = os.lstat(conv_dir)
                if stat.S_ISDIR(dst.st_mode):
                    cand = conv_dir / f"{cid}.db"
                    extras.append(cand)
                    extras.append(conv_dir / f"{cid}.db-wal")
            except OSError:
                pass
    for xp in extras:
        try:
            xst = os.lstat(xp)
            if not stat.S_ISREG(xst.st_mode):
                continue
            if xp.name.endswith("-wal") and not xst.st_size:
                continue
            if xst.st_mtime_ns > mtime_ns:
                mtime_ns = xst.st_mtime_ns
            size_bytes += xst.st_size
        except OSError:
            continue
    return mtime_ns, size_bytes


def default_agy_root() -> Path:
    env_dir = os.environ.get("ANTIGRAVITY_HOME")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".gemini" / "antigravity"


def default_agy_cli_root() -> Path:
    env_dir = os.environ.get("GEMINI_CLI_HOME")
    if env_dir:
        return Path(env_dir).expanduser() / "antigravity-cli"
    return Path.home() / ".gemini" / "antigravity-cli"


def discover_agy_files(root: Path | None = None) -> list[Path]:
    agy_root = root or default_agy_root()
    base = agy_root / "brain"
    files: list[Path] = []
    seen_cids: set[str] = set()
    try:
        st_base = os.lstat(base)
        if stat.S_ISDIR(st_base.st_mode):
            with os.scandir(base) as it:
                for entry in it:
                    try:
                        if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                            continue
                        sys_dir = os.path.join(entry.path, ".system_generated")
                        if not stat.S_ISDIR(os.lstat(sys_dir).st_mode):
                            continue
                        logs_dir = os.path.join(sys_dir, "logs")
                        if not stat.S_ISDIR(os.lstat(logs_dir).st_mode):
                            continue
                        cand_str = os.path.join(logs_dir, "transcript.jsonl")
                        if stat.S_ISREG(os.lstat(cand_str).st_mode):
                            files.append(Path(cand_str))
                            seen_cids.add(entry.name)
                    except OSError:
                        continue
    except OSError:
        pass

    # Standalone conversation DBs without a brain/transcript.jsonl (Antigravity CLI, DB-only, and T3 ACP sessions)
    conv_dirs: list[Path] = [agy_root / "conversations"]
    if root is None:
        conv_dirs.append(default_agy_cli_root() / "conversations")
        from .t3_code import default_t3_antigravity_conv_dirs

        conv_dirs.extend(default_t3_antigravity_conv_dirs())
    for cdir in conv_dirs:
        for dbp, _st in scandir_safe_regular_files(cdir, (".db",), recursive=False):
            if dbp.stem in seen_cids:
                continue
            files.append(dbp)
            seen_cids.add(dbp.stem)
    return sorted(files)


def load_agy_titles(root: Path | None = None) -> dict[str, dict[str, str]]:
    """Read conversation titles & parent links from conversation_summaries.db (stat/WAL-cached, zero side effects)."""
    agy_root = root or default_agy_root()
    db_path = agy_root / "conversation_summaries.db"
    if not is_safe_regular_file(db_path, root=agy_root):
        return {}
    try:
        db_sig = _agy_db_signature(db_path)
    except OSError:
        return {}
    shm_present = 0
    if db_sig[6]:
        try:
            shm_present = int(db_path.with_name(db_path.name + "-shm").stat().st_size > 0)
        except OSError:
            pass
    cache_sig = (*db_sig, shm_present)
    with _AGY_TITLES_CACHE_LOCK:
        hit = _AGY_TITLES_CACHE.get(cache_sig)
        if hit is not None:
            _AGY_TITLES_CACHE.move_to_end(cache_sig)
            return {k: dict(v) for k, v in hit.items()}

    out: dict[str, dict[str, str]] = {}
    opened_ok = False
    try:
        with open_third_party_sqlite_ro(db_path, root=agy_root) as con:
            if con is None:
                return out
            opened_ok = True
            rows = con.execute(
                "SELECT conversation_id, title, preview, parent_conversation_id, workspace_uris, agent_name "
                "FROM conversation_summaries"
            ).fetchall()
            for cid, title, preview, parent_id, ws, agent_name in rows:
                if not cid:
                    continue
                out[str(cid)] = {
                    "title": str(title or "").strip(),
                    "preview": str(preview or "").strip(),
                    "parent_id": str(parent_id or "").strip(),
                    "workspace": str(ws or "").strip(),
                    "agent_name": str(agent_name or "").strip(),
                }
            # Merge conversation_parents table if present
            try:
                for cid, pid in con.execute("SELECT conversation_id, parent_id FROM conversation_parents"):
                    if cid and pid:
                        entry = out.setdefault(
                            str(cid),
                            {"title": "", "preview": "", "parent_id": "", "workspace": "", "agent_name": ""},
                        )
                        if not entry["parent_id"]:
                            entry["parent_id"] = str(pid).strip()
            except sqlite3.OperationalError:
                pass
    except Exception:
        return out
    if opened_ok:
        with _AGY_TITLES_CACHE_LOCK:
            _AGY_TITLES_CACHE[cache_sig] = {k: dict(v) for k, v in out.items()}
            _AGY_TITLES_CACHE.move_to_end(cache_sig)
            while len(_AGY_TITLES_CACHE) > _AGY_TITLES_CACHE_MAX:
                _AGY_TITLES_CACHE.popitem(last=False)
    return out


def _apply_native_gen_metadata(ev: CallEvent, gm: dict[str, Any]) -> None:
    """Enrich a CallEvent in-place with native millisecond timing, retries & thinking milestones."""
    retry_cnt = safe_int(gm.get("retry_count"))
    if retry_cnt > 0:
        ev.retry_count = max(ev.retry_count, retry_cnt)
        ev.is_retry = True
    gm_err_msg = str(gm.get("error_msg") or "").strip()
    if gm_err_msg:
        ev.is_error = True
        ek, es = classify_and_sanitize_error(
            gm_err_msg,
            is_error=True,
            is_retry=ev.is_retry,
            platform="Antigravity",
        )
        if ek:
            ev.error_kind = ek
            ev.error_summary = es
    elif retry_cnt > 0 and not ev.error_kind:
        ev.error_kind = "retry_recovered"

    thinking = safe_int(gm.get("thinking_tokens"))
    if thinking > 0 and ev.output_tokens > 0 and gm.get("usage_sum_ok", True):
        ev.reasoning_tokens = min(ev.output_tokens, thinking)

    ttft_s = gm.get("ttft_sec")
    stream_s = gm.get("stream_sec")
    if ttft_s is None or stream_s is None:
        return
    ttft_f = float(ttft_s)
    stream_f = float(stream_s)
    total_s = ttft_f + stream_f
    max_total_s = 1200.0 if ev.retry_count > 0 else 600.0
    if not (0.05 <= total_s <= max_total_s):
        return
    ev.duration_sec = round(total_s, 3)
    ev.has_native_timing = True

    # Tier 1: Hard single-chunk / severe buffered tail flush -> BOTH ttft_sec & decode_sec are
    # distorted by server-side buffering (keep exact E2E duration, suppress TTFT & decode OTPS).
    is_tail_flush = (
        stream_f < _TAIL_FLUSH_MAX_STREAM_SEC
        and total_s > 0.0
        and (stream_f / total_s) < _TAIL_FLUSH_MAX_RATIO
        and ev.output_tokens >= _TAIL_FLUSH_MIN_OUT_TOKENS
    )
    if stream_f < _MIN_NATIVE_TTFT_STREAM_SEC or ttft_f < 0.01 or is_tail_flush:
        ev.ttft_sec = None
        ev.decode_sec = 0.0
        ev.thinking_sec = None
        return

    # Valid native TTFT preserved even when decode_sec fails Tier 2 noise/spike guard
    ev.ttft_sec = round(ttft_f, 3)

    # Native thinking-end milestone (step_payload p20.11 = elapsed from t1 to thinking end)
    think_end = gm.get("thinking_end_sec")
    if think_end is not None:
        te_f = float(think_end)
        if (ttft_f - 0.05) <= te_f <= (total_s + 0.05):
            ev.thinking_sec = round(max(0.0, min(stream_f, te_f - ttft_f)), 3)

    # Tier 2: Noisy/spiky short decode -> KEEP native TTFT, suppress pure decode OTPS (`decode_sec = 0.0`)
    if (
        stream_f >= _MIN_NATIVE_DECODE_STREAM_SEC
        and ev.output_tokens >= _MIN_NATIVE_DECODE_OUT_TOKENS
        and (ev.output_tokens / stream_f) <= _MAX_NATIVE_DECODE_TPS
    ):
        ev.decode_sec = round(stream_f, 3)
    else:
        ev.decode_sec = 0.0


def _parse_agy_standalone_db(
    file_path: Path,
    titles_map: dict[str, dict[str, str]] | None = None,
    t3_sessions: dict[str, str] | None = None,
) -> ParsedFileResult:
    """Parse a standalone Antigravity conversation `.db` (e.g. Antigravity CLI) with zero side effects."""
    sig = agy_file_stat_sig(file_path)
    if sig is None:
        return ParsedFileResult(platform="Antigravity", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)
    eff_mtime_ns, eff_size = sig
    fallback_ts = eff_mtime_ns / 1_000_000_000.0
    session_id = file_path.stem
    t3_map = t3_sessions or {}
    is_t3_acp = "antigravity-acp" in file_path.parts
    client = "t3" if (is_t3_acp or session_id.lower() in t3_map) else "native"
    meta_info = (titles_map or {}).get(session_id, {})

    _, ordered, step_ts, step_meta_by_idx = _load_conv_db_metadata(
        file_path, root=file_path.parent, include_step_ts=True, include_checkpoint_steps=True
    )
    cp_step_idxs = sorted(sidx for sidx, sm in step_meta_by_idx.items() if sm.get("is_checkpoint_step"))
    checkpoint_count = len(cp_step_idxs)
    error_count = 0
    pending_error = False
    pending_error_msg = ""
    prev_step_idx = -1

    calls: list[CallEvent] = []
    seen_rids: set[str] = set()
    prev_end_ts = 0.0
    last_model_raw = "gemini-4-neon"
    for turn_idx, gm in enumerate(ordered, start=1):
        uncached_in = safe_int(gm.get("uncached_in"))
        cache_read = safe_int(gm.get("cache_read"))
        out_tok = safe_int(gm.get("output_tokens"))
        gm_err_msg = str(gm.get("error_msg") or "").strip()
        gm_retries = safe_int(gm.get("retry_count"))
        if uncached_in == 0 and cache_read == 0 and out_tok == 0:
            if gm_err_msg or gm_retries > 0:
                error_count += 1
                pending_error = True
                if gm_err_msg:
                    pending_error_msg = gm_err_msg
            continue
        if gm_err_msg:
            error_count += 1
        lsi = gm.get("last_step_index")
        step_key = (lsi + 1) if isinstance(lsi, int) else gm.get("gm_idx", turn_idx)
        ev_ts = 0.0
        if isinstance(lsi, int):
            ev_ts = step_ts.get(lsi + 1) or step_ts.get(lsi) or 0.0
        if ev_ts <= 0.0:
            ev_ts = fallback_ts

        # Mark post-checkpoint call with `is_compaction=True` matching transcript.jsonl semantics
        is_compaction = False
        if isinstance(lsi, int) and cp_step_idxs:
            cur_si = lsi + 1
            if any(prev_step_idx < cp_si < cur_si for cp_si in cp_step_idxs):
                is_compaction = True
            prev_step_idx = max(prev_step_idx, cur_si)

        model_raw = str(gm.get("model") or last_model_raw)
        if gm.get("model"):
            last_model_raw = model_raw
        model_disp, model_sub = format_model_label(model_raw, platform="Antigravity")
        gap_sec = 0.0
        if prev_end_ts > 0.0 and ev_ts > prev_end_ts:
            gap_sec = min(604800.0, ev_ts - prev_end_ts)

        rid = str(gm.get("response_id") or "")
        req_id = str(gm.get("request_id") or "")
        if rid:
            seen_rids.add(rid)
        dkey = f"ag:{rid}" if rid else (f"ag_req:{req_id}" if req_id else "")
        orig_cid = str(gm.get("origin_cid") or "")
        drank = 1 if (orig_cid and orig_cid != session_id) else 0

        eff_err_kind, eff_err_sum = ("", "")
        if pending_error:
            eff_err_kind, eff_err_sum = classify_and_sanitize_error(
                pending_error_msg,
                is_error=False,
                is_retry=True,
                platform="Antigravity",
            )
        ev = CallEvent(
            platform="Antigravity",
            session_id=session_id,
            call_id=f"{session_id}:db:{step_key}:{turn_idx}",
            ts=ev_ts,
            model_raw=model_raw,
            model_display=model_disp,
            model_sub=model_sub,
            client=client,
            uncached_input=uncached_in,
            cache_read_tokens=cache_read,
            cache_write_tokens=0,
            output_tokens=out_tok,
            reasoning_tokens=min(out_tok, safe_int(gm.get("thinking_tokens"))),
            duration_sec=None,
            ttft_sec=None,
            tool_sec=0.0,
            gap_sec=round(gap_sec, 1),
            cmd="step",
            is_error=False,
            is_retry=pending_error,
            is_compaction=is_compaction,
            has_native_timing=False,
            turn_index=turn_idx,
            error_kind=eff_err_kind,
            error_summary=eff_err_sum,
            dedup_key=dkey,
            dedup_rank=drank,
        )
        pending_error = False
        pending_error_msg = ""
        _apply_native_gen_metadata(ev, gm)
        calls.append(ev)
        prev_end_ts = ev_ts + (ev.duration_sec or 0.0)

    # Also include CHECKPOINT (context compaction summary) calls from steps.metadata
    cp_added = False
    for sidx, sm in sorted(step_meta_by_idx.items()):
        if not sm.get("is_checkpoint_step"):
            continue
        rid = str(sm.get("response_id") or "")
        if rid and rid in seen_rids:
            continue
        if rid:
            seen_rids.add(rid)
        unc_in = safe_int(sm.get("uncached_in"))
        cr_tok = safe_int(sm.get("cache_read"))
        out_tok = safe_int(sm.get("output_tokens"))
        if unc_in == 0 and cr_tok == 0 and out_tok == 0:
            continue
        t1 = float(sm.get("t1") or 0.0)
        t8 = float(sm.get("t8") or 0.0)
        ev_ts = t1 if t1 > 0.0 else fallback_ts
        dur_s = round(t8 - t1, 3) if (t1 > 0.0 and t8 > t1 and 0.05 <= (t8 - t1) <= 600.0) else None
        m_raw = str(sm.get("model") or last_model_raw)
        mdisp, msub = format_model_label(m_raw, platform="Antigravity")
        orig_cid = str(sm.get("origin_cid") or "")
        drank = 1 if (orig_cid and orig_cid != session_id) else 0
        calls.append(
            CallEvent(
                platform="Antigravity",
                session_id=session_id,
                call_id=f"{session_id}:db:cp:{sidx}",
                ts=ev_ts,
                model_raw=m_raw,
                model_display=mdisp,
                model_sub=msub,
                client=client,
                uncached_input=unc_in,
                cache_read_tokens=cr_tok,
                cache_write_tokens=0,
                output_tokens=out_tok,
                reasoning_tokens=min(out_tok, safe_int(sm.get("thinking_tokens"))),
                duration_sec=dur_s,
                ttft_sec=None,
                tool_sec=0.0,
                gap_sec=0.0,
                cmd="checkpoint",
                is_error=False,
                is_retry=False,
                is_compaction=False,
                has_native_timing=dur_s is not None,
                turn_index=len(calls) + 1,
                dedup_key=f"ag:{rid}" if rid else "",
                dedup_rank=drank,
            )
        )
        cp_added = True
    if cp_added:
        calls.sort(key=lambda e: (e.ts, e.turn_index))
        saw_cp_prev = False
        for ti, e in enumerate(calls, start=1):
            e.turn_index = ti
            if e.cmd == "checkpoint":
                saw_cp_prev = True
            elif saw_cp_prev:
                e.is_compaction = True
                saw_cp_prev = False

    is_cli = "antigravity-cli" in file_path.parts
    originator = "Antigravity ACP (T3)" if is_t3_acp else ("Antigravity CLI" if is_cli else "Antigravity")
    raw_title = meta_info.get("title") or t3_map.get(session_id.lower()) or meta_info.get("preview") or ""
    final_title = clean_title(
        raw_title,
        fallback=f"{'AGY T3' if is_t3_acp else ('AGY CLI' if is_cli else 'AGY')} 会话 {session_id[:8]}",
    )
    updated_ts = calls[-1].ts if calls else fallback_ts
    parent_id = meta_info.get("parent_id", "")
    role_label = (meta_info.get("agent_name") or "子代理") if parent_id else ""
    extra_tag = role_label or ("CLI" if is_cli else "")
    session = SessionMeta(
        platform="Antigravity",
        session_id=session_id,
        title=final_title,
        client=client,
        source_path=str(file_path),
        cwd=meta_info.get("workspace", ""),
        originator=originator,
        updated_ts=updated_ts,
        extra_tag=extra_tag,
        parent_session_id=parent_id,
        role_label=role_label,
    )
    return ParsedFileResult(
        platform="Antigravity",
        file_path=str(file_path),
        mtime_ns=eff_mtime_ns,
        size_bytes=eff_size,
        session=session,
        calls=calls,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )


def parse_agy_file(
    file_path: Path,
    titles_map: dict[str, dict[str, str]] | None = None,
    t3_sessions: dict[str, str] | None = None,
) -> ParsedFileResult:
    """Parse one Antigravity transcript.jsonl (enriched with native conversations/*.db) or standalone .db.

    Token accounting invariant for Antigravity:
      - `input_tokens` is UNCACHED input ONLY.
      - `cache_read_tokens` is cached input.
      - `total_input = input_tokens + cache_read_tokens`.
      - `output_tokens` is output (incl. thinking).
    """
    if file_path.suffix == ".db":
        return _parse_agy_standalone_db(file_path, titles_map=titles_map, t3_sessions=t3_sessions)

    sig = agy_file_stat_sig(file_path)
    if sig is None:
        return ParsedFileResult(platform="Antigravity", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)
    eff_mtime_ns, eff_size = sig
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(platform="Antigravity", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)
    # brain/<conversation_id>/.system_generated/logs/transcript.jsonl
    try:
        session_id = file_path.parents[2].name
    except IndexError:
        session_id = file_path.stem

    t3_map = t3_sessions or {}
    client = "t3" if session_id.lower() in t3_map else "native"

    meta_info = (titles_map or {}).get(session_id, {})
    title = meta_info.get("title") or t3_map.get(session_id.lower()) or ""
    first_user_text = ""

    _completed_re = re.compile(r"Completed At:\s*([0-9T:\-\.\+Z]+)")
    _AGY_TOP_TYPES = frozenset((b"GENERIC", b"USER_INPUT", b"ERROR_MESSAGE", b"CHECKPOINT", b"PLANNER_RESPONSE"))
    _b_top_type_re = re.compile(rb'(?:(?<=^)|(?<=[{,\s]))"type"\s*:\s*"(GENERIC|USER_INPUT|ERROR_MESSAGE|CHECKPOINT|PLANNER_RESPONSE)"')
    _b_ts_re = re.compile(rb'"created_at"\s*:\s*"([^"]+)"')
    _b_completed_re = re.compile(rb"Completed At:\s*([0-9T:\-\.\+Z]+)")
    _b_err_re = re.compile(rb'"(?:message|error|text)"\s*:\s*"((?:[^"\\]|\\.){1,512})"')
    _b_step_idx_re = re.compile(rb'"step_index"\s*:\s*(\d+)')
    _b_in_tok_re = re.compile(rb'"input_tokens"\s*:\s*(\d+)')
    _b_cr_tok_re = re.compile(rb'"cache_read_tokens"\s*:\s*(\d+)')
    _b_cw_tok_re = re.compile(rb'"cache_write_tokens"\s*:\s*(\d+)')
    _b_out_tok_re = re.compile(rb'"output_tokens"\s*:\s*(\d+)')
    _b_thk_tok_re = re.compile(rb'"thinking_tokens"\s*:\s*(\d+)')
    _b_dur_re = re.compile(rb'"duration_seconds"\s*:\s*([0-9]+(?:\.[0-9]+)?)')
    _b_model_re = re.compile(rb'"model"\s*:\s*"([^"]+)"')
    _b_tool_name_re = re.compile(rb'"tool_calls"\s*:\s*\[\s*\{[^\}]{0,256}"name"\s*:\s*"([^"]+)"')
    _b_err_flag_re = re.compile(rb'"error"\s*:\s*(?:true|"[^"]+"|\{)')
    _LARGE_LINE = 262_144
    _AGY_KEEP_BYTES = 4096

    def _search_ht(pat: re.Pattern[bytes], head_b: bytes, tail_b: bytes) -> re.Match[bytes] | None:
        return pat.search(head_b) or pat.search(tail_b)

    def _int_ht(pat: re.Pattern[bytes], head_b: bytes, tail_b: bytes, default: int = 0) -> int:
        m = pat.search(tail_b) or pat.search(head_b)
        return safe_int(m.group(1).decode("ascii", "ignore"), default=default) if m else default

    calls: list[CallEvent] = []
    call_step_indices: list[int | None] = []
    checkpoint_call_indices: set[int] = set()
    transcript_seen_cp_steps: set[int] = set()
    last_model_raw = "gemini-4-neon-xhigh"
    error_count = 0
    checkpoint_count = 0
    prev_planner_end_ts = 0.0
    pending_error = False
    pending_error_msg = ""
    pending_compaction = False
    turn_idx = 0
    # O(1) streaming state for up to 11 consecutive GENERIC steps following a PLANNER_RESPONSE
    pending_gen: dict[str, Any] | None = None

    def _finalize_pending_gen() -> None:
        nonlocal pending_gen, prev_planner_end_ts
        if pending_gen is None:
            return
        c: CallEvent = pending_gen["call"]
        if pending_gen["gen_start_ts"] > 0 and pending_gen["max_comp_ts"] > pending_gen["gen_start_ts"]:
            c.tool_sec = min(120.0, round(pending_gen["max_comp_ts"] - pending_gen["gen_start_ts"], 2))
        if pending_gen["ts"] > 0:
            prev_planner_end_ts = pending_gen["ts"] + (c.duration_sec if c.duration_sec is not None else 0.0)
        pending_gen = None

    try:
        for raw_line, tail_bytes, is_oversized in iter_jsonl_bounded(
            file_path,
            max_line_bytes=_LARGE_LINE,
            head_keep=_AGY_KEEP_BYTES,
            tail_keep=_AGY_KEEP_BYTES,
        ):
            if not raw_line.strip():
                continue

            # Fast-path for oversized (>256 KB) lines — extracts PLANNER_RESPONSE & CHECKPOINT tokens without buffering MBs!
            if is_oversized:
                head = raw_line
                stype_b = extract_oversized_top_level_type(head, tail_bytes, allowed=_AGY_TOP_TYPES)
                if not stype_b:
                    tm = _search_ht(_b_top_type_re, head, tail_bytes)
                    stype_b = tm.group(1) if tm else b""
                if stype_b == b"GENERIC":
                    if pending_gen is not None and pending_gen["gen_count"] < 11:
                        pending_gen["gen_count"] += 1
                        if pending_gen["gen_count"] == 1:
                            tsm = _search_ht(_b_ts_re, head, tail_bytes)
                            nts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                            if nts > pending_gen["ts"]:
                                delta = nts - pending_gen["ts"]
                                pending_gen["gen_start_ts"] = nts
                                pending_gen["max_comp_ts"] = nts
                                if 1.0 <= delta <= 180.0:
                                    out_t = pending_gen["out_tok"]
                                    if not (delta < 2.0 and out_t > 600) and (out_t / delta) <= 800.0:
                                        pending_gen["call"].duration_sec = delta
                        for m_ts in _b_completed_re.findall(head) + _b_completed_re.findall(tail_bytes):
                            cts = parse_ts(m_ts.decode("utf-8", "ignore"))
                            if cts > pending_gen["max_comp_ts"]:
                                pending_gen["max_comp_ts"] = cts
                    continue
                _finalize_pending_gen()
                if stype_b == b"ERROR_MESSAGE":
                    error_count += 1
                    pending_error = True
                    em_m = _search_ht(_b_err_re, head, tail_bytes)
                    if em_m:
                        try:
                            em_txt = str(json.loads(b'"' + em_m.group(1) + b'"')).strip()
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            em_txt = em_m.group(1).decode("utf-8", "ignore").strip()
                        if em_txt:
                            pending_error_msg = em_txt
                elif stype_b == b"CHECKPOINT":
                    checkpoint_count += 1
                    pending_compaction = True
                    cp_si_int = _int_ht(_b_step_idx_re, head, tail_bytes, default=-1)
                    if cp_si_int >= 0:
                        transcript_seen_cp_steps.add(cp_si_int)
                    cp_in = max(0, _int_ht(_b_in_tok_re, head, tail_bytes))
                    cp_cr = max(0, _int_ht(_b_cr_tok_re, head, tail_bytes))
                    cp_cw = max(0, _int_ht(_b_cw_tok_re, head, tail_bytes))
                    cp_out = max(0, _int_ht(_b_out_tok_re, head, tail_bytes))
                    if cp_in or cp_cr or cp_cw or cp_out:
                        turn_idx += 1
                        tsm = _search_ht(_b_ts_re, head, tail_bytes)
                        cp_ts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                        mm = _search_ht(_b_model_re, head, tail_bytes)
                        cp_model = mm.group(1).decode("utf-8", "ignore") if mm else last_model_raw
                        cp_disp, cp_sub = format_model_label(cp_model, platform="Antigravity")
                        cp_gap = 0.0
                        if turn_idx > 1 and prev_planner_end_ts > 0 and cp_ts > prev_planner_end_ts:
                            cp_gap = min(604800.0, cp_ts - prev_planner_end_ts)
                        cp_step_key = cp_si_int if cp_si_int >= 0 else turn_idx
                        cp_ev = CallEvent(
                            platform="Antigravity",
                            session_id=session_id,
                            call_id=f"{session_id}:cp:{cp_step_key}:{turn_idx}",
                            ts=cp_ts if cp_ts > 0 else st.st_mtime,
                            model_raw=cp_model,
                            model_display=cp_disp,
                            model_sub=cp_sub,
                            client=client,
                            uncached_input=cp_in,
                            cache_read_tokens=cp_cr,
                            cache_write_tokens=cp_cw,
                            output_tokens=cp_out,
                            reasoning_tokens=min(cp_out, max(0, _int_ht(_b_thk_tok_re, head, tail_bytes))),
                            duration_sec=None,
                            ttft_sec=None,
                            tool_sec=0.0,
                            gap_sec=round(cp_gap, 1),
                            cmd="checkpoint",
                            is_error=False,
                            is_retry=False,
                            is_compaction=False,
                            has_native_timing=False,
                            turn_index=turn_idx,
                        )
                        checkpoint_call_indices.add(len(calls))
                        calls.append(cp_ev)
                        call_step_indices.append(cp_si_int if cp_si_int >= 0 else None)
                        if cp_ts > 0:
                            prev_planner_end_ts = max(prev_planner_end_ts, cp_ts)
                elif stype_b == b"PLANNER_RESPONSE":
                    ov_in = max(0, _int_ht(_b_in_tok_re, head, tail_bytes))
                    ov_cr = max(0, _int_ht(_b_cr_tok_re, head, tail_bytes))
                    ov_cw = max(0, _int_ht(_b_cw_tok_re, head, tail_bytes))
                    ov_out = max(0, _int_ht(_b_out_tok_re, head, tail_bytes))
                    ov_is_err = bool(_search_ht(_b_err_flag_re, head, tail_bytes))
                    if ov_in == 0 and ov_cr == 0 and ov_cw == 0 and ov_out == 0:
                        if ov_is_err:
                            pending_error = True
                            error_count += 1
                            em_m = _search_ht(_b_err_re, head, tail_bytes)
                            if em_m:
                                pending_error_msg = em_m.group(1).decode("utf-8", "ignore").strip()
                        continue
                    turn_idx += 1
                    tsm = _search_ht(_b_ts_re, head, tail_bytes)
                    ov_ts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                    mm = _search_ht(_b_model_re, head, tail_bytes)
                    ov_model = mm.group(1).decode("utf-8", "ignore") if mm else last_model_raw
                    if mm:
                        last_model_raw = ov_model
                    ov_disp, ov_sub = format_model_label(ov_model, platform="Antigravity")
                    ov_reas = min(ov_out, max(0, _int_ht(_b_thk_tok_re, head, tail_bytes)))
                    tm_tool = _search_ht(_b_tool_name_re, head, tail_bytes)
                    ov_cmd = tm_tool.group(1).decode("utf-8", "ignore")[:64] if tm_tool else "final"
                    dm_dur = _search_ht(_b_dur_re, head, tail_bytes)
                    ov_dur: float | None = None
                    ov_has_nat = False
                    if dm_dur:
                        try:
                            dv = float(dm_dur.group(1).decode("ascii"))
                            if dv > 0:
                                ov_dur = dv
                                ov_has_nat = True
                        except ValueError:
                            pass
                    ov_gap = 0.0
                    if turn_idx > 1 and prev_planner_end_ts > 0 and ov_ts > prev_planner_end_ts:
                        ov_gap = min(604800.0, ov_ts - prev_planner_end_ts)
                    ov_comp = pending_compaction
                    pending_compaction = False
                    ov_retry = pending_error or ov_is_err
                    ov_err_raw = pending_error_msg
                    if ov_is_err:
                        em_m = _search_ht(_b_err_re, head, tail_bytes)
                        if em_m:
                            ov_err_raw = em_m.group(1).decode("utf-8", "ignore").strip() or ov_err_raw
                    pending_error = False
                    pending_error_msg = ""
                    ov_ek, ov_es = classify_and_sanitize_error(
                        ov_err_raw,
                        is_error=ov_is_err,
                        is_retry=ov_retry,
                        platform="Antigravity",
                    )
                    ov_si_int = _int_ht(_b_step_idx_re, head, tail_bytes, default=-1)
                    ov_step_key = ov_si_int if ov_si_int >= 0 else turn_idx
                    ov_ev = CallEvent(
                        platform="Antigravity",
                        session_id=session_id,
                        call_id=f"{session_id}:{ov_step_key}:{turn_idx}",
                        ts=ov_ts if ov_ts > 0 else st.st_mtime,
                        model_raw=ov_model,
                        model_display=ov_disp,
                        model_sub=ov_sub,
                        client=client,
                        uncached_input=ov_in,
                        cache_read_tokens=ov_cr,
                        cache_write_tokens=ov_cw,
                        output_tokens=ov_out,
                        reasoning_tokens=ov_reas,
                        duration_sec=ov_dur,
                        ttft_sec=None,
                        tool_sec=0.0,
                        gap_sec=round(ov_gap, 1),
                        cmd=ov_cmd,
                        is_error=ov_is_err,
                        is_retry=ov_retry,
                        is_compaction=ov_comp,
                        has_native_timing=ov_has_nat,
                        turn_index=turn_idx,
                        error_kind=ov_ek,
                        error_summary=ov_es,
                    )
                    calls.append(ov_ev)
                    call_step_indices.append(ov_si_int if ov_si_int >= 0 else None)
                    if ov_has_nat:
                        if ov_ts > 0:
                            prev_planner_end_ts = ov_ts + (ov_dur if ov_dur is not None else 0.0)
                    else:
                        pending_gen = {
                            "call": ov_ev,
                            "ts": ov_ts,
                            "out_tok": ov_out,
                            "gen_start_ts": 0.0,
                            "max_comp_ts": 0.0,
                            "gen_count": 0,
                        }
                continue

            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            stype = obj.get("type")
            if stype == "GENERIC":
                if pending_gen is not None and pending_gen["gen_count"] < 11:
                    pending_gen["gen_count"] += 1
                    if pending_gen["gen_count"] == 1:
                        nts = parse_ts(obj.get("created_at"))
                        if nts > pending_gen["ts"]:
                            delta = nts - pending_gen["ts"]
                            pending_gen["gen_start_ts"] = nts
                            pending_gen["max_comp_ts"] = nts
                            if 1.0 <= delta <= 180.0:
                                out_t = pending_gen["out_tok"]
                                if not (delta < 2.0 and out_t > 600) and (out_t / delta) <= 800.0:
                                    pending_gen["call"].duration_sec = delta
                    gcontent = str(obj.get("content") or "")[:256]
                    for m_ts in _completed_re.findall(gcontent):
                        cts = parse_ts(m_ts)
                        if cts > pending_gen["max_comp_ts"]:
                            pending_gen["max_comp_ts"] = cts
                continue

            _finalize_pending_gen()

            if stype == "USER_INPUT":
                if not first_user_text:
                    content = obj.get("content")
                    if isinstance(content, str) and content.strip():
                        first_user_text = content.strip()
                continue
            if stype == "ERROR_MESSAGE":
                error_count += 1
                pending_error = True
                raw_em = obj.get("message") or obj.get("error") or obj.get("text") or ""
                if isinstance(raw_em, dict):
                    raw_em = raw_em.get("message") or raw_em.get("error") or str(raw_em)
                em_s = str(raw_em).strip()
                if em_s:
                    pending_error_msg = em_s
                continue
            if stype == "CHECKPOINT":
                checkpoint_count += 1
                pending_compaction = True
                cp_raw_si = obj.get("step_index")
                cp_si_int = safe_int(cp_raw_si, default=-1)
                if cp_si_int >= 0:
                    transcript_seen_cp_steps.add(cp_si_int)
                cp_in = max(0, safe_int(obj.get("input_tokens")))
                cp_cr = max(0, safe_int(obj.get("cache_read_tokens")))
                cp_cw = max(0, safe_int(obj.get("cache_write_tokens")))
                cp_out = max(0, safe_int(obj.get("output_tokens")))
                if cp_in or cp_cr or cp_cw or cp_out:
                    turn_idx += 1
                    cp_ts = parse_ts(obj.get("created_at"))
                    cp_model = str(obj.get("model") or last_model_raw)
                    cp_disp, cp_sub = format_model_label(cp_model, platform="Antigravity")
                    cp_gap = 0.0
                    if turn_idx > 1 and prev_planner_end_ts > 0 and cp_ts > prev_planner_end_ts:
                        cp_gap = min(604800.0, cp_ts - prev_planner_end_ts)
                    cp_step_key = cp_raw_si if cp_raw_si is not None else turn_idx
                    cp_ev = CallEvent(
                        platform="Antigravity",
                        session_id=session_id,
                        call_id=f"{session_id}:cp:{cp_step_key}:{turn_idx}",
                        ts=cp_ts if cp_ts > 0 else st.st_mtime,
                        model_raw=cp_model,
                        model_display=cp_disp,
                        model_sub=cp_sub,
                        client=client,
                        uncached_input=cp_in,
                        cache_read_tokens=cp_cr,
                        cache_write_tokens=cp_cw,
                        output_tokens=cp_out,
                        reasoning_tokens=0,
                        duration_sec=None,
                        ttft_sec=None,
                        tool_sec=0.0,
                        gap_sec=round(cp_gap, 1),
                        cmd="checkpoint",
                        is_error=False,
                        is_retry=False,
                        is_compaction=False,
                        has_native_timing=False,
                        turn_index=turn_idx,
                    )
                    checkpoint_call_indices.add(len(calls))
                    calls.append(cp_ev)
                    call_step_indices.append(cp_si_int if cp_si_int >= 0 else None)
                    if cp_ts > 0:
                        prev_planner_end_ts = max(prev_planner_end_ts, cp_ts)
                continue
            if stype != "PLANNER_RESPONSE":
                continue

            ts = parse_ts(obj.get("created_at"))
            uncached_in = max(0, safe_int(obj.get("input_tokens")))
            cache_read = max(0, safe_int(obj.get("cache_read_tokens")))
            cache_write = max(0, safe_int(obj.get("cache_write_tokens")))
            out_tok = max(0, safe_int(obj.get("output_tokens")))
            if uncached_in == 0 and cache_read == 0 and cache_write == 0 and out_tok == 0:
                if obj.get("error"):
                    pending_error = True
                    error_count += 1
                    raw_z_err = obj.get("error")
                    if isinstance(raw_z_err, dict):
                        raw_z_err = raw_z_err.get("message") or raw_z_err.get("error") or str(raw_z_err)
                    elif isinstance(raw_z_err, bool):
                        raw_z_err = ""
                    z_err_s = str(raw_z_err).strip()
                    if z_err_s:
                        pending_error_msg = z_err_s
                continue

            turn_idx += 1
            raw_m_val = obj.get("model")
            model_raw = str(raw_m_val or last_model_raw)
            if raw_m_val:
                last_model_raw = model_raw
            model_disp, model_sub = format_model_label(model_raw, platform="Antigravity")

            if obj.get("thinking_tokens") is not None:
                reas_tok = min(out_tok, max(0, safe_int(obj.get("thinking_tokens"))))
            else:
                thinking_txt = obj.get("thinking")
                if isinstance(thinking_txt, str) and thinking_txt:
                    est = int(len(thinking_txt) / 3.6)
                    reas_tok = min(est, int(out_tok * 0.78))
                else:
                    reas_tok = 0

            tool_calls = obj.get("tool_calls")
            cmd = "final"
            if isinstance(tool_calls, list) and tool_calls:
                names = [
                    str(tc.get("name"))[:64]
                    for tc in tool_calls
                    if isinstance(tc, dict) and tc.get("name")
                ]
                if names:
                    cmd = names[0]

            explicit_dur = obj.get("duration_seconds")
            has_native_timing = False
            dur_sec: float | None = None
            if isinstance(explicit_dur, (int, float)) and not isinstance(explicit_dur, bool) and explicit_dur > 0:
                dur_sec = float(explicit_dur)
                has_native_timing = True

            gap_sec = 0.0
            if turn_idx > 1 and prev_planner_end_ts > 0 and ts > prev_planner_end_ts:
                gap_sec = min(604800.0, ts - prev_planner_end_ts)

            is_compaction = pending_compaction
            pending_compaction = False

            raw_pr_err = obj.get("error")
            is_err = bool(raw_pr_err)
            is_retry = pending_error or is_err
            if raw_pr_err:
                if isinstance(raw_pr_err, dict):
                    err_raw = str(raw_pr_err.get("message") or raw_pr_err.get("error") or raw_pr_err).strip()
                elif isinstance(raw_pr_err, bool):
                    err_raw = pending_error_msg
                else:
                    err_raw = str(raw_pr_err).strip() or pending_error_msg
            else:
                err_raw = pending_error_msg
            pending_error = False
            pending_error_msg = ""
            err_kind, err_sum = classify_and_sanitize_error(
                err_raw,
                is_error=is_err,
                is_retry=is_retry,
                platform="Antigravity",
            )

            raw_step_idx = obj.get("step_index")
            step_idx_int = safe_int(raw_step_idx, default=-1)
            step_key = raw_step_idx if raw_step_idx is not None else turn_idx
            call_id = f"{session_id}:{step_key}:{turn_idx}"
            ev = CallEvent(
                platform="Antigravity",
                session_id=session_id,
                call_id=call_id,
                ts=ts if ts > 0 else st.st_mtime,
                model_raw=model_raw,
                model_display=model_disp,
                model_sub=model_sub,
                client=client,
                uncached_input=uncached_in,
                cache_read_tokens=cache_read,
                cache_write_tokens=cache_write,
                output_tokens=out_tok,
                reasoning_tokens=reas_tok,
                duration_sec=dur_sec,
                ttft_sec=None,
                tool_sec=0.0,
                gap_sec=round(gap_sec, 1),
                cmd=cmd,
                is_error=is_err,
                is_retry=is_retry,
                is_compaction=is_compaction,
                has_native_timing=has_native_timing,
                turn_index=turn_idx,
                error_kind=err_kind,
                error_summary=err_sum,
            )
            calls.append(ev)
            call_step_indices.append(step_idx_int if step_idx_int >= 0 else None)
            if has_native_timing:
                if ts > 0:
                    prev_planner_end_ts = ts + (dur_sec if dur_sec is not None else 0.0)
            else:
                pending_gen = {
                    "call": ev,
                    "ts": ts,
                    "out_tok": out_tok,
                    "gen_start_ts": 0.0,
                    "max_comp_ts": 0.0,
                    "gen_count": 0,
                }
        _finalize_pending_gen()
    except OSError:
        return ParsedFileResult(
            platform="Antigravity",
            file_path=str(file_path),
            mtime_ns=eff_mtime_ns,
            size_bytes=eff_size,
            io_error=True,
        )

    # Enrich with native millisecond TTFT, stream_duration, thinking tokens, response_id & fork origin
    # from sibling conversations/<cid>.db (also recovers missing CHECKPOINT steps and genuine `.db` tail calls).
    conv_db, conv_dir = _conv_db_for_transcript(file_path)
    if conv_db is not None:
        all_step_idx_set = {si for si in call_step_indices if si is not None}
        by_step, ordered, step_ts_map, step_meta_by_idx = _load_conv_db_metadata(
            conv_db,
            root=conv_dir,
            include_step_ts=True,
            extra_step_indices=all_step_idx_set,
            include_checkpoint_steps=True,
        )
        if by_step or ordered or step_meta_by_idx:
            used_gm: set[int] = set()
            unmatched_idx: list[int] = []
            seen_rids: set[str] = set()
            for ci, ev in enumerate(calls):
                si = call_step_indices[ci]
                if ci in checkpoint_call_indices:
                    sm = step_meta_by_idx.get(si) if si is not None else None
                    if sm is not None:
                        sm_model = str(sm.get("model") or "")
                        if sm_model:
                            ev.model_raw = sm_model
                            ev.model_display, ev.model_sub = format_model_label(sm_model, platform="Antigravity")
                        thk = safe_int(sm.get("thinking_tokens"))
                        if thk > 0 and ev.output_tokens > 0:
                            ev.reasoning_tokens = min(ev.output_tokens, thk)
                        t1_v = float(sm.get("t1") or 0.0)
                        t8_v = float(sm.get("t8") or 0.0)
                        if t1_v > 0.0 and t8_v > t1_v and 0.05 <= (t8_v - t1_v) <= 600.0 and ev.duration_sec is None:
                            ev.duration_sec = round(t8_v - t1_v, 3)
                            ev.has_native_timing = True
                        rid_v = str(sm.get("response_id") or "")
                        if rid_v:
                            ev.dedup_key = f"ag:{rid_v}"
                            seen_rids.add(rid_v)
                        oc_v = str(sm.get("origin_cid") or "")
                        if oc_v and oc_v != session_id:
                            ev.dedup_rank = 1
                    continue
                gm_list = by_step.get(si) if si is not None else None
                gm: dict[str, Any] | None = None
                ev_is_err_or_zero = bool(
                    ev.is_error or (ev.uncached_input == 0 and ev.cache_read_tokens == 0 and ev.output_tokens == 0)
                )

                def _is_zero_token_err_gm(cand_obj: dict[str, Any]) -> bool:
                    has_tok = (
                        safe_int(cand_obj.get("uncached_in")) > 0
                        or safe_int(cand_obj.get("cache_read")) > 0
                        or safe_int(cand_obj.get("output_tokens")) > 0
                    )
                    return (not has_tok) and (
                        bool(str(cand_obj.get("error_msg") or "").strip())
                        or safe_int(cand_obj.get("retry_count")) > 0
                    )

                if gm_list:
                    # Prefer exact token match among unused attempts at this step; fallback skips 0-token error rows
                    # for successful transcript turns so an earlier failed retry never overwrites a completed call.
                    for cand_g in gm_list:
                        if cand_g["gm_idx"] in used_gm:
                            continue
                        if _is_zero_token_err_gm(cand_g) and not ev_is_err_or_zero:
                            continue
                        if (
                            cand_g["output_tokens"] == ev.output_tokens
                            and cand_g["uncached_in"] == ev.uncached_input
                            and cand_g["cache_read"] == ev.cache_read_tokens
                        ):
                            gm = cand_g
                            break
                    if gm is None:
                        for cand_g in gm_list:
                            if cand_g["gm_idx"] in used_gm:
                                continue
                            if _is_zero_token_err_gm(cand_g) and not ev_is_err_or_zero:
                                continue
                            gm = cand_g
                            break
                if gm is not None and gm["gm_idx"] not in used_gm:
                    _apply_native_gen_metadata(ev, gm)
                    rid_v = str(gm.get("response_id") or "")
                    req_v = str(gm.get("request_id") or "")
                    if rid_v:
                        ev.dedup_key = f"ag:{rid_v}"
                        seen_rids.add(rid_v)
                    elif req_v:
                        ev.dedup_key = f"ag_req:{req_v}"
                    oc_v = str(gm.get("origin_cid") or "")
                    if oc_v and oc_v != session_id:
                        ev.dedup_rank = 1
                    used_gm.add(gm["gm_idx"])
                else:
                    unmatched_idx.append(ci)
            if unmatched_idx and ordered:
                # Fallback monotonic match by exact token fingerprint (uncached_in, cache_read, output)
                gm_ptr = 0
                n_ord = len(ordered)
                for ci in unmatched_idx:
                    ev = calls[ci]
                    while gm_ptr < n_ord and ordered[gm_ptr]["gm_idx"] in used_gm:
                        gm_ptr += 1
                    for probe in range(gm_ptr, min(n_ord, gm_ptr + 12)):
                        cand = ordered[probe]
                        if cand["gm_idx"] in used_gm:
                            continue
                        if (
                            cand["output_tokens"] == ev.output_tokens
                            and cand["uncached_in"] == ev.uncached_input
                            and cand["cache_read"] == ev.cache_read_tokens
                        ):
                            _apply_native_gen_metadata(ev, cand)
                            rid_v = str(cand.get("response_id") or "")
                            req_v = str(cand.get("request_id") or "")
                            if rid_v:
                                ev.dedup_key = f"ag:{rid_v}"
                                seen_rids.add(rid_v)
                            elif req_v:
                                ev.dedup_key = f"ag_req:{req_v}"
                            oc_v = str(cand.get("origin_cid") or "")
                            if oc_v and oc_v != session_id:
                                ev.dedup_rank = 1
                            used_gm.add(cand["gm_idx"])
                            gm_ptr = probe + 1
                            break
            # Fallback step_meta enrichment for any PLANNER_RESPONSE still missing dedup_key/origin_cid
            for ci, ev in enumerate(calls):
                if ci in checkpoint_call_indices:
                    continue
                if ev.dedup_key and ev.dedup_rank:
                    continue
                si = call_step_indices[ci]
                sm = step_meta_by_idx.get(si) if si is not None else None
                if sm is not None:
                    rid_v = str(sm.get("response_id") or "")
                    if rid_v and not ev.dedup_key:
                        ev.dedup_key = f"ag:{rid_v}"
                        seen_rids.add(rid_v)
                    oc_v = str(sm.get("origin_cid") or "")
                    if oc_v and oc_v != session_id:
                        ev.dedup_rank = 1

            # Recover missing CHECKPOINT steps present in sibling `.db` (`step_type = 23`) but omitted in transcript.jsonl
            seen_steps = {si for si in call_step_indices if si is not None}
            db_cp_recovered = 0
            fallback_model = calls[-1].model_raw if calls else last_model_raw
            fallback_ts = eff_mtime_ns / 1_000_000_000.0
            for sidx, sm in sorted(step_meta_by_idx.items()):
                if not sm.get("is_checkpoint_step"):
                    continue
                if sidx in seen_steps or sidx in transcript_seen_cp_steps:
                    continue
                rid_cp = str(sm.get("response_id") or "")
                if rid_cp and rid_cp in seen_rids:
                    continue
                seen_steps.add(sidx)
                checkpoint_count += 1
                unc_cp = safe_int(sm.get("uncached_in"))
                cr_cp = safe_int(sm.get("cache_read"))
                out_cp = safe_int(sm.get("output_tokens"))
                if unc_cp == 0 and cr_cp == 0 and out_cp == 0:
                    # 0-token checkpoint marker: mark the first subsequent call after `sidx` as compaction
                    for ci_next, si_next in enumerate(call_step_indices):
                        if si_next is not None and si_next > sidx and ci_next not in checkpoint_call_indices:
                            calls[ci_next].is_compaction = True
                            break
                    continue
                if rid_cp:
                    seen_rids.add(rid_cp)
                t1_cp = float(sm.get("t1") or 0.0)
                t8_cp = float(sm.get("t8") or 0.0)
                ev_ts_cp = t1_cp if t1_cp > 0.0 else fallback_ts
                dur_cp = round(t8_cp - t1_cp, 3) if (t1_cp > 0.0 and t8_cp > t1_cp and 0.05 <= (t8_cp - t1_cp) <= 600.0) else None
                m_cp = str(sm.get("model") or fallback_model)
                mdisp_cp, msub_cp = format_model_label(m_cp, platform="Antigravity")
                oc_cp = str(sm.get("origin_cid") or "")
                drank_cp = 1 if (oc_cp and oc_cp != session_id) else 0
                checkpoint_call_indices.add(len(calls))
                calls.append(
                    CallEvent(
                        platform="Antigravity",
                        session_id=session_id,
                        call_id=f"{session_id}:db:cp:{sidx}",
                        ts=ev_ts_cp,
                        model_raw=m_cp,
                        model_display=mdisp_cp,
                        model_sub=msub_cp,
                        client=client,
                        uncached_input=unc_cp,
                        cache_read_tokens=cr_cp,
                        cache_write_tokens=0,
                        output_tokens=out_cp,
                        reasoning_tokens=min(out_cp, safe_int(sm.get("thinking_tokens"))),
                        duration_sec=dur_cp,
                        ttft_sec=None,
                        tool_sec=0.0,
                        gap_sec=0.0,
                        cmd="checkpoint",
                        is_error=False,
                        is_retry=False,
                        is_compaction=False,
                        has_native_timing=dur_cp is not None,
                        turn_index=len(calls) + 1,
                        dedup_key=f"ag:{rid_cp}" if rid_cp else "",
                        dedup_rank=drank_cp,
                    )
                )
                call_step_indices.append(sidx)
                db_cp_recovered += 1

            # Recover genuine calls present in `.db` when `brain/transcript.jsonl` stopped appending early
            # (bounded strictly by `len(valid_ordered) - non_checkpoint_calls` + unseen step index so ZERO double-counting!)
            valid_ordered = [
                g for g in ordered
                if (safe_int(g.get("uncached_in")) + safe_int(g.get("cache_read")) + safe_int(g.get("output_tokens"))) > 0
            ]
            non_cp_calls = len(calls) - len(checkpoint_call_indices)
            extra_budget = len(valid_ordered) - non_cp_calls
            recovered_cnt = db_cp_recovered
            if extra_budget > 0:
                unconsumed = []
                for g in valid_ordered:
                    if g["gm_idx"] in used_gm:
                        continue
                    lsi = g.get("last_step_index")
                    s_key = (lsi + 1) if isinstance(lsi, int) else None
                    if s_key is not None and s_key in seen_steps:
                        continue
                    unconsumed.append(g)
                if unconsumed:
                    prev_end_ts = calls[-1].ts + (calls[-1].duration_sec or 0.0) if calls else 0.0
                    for gm in unconsumed[:extra_budget]:
                        unc_in = safe_int(gm.get("uncached_in"))
                        cr_tok = safe_int(gm.get("cache_read"))
                        out_tok = safe_int(gm.get("output_tokens"))
                        lsi = gm.get("last_step_index")
                        s_key = (lsi + 1) if isinstance(lsi, int) else gm.get("gm_idx", 0)
                        ev_ts = step_ts_map.get(s_key, 0.0)
                        if ev_ts <= 0.0 and isinstance(lsi, int):
                            ev_ts = step_ts_map.get(lsi, 0.0)
                        if ev_ts <= 0.0:
                            ev_ts = prev_end_ts + 1.0 if prev_end_ts > 0.0 else fallback_ts
                        gap_s = max(0.0, min(604800.0, ev_ts - prev_end_ts)) if (prev_end_ts > 0.0 and ev_ts > prev_end_ts) else 0.0
                        m_raw = str(gm.get("model") or fallback_model)
                        mdisp, msub = format_model_label(m_raw, "Antigravity")
                        turn_idx_next = len(calls) + 1
                        rid_v = str(gm.get("response_id") or "")
                        req_id = str(gm.get("request_id") or "")
                        dkey_rec = f"ag:{rid_v}" if rid_v else (f"ag_req:{req_id}" if req_id else "")
                        oc_rec = str(gm.get("origin_cid") or "")
                        drank_rec = 1 if (oc_rec and oc_rec != session_id) else 0
                        cid_rec = f"{session_id}:db:{req_id}" if req_id else f"{session_id}:db:gm:{gm.get('gm_idx', turn_idx_next)}"
                        ev_rec = CallEvent(
                            platform="Antigravity",
                            session_id=session_id,
                            call_id=cid_rec,
                            ts=ev_ts,
                            model_raw=m_raw,
                            model_display=mdisp,
                            model_sub=msub,
                            client=client,
                            uncached_input=unc_in,
                            cache_read_tokens=cr_tok,
                            cache_write_tokens=0,
                            output_tokens=out_tok,
                            reasoning_tokens=safe_int(gm.get("thinking_tokens")),
                            duration_sec=None,
                            gap_sec=round(gap_s, 1),
                            cmd="step",
                            is_error=False,
                            is_retry=False,
                            is_compaction=False,
                            has_native_timing=False,
                            turn_index=turn_idx_next,
                            dedup_key=dkey_rec,
                            dedup_rank=drank_rec,
                        )
                        _apply_native_gen_metadata(ev_rec, gm)
                        calls.append(ev_rec)
                        prev_end_ts = ev_ts + (ev_rec.duration_sec or 0.0)
                        recovered_cnt += 1
            if recovered_cnt > 0:
                calls.sort(key=lambda e: (e.ts, e.turn_index))
                saw_cp_prev = False
                for ti, e in enumerate(calls, start=1):
                    e.turn_index = ti
                    if e.cmd == "checkpoint":
                        saw_cp_prev = True
                    elif saw_cp_prev:
                        e.is_compaction = True
                        saw_cp_prev = False

    final_title = clean_title(
        title or meta_info.get("preview") or first_user_text,
        fallback=f"AGY 会话 {session_id[:8]}",
    )
    updated_ts = calls[-1].ts if calls else st.st_mtime
    parent_id = meta_info.get("parent_id", "")
    role_label = (meta_info.get("agent_name") or "子代理") if parent_id else ""
    extra_tag = role_label if parent_id else ""
    session = SessionMeta(
        platform="Antigravity",
        session_id=session_id,
        title=final_title,
        client=client,
        source_path=str(file_path),
        cwd=meta_info.get("workspace", ""),
        originator="Antigravity",
        updated_ts=updated_ts,
        extra_tag=extra_tag,
        parent_session_id=parent_id,
        role_label=role_label,
    )
    return ParsedFileResult(
        platform="Antigravity",
        file_path=str(file_path),
        mtime_ns=eff_mtime_ns,
        size_bytes=eff_size,
        session=session,
        calls=calls,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )


def _find_agy_binary() -> str | None:
    found = shutil.which("agy")
    if found:
        return found
    for cand in (
        Path.home() / ".local" / "bin" / "agy",
        Path("/usr/local/bin/agy"),
        Path("/opt/homebrew/bin/agy"),
    ):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return None


_LAST_AGY_FAIL_TS: float = 0.0


def parse_agy_usage_payload(
    payload: dict[str, Any],
    synced_ts: float,
    now_ts: float | None = None,
) -> list[QuotaColumn]:
    """Parse official `agy usage --json` JSON output into Plan B QuotaColumns."""
    if not isinstance(payload, dict):
        return []
    cols: list[QuotaColumn] = []
    cmd_obj = payload.get("command")
    data_obj = cmd_obj.get("data") if isinstance(cmd_obj, dict) else None
    groups = data_obj.get("groups", []) if isinstance(data_obj, dict) else []
    if isinstance(groups, list) and groups:
        for grp in groups:
            if not isinstance(grp, dict):
                continue
            gname = str(grp.get("name") or "")
            low = gname.lower()
            if "claude" in low or "gpt" in low:
                qid = "agy-claude"
                label = "AGY · Claude/GPT 池"
            elif "gemini" in low:
                qid = "agy-gemini"
                label = "AGY · Gemini 池"
            else:
                qid = f"agy-{low.replace(' ', '-')[:16]}"
                label = f"Antigravity · {gname}"

            w7_rem: int | None = None
            w7_ts: float | None = None
            w5_rem: int | None = None
            w5_ts: float | None = None
            for b in grp.get("buckets") or []:
                if not isinstance(b, dict):
                    continue
                bid = str(b.get("id") or "").lower()
                bname = str(b.get("name") or "").lower()
                bwin = str(b.get("window") or "").lower()
                pct = b.get("remaining_percent")
                if pct is None:
                    pct = b.get("remainingPercent")
                if pct is None:
                    pct = b.get("percent_remaining")
                if pct is None:
                    pct = b.get("percent")
                scale = 1.0
                if pct is None:
                    pct = b.get("remaining_fraction")
                    if pct is None:
                        pct = b.get("remainingFraction")
                    scale = 100.0
                if pct is None or isinstance(pct, bool):
                    continue
                try:
                    val = float(pct)
                except (TypeError, ValueError, OverflowError):
                    continue
                if not math.isfinite(val):
                    continue
                pct_int = int(round(max(0.0, min(100.0, val * scale))))
                rts = parse_ts(b.get("reset_time") or b.get("resetTime") or b.get("resets_at"))
                if any("week" in name or "7d" in name for name in (bid, bname, bwin)):
                    w7_rem, w7_ts = pct_int, rts
                elif any("5h" in name or "five" in name or "hour" in name for name in (bid, bname, bwin)):
                    w5_rem, w5_ts = pct_int, rts

            # Fallback to TSV `response` string ONLY for windows not already populated from JSON buckets
            resp_txt = str(payload.get("response") or "")
            if resp_txt and (w7_rem is None or w5_rem is None):
                for line in resp_txt.splitlines():
                    parts = [p.strip() for p in line.split("\t")]
                    if len(parts) >= 4 and parts[0].lower() == low:
                        wname = parts[1].lower()
                        pct_str = parts[2].rstrip("%")
                        try:
                            pct_int = max(0, min(100, int(round(float(pct_str)))))
                        except (ValueError, OverflowError):
                            continue
                        rts = parse_ts(parts[3])
                        if "week" in wname and w7_rem is None:
                            w7_rem, w7_ts = pct_int, rts
                        elif ("five" in wname or "5h" in wname) and w5_rem is None:
                            w5_rem, w5_ts = pct_int, rts

            if w7_rem is None and w5_rem is None:
                continue
            if w7_rem is None:
                w7_rem, w7_ts = w5_rem, w5_ts
                w5_rem, w5_ts = None, None

            cols.append(
                QuotaColumn(
                    id=qid,
                    platform="Antigravity",
                    label=label,
                    plan="Antigravity",
                    source="官方 CLI agy usage --json（零后台轮询，仅手动/超冷却期同步）",
                    w7d=QuotaWindow(
                        rem=w7_rem,
                        est=w7_rem,
                        reset=format_reset_countdown(w7_ts, w7_rem, now_ts=now_ts),
                        reset_ts=w7_ts,
                    ),
                    w5h=(
                        QuotaWindow(
                            rem=w5_rem,
                            est=w5_rem,
                            reset=format_reset_countdown(w5_ts, w5_rem, now_ts=now_ts),
                            reset_ts=w5_ts,
                        )
                        if w5_rem is not None
                        else None
                    ),
                    can_sync=True,
                    live_local=False,
                    synced_ts=synced_ts,
                )
            )
    elif isinstance(payload.get("response"), str):
        # Pure TSV fallback
        grouped: dict[str, dict[str, tuple[int, float]]] = {}
        for line in payload["response"].splitlines():
            parts = [p.strip() for p in line.split("\t")]
            if len(parts) < 4:
                continue
            gname, wname, pct_s, rts_s = parts[0], parts[1].lower(), parts[2].rstrip("%"), parts[3]
            try:
                pct_int = max(0, min(100, int(round(float(pct_s)))))
            except (ValueError, OverflowError):
                continue
            grouped.setdefault(gname, {})["7d" if "week" in wname else "5h"] = (pct_int, parse_ts(rts_s))
        for gname, wins in grouped.items():
            low = gname.lower()
            qid = "agy-claude" if ("claude" in low or "gpt" in low) else "agy-gemini"
            label = "AGY · Claude/GPT 池" if qid == "agy-claude" else "AGY · Gemini 池"
            w7_rem, w7_ts = wins.get("7d", (100, 0.0))
            w5 = wins.get("5h")
            cols.append(
                QuotaColumn(
                    id=qid,
                    platform="Antigravity",
                    label=label,
                    plan="Antigravity",
                    source="官方 CLI agy usage --json（零后台轮询，仅手动/超冷却期同步）",
                    w7d=QuotaWindow(rem=w7_rem, est=w7_rem, reset=format_reset_countdown(w7_ts, w7_rem, now_ts=now_ts), reset_ts=w7_ts),
                    w5h=(
                        QuotaWindow(rem=w5[0], est=w5[0], reset=format_reset_countdown(w5[1], w5[0], now_ts=now_ts), reset_ts=w5[1])
                        if w5
                        else None
                    ),
                    can_sync=True,
                    live_local=False,
                    synced_ts=synced_ts,
                )
            )

    # Alphabetical pool ordering: Claude/GPT first, Gemini second
    cols.sort(key=lambda c: c.label.lower())
    return cols


def load_cached_agy_quota(cache_path: Path, now_ts: float | None = None) -> tuple[list[QuotaColumn], float]:
    """Load cached official AGY quota snapshot without invoking network."""
    if not is_safe_regular_file(cache_path):
        return [], 0.0
    try:
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return [], 0.0
        synced_ts = float(raw.get("synced_ts") or 0.0)
        pools = raw.get("pools")
        if isinstance(pools, list):
            cols: list[QuotaColumn] = []
            for p in pools:
                if not isinstance(p, dict) or not p.get("id"):
                    continue
                def _mk_win(d: Any) -> QuotaWindow | None:
                    if not isinstance(d, dict):
                        return None
                    rem_raw = d.get("rem")
                    rem = max(0, min(100, safe_int(rem_raw))) if rem_raw is not None else None
                    rts = parse_ts(d.get("reset_ts"))
                    reset = format_reset_countdown(rts, rem if rem is not None else 0, now_ts=now_ts) if rem is not None else "未知"
                    return QuotaWindow(rem=rem, est=rem, reset=reset, reset_ts=rts or None)

                w7 = _mk_win(p.get("w7d"))
                w5 = _mk_win(p.get("w5h"))
                if w7 is None and w5 is None:
                    continue
                cols.append(
                    QuotaColumn(
                        id=str(p["id"]),
                        platform="Antigravity",
                        label=str(p.get("label") or p["id"]),
                        plan=str(p.get("plan") or "Antigravity"),
                        source="官方 CLI `agy usage --json`（需安装 agy CLI；零后台轮询）",
                        w7d=w7,
                        w5h=w5,
                        can_sync=True,
                        live_local=False,
                        synced_ts=synced_ts,
                    )
                )
            cols.sort(key=lambda c: c.label.lower())
            return cols, synced_ts
        payload = raw.get("payload")
        if isinstance(payload, dict):
            return parse_agy_usage_payload(payload, synced_ts, now_ts=now_ts), synced_ts
    except Exception:
        return [], 0.0
    return [], 0.0


def _agy_quota_timeout_sec() -> float:
    try:
        value = float(os.environ.get("AGENT_CONFLUO_AGY_QUOTA_TIMEOUT", "45.0"))
    except ValueError:
        return 45.0
    return max(5.0, min(180.0, value)) if math.isfinite(value) else 45.0


def sync_agy_quota(
    cache_path: Path,
    force: bool = False,
    min_cooldown_sec: int = 900,
    timeout_sec: float | None = None,
) -> tuple[list[QuotaColumn], float, str]:
    """Invoke official `agy usage --json` respecting strict anti-spam cooldown & atomic cache write."""
    global _LAST_AGY_FAIL_TS
    cached_cols, cached_ts = load_cached_agy_quota(cache_path)
    now = time.time()
    if not force and cached_cols and 0.0 <= (now - cached_ts) < min_cooldown_sec:
        return cached_cols, cached_ts, "cached"

    # Failure backoff: avoid re-running a broken CLI on every page open
    if not force and _LAST_AGY_FAIL_TS > 0.0 and 0.0 <= (now - _LAST_AGY_FAIL_TS) < 60.0:
        return cached_cols, cached_ts, "fail_backoff"

    # Even on explicit click, enforce a 15s burst guard so double-clicks never spam CLI
    if force and cached_cols and 0.0 <= (now - cached_ts) < 15.0:
        return cached_cols, cached_ts, "cooldown_15s"

    agy_bin = _find_agy_binary()
    if not agy_bin:
        _LAST_AGY_FAIL_TS = time.time()
        return cached_cols, cached_ts, "agy_not_found"

    try:
        run_kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "capture_output": True,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "timeout": _agy_quota_timeout_sec() if timeout_sec is None else timeout_sec,
            "check": False,
        }
        if os.name == "nt":
            run_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        proc = subprocess.run([agy_bin, "usage", "--json"], **run_kwargs)
        done_ts = time.time()
        if proc.returncode != 0 or not proc.stdout.strip():
            _LAST_AGY_FAIL_TS = time.time()
            return cached_cols, cached_ts, f"cli_rc_{proc.returncode}"
        payload = json.loads(proc.stdout)
        if not isinstance(payload, dict):
            _LAST_AGY_FAIL_TS = time.time()
            return cached_cols, cached_ts, "invalid_payload"
        cols = parse_agy_usage_payload(payload, done_ts, now_ts=done_ts)
        if cols:
            sanitized = {
                "synced_ts": done_ts,
                "pools": [
                    {
                        "id": c.id,
                        "label": c.label,
                        "plan": c.plan,
                        "w7d": {"rem": c.w7d.rem, "reset_ts": c.w7d.reset_ts} if c.w7d else None,
                        "w5h": {"rem": c.w5h.rem, "reset_ts": c.w5h.reset_ts} if c.w5h else None,
                    }
                    for c in cols
                ],
            }
            if not update_quota_cache_dict(cache_path, sanitized):
                _LAST_AGY_FAIL_TS = time.time()
                return cached_cols, cached_ts, "unsafe_cache_path"
            _LAST_AGY_FAIL_TS = 0.0
            return cols, done_ts, "synced"
        _LAST_AGY_FAIL_TS = time.time()
        return cached_cols, cached_ts, "empty_payload"
    except Exception as exc:
        _LAST_AGY_FAIL_TS = time.time()
        return cached_cols, cached_ts, f"error:{type(exc).__name__}"
