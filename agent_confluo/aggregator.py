"""Exact, digit-for-digit reconciled telemetry aggregator for Agent Confluo.

Produces a complete dashboard snapshot for any `(rng, pf, client, mod)` query
strictly from normalized SQLite call events — ZERO synthetic scaling multipliers.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
import statistics
import sys
import threading
import time
from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from operator import itemgetter
from typing import Any, Callable, Iterable, NamedTuple
from zoneinfo import ZoneInfo

from .cache import _META_DB_GEN, TelemetryStore
from .models import HARNESS_BY_ID, HARNESS_REGISTRY, QuotaColumn, QuotaWindow
from .parsers import (
    annotate_skydive_quota_shares,
    build_codex_quota_column,
    calibrate_skydive_burn_rate,
    estimate_skydive_quota_share,
    is_codex_quota_stale,
    is_codex_rate_limits_expired,
    load_cached_agy_quota,
    load_cached_codex_quota,
    load_claude_statusline_quota,
    load_codex_historical_daily_tokens,
    resolve_skydive_rate_context,
    select_freshest_codex_rate_limits,
    summarize_skydive_for_window,
)
from .parsers.common import format_relative_age, parse_ts

try:
    _PT_ZONE: ZoneInfo | None = ZoneInfo("America/Los_Angeles")
except Exception:
    _PT_ZONE = None

_ITEM0 = itemgetter(0)
_MOD_FIT_CACHE_LOCK = threading.RLock()
_MISSING = object()

# Projected SQLite column lists for build_live_snapshot() (zero LEFT JOIN, zero unused columns)
_CALL_COLS_SLIM = (
    "platform, session_id, ts, model_display, model_sub, client, "
    "uncached_input, cache_read, cache_write, output_tokens, reasoning_tokens, "
    "total_input, total_tokens, cost_usd, saved_usd, duration_sec, ttft_sec, "
    "tool_sec, gap_sec, is_error, is_retry, is_compaction, has_native_timing, "
    "turn_index, retry_count, decode_sec, error_kind, error_summary"
)
_CALL_COLS_FULL = _CALL_COLS_SLIM + ", cmd, thinking_sec"
_TURNS_VER_COLS_C = (
    "c.turn_index, c.ts, c.model_display, c.client, "
    "c.uncached_input, c.cache_read, c.cache_write, c.output_tokens, c.reasoning_tokens, "
    "c.total_input, c.total_tokens, c.cost_usd, c.saved_usd, "
    "c.duration_sec, c.ttft_sec, c.decode_sec, c.tool_sec, c.gap_sec, "
    "c.has_native_timing, c.is_error, c.is_retry, c.is_compaction, c.retry_count, "
    "c.error_kind, c.error_summary"
)

# Fixed tuple indices for enriched call tuples inside build_live_snapshot()
_I_PF = 0
_I_SID = 1
_I_TS = 2
_I_MODEL = 3
_I_MSUB = 4
_I_CLIENT = 5
_I_UNC = 6
_I_CR = 7
_I_CW = 8
_I_OUT = 9
_I_REAS = 10
_I_TIN = 11
_I_TTOK = 12
_I_COST = 13
_I_SAVED = 14
_I_DUR = 15
_I_TTFT = 16
_I_TOOL = 17
_I_GAP = 18
_I_ERR = 19
_I_RETRY = 20
_I_COMP = 21
_I_NATIVE = 22
_I_TIDX = 23
_I_RCNT = 24
_I_DEC = 25
_I_ERR_KIND = 26
_I_ERR_SUM = 27
_I_CMD = 28
_I_THINK = 29
_I_VIS_OUT = 30
_I_TOT_OUT = 31
_I_MEAS_DUR = 32
_I_RAW_DEC = 33
_I_E2E_TPS = 34
_I_IS_RETRY_EFF = 35


RANGE_CONFIGS: dict[str, dict[str, Any]] = {
    "1h": {"buckets": 60, "bucket_sec": 60, "step": 10, "barGroup": 5, "unitNote": "每分钟 · 60 点", "spBuckets": 12, "spUnit": "每 5 分钟 · 12 点"},
    "today": {"buckets": 144, "bucket_sec": 600, "step": 24, "barGroup": 6, "unitNote": "每 10 分钟", "spBuckets": 24, "spUnit": "逐小时"},
    "1d": {"buckets": 144, "bucket_sec": 600, "step": 24, "barGroup": 6, "unitNote": "每 10 分钟 · 144 点", "spBuckets": 24, "spUnit": "逐小时 · 24 点"},
    "7d": {"buckets": 7, "bucket_sec": 86400, "step": 1, "barGroup": 1, "unitNote": "逐日 · 7 点", "spBuckets": 7, "spUnit": "逐日 · 7 点"},
    "14d": {"buckets": 14, "bucket_sec": 86400, "step": 2, "barGroup": 1, "unitNote": "逐日 · 14 点", "spBuckets": 14, "spUnit": "逐日 · 14 点"},
    "30d": {"buckets": 30, "bucket_sec": 86400, "step": 6, "barGroup": 1, "unitNote": "逐日 · 30 点", "spBuckets": 30, "spUnit": "逐日 · 30 点"},
}

GAP_BUCKETS: list[tuple[str, float, float]] = [
    ("<30s", 0.0, 30.0),
    ("30-60s", 30.0, 60.0),
    ("1-3m", 60.0, 180.0),
    ("3-5m", 180.0, 300.0),
    ("5-10m", 300.0, 600.0),
    ("10-30m", 600.0, 1800.0),
    ("30-45m", 1800.0, 2700.0),
    ("45-60m", 2700.0, 3600.0),
    (">1h", 3600.0, 1e12),
]

LEN_BUCKETS: list[tuple[str, int, int]] = [
    ("60t", 1, 120),
    ("170t", 120, 300),
    ("400t", 300, 600),
    ("780t", 600, 1200),
    ("1.6k", 1200, 2500),
    ("3.8k", 2500, 10_000_000),
]


def _local_dt(ts: float) -> datetime:
    """Convert epoch timestamp to DST-aware local datetime."""
    return datetime.fromtimestamp(ts).astimezone()


def _hour_slot_lookup(start_ts: float, end_ts: float) -> Callable[[float], int]:
    """Map timestamps to two-hour local slots, amortizing DST lookups."""
    start = _local_dt(start_ts).utcoffset()
    mid = _local_dt((start_ts + end_ts) * 0.5).utcoffset()
    end = _local_dt(end_ts).utcoffset()
    if start is not None and start == mid == end:
        off_sec = int(start.total_seconds())
        return lambda ts: (int(math.floor(ts + off_sec)) % 86400) // 7200

    slots: dict[int, int] = {}
    localtime = time.localtime

    def lookup(ts: float) -> int:
        q = int(math.floor(ts)) // 900
        if q not in slots:
            slots[q] = localtime(ts).tm_hour >> 1
        return slots[q]

    return lookup


def _local_midnight(d: date) -> datetime:
    """Return DST-aware local midnight for calendar date `d`."""
    return datetime(d.year, d.month, d.day).astimezone()


def snapshot_cache_slot(rng: str, now_ts: float | None = None) -> int:
    """Return a cache-slot integer aligned to chart bucket boundaries and local midnight rollovers."""
    now = time.time() if now_ts is None else float(now_ts)
    if rng == "1h":
        return int(now // 60)
    slot_10m = int(now // 600)
    if rng == "1d":
        return slot_10m
    # `today`, `7d`, `30d` (and fallback) anchor to local midnight; mix in local day ordinal
    # so midnight rollover invalidates immediately without colliding across days.
    day_ord = _local_dt(now).date().toordinal()
    return (day_ord << 32) | (slot_10m & 0xFFFFFFFF)


def _read_store_generation(store: TelemetryStore) -> tuple[int, int]:
    """Read `(revision, meta_revision)` atomically when supported by `store`."""
    gen_fn = getattr(store, "get_snapshot_generation", None)
    if callable(gen_fn):
        gen = gen_fn()
        if isinstance(gen, tuple) and len(gen) >= 2:
            return int(gen[0]), int(gen[1])
        if isinstance(gen, tuple) and len(gen) == 1:
            return int(gen[0]), int(getattr(store, "meta_revision", 0))
    return int(getattr(store, "revision", 0)), int(getattr(store, "meta_revision", 0))


def _read_store_state(store: TelemetryStore) -> tuple[int, int, int]:
    """Read `(revision, meta_revision, committed_db_gen)` atomically when supported by `store`."""
    state_fn = getattr(store, "get_snapshot_state", None)
    if callable(state_fn):
        st = state_fn()
        if isinstance(st, tuple) and len(st) >= 3:
            return int(st[0]), int(st[1]), int(st[2])
    rev, meta_rev = _read_store_generation(store)
    db_gen_fn = getattr(store, "get_committed_db_gen", None)
    if callable(db_gen_fn):
        db_gen = int(db_gen_fn())
    else:
        db_gen = int(getattr(store, "_last_db_gen", 0))
    return rev, meta_rev, db_gen


def _put_cached_annual_activity_safe(
    store: TelemetryStore,
    cache_key: tuple[Any, ...],
    result: tuple[list[dict[str, Any]], list[dict[str, Any]], bool],
    *,
    expected_rev: int,
    expected_db_gen: int | None = None,
) -> None:
    """Write annual activity cache passing `expected_rev`/`expected_db_gen` when supported by `store`."""
    try:
        store.put_cached_annual_activity(
            cache_key,
            result,
            expected_rev=expected_rev,
            expected_db_gen=expected_db_gen,
        )
    except TypeError:
        try:
            store.put_cached_annual_activity(cache_key, result, expected_rev=expected_rev)
        except TypeError:
            store.put_cached_annual_activity(cache_key, result)


def _build_time_grid(rng: str, now_ts: float) -> tuple[float, float, list[float], list[str]]:
    """Build exact DST-aware bucket boundaries `[start_ts, end_ts]` and labels in local time."""
    now_dt = _local_dt(now_ts)
    cfg = RANGE_CONFIGS[rng]
    nb = cfg["buckets"]

    _lt = time.localtime
    if rng == "1h":
        now_min_ts = now_dt.replace(second=0, microsecond=0).timestamp()
        start_ts = now_min_ts - nb * 60.0
        end_ts = now_min_ts + 60.0
        nb_1h = max(nb, math.ceil((end_ts - start_ts) / 60.0))
        starts = [start_ts + i * 60.0 for i in range(nb_1h)]
        labels = [f"{t.tm_hour:02d}:{t.tm_min:02d}" for t in (_lt(s) for s in starts)]
        return start_ts, end_ts, starts, labels

    if rng == "today":
        start_ts = _local_midnight(now_dt.date()).timestamp()
        floored_min = (now_dt.minute // 10) * 10
        end_dt = now_dt.replace(minute=floored_min, second=0, microsecond=0) + timedelta(minutes=10)
        end_ts = end_dt.timestamp()
        today_nb = max(1, math.ceil((end_ts - start_ts) / 600.0))
        starts = [start_ts + i * 600.0 for i in range(today_nb)]
        labels = [f"{t.tm_hour:02d}:{t.tm_min:02d}" for t in (_lt(s) for s in starts)]
        return start_ts, end_ts, starts, labels

    if rng == "1d":
        now_min_ts = now_dt.replace(second=0, microsecond=0).timestamp()
        start_ts = now_min_ts - nb * 600.0
        floored_min = (now_dt.minute // 10) * 10
        end_dt = now_dt.replace(minute=floored_min, second=0, microsecond=0) + timedelta(minutes=10)
        end_ts = end_dt.timestamp()
        gs_dt = _local_dt(start_ts)
        gs_min = (gs_dt.minute // 10) * 10
        grid_start_ts = gs_dt.replace(minute=gs_min, second=0, microsecond=0).timestamp()
        nb_1d = max(nb, math.ceil((end_ts - grid_start_ts) / 600.0))
        starts = [grid_start_ts + i * 600.0 for i in range(nb_1d)]
        labels = [f"{t.tm_hour:02d}:{t.tm_min:02d}" for t in (_lt(s) for s in starts)]
        return start_ts, end_ts, starts, labels

    today = now_dt.date()
    start_day = today - timedelta(days=nb - 1)
    end_day = today + timedelta(days=1)
    starts = [_local_midnight(start_day + timedelta(days=i)).timestamp() for i in range(nb)]
    end_ts = _local_midnight(end_day).timestamp()
    labels = [(start_day + timedelta(days=i)).strftime("%m/%d") for i in range(nb)]
    return starts[0], end_ts, starts, labels


def _percentile_sorted(s: list[float], pct: float) -> float:
    n = len(s)
    if n == 0:
        return 0.0
    k = (n - 1) * pct
    f = int(k)
    c = f if k == f else f + 1
    if f == c:
        return s[f]
    return s[f] * (c - k) + s[c] * (k - f)


def _median_sorted(s: list[float]) -> float:
    n = len(s)
    mid = n >> 1
    if n & 1:
        return float(s[mid])
    return (s[mid - 1] + s[mid]) * 0.5


def _percentile(vals: list[float], pct: float) -> float:
    if not vals:
        return 0.0
    return _percentile_sorted(sorted(vals), pct)


def _is_retry_row(row: dict[str, Any]) -> bool:
    """Return True if a call event represents a retried or errored attempt."""
    return bool(row.get("is_retry") or row.get("is_error") or int(row.get("retry_count") or 0) > 0)


def _call_tps_parts(row: dict[str, Any]) -> tuple[int, int, float, float | None, float]:
    """Return `(vis_out, total_out, dur_sec, raw_decode_sec, e2e_tps)` for measured calls.

    Returns `(0, 0, 0.0, None, 0.0)` when `duration_sec` was NOT reliably measured
    (e.g., final reply followed by human idle gap) so throughput aggregates stay honest!
    `decode_sec` semantics for native-timing rows:
      - `> 0.0`: exact native decode duration (seconds)
      - `== 0.0`: explicitly suppressed (e.g. noisy/buffered short decode; keep TTFT, skip OTPS)
      - `None`: fallback to `duration_sec - ttft_sec` (e.g. Codex/Pi/OMP native timestamps)
    """
    cached = row.get("_tps")
    if cached is not None:
        return cached
    out = int(row["output_tokens"])
    reas = int(row["reasoning_tokens"])
    dur = row["duration_sec"]
    ttft = row["ttft_sec"]
    has_native = bool(row["has_native_timing"])

    if out <= 0 or dur is None or (dur <= 0.35 and not (row.get("platform") in ("Grok Build", "DSH") and dur > 0)):
        res = (0, 0, 0.0, None, 0.0)
        row["_tps"] = res
        return res

    dur_f = float(dur)
    e2e = out / dur_f
    if e2e > 800.0:
        res = (0, 0, 0.0, None, 0.0)
        row["_tps"] = res
        return res

    vis_out = max(0, out - reas)
    raw_dec: float | None = None
    if has_native:
        dec_col = row.get("decode_sec")
        if dec_col is not None:
            dec_f = float(dec_col)
            if dec_f > 0.0 and (out / dec_f) <= 800.0:
                raw_dec = dec_f
        elif row.get("platform") not in ("Grok Build", "DSH") and ttft is not None and dur_f > float(ttft) + 0.15:
            cand_dec = dur_f - float(ttft)
            if (out / cand_dec) <= 1500.0:
                raw_dec = cand_dec
    res = (vis_out, out, dur_f, raw_dec, round(e2e, 1))
    row["_tps"] = res
    return res


def _compute_stratified_cache_speedup(
    hi_by_mod: dict[tuple[str, str], list[float]],
    lo_by_mod: dict[tuple[str, str], list[float]],
    metric: str,
) -> dict[str, Any] | None:
    """Compute same-model stratified P50 cache speedup weighted by per-model sample volume (avoids Simpson's paradox)."""
    w_hi = 0.0
    w_lo = 0.0
    w_sum = 0.0
    hi_n_sum = 0
    lo_n_sum = 0
    matched_models = 0
    for mk, hi_vals in hi_by_mod.items():
        lo_vals = lo_by_mod.get(mk)
        if not lo_vals or len(hi_vals) < 3 or len(lo_vals) < 3:
            continue
        hi_vals.sort()
        lo_vals.sort()
        hp = _percentile_sorted(hi_vals, 0.5)
        lp = _percentile_sorted(lo_vals, 0.5)
        nh = len(hi_vals)
        nl = len(lo_vals)
        w = float(nh + nl)
        w_hi += hp * w
        w_lo += lp * w
        w_sum += w
        hi_n_sum += nh
        lo_n_sum += nl
        matched_models += 1
    if w_sum <= 0.0 or matched_models == 0:
        return None
    return {
        "metric": metric,
        "hiP50": round(w_hi / w_sum, 2),
        "loP50": round(w_lo / w_sum, 2),
        "hiN": hi_n_sum,
        "loN": lo_n_sum,
        "stratified": matched_models > 1,
        "modelCount": matched_models,
    }


def _compute_rate_and_latency_stats(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute purely measured TPM/RPM, latency percentiles (P50/P95), and same-model stratified cache speedup."""
    if not rows:
        return {
            "activeMins": 0,
            "rpmAvg": 0.0,
            "rpmPeak": 0,
            "tpmAvgK": 0.0,
            "tpmPeakK": 0.0,
            "durP50": None,
            "durP95": None,
            "durN": 0,
            "ttftP50": None,
            "ttftP95": None,
            "ttftN": 0,
            "cacheSpeedup": None,
        }
    min_calls: dict[int, int] = defaultdict(int)
    min_toks: dict[int, int] = defaultdict(int)
    durs: list[float] = []
    ttfts: list[float] = []
    hi_durs_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    lo_durs_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    hi_ttfts_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    lo_ttfts_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)

    for r in rows:
        mb = int(float(r["ts"]) // 60.0)
        min_calls[mb] += 1
        min_toks[mb] += int(r["total_tokens"])
        _, _, d, _, _ = _call_tps_parts(r)
        # Exclude retried/errored turns from aggregate TTFT stats so RPC retry backoff
        # never pollutes clean model TTFT P50/P95 or cache-hit speedup comparisons.
        t_val = (
            float(r["ttft_sec"])
            if (r.get("ttft_sec") is not None and not _is_retry_row(r))
            else None
        )
        if t_val is not None:
            ttfts.append(t_val)
        if d > 0:
            durs.append(d)
            in_t = int(r["total_input"])
            if in_t >= 10_000:
                mk = (str(r.get("platform") or ""), str(r.get("model_display") or r.get("model_raw") or ""))
                cr_ratio = int(r["cache_read"]) / in_t
                if cr_ratio >= 0.80:
                    hi_durs_by_mod[mk].append(d)
                    if t_val is not None:
                        hi_ttfts_by_mod[mk].append(t_val)
                elif cr_ratio < 0.50:
                    lo_durs_by_mod[mk].append(d)
                    if t_val is not None:
                        lo_ttfts_by_mod[mk].append(t_val)

    active_mins = len(min_calls)
    tot_tok = sum(min_toks.values())
    rpm_avg = round(len(rows) / active_mins, 1) if active_mins > 0 else 0.0
    rpm_peak = max(min_calls.values()) if min_calls else 0
    tpm_avg_k = round((tot_tok / active_mins) / 1000.0, 1) if active_mins > 0 else 0.0
    tpm_peak_k = round(max(min_toks.values()) / 1000.0, 1) if min_toks else 0.0

    cache_speedup = _compute_stratified_cache_speedup(hi_ttfts_by_mod, lo_ttfts_by_mod, "ttft")
    if cache_speedup is None:
        cache_speedup = _compute_stratified_cache_speedup(hi_durs_by_mod, lo_durs_by_mod, "dur")

    if durs:
        durs.sort()
        dur_p50: float | None = round(_percentile_sorted(durs, 0.5), 2)
        dur_p95: float | None = round(_percentile_sorted(durs, 0.95), 2)
    else:
        dur_p50 = None
        dur_p95 = None

    if ttfts:
        ttfts.sort()
        ttft_p50: float | None = round(_percentile_sorted(ttfts, 0.5), 2)
        ttft_p95: float | None = round(_percentile_sorted(ttfts, 0.95), 2)
    else:
        ttft_p50 = None
        ttft_p95 = None

    return {
        "activeMins": active_mins,
        "rpmAvg": rpm_avg,
        "rpmPeak": rpm_peak,
        "tpmAvgK": tpm_avg_k,
        "tpmPeakK": tpm_peak_k,
        "durP50": dur_p50,
        "durP95": dur_p95,
        "durN": len(durs),
        "ttftP50": ttft_p50,
        "ttftP95": ttft_p95,
        "ttftN": len(ttfts),
        "cacheSpeedup": cache_speedup,
    }


def _fmt_short_and_full_dt(ts: float, now_year: int) -> tuple[str, str]:
    """Format `(short_dt, full_dt)` in a single DST-aware C `localtime()` call."""
    if ts <= 0:
        return "—", "—"
    lt = time.localtime(ts)
    yr = lt.tm_year
    mo = lt.tm_mon
    dy = lt.tm_mday
    hr = lt.tm_hour
    mi = lt.tm_min
    short_s = (
        f"{yr:04d}/{mo:02d}/{dy:02d} {hr:02d}:{mi:02d}"
        if yr != now_year
        else f"{mo:02d}/{dy:02d} {hr:02d}:{mi:02d}"
    )
    full_s = f"{yr:04d}-{mo:02d}-{dy:02d} {hr:02d}:{mi:02d}:{lt.tm_sec:02d}"
    return short_s, full_s


def _fmt_short_dt(ts: float, now_ts: float, now_year: int | None = None) -> str:
    """Format timestamp unambiguously with full date: `MM/DD HH:MM` (or `YYYY/MM/DD HH:MM` across years)."""
    if ts <= 0:
        return "—"
    lt = time.localtime(ts)
    ny = now_year if now_year is not None else time.localtime(now_ts).tm_year
    if lt.tm_year != ny:
        return f"{lt.tm_year:04d}/{lt.tm_mon:02d}/{lt.tm_mday:02d} {lt.tm_hour:02d}:{lt.tm_min:02d}"
    return f"{lt.tm_mon:02d}/{lt.tm_mday:02d} {lt.tm_hour:02d}:{lt.tm_min:02d}"


def _fmt_turn_ts(ts: float, now_ts: float, now_year: int | None = None) -> str:
    """Format per-turn timestamp cleanly: `MM/DD HH:MM:SS` (or `YYYY/MM/DD HH:MM:SS` across years)."""
    if ts <= 0:
        return ""
    lt = time.localtime(ts)
    ny = now_year if now_year is not None else time.localtime(now_ts).tm_year
    if lt.tm_year != ny:
        return f"{lt.tm_year:04d}/{lt.tm_mon:02d}/{lt.tm_mday:02d} {lt.tm_hour:02d}:{lt.tm_min:02d}:{lt.tm_sec:02d}"
    return f"{lt.tm_mon:02d}/{lt.tm_mday:02d} {lt.tm_hour:02d}:{lt.tm_min:02d}:{lt.tm_sec:02d}"


def _fmt_full_dt(ts: float) -> str:
    if ts <= 0:
        return "—"
    lt = time.localtime(ts)
    return f"{lt.tm_year:04d}-{lt.tm_mon:02d}-{lt.tm_mday:02d} {lt.tm_hour:02d}:{lt.tm_min:02d}:{lt.tm_sec:02d}"


def _dom_id(prefix: str, raw_sid: str) -> str:
    """Build collision-free, colon-free, HTML-safe DOM identifier for a session."""
    digest = hashlib.sha1(raw_sid.encode("utf-8", errors="replace")).hexdigest()[:12]
    return f"{prefix}-{digest}"


def _estimate_ttft_otps_pts(pts: list[tuple[int, float]]) -> dict[str, Any] | None:
    """Core quantile-binned Theil-Sen regression on pre-validated `(output_tokens, duration_sec)` pairs."""
    n_pts = len(pts)
    if n_pts < 20:
        return None

    pts_s = sorted(pts, key=_ITEM0)
    nb = min(8, max(4, n_pts // 10))
    bins: list[tuple[float, float]] = []
    sz = n_pts / nb
    for i in range(nb):
        sl = pts_s[int(i * sz) : int((i + 1) * sz)]
        sln = len(sl)
        if sln >= 3:
            mid = sln >> 1
            bx = float(sl[mid][0]) if (sln & 1) else (sl[mid - 1][0] + sl[mid][0]) * 0.5
            ys = [x[1] for x in sl]
            ys.sort()
            bins.append((bx, _median_sorted(ys)))
    n_bins = len(bins)
    if n_bins < 4 or (bins[-1][0] - bins[0][0]) < 150:
        return None

    slopes: list[float] = []
    for i in range(n_bins):
        xi, yi = bins[i]
        for j in range(i + 1, n_bins):
            dx = bins[j][0] - xi
            if dx >= 80:
                slopes.append((bins[j][1] - yi) / dx)
    if not slopes:
        return None
    slopes.sort()
    slope = _median_sorted(slopes)
    if slope <= 1.0 / 1200.0 or slope >= 1.0 / 5.0:
        return None

    intercepts = [d - slope * o for o, d in bins]
    intercepts.sort()
    ttft = _median_sorted(intercepts)
    otps = 1.0 / slope
    if not (0.10 <= ttft <= 120.0):
        return None

    mx = sum(x for x, _ in bins) / n_bins
    my = sum(y for _, y in bins) / n_bins
    num = 0.0
    dx2 = 0.0
    dy2 = 0.0
    for x, y in bins:
        ux = x - mx
        uy = y - my
        num += ux * uy
        dx2 += ux * ux
        dy2 += uy * uy
    den = math.sqrt(dx2 * dy2)
    r_val = num / den if den > 0 else 0.0
    if r_val < 0.80:
        return None
    return {
        "ttft": round(ttft, 2),
        "otps": round(otps, 1),
        "r": round(r_val, 3),
        "n": n_pts,
    }


def _extract_fit_pts_t(rows: list[tuple[Any, ...]]) -> list[tuple[int, float]]:
    """Extract valid `(output_tokens, duration_sec)` regression points from enriched call tuples."""
    pts: list[tuple[int, float]] = []
    append = pts.append
    for r in rows:
        if r[_I_IS_RETRY_EFF]:
            continue
        d = r[_I_DUR]
        o = r[_I_OUT]
        if d is not None and 1.0 <= d <= 180.0 and o >= 20 and (o / d) <= 800.0:
            append((o, float(d)))
    return pts


def estimate_ttft_otps(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Estimate fixed latency (TTFT) & marginal decode rate (OTPS) via robust
    quantile-binned Theil-Sen regression on `dur_sec = TTFT + output_tokens / OTPS`.

    Returns `None` unless sample size >= 20, output spread >= 150 tok, and linear
    correlation across quantile medians r >= 0.80 — guaranteeing honest estimates.
    """
    pts: list[tuple[int, float]] = []
    for r in rows:
        if _is_retry_row(r):
            continue
        d = r.get("duration_sec")
        o = int(r.get("output_tokens") or 0)
        if d is not None and 1.0 <= float(d) <= 180.0 and o >= 20 and (o / float(d)) <= 800.0:
            pts.append((o, float(d)))
    return _estimate_ttft_otps_pts(pts)


def _aggregate_tps(rows: list[dict[str, Any]]) -> tuple[float, float, float | None]:
    """Compute true TIME-WEIGHTED throughput `(vis_tps, e2e_tps, raw_otps_or_none)`.

    True throughput = sum(tokens) / sum(duration_sec) across measured calls,
    eliminating the quadratic burst-weighting distortion of `sum((out/dur)*out)/sum(out)`.
    """
    vis_tok_sum = 0
    e2e_tok_sum = 0
    dur_sum = 0.0
    raw_tok_sum = 0
    raw_dur_sum = 0.0
    for r in rows:
        vo, to, d, rd, _ = _call_tps_parts(r)
        if d > 0:
            vis_tok_sum += vo
            e2e_tok_sum += to
            dur_sum += d
            if rd is not None and rd > 0:
                raw_tok_sum += to
                raw_dur_sum += rd
    vis_tps = round(vis_tok_sum / dur_sum, 1) if dur_sum > 0 else 0.0
    e2e_tps = round(e2e_tok_sum / dur_sum, 1) if dur_sum > 0 else 0.0
    raw_tps = round(raw_tok_sum / raw_dur_sum, 1) if raw_dur_sum > 0 else None
    return vis_tps, e2e_tps, raw_tps


def _rolling_window_fit(
    key: tuple[str, str],
    rolling_pool: dict[tuple[str, str], tuple[list[float], list[dict[str, Any]]]],
    center_ts: float,
    half_window_sec: float,
    memo: dict[tuple[tuple[str, str], int, int], dict[str, Any] | None],
) -> dict[str, Any] | None:
    """Compute a memoized sliding-window Theil-Sen fit around `center_ts` in O(log N)."""
    entry = rolling_pool.get(key)
    if not entry:
        return None
    ts_arr, rows_arr = entry
    n = len(ts_arr)
    if n < 20:
        return None
    lo = bisect_left(ts_arr, center_ts - half_window_sec)
    hi = bisect_right(ts_arr, center_ts + half_window_sec)
    if (hi - lo) < 20:
        # Expand symmetrically up to 3x window (capped at 7d) to capture nearby temporal regime
        wide = min(7 * 86400.0, max(half_window_sec * 3.0, 6 * 3600.0))
        lo = bisect_left(ts_arr, center_ts - wide)
        hi = bisect_right(ts_arr, center_ts + wide)
    if (hi - lo) < 20:
        return None
    mkey = (key, lo, hi)
    if mkey in memo:
        return memo[mkey]
    fit = estimate_ttft_otps(rows_arr[lo:hi])
    if fit is not None:
        fit["horizon"] = "rolling"
    memo[mkey] = fit
    return fit


def _compute_bucket_otps(
    brows: list[dict[str, Any]],
    fit_map: dict[tuple[str, str], dict[str, Any] | None],
    *,
    allow_local_fit: bool = True,
    rolling_pool: dict[tuple[str, str], tuple[list[float], list[dict[str, Any]]]] | None = None,
    center_ts: float | None = None,
    half_window_sec: float = 0.0,
    rolling_memo: dict[tuple[tuple[str, str], int, int], dict[str, Any] | None] | None = None,
    neighbor_rows_by_key: dict[tuple[str, str], list[dict[str, Any]]] | None = None,
) -> tuple[float | None, bool]:
    """Compute time-weighted OTPS for a bucket (native first, else dynamic rolling/recency regression).

    Guarantees `OTPS >= E2E` whenever both are defined in the bucket.
    Returns `(otps_or_none, is_estimated)`.
    """
    if not brows:
        return None, False
    bm: dict[tuple[str, str], list[tuple[dict[str, Any], int, float, float | None]]] = defaultdict(list)
    tot_e2e_tok = 0
    tot_e2e_dur = 0.0
    for r in brows:
        _, to, d, rd, _ = _call_tps_parts(r)
        if d > 0:
            bm[(str(r["platform"]), str(r["model_display"]))].append((r, to, d, rd))
            tot_e2e_tok += to
            tot_e2e_dur += d
    if not bm:
        return None, False

    tot_tok = 0.0
    tot_dec = 0.0
    est_tok = 0.0
    memo = rolling_memo if rolling_memo is not None else {}
    for key, items in bm.items():
        nat = [(to, rd) for _, to, _, rd in items if rd is not None and rd > 0]
        if nat:
            tot_tok += sum(x[0] for x in nat)
            tot_dec += sum(x[1] for x in nat)
            continue
        # Never fabricate a synthetic regression OTPS for native-timing rows whose decode_sec
        # was intentionally suppressed (e.g. single-chunk / buffered tail flush).
        non_nat = [x for x in items if not x[0].get("has_native_timing")]
        if not non_nat:
            continue
        bfit = estimate_ttft_otps([x[0] for x in non_nat]) if (allow_local_fit and len(non_nat) >= 20) else None
        if bfit is not None:
            m_tok = sum(x[1] for x in non_nat)
            tot_tok += m_tok
            est_tok += m_tok
            tot_dec += m_tok / float(bfit["otps"])
            continue
        # Dynamic sliding-window / neighbor-slot regression (strictly >=20 samples, r>=0.80)
        rfit: dict[str, Any] | None = None
        if allow_local_fit and neighbor_rows_by_key is not None:
            nrows = neighbor_rows_by_key.get(key)
            if nrows and len(nrows) >= 20:
                rfit = estimate_ttft_otps(nrows)
        if rfit is None and allow_local_fit and rolling_pool is not None and center_ts is not None and half_window_sec > 0:
            rfit = _rolling_window_fit(key, rolling_pool, center_ts, half_window_sec, memo)
        if rfit is not None:
            m_tok = sum(x[1] for x in non_nat)
            tot_tok += m_tok
            est_tok += m_tok
            tot_dec += m_tok / float(rfit["otps"])
            continue
        # For window/model/session rollup cards (`allow_local_fit=False`), use the validated
        # regression baseline directly without synthetic per-call `[0.65x, 1.65x]` clamping.
        # For sparse time-series/heatmap/length buckets (`allow_local_fit=True`), leave OTPS
        # blank (`None`) when no local or rolling regression has sufficient sample support.
        if not allow_local_fit:
            wfit = fit_map.get(key)
            if wfit is not None:
                m_tok = sum(x[1] for x in non_nat)
                tot_tok += m_tok
                est_tok += m_tok
                tot_dec += m_tok / float(wfit["otps"])

    if tot_dec <= 0:
        return None, False
    otps_val = round(tot_tok / tot_dec, 1)
    if tot_e2e_dur > 0:
        e2e_val = round(tot_e2e_tok / tot_e2e_dur, 1)
        if otps_val < e2e_val:
            otps_val = e2e_val
    is_est = est_tok > 0 and (tot_tok <= 0 or (est_tok / tot_tok) >= 0.10)
    return otps_val, is_est


def _build_annual_activity(
    store: TelemetryStore,
    client_filter: str,
    now_ts: float,
    *,
    con: sqlite3.Connection | None = None,
    pinned_rev: int | None = None,
    pinned_db_gen: int | None = None,
    deferred: list[tuple[Callable, tuple]] | None = None,
    deferred_dims: tuple[int, dict[str, int]] | None = None,
    defer_cache_put: list[tuple[tuple[Any, ...], tuple[list[dict[str, Any]], list[dict[str, Any]], bool]]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Build real 52-week Sunday-aligned annual token heatmap ending strictly on today (zero future dates)."""
    today = _local_dt(now_ts).date()
    cur_rev, _, cur_db_gen = _read_store_state(store)
    rev_use = int(pinned_rev) if pinned_rev is not None else cur_rev
    db_gen_use = int(pinned_db_gen) if pinned_db_gen is not None else cur_db_gen
    # Scope assembled annual activity cache key by client revision so native-only writes preserve T3 annual grid!
    client_revs_map = getattr(store, "client_revisions", None)
    if pinned_rev is None and isinstance(client_revs_map, dict) and client_filter in client_revs_map:
        cli_rev_use = max(int(getattr(store, "_dim_rev_floor", 0)), int(client_revs_map[client_filter]))
    else:
        cli_rev_use = rev_use
    today_iso = today.isoformat()
    cache_key: tuple[Any, ...] = (
        cli_rev_use,
        client_filter,
        today_iso,
        store.codex_hist_file_sig() if client_filter != "t3" else (),
        store.claude_hist_file_sig() if client_filter != "t3" else (),
    )
    cached_ann = store.get_cached_annual_activity(cache_key)
    if cached_ann is not None:
        return cached_ann

    days_since_sun = (today.weekday() + 1) % 7
    this_sun = today - timedelta(days=days_since_sun)
    grid_start = this_sun - timedelta(days=51 * 7)
    total_days = (today - grid_start).days + 1

    start_epoch = _local_midnight(grid_start).timestamp()
    end_epoch = _local_midnight(today + timedelta(days=1)).timestamp()

    # Platform-scoped daily SQL cache: when 1 platform updates, re-query ONLY that platform instead of all 4!
    pf_revs_map = getattr(store, "platform_revisions", None)
    db_epoch_cur = int(getattr(store, "db_epoch", 0))
    if deferred_dims is not None:
        db_epoch_cur, pf_revs_map = deferred_dims
    get_pf_sql = getattr(store, "get_cached_annual_pf_sql", None)
    put_pf_sql = getattr(store, "put_cached_annual_pf_sql", None)
    use_pf_sql_cache = (
        isinstance(pf_revs_map, dict)
        and callable(get_pf_sql)
        and callable(put_pf_sql)
    )
    all_pf_ids = [h["id"] for h in HARNESS_REGISTRY]
    by_day_pf: dict[tuple[int, int, int], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    missing_pfs: list[str] = []
    if use_pf_sql_cache:
        for pf_id in all_pf_ids:
            pf_rev_i = int(pf_revs_map.get(pf_id, 0))
            hit_pf = get_pf_sql((pf_id, client_filter, today_iso, db_epoch_cur, pf_rev_i))
            if hit_pf is not None:
                for dk, tok_v in hit_pf.items():
                    if tok_v:
                        by_day_pf[dk][pf_id] += tok_v
            else:
                missing_pfs.append(pf_id)

    get_cdx_sids = getattr(store, "get_cached_codex_sids", None)
    put_cdx_sids = getattr(store, "put_cached_codex_sids", None)
    cdx_rev_cur = int(pf_revs_map.get("Codex", rev_use)) if isinstance(pf_revs_map, dict) else rev_use
    codex_sids: set[str] | None = None
    if client_filter == "t3":
        codex_sids = set()
    elif callable(get_cdx_sids):
        codex_sids = get_cdx_sids(cdx_rev_cur, db_epoch_cur)

    need_sql = (not use_pf_sql_cache) or bool(missing_pfs) or (codex_sids is None)
    if need_sql:
        own_con = con is None
        if con is None:
            con = store._connect(readonly=True)
        try:
            if not use_pf_sql_cache or len(missing_pfs) == len(all_pf_ids):
                sql = (
                    "SELECT date(ts, 'unixepoch', 'localtime') AS d_iso, platform, SUM(total_tokens) AS tot "
                    "FROM calls WHERE ts >= ? AND ts < ?"
                )
                params: list[Any] = [start_epoch, end_epoch]
                if client_filter in ("native", "t3"):
                    sql += " AND client = ?"
                    params.append(client_filter)
                sql += " GROUP BY d_iso, platform"
                for r in con.execute(sql, params).fetchall():
                    d_iso = r[0]
                    if not d_iso:
                        continue
                    try:
                        dt = date.fromisoformat(str(d_iso))
                    except ValueError:
                        continue
                    if dt <= today:
                        by_day_pf[(dt.year, dt.month, dt.day)][str(r[1])] += int(r[2] or 0)
                if use_pf_sql_cache:
                    for pf_id in missing_pfs:
                        pf_key = (pf_id, client_filter, today_iso, db_epoch_cur, pf_revs_map.get(pf_id, 0))
                        days = {day: values[pf_id] for day, values in by_day_pf.items() if pf_id in values}
                        if deferred is not None:
                            deferred.append((put_pf_sql, (pf_key, days)))
                        elif pinned_rev is None:
                            put_pf_sql(pf_key, days)
            elif missing_pfs:
                for pf_id in missing_pfs:
                    pf_rev_i = int(pf_revs_map.get(pf_id, 0))
                    pf_days: dict[tuple[int, int, int], int] = {}
                    if client_filter in ("native", "t3"):
                        q_rows = con.execute(
                            "SELECT date(ts, 'unixepoch', 'localtime') AS d_iso, SUM(total_tokens) AS tot "
                            "FROM calls WHERE platform = ? AND client = ? AND ts >= ? AND ts < ? "
                            "GROUP BY d_iso",
                            (pf_id, client_filter, start_epoch, end_epoch),
                        ).fetchall()
                    else:
                        q_rows = con.execute(
                            "SELECT date(ts, 'unixepoch', 'localtime') AS d_iso, SUM(total_tokens) AS tot "
                            "FROM calls WHERE platform = ? AND ts >= ? AND ts < ? "
                            "GROUP BY d_iso",
                            (pf_id, start_epoch, end_epoch),
                        ).fetchall()
                    for r in q_rows:
                        d_iso = r[0]
                        if not d_iso:
                            continue
                        try:
                            dt = date.fromisoformat(str(d_iso))
                        except ValueError:
                            continue
                        if dt <= today:
                            dk = (dt.year, dt.month, dt.day)
                            tv = int(r[1] or 0)
                            pf_days[dk] = pf_days.get(dk, 0) + tv
                            by_day_pf[dk][pf_id] += tv
                    pf_key = (pf_id, client_filter, today_iso, db_epoch_cur, pf_rev_i)
                    if deferred is not None:
                        deferred.append((put_pf_sql, (pf_key, pf_days)))
                    elif pinned_rev is None:
                        put_pf_sql(pf_key, pf_days)
            if codex_sids is None:
                codex_sids = {
                    str(r[0])
                    for r in con.execute("SELECT DISTINCT session_id FROM calls WHERE platform = 'Codex'")
                }
                if deferred is not None and callable(put_cdx_sids):
                    deferred.append((put_cdx_sids, (cdx_rev_cur, db_epoch_cur, codex_sids)))
                elif pinned_rev is None and callable(put_cdx_sids):
                    put_cdx_sids(cdx_rev_cur, db_epoch_cur, codex_sids)
        finally:
            if own_con:
                con.close()
    assert codex_sids is not None

    # Merge pruned historical Codex threads (state_5.sqlite) & Claude Code history (stats-cache.json) when viewing all/native
    has_pruned_history = False
    if client_filter != "t3":
        hist_daily = store.get_codex_historical_daily_tokens(codex_sids)
        for day_key, tok in hist_daily.items():
            if tok > 0:
                by_day_pf[day_key]["Codex"] += tok
                has_pruned_history = True
        existing_claude_days = {
            dk for dk, pf_map in by_day_pf.items() if pf_map.get("Claude Code", 0) > 0
        }
        claude_hist = store.get_claude_historical_daily_tokens()
        for day_key, tok in claude_hist.items():
            if day_key not in existing_claude_days and tok > 0:
                d_cand = date(day_key[0], day_key[1], day_key[2])
                if grid_start <= d_cand <= today:
                    by_day_pf[day_key]["Claude Code"] += tok
                    has_pruned_history = True

    act_days: list[dict[str, Any]] = []
    month_cols: list[dict[str, Any]] = []
    seen_months: set[tuple[int, int]] = set()
    for idx in range(total_days):
        d = grid_start + timedelta(days=idx)
        w = idx // 7
        dow = idx % 7
        if (d.year, d.month) not in seen_months and (d.day <= 7 or idx == 0):
            seen_months.add((d.year, d.month))
            month_cols.append({"col": w, "label": f"{d.month}月"})
        pf_tok = by_day_pf.get((d.year, d.month, d.day), {})
        by_pf = {
            h["id"]: round(pf_tok.get(h["id"], 0) / 1_000_000.0, 3)
            for h in HARNESS_REGISTRY
        }
        act_days.append(
            {
                "w": w,
                "d": dow,
                "idx": idx,
                "m": d.month,
                "day": d.day,
                "iso": d.isoformat(),
                "lbl": f"{d.year}/{d.month}月{d.day}日" if d.year != today.year else f"{d.month}月{d.day}日",
                "byPf": by_pf,
            }
        )
    if len(month_cols) > 12:
        month_cols = month_cols[-12:]
    result = (act_days, month_cols, has_pruned_history)
    if defer_cache_put is not None:
        defer_cache_put.append((cache_key, result))
    else:
        after_rev, _, after_db_gen = _read_store_state(store)
        if after_rev == rev_use and after_db_gen == db_gen_use:
            _put_cached_annual_activity_safe(
                store,
                cache_key,
                result,
                expected_rev=rev_use,
                expected_db_gen=db_gen_use,
            )
    return result


def _pick_codex_w7_slot(rl: dict[str, Any]) -> dict[str, Any]:
    """Select the 7-day quota slot (`window_minutes >= 1440`) from Codex `rate_limits`."""
    pri = rl.get("primary") if isinstance(rl.get("primary"), dict) else None
    sec = rl.get("secondary") if isinstance(rl.get("secondary"), dict) else None
    for slot in (pri, sec):
        if slot is None:
            continue
        try:
            wm = float(slot.get("window_minutes") or 0)
        except (TypeError, ValueError):
            wm = 0.0
        if wm >= 1440.0:
            return slot
    return pri or sec or {}


def _calibrate_skydive_from_store(
    store: TelemetryStore,
    sky_7d: dict[str, Any],
    q_start: float,
    now_ts: float,
    target_resets_at: float | None,
    con: sqlite3.Connection | None = None,
) -> dict[str, Any] | None:
    """Query current-cycle Codex `rate_limits` snapshots + call tokens to calibrate Skydive `%/h`."""
    runs = sky_7d.get("runs") or []
    if not runs:
        return None
    own_con: sqlite3.Connection | None = None
    c = con
    try:
        if c is None:
            own_con = store._connect(readonly=True)
            c = own_con
        rl_rows = c.execute(
            """
            SELECT rate_limit_ts, rate_limit_json FROM indexed_files
            WHERE platform = 'Codex' AND rate_limit_json IS NOT NULL
              AND rate_limit_ts >= ? AND rate_limit_ts <= ?
            ORDER BY rate_limit_ts ASC
            """,
            (q_start - 3600.0, now_ts + 3600.0),
        ).fetchall()
        rl_snaps: list[tuple[float, float]] = []
        for row in rl_rows:
            ts_v = row[0]
            raw_j = row[1]
            if ts_v is None or not raw_j:
                continue
            try:
                rl_obj = json.loads(raw_j)
                if not isinstance(rl_obj, dict):
                    continue
                slot = _pick_codex_w7_slot(rl_obj)
                used_raw = slot.get("used_percent")
                if used_raw is None or isinstance(used_raw, bool):
                    continue
                if target_resets_at is not None and slot.get("resets_at") is not None:
                    r_at = parse_ts(slot.get("resets_at"))
                    if r_at > 0.0 and abs(r_at - target_resets_at) > 120.0:
                        continue
                rl_snaps.append((float(ts_v), float(used_raw)))
            except Exception:
                continue
        if len(rl_snaps) < 2:
            return None
        t_lo = min(s[0] for s in rl_snaps) - 60.0
        t_hi = max(s[0] for s in rl_snaps) + 60.0
        call_rows = c.execute(
            """
            SELECT ts, total_tokens FROM calls
            WHERE platform = 'Codex' AND ts >= ? AND ts <= ?
            ORDER BY ts ASC
            """,
            (t_lo, t_hi),
        ).fetchall()
        cdx_calls = [(float(r[0]), int(r[1] or 0)) for r in call_rows if r[0] is not None]
        return calibrate_skydive_burn_rate(runs, rl_snaps, cdx_calls)
    except Exception:
        return None
    finally:
        if own_con is not None:
            try:
                own_con.close()
            except Exception:
                pass


def _build_quotas(
    store: TelemetryStore,
    installed: dict[str, bool],
    now_ts: float,
    con: sqlite3.Connection | None = None,
) -> tuple[list[dict[str, Any]], float]:
    """Assemble live local + cached official subscription quota columns."""
    cols: list[QuotaColumn] = []
    latest_sync_ts = 0.0

    if installed.get("Antigravity"):
        agy_cols, agy_ts = load_cached_agy_quota(store.quota_cache_path, now_ts=now_ts)
        if agy_cols:
            cols.extend(agy_cols)
            latest_sync_ts = max(latest_sync_ts, agy_ts)
        else:
            cols.append(
                QuotaColumn(
                    id="agy-gemini",
                    platform="Antigravity",
                    label="AGY · 订阅池",
                    plan="需 agy CLI",
                    source="需先安装官方 agy CLI，再点击右上「↻ 同步额度」调用 agy usage --json（零后台轮询）",
                    w7d=QuotaWindow(rem=None, est=None, reset="待同步"),
                    w5h=None,
                    can_sync=True,
                    live_local=False,
                    synced_ts=0.0,
                )
            )

    if installed.get("Claude Code"):
        cl_col = load_claude_statusline_quota(store.claude_root, now_ts=now_ts)
        if cl_col:
            cols.append(cl_col)
            latest_sync_ts = max(latest_sync_ts, cl_col.synced_ts or 0.0)

    cdx_skydive_q: dict[str, Any] | None = None
    cdx_expired = False
    cdx_stale = False
    cdx_src = ""
    if installed.get("Codex"):
        jsonl_rl, jsonl_ts = store.get_latest_codex_rate_limits(con=con)
        rpc_rl, rpc_ts = load_cached_codex_quota(store.quota_cache_path)
        rl, rl_ts, cdx_src = select_freshest_codex_rate_limits(jsonl_rl, jsonl_ts, rpc_rl, rpc_ts)
        cdx_col = build_codex_quota_column(rl, rl_ts, now_ts=now_ts, source_kind=cdx_src or "local_jsonl")
        if cdx_col:
            cols.append(cdx_col)
            latest_sync_ts = max(latest_sync_ts, rl_ts)
            cdx_w7_exp, _ = is_codex_rate_limits_expired(rl, now_ts=now_ts)
            cdx_expired, cdx_stale = is_codex_quota_stale(rl, rl_ts, now_ts=now_ts)
            if isinstance(rl, dict):
                w7_slot = _pick_codex_w7_slot(rl)
                try:
                    win_min = float(w7_slot.get("window_minutes") or 10080)
                except (TypeError, ValueError):
                    win_min = 10080.0
                resets_raw = w7_slot.get("resets_at")
                target_resets_at: float | None = None
                if not cdx_w7_exp and resets_raw is not None:
                    r_ts = parse_ts(resets_raw)
                    if r_ts > 0.0:
                        target_resets_at = r_ts
                        q_start = r_ts - win_min * 60.0
                    else:
                        q_start = now_ts - 7.0 * 86400.0
                else:
                    q_start = now_ts - 7.0 * 86400.0
                sky_7d = summarize_skydive_for_window(
                    q_start,
                    now_ts,
                    root=getattr(store, "skydive_root", None),
                    now_ts=now_ts,
                )
                if sky_7d:
                    used_raw = None if cdx_w7_exp else w7_slot.get("used_percent")
                    used_pct = float(used_raw) if (used_raw is not None and not isinstance(used_raw, bool)) else None
                    sky_cal = _calibrate_skydive_from_store(
                        store,
                        sky_7d,
                        q_start,
                        now_ts,
                        target_resets_at,
                        con=con,
                    )
                    cdx_skydive_q = estimate_skydive_quota_share(
                        sky_7d,
                        codex_used_pct=used_pct,
                        plan_type=str(rl.get("plan_type") or ""),
                        calibration=sky_cal,
                        cycle_start_ts=q_start,
                    )

    from .cursor_account import configured, select_freshest_cursor_quota
    from .cursor_hooks import desktop_detected
    needs_login = upgrade_auth = False
    if hasattr(store, "cursor_quota_path"):
        cursor = select_freshest_cursor_quota(store.cursor_quota_path, getattr(store, "t3_cursor_cache_paths", []), now_ts)
        if not cursor and (installed.get("Grok Build") or desktop_detected(getattr(store, "cursor_desktop_roots", []))):
            needs_login = not configured()
            cursor = QuotaColumn("cursor-main", "Grok Build", "Grok Build", "Cursor", "Cursor Dashboard",
                                 w7d=QuotaWindow(None, None, "待登录" if needs_login else "待同步"),
                                 can_sync=True, synced_ts=0.0)
        if cursor:
            upgrade_auth = cursor.live_local and not configured()
            cols.append(cursor)
            latest_sync_ts = max(latest_sync_ts, cursor.synced_ts)
    cols.sort(key=lambda c: (c.platform.lower(), c.label.lower()))
    out = []
    for c in cols:
        d = c.to_dict()
        if c.id == "cursor-main":
            if needs_login:
                d["needsLogin"] = True
            if upgrade_auth:
                d["canUpgradeAuth"] = True
        hmeta = HARNESS_BY_ID[c.platform]
        d["colKey"] = hmeta["colKey"]
        d["txKey"] = hmeta["txKey"]
        d["isEst"] = not c.live_local and (not c.synced_ts or (now_ts - c.synced_ts) > 1800)
        d["syncedAge"] = format_relative_age(c.synced_ts, now_ts=now_ts) if c.synced_ts else ""
        if c.platform == "Codex":
            d["expired"] = cdx_expired
            d["stale"] = cdx_stale
            d["sourceKind"] = cdx_src
            if cdx_skydive_q is not None:
                d["skydive"] = cdx_skydive_q
        else:
            w7_exp = bool(c.w7d and c.w7d.reset_ts and c.w7d.reset_ts > 86400.0 and c.w7d.reset_ts <= now_ts - 120.0)
            w5_exp = bool(c.w5h and c.w5h.reset_ts and c.w5h.reset_ts > 86400.0 and c.w5h.reset_ts <= now_ts - 120.0)
            d["expired"] = bool(w7_exp or w5_exp)
            d["stale"] = bool(d["expired"] or (c.synced_ts and (now_ts - c.synced_ts) >= 86400.0))
        out.append(d)
    return out, latest_sync_ts


def _build_session_gap_bins(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Single-pass 9-bucket turn-interval vs cache-hit curve up to >1h (excluding compactions)."""
    n_b = len(GAP_BUCKETS)
    acc = [[0, 0, 0] for _ in range(n_b)]  # [cnt, gin, gcr]
    hi_bounds = [hi for _, _, hi in GAP_BUCKETS]
    _br = bisect_right
    for r in rows:
        if int(r["turn_index"]) <= 1 or int(r.get("is_compaction") or 0):
            continue
        in_t = int(r["total_input"])
        if in_t <= 0:
            continue
        gs = float(r["gap_sec"])
        gi = _br(hi_bounds, gs)
        if 0 <= gi < n_b:
            _, lo_b, hi_b = GAP_BUCKETS[gi]
            if lo_b <= gs < hi_b:
                cell = acc[gi]
                cell[0] += 1
                cell[1] += in_t
                cell[2] += int(r["cache_read"])
    out: list[dict[str, Any]] = []
    for gi, (bname, _, _) in enumerate(GAP_BUCKETS):
        cnt, gin, gcr = acc[gi]
        val = round((gcr / gin) * 100.0, 1) if (cnt > 0 and gin > 0) else None
        out.append({"b": bname, "val": val, "n": cnt})
    return out


def _classify_cache_miss(
    *,
    turn_index: int,
    is_compaction: bool,
    cur_model: str,
    cur_ts: float,
    stored_gap: float | None,
    is_error: bool,
    is_retry: bool,
    retry_count: int,
    prev_in_sess: tuple[str, float] | None,
) -> tuple[str, float | None]:
    """Attribute a 0% cache-hit call (`cache_read == 0 and total_input > 0`) to its root cause."""
    if turn_index == 1 or (prev_in_sess is None and turn_index <= 1):
        return "new_session", None
    if is_compaction:
        return "compact", None
    prev_model = prev_in_sess[0] if prev_in_sess is not None else None
    if prev_model is not None and prev_model != cur_model:
        return "model_switch", None
    if is_error or is_retry or retry_count > 0:
        return "error_retry", None
    eff_gap: float | None = None
    if prev_in_sess is not None:
        prev_ts = prev_in_sess[1]
        if cur_ts > 0.0 and prev_ts > 0.0 and cur_ts > prev_ts:
            eff_gap = cur_ts - prev_ts
        elif stored_gap is not None and stored_gap > 0.0:
            eff_gap = float(stored_gap)
        elif cur_ts > 0.0 and prev_ts > 0.0 and cur_ts == prev_ts:
            eff_gap = 0.0
    elif stored_gap is not None and stored_gap >= 0.0:
        eff_gap = float(stored_gap)
    if eff_gap is not None and eff_gap >= 300.0:
        return "ttl_expired", round(eff_gap, 1)
    return "short_gap", (round(eff_gap, 1) if eff_gap is not None else None)


def _build_cm_map_for_rows(rows: list[tuple[Any, ...]]) -> dict[int, tuple[str, float | None]]:
    """Compute `(cmr, cmGap)` for every 0%-cache call (`cache_read == 0 and total_input > 0`)."""
    prev_by_sess: dict[tuple[str, str], tuple[str, float]] = {}
    cm_by_id: dict[int, tuple[str, float | None]] = {}
    for r in rows:
        sk = (r[_I_PF], r[_I_SID])
        prev = prev_by_sess.get(sk)
        cur_model = r[_I_MODEL]
        cur_ts = float(r[_I_TS])
        if r[_I_CR] == 0 and r[_I_TIN] > 0:
            cm_by_id[id(r)] = _classify_cache_miss(
                turn_index=int(r[_I_TIDX]),
                is_compaction=bool(r[_I_COMP]),
                cur_model=cur_model,
                cur_ts=cur_ts,
                stored_gap=float(r[_I_GAP]) if r[_I_GAP] is not None else None,
                is_error=bool(r[_I_ERR]),
                is_retry=bool(r[_I_RETRY]),
                retry_count=int(r[_I_RCNT] or 0),
                prev_in_sess=prev,
            )
        prev_by_sess[sk] = (cur_model, cur_ts)
    return cm_by_id


def _record_err_break_bucket(
    buckets: list[dict[str, list[Any]] | None],
    bi: int,
    r: tuple[Any, ...],
) -> None:
    ek = r[_I_ERR_KIND]
    es = r[_I_ERR_SUM]
    if not ek:
        is_ret_only = (r[_I_RETRY] or int(r[_I_RCNT] or 0) > 0) and not r[_I_ERR]
        ek = "retry_recovered" if is_ret_only else "other_error"
    bmap = buckets[bi]
    if bmap is None:
        buckets[bi] = {ek: [1, es]}
    else:
        slot = bmap.get(ek)
        if slot is None:
            bmap[ek] = [1, es]
        else:
            slot[0] += 1
            if not slot[1] and es:
                slot[1] = es


def _format_err_break_bucket(bmap: dict[str, list[Any]] | None) -> list[list[Any]] | None:
    if not bmap:
        return None
    return [
        [k, v[0], v[1]]
        for k, v in sorted(bmap.items(), key=lambda kv: (-kv[1][0], kv[0]))[:4]
    ]


def _record_cm_bucket(
    buckets: list[list[Any] | None],
    bi: int,
    cmr: str,
    cm_gap: float | None,
) -> None:
    slot = buckets[bi]
    if slot is None:
        slot = [{}, None, None, None, None]
        buckets[bi] = slot
    counts = slot[0]
    counts[cmr] = counts.get(cmr, 0) + 1
    if cm_gap is not None:
        if cmr == "ttl_expired":
            if slot[1] is None or cm_gap < slot[1]:
                slot[1] = cm_gap
            if slot[2] is None or cm_gap > slot[2]:
                slot[2] = cm_gap
        elif cmr == "short_gap":
            if slot[3] is None or cm_gap < slot[3]:
                slot[3] = cm_gap
            if slot[4] is None or cm_gap > slot[4]:
                slot[4] = cm_gap


def _format_cm_bucket(slot: list[Any] | None) -> dict[str, Any] | None:
    if slot is None:
        return None
    counts = slot[0]
    if not counts:
        return None
    return {
        "c": [[k, v] for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))],
        "ttlMin": round(slot[1], 1) if slot[1] is not None else None,
        "ttlMax": round(slot[2], 1) if slot[2] is not None else None,
        "shortMin": round(slot[3], 1) if slot[3] is not None else None,
        "shortMax": round(slot[4], 1) if slot[4] is not None else None,
    }


def _uniform_sample_indices(pool: list[int], need: int) -> list[int]:
    m = len(pool)
    if need <= 0 or m == 0:
        return []
    if need >= m:
        return list(pool)
    if need == 1:
        return [pool[m // 2]]
    step = (m - 1) / float(need - 1)
    return [pool[int(round(k * step))] for k in range(need)]


def _build_call_timeline(
    rows: list[tuple[Any, ...]],
    cm_by_id: dict[int, tuple[str, float | None]],
    all_sess_meta: dict[tuple[str, str], dict[str, str]],
    root_sid_map: dict[tuple[str, str], str],
    local_fit_map: dict[tuple[str, str], dict[str, Any] | None],
    *,
    max_points: int = 600,
) -> dict[str, Any]:
    """Build compact, anomaly-preserving per-call timeline across all sessions in scope."""
    total_n = len(rows)
    if total_n == 0:
        return {
            "total": 0,
            "shown": 0,
            "sampled": False,
            "ttlTotal": 0,
            "errTotal": 0,
            "pfs": [],
            "mods": [],
            "sess": [],
            "errKinds": [""],
            "errSums": [""],
            "cmrs": [""],
            "pts": [],
        }

    cm_get = cm_by_id.get
    ttl_indices: list[int] = []
    err_indices: list[int] = []
    other_anom_indices: list[int] = []

    for i, r in enumerate(rows):
        is_ret = bool(r[_I_IS_RETRY_EFF])
        cm_info = cm_get(id(r)) if (r[_I_CR] == 0 and r[_I_TIN] > 0) else None
        cmr = cm_info[0] if cm_info is not None else ""
        if cmr == "ttl_expired":
            ttl_indices.append(i)
        if is_ret:
            err_indices.append(i)
        elif cmr or r[_I_COMP]:
            if cmr != "ttl_expired":
                other_anom_indices.append(i)

    ttl_total = len(ttl_indices)
    err_total = len(err_indices)

    if total_n <= max_points:
        selected = list(range(total_n))
    else:
        kept: set[int] = {0, total_n - 1}
        anom_budget = max(2, int(max_points * 0.65))
        # Tier 1: TTL expirations (always highest priority)
        if len(ttl_indices) <= anom_budget:
            kept.update(ttl_indices)
        else:
            kept.update(_uniform_sample_indices(ttl_indices, anom_budget))
        # Tier 2: Errors & retries
        rem_anom = max(0, anom_budget - max(0, len(kept) - 2))
        if rem_anom > 0:
            err_new = [idx for idx in err_indices if idx not in kept]
            if len(err_new) <= rem_anom:
                kept.update(err_new)
            else:
                kept.update(_uniform_sample_indices(err_new, rem_anom))
        # Tier 3: Other 0%-cache hits & compactions
        rem_anom = max(0, anom_budget - max(0, len(kept) - 2))
        if rem_anom > 0:
            oth_new = [idx for idx in other_anom_indices if idx not in kept]
            if len(oth_new) <= rem_anom:
                kept.update(oth_new)
            else:
                kept.update(_uniform_sample_indices(oth_new, rem_anom))
        # Fill remaining budget uniformly from chronological baseline rows
        rem_slots = max_points - len(kept)
        if rem_slots > 0:
            normal_pool = [i for i in range(total_n) if i not in kept]
            kept.update(_uniform_sample_indices(normal_pool, rem_slots))
        selected = sorted(kept)

    pfs_tbl: list[str] = []
    pf_idx_map: dict[str, int] = {}
    mods_tbl: list[str] = []
    mod_idx_map: dict[str, int] = {}
    sess_tbl: list[str] = []
    sess_idx_map: dict[tuple[str, str], int] = {}
    ek_tbl: list[str] = [""]
    ek_idx_map: dict[str, int] = {"": 0}
    es_tbl: list[str] = [""]
    es_idx_map: dict[str, int] = {"": 0}
    cmr_tbl: list[str] = [""]
    cmr_idx_map: dict[str, int] = {"": 0}

    def _intern(val: str, tbl: list[str], idx_map: dict[str, int]) -> int:
        got = idx_map.get(val)
        if got is not None:
            return got
        got = len(tbl)
        tbl.append(val)
        idx_map[val] = got
        return got

    def _intern_sess(pf_v: str, sid_v: str) -> int:
        key = (pf_v, sid_v)
        got = sess_idx_map.get(key)
        if got is not None:
            return got
        meta = all_sess_meta.get(key)
        title = str(meta.get("title") or "") if meta else ""
        if not title:
            rsid = root_sid_map.get(key, sid_v)
            rmeta = all_sess_meta.get((pf_v, rsid))
            title = str(rmeta.get("title") or "") if rmeta else ""
        if not title:
            title = f"{pf_v} {sid_v[:8]}"
        if len(title) > 44:
            title = title[:43] + "…"
        got = len(sess_tbl)
        sess_tbl.append(title)
        sess_idx_map[key] = got
        return got

    pts: list[list[Any]] = []
    append_pt = pts.append
    fit_get = local_fit_map.get
    fallback_fit = fit_get(("*", "*"))

    for idx in selected:
        r = rows[idx]
        pf_v = r[_I_PF]
        mod_v = r[_I_MODEL]
        pf_i = _intern(pf_v, pfs_tbl, pf_idx_map)
        mod_i = _intern(mod_v, mods_tbl, mod_idx_map)
        sess_i = _intern_sess(pf_v, r[_I_SID])

        in_t = r[_I_TIN]
        cr_t = r[_I_CR]
        cache_pct = round((cr_t / in_t) * 100.0, 1) if in_t > 0 else None
        tok_m = round(r[_I_TTOK] / 1_000_000.0, 4)
        cost_v = round(float(r[_I_COST]), 4)
        out_t = int(r[_I_OUT])

        d_meas = r[_I_MEAS_DUR]
        rd = r[_I_RAW_DEC]
        vo = r[_I_VIS_OUT]
        to = r[_I_TOT_OUT]
        vis_tps = round(vo / d_meas, 1) if d_meas > 0.0 else None
        e2e_tps = round(to / d_meas, 1) if d_meas > 0.0 else None
        otps: float | None = round(to / rd, 1) if (rd is not None and rd > 0.0) else None
        otps_est = False
        if not r[_I_NATIVE] and otps is None and d_meas > 0.0 and out_t > 0:
            mfit = fit_get((pf_v, mod_v)) or fallback_fit
            if mfit:
                fit_otps = float(mfit["otps"])
                fit_ttft = float(mfit["ttft"])
                est_dec = max(0.15, out_t / fit_otps)
                if d_meas > est_dec + 0.15:
                    est_ttft = d_meas - est_dec
                else:
                    ttft_share = max(0.05, min(0.50, fit_ttft / max(0.2, fit_ttft + est_dec)))
                    est_ttft = max(0.10, min(fit_ttft, d_meas * ttft_share))
                otps = round(max(e2e_tps or 0.0, out_t / max(0.15, d_meas - est_ttft)), 1)
                otps_est = True

        is_ret = bool(r[_I_IS_RETRY_EFF])
        is_comp = bool(r[_I_COMP])
        flags = (1 if is_ret else 0) | (2 if is_comp else 0) | (4 if otps_est else 0)

        cm_info = cm_get(id(r)) if (cr_t == 0 and in_t > 0) else None
        cmr_s = cm_info[0] if cm_info is not None else ""
        cm_gap = cm_info[1] if cm_info is not None else None

        ek_s = ""
        es_s = ""
        if is_ret:
            ek_s = str(r[_I_ERR_KIND] or "").strip()
            es_s = str(r[_I_ERR_SUM] or "").strip()
            if not ek_s:
                is_ret_only = (r[_I_RETRY] or int(r[_I_RCNT] or 0) > 0) and not r[_I_ERR]
                ek_s = "retry_recovered" if is_ret_only else "other_error"

        base_pt: list[Any] = [
            int(r[_I_TS]),
            pf_i,
            mod_i,
            sess_i,
            tok_m,
            cost_v,
            cache_pct,
            otps,
            e2e_tps,
            vis_tps,
            out_t,
            flags,
        ]
        if ek_s or es_s or cmr_s:
            base_pt.extend(
                [
                    _intern(ek_s, ek_tbl, ek_idx_map),
                    _intern(es_s, es_tbl, es_idx_map),
                    _intern(cmr_s, cmr_tbl, cmr_idx_map),
                    cm_gap,
                ]
            )
        append_pt(base_pt)

    return {
        "total": total_n,
        "shown": len(pts),
        "sampled": len(pts) < total_n,
        "ttlTotal": ttl_total,
        "errTotal": err_total,
        "pfs": pfs_tbl,
        "mods": mods_tbl,
        "sess": sess_tbl,
        "errKinds": ek_tbl,
        "errSums": es_tbl,
        "cmrs": cmr_tbl,
        "pts": pts,
    }


def _build_turn_list(
    rows: list[dict[str, Any]],
    now: float,
    fit_map: dict[tuple[str, str], dict[str, Any] | None] | None = None,
    now_year: int | None = None,
    prev_seed_by_sid: dict[str, tuple[str, float]] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Build compact per-turn list for session drill-down (zero synthetic durations, zero hardcoded TTL misses)."""
    turns_out: list[dict[str, Any]] = []
    fmap = fit_map or {}
    ny = now_year if now_year is not None else time.localtime(now).tm_year
    prev_by_sid: dict[str, tuple[str, float]] = dict(prev_seed_by_sid) if prev_seed_by_sid else {}
    for r in rows:
        in_t = int(r["total_input"])
        cr_t = int(r["cache_read"])
        out_t = int(r["output_tokens"])
        reas_t = int(r["reasoning_tokens"])
        t_cache = round((cr_t / in_t) * 100.0, 1) if in_t > 0 else 0.0
        gap = round(float(r["gap_sec"]), 0)
        is_comp = bool(r.get("is_compaction"))
        vo, to, d_meas, rd, _ = _call_tps_parts(r)
        vt = round(vo / d_meas, 1) if d_meas > 0 else 0.0
        et = round(to / d_meas, 1) if d_meas > 0 else 0.0
        rt: float | None = round(to / rd, 1) if (rd is not None and rd > 0) else None
        t_ttft: float | None = round(float(r["ttft_sec"]), 2) if r["ttft_sec"] is not None else None
        t_ttft_est = False
        t_raw_est = False

        has_native_row = bool(r.get("has_native_timing"))
        if not has_native_row and t_ttft is None and rt is None and d_meas > 0 and out_t > 0:
            mfit = fmap.get((str(r["platform"]), str(r["model_display"]))) or fmap.get(("*", "*"))
            if mfit:
                fit_otps = float(mfit["otps"])
                fit_ttft = float(mfit["ttft"])
                est_dec = max(0.15, out_t / fit_otps)
                if d_meas > est_dec + 0.15:
                    t_ttft = round(d_meas - est_dec, 2)
                    rt = round(max(et, out_t / max(0.15, d_meas - t_ttft)), 1)
                else:
                    ttft_share = max(0.05, min(0.50, fit_ttft / max(0.2, fit_ttft + est_dec)))
                    t_ttft = round(max(0.10, min(fit_ttft, d_meas * ttft_share)), 2)
                    rt = round(max(et, out_t / max(0.15, d_meas - t_ttft)), 1)
                t_ttft_est = True
                t_raw_est = True

        tool_s = round(float(r["tool_sec"] or 0.0), 2)
        has_dur = d_meas > 0
        r_native = False
        if has_dur:
            p_s = round(min(d_meas, max(0.0, float(t_ttft))), 2) if t_ttft is not None else 0.0
            rem_s = max(0.0, d_meas - p_s)
            raw_think_s = r.get("thinking_sec")
            if has_native_row and raw_think_s is not None:
                r_s = round(min(rem_s, max(0.0, float(raw_think_s))), 2)
                d_s = round(max(0.0, rem_s - r_s), 2)
                r_native = True
            else:
                r_frac = (reas_t / max(1, out_t)) if out_t > 0 else 0.0
                r_s = round(rem_s * min(0.95, r_frac), 2)
                d_s = round(max(0.0, rem_s - r_s), 2)
        else:
            p_s, r_s, d_s = 0.0, 0.0, 0.0

        turn_ts = float(r["ts"])
        unc_t = int(r["uncached_input"])
        retry_cnt_i = int(r.get("retry_count") or 0)
        is_err_b = bool(r["is_error"])
        is_ret_b = bool(r["is_retry"] or r["is_error"] or retry_cnt_i > 0)
        ek_val = str(r.get("error_kind") or "").strip()
        es_val = str(r.get("error_summary") or "").strip()
        if not ek_val and (is_err_b or is_ret_b):
            ek_val = "retry_recovered" if (is_ret_b and not is_err_b) else "other_error"
        cur_model = str(r.get("model_display") or "")
        sid_k = str(r.get("session_id") or "")
        if turn_ts > 0:
            lt = time.localtime(turn_ts)
            yr, mo, dy, hr, mi, sc = lt.tm_year, lt.tm_mon, lt.tm_mday, lt.tm_hour, lt.tm_min, lt.tm_sec
            ts_str = (
                f"{yr:04d}/{mo:02d}/{dy:02d} {hr:02d}:{mi:02d}:{sc:02d}"
                if yr != ny
                else f"{mo:02d}/{dy:02d} {hr:02d}:{mi:02d}:{sc:02d}"
            )
            ts_full = f"{yr:04d}-{mo:02d}-{dy:02d} {hr:02d}:{mi:02d}:{sc:02d}"
        else:
            ts_str = ""
            ts_full = "—"
        turn_obj: dict[str, Any] = {
            "n": int(r["turn_index"]),
            "ts": round(turn_ts, 3),
            "model": cur_model,
            "client": str(r.get("client") or "native"),
            "ageH": round(max(0.0, (now - turn_ts) / 3600.0), 2),
            "tsStr": ts_str,
            "tsFull": ts_full,
            "cmd": str(r["cmd"] or "step"),
            "gap": int(gap),
            "inK": round(in_t / 1000.0, 1),
            "uncK": round(unc_t / 1000.0, 1),
            "cache": t_cache,
            "out": out_t,
            "reas": reas_t,
            "ttft": t_ttft if t_ttft is not None else "-",
            "ttftEst": t_ttft_est,
            "raw": rt if rt is not None else "-",
            "rawEst": t_raw_est,
            "e2e": et,
            "vis": vt,
            "hasDur": has_dur,
            "durSec": round(d_meas, 2) if has_dur else None,
            "p": p_s,
            "r": r_s,
            "rNative": r_native,
            "d": d_s,
            "t": tool_s,
            "cpt": round(float(r["cost_usd"]), 3),
            "miss": False,
            "compaction": is_comp,
            "err": is_err_b,
            "retry": is_ret_b,
            "retryCount": retry_cnt_i,
        }
        if ek_val:
            turn_obj["errKind"] = ek_val
        if es_val:
            turn_obj["errSum"] = es_val
        if cr_t == 0 and in_t > 0:
            pre_cm = r.get("_cm")
            if pre_cm is not None:
                cmr, cm_gap = pre_cm
            else:
                cmr, cm_gap = _classify_cache_miss(
                    turn_index=int(r["turn_index"]),
                    is_compaction=is_comp,
                    cur_model=cur_model,
                    cur_ts=turn_ts,
                    stored_gap=float(r["gap_sec"]) if r.get("gap_sec") is not None else None,
                    is_error=is_err_b,
                    is_retry=bool(r["is_retry"]),
                    retry_count=retry_cnt_i,
                    prev_in_sess=prev_by_sid.get(sid_k),
                )
            turn_obj["cmr"] = cmr
            if cm_gap is not None:
                turn_obj["cmGap"] = cm_gap
        prev_by_sid[sid_k] = (cur_model, turn_ts)
        turns_out.append(turn_obj)
    return turns_out, 0


def _build_turn_list_t(
    rows: list[tuple[Any, ...]],
    now: float,
    fit_map: dict[tuple[str, str], dict[str, Any] | None] | None = None,
    now_year: int | None = None,
    prev_seed_by_sid: dict[str, tuple[str, float]] | None = None,
    cm_by_id: dict[int, tuple[str, float | None]] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Tuple-native per-turn serializer eliminating per-row `dict(r)` allocations & repeated date formatting."""
    turns_out: list[dict[str, Any]] = []
    append_turn = turns_out.append
    fmap = fit_map or {}
    ny = now_year if now_year is not None else time.localtime(now).tm_year
    prev_by_sid: dict[str, tuple[str, float]] = dict(prev_seed_by_sid) if prev_seed_by_sid else {}
    cm_get = cm_by_id.get if cm_by_id is not None else None
    localtime = time.localtime

    # Cache minute-level local date/hour/minute prefix across consecutive turns
    cached_min_epoch = -1
    cached_short_pfx = ""
    cached_full_pfx = ""

    for r in rows:
        in_t = r[_I_TIN]
        cr_t = r[_I_CR]
        out_t = r[_I_OUT]
        reas_t = r[_I_REAS]
        t_cache = round((cr_t / in_t) * 100.0, 1) if in_t > 0 else 0.0
        gap_f = float(r[_I_GAP]) if r[_I_GAP] is not None else 0.0
        gap = round(gap_f, 0)
        is_comp = bool(r[_I_COMP])
        vo = r[_I_VIS_OUT]
        to = r[_I_TOT_OUT]
        d_meas = r[_I_MEAS_DUR]
        rd = r[_I_RAW_DEC]
        vt = round(vo / d_meas, 1) if d_meas > 0.0 else 0.0
        et = r[_I_E2E_TPS] if d_meas > 0.0 else 0.0
        rt: float | None = round(to / rd, 1) if (rd is not None and rd > 0.0) else None
        raw_ttft = r[_I_TTFT]
        t_ttft: float | None = round(float(raw_ttft), 2) if raw_ttft is not None else None
        t_ttft_est = False
        t_raw_est = False

        has_native_row = bool(r[_I_NATIVE])
        cur_model = str(r[_I_MODEL] or "")
        if not has_native_row and t_ttft is None and rt is None and d_meas > 0.0 and out_t > 0:
            mfit = fmap.get((r[_I_PF], cur_model)) or fmap.get(("*", "*"))
            if mfit:
                fit_otps = float(mfit["otps"])
                fit_ttft = float(mfit["ttft"])
                est_dec = max(0.15, out_t / fit_otps)
                if d_meas > est_dec + 0.15:
                    t_ttft = round(d_meas - est_dec, 2)
                    rt = round(max(et, out_t / max(0.15, d_meas - t_ttft)), 1)
                else:
                    ttft_share = max(0.05, min(0.50, fit_ttft / max(0.2, fit_ttft + est_dec)))
                    t_ttft = round(max(0.10, min(fit_ttft, d_meas * ttft_share)), 2)
                    rt = round(max(et, out_t / max(0.15, d_meas - t_ttft)), 1)
                t_ttft_est = True
                t_raw_est = True

        tool_s = round(float(r[_I_TOOL] or 0.0), 2)
        has_dur = d_meas > 0.0
        r_native = False
        if has_dur:
            p_s = round(min(d_meas, max(0.0, float(t_ttft))), 2) if t_ttft is not None else 0.0
            rem_s = max(0.0, d_meas - p_s)
            raw_think_s = r[_I_THINK]
            if has_native_row and raw_think_s is not None:
                r_s = round(min(rem_s, max(0.0, float(raw_think_s))), 2)
                d_s = round(max(0.0, rem_s - r_s), 2)
                r_native = True
            else:
                r_frac = (reas_t / max(1, out_t)) if out_t > 0 else 0.0
                r_s = round(rem_s * min(0.95, r_frac), 2)
                d_s = round(max(0.0, rem_s - r_s), 2)
        else:
            p_s, r_s, d_s = 0.0, 0.0, 0.0

        turn_ts = float(r[_I_TS])
        unc_t = r[_I_UNC]
        retry_cnt_i = int(r[_I_RCNT] or 0)
        is_err_b = bool(r[_I_ERR])
        is_ret_b = bool(r[_I_IS_RETRY_EFF])
        ek_raw = r[_I_ERR_KIND]
        ek_val = ek_raw.strip() if ek_raw else ""
        es_raw = r[_I_ERR_SUM]
        es_val = es_raw.strip() if es_raw else ""
        if not ek_val and (is_err_b or is_ret_b):
            ek_val = "retry_recovered" if (is_ret_b and not is_err_b) else "other_error"
        sid_k = str(r[_I_SID] or "")
        if turn_ts > 0.0:
            ts_int = int(turn_ts)
            min_bucket = ts_int // 60
            if min_bucket != cached_min_epoch:
                lt = localtime(ts_int)
                yr, mo, dy, hr, mi = lt.tm_year, lt.tm_mon, lt.tm_mday, lt.tm_hour, lt.tm_min
                cached_short_pfx = (
                    f"{yr:04d}/{mo:02d}/{dy:02d} {hr:02d}:{mi:02d}:"
                    if yr != ny
                    else f"{mo:02d}/{dy:02d} {hr:02d}:{mi:02d}:"
                )
                cached_full_pfx = f"{yr:04d}-{mo:02d}-{dy:02d} {hr:02d}:{mi:02d}:"
                cached_min_epoch = min_bucket
            sec_s = f"{ts_int % 60:02d}"
            ts_str = cached_short_pfx + sec_s
            ts_full = cached_full_pfx + sec_s
        else:
            ts_str = ""
            ts_full = "—"
        tidx_i = int(r[_I_TIDX])
        turn_obj: dict[str, Any] = {
            "n": tidx_i,
            "ts": round(turn_ts, 3),
            "model": cur_model,
            "client": str(r[_I_CLIENT] or "native"),
            "ageH": round(max(0.0, (now - turn_ts) / 3600.0), 2),
            "tsStr": ts_str,
            "tsFull": ts_full,
            "cmd": str(r[_I_CMD] or "step"),
            "gap": int(gap),
            "inK": round(in_t / 1000.0, 1),
            "uncK": round(unc_t / 1000.0, 1),
            "cache": t_cache,
            "out": out_t,
            "reas": reas_t,
            "ttft": t_ttft if t_ttft is not None else "-",
            "ttftEst": t_ttft_est,
            "raw": rt if rt is not None else "-",
            "rawEst": t_raw_est,
            "e2e": et,
            "vis": vt,
            "hasDur": has_dur,
            "durSec": round(d_meas, 2) if has_dur else None,
            "p": p_s,
            "r": r_s,
            "rNative": r_native,
            "d": d_s,
            "t": tool_s,
            "cpt": round(float(r[_I_COST]), 3),
            "miss": False,
            "compaction": is_comp,
            "err": is_err_b,
            "retry": is_ret_b,
            "retryCount": retry_cnt_i,
        }
        if ek_val:
            turn_obj["errKind"] = ek_val
        if es_val:
            turn_obj["errSum"] = es_val
        if cr_t == 0 and in_t > 0:
            pre_cm = cm_get(id(r)) if cm_get is not None else None
            if pre_cm is not None:
                cmr, cm_gap = pre_cm
            else:
                cmr, cm_gap = _classify_cache_miss(
                    turn_index=tidx_i,
                    is_compaction=is_comp,
                    cur_model=cur_model,
                    cur_ts=turn_ts,
                    stored_gap=gap_f if r[_I_GAP] is not None else None,
                    is_error=is_err_b,
                    is_retry=bool(r[_I_RETRY]),
                    retry_count=retry_cnt_i,
                    prev_in_sess=prev_by_sid.get(sid_k),
                )
            turn_obj["cmr"] = cmr
            if cm_gap is not None:
                turn_obj["cmGap"] = cm_gap
        prev_by_sid[sid_k] = (cur_model, turn_ts)
        append_turn(turn_obj)
    return turns_out, 0


def get_session_all_turns(
    store: TelemetryStore,
    platform: str,
    session_id: str,
    *,
    now_ts: float | None = None,
    fit_cache: dict[tuple[str, str, int], dict[str, Any] | None] | None = None,
    fit_lock: Any = None,
    con: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    """On-demand fast query returning 100% ALL turns for a main or child session (zero per-row dicts)."""
    now = time.time() if now_ts is None else now_ts
    own_con: sqlite3.Connection | None = None
    c = con
    if c is None:
        own_con = store._connect(readonly=True)
        c = own_con
    fit_map: dict[tuple[str, str], dict[str, Any] | None] = {}
    eff_fit_lock = fit_lock if fit_lock is not None else _MOD_FIT_CACHE_LOCK
    prev_outer_rf = c.row_factory
    try:
        if own_con is not None:
            c.execute("BEGIN")
        c.row_factory = None
        rows_raw = c.execute(
            f"SELECT {_CALL_COLS_FULL} FROM calls WHERE platform = ? AND session_id = ? ORDER BY ts ASC, turn_index ASC",
            (platform, session_id),
        ).fetchall()
        rows_t = _enrich_call_tuples(rows_raw, has_turn_cols=True)
        rows_by_mod: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
        needs_fit_mods: set[str] = set()
        for r in rows_t:
            md = str(r[_I_MODEL])
            rows_by_mod[md].append(r)
            # Only fit/query 30d fallback for models that actually have calls lacking native TTFT/decode timing
            if r[_I_PF] not in ("Grok Build", "DSH") and not r[_I_NATIVE] and r[_I_TTFT] is None and r[_I_DEC] is None:
                needs_fit_mods.add(md)
        ref_end_ts = float(rows_t[-1][_I_TS]) + 60.0 if rows_t else now
        cut30 = ref_end_ts - 30 * 86400
        fit_bucket = int(ref_end_ts // 300)
        for md in needs_fit_mods:
            m_sess_rows = rows_by_mod[md]
            mfit = _estimate_ttft_otps_pts(_extract_fit_pts_t(m_sess_rows))
            if mfit is None:
                fk = (platform, md, fit_bucket)
                hit = False
                if fit_cache is not None:
                    with eff_fit_lock:
                        cached_mfit = fit_cache.get(fk, _MISSING)
                    if cached_mfit is not _MISSING:
                        mfit = cached_mfit
                        hit = True
                if not hit:
                    ref_raw = c.execute(
                        "SELECT ts, output_tokens, duration_sec FROM calls "
                        "WHERE platform = ? AND model_display = ? AND ts >= ? AND ts < ? "
                        "AND duration_sec IS NOT NULL AND is_retry = 0 AND is_error = 0 "
                        "ORDER BY ts ASC",
                        (platform, md, cut30, ref_end_ts),
                    ).fetchall()
                    ref_ts: list[float] = []
                    ref_pts: list[tuple[int, float]] = []
                    for r_ts, o_x, d_x in ref_raw:
                        if d_x is not None and 1.0 <= d_x <= 180.0 and o_x >= 20 and (o_x / d_x) <= 800.0:
                            ref_ts.append(float(r_ts))
                            ref_pts.append((int(o_x), float(d_x)))
                    # Dynamic recency cascade relative to session end: 24h -> 7d -> 30d
                    for horizon_sec, h_lbl in ((86400.0, "24h"), (7 * 86400.0, "7d"), (30 * 86400.0, "30d")):
                        lo_h = bisect_left(ref_ts, ref_end_ts - horizon_sec)
                        cand = _estimate_ttft_otps_pts(ref_pts[lo_h:])
                        if cand is not None:
                            cand["horizon"] = h_lbl
                            mfit = cand
                            break
                    if fit_cache is not None:
                        with eff_fit_lock:
                            if len(fit_cache) >= 128:
                                fit_cache.clear()
                            fit_cache[fk] = mfit
            if mfit is not None:
                fit_map[(platform, md)] = mfit
    finally:
        if own_con is not None:
            own_con.close()
        else:
            c.row_factory = prev_outer_rf

    now_year = time.localtime(now).tm_year
    turns, _ = _build_turn_list_t(rows_t, now, fit_map=fit_map, now_year=now_year)
    turns_ver = _compute_turns_ver_from_enriched(rows_t)
    gap_bins = _build_session_gap_bins_t(rows_t)
    first_ts = float(rows_t[0][_I_TS]) if rows_t else 0.0
    last_ts = float(rows_t[-1][_I_TS]) if rows_t else 0.0
    started_at, started_full = _fmt_short_and_full_dt(first_ts, now_year)
    last_active_at, last_active_full = _fmt_short_and_full_dt(last_ts, now_year)
    return {
        "ok": True,
        "pf": platform,
        "rawId": session_id,
        "turnsVer": turns_ver,
        "calls": len(turns),
        "totalTurns": len(turns),
        "startedTs": first_ts,
        "lastTs": last_ts,
        "startedAt": started_at,
        "lastActiveAt": last_active_at,
        "startedFull": started_full,
        "lastActiveFull": last_active_full,
        "gapBins": gap_bins,
        "turns": turns,
    }


def _summarize_rows(
    rows: list[dict[str, Any]],
) -> tuple[int, int, int, int, int, int, int, float, float, int, int, int, int, float, float]:
    """Single-pass row accumulator replacing ~50 repeated generator scans across KPI/harnesses/models/sessions."""
    tot_tok = 0
    in_tot = 0
    uncached = 0
    c_read = 0
    c_write = 0
    out_tot = 0
    reas_tot = 0
    cost_sum = 0.0
    saved_sum = 0.0
    retry_cnt = 0
    compaction_cnt = 0
    warm_in = 0
    warm_cr = 0
    dur_tool_sum = 0.0
    gap_sum = 0.0
    for r in rows:
        ti = int(r["total_input"])
        cr = int(r["cache_read"])
        tot_tok += int(r["total_tokens"])
        in_tot += ti
        uncached += int(r["uncached_input"])
        c_read += cr
        c_write += int(r["cache_write"])
        out_tot += int(r["output_tokens"])
        reas_tot += int(r["reasoning_tokens"])
        cost_sum += float(r["cost_usd"])
        saved_sum += float(r["saved_usd"])
        if r["is_retry"] or r["is_error"]:
            retry_cnt += 1
        if int(r.get("is_compaction") or 0):
            compaction_cnt += 1
        elif int(r["turn_index"]) > 1:
            warm_in += ti
            warm_cr += cr
        dur_tool_sum += float(r["duration_sec"] or 0.0) + float(r["tool_sec"] or 0.0)
        gap_sum += float(r["gap_sec"] or 0.0)
    return (
        tot_tok,
        in_tot,
        uncached,
        c_read,
        c_write,
        out_tot,
        reas_tot,
        cost_sum,
        saved_sum,
        retry_cnt,
        compaction_cnt,
        warm_in,
        warm_cr,
        dur_tool_sum,
        gap_sum,
    )


def _enrich_call_tuples(
    raw_rows: Iterable[tuple[Any, ...]],
    has_turn_cols: bool,
) -> list[tuple[Any, ...]]:
    """Attach pre-validated TPS fields and effective retry flag to raw SQLite call tuples in one pass."""
    out_list: list[tuple[Any, ...]] = []
    append = out_list.append
    for r in raw_rows:
        out = r[9]
        dur = r[15]
        if out <= 0 or dur is None or (dur <= 0.35 and not (r[0] in ("Grok Build", "DSH") and dur > 0)):
            vis_out = 0
            tot_out = 0
            dur_f = 0.0
            raw_dec: float | None = None
            e2e_tps = 0.0
        else:
            dur_f = float(dur)
            e2e = out / dur_f
            if e2e > 800.0:
                vis_out = 0
                tot_out = 0
                dur_f = 0.0
                raw_dec = None
                e2e_tps = 0.0
            else:
                reas = r[10]
                vis_out = out - reas if out > reas else 0
                tot_out = out
                raw_dec = None
                if r[22]:  # has_native_timing
                    dec_col = r[25]
                    if dec_col is not None:
                        dec_f = float(dec_col)
                        if dec_f > 0.0 and (out / dec_f) <= 800.0:
                            raw_dec = dec_f
                    else:
                        ttft = r[16]
                        if r[_I_PF] not in ("Grok Build", "DSH") and ttft is not None and dur_f > float(ttft) + 0.15:
                            cand_dec = dur_f - float(ttft)
                            if (out / cand_dec) <= 1500.0:
                                raw_dec = cand_dec
                e2e_tps = round(e2e, 1)
        rcnt = r[24]
        is_retry_eff = bool(r[20] or r[19] or (rcnt and rcnt > 0))
        if has_turn_cols:
            append(r + (vis_out, tot_out, dur_f, raw_dec, e2e_tps, is_retry_eff))
        else:
            append(r + ("", None, vis_out, tot_out, dur_f, raw_dec, e2e_tps, is_retry_eff))
    return out_list


def _tuple_to_turn_dict(
    r: tuple[Any, ...],
    cm_override: tuple[str, float | None] | None = None,
) -> dict[str, Any]:
    """Convert a single enriched call tuple to the dict layout expected by `_build_turn_list`."""
    d: dict[str, Any] = {
        "platform": r[_I_PF],
        "session_id": r[_I_SID],
        "ts": r[_I_TS],
        "model_display": r[_I_MODEL],
        "model_sub": r[_I_MSUB],
        "client": r[_I_CLIENT],
        "uncached_input": r[_I_UNC],
        "cache_read": r[_I_CR],
        "cache_write": r[_I_CW],
        "output_tokens": r[_I_OUT],
        "reasoning_tokens": r[_I_REAS],
        "total_input": r[_I_TIN],
        "total_tokens": r[_I_TTOK],
        "cost_usd": r[_I_COST],
        "saved_usd": r[_I_SAVED],
        "duration_sec": r[_I_DUR],
        "ttft_sec": r[_I_TTFT],
        "tool_sec": r[_I_TOOL],
        "gap_sec": r[_I_GAP],
        "is_error": r[_I_ERR],
        "is_retry": r[_I_RETRY],
        "is_compaction": r[_I_COMP],
        "has_native_timing": r[_I_NATIVE],
        "turn_index": r[_I_TIDX],
        "retry_count": r[_I_RCNT],
        "decode_sec": r[_I_DEC],
        "error_kind": r[_I_ERR_KIND],
        "error_summary": r[_I_ERR_SUM],
        "cmd": r[_I_CMD],
        "thinking_sec": r[_I_THINK],
        "_tps": (r[_I_VIS_OUT], r[_I_TOT_OUT], r[_I_MEAS_DUR], r[_I_RAW_DEC], r[_I_E2E_TPS]),
    }
    if cm_override is not None:
        d["_cm"] = cm_override
    return d


def _build_session_gap_bins_t(rows: list[tuple[Any, ...]]) -> list[dict[str, Any]]:
    """Single-pass 9-bucket turn-interval vs cache-hit curve over enriched call tuples."""
    n_b = len(GAP_BUCKETS)
    acc = [[0, 0, 0] for _ in range(n_b)]  # [cnt, gin, gcr]
    hi_bounds = [hi for _, _, hi in GAP_BUCKETS]
    _br = bisect_right
    for r in rows:
        if r[_I_TIDX] <= 1 or r[_I_COMP]:
            continue
        in_t = r[_I_TIN]
        if in_t <= 0:
            continue
        gs = r[_I_GAP]
        gi = _br(hi_bounds, gs)
        if 0 <= gi < n_b:
            _, lo_b, hi_b = GAP_BUCKETS[gi]
            if lo_b <= gs < hi_b:
                cell = acc[gi]
                cell[0] += 1
                cell[1] += in_t
                cell[2] += r[_I_CR]
    out: list[dict[str, Any]] = []
    for gi, (bname, _, _) in enumerate(GAP_BUCKETS):
        cnt, gin, gcr = acc[gi]
        val = round((gcr / gin) * 100.0, 1) if (cnt > 0 and gin > 0) else None
        out.append({"b": bname, "val": val, "n": cnt})
    return out


def _rolling_window_fit_t(
    key: tuple[str, str],
    rolling_pool: dict[tuple[str, str], tuple[list[float], list[tuple[int, float]]]],
    center_ts: float,
    half_window_sec: float,
    memo: dict[tuple[tuple[str, str], int, int], dict[str, Any] | None],
) -> dict[str, Any] | None:
    """Memoized sliding-window Theil-Sen fit on pre-validated `(ts, (out, dur))` arrays."""
    entry = rolling_pool.get(key)
    if not entry:
        return None
    ts_arr, pts_arr = entry
    if len(ts_arr) < 20:
        return None
    lo = bisect_left(ts_arr, center_ts - half_window_sec)
    hi = bisect_right(ts_arr, center_ts + half_window_sec)
    if (hi - lo) < 20:
        wide = min(7 * 86400.0, max(half_window_sec * 3.0, 6 * 3600.0))
        lo = bisect_left(ts_arr, center_ts - wide)
        hi = bisect_right(ts_arr, center_ts + wide)
    if (hi - lo) < 20:
        return None
    mkey = (key, lo, hi)
    if mkey in memo:
        return memo[mkey]
    fit = _estimate_ttft_otps_pts(pts_arr[lo:hi])
    if fit is not None:
        fit["horizon"] = "rolling"
    memo[mkey] = fit
    return fit


def _compute_rollup_otps_from_bm(
    bm_rollup: dict[tuple[str, str], list[Any]],
    tot_e2e_tok: int,
    tot_e2e_dur: float,
    fit_map: dict[tuple[str, str], dict[str, Any] | None],
) -> tuple[float | None, bool]:
    """O(|models|) rollup OTPS identical to `_compute_bucket_otps(..., allow_local_fit=False)`."""
    if not bm_rollup:
        return None, False
    tot_tok = 0.0
    tot_dec = 0.0
    est_tok = 0.0
    for key, rec in bm_rollup.items():
        # rec = [nat_tok, nat_dec, non_nat_tok]
        if rec[1] > 0.0:
            tot_tok += rec[0]
            tot_dec += rec[1]
        elif rec[2] > 0:
            wfit = fit_map.get(key)
            if wfit is not None:
                m_tok = rec[2]
                tot_tok += m_tok
                est_tok += m_tok
                tot_dec += m_tok / float(wfit["otps"])
    if tot_dec <= 0.0:
        return None, False
    otps_val = round(tot_tok / tot_dec, 1)
    if tot_e2e_dur > 0.0:
        e2e_val = round(tot_e2e_tok / tot_e2e_dur, 1)
        if otps_val < e2e_val:
            otps_val = e2e_val
    is_est = est_tok > 0.0 and (tot_tok <= 0.0 or (est_tok / tot_tok) >= 0.10)
    return otps_val, is_est


def _compute_bucket_otps_from_bm(
    bm: dict[tuple[str, str], list[Any]],
    tot_e2e_tok: int,
    tot_e2e_dur: float,
    fit_map: dict[tuple[str, str], dict[str, Any] | None],
    *,
    allow_local_fit: bool = True,
    rolling_pool: dict[tuple[str, str], tuple[list[float], list[tuple[int, float]]]] | None = None,
    center_ts: float | None = None,
    half_window_sec: float = 0.0,
    rolling_memo: dict[tuple[tuple[str, str], int, int], dict[str, Any] | None] | None = None,
    local_fit_memo: dict[tuple[tuple[str, str], int], dict[str, Any] | None] | None = None,
    bucket_id: int | None = None,
    neighbor_pts_by_key: dict[tuple[str, str], list[tuple[int, float]]] | None = None,
    fallback_fit_keys: set[tuple[str, str]] | None = None,
) -> tuple[float | None, bool]:
    """Compute bucket OTPS directly from pre-accumulated `(pf, model) -> slot` stats (zero row rescanning).

    Each slot layout: `[nat_tok, nat_dec, non_nat_tok, non_nat_fit_pts_or_none, non_nat_cnt, ...]`
    """
    if not bm:
        return None, False
    check_lfm = allow_local_fit and local_fit_memo is not None and bucket_id is not None
    tot_tok = 0.0
    tot_dec = 0.0
    est_tok = 0.0
    memo = rolling_memo if rolling_memo is not None else {}
    for key, slot in bm.items():
        if slot[1] > 0.0:
            tot_tok += slot[0]
            tot_dec += slot[1]
            continue
        m_tok = slot[2]
        if m_tok <= 0:
            continue
        if not allow_local_fit:
            wfit = fit_map.get(key)
            if wfit is not None:
                tot_tok += m_tok
                est_tok += m_tok
                tot_dec += m_tok / float(wfit["otps"])
            continue

        non_nat_pts = slot[3]
        nn_cnt = slot[4]
        bfit: dict[str, Any] | None = None
        if nn_cnt >= 20:
            if check_lfm:
                lkey = (key, bucket_id)
                if lkey in local_fit_memo:  # type: ignore[operator]
                    bfit = local_fit_memo[lkey]  # type: ignore[index]
                elif non_nat_pts is not None:
                    bfit = _estimate_ttft_otps_pts(non_nat_pts)
                    local_fit_memo[lkey] = bfit  # type: ignore[index]
            elif non_nat_pts is not None:
                bfit = _estimate_ttft_otps_pts(non_nat_pts)
        if bfit is not None:
            tot_tok += m_tok
            est_tok += m_tok
            tot_dec += m_tok / float(bfit["otps"])
            continue

        rfit: dict[str, Any] | None = None
        if neighbor_pts_by_key is not None:
            npts = neighbor_pts_by_key.get(key)
            if npts and len(npts) >= 20:
                rfit = _estimate_ttft_otps_pts(npts)
        if rfit is None and rolling_pool is not None and center_ts is not None and half_window_sec > 0.0:
            rfit = _rolling_window_fit_t(key, rolling_pool, center_ts, half_window_sec, memo)
            if (
                rfit is None
                and fallback_fit_keys is not None
                and key in fallback_fit_keys
                and (key not in rolling_pool or len(rolling_pool[key][0]) < 20)
            ):
                rfit = fit_map.get(key)
        if rfit is not None:
            tot_tok += m_tok
            est_tok += m_tok
            tot_dec += m_tok / float(rfit["otps"])

    if tot_dec <= 0.0:
        return None, False
    otps_val = round(tot_tok / tot_dec, 1)
    if tot_e2e_dur > 0.0:
        e2e_val = round(tot_e2e_tok / tot_e2e_dur, 1)
        if otps_val < e2e_val:
            otps_val = e2e_val
    is_est = est_tok > 0.0 and (tot_tok <= 0.0 or (est_tok / tot_tok) >= 0.10)
    return otps_val, is_est


def _compute_bucket_otps_t(
    brows: list[tuple[Any, ...]],
    fit_map: dict[tuple[str, str], dict[str, Any] | None],
    *,
    allow_local_fit: bool = True,
    rolling_pool: dict[tuple[str, str], tuple[list[float], list[tuple[int, float]]]] | None = None,
    center_ts: float | None = None,
    half_window_sec: float = 0.0,
    rolling_memo: dict[tuple[tuple[str, str], int, int], dict[str, Any] | None] | None = None,
    local_fit_memo: dict[tuple[tuple[str, str], int], dict[str, Any] | None] | None = None,
    bucket_id: int | None = None,
    neighbor_pts_by_key: dict[tuple[str, str], list[tuple[int, float]]] | None = None,
    fallback_fit_keys: set[tuple[str, str]] | None = None,
) -> tuple[float | None, bool]:
    """Fast tuple-row bucket OTPS with quantized rolling windows and cross-series local-fit memoization."""
    if not brows:
        return None, False
    bm: dict[tuple[str, str], list[Any]] = {}
    tot_e2e_tok = 0
    tot_e2e_dur = 0.0
    check_lfm = allow_local_fit and local_fit_memo is not None and bucket_id is not None
    bm_get = bm.get
    for r in brows:
        d = r[_I_MEAS_DUR]
        if d <= 0.0:
            continue
        to = r[_I_TOT_OUT]
        tot_e2e_tok += to
        tot_e2e_dur += d
        key = (r[_I_PF], r[_I_MODEL])
        slot = bm_get(key)
        if slot is None:
            need_pts = allow_local_fit and (not check_lfm or (key, bucket_id) not in local_fit_memo)  # type: ignore[operator]
            slot = [0, 0.0, 0, [] if need_pts else None, 0]
            bm[key] = slot
        rd = r[_I_RAW_DEC]
        if rd is not None and rd > 0.0:
            slot[0] += to
            slot[1] += rd
        elif not r[_I_NATIVE]:
            slot[2] += to
            slot[4] += 1
            pts = slot[3]
            if pts is not None and not r[_I_IS_RETRY_EFF]:
                raw_d = r[_I_DUR]
                ot_v = r[_I_OUT]
                if raw_d is not None and 1.0 <= raw_d <= 180.0 and ot_v >= 20 and (ot_v / raw_d) <= 800.0:
                    pts.append((ot_v, float(raw_d)))
    return _compute_bucket_otps_from_bm(
        bm,
        tot_e2e_tok,
        tot_e2e_dur,
        fit_map,
        allow_local_fit=allow_local_fit,
        rolling_pool=rolling_pool,
        center_ts=center_ts,
        half_window_sec=half_window_sec,
        rolling_memo=rolling_memo,
        local_fit_memo=local_fit_memo,
        bucket_id=bucket_id,
        neighbor_pts_by_key=neighbor_pts_by_key,
        fallback_fit_keys=fallback_fit_keys,
    )


def _compute_group_metrics_t(
    rows: list[tuple[Any, ...]],
    *,
    root_sid_map: dict[tuple[str, str], str] | None = None,
    has_parents: bool = True,
    single_pf: bool = False,
    single_model_key: tuple[str, str] | None = None,
    collect_sub: bool = False,
    collect_t3: bool = False,
    collect_err_break: bool = False,
) -> dict[str, Any]:
    """Single-pass fused accumulator replacing 6 redundant scans across KPI, harnesses, and models."""
    n = len(rows)
    if n == 0:
        return {
            "tot_tok": 0,
            "in_tot": 0,
            "uncached": 0,
            "c_read": 0,
            "c_write": 0,
            "out_tot": 0,
            "reas_tot": 0,
            "cost_sum": 0.0,
            "saved_sum": 0.0,
            "retry_cnt": 0,
            "compaction_cnt": 0,
            "warm_in": 0,
            "warm_cr": 0,
            "vis_tps": 0.0,
            "e2e_tps": 0.0,
            "raw_tps": None,
            "e2e_tok_sum": 0,
            "dur_sum": 0.0,
            "bm_rollup": {},
            "has_non_native": False,
            "mod_call_cnts": {},
            "root_sess_cnt": 0,
            "dom_sub": "std",
            "t3_out_tok": 0,
            "t3_cost": 0.0,
            "err_break": [],
            "stats": {
                "activeMins": 0,
                "rpmAvg": 0.0,
                "rpmPeak": 0,
                "tpmAvgK": 0.0,
                "tpmPeakK": 0.0,
                "durP50": None,
                "durP95": None,
                "durN": 0,
                "ttftP50": None,
                "ttftP95": None,
                "ttftN": 0,
                "cacheSpeedup": None,
            },
        }

    tot_tok = 0
    in_tot = 0
    uncached = 0
    c_read = 0
    c_write = 0
    out_tot = 0
    reas_tot = 0
    cost_sum = 0.0
    saved_sum = 0.0
    retry_cnt = 0
    compaction_cnt = 0
    warm_in = 0
    warm_cr = 0
    vis_tok_sum = 0
    e2e_tok_sum = 0
    dur_sum = 0.0
    raw_tok_sum = 0
    raw_dur_sum = 0.0
    has_non_native = False
    t3_out_tok = 0
    t3_cost = 0.0

    # Single dict per minute: mb -> [calls, toks] (halves dict hashing vs two dicts)
    min_acc: dict[int, list[int]] = {}
    min_acc_get = min_acc.get
    durs: list[float] = []
    ttfts: list[float] = []
    hi_durs_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    lo_durs_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    hi_ttfts_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    lo_ttfts_by_mod: dict[tuple[str, str], list[float]] = defaultdict(list)
    bm_rollup: dict[tuple[str, str], list[Any]] = {}
    bm_get = bm_rollup.get
    mod_call_cnts: dict[tuple[str, str], int] = {} if single_model_key is not None else defaultdict(int)
    single_bm: list[Any] | None = [0, 0.0, 0] if single_model_key is not None else None
    root_sids_str: set[str] = set()
    root_sids_pair: set[tuple[str, str]] = set()
    sub_counts: dict[str, int] = defaultdict(int)
    err_acc: dict[str, list[Any]] = {}

    durs_append = durs.append
    ttfts_append = ttfts.append
    rsm_get = root_sid_map.get if (root_sid_map is not None and has_parents) else None
    track_roots = root_sid_map is not None
    use_str_roots = track_roots and single_pf
    rs_str_add = root_sids_str.add
    rs_pair_add = root_sids_pair.add

    for r in rows:
        ti = r[_I_TIN]
        cr = r[_I_CR]
        ttok = r[_I_TTOK]
        ot = r[_I_OUT]
        cost_v = r[_I_COST]
        tot_tok += ttok
        in_tot += ti
        uncached += r[_I_UNC]
        c_read += cr
        c_write += r[_I_CW]
        out_tot += ot
        reas_tot += r[_I_REAS]
        cost_sum += cost_v
        saved_sum += r[_I_SAVED]
        if r[_I_IS_RETRY_EFF]:
            retry_cnt += 1
            if collect_err_break:
                ek = r[_I_ERR_KIND]
                es = r[_I_ERR_SUM]
                if not ek:
                    is_ret_only = (r[_I_RETRY] or int(r[_I_RCNT] or 0) > 0) and not r[_I_ERR]
                    ek = "retry_recovered" if is_ret_only else "other_error"
                eb_slot = err_acc.get(ek)
                if eb_slot is None:
                    err_acc[ek] = [1, es]
                else:
                    eb_slot[0] += 1
                    if not eb_slot[1] and es:
                        eb_slot[1] = es
        if r[_I_COMP]:
            compaction_cnt += 1
        elif r[_I_TIDX] > 1:
            warm_in += ti
            warm_cr += cr

        if single_model_key is None:
            pf_v = r[_I_PF]
            mk = (pf_v, r[_I_MODEL])
            mod_call_cnts[mk] += 1
            if track_roots:
                sid_v = r[_I_SID]
                if use_str_roots:
                    rs_str_add(rsm_get((pf_v, sid_v), sid_v) if rsm_get is not None else sid_v)
                else:
                    rs_pair_add((pf_v, rsm_get((pf_v, sid_v), sid_v) if rsm_get is not None else sid_v))
        else:
            if track_roots:
                sid_v = r[_I_SID]
                if rsm_get is not None:
                    rs_str_add(rsm_get((single_model_key[0], sid_v), sid_v))
                else:
                    rs_str_add(sid_v)

        if collect_sub:
            sub_counts[r[_I_MSUB] or "std"] += 1
        if collect_t3 and r[_I_CLIENT] == "t3":
            t3_out_tok += ot
            t3_cost += cost_v

        is_nat = bool(r[_I_NATIVE])
        if not is_nat:
            has_non_native = True

        mb = int(r[_I_TS] // 60.0)
        mc = min_acc_get(mb)
        if mc is None:
            min_acc[mb] = [1, ttok]
        else:
            mc[0] += 1
            mc[1] += ttok

        ttft_raw = r[_I_TTFT]
        t_val: float | None = float(ttft_raw) if (ttft_raw is not None and not r[_I_IS_RETRY_EFF]) else None
        if t_val is not None:
            ttfts_append(t_val)

        d = r[_I_MEAS_DUR]
        if d > 0.0:
            to = r[_I_TOT_OUT]
            vis_tok_sum += r[_I_VIS_OUT]
            e2e_tok_sum += to
            dur_sum += d
            durs_append(d)
            rd = r[_I_RAW_DEC]
            if single_bm is not None:
                if rd is not None and rd > 0.0:
                    raw_tok_sum += to
                    raw_dur_sum += rd
                    single_bm[0] += to
                    single_bm[1] += rd
                elif not is_nat:
                    single_bm[2] += to
            else:
                slot = bm_get(mk)
                if slot is None:
                    slot = [0, 0.0, 0]
                    bm_rollup[mk] = slot
                if rd is not None and rd > 0.0:
                    raw_tok_sum += to
                    raw_dur_sum += rd
                    slot[0] += to
                    slot[1] += rd
                elif not is_nat:
                    slot[2] += to
            if ti >= 10_000:
                sp_mk = single_model_key if single_model_key is not None else mk
                cr_ratio = cr / ti
                if cr_ratio >= 0.80:
                    hi_durs_by_mod[sp_mk].append(d)
                    if t_val is not None:
                        hi_ttfts_by_mod[sp_mk].append(t_val)
                elif cr_ratio < 0.50:
                    lo_durs_by_mod[sp_mk].append(d)
                    if t_val is not None:
                        lo_ttfts_by_mod[sp_mk].append(t_val)

    if single_model_key is not None:
        mod_call_cnts[single_model_key] = n
        if single_bm is not None and (single_bm[1] > 0.0 or single_bm[2] > 0):
            bm_rollup[single_model_key] = single_bm

    active_mins = len(min_acc)
    rpm_avg = round(n / active_mins, 1) if active_mins > 0 else 0.0
    rpm_peak = 0
    max_min_tok = 0
    for mc_v in min_acc.values():
        if mc_v[0] > rpm_peak:
            rpm_peak = mc_v[0]
        if mc_v[1] > max_min_tok:
            max_min_tok = mc_v[1]
    tpm_avg_k = round((tot_tok / active_mins) / 1000.0, 1) if active_mins > 0 else 0.0
    tpm_peak_k = round(max_min_tok / 1000.0, 1) if active_mins > 0 else 0.0

    cache_speedup = _compute_stratified_cache_speedup(hi_ttfts_by_mod, lo_ttfts_by_mod, "ttft")
    if cache_speedup is None:
        cache_speedup = _compute_stratified_cache_speedup(hi_durs_by_mod, lo_durs_by_mod, "dur")

    if durs:
        durs.sort()
        dur_p50: float | None = round(_percentile_sorted(durs, 0.5), 2)
        dur_p95: float | None = round(_percentile_sorted(durs, 0.95), 2)
    else:
        dur_p50 = None
        dur_p95 = None

    if ttfts:
        ttfts.sort()
        ttft_p50: float | None = round(_percentile_sorted(ttfts, 0.5), 2)
        ttft_p95: float | None = round(_percentile_sorted(ttfts, 0.95), 2)
    else:
        ttft_p50 = None
        ttft_p95 = None

    vis_tps = round(vis_tok_sum / dur_sum, 1) if dur_sum > 0.0 else 0.0
    e2e_tps = round(e2e_tok_sum / dur_sum, 1) if dur_sum > 0.0 else 0.0
    raw_tps = round(raw_tok_sum / raw_dur_sum, 1) if raw_dur_sum > 0.0 else None
    dom_sub = max(sub_counts.items(), key=lambda kv: kv[1])[0] if sub_counts else "std"
    root_sess_cnt = len(root_sids_str) if (single_model_key is not None or use_str_roots) else len(root_sids_pair)
    err_break = (
        [[k, v[0], v[1]] for k, v in sorted(err_acc.items(), key=lambda kv: (-kv[1][0], kv[0]))[:4]]
        if (collect_err_break and err_acc)
        else []
    )

    return {
        "tot_tok": tot_tok,
        "in_tot": in_tot,
        "uncached": uncached,
        "c_read": c_read,
        "c_write": c_write,
        "out_tot": out_tot,
        "reas_tot": reas_tot,
        "cost_sum": cost_sum,
        "saved_sum": saved_sum,
        "retry_cnt": retry_cnt,
        "compaction_cnt": compaction_cnt,
        "warm_in": warm_in,
        "warm_cr": warm_cr,
        "vis_tps": vis_tps,
        "e2e_tps": e2e_tps,
        "raw_tps": raw_tps,
        "e2e_tok_sum": e2e_tok_sum,
        "dur_sum": dur_sum,
        "bm_rollup": bm_rollup,
        "has_non_native": has_non_native,
        "mod_call_cnts": mod_call_cnts,
        "root_sess_cnt": root_sess_cnt,
        "dom_sub": dom_sub,
        "t3_out_tok": t3_out_tok,
        "t3_cost": t3_cost,
        "err_break": err_break,
        "stats": {
            "activeMins": active_mins,
            "rpmAvg": rpm_avg,
            "rpmPeak": rpm_peak,
            "tpmAvgK": tpm_avg_k,
            "tpmPeakK": tpm_peak_k,
            "durP50": dur_p50,
            "durP95": dur_p95,
            "durN": len(durs),
            "ttftP50": ttft_p50,
            "ttftP95": ttft_p95,
            "ttftN": len(ttfts),
            "cacheSpeedup": cache_speedup,
        },
    }


def _accumulate_model_group_t(
    rows: list[tuple[Any, ...]],
    *,
    model_key: tuple[str, str],
    root_sid_map: dict[tuple[str, str], str],
    has_parents: bool = True,
    collect_sub: bool = False,
    collect_t3: bool = False,
    collect_err_break: bool = False,
) -> dict[str, Any]:
    """Single-pass per-model raw accumulator mergeable upward into harnesses & KPI (eliminates 3x scans)."""
    n = len(rows)
    mpf = model_key[0]
    tot_tok = 0
    in_tot = 0
    uncached = 0
    c_read = 0
    c_write = 0
    out_tot = 0
    reas_tot = 0
    cost_sum = 0.0
    saved_sum = 0.0
    retry_cnt = 0
    compaction_cnt = 0
    warm_in = 0
    warm_cr = 0
    vis_tok_sum = 0
    e2e_tok_sum = 0
    dur_sum = 0.0
    raw_tok_sum = 0
    raw_dur_sum = 0.0
    has_non_native = False
    t3_out_tok = 0
    t3_cost = 0.0

    min_acc: dict[int, list[int]] = {}
    min_acc_get = min_acc.get
    durs: list[float] = []
    ttfts: list[float] = []
    hi_durs: list[float] = []
    lo_durs: list[float] = []
    hi_ttfts: list[float] = []
    lo_ttfts: list[float] = []
    single_bm = [0, 0.0, 0]
    root_sids_str: set[str] = set()
    sub_counts: dict[str, int] = defaultdict(int)
    err_acc: dict[str, list[Any]] = {}

    durs_append = durs.append
    ttfts_append = ttfts.append
    rsm_get = root_sid_map.get if has_parents else None
    rs_str_add = root_sids_str.add

    for r in rows:
        ti = r[_I_TIN]
        cr = r[_I_CR]
        ttok = r[_I_TTOK]
        ot = r[_I_OUT]
        cost_v = r[_I_COST]
        tot_tok += ttok
        in_tot += ti
        uncached += r[_I_UNC]
        c_read += cr
        c_write += r[_I_CW]
        out_tot += ot
        reas_tot += r[_I_REAS]
        cost_sum += cost_v
        saved_sum += r[_I_SAVED]
        if r[_I_IS_RETRY_EFF]:
            retry_cnt += 1
            if collect_err_break:
                ek = r[_I_ERR_KIND]
                es = r[_I_ERR_SUM]
                if not ek:
                    is_ret_only = (r[_I_RETRY] or int(r[_I_RCNT] or 0) > 0) and not r[_I_ERR]
                    ek = "retry_recovered" if is_ret_only else "other_error"
                eb_slot = err_acc.get(ek)
                if eb_slot is None:
                    err_acc[ek] = [1, es]
                else:
                    eb_slot[0] += 1
                    if not eb_slot[1] and es:
                        eb_slot[1] = es
        if r[_I_COMP]:
            compaction_cnt += 1
        elif r[_I_TIDX] > 1:
            warm_in += ti
            warm_cr += cr

        sid_v = r[_I_SID]
        rs_str_add(rsm_get((mpf, sid_v), sid_v) if rsm_get is not None else sid_v)

        if collect_sub:
            sub_counts[r[_I_MSUB] or "std"] += 1
        if collect_t3 and r[_I_CLIENT] == "t3":
            t3_out_tok += ot
            t3_cost += cost_v

        is_nat = bool(r[_I_NATIVE])
        if not is_nat:
            has_non_native = True

        mb = int(r[_I_TS] // 60.0)
        mc = min_acc_get(mb)
        if mc is None:
            min_acc[mb] = [1, ttok]
        else:
            mc[0] += 1
            mc[1] += ttok

        ttft_raw = r[_I_TTFT]
        t_val: float | None = float(ttft_raw) if (ttft_raw is not None and not r[_I_IS_RETRY_EFF]) else None
        if t_val is not None:
            ttfts_append(t_val)

        d = r[_I_MEAS_DUR]
        if d > 0.0:
            to = r[_I_TOT_OUT]
            vis_tok_sum += r[_I_VIS_OUT]
            e2e_tok_sum += to
            dur_sum += d
            durs_append(d)
            rd = r[_I_RAW_DEC]
            if rd is not None and rd > 0.0:
                raw_tok_sum += to
                raw_dur_sum += rd
                single_bm[0] += to
                single_bm[1] += rd
            elif not is_nat:
                single_bm[2] += to
            if ti >= 10_000:
                cr_ratio = cr / ti
                if cr_ratio >= 0.80:
                    hi_durs.append(d)
                    if t_val is not None:
                        hi_ttfts.append(t_val)
                elif cr_ratio < 0.50:
                    lo_durs.append(d)
                    if t_val is not None:
                        lo_ttfts.append(t_val)

    bm_rollup = {model_key: single_bm} if (single_bm[1] > 0.0 or single_bm[2] > 0) else {}
    dom_sub = max(sub_counts.items(), key=lambda kv: kv[1])[0] if sub_counts else "std"
    err_break = (
        [[k, v[0], v[1]] for k, v in sorted(err_acc.items(), key=lambda kv: (-kv[1][0], kv[0]))[:4]]
        if (collect_err_break and err_acc)
        else []
    )
    return {
        "pf": mpf,
        "model_key": model_key,
        "n": n,
        "tot_tok": tot_tok,
        "in_tot": in_tot,
        "uncached": uncached,
        "c_read": c_read,
        "c_write": c_write,
        "out_tot": out_tot,
        "reas_tot": reas_tot,
        "cost_sum": cost_sum,
        "saved_sum": saved_sum,
        "retry_cnt": retry_cnt,
        "compaction_cnt": compaction_cnt,
        "warm_in": warm_in,
        "warm_cr": warm_cr,
        "vis_tok_sum": vis_tok_sum,
        "e2e_tok_sum": e2e_tok_sum,
        "dur_sum": dur_sum,
        "raw_tok_sum": raw_tok_sum,
        "raw_dur_sum": raw_dur_sum,
        "has_non_native": has_non_native,
        "t3_out_tok": t3_out_tok,
        "t3_cost": t3_cost,
        "min_acc": min_acc,
        "durs": durs,
        "ttfts": ttfts,
        "hi_durs_by_mod": {model_key: hi_durs} if hi_durs else {},
        "lo_durs_by_mod": {model_key: lo_durs} if lo_durs else {},
        "hi_ttfts_by_mod": {model_key: hi_ttfts} if hi_ttfts else {},
        "lo_ttfts_by_mod": {model_key: lo_ttfts} if lo_ttfts else {},
        "bm_rollup": bm_rollup,
        "mod_call_cnts": {model_key: n},
        "root_sids_str": root_sids_str,
        "dom_sub": dom_sub,
        "err_break": err_break,
    }


def _finalize_group_accum(acc: dict[str, Any], *, root_sess_cnt: int | None = None) -> dict[str, Any]:
    """Finalize a raw single-model or merged group accumulator into the exact `_compute_group_metrics_t` shape."""
    n = acc["n"]
    if n == 0:
        return _compute_group_metrics_t([])
    min_acc = acc["min_acc"]
    active_mins = len(min_acc)
    rpm_avg = round(n / active_mins, 1) if active_mins > 0 else 0.0
    rpm_peak = 0
    max_min_tok = 0
    for mc_v in min_acc.values():
        if mc_v[0] > rpm_peak:
            rpm_peak = mc_v[0]
        if mc_v[1] > max_min_tok:
            max_min_tok = mc_v[1]
    tot_tok = acc["tot_tok"]
    tpm_avg_k = round((tot_tok / active_mins) / 1000.0, 1) if active_mins > 0 else 0.0
    tpm_peak_k = round(max_min_tok / 1000.0, 1) if active_mins > 0 else 0.0

    cache_speedup = _compute_stratified_cache_speedup(acc["hi_ttfts_by_mod"], acc["lo_ttfts_by_mod"], "ttft")
    if cache_speedup is None:
        cache_speedup = _compute_stratified_cache_speedup(acc["hi_durs_by_mod"], acc["lo_durs_by_mod"], "dur")

    durs_src = acc["durs"]
    if durs_src:
        durs_s = sorted(durs_src)
        dur_p50: float | None = round(_percentile_sorted(durs_s, 0.5), 2)
        dur_p95: float | None = round(_percentile_sorted(durs_s, 0.95), 2)
    else:
        dur_p50 = None
        dur_p95 = None

    ttfts_src = acc["ttfts"]
    if ttfts_src:
        ttfts_s = sorted(ttfts_src)
        ttft_p50: float | None = round(_percentile_sorted(ttfts_s, 0.5), 2)
        ttft_p95: float | None = round(_percentile_sorted(ttfts_s, 0.95), 2)
    else:
        ttft_p50 = None
        ttft_p95 = None

    dur_sum = acc["dur_sum"]
    raw_dur_sum = acc["raw_dur_sum"]
    vis_tps = round(acc["vis_tok_sum"] / dur_sum, 1) if dur_sum > 0.0 else 0.0
    e2e_tps = round(acc["e2e_tok_sum"] / dur_sum, 1) if dur_sum > 0.0 else 0.0
    raw_tps = round(acc["raw_tok_sum"] / raw_dur_sum, 1) if raw_dur_sum > 0.0 else None
    rs_cnt = root_sess_cnt if root_sess_cnt is not None else len(acc["root_sids_str"])

    return {
        "tot_tok": tot_tok,
        "in_tot": acc["in_tot"],
        "uncached": acc["uncached"],
        "c_read": acc["c_read"],
        "c_write": acc["c_write"],
        "out_tot": acc["out_tot"],
        "reas_tot": acc["reas_tot"],
        "cost_sum": acc["cost_sum"],
        "saved_sum": acc["saved_sum"],
        "retry_cnt": acc["retry_cnt"],
        "compaction_cnt": acc["compaction_cnt"],
        "warm_in": acc["warm_in"],
        "warm_cr": acc["warm_cr"],
        "vis_tps": vis_tps,
        "e2e_tps": e2e_tps,
        "raw_tps": raw_tps,
        "e2e_tok_sum": acc["e2e_tok_sum"],
        "dur_sum": dur_sum,
        "bm_rollup": acc["bm_rollup"],
        "has_non_native": acc["has_non_native"],
        "mod_call_cnts": acc["mod_call_cnts"],
        "root_sess_cnt": rs_cnt,
        "dom_sub": acc["dom_sub"],
        "t3_out_tok": acc["t3_out_tok"],
        "t3_cost": acc["t3_cost"],
        "err_break": acc["err_break"],
        "stats": {
            "activeMins": active_mins,
            "rpmAvg": rpm_avg,
            "rpmPeak": rpm_peak,
            "tpmAvgK": tpm_avg_k,
            "tpmPeakK": tpm_peak_k,
            "durP50": dur_p50,
            "durP95": dur_p95,
            "durN": len(durs_src),
            "ttftP50": ttft_p50,
            "ttftP95": ttft_p95,
            "ttftN": len(ttfts_src),
            "cacheSpeedup": cache_speedup,
        },
    }


def _merge_group_accums(accums: list[dict[str, Any]], *, single_pf: bool) -> dict[str, Any]:
    """Merge disjoint per-model raw accumulators into harness/KPI metrics with zero extra row scans."""
    if not accums:
        return _compute_group_metrics_t([])
    if len(accums) == 1:
        return _finalize_group_accum(accums[0])

    n = 0
    tot_tok = 0
    in_tot = 0
    uncached = 0
    c_read = 0
    c_write = 0
    out_tot = 0
    reas_tot = 0
    cost_sum = 0.0
    saved_sum = 0.0
    retry_cnt = 0
    compaction_cnt = 0
    warm_in = 0
    warm_cr = 0
    vis_tok_sum = 0
    e2e_tok_sum = 0
    dur_sum = 0.0
    raw_tok_sum = 0
    raw_dur_sum = 0.0
    has_non_native = False
    t3_out_tok = 0
    t3_cost = 0.0

    min_acc: dict[int, list[int]] = {}
    min_acc_get = min_acc.get
    durs: list[float] = []
    ttfts: list[float] = []
    hi_durs_by_mod: dict[tuple[str, str], list[float]] = {}
    lo_durs_by_mod: dict[tuple[str, str], list[float]] = {}
    hi_ttfts_by_mod: dict[tuple[str, str], list[float]] = {}
    lo_ttfts_by_mod: dict[tuple[str, str], list[float]] = {}
    bm_rollup: dict[tuple[str, str], list[Any]] = {}
    mod_call_cnts: dict[tuple[str, str], int] = {}
    root_sids_str: set[str] = set()
    root_sids_pair: set[tuple[str, str]] = set()

    for a in accums:
        n += a["n"]
        tot_tok += a["tot_tok"]
        in_tot += a["in_tot"]
        uncached += a["uncached"]
        c_read += a["c_read"]
        c_write += a["c_write"]
        out_tot += a["out_tot"]
        reas_tot += a["reas_tot"]
        cost_sum += a["cost_sum"]
        saved_sum += a["saved_sum"]
        retry_cnt += a["retry_cnt"]
        compaction_cnt += a["compaction_cnt"]
        warm_in += a["warm_in"]
        warm_cr += a["warm_cr"]
        vis_tok_sum += a["vis_tok_sum"]
        e2e_tok_sum += a["e2e_tok_sum"]
        dur_sum += a["dur_sum"]
        raw_tok_sum += a["raw_tok_sum"]
        raw_dur_sum += a["raw_dur_sum"]
        if a["has_non_native"]:
            has_non_native = True
        t3_out_tok += a["t3_out_tok"]
        t3_cost += a["t3_cost"]

        for mb, mc in a["min_acc"].items():
            cur = min_acc_get(mb)
            if cur is None:
                min_acc[mb] = [mc[0], mc[1]]
            else:
                cur[0] += mc[0]
                cur[1] += mc[1]
        if a["durs"]:
            durs.extend(a["durs"])
        if a["ttfts"]:
            ttfts.extend(a["ttfts"])
        if a["hi_durs_by_mod"]:
            hi_durs_by_mod.update(a["hi_durs_by_mod"])
        if a["lo_durs_by_mod"]:
            lo_durs_by_mod.update(a["lo_durs_by_mod"])
        if a["hi_ttfts_by_mod"]:
            hi_ttfts_by_mod.update(a["hi_ttfts_by_mod"])
        if a["lo_ttfts_by_mod"]:
            lo_ttfts_by_mod.update(a["lo_ttfts_by_mod"])
        if a["bm_rollup"]:
            bm_rollup.update(a["bm_rollup"])
        mod_call_cnts.update(a["mod_call_cnts"])
        if single_pf:
            root_sids_str.update(a["root_sids_str"])
        else:
            apf = a["pf"]
            for sid in a["root_sids_str"]:
                root_sids_pair.add((apf, sid))

    merged = {
        "n": n,
        "tot_tok": tot_tok,
        "in_tot": in_tot,
        "uncached": uncached,
        "c_read": c_read,
        "c_write": c_write,
        "out_tot": out_tot,
        "reas_tot": reas_tot,
        "cost_sum": cost_sum,
        "saved_sum": saved_sum,
        "retry_cnt": retry_cnt,
        "compaction_cnt": compaction_cnt,
        "warm_in": warm_in,
        "warm_cr": warm_cr,
        "vis_tok_sum": vis_tok_sum,
        "e2e_tok_sum": e2e_tok_sum,
        "dur_sum": dur_sum,
        "raw_tok_sum": raw_tok_sum,
        "raw_dur_sum": raw_dur_sum,
        "has_non_native": has_non_native,
        "t3_out_tok": t3_out_tok,
        "t3_cost": t3_cost,
        "min_acc": min_acc,
        "durs": durs,
        "ttfts": ttfts,
        "hi_durs_by_mod": hi_durs_by_mod,
        "lo_durs_by_mod": lo_durs_by_mod,
        "hi_ttfts_by_mod": hi_ttfts_by_mod,
        "lo_ttfts_by_mod": lo_ttfts_by_mod,
        "bm_rollup": bm_rollup,
        "mod_call_cnts": mod_call_cnts,
        "root_sids_str": root_sids_str,
        "dom_sub": "std",
        "err_break": [],
    }
    return _finalize_group_accum(merged, root_sess_cnt=len(root_sids_str) if single_pf else len(root_sids_pair))


def _compute_session_metrics_t(rows: list[tuple[Any, ...]]) -> dict[str, Any]:
    """Lean single-pass accumulator for session & child rollups (skips minute histograms & dur percentiles)."""
    tot_tok = 0
    in_tot = 0
    c_read = 0
    c_write = 0
    out_tot = 0
    cost_sum = 0.0
    warm_in = 0
    warm_cr = 0
    dur_tool_sum = 0.0
    gap_sum = 0.0
    vis_tok_sum = 0
    e2e_tok_sum = 0
    dur_sum = 0.0
    raw_tok_sum = 0
    raw_dur_sum = 0.0
    has_non_native = False
    ttfts: list[float] = []
    bm_rollup: dict[tuple[str, str], list[Any]] = {}
    m_cnt: dict[str, int] = defaultdict(int)

    for r in rows:
        ti = r[_I_TIN]
        cr = r[_I_CR]
        tot_tok += r[_I_TTOK]
        in_tot += ti
        c_read += cr
        c_write += r[_I_CW]
        out_tot += r[_I_OUT]
        cost_sum += r[_I_COST]
        if not r[_I_COMP] and r[_I_TIDX] > 1:
            warm_in += ti
            warm_cr += cr
        dur_tool_sum += (r[_I_DUR] or 0.0) + (r[_I_TOOL] or 0.0)
        gap_sum += r[_I_GAP] or 0.0

        md = r[_I_MODEL]
        m_cnt[md] += 1
        is_nat = bool(r[_I_NATIVE])
        if not is_nat:
            has_non_native = True
        ttft_raw = r[_I_TTFT]
        if ttft_raw is not None and not r[_I_IS_RETRY_EFF]:
            ttfts.append(float(ttft_raw))
        d = r[_I_MEAS_DUR]
        if d > 0.0:
            to = r[_I_TOT_OUT]
            vis_tok_sum += r[_I_VIS_OUT]
            e2e_tok_sum += to
            dur_sum += d
            mk = (r[_I_PF], md)
            slot = bm_rollup.get(mk)
            if slot is None:
                slot = [0, 0.0, 0]
                bm_rollup[mk] = slot
            rd = r[_I_RAW_DEC]
            if rd is not None and rd > 0.0:
                raw_tok_sum += to
                raw_dur_sum += rd
                slot[0] += to
                slot[1] += rd
            elif not is_nat:
                slot[2] += to

    ttft_p50: float | None = None
    if ttfts:
        ttfts.sort()
        ttft_p50 = round(_percentile_sorted(ttfts, 0.5), 2)
    dom_model = max(m_cnt.items(), key=lambda kv: kv[1])[0] if m_cnt else ""
    return {
        "tot_tok": tot_tok,
        "in_tot": in_tot,
        "c_read": c_read,
        "c_write": c_write,
        "out_tot": out_tot,
        "cost_sum": cost_sum,
        "warm_in": warm_in,
        "warm_cr": warm_cr,
        "dur_tool_sum": dur_tool_sum,
        "gap_sum": gap_sum,
        "vis_tps": round(vis_tok_sum / dur_sum, 1) if dur_sum > 0.0 else 0.0,
        "e2e_tps": round(e2e_tok_sum / dur_sum, 1) if dur_sum > 0.0 else 0.0,
        "raw_tps": round(raw_tok_sum / raw_dur_sum, 1) if raw_dur_sum > 0.0 else None,
        "e2e_tok_sum": e2e_tok_sum,
        "dur_sum": dur_sum,
        "bm_rollup": bm_rollup,
        "has_non_native": has_non_native,
        "ttft_p50": ttft_p50,
        "dom_model": dom_model,
    }


def _fetch_scoped_sessions(
    con: sqlite3.Connection,
    win_keys: list[tuple[str, str]],
) -> tuple[dict[tuple[str, str], dict[str, str]], dict[tuple[str, str], str]]:
    """Fetch ONLY active window sessions + their ancestor chains (depth<=8) via PK index."""
    if not win_keys:
        return {}, {}
    sess_meta: dict[tuple[str, str], dict[str, str]] = {}
    for off in range(0, len(win_keys), 200):
        chunk = win_keys[off : off + 200]
        vals_sql = ",".join("(?,?,0)" for _ in chunk)
        params: list[Any] = []
        for pf_v, sid_v in chunk:
            params.append(pf_v)
            params.append(sid_v)
        q = (
            f"WITH RECURSIVE anc(pf, sid, depth) AS ("
            f"VALUES {vals_sql} "
            f"UNION "
            f"SELECT s.platform, TRIM(s.parent_session_id), anc.depth + 1 "
            f"FROM anc JOIN sessions s ON s.platform = anc.pf AND s.session_id = anc.sid "
            f"WHERE TRIM(s.parent_session_id) != '' AND anc.depth < 8"
            f") "
            f"SELECT s.platform, s.session_id, s.title, s.client, s.extra_tag, s.parent_session_id, s.role_label "
            f"FROM sessions s "
            f"JOIN (SELECT DISTINCT pf, sid FROM anc) a ON s.platform = a.pf AND s.session_id = a.sid"
        )
        for pf_v, sid_v, title_v, cli_v, tag_v, pid_v, role_v in con.execute(q, params).fetchall():
            sess_meta[(pf_v, sid_v)] = {
                "title": title_v,
                "client": cli_v,
                "extra_tag": tag_v,
                "parent_session_id": pid_v,
                "role_label": role_v,
            }

    root_sid_map: dict[tuple[str, str], str] = {}
    for mpf, msid in sess_meta:
        cur = msid
        seen = {cur}
        for _ in range(8):
            meta = sess_meta.get((mpf, cur))
            if not meta:
                break
            pid = str(meta.get("parent_session_id") or "").strip()
            if not pid or pid in seen:
                break
            seen.add(pid)
            cur = pid
        root_sid_map[(mpf, msid)] = cur
    return sess_meta, root_sid_map


def _fetch_scoped_bounds(
    con: sqlite3.Connection,
    keys: list[tuple[str, str]],
    *,
    client: str = "all",
    mod: str | None = None,
) -> dict[tuple[str, str], tuple[float, float, int]]:
    """Fetch `(min_ts, max_ts, call_count)` strictly for active `(platform, session_id)` keys."""
    if not keys:
        return {}
    bounds: dict[tuple[str, str], tuple[float, float, int]] = {}
    where_parts: list[str] = []
    extra_params: list[Any] = []
    if client in ("native", "t3"):
        where_parts.append("c.client = ?")
        extra_params.append(client)
    if mod:
        where_parts.append("c.model_display = ?")
        extra_params.append(mod)
    where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
    for off in range(0, len(keys), 200):
        chunk = keys[off : off + 200]
        vals_sql = ",".join("(?,?)" for _ in chunk)
        params: list[Any] = []
        for pf_v, sid_v in chunk:
            params.append(pf_v)
            params.append(sid_v)
        if extra_params:
            params.extend(extra_params)
        q = (
            f"WITH _k(pf, sid) AS (VALUES {vals_sql}) "
            f"SELECT c.platform, c.session_id, MIN(c.ts), MAX(c.ts), COUNT(*) "
            f"FROM _k JOIN calls c ON c.platform = _k.pf AND c.session_id = _k.sid"
            f"{where_sql} "
            f"GROUP BY c.platform, c.session_id"
        )
        for pf_v, sid_v, min_t, max_t, cnt_v in con.execute(q, params).fetchall():
            bounds[(pf_v, sid_v)] = (float(min_t or 0.0), float(max_t or 0.0), int(cnt_v or 0))
    return bounds


def _format_turn_ver_line(
    turn_index: Any,
    ts: Any,
    model_display: Any,
    client: Any,
    uncached_input: Any,
    cache_read: Any,
    cache_write: Any,
    output_tokens: Any,
    reasoning_tokens: Any,
    total_input: Any,
    total_tokens: Any,
    cost_usd: Any,
    saved_usd: Any,
    duration_sec: Any,
    ttft_sec: Any,
    decode_sec: Any,
    tool_sec: Any,
    gap_sec: Any,
    has_native_timing: Any,
    is_error: Any,
    is_retry: Any,
    is_compaction: Any,
    retry_count: Any,
    error_kind: Any = "",
    error_summary: Any = "",
) -> tuple[float, int, str]:
    """Format a single call row into a canonical sort-keyed line for `turnsVer` hashing."""
    ts_f = round(float(ts or 0.0), 3)
    tidx_i = int(turn_index or 0)
    line = (
        f"{tidx_i}|{ts_f:.3f}|{model_display or ''}|{client or 'native'}|"
        f"{int(uncached_input or 0)}|{int(cache_read or 0)}|{int(cache_write or 0)}|"
        f"{int(output_tokens or 0)}|{int(reasoning_tokens or 0)}|"
        f"{int(total_input or 0)}|{int(total_tokens or 0)}|"
        f"{float(cost_usd or 0.0):.5f}|{float(saved_usd or 0.0):.5f}|"
        f"{'' if duration_sec is None else f'{float(duration_sec):.3f}'}|"
        f"{'' if ttft_sec is None else f'{float(ttft_sec):.3f}'}|"
        f"{'' if decode_sec is None else f'{float(decode_sec):.3f}'}|"
        f"{float(tool_sec or 0.0):.2f}|{float(gap_sec or 0.0):.1f}|"
        f"{int(bool(has_native_timing))}|{int(bool(is_error))}|{int(bool(is_retry))}|"
        f"{int(bool(is_compaction))}|{int(retry_count or 0)}|"
        f"{error_kind or ''}|{error_summary or ''}\n"
    )
    return (ts_f, tidx_i, line)


def _digest_turn_ver_entries(entries: list[tuple[float, int, str]]) -> str:
    """Compute a deterministic 12-char SHA-256 fingerprint over a session's full canonical turns."""
    h = hashlib.sha256()
    n = len(entries)
    if n == 0:
        h.update(b"v2|0\n")
        return h.hexdigest()[:12]
    is_sorted = True
    prev = entries[0]
    for i in range(1, n):
        cur = entries[i]
        if cur < prev:
            is_sorted = False
            break
        prev = cur
    if not is_sorted:
        entries = sorted(entries)
    h.update(f"v2|{n}|{entries[0][0]:.3f}|{entries[-1][0]:.3f}\n".encode("ascii"))
    h.update("".join(e[2] for e in entries).encode("utf-8", errors="replace"))
    return h.hexdigest()[:12]


def _compute_turns_ver_from_enriched(rows: list[tuple[Any, ...]]) -> str:
    """Canonical `turnsVer` digest over enriched call tuples (complete session rows)."""
    if not rows:
        return _digest_turn_ver_entries([])
    entries = [
        _format_turn_ver_line(
            r[_I_TIDX],
            r[_I_TS],
            r[_I_MODEL],
            r[_I_CLIENT],
            r[_I_UNC],
            r[_I_CR],
            r[_I_CW],
            r[_I_OUT],
            r[_I_REAS],
            r[_I_TIN],
            r[_I_TTOK],
            r[_I_COST],
            r[_I_SAVED],
            r[_I_DUR],
            r[_I_TTFT],
            r[_I_DEC],
            r[_I_TOOL],
            r[_I_GAP],
            r[_I_NATIVE],
            r[_I_ERR],
            r[_I_RETRY],
            r[_I_COMP],
            r[_I_RCNT],
            r[_I_ERR_KIND],
            r[_I_ERR_SUM],
        )
        for r in rows
    ]
    return _digest_turn_ver_entries(entries)


def _compute_turns_ver_from_dicts(rows: list[dict[str, Any]]) -> str:
    """Canonical `turnsVer` digest over dict rows (used by `get_session_all_turns`)."""
    if not rows:
        return _digest_turn_ver_entries([])
    entries = [
        _format_turn_ver_line(
            r.get("turn_index"),
            r.get("ts"),
            r.get("model_display"),
            r.get("client"),
            r.get("uncached_input"),
            r.get("cache_read"),
            r.get("cache_write"),
            r.get("output_tokens"),
            r.get("reasoning_tokens"),
            r.get("total_input"),
            r.get("total_tokens"),
            r.get("cost_usd"),
            r.get("saved_usd"),
            r.get("duration_sec"),
            r.get("ttft_sec"),
            r.get("decode_sec"),
            r.get("tool_sec"),
            r.get("gap_sec"),
            r.get("has_native_timing"),
            r.get("is_error"),
            r.get("is_retry"),
            r.get("is_compaction"),
            r.get("retry_count"),
            r.get("error_kind"),
            r.get("error_summary"),
        )
        for r in rows
    ]
    return _digest_turn_ver_entries(entries)


def _fetch_canonical_turns_ver(
    con: sqlite3.Connection,
    keys: list[tuple[str, str]],
) -> dict[tuple[str, str], str]:
    """Compute canonical `turnsVer` directly from SQLite for cross-boundary or filtered sessions."""
    if not keys:
        return {}
    out: dict[tuple[str, str], str] = {}
    for off in range(0, len(keys), 200):
        chunk = keys[off : off + 200]
        vals_sql = ",".join("(?,?)" for _ in chunk)
        params: list[Any] = []
        for pf_v, sid_v in chunk:
            params.append(pf_v)
            params.append(sid_v)
        q = (
            f"WITH _k(pf, sid) AS (VALUES {vals_sql}) "
            f"SELECT c.platform, c.session_id, {_TURNS_VER_COLS_C} "
            f"FROM _k JOIN calls c ON c.platform = _k.pf AND c.session_id = _k.sid "
            f"ORDER BY c.platform, c.session_id, c.ts ASC, c.turn_index ASC"
        )
        by_key: dict[tuple[str, str], list[tuple[float, int, str]]] = defaultdict(list)
        for row in con.execute(q, params).fetchall():
            by_key[(row[0], row[1])].append(_format_turn_ver_line(*row[2:]))
        for bk in chunk:
            out[bk] = _digest_turn_ver_entries(by_key.get(bk, []))
    return out


_compute_turns_ver = _compute_turns_ver_from_enriched


class _Window(NamedTuple):
    kpi: dict
    harnesses: list
    series: dict
    models: list
    lengths: dict
    hours: list
    gaps: list
    gap_bins: list
    fits: dict


class _PlatformWindowPart(NamedTuple):
    harness_card: dict
    kpi_pf: dict
    models_pf: list
    series_pf: dict
    agg_pf: dict
    call_timeline_pf: dict
    len_bins_pf: dict
    hours_pf: list
    gap_acc_pf: list
    local_fit_map_pf: dict
    series_meta: dict


def _part_size(value: Any) -> int:
    # Charge shared scalars conservatively. No calls, raw fit points or session rows retained.
    size = sys.getsizeof(value)
    if isinstance(value, dict):
        size += sum(sys.getsizeof(k) + _part_size(v) for k, v in value.items())
    elif isinstance(value, (list, tuple)):
        size += sum(map(_part_size, value))
    return size


class _PageArgs(NamedTuple):
    page: int
    size: int
    fold: bool
    batch_key: str | None
    batch_page: int
    batch_size: int


def _window_calls(con, cols, start, end, client, platform=None, sids=None):
    sql = f"SELECT {cols} FROM calls"
    params = []
    if platform:
        sql += " INDEXED BY idx_calls_pf_ts_turn" if sids is None else " INDEXED BY idx_calls_pf_sess_ts_turn"
    sql += " WHERE ts >= ? AND ts < ?"
    params.extend((start, end))
    if platform:
        if isinstance(platform, list):
            sql += " AND platform IN (" + ",".join("?" for _ in platform) + ")"
            params.extend(platform)
        else:
            sql += " AND platform = ?"
            params.append(platform)
    if client != "all":
        sql += " AND client = ?"
        params.append(client)
    if sids is not None:
        sql += " AND session_id IN (" + ",".join("?" for _ in sids) + ")"
        params.extend(sids)
    if sids is None:
        sql += " ORDER BY ts, turn_index, rowid"
    return con.execute(sql, params)


def _page_window_counts(con, platform, start, end, client):
    sql = ("SELECT session_id, MIN(ts), MAX(ts), COUNT(*) FROM calls "
           "INDEXED BY idx_calls_pf_sess_ts_turn WHERE platform = ? AND ts >= ? AND ts < ?")
    args = [platform, start, end]
    if client != "all":
        sql += " AND client = ?"
        args.append(client)
    return {(platform, sid): (lo, hi, n) for sid, lo, hi, n in con.execute(sql + " GROUP BY session_id", args)}


def _batch_rollups(con, keys, rows, start, end, client):
    """Only one-turn, childless members qualify. Match the rounding of individual rollups."""
    by_pf = defaultdict(list)
    for platform, sid in keys:
        by_pf[platform].append(sid)
    values = {}
    if rows is not None:
        for r in rows:
            key = (r[_I_PF], r[_I_SID])
            if key in keys:
                values[key] = (r[_I_TTOK], r[_I_OUT], r[_I_COST], r[_I_DUR], r[_I_TOOL], r[_I_CR], r[_I_TIN], r[_I_MODEL])
    else:
        cols = "session_id,total_tokens,output_tokens,cost_usd,duration_sec,tool_sec,cache_read,total_input,model_display"
        for platform, sids in by_pf.items():
            for i in range(0, len(sids), 400):
                for sid, *v in _window_calls(con, cols, start, end, client, platform, sids[i:i+400]):
                    values[platform, sid] = v
    return values


def _plan_page(con, args, counts, meta, roots, bounds, filtered, sky_runs, rows, start, end, client, now, year):
    """Rank lightweight roots and fold the entire scope before requesting any turn digests."""
    members = defaultdict(list)
    for key in counts:
        members[key[0], roots.get(key, key[1])].append(key)
    latest, earliest, batch_for = {}, {}, {}
    children = 0
    for key, keys in members.items():
        children += len(keys) - int(key in keys)
        first = min(counts[k][0] for k in keys)
        last = max(counts[k][1] for k in keys)
        rb = bounds.get(key)
        main = counts[key][2] if key in counts else sum(counts[k][2] for k in keys)
        if rb and (rb[0] < start or rb[1] >= end) and key in filtered:
            lo, hi, main = filtered[key]
            first, last = min(first, lo), max(last, hi)
        for child in keys:
            if child != key and child in bounds:
                first = min(first, bounds[child][0])
                last = max(last, bounds[child][1])
        latest[key], earliest[key] = last, first
        if keys == [key] and main == counts[key][2] == 1:
            info = meta.get(key, {})
            title = info.get("title") or f"{key[0]} 会话 {key[1][:8]}"
            norm = re.sub(r"\s+", " ", title.strip())[:28].lower()
            if norm:
                batch_for[key] = f"{key[0]}|{info.get('client') or 'native'}|{norm}"
    for run in sky_runs:
        latest["Codex", run["id"]] = run["endTs"]
    ordered = sorted(latest, key=lambda k: (-latest[k], *k))
    buckets = defaultdict(list)
    for key in ordered:
        if key in batch_for:
            buckets[batch_for[key]].append(key)
    groups = {k: v for k, v in buckets.items() if len(v) >= 5}
    if args.batch_key:
        group = groups.get(args.batch_key, [])
        size = max(1, min(50, args.batch_size))
        page = min(max(1, args.batch_page), max(1, math.ceil(len(group) / size)))
        items = group[(page-1)*size:page*size]
        return items, set(items), {"membersTotal": len(group), "membersPage": page, "membersPageSize": size}

    display = []
    for key in ordered:
        bk = batch_for.get(key)
        if args.fold and bk in groups:
            if groups[bk][0] == key:
                display.append(bk)
        else:
            display.append(key)
    size = max(1, min(50, args.size))
    pages = max(1, math.ceil(len(display) / size))
    page = min(max(1, args.page), pages)
    info = dict(paged=True, page=page, pageSize=size, foldBatch=args.fold, totalMain=len(ordered),
                totalDisplay=len(display), totalPages=pages, totalChild=children, totalSkydive=len(sky_runs),
                totalBatchCollapsed=sum(map(len, groups.values())))
    items = display[(page-1)*size:page*size]
    selected = set()
    batch_keys = {k for item in items if isinstance(item, str) for k in groups[item]}
    values = _batch_rollups(con, batch_keys, rows, start, end, client) if batch_keys else {}
    for i, item in enumerate(items):
        if not isinstance(item, str):
            selected.add(item)
            continue
        group = groups[item]
        first = group[0]
        total = out = cost = duration = weighted = 0.0
        for key in group:
            tokens, output, usd, dur, tool, cr, inp, _ = values[key]
            tk = round(tokens / 1000, 1)
            total += tk
            out += round(output / 1000, 1)
            cost += round(usd, 2)
            duration += round((dur or 0) + (tool or 0), 1)
            weighted += (round(cr / inp * 100, 1) if inp else 0) * tk
        selected.update(group[:10])
        items[i] = dict(
            isBatchGroup=True, batchKey=item, id="batch_" + re.sub("[^a-zA-Z0-9_-]", "_", item)[:48],
            pf=first[0], client=meta.get(first, {}).get("client") or "native", model=values[first][-1],
            title=meta.get(first, {}).get("title") or f"{first[0]} 会话 {first[1][:8]}",
            count=len(group), totK=round(total, 1), outK=round(out, 1), cost=round(cost, 2),
            durSec=round(duration, 1),
            # JS toFixed rounds an exact tie away from zero.
            cache=float(Decimal(weighted / total).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)) if total else 0,
            startedAt=_fmt_short_and_full_dt(earliest[group[-1]], year)[0],
            lastActiveAt=_fmt_short_and_full_dt(latest[first], year)[0],
            when=format_relative_age(latest[first], now), startedTs=min(earliest[k] for k in group),
            lastTs=latest[first], members=group[:10], membersTotal=len(group), membersPage=1, membersPageSize=10,
        )
    return items, selected, info


def build_live_snapshot(
    store: TelemetryStore,
    *,
    rng: str = "7d",
    pf: str = "all",
    client: str = "all",
    mod: str | None = None,
    mod_pf: str | None = None,
    now_ts: float | None = None,
    include_turns: bool = True,
    sessions_page: int | None = None,
    sessions_page_size: int = 8,
    fold_batch: bool = True,
    batch_key: str | None = None,
    batch_page: int = 1,
    batch_page_size: int = 10,
    sessions_only: bool = False,
    quota_rev: int = 0,
    mod_fit_cache: dict[tuple[Any, ...], Any] | None = None,
) -> dict[str, Any]:
    """Compute a complete, 100% reconciled live snapshot for the frontend."""
    if rng not in RANGE_CONFIGS:
        rng = "7d"
    if pf != "all" and pf not in HARNESS_BY_ID:
        pf = "all"
    if client not in ("all", "native", "t3"):
        client = "all"
    mod = mod or None
    mod_pf = mod_pf or None
    if mod:
        if pf != "all":
            mod_pf = pf
    else:
        mod_pf = None

    now = time.time() if now_ts is None else now_ts
    now_year = time.localtime(now).tm_year
    cfg = RANGE_CONFIGS[rng]
    start_ts, end_ts, b_starts, b_labels = _build_time_grid(rng, now)

    # Pin store state `(revision, meta_revision, committed_db_gen)` across the single SQLite read
    # transaction AND verify against persisted `__meta__:db_generation` inside the same read snapshot.
    # Retry only if the transaction itself missed the pinned generation.
    max_attempts = 3
    for attempt in range(max_attempts):
        deferred: list[tuple[Callable, tuple]] = []
        with store._mem_cache_lock:
            pinned_rev, pinned_meta_rev, pinned_db_gen = _read_store_state(store)
            dims = (store.db_epoch, store.platform_revisions.copy())
            aux_rev = store.aux_revision
        snapshot, pending_ann_put, pending_fit_writes, db_gen_in_tx, pending_tv_writes, tv_db_sig = _build_live_snapshot_attempt(
            store,
            rng=rng,
            pf=pf,
            client=client,
            mod=mod,
            mod_pf=mod_pf,
            now=now,
            now_year=now_year,
            cfg=cfg,
            start_ts=start_ts,
            end_ts=end_ts,
            b_starts=b_starts,
            b_labels=b_labels,
            include_turns=include_turns,
            quota_rev=quota_rev,
            pinned_rev=pinned_rev,
            deferred=deferred, dims=dims, aux_rev=aux_rev,
            page_args=_PageArgs(sessions_page, sessions_page_size, fold_batch, batch_key,
                                batch_page, batch_page_size) if sessions_page and sessions_page >= 1 else None,
            sessions_only=sessions_only,
            pinned_meta_rev=pinned_meta_rev,
            pinned_db_gen=pinned_db_gen,
            mod_fit_cache=mod_fit_cache,
        )
        rev_after, meta_rev_after, db_gen_after = _read_store_state(store)
        if (
            (pinned_rev, pinned_meta_rev, pinned_db_gen) == (rev_after, meta_rev_after, db_gen_after)
            and db_gen_in_tx == pinned_db_gen
        ):
            with store._mem_cache_lock:
                if (store.revision, store.meta_revision, store._last_db_gen) == (pinned_rev, pinned_meta_rev, pinned_db_gen):
                    for put, args in deferred:
                        put(*args)
            for ann_key, ann_val in pending_ann_put:
                _put_cached_annual_activity_safe(
                    store,
                    ann_key,
                    ann_val,
                    expected_rev=pinned_rev,
                    expected_db_gen=pinned_db_gen,
                )
            if mod_fit_cache is not None and pending_fit_writes:
                with _MOD_FIT_CACHE_LOCK:
                    if len(mod_fit_cache) + len(pending_fit_writes) >= 512:
                        mod_fit_cache.clear()
                    mod_fit_cache.update(pending_fit_writes)
            if pending_tv_writes and tv_db_sig is not None:
                put_tv = getattr(store, "put_cached_turns_ver", None)
                if callable(put_tv):
                    put_tv(pending_tv_writes, expected_db_gen=pinned_db_gen, db_sig=tv_db_sig)
            return snapshot
        if db_gen_in_tx == pinned_db_gen:
            # A newer revision was published mid-read. Serve the coherent MVCC view uncached.
            return snapshot
        if db_gen_in_tx > pinned_db_gen:
            wait_for_inproc_write = getattr(store, "wait_for_inproc_write", None)
            if callable(wait_for_inproc_write) and wait_for_inproc_write():
                continue
            reconcile_fn = getattr(store, "reconcile_external_db_gen", None)
            if callable(reconcile_fn) and reconcile_fn(db_gen_in_tx):
                continue
        if attempt + 1 < max_attempts and db_gen_in_tx != db_gen_after:
            time.sleep(0.005)
    raise RuntimeError("snapshot_generation_conflict")


def _build_live_snapshot_attempt(
    store: TelemetryStore,
    *,
    rng: str,
    pf: str,
    client: str,
    mod: str | None,
    mod_pf: str | None,
    now: float,
    now_year: int,
    cfg: dict[str, Any],
    start_ts: float,
    end_ts: float,
    b_starts: list[float],
    b_labels: list[str],
    include_turns: bool,
    quota_rev: int,
    pinned_rev: int,
    pinned_meta_rev: int,
    pinned_db_gen: int,
    deferred: list[tuple[Callable, tuple]],
    dims: tuple[int, dict[str, int]],
    aux_rev: int,
    page_args: _PageArgs | None,
    sessions_only: bool,
    mod_fit_cache: dict[tuple[Any, ...], Any] | None,
) -> tuple[
    dict[str, Any],
    list[tuple[tuple[Any, ...], tuple[list[dict[str, Any]], list[dict[str, Any]], bool]]],
    dict[tuple[Any, ...], Any],
    int,
    dict[tuple[str, str], str],
    Any,
]:
    """Execute one generation-pinned SQLite read transaction for `build_live_snapshot`."""
    nb = len(b_labels)
    pending_ann_put: list[tuple[tuple[Any, ...], tuple[list[dict[str, Any]], list[dict[str, Any]], bool]]] = []
    pending_fit_writes: dict[tuple[Any, ...], Any] = {}
    pending_tv_writes: dict[tuple[str, str], str] = {}
    tv_db_sig: Any = None

    # Hold one single read-only SQLite snapshot transaction across db_generation check,
    # source summary, calls/sessions, annual activity, and Codex rate_limits for zero torn reads!
    con = store._connect(readonly=True)
    try:
        con.execute("BEGIN")
        row_gen = con.execute(
            "SELECT mtime_ns FROM indexed_files WHERE file_path = ?",
            (_META_DB_GEN,),
        ).fetchone()
        db_gen_in_tx = int(row_gen[0]) if row_gen is not None else 0
        if db_gen_in_tx != pinned_db_gen:
            return {}, pending_ann_put, pending_fit_writes, db_gen_in_tx, pending_tv_writes, tv_db_sig
        ext_sig_fn = getattr(store, "_db_external_sig", None)
        tv_db_sig = ext_sig_fn() if callable(ext_sig_fn) else None

        installed, sources = store.get_source_summary(con=con)
        # Hooks can change independently of telemetry revisions. Probe on each fresh snapshot.
        from . import cursor_account, cursor_hooks
        for source in sources:
            if source["id"] == "Grok Build":
                auth = cursor_account.auth_status()
                source.update(hooksState=cursor_hooks.hooks_state(store.cursor_hooks_file),
                              desktopDetected=cursor_hooks.desktop_detected(store.cursor_desktop_roots),
                              accountConfigured=auth["configured"], accountSource=auth["source"],
                              accountEmail=auth["email"], accountCanLogout=auth["canLogout"])

        prev_factory = con.row_factory
        con.row_factory = None

        # A cold all-platform request computes both the full window and its partitions.
        # Share only transaction-local model work, never merge finalized charts into the global KPI.
        computed_fits = {}
        rolling_fit_pool = {}
        model_accums = {}

        def aggregate(cli_rows, active_harnesses, pf, mod=None, mod_pf=None):
            scoped_rows = cli_rows

            # Pre-compute per-model Theil-Sen regression estimates ONLY for models with non-native timing.
            # ALWAYS attempt the current window's own in-window fit first (never contaminate across ranges!);
            # share `mod_fit_cache` strictly for exact-scope hits and the expensive 30-day SQL fallback.
            local_fit_map: dict[tuple[str, str], dict[str, Any] | None] = {}
            fallback_fit_keys: set[tuple[str, str]] = set()
            all_mod_groups_for_fit: dict[tuple[str, str], list[tuple[Any, ...]]] = defaultdict(list)
            has_non_native_by_key: dict[tuple[str, str], bool] = defaultdict(bool)
            for r in cli_rows:
                mk = (r[_I_PF], r[_I_MODEL])
                all_mod_groups_for_fit[mk].append(r)
                if not r[_I_NATIVE]:
                    has_non_native_by_key[mk] = True

            scope_slot = snapshot_cache_slot(rng, now)
            fb_bucket = snapshot_cache_slot("1d", now)
            missing_fit_keys: list[tuple[str, str]] = []
            for key, mrows in all_mod_groups_for_fit.items():
                if key in computed_fits:
                    local_fit_map[key] = computed_fits[key]
                    continue
                if key[0] in ("Grok Build", "DSH") or not has_non_native_by_key.get(key, False):
                    # Skip regression for native-only platforms and fully timed models.
                    local_fit_map[key] = None
                    continue

                ts_arr: list[float] = []
                pts_arr: list[tuple[int, float]] = []
                for r in mrows:
                    if r[_I_IS_RETRY_EFF]:
                        continue
                    d = r[_I_DUR]
                    o = r[_I_OUT]
                    if d is not None and 1.0 <= d <= 180.0 and o >= 20 and (o / d) <= 800.0:
                        ts_arr.append(float(r[_I_TS]))
                        pts_arr.append((o, float(d)))
                if ts_arr:
                    rolling_fit_pool[key] = (ts_arr, pts_arr)

                pf_revs_map_fit = dims[1]
                pf_rev_fit = (
                    int(pf_revs_map_fit.get(key[0], pinned_rev))
                    if isinstance(pf_revs_map_fit, dict)
                    else pinned_rev
                )
                db_epoch_fit = dims[0]
                scope_key: tuple[Any, ...] = (
                    "scope",
                    pf_rev_fit,
                    pinned_meta_rev,
                    db_epoch_fit,
                    rng,
                    scope_slot,
                    client,
                    key[0],
                    key[1],
                )
                cached_scope: Any = _MISSING
                if mod_fit_cache is not None:
                    with _MOD_FIT_CACHE_LOCK:
                        cached_scope = mod_fit_cache.get(scope_key, _MISSING)
                if cached_scope is not _MISSING:
                    fit = cached_scope
                else:
                    fit = _estimate_ttft_otps_pts(pts_arr)
                    if fit is not None:
                        fit["horizon"] = rng
                    if mod_fit_cache is not None:
                        pending_fit_writes[scope_key] = fit

                if fit is not None:
                    local_fit_map[key] = fit
                else:
                    local_fit_map[key] = None
                    if rng in ("1h", "today", "1d", "7d", "14d"):
                        missing_fit_keys.append(key)

            if missing_fit_keys:
                fb_start_ts = fb_bucket * 600.0
                fb_end_ts = fb_start_ts + 600.0
                fb_cut30 = fb_start_ts - 30 * 86400.0
                pf_revs_map_fb = dims[1]
                db_epoch_fb = dims[0]
                for mpf, mdisp in missing_fit_keys:
                    pf_rev_fb = (
                        int(pf_revs_map_fb.get(mpf, pinned_rev))
                        if isinstance(pf_revs_map_fb, dict)
                        else pinned_rev
                    )
                    fb_key: tuple[Any, ...] = (
                        "fallback30d",
                        pf_rev_fb,
                        pinned_meta_rev,
                        db_epoch_fb,
                        client,
                        mpf,
                        mdisp,
                        fb_bucket,
                    )
                    cached_fb: Any = _MISSING
                    if mod_fit_cache is not None:
                        with _MOD_FIT_CACHE_LOCK:
                            cached_fb = mod_fit_cache.get(fb_key, _MISSING)
                    if cached_fb is not _MISSING and isinstance(cached_fb, tuple) and len(cached_fb) == 3:
                        ref_ts, ref_pts, casc_fit = cached_fb
                        if ref_ts:
                            rolling_fit_pool[(mpf, mdisp)] = (ref_ts, ref_pts)
                        local_fit_map[(mpf, mdisp)] = casc_fit
                        continue

                    ref_sql = (
                        "SELECT ts, output_tokens, duration_sec FROM calls "
                        "WHERE platform = ? AND model_display = ? AND ts >= ? AND ts < ? "
                        "AND duration_sec IS NOT NULL AND is_retry = 0 AND is_error = 0"
                    )
                    ref_params: list[Any] = [mpf, mdisp, fb_cut30, fb_end_ts]
                    if client in ("native", "t3"):
                        ref_sql += " AND client = ?"
                        ref_params.append(client)
                    ref_sql += " ORDER BY ts ASC"
                    ref_ts: list[float] = []
                    ref_pts: list[tuple[int, float]] = []
                    for r_ts, r_out, r_dur in con.execute(ref_sql, ref_params).fetchall():
                        if r_dur is not None and 1.0 <= r_dur <= 180.0 and r_out >= 20 and (r_out / r_dur) <= 800.0:
                            ref_ts.append(float(r_ts))
                            ref_pts.append((int(r_out), float(r_dur)))
                    if ref_ts:
                        rolling_fit_pool[(mpf, mdisp)] = (ref_ts, ref_pts)
                    casc_fit: dict[str, Any] | None = None
                    for horizon_sec, h_lbl in ((86400.0, "24h"), (7 * 86400.0, "7d"), (30 * 86400.0, "30d")):
                        lo_h = bisect_left(ref_ts, fb_start_ts - horizon_sec)
                        cand = _estimate_ttft_otps_pts(ref_pts[lo_h:])
                        if cand is not None:
                            cand["horizon"] = h_lbl
                            casc_fit = cand
                            break
                    local_fit_map[(mpf, mdisp)] = casc_fit
                    if mod_fit_cache is not None:
                        pending_fit_writes[fb_key] = (ref_ts, ref_pts, casc_fit)

            computed_fits.update(local_fit_map)
            if sessions_only:
                return local_fit_map

            # 1 & 2. Single-pass per-model accumulation merged upward into Harnesses & KPI (1 scan instead of 3!)
            want_t3_share = bool(installed.get("T3")) and client == "all"
            mod_accums: dict[tuple[str, str], dict[str, Any]] = {}
            mod_accums_by_pf: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for mk_a, mrows_a in all_mod_groups_for_fit.items():
                in_model_table = pf == "all" or mk_a[0] == pf
                acc_m = model_accums.get(mk_a)
                if acc_m is None:
                    acc_m = _accumulate_model_group_t(
                        mrows_a,
                        model_key=mk_a,
                        root_sid_map=root_sid_map,
                        has_parents=has_parents,
                        collect_sub=in_model_table,
                        collect_t3=want_t3_share,
                        collect_err_break=in_model_table,
                    )
                    model_accums[mk_a] = acc_m
                mod_accums[mk_a] = acc_m
                mod_accums_by_pf[mk_a[0]].append(acc_m)

            hm_by_pf: dict[str, dict[str, Any]] = {}
            for h in active_harnesses:
                pid = h["id"]
                hm_by_pf[pid] = _merge_group_accums(mod_accums_by_pf.get(pid, []), single_pf=True)

            if mod or mod_pf:
                kpi_accums = [
                    acc_m
                    for (mpf_k, mdisp_k), acc_m in mod_accums.items()
                    if (pf == "all" or mpf_k == pf)
                    and (not mod or mdisp_k == mod)
                    and (not mod_pf or mpf_k == mod_pf)
                ]
                km = _merge_group_accums(kpi_accums, single_pf=(pf != "all"))
            elif pf != "all":
                km = hm_by_pf[pf] if pf in hm_by_pf else _merge_group_accums(mod_accums_by_pf.get(pf, []), single_pf=True)
            else:
                km = _merge_group_accums(list(mod_accums.values()), single_pf=False)
            tot_tok = km["tot_tok"]
            in_tot = km["in_tot"]
            uncached = km["uncached"]
            c_read = km["c_read"]
            c_write = km["c_write"]
            out_tot = km["out_tot"]
            reas_tot = km["reas_tot"]
            cost_sum = km["cost_sum"]
            saved_sum = km["saved_sum"]
            retry_cnt = km["retry_cnt"]
            compaction_excl = km["compaction_cnt"]
            warm_in = km["warm_in"]
            warm_cr = km["warm_cr"]
            call_cnt = len(scoped_rows)
            compress_cnt = compaction_excl
            kpi_stats = km["stats"]

            cache_pct = round((c_read / in_tot) * 100.0, 1) if in_tot > 0 else 0.0
            c_write_pct = round((c_write / in_tot) * 100.0, 1) if (in_tot > 0 and c_write > 0) else None
            warm_cache_pct = round((warm_cr / warm_in) * 100.0, 1) if warm_in > 0 else cache_pct
            reas_pct = round((reas_tot / out_tot) * 100.0, 1) if (out_tot > 0 and reas_tot > 0) else None

            vis_avg = km["vis_tps"]
            e2e_avg = km["e2e_tps"]
            raw_avg = km["raw_tps"]
            ttft_avg = kpi_stats["ttftP50"]
            ttft_est = False
            raw_est = False
            scoped_has_non_native = km["has_non_native"]
            mod_call_cnts = km["mod_call_cnts"]
            scoped_mod_keys = sorted(mod_call_cnts.keys())
            scoped_fit_pairs = [(k, local_fit_map[k]) for k in scoped_mod_keys if local_fit_map.get(k) is not None]
            scoped_fits = [f for _, f in scoped_fit_pairs]
            raw_breakdown = ""
            tw_otps, tw_est = _compute_rollup_otps_from_bm(
                km["bm_rollup"], km["e2e_tok_sum"], km["dur_sum"], local_fit_map
            )
            if tw_otps is not None:
                raw_avg = tw_otps
                raw_est = tw_est
                raw_sub_txt = f"E2E {e2e_avg:.1f}"
                if raw_est and scoped_fit_pairs:
                    raw_breakdown = " · ".join(f"{k[1]} 估{f['otps']:.1f} (r={f['r']})" for k, f in scoped_fit_pairs)
            elif raw_avg is None and scoped_has_non_native and scoped_fits:
                raw_est = True
                raw_avg = round(sum(f["otps"] * f["n"] for f in scoped_fits) / sum(f["n"] for f in scoped_fits), 1)
                raw_sub_txt = f"E2E {e2e_avg:.1f}"
                raw_breakdown = " · ".join(f"{k[1]} 估{f['otps']:.1f} (r={f['r']})" for k, f in scoped_fit_pairs)
            elif raw_avg is None:
                raw_sub_txt = f"正文 {vis_avg:.1f}"
            else:
                raw_sub_txt = f"E2E {e2e_avg:.1f}"
            if raw_avg is not None and e2e_avg > 0 and raw_avg < e2e_avg:
                raw_avg = e2e_avg
            if ttft_avg is None and scoped_has_non_native and scoped_fits:
                ttft_est = True
                w_sum = sum(mod_call_cnts.get(k, 0) for k, _ in scoped_fit_pairs)
                if w_sum > 0:
                    ttft_avg = round(sum(f["ttft"] * mod_call_cnts.get(k, 0) for k, f in scoped_fit_pairs) / w_sum, 2)
                else:
                    ttft_avg = round(sum(f["ttft"] * f["n"] for f in scoped_fits) / sum(f["n"] for f in scoped_fits), 2)
            waste_pct = round((retry_cnt / call_cnt) * 100.0, 1) if call_cnt > 0 else 0.0

            kpi = {
                "totTokM": round(tot_tok / 1_000_000.0, 3),
                "outM": round(out_tot / 1_000_000.0, 3),
                "reasM": round(reas_tot / 1_000_000.0, 3),
                "reasPct": reas_pct,
                "inTotM": round(in_tot / 1_000_000.0, 3),
                "uncachedM": round(uncached / 1_000_000.0, 3),
                "cacheReadM": round(c_read / 1_000_000.0, 3),
                "cacheWriteM": round(c_write / 1_000_000.0, 3),
                "costUsd": round(cost_sum, 2),
                "savedUsd": round(saved_sum, 2),
                "cachePct": cache_pct,
                "warmCachePct": warm_cache_pct,
                "cacheWritePct": c_write_pct,
                "visTps": vis_avg,
                "e2eTps": e2e_avg,
                "rawTpsAvg": raw_avg,
                "rawEst": raw_est,
                "rawSubTxt": raw_sub_txt,
                "rawBreakdown": raw_breakdown,
                "ttftAvg": ttft_avg,
                "ttftEst": ttft_est,
                "ttftP50": kpi_stats["ttftP50"],
                "ttftP95": kpi_stats["ttftP95"],
                "ttftN": kpi_stats["ttftN"],
                "durP50": kpi_stats["durP50"],
                "durP95": kpi_stats["durP95"],
                "durN": kpi_stats["durN"],
                "activeMins": kpi_stats["activeMins"],
                "rpmAvg": kpi_stats["rpmAvg"],
                "rpmPeak": kpi_stats["rpmPeak"],
                "tpmAvgK": kpi_stats["tpmAvgK"],
                "tpmPeakK": kpi_stats["tpmPeakK"],
                "cacheSpeedup": kpi_stats["cacheSpeedup"],
                "calls": call_cnt,
                "sess": km["root_sess_cnt"],
                "wastePct": waste_pct,
                "missCnt": 0,
                "compactionCount": compaction_excl,
                "compressCnt": compress_cnt,
                "barSummary": f"续轮命中 {warm_cache_pct:.1f}% · 压缩 {compress_cnt} 次",
            }

            # 2. Platform Panorama Cards (reusing merged per-model accumulators with 0 extra row scans!)
            harnesses_out: list[dict[str, Any]] = []
            for h in ([] if mod else active_harnesses):
                pid = h["id"]
                hm = hm_by_pf[pid]
                h_calls = sum(hm["mod_call_cnts"].values()) if hm["mod_call_cnts"] else 0
                h_tot = hm["tot_tok"]
                h_in = hm["in_tot"]
                h_unc = hm["uncached"]
                h_cr = hm["c_read"]
                h_cw = hm["c_write"]
                h_out = hm["out_tot"]
                h_reas = hm["reas_tot"]
                h_cost = hm["cost_sum"]
                h_saved = hm["saved_sum"]
                h_retry = hm["retry_cnt"]
                hw_in = hm["warm_in"]
                hw_cr = hm["warm_cr"]
                h_sess = hm["root_sess_cnt"]
                h_stats = hm["stats"]

                if not installed.get("T3") or client == "native":
                    h_t3_out = 0.0
                    h_t3_cost = 0.0
                    t3_pct = 0
                elif client == "t3":
                    h_t3_out = h_out / 1_000_000.0
                    h_t3_cost = h_cost
                    t3_pct = 100 if h_calls > 0 else 0
                else:
                    h_t3_out = hm["t3_out_tok"] / 1_000_000.0
                    h_t3_cost = hm["t3_cost"]
                    h_all_out = h_out / 1_000_000.0
                    t3_pct = int(round((h_t3_out / h_all_out) * 100.0)) if h_all_out > 0 else 0

                h_cache = round((h_cr / h_in) * 100.0, 1) if h_in > 0 else 0.0
                h_cwrite = round((h_cw / h_in) * 100.0, 1) if (h_in > 0 and h_cw > 0) else None
                h_warm = round((hw_cr / hw_in) * 100.0, 1) if hw_in > 0 else h_cache

                h_vis = hm["vis_tps"]
                h_e2e = hm["e2e_tps"]
                h_raw = hm["raw_tps"]
                h_has_non_native = hm["has_non_native"]
                h_fit_pairs = [
                    (k, local_fit_map[k]) for k in local_fit_map if k[0] == pid and local_fit_map[k] is not None
                ]
                h_fits = [f for _, f in h_fit_pairs]
                h_raw_est = False
                if h_stats["ttftP50"] is not None:
                    h_ttft = f"{h_stats['ttftP50']:.2f}s"
                elif h_has_non_native and h_fits:
                    hm_cnts = hm["mod_call_cnts"]
                    hw_sum = sum(hm_cnts.get(k, 0) for k, _ in h_fit_pairs)
                    est_t = (
                        sum(f["ttft"] * hm_cnts.get(k, 0) for k, f in h_fit_pairs) / hw_sum
                        if hw_sum > 0
                        else sum(f["ttft"] * f["n"] for f in h_fits) / sum(f["n"] for f in h_fits)
                    )
                    h_ttft = f"估{est_t:.2f}s"
                else:
                    h_ttft = "N/A"
                h_tw_otps, h_tw_est = _compute_rollup_otps_from_bm(
                    hm["bm_rollup"], hm["e2e_tok_sum"], hm["dur_sum"], local_fit_map
                )
                if h_tw_otps is not None:
                    h_raw = h_tw_otps
                    h_raw_est = h_tw_est
                elif h_raw is None and h_has_non_native and h_fits:
                    h_raw_est = True
                    h_raw = round(sum(f["otps"] * f["n"] for f in h_fits) / sum(f["n"] for f in h_fits), 1)
                if h_raw is not None and h_e2e > 0 and h_raw < h_e2e:
                    h_raw = h_e2e
                h_raw_lbl = "N/A" if h_raw is None else (f"估{h_raw:.1f}" if h_raw_est else f"{h_raw:.1f}")
                h_speed = "—" if h_calls == 0 else f"{h_raw_lbl} / {h_e2e:.1f}"
                h_step_out = f"{int(round(h_out / h_calls)):,} tok" if h_calls > 0 else "0 tok"
                h_think = f"{(h_reas / h_out) * 100.0:.1f}%" if (h_out > 0 and h_reas > 0) else "N/A"
                h_waste = f"{(h_retry / h_calls) * 100.0:.1f}%" if h_calls > 0 else "0.0%"

                if h_calls == 0:
                    note = "当前时间窗口内暂无调用"
                else:
                    unc_m_str = f"{h_unc / 1_000_000.0:.2f}M" if h_unc >= 100_000 else f"{h_unc / 1000.0:.1f}k"
                    note = f"续轮缓存命中 {h_warm:.1f}% · 未命中输入 {unc_m_str}"

                harnesses_out.append(
                    {
                        "id": pid,
                        "short": h["short"],
                        "path": h["path"],
                        "colKey": h["colKey"],
                        "txKey": h["txKey"],
                        "status": h["defaultStatus"] if h_calls > 0 else "本窗口无调用",
                        "tot": round(h_tot / 1_000_000.0, 3),
                        "inTot": round(h_in / 1_000_000.0, 3),
                        "uncached": round(h_unc / 1_000_000.0, 3),
                        "cacheRead": round(h_cr / 1_000_000.0, 3),
                        "cacheWrite": round(h_cw / 1_000_000.0, 3),
                        "out": round(h_out / 1_000_000.0, 3),
                        "reas": round(h_reas / 1_000_000.0, 3),
                        "cost": round(h_cost, 2),
                        "calls": h_calls,
                        "sess": h_sess,
                        "saved": round(h_saved, 1),
                        "t3Pct": t3_pct,
                        "t3Out": round(h_t3_out, 3),
                        "t3Cost": round(h_t3_cost, 1),
                        "thinkPct": h_think,
                        "cachePct": h_cache,
                        "cacheBreak": {"read": h_cache, "write": h_cwrite, "warm": h_warm, "note": note},
                        "ttftStr": h_ttft,
                        "ttftP50": h_stats["ttftP50"],
                        "ttftP95": h_stats["ttftP95"],
                        "durP50": h_stats["durP50"],
                        "durP95": h_stats["durP95"],
                        "durN": h_stats["durN"],
                        "rpmAvg": h_stats["rpmAvg"],
                        "rpmPeak": h_stats["rpmPeak"],
                        "tpmAvgK": h_stats["tpmAvgK"],
                        "tpmPeakK": h_stats["tpmPeakK"],
                        "cacheSpeedup": h_stats["cacheSpeedup"],
                        "speedStr": h_speed,
                        "raw": h_raw,
                        "rawEst": h_raw_est,
                        "e2e": h_e2e,
                        "vis": h_vis,
                        "stepOut": h_step_out,
                        "wasteStr": h_waste,
                    }
                )

            # 3. Exact DST-aware Bucketed Time Series (single-pass direct bm accumulation — zero bucket row rescans!)
            _br = bisect_right
            nb_m1 = nb - 1
            series_rows = scoped_rows if mod else cli_rows
            target_series_keys = [mod] if mod else [h["id"] for h in active_harnesses]
            # Per-bucket list layout: [0:tok, 1:out, 2:cost, 3:calls, 4:in, 5:cr, 6:vis_tok, 7:e2e_tok, 8:dur, 9:retry]
            pf_buckets: dict[str, list[list[Any]]] = {
                key: [[0, 0, 0.0, 0, 0, 0, 0, 0, 0.0, 0] for _ in range(nb)]
                for key in target_series_keys
            }
            # Per-bucket bm layout: key=(pf, model) -> [0:nat_tok, 1:nat_dec, 2:non_nat_tok, 3:non_nat_pts, 4:non_nat_cnt, 5:e2e_tok, 6:e2e_dur]
            pf_bm_buckets: dict[str, list[dict[tuple[str, str], list[Any]]]] = {
                key: [{} for _ in range(nb)] for key in target_series_keys
            }
            pf_err_buckets: dict[str, list[dict[str, list[Any]] | None]] = {
                key: [None] * nb for key in target_series_keys
            }
            pf_cm_buckets: dict[str, list[list[Any] | None]] = {
                key: [None] * nb for key in target_series_keys
            }
            # Per-bucket agg list layout: [0:calls, 1:retry, 2:vis_tok, 3:e2e_tok, 4:dur]
            agg_buckets: list[list[Any]] = [[0, 0, 0, 0, 0.0] for _ in range(nb)]
            agg_err_buckets: list[dict[str, list[Any]] | None] = [None] * nb
            agg_cm_buckets: list[list[Any] | None] = [None] * nb
            agg_bm_extra: list[dict[tuple[str, str], list[Any]] | None] = [None] * nb

            same_series_scoped = series_rows is scoped_rows
            skey_idx = _I_MODEL if mod else _I_PF
            cm_get = cm_by_id.get
            for r in series_rows:
                idx = _br(b_starts, r[_I_TS]) - 1
                bi = 0 if idx < 0 else (nb_m1 if idx > nb_m1 else idx)
                skey = r[skey_idx]
                vo = r[_I_VIS_OUT]
                to = r[_I_TOT_OUT]
                d = r[_I_MEAS_DUR]
                is_ret = bool(r[_I_IS_RETRY_EFF])
                cm_info = cm_get(id(r)) if (r[_I_CR] == 0 and r[_I_TIN] > 0) else None
                bl = pf_buckets.get(skey)
                if bl is not None:
                    b = bl[bi]
                    b[0] += r[_I_TTOK]
                    b[1] += r[_I_OUT]
                    b[2] += r[_I_COST]
                    b[3] += 1
                    b[4] += r[_I_TIN]
                    b[5] += r[_I_CR]
                    if is_ret:
                        b[9] += 1
                        _record_err_break_bucket(pf_err_buckets[skey], bi, r)
                    if cm_info is not None:
                        _record_cm_bucket(pf_cm_buckets[skey], bi, cm_info[0], cm_info[1])
                    if d > 0.0:
                        b[6] += vo
                        b[7] += to
                        b[8] += d
                        bm_b = pf_bm_buckets[skey][bi]
                        mkey_b = (r[_I_PF], r[_I_MODEL])
                        slot = bm_b.get(mkey_b)
                        if slot is None:
                            slot = [0, 0.0, 0, [], 0, 0, 0.0]
                            bm_b[mkey_b] = slot
                        slot[5] += to
                        slot[6] += d
                        rd = r[_I_RAW_DEC]
                        if rd is not None and rd > 0.0:
                            slot[0] += to
                            slot[1] += rd
                        elif not r[_I_NATIVE]:
                            slot[2] += to
                            slot[4] += 1
                            if not is_ret:
                                raw_d = r[_I_DUR]
                                ot_v = r[_I_OUT]
                                if raw_d is not None and 1.0 <= raw_d <= 180.0 and ot_v >= 20 and (ot_v / raw_d) <= 800.0:
                                    slot[3].append((ot_v, float(raw_d)))
                if same_series_scoped:
                    ab = agg_buckets[bi]
                    ab[0] += 1
                    if is_ret:
                        ab[1] += 1
                        _record_err_break_bucket(agg_err_buckets, bi, r)
                    if cm_info is not None:
                        _record_cm_bucket(agg_cm_buckets, bi, cm_info[0], cm_info[1])
                    if d > 0.0:
                        ab[2] += vo
                        ab[3] += to
                        ab[4] += d
                        if bl is None:
                            ex_bm = agg_bm_extra[bi]
                            if ex_bm is None:
                                ex_bm = {}
                                agg_bm_extra[bi] = ex_bm
                            mkey_b = (r[_I_PF], r[_I_MODEL])
                            slot = ex_bm.get(mkey_b)
                            if slot is None:
                                slot = [0, 0.0, 0, [], 0]
                                ex_bm[mkey_b] = slot
                            rd = r[_I_RAW_DEC]
                            if rd is not None and rd > 0.0:
                                slot[0] += to
                                slot[1] += rd
                            elif not r[_I_NATIVE]:
                                slot[2] += to
                                slot[4] += 1
                                if not is_ret:
                                    raw_d = r[_I_DUR]
                                    ot_v = r[_I_OUT]
                                    if raw_d is not None and 1.0 <= raw_d <= 180.0 and ot_v >= 20 and (ot_v / raw_d) <= 800.0:
                                        slot[3].append((ot_v, float(raw_d)))

            if not same_series_scoped:
                need_agg_extra = pf not in pf_bm_buckets
                for r in scoped_rows:
                    idx = _br(b_starts, r[_I_TS]) - 1
                    bi = 0 if idx < 0 else (nb_m1 if idx > nb_m1 else idx)
                    ab = agg_buckets[bi]
                    ab[0] += 1
                    is_ret = bool(r[_I_IS_RETRY_EFF])
                    if is_ret:
                        ab[1] += 1
                        _record_err_break_bucket(agg_err_buckets, bi, r)
                    if r[_I_CR] == 0 and r[_I_TIN] > 0:
                        cm_info = cm_get(id(r))
                        if cm_info is not None:
                            _record_cm_bucket(agg_cm_buckets, bi, cm_info[0], cm_info[1])
                    d = r[_I_MEAS_DUR]
                    if d > 0.0:
                        to = r[_I_TOT_OUT]
                        ab[2] += r[_I_VIS_OUT]
                        ab[3] += to
                        ab[4] += d
                        if need_agg_extra:
                            ex_bm = agg_bm_extra[bi]
                            if ex_bm is None:
                                ex_bm = {}
                                agg_bm_extra[bi] = ex_bm
                            mkey_b = (r[_I_PF], r[_I_MODEL])
                            slot = ex_bm.get(mkey_b)
                            if slot is None:
                                slot = [0, 0.0, 0, [], 0]
                                ex_bm[mkey_b] = slot
                            rd = r[_I_RAW_DEC]
                            if rd is not None and rd > 0.0:
                                slot[0] += to
                                slot[1] += rd
                            elif not r[_I_NATIVE]:
                                slot[2] += to
                                slot[4] += 1
                                if not is_ret:
                                    raw_d = r[_I_DUR]
                                    ot_v = r[_I_OUT]
                                    if raw_d is not None and 1.0 <= raw_d <= 180.0 and ot_v >= 20 and (ot_v / raw_d) <= 800.0:
                                        slot[3].append((ot_v, float(raw_d)))

            roll_half_sec = {
                "1h": 1800.0,
                "today": 3 * 3600.0,
                "1d": 3 * 3600.0,
                "7d": 1.5 * 86400.0,
                "14d": 2.0 * 86400.0,
                "30d": 3.0 * 86400.0,
            }.get(rng, 86400.0)
            b_dur_sec = float(cfg["bucket_sec"])
            # Quantize rolling-window centers to <=16 coarse anchors shared across series, agg, and sparklines!
            roll_stride_sec = max(60.0, (end_ts - start_ts) / 16.0)

            def _quantize_center(raw_c: float) -> float:
                q_slot = int((raw_c - start_ts) // roll_stride_sec)
                return start_ts + (q_slot + 0.5) * roll_stride_sec

            rolling_memo: dict[tuple[tuple[str, str], int, int], dict[str, Any] | None] = {}
            local_fit_memo: dict[tuple[tuple[str, str], int], dict[str, Any] | None] = {}
            b_q_centers = [_quantize_center(b_starts[bi] + b_dur_sec * 0.5) for bi in range(nb)]

            by_pf_series: dict[str, dict[str, Any]] = {}
            for skey, blist in pf_buckets.items():
                pf_otps_arr: list[float | None] = []
                pf_otps_est_any = False
                pbm_list = pf_bm_buckets[skey]
                for bi in range(nb):
                    ov, o_est = _compute_bucket_otps_from_bm(
                        pbm_list[bi],
                        blist[bi][7],
                        blist[bi][8],
                        local_fit_map,
                        allow_local_fit=True,
                        rolling_pool=rolling_fit_pool,
                        center_ts=b_q_centers[bi],
                        half_window_sec=roll_half_sec,
                        rolling_memo=rolling_memo,
                        local_fit_memo=local_fit_memo,
                        bucket_id=bi,
                        fallback_fit_keys=fallback_fit_keys,
                    )
                    pf_otps_arr.append(ov)
                    if o_est:
                        pf_otps_est_any = True
                by_pf_series[skey] = {
                    "tok": [round(b[0] / 1_000_000.0, 3) if (b[3] > 0 and b[0] > 0) else None for b in blist],
                    "out": [round(b[1] / 1_000_000.0, 3) if (b[3] > 0 and b[1] > 0) else None for b in blist],
                    "cost": [(round(b[2], 3) if b[2] < 0.05 else round(b[2], 2)) if (b[3] > 0 and b[2] > 0) else None for b in blist],
                    "calls": [b[3] if b[3] > 0 else None for b in blist],
                    "cache": [round((b[5] / b[4]) * 100.0, 1) if b[4] > 0 else None for b in blist],
                    "tps": [round(b[6] / b[8], 1) if b[8] > 0 else None for b in blist],
                    "e2e": [round(b[7] / b[8], 1) if b[8] > 0 else None for b in blist],
                    "otps": pf_otps_arr,
                    "otpsEst": pf_otps_est_any,
                    "waste": [round((b[9] / b[3]) * 100.0, 1) if b[3] > 0 else None for b in blist],
                    "retryCnt": [b[9] for b in blist],
                    "errBreak": [_format_err_break_bucket(eb) for eb in pf_err_buckets[skey]],
                    "cacheMissBreak": [_format_cm_bucket(cb) for cb in pf_cm_buckets[skey]],
                }

            if mod and mod in by_pf_series:
                agg_raw_arr = list(by_pf_series[mod]["otps"])
                agg_raw_est_any = bool(by_pf_series[mod]["otpsEst"])
            elif not mod and pf != "all" and pf in by_pf_series:
                agg_raw_arr = list(by_pf_series[pf]["otps"])
                agg_raw_est_any = bool(by_pf_series[pf]["otpsEst"])
            else:
                agg_raw_arr = []
                agg_raw_est_any = False
                pbm_lists = list(pf_bm_buckets.values())
                for bi in range(nb):
                    ab_i = agg_buckets[bi]
                    if ab_i[4] <= 0.0:
                        agg_raw_arr.append(None)
                        continue
                    if not same_series_scoped:
                        merged_bm = agg_bm_extra[bi] or {}
                    else:
                        merged_bm = {}
                        for pbm in pbm_lists:
                            b_dict = pbm[bi]
                            if b_dict:
                                merged_bm.update(b_dict)
                        ex_b = agg_bm_extra[bi]
                        if ex_b:
                            merged_bm.update(ex_b)
                    ov, o_est = _compute_bucket_otps_from_bm(
                        merged_bm,
                        ab_i[3],
                        ab_i[4],
                        local_fit_map,
                        allow_local_fit=True,
                        rolling_pool=rolling_fit_pool,
                        center_ts=b_q_centers[bi],
                        half_window_sec=roll_half_sec,
                        rolling_memo=rolling_memo,
                        local_fit_memo=local_fit_memo,
                        bucket_id=bi,
                        fallback_fit_keys=fallback_fit_keys,
                    )
                    agg_raw_arr.append(ov)
                    if o_est:
                        agg_raw_est_any = True
            has_any_raw_series = any(v is not None for v in agg_raw_arr)
            if rng == "today":
                eff_step = 1 if nb <= 6 else (3 if nb <= 18 else (6 if nb <= 48 else (12 if nb <= 96 else 24)))
                eff_bar_group = 1 if nb <= 18 else (3 if nb <= 48 else 6)
                eff_unit_note = f"每 10 分钟 · {nb} 点"
                eff_sp_nb = max(1, math.ceil(nb / 6))
                eff_sp_unit = f"逐小时 · {eff_sp_nb} 点"
            else:
                eff_step = cfg["step"]
                eff_bar_group = cfg["barGroup"]
                eff_unit_note = cfg["unitNote"]
                eff_sp_nb = cfg["spBuckets"]
                eff_sp_unit = cfg["spUnit"]

            ct_cap = 1000 if (rng == "1h" and mod is None) else (600 if mod is None else 400)
            call_timeline = _build_call_timeline(
                scoped_rows,
                cm_by_id,
                all_sess_meta,
                root_sid_map,
                local_fit_map,
                max_points=ct_cap,
            )

            series_out = {
                "labels": b_labels,
                "step": eff_step,
                "unitNote": eff_unit_note,
                "barGroup": eff_bar_group,
                "byPf": by_pf_series,
                "agg": {
                    "rawTps": agg_raw_arr if has_any_raw_series else None,
                    "rawEst": agg_raw_est_any,
                    "e2eTps": [round(ab[3] / ab[4], 1) if ab[4] > 0 else None for ab in agg_buckets],
                    "visTps": [round(ab[2] / ab[4], 1) if ab[4] > 0 else None for ab in agg_buckets],
                    "wastePct": [round((ab[1] / ab[0]) * 100.0, 1) if ab[0] > 0 else None for ab in agg_buckets],
                    "retryCnt": [ab[1] for ab in agg_buckets],
                    "errBreak": [_format_err_break_bucket(eb) for eb in agg_err_buckets],
                    "cacheMissBreak": [_format_cm_bucket(cb) for cb in agg_cm_buckets],
                },
                "callTimeline": call_timeline,
            }

            # 4. Model Table (reusing already-computed per-model accumulators & direct sparkline bm!)
            if pf == "all":
                mod_groups = all_mod_groups_for_fit
            else:
                mod_groups = {k: v for k, v in all_mod_groups_for_fit.items() if k[0] == pf}

            sp_nb = eff_sp_nb
            sp_sec = max(1.0, (end_ts - start_ts) / sp_nb)
            sp_same_grid = sp_nb == nb
            sp_q_centers = (
                b_q_centers
                if sp_same_grid
                else [_quantize_center(start_ts + (si + 0.5) * sp_sec) for si in range(sp_nb)]
            )
            models_out: list[dict[str, Any]] = []
            for (mpf, mdisp), mrows in (() if mod else mod_groups.items()):
                mm = _finalize_group_accum(mod_accums[(mpf, mdisp)])
                m_tot = mm["tot_tok"]
                m_in = mm["in_tot"]
                m_unc = mm["uncached"]
                m_cr = mm["c_read"]
                m_cw = mm["c_write"]
                m_out = mm["out_tot"]
                m_reas = mm["reas_tot"]
                m_cost = mm["cost_sum"]
                m_saved = mm["saved_sum"]
                m_retry = mm["retry_cnt"]
                m_calls = len(mrows)
                m_sess = mm["root_sess_cnt"]
                m_stats = mm["stats"]
                m_sub = mm["dom_sub"]

                m_vis = mm["vis_tps"]
                m_e2e = mm["e2e_tps"]
                m_raw = mm["raw_tps"]
                m_has_non_native = mm["has_non_native"]
                m_fit = local_fit_map.get((mpf, mdisp))
                m_ttft_val = (
                    m_stats["ttftP50"]
                    if m_stats["ttftP50"] is not None
                    else (m_fit["ttft"] if (m_has_non_native and m_fit) else None)
                )
                m_ttft_est = (m_stats["ttftP50"] is None) and m_has_non_native and (m_fit is not None)
                if m_raw is None and m_has_non_native and m_fit:
                    m_tw_otps, m_tw_est = _compute_rollup_otps_from_bm(
                        mm["bm_rollup"], mm["e2e_tok_sum"], mm["dur_sum"], local_fit_map
                    )
                    m_raw_val = m_tw_otps if m_tw_otps is not None else m_fit["otps"]
                    m_raw_est = m_tw_est if m_tw_otps is not None else True
                else:
                    m_raw_val = m_raw
                    m_raw_est = False
                if m_raw_val is not None and m_e2e > 0 and m_raw_val < m_e2e:
                    m_raw_val = m_e2e

                mkey_sp = (mpf, mdisp)
                sp_otps_arr: list[float | None] = []
                sp_otps_est_any = False
                if sp_same_grid and not mod and mpf in pf_bm_buckets:
                    pbm_pf = pf_bm_buckets[mpf]
                    sp_e2e_arr: list[float | None] = []
                    for si in range(sp_nb):
                        slot_m = pbm_pf[si].get(mkey_sp)
                        if slot_m is None:
                            sp_otps_arr.append(None)
                            sp_e2e_arr.append(None)
                            continue
                        e2e_t_s = slot_m[5]
                        e2e_d_s = slot_m[6]
                        sp_e2e_arr.append(round(e2e_t_s / e2e_d_s, 1) if e2e_d_s > 0.0 else None)
                        ov, o_est = _compute_bucket_otps_from_bm(
                            {mkey_sp: slot_m},
                            e2e_t_s,
                            e2e_d_s,
                            local_fit_map,
                            allow_local_fit=True,
                            rolling_pool=rolling_fit_pool,
                            center_ts=sp_q_centers[si],
                            half_window_sec=roll_half_sec,
                            rolling_memo=rolling_memo,
                            local_fit_memo=local_fit_memo,
                            bucket_id=si,
                            fallback_fit_keys=fallback_fit_keys,
                        )
                        sp_otps_arr.append(ov)
                        if o_est:
                            sp_otps_est_any = True
                else:
                    sp_slots: list[list[Any] | None] = [None] * sp_nb
                    sp_e2e_bins = [[0, 0.0] for _ in range(sp_nb)]
                    sp_nb_m1 = sp_nb - 1
                    for r in mrows:
                        d = r[_I_MEAS_DUR]
                        if d > 0.0:
                            if sp_same_grid:
                                idx = _br(b_starts, r[_I_TS]) - 1
                                si = 0 if idx < 0 else (nb_m1 if idx > nb_m1 else idx)
                            else:
                                si_raw = int((r[_I_TS] - start_ts) // sp_sec)
                                si = 0 if si_raw < 0 else (sp_nb_m1 if si_raw > sp_nb_m1 else si_raw)
                            to = r[_I_TOT_OUT]
                            sb = sp_e2e_bins[si]
                            sb[0] += to
                            sb[1] += d
                            slot_m = sp_slots[si]
                            if slot_m is None:
                                slot_m = [0, 0.0, 0, [], 0]
                                sp_slots[si] = slot_m
                            rd = r[_I_RAW_DEC]
                            if rd is not None and rd > 0.0:
                                slot_m[0] += to
                                slot_m[1] += rd
                            elif not r[_I_NATIVE]:
                                slot_m[2] += to
                                slot_m[4] += 1
                                if not r[_I_IS_RETRY_EFF]:
                                    raw_d = r[_I_DUR]
                                    ot_v = r[_I_OUT]
                                    if raw_d is not None and 1.0 <= raw_d <= 180.0 and ot_v >= 20 and (ot_v / raw_d) <= 800.0:
                                        slot_m[3].append((ot_v, float(raw_d)))
                    for si in range(sp_nb):
                        slot_m = sp_slots[si]
                        if slot_m is None:
                            sp_otps_arr.append(None)
                            continue
                        ov, o_est = _compute_bucket_otps_from_bm(
                            {mkey_sp: slot_m},
                            sp_e2e_bins[si][0],
                            sp_e2e_bins[si][1],
                            local_fit_map,
                            allow_local_fit=True,
                            rolling_pool=rolling_fit_pool,
                            center_ts=sp_q_centers[si],
                            half_window_sec=roll_half_sec,
                            rolling_memo=rolling_memo,
                            local_fit_memo=local_fit_memo if sp_same_grid else None,
                            bucket_id=si if sp_same_grid else None,
                            fallback_fit_keys=fallback_fit_keys,
                        )
                        sp_otps_arr.append(ov)
                        if o_est:
                            sp_otps_est_any = True
                    sp_e2e_arr = [round(tok / dur, 1) if dur > 0.0 else None for tok, dur in sp_e2e_bins]
                models_out.append(
                    {
                        "id": mdisp,
                        "sub": m_sub,
                        "pf": mpf,
                        "calls": m_calls,
                        "sess": m_sess,
                        "cache": round((m_cr / m_in) * 100.0, 1) if m_in > 0 else 0.0,
                        "ttft": m_ttft_val,
                        "ttftEst": m_ttft_est,
                        "ttftP50": m_stats["ttftP50"],
                        "ttftP95": m_stats["ttftP95"],
                        "durP50": m_stats["durP50"],
                        "durP95": m_stats["durP95"],
                        "durN": m_stats["durN"],
                        "rpmAvg": m_stats["rpmAvg"],
                        "rpmPeak": m_stats["rpmPeak"],
                        "tpmAvgK": m_stats["tpmAvgK"],
                        "tpmPeakK": m_stats["tpmPeakK"],
                        "cacheSpeedup": m_stats["cacheSpeedup"],
                        "e2e": m_e2e,
                        "vis": m_vis,
                        "raw": m_raw_val,
                        "rawEst": m_raw_est,
                        "fitR": m_fit["r"] if m_fit else None,
                        "fitN": m_fit["n"] if m_fit else 0,
                        "waste": round((m_retry / m_calls) * 100.0, 1) if m_calls > 0 else 0.0,
                        "errBreak": mm["err_break"],
                        "cost": round(m_cost, 2),
                        "saved": round(m_saved, 1),
                        "inTot": round(m_in / 1_000_000.0, 3),
                        "uncached": round(m_unc / 1_000_000.0, 3),
                        "cacheRead": round(m_cr / 1_000_000.0, 3),
                        "cacheWrite": round(m_cw / 1_000_000.0, 3),
                        "out": round(m_out / 1_000_000.0, 3),
                        "reas": round(m_reas / 1_000_000.0, 3),
                        "reasPct": round((m_reas / m_out) * 100.0, 1) if (m_out > 0 and m_reas > 0) else None,
                        "totTok": round(m_tot / 1_000_000.0, 3),
                        "sp": sp_otps_arr,
                        "spEst": sp_otps_est_any,
                        "spE2e": sp_e2e_arr,
                        "spUnit": eff_sp_unit,
                    }
                )
            models_out.sort(key=lambda m: (m["pf"].lower(), -m["totTok"]))

            # 5. Diagnostics: Length vs TPS, Pause Gap vs Cache, 24h TPS Heatmap (fused single pass, direct bm!)
            len_bm: list[dict[tuple[str, str], list[Any]]] = [{} for _ in range(6)]
            len_vis_tok = [0] * 6
            len_e2e_tok = [0] * 6
            len_dur = [0.0] * 6

            gap_source_rows = scoped_rows if mod else cli_rows
            active_pf_ids = [h["id"] for h in active_harnesses]
            active_pf_set = set(active_pf_ids)
            n_gap = len(GAP_BUCKETS)
            gap_acc: list[dict[str, list[int]]] = [
                {pid: [0, 0, 0] for pid in active_pf_ids} for _ in range(n_gap)
            ]
            gap_hi_bounds = [hi for _, _, hi in GAP_BUCKETS]
            fuse_gap = gap_source_rows is scoped_rows

            hr_bm: list[dict[tuple[str, str], list[Any]]] = [{} for _ in range(12)]
            hr_non_nat_pts: list[dict[tuple[str, str], list[tuple[int, float]]]] = [
                defaultdict(list) for _ in range(12)
            ]
            hr_has_non_nat = [False] * 12
            hr_e2e_vals: list[list[float]] = [[] for _ in range(12)]
            hr_vis_tok: list[int] = [0] * 12
            hr_e2e_tok: list[int] = [0] * 12
            hr_dur: list[float] = [0.0] * 12
            hour_slot = _hour_slot_lookup(start_ts, end_ts)

            for r in scoped_rows:
                d = r[_I_MEAS_DUR]
                ot = r[_I_OUT]
                fit_pt: tuple[int, float] | None = None
                if d > 0.0 and not r[_I_NATIVE] and not r[_I_IS_RETRY_EFF]:
                    raw_d = r[_I_DUR]
                    if raw_d is not None and 1.0 <= raw_d <= 180.0 and ot >= 20 and (ot / raw_d) <= 800.0:
                        fit_pt = (ot, float(raw_d))
                if ot >= 1 and d > 0.0:
                    if ot < 120:
                        li = 0
                    elif ot < 300:
                        li = 1
                    elif ot < 600:
                        li = 2
                    elif ot < 1200:
                        li = 3
                    elif ot < 2500:
                        li = 4
                    elif ot < 10_000_000:
                        li = 5
                    else:
                        li = -1
                    if li >= 0:
                        to = r[_I_TOT_OUT]
                        len_vis_tok[li] += r[_I_VIS_OUT]
                        len_e2e_tok[li] += to
                        len_dur[li] += d
                        lkey = (r[_I_PF], r[_I_MODEL])
                        lbm = len_bm[li]
                        lslot = lbm.get(lkey)
                        if lslot is None:
                            lslot = [0, 0.0, 0, [], 0]
                            lbm[lkey] = lslot
                        rd = r[_I_RAW_DEC]
                        if rd is not None and rd > 0.0:
                            lslot[0] += to
                            lslot[1] += rd
                        elif not r[_I_NATIVE]:
                            lslot[2] += to
                            lslot[4] += 1
                            if fit_pt is not None:
                                lslot[3].append(fit_pt)

                if fuse_gap:
                    pid = r[_I_PF]
                    if pid in active_pf_set and r[_I_TIDX] > 1 and not r[_I_COMP]:
                        in_t = r[_I_TIN]
                        if in_t > 0:
                            gs = r[_I_GAP]
                            gi = _br(gap_hi_bounds, gs)
                            if 0 <= gi < n_gap:
                                _, lo_b, hi_b = GAP_BUCKETS[gi]
                                if lo_b <= gs < hi_b:
                                    cell = gap_acc[gi][pid]
                                    cell[0] += 1
                                    cell[1] += in_t
                                    cell[2] += r[_I_CR]

                if d > 0.0:
                    slot = hour_slot(r[_I_TS])
                    to = r[_I_TOT_OUT]
                    hr_e2e_vals[slot].append(r[_I_E2E_TPS])
                    hr_vis_tok[slot] += r[_I_VIS_OUT]
                    hr_e2e_tok[slot] += to
                    hr_dur[slot] += d
                    hkey = (r[_I_PF], r[_I_MODEL])
                    hbm = hr_bm[slot]
                    hslot = hbm.get(hkey)
                    if hslot is None:
                        hslot = [0, 0.0, 0, [], 0]
                        hbm[hkey] = hslot
                    rd = r[_I_RAW_DEC]
                    if rd is not None and rd > 0.0:
                        hslot[0] += to
                        hslot[1] += rd
                    elif not r[_I_NATIVE]:
                        hslot[2] += to
                        hslot[4] += 1
                        if fit_pt is not None:
                            hslot[3].append(fit_pt)
                    if not r[_I_NATIVE]:
                        hr_has_non_nat[slot] = True
                        if fit_pt is not None:
                            hr_non_nat_pts[slot][hkey].append(fit_pt)

            if not fuse_gap:
                for r in gap_source_rows:
                    pid = r[_I_PF]
                    if pid not in active_pf_set or r[_I_TIDX] <= 1 or r[_I_COMP]:
                        continue
                    in_t = r[_I_TIN]
                    if in_t <= 0:
                        continue
                    gs = r[_I_GAP]
                    gi = _br(gap_hi_bounds, gs)
                    if 0 <= gi < n_gap:
                        _, lo_b, hi_b = GAP_BUCKETS[gi]
                        if lo_b <= gs < hi_b:
                            cell = gap_acc[gi][pid]
                            cell[0] += 1
                            cell[1] += in_t
                            cell[2] += r[_I_CR]

            len_vis_list: list[float | None] = []
            len_e2e_list: list[float | None] = []
            len_raw_list: list[float | None] = []
            len_has_raw = False
            len_raw_est = False
            for li in range(6):
                ld = len_dur[li]
                lv = round(len_vis_tok[li] / ld, 1) if ld > 0.0 else 0.0
                le = round(len_e2e_tok[li] / ld, 1) if ld > 0.0 else 0.0
                lr, lr_est = _compute_bucket_otps_from_bm(
                    len_bm[li], len_e2e_tok[li], ld, local_fit_map, allow_local_fit=True
                )
                if lr is not None:
                    len_has_raw = True
                    if lr_est:
                        len_raw_est = True
                len_vis_list.append(lv if lv > 0.0 else None)
                len_e2e_list.append(le if le > 0.0 else None)
                len_raw_list.append(lr)

            len_bins_out = {
                "labels": [b[0] for b in LEN_BUCKETS],
                "raw": len_raw_list if len_has_raw else None,
                "rawEst": len_raw_est,
                "e2e": len_e2e_list,
                "vis": len_vis_list,
            }

            gap_bins_out: list[dict[str, Any]] = []
            for gi, (bname, _, _) in enumerate(GAP_BUCKETS):
                by_pf_gap: dict[str, float | None] = {}
                n_by_pf: dict[str, int] = {}
                n_total = 0
                for pid in active_pf_ids:
                    cnt, gin, gcr = gap_acc[gi][pid]
                    n_by_pf[pid] = cnt
                    n_total += cnt
                    by_pf_gap[pid] = round((gcr / gin) * 100.0, 1) if (cnt > 0 and gin > 0) else None
                gap_bins_out.append({"b": bname, "byPf": by_pf_gap, "nByPf": n_by_pf, "n": n_total})

            hours_out: list[list[Any]] = []
            now_local_off = _local_dt(now).utcoffset() or timedelta(0)
            if _PT_ZONE is not None:
                pt_dt = datetime.fromtimestamp(now, tz=_PT_ZONE)
                now_pt_off = pt_dt.utcoffset() or timedelta(hours=-8)
                pt_abbr = pt_dt.tzname() or "PT"
            else:
                now_pt_off = timedelta(hours=-8)
                pt_abbr = "PT"
            pt_delta_h = int(round((now_local_off.total_seconds() - now_pt_off.total_seconds()) / 3600.0))
            for slot in range(12):
                h_loc = slot * 2
                h_pt = (h_loc - pt_delta_h) % 24
                vals = hr_e2e_vals[slot]
                if vals and hr_dur[slot] > 0.0:
                    avg_vis = round(hr_vis_tok[slot] / hr_dur[slot], 1)
                    avg_e2e = round(hr_e2e_tok[slot] / hr_dur[slot], 1)
                    nbr_pts: dict[tuple[str, str], list[tuple[int, float]]] | None = None
                    if hr_has_non_nat[slot]:
                        nbr_pts = defaultdict(list)
                        for nslot in ((slot - 1) % 12, slot, (slot + 1) % 12):
                            for k_m, pts_m in hr_non_nat_pts[nslot].items():
                                nbr_pts[k_m].extend(pts_m)
                    slot_otps, slot_otps_est = _compute_bucket_otps_from_bm(
                        hr_bm[slot],
                        hr_e2e_tok[slot],
                        hr_dur[slot],
                        local_fit_map,
                        allow_local_fit=True,
                        neighbor_pts_by_key=nbr_pts,
                    )
                    vals.sort()
                    p50 = round(_percentile_sorted(vals, 0.5), 1)
                    p95 = round(_percentile_sorted(vals, 0.95), 1)
                    hours_out.append(
                        [f"{h_loc:02d}h", f"{h_pt:02d}:00 {pt_abbr}", avg_e2e, p95, len(vals), p50, avg_vis, slot_otps, slot_otps_est]
                    )
                else:
                    hours_out.append([f"{h_loc:02d}h", f"{h_pt:02d}:00 {pt_abbr}", None, None, 0, None, None, None, False])

            return _Window(kpi, harnesses_out, series_out, models_out, len_bins_out, hours_out,
                           gap_acc, gap_bins_out, local_fit_map)

        try:
            active = [h for h in HARNESS_REGISTRY if installed.get(h["id"])]
            scope_slot = snapshot_cache_slot(rng, now)
            epoch, revisions = dims
            keys = {h["id"]: (epoch, revisions.get(h["id"], 0), pinned_meta_rev, rng, scope_slot, client, h["id"])
                    for h in active}
            parts = {pid: store.get_window_part(key) for pid, key in keys.items()}
            missing = {pid for pid, part in parts.items() if part is None}
            target = mod_pf or (pf if pf != "all" else None)
            whole = pf == "all" and not mod
            # Never reconstruct the all-platform aggregate from finalized platform summaries.
            full_scan = whole and not sessions_only
            if sessions_only and target:
                missing.intersection_update({target})
            wanted = set(missing)
            if mod:
                if target:
                    wanted.add(target)
                else:
                    wanted.update(pid for pid, part in parts.items() if part and
                                  any(m["id"] == mod for m in part.models_pf))
            elif not page_args and not whole:
                wanted.add(pf)
            if pf != "all" and pf not in keys:
                wanted.add(pf)
            sel_cols = _CALL_COLS_FULL if include_turns else _CALL_COLS_SLIM
            by_platform = defaultdict(list)
            if full_scan:
                all_rows = _enrich_call_tuples(_window_calls(con, sel_cols, start_ts, end_ts, client), include_turns)
                for row in all_rows:
                    if row[_I_PF] in missing:
                        by_platform[row[_I_PF]].append(row)
            elif len(wanted) > 1 and mod and not target:
                # Match the full window's rowid tie-breaker for models shared by multiple platforms.
                all_rows = _enrich_call_tuples(
                    _window_calls(con, sel_cols, start_ts, end_ts, client, sorted(wanted)), include_turns)
                for row in all_rows:
                    by_platform[row[_I_PF]].append(row)
            else:
                for pid in sorted(wanted):
                    by_platform[pid] = _enrich_call_tuples(
                        _window_calls(con, sel_cols, start_ts, end_ts, client, pid), include_turns
                    )
                all_rows = next(iter(by_platform.values()), []) if len(by_platform) <= 1 else [
                    row for group in by_platform.values() for row in group
                ]
            cm_by_id = _build_cm_map_for_rows(all_rows)
            win_keys = {(r[_I_PF], r[_I_SID]) for r in all_rows}
            all_sess_meta, root_sid_map = _fetch_scoped_sessions(con, list(win_keys))
            has_parents = any(k[1] != v for k, v in root_sid_map.items())
            local_fit_map = {k: v for part in parts.values() if part for k, v in part.local_fit_map_pf.items()}
            for h in active:
                pid = h["id"]
                if pid not in missing:
                    continue
                w = aggregate(by_platform[pid], [h], pid)
                if sessions_only:
                    local_fit_map.update(w)
                    continue
                local_fit_map.update(w.fits)
                part = _PlatformWindowPart(
                    w.harnesses[0], w.kpi, w.models, w.series["byPf"][pid], w.series["agg"],
                    w.series["callTimeline"], w.lengths, w.hours, [tuple(g[pid]) for g in w.gaps], w.fits,
                    {k: w.series[k] for k in ("labels", "step", "unitNote", "barGroup")},
                )
                parts[pid] = part
                deferred.append((store.put_window_part, (keys[pid], part, _part_size(part))))

            harnesses_out = []
            if not sessions_only:
                harnesses_out = [dict(part.harness_card) for part in parts.values()]
                models_out = [dict(m) for pid in sorted(parts, key=str.lower) if pf in ("all", pid)
                              for m in parts[pid].models_pf]
            if mod:
                model_rows = all_rows if not target else by_platform[target]
                scoped_rows = [r for r in model_rows if r[_I_MODEL] == mod]
            elif whole:
                scoped_rows = all_rows
            else:
                scoped_rows = by_platform.get(pf, [])
            if not sessions_only:
                if whole or mod or not parts:
                    w = aggregate(scoped_rows, active, pf, mod, mod_pf)
                    kpi, series_out, len_bins_out, hours_out, gap_bins_out = w.kpi, w.series, w.lengths, w.hours, w.gap_bins
                    if whole:
                        harnesses_out, models_out = w.harnesses, w.models
                    local_fit_map.update(w.fits)
                else:
                    if pf in parts:
                        part = parts[pf]
                        kpi, len_bins_out, hours_out = part.kpi_pf, part.len_bins_pf, part.hours_pf
                        series_out = dict(part.series_meta, agg=part.agg_pf, callTimeline=part.call_timeline_pf)
                    else:
                        empty = aggregate([], [], pf)
                        kpi, len_bins_out, hours_out = empty.kpi, empty.lengths, empty.hours
                        series_out = empty.series
                    series_out["byPf"] = {pid: p.series_pf for pid, p in parts.items()}
                    gap_bins_out = []
                    for gi, (name, _, _) in enumerate(GAP_BUCKETS):
                        counts, rates = {}, {}
                        for pid, p in parts.items():
                            cnt, inp, cr = p.gap_acc_pf[gi]
                            counts[pid] = cnt
                            rates[pid] = round(cr / inp * 100, 1) if cnt and inp else None
                        gap_bins_out.append(dict(b=name, byPf=rates, nByPf=counts, n=sum(counts.values())))
            con.row_factory = prev_factory
            quotas, latest_q_ts = _build_quotas(store, installed, now, con=con) if not sessions_only else ([], 0)
            sky_win = None
            if installed.get("Codex") and (not sessions_only or (not mod and pf in ("all", "Codex") and client != "t3")):
                sky_win = summarize_skydive_for_window(start_ts, end_ts, root=getattr(store, "skydive_root", None), now_ts=now)
                if sky_win and sessions_only:
                    quotas, latest_q_ts = _build_quotas(store, installed, now, con=con)
            if sky_win:
                cdx_q_entry = next((q for q in quotas if q.get("platform") == "Codex"), None)
                cdx_sky_q = cdx_q_entry.get("skydive") if isinstance(cdx_q_entry, dict) else None
                if isinstance(cdx_sky_q, dict) and cdx_sky_q.get("weeklyRefH"):
                    sky_rate_ctx = {
                        "weeklyRefH": cdx_sky_q["weeklyRefH"],
                        "ratePctPerH": cdx_sky_q.get("ratePctPerH"),
                        "calibrated": bool(cdx_sky_q.get("calibrated")),
                        "planRef": cdx_sky_q.get("planRef") or "Pro 100 (~5h/周)",
                    }
                    sky_cycle_start = cdx_sky_q.get("cycleStartTs")
                    sky_cap_scale = float(cdx_sky_q.get("capScale") or 1.0)
                else:
                    plan_hint = str(cdx_q_entry.get("plan") or "") if isinstance(cdx_q_entry, dict) else ""
                    sky_rate_ctx = resolve_skydive_rate_context(plan_type=plan_hint)
                    sky_cycle_start = None
                    sky_cap_scale = 1.0
                annotate_skydive_quota_shares(
                    sky_win,
                    rate_ctx=sky_rate_ctx,
                    cycle_start_ts=sky_cycle_start,
                    cap_scale=sky_cap_scale,
                )
            con.row_factory = None
            # Rank all roots using counts and cross-window bounds, then materialize only the page.
            use_counts = page_args and not mod and not full_scan and (whole or pf not in by_platform)
            if use_counts:
                counts = {}
                for pid in (keys if whole else [pf]):
                    counts.update(_page_window_counts(con, pid, start_ts, end_ts, client))
                all_sess_meta, root_sid_map = _fetch_scoped_sessions(con, list(counts))
            else:
                counts = {}
                for r in scoped_rows:
                    k = (r[_I_PF], r[_I_SID])
                    if k in counts:
                        counts[k][1] = r[_I_TS]
                        counts[k][2] += 1
                    else:
                        counts[k] = [r[_I_TS], r[_I_TS], 1]
            root_keys = {(p, root_sid_map.get((p, sid), sid)) for p, sid in counts}
            sess_bounds = _fetch_scoped_bounds(con, list(root_keys.union(counts)))
            if page_args:
                filtered = sess_bounds
                if client != "all" or mod:
                    cross = [k for k in root_keys if k in sess_bounds and
                             (sess_bounds[k][0] < start_ts or sess_bounds[k][1] >= end_ts)]
                    filtered = _fetch_scoped_bounds(con, cross, client=client, mod=mod)
                sky_runs = sky_win["runs"] if sky_win and pf in ("all", "Codex") and not mod and client != "t3" else []
                display_page, page_keys, page_meta = _plan_page(
                    con, page_args, counts, all_sess_meta, root_sid_map, sess_bounds, filtered, sky_runs,
                    None if use_counts else scoped_rows, start_ts, end_ts, client, now, now_year,
                )
                page_meta.update(rev=pinned_rev, auxRev=aux_rev, dbGen=db_gen_in_tx, slot=scope_slot)
                if use_counts:
                    selected = defaultdict(list)
                    for p, sid in counts:
                        if (p, root_sid_map.get((p, sid), sid)) in page_keys:
                            selected[p].append(sid)
                    scoped_rows = []
                    for p, sids in selected.items():
                        for i in range(0, len(sids), 400):
                            scoped_rows.extend(_enrich_call_tuples(
                                _window_calls(con, sel_cols, start_ts, end_ts, client, p, sids[i:i+400]), include_turns))
                    scoped_rows.sort(key=itemgetter(_I_TS, _I_TIDX))
                    all_rows = scoped_rows
                    cm_by_id = _build_cm_map_for_rows(all_rows) if include_turns else {}
            root_groups = defaultdict(lambda: defaultdict(list))
            for r in scoped_rows:
                spf, sid = r[_I_PF], r[_I_SID]
                key = (spf, root_sid_map.get((spf, sid), sid))
                if not page_args or key in page_keys:
                    root_groups[key][sid].append(r)
            ranked_roots = list(root_groups)
            sessions_out = []
            if ranked_roots:
                active_bound_keys_set = set(ranked_roots)
                for key, group in root_groups.items():
                    active_bound_keys_set.update((key[0], sid) for sid in group)
                need_full_by_pf: dict[str, list[str]] = defaultdict(list)
                cross_root_keys: list[tuple[str, str]] = []
                for spf, root_sid in ranked_roots:
                    rb = sess_bounds.get((spf, root_sid))
                    if rb is not None and (rb[0] < start_ts or rb[1] >= end_ts):
                        need_full_by_pf[spf].append(root_sid)
                        cross_root_keys.append((spf, root_sid))

                fetched_main_full: dict[tuple[str, str], list[tuple[Any, ...]]] = defaultdict(list)
                filtered_root_bounds: dict[tuple[str, str], tuple[float, float, int]] = sess_bounds
                if include_turns:
                    for spf, sids in need_full_by_pf.items():
                        for i in range(0, len(sids), 500):
                            chunk = sids[i : i + 500]
                            ph = ",".join("?" for _ in chunk)
                            f_sql = f"SELECT {_CALL_COLS_FULL} FROM calls WHERE platform = ? AND session_id IN ({ph})"
                            f_params: list[Any] = [spf, *chunk]
                            if client in ("native", "t3"):
                                f_sql += " AND client = ?"
                                f_params.append(client)
                            if mod:
                                f_sql += " AND model_display = ?"
                                f_params.append(mod)
                            f_sql += " ORDER BY ts ASC, turn_index ASC"
                            enriched_chunk = _enrich_call_tuples(con.execute(f_sql, f_params).fetchall(), True)
                            for er in enriched_chunk:
                                fetched_main_full[(spf, er[_I_SID])].append(er)
                elif cross_root_keys and (client in ("native", "t3") or mod):
                    # Lightweight aggregate only for cross-boundary roots when filtered; zero turn materialization!
                    filtered_root_bounds = filtered if page_args else _fetch_scoped_bounds(
                        con, cross_root_keys, client=client, mod=mod
                    )

                # Compute canonical `turnsVer` for every active parent & child session over its
                # complete unfiltered DB turns so `build_live_snapshot` (include_turns=False/True)
                # and `get_session_all_turns()` produce bit-for-bit identical digests.
                get_tv_fn = getattr(store, "get_cached_turns_ver", None)
                canonical_turns_ver: dict[tuple[str, str], str] = (
                    get_tv_fn(active_bound_keys_set, expected_db_gen=db_gen_in_tx, db_sig=tv_db_sig)
                    if (callable(get_tv_fn) and tv_db_sig is not None)
                    else {}
                )
                uncached_bound_keys = [bk for bk in active_bound_keys_set if bk not in canonical_turns_ver]
                if uncached_bound_keys:
                    uncached_set = set(uncached_bound_keys)
                    in_mem_all_by_key: dict[tuple[str, str], list[tuple[Any, ...]]] = defaultdict(list)
                    for r in all_rows:
                        rk_all = (r[_I_PF], r[_I_SID])
                        if rk_all in uncached_set:
                            in_mem_all_by_key[rk_all].append(r)

                    missing_ver_keys: list[tuple[str, str]] = []
                    can_reuse_fetched_full = include_turns and client == "all" and not mod
                    for bk in uncached_bound_keys:
                        sb = sess_bounds.get(bk)
                        total_cnt = sb[2] if sb is not None else 0
                        if total_cnt == 0:
                            tv = _compute_turns_ver_from_enriched([])
                            canonical_turns_ver[bk] = tv
                            pending_tv_writes[bk] = tv
                            continue
                        mem_rows = in_mem_all_by_key.get(bk)
                        if mem_rows is not None and len(mem_rows) == total_cnt:
                            tv = _compute_turns_ver_from_enriched(mem_rows)
                            canonical_turns_ver[bk] = tv
                            pending_tv_writes[bk] = tv
                            continue
                        if can_reuse_fetched_full:
                            full_rows = fetched_main_full.get(bk)
                            if full_rows is not None and len(full_rows) == total_cnt:
                                tv = _compute_turns_ver_from_enriched(full_rows)
                                canonical_turns_ver[bk] = tv
                                pending_tv_writes[bk] = tv
                                continue
                        missing_ver_keys.append(bk)

                    if missing_ver_keys:
                        fetched_tvs = _fetch_canonical_turns_ver(con, missing_ver_keys)
                        canonical_turns_ver.update(fetched_tvs)
                        pending_tv_writes.update(fetched_tvs)

                for spf, root_sid in ranked_roots:
                    member_map = root_groups[(spf, root_sid)]
                    root_meta = all_sess_meta.get((spf, root_sid), {})

                    # Build child session entries (all member_sids != root_sid)
                    children_out: list[dict[str, Any]] = []
                    child_sids = [sid for sid in member_map.keys() if sid != root_sid]
                    child_sids.sort(key=lambda csid: member_map[csid][-1][_I_TS], reverse=True)
                    for csid in child_sids:
                        c_win_rows = member_map[csid]
                        c_meta = all_sess_meta.get((spf, csid), {})
                        cm = _compute_session_metrics_t(c_win_rows)
                        c_dom_model = cm["dom_model"]
                        c_has_non_native = cm["has_non_native"]
                        if include_turns and c_has_non_native and len(c_win_rows) >= 20:
                            c_own_fit = _estimate_ttft_otps_pts(_extract_fit_pts_t(c_win_rows))
                        else:
                            c_own_fit = None
                        c_fit = c_own_fit or local_fit_map.get((spf, c_dom_model))
                        c_fit_map = ({**local_fit_map, ("*", "*"): c_own_fit} if c_own_fit else local_fit_map)

                        c_tot = cm["tot_tok"]
                        c_in = cm["in_tot"]
                        c_cr = cm["c_read"]
                        c_out = cm["out_tot"]
                        c_cost = cm["cost_sum"]
                        c_dur = cm["dur_tool_sum"]
                        c_vis = cm["vis_tps"]
                        c_e2e = cm["e2e_tps"]
                        c_raw = cm["raw_tps"]
                        c_ttft = cm["ttft_p50"]
                        c_ttft_est = False
                        c_raw_est = False
                        if c_ttft is None and c_has_non_native and c_fit:
                            c_ttft = c_fit["ttft"]
                            c_ttft_est = True
                        if c_raw is None and c_has_non_native and c_fit:
                            c_tw_otps, c_tw_est = _compute_rollup_otps_from_bm(
                                cm["bm_rollup"], cm["e2e_tok_sum"], cm["dur_sum"], c_fit_map
                            )
                            c_raw = c_tw_otps if c_tw_otps is not None else c_fit["otps"]
                            c_raw_est = c_tw_est if c_tw_otps is not None else True
                        if c_raw is not None and c_e2e > 0 and c_raw < c_e2e:
                            c_raw = c_e2e

                        cb = sess_bounds.get((spf, csid))
                        c_first_ts = cb[0] if (cb and cb[0] > 0) else float(c_win_rows[0][_I_TS])
                        c_last_ts = cb[1] if (cb and cb[1] > 0) else float(c_win_rows[-1][_I_TS])
                        c_total_calls = cb[2] if (cb and cb[2] > 0) else len(c_win_rows)
                        if include_turns:
                            c_seed: dict[str, tuple[str, float]] = {}
                            if len(c_win_rows) > 40:
                                for px in c_win_rows[:-40]:
                                    c_seed[px[_I_SID]] = (px[_I_MODEL], float(px[_I_TS]))
                            c_turns, _ = _build_turn_list_t(
                                c_win_rows[-40:],
                                now,
                                fit_map=c_fit_map,
                                now_year=now_year,
                                prev_seed_by_sid=c_seed,
                                cm_by_id=cm_by_id,
                            )
                            c_truncated = c_total_calls > len(c_turns)
                        else:
                            c_turns = []
                            c_truncated = c_total_calls > 0
                        c_cache = round((c_cr / c_in) * 100.0, 1) if c_in > 0 else 0.0
                        c_role = str(c_meta.get("role_label") or ("安全审查" if c_dom_model == "Codex Auto-Review" else "子会话"))
                        c_title = str(c_meta.get("title") or f"{c_role} {csid[:8]}")
                        c_st_at, c_st_full = _fmt_short_and_full_dt(c_first_ts, now_year)
                        c_la_at, c_la_full = _fmt_short_and_full_dt(c_last_ts, now_year)
                        c_turns_ver = canonical_turns_ver[(spf, csid)]
                        children_out.append(
                            {
                                "id": _dom_id(f"{spf[:3].lower()}-c", csid),
                                "rawId": csid,
                                "turnsVer": c_turns_ver,
                                "title": c_title,
                                "role": c_role,
                                "pf": spf,
                                "model": c_dom_model,
                                "when": format_relative_age(c_last_ts, now),
                                "startedTs": c_first_ts,
                                "lastTs": c_last_ts,
                                "startedAt": c_st_at,
                                "lastActiveAt": c_la_at,
                                "startedFull": c_st_full,
                                "lastActiveFull": c_la_full,
                                "calls": len(c_win_rows),
                                "totalCalls": c_total_calls,
                                "truncated": c_truncated,
                                "totK": round(c_tot / 1000.0, 1),
                                "outK": round(c_out / 1000.0, 1),
                                "cache": c_cache,
                                "ttft": c_ttft,
                                "ttftEst": c_ttft_est,
                                "e2eTps": c_e2e,
                                "visTps": c_vis,
                                "rawTps": c_raw,
                                "rawEst": c_raw_est,
                                "fitR": c_fit["r"] if c_fit else None,
                                "fitN": c_fit["n"] if c_fit else 0,
                                "fitSrc": ("本子会话拟合" if c_own_fit else "同模型回归基准") if c_fit else "",
                                "durSec": round(c_dur, 1),
                                "cost": round(c_cost, 3),
                                "turns": c_turns,
                            }
                        )

                    main_win_rows = member_map.get(root_sid, [])
                    if len(member_map) == 1:
                        all_member_win_rows = next(iter(member_map.values()))
                        member_min_ts = float(all_member_win_rows[0][_I_TS])
                        member_max_ts = float(all_member_win_rows[-1][_I_TS])
                    else:
                        all_member_win_rows = [r for rows in member_map.values() for r in rows]
                        member_min_ts = min(float(rows[0][_I_TS]) for rows in member_map.values())
                        member_max_ts = max(float(rows[-1][_I_TS]) for rows in member_map.values())

                    sm = _compute_session_metrics_t(all_member_win_rows)
                    dom_model = mod if mod else sm["dom_model"]
                    s_has_non_native = sm["has_non_native"]

                    rb = sess_bounds.get((spf, root_sid))
                    is_cross = rb is not None and (rb[0] < start_ts or rb[1] >= end_ts)

                    if include_turns:
                        main_full = fetched_main_full.get((spf, root_sid), []) if is_cross else main_win_rows
                        if main_full:
                            disp_source = main_full
                        elif main_win_rows:
                            disp_source = main_win_rows
                        else:
                            disp_source = sorted(
                                all_member_win_rows,
                                key=lambda r: (r[_I_TS], r[_I_TIDX]),
                            )
                        main_calls_cnt = len(disp_source)
                        disp_first_ts = float(disp_source[0][_I_TS]) if disp_source else 0.0
                        disp_last_ts = float(disp_source[-1][_I_TS]) if disp_source else 0.0
                        if len(disp_source) >= 20 and any(not x[_I_NATIVE] for x in disp_source):
                            s_own_fit = _estimate_ttft_otps_pts(_extract_fit_pts_t(disp_source))
                        else:
                            s_own_fit = None
                        s_fit = s_own_fit or local_fit_map.get((spf, dom_model))
                        s_fit_map = ({**local_fit_map, ("*", "*"): s_own_fit} if s_own_fit else local_fit_map)
                        s_seed: dict[str, tuple[str, float]] = {}
                        if len(disp_source) > 60:
                            for px in disp_source[:-60]:
                                s_seed[px[_I_SID]] = (px[_I_MODEL], float(px[_I_TS]))
                        use_cm_override = not (is_cross and main_full and not mod)
                        disp_slice = disp_source[-60:]
                        turns_out, _ = _build_turn_list_t(
                            disp_slice,
                            now,
                            fit_map=s_fit_map,
                            now_year=now_year,
                            prev_seed_by_sid=s_seed,
                            cm_by_id=(cm_by_id if use_cm_override else None),
                        )
                        sess_gap_bins = _build_session_gap_bins_t(disp_source)
                        s_truncated = main_calls_cnt > len(disp_slice)
                    else:
                        if is_cross:
                            fb = filtered_root_bounds.get((spf, root_sid))
                            if fb is not None and fb[2] > 0:
                                main_calls_cnt = fb[2]
                                disp_first_ts = fb[0]
                                disp_last_ts = fb[1]
                            elif main_win_rows:
                                main_calls_cnt = len(main_win_rows)
                                disp_first_ts = float(main_win_rows[0][_I_TS])
                                disp_last_ts = float(main_win_rows[-1][_I_TS])
                            else:
                                main_calls_cnt = len(all_member_win_rows)
                                disp_first_ts = member_min_ts
                                disp_last_ts = member_max_ts
                        elif main_win_rows:
                            main_calls_cnt = len(main_win_rows)
                            disp_first_ts = float(main_win_rows[0][_I_TS])
                            disp_last_ts = float(main_win_rows[-1][_I_TS])
                        else:
                            main_calls_cnt = len(all_member_win_rows)
                            disp_first_ts = member_min_ts
                            disp_last_ts = member_max_ts
                        s_own_fit = None
                        s_fit = local_fit_map.get((spf, dom_model))
                        s_fit_map = local_fit_map
                        turns_out = []
                        sess_gap_bins = []
                        s_truncated = main_calls_cnt > 0

                    first_ts = member_min_ts
                    if disp_first_ts > 0.0 and disp_first_ts < first_ts:
                        first_ts = disp_first_ts
                    last_ts = member_max_ts
                    if disp_last_ts > last_ts:
                        last_ts = disp_last_ts
                    for c_obj in children_out:
                        cst = c_obj.get("startedTs", 0.0)
                        if cst > 0.0 and cst < first_ts:
                            first_ts = cst
                        clt = c_obj.get("lastTs", 0.0)
                        if clt > last_ts:
                            last_ts = clt

                    age_h = round(max(0.0, (now - last_ts) / 3600.0), 2)
                    title = str(root_meta.get("title") or f"{spf} 会话 {root_sid[:8]}")
                    s_client = str(root_meta.get("client") or all_member_win_rows[-1][_I_CLIENT] or "native")
                    extra_tag = str(root_meta.get("extra_tag") or "")

                    roll_tot_tok = sm["tot_tok"]
                    s_in = sm["in_tot"]
                    s_cr = sm["c_read"]
                    s_cw = sm["c_write"]
                    roll_out_tok = sm["out_tot"]
                    roll_cost_raw = sm["cost_sum"]
                    sw_in = sm["warm_in"]
                    sw_cr = sm["warm_cr"]
                    roll_dur = sm["dur_tool_sum"]
                    roll_idle_sec = sm["gap_sum"]

                    s_cache = round((s_cr / s_in) * 100.0, 1) if s_in > 0 else 0.0
                    s_cwrite = round((s_cw / s_in) * 100.0, 1) if (s_in > 0 and s_cw > 0) else None
                    s_warm = round((sw_cr / sw_in) * 100.0, 1) if sw_in > 0 else s_cache

                    child_summary = {
                        "count": len(children_out),
                        "calls": sum(c["calls"] for c in children_out),
                        "totK": round(sum(c["totK"] for c in children_out), 1),
                        "outK": round(sum(c["outK"] for c in children_out), 1),
                        "cost": round(sum(c["cost"] for c in children_out), 2),
                    }

                    roll_tot_k = round(roll_tot_tok / 1000.0, 1)
                    roll_out_k = round(roll_out_tok / 1000.0, 1)
                    roll_cost = round(roll_cost_raw, 2)
                    roll_vis = sm["vis_tps"]
                    roll_e2e = sm["e2e_tps"]
                    roll_raw = sm["raw_tps"]
                    roll_ttft = sm["ttft_p50"]
                    roll_ttft_est = False
                    roll_raw_est = False
                    if roll_ttft is None and s_has_non_native and s_fit:
                        roll_ttft = s_fit["ttft"]
                        roll_ttft_est = True
                    if roll_raw is None and s_has_non_native and s_fit:
                        s_tw_otps, s_tw_est = _compute_rollup_otps_from_bm(
                            sm["bm_rollup"], sm["e2e_tok_sum"], sm["dur_sum"], s_fit_map
                        )
                        roll_raw = s_tw_otps if s_tw_otps is not None else s_fit["otps"]
                        roll_raw_est = s_tw_est if s_tw_otps is not None else True
                    if roll_raw is not None and roll_e2e > 0 and roll_raw < roll_e2e:
                        roll_raw = roll_e2e

                    tag = extra_tag
                    if not tag:
                        if children_out:
                            tag = f"含{len(children_out)}子会话"
                        elif s_cache >= 96.0:
                            tag = "高命中"
                        else:
                            tag = f"{main_calls_cnt}轮"

                    s_st_at, s_st_full = _fmt_short_and_full_dt(first_ts, now_year)
                    s_la_at, s_la_full = _fmt_short_and_full_dt(last_ts, now_year)
                    s_turns_ver = canonical_turns_ver[(spf, root_sid)]
                    s_uniq_models = sorted({str(r[_I_MODEL]) for r in all_member_win_rows if r[_I_MODEL]})
                    s_entry: dict[str, Any] = {
                        "id": _dom_id(spf[:3].lower(), root_sid),
                        "rawId": root_sid,
                        "turnsVer": s_turns_ver,
                        "ageHours": age_h,
                        "when": format_relative_age(last_ts, now),
                        "startedTs": first_ts,
                        "lastTs": last_ts,
                        "startedAt": s_st_at,
                        "lastActiveAt": s_la_at,
                        "startedFull": s_st_full,
                        "lastActiveFull": s_la_full,
                        "pf": spf,
                        "client": s_client,
                        "model": dom_model,
                        "title": title,
                        "calls": len(all_member_win_rows),
                        "mainCalls": main_calls_cnt,
                        "winCalls": len(main_win_rows),
                        "truncated": s_truncated,
                        "cache": s_cache,
                        "cacheBreak": {
                            "read": s_cache,
                            "write": s_cwrite,
                            "warm": s_warm,
                            "note": (
                                f"主会话 {main_calls_cnt} 轮"
                                + (f" + {len(children_out)} 个子会话" if children_out else "")
                                + f" · 续轮缓存命中 {s_warm:.1f}%"
                            ),
                        },
                        "tag": tag,
                        "ttft": roll_ttft,
                        "ttftEst": roll_ttft_est,
                        "e2eTps": roll_e2e,
                        "rawTps": roll_raw,
                        "rawEst": roll_raw_est,
                        "fitR": s_fit["r"] if s_fit else None,
                        "fitN": s_fit["n"] if s_fit else 0,
                        "fitSrc": ("本会话拟合" if s_own_fit else "同模型回归基准") if s_fit else "",
                        "rollup": {
                            "totK": roll_tot_k,
                            "outK": roll_out_k,
                            "cache": s_cache,
                            "ttft": roll_ttft,
                            "ttftEst": roll_ttft_est,
                            "e2eTps": roll_e2e,
                            "visTps": roll_vis,
                            "rawTps": roll_raw,
                            "rawEst": roll_raw_est,
                            "durSec": round(roll_dur, 1),
                            "idleSec": round(roll_idle_sec, 0),
                            "cost": roll_cost,
                        },
                        "gapBins": sess_gap_bins,
                        "children": children_out,
                        "childSummary": child_summary,
                        "turns": turns_out,
                    }
                    if len(s_uniq_models) > 1:
                        s_entry["models"] = s_uniq_models
                    sessions_out.append(s_entry)
        finally:
            con.row_factory = prev_factory

        if not sessions_only:
            act_days, month_cols, has_pruned_history = _build_annual_activity(
                store, client, now, con=con, pinned_rev=pinned_rev, pinned_db_gen=pinned_db_gen,
                defer_cache_put=pending_ann_put, deferred=deferred, deferred_dims=dims,
            )
    finally:
        con.close()

    if sky_win:
        sky_card_summary = {
            "activeSec": sky_win["activeSec"],
            "activeHours": sky_win["activeHours"],
            "sessions": sky_win["sessions"],
            "taskCount": sky_win["taskCount"],
            "commands": sky_win["commands"],
            "reasoning": sky_win["reasoning"],
            "inputStats": sky_win.get("inputStats"),
            "runs": [
                {
                    "title": r["title"],
                    "timeRange": r["timeRange"],
                    "activeSec": r["activeSec"],
                    "taskCount": r["taskCount"],
                    "commands": r["commands"],
                    "quotaEstPct": r.get("quotaEstPct"),
                }
                for r in sky_win["runs"][:8]
            ],
        }
        for h_obj in harnesses_out:
            if h_obj.get("id") == "Codex":
                h_obj["skydive"] = sky_card_summary
                break
        if pf in ("all", "Codex") and not mod and client in ("all", "native"):
            for r in sky_win["runs"]:
                if page_args and ("Codex", r["id"]) not in page_keys:
                    continue
                st_at, st_full = _fmt_short_and_full_dt(r["startTs"], now_year)
                la_at, la_full = _fmt_short_and_full_dt(r["endTs"], now_year)
                sessions_out.append(
                    {
                        "id": r["id"],
                        "rawId": "",
                        "turnsVer": "",
                        "title": r["title"],
                        "pf": "Codex",
                        "client": "native",
                        "cwd": "",
                        "model": "Skydive (实时流式)",
                        "models": ["Skydive (实时流式)"],
                        "isSkydive": True,
                        "extraTag": "Skydive",
                        "when": format_relative_age(r["endTs"], now),
                        "ageHours": round(max(0.0, (now - r["endTs"]) / 3600.0), 2),
                        "startedTs": r["startTs"],
                        "lastTs": r["endTs"],
                        "startedAt": st_at,
                        "lastActiveAt": la_at,
                        "startedFull": st_full,
                        "lastActiveFull": la_full,
                        "calls": r["commands"],
                        "mainCalls": r["commands"],
                        "winCalls": r["commands"],
                        "totalCalls": r["commands"],
                        "truncated": False,
                        "cache": 0.0,
                        "tag": "Skydive · 共享 Codex 额度池",
                        "rollup": {
                            "totK": 0.0,
                            "outK": 0.0,
                            "cache": 0.0,
                            "ttft": None,
                            "ttftEst": False,
                            "e2eTps": 0.0,
                            "visTps": 0.0,
                            "rawTps": None,
                            "rawEst": False,
                            "durSec": r["activeSec"],
                            "idleSec": 0.0,
                            "cost": 0.0,
                        },
                        "skydive": {
                            "activeSec": r["activeSec"],
                            "timeRange": r["timeRange"],
                            "taskCount": r["taskCount"],
                            "commands": r["commands"],
                            "reasoning": r["reasoning"],
                            "steps": r["steps"],
                            "cmdP50": r.get("cmdP50"),
                            "cmdP95": r.get("cmdP95"),
                            "cmdsPerMin": r.get("cmdsPerMin", 0.0),
                            "inputStats": r.get("inputStats"),
                            "bins": r.get("bins") or [],
                            "quotaEstPct": r.get("quotaEstPct"),
                            "inCurrentCycle": bool(r.get("inCurrentCycle", False)),
                            "quotaRatePctPerH": r.get("quotaRatePctPerH"),
                            "quotaWeeklyRefH": r.get("quotaWeeklyRefH"),
                            "quotaCalibrated": bool(r.get("quotaCalibrated", False)),
                            "quotaPlanRef": r.get("quotaPlanRef") or "",
                            "unlinkedSec": r.get("unlinkedSec", 0.0),
                            "unlinkedCommands": r.get("unlinkedCommands", 0),
                            "unlinkedReasoning": r.get("unlinkedReasoning", 0),
                            "unlinkedQuotaEstPct": r.get("unlinkedQuotaEstPct", 0.0),
                            "tasks": r["tasks"],
                        },
                        "gapBins": [],
                        "children": [],
                        "childSummary": None,
                        "turns": [],
                    }
                )
    sessions_out.sort(key=lambda row: (-row["lastTs"], row["pf"], row["rawId"] or row["id"]))
    if page_args:
        by_key = {(row["pf"], row["rawId"] or row["id"]): row for row in sessions_out}
        sessions_out = []
        for item in display_page:
            if isinstance(item, dict):
                item["members"] = [by_key[k] for k in item["members"]]
                sessions_out.append(item)
            else:
                sessions_out.append(by_key[item])
        if sessions_only:
            payload = {"ok": True, "sessions": sessions_out, "sessionPage": page_meta}
            if page_args.batch_key:
                payload = {"ok": True, "batchKey": page_args.batch_key, "members": sessions_out, **page_meta}
            return payload, pending_ann_put, pending_fit_writes, db_gen_in_tx, pending_tv_writes, tv_db_sig

    q_sync_label = format_relative_age(latest_q_ts, now) if latest_q_ts > 0 else "未同步"

    snapshot = {
        "meta": {
            "mode": "live",
            "generatedAt": now,
            "startTs": round(float(start_ts), 3),
            "endTs": round(float(end_ts), 3),
            "revision": int(pinned_rev),
            "quotaRev": int(quota_rev),
            "scanMs": store.last_scan_ms,
            "lastScanTs": store.last_scan_ts,
            "quotaSyncTime": q_sync_label,
            "quotaSyncedTs": latest_q_ts,
            "hasPrunedHistory": has_pruned_history,
            "rng": rng,
            "pf": pf,
            "client": client,
            "mod": mod,
            "modPf": mod_pf if mod else None,
        },
        "installed": installed,
        "sources": sources,
        "quotas": quotas,
        "actDays": act_days,
        "actMonthCols": month_cols,
        "kpi": kpi,
        "harnesses": harnesses_out,
        "series": series_out,
        "models": models_out,
        "diagnostics": {
            "lenBins": len_bins_out,
            "gapBins": gap_bins_out,
            "hours": hours_out,
        },
        "sessions": sessions_out,
    }
    if page_args:
        snapshot["sessionPage"] = page_meta
    return snapshot, pending_ann_put, pending_fit_writes, db_gen_in_tx, pending_tv_writes, tv_db_sig


def _parse_archive_month_bounds(month: str) -> tuple[float, float] | None:
    """Parse `YYYY-MM` into local-time `[start_ts, end_ts)` Unix epoch bounds."""
    s = str(month or "").strip()
    if len(s) != 7 or s[4] != "-":
        return None
    try:
        y = int(s[:4])
        m = int(s[5:7])
        if y < 2000 or y > 2100 or m < 1 or m > 12:
            return None
        start_dt = datetime(y, m, 1)
        end_dt = datetime(y + 1, 1, 1) if m == 12 else datetime(y, m + 1, 1)
        return start_dt.timestamp(), end_dt.timestamp()
    except (TypeError, ValueError, OSError):
        return None


def _aggregate_archive_month_rows(rows: list[Any]) -> list[dict[str, Any]]:
    by_month: dict[str, dict[str, Any]] = {}
    for r in rows:
        ym = str(r[0] or "").strip()
        if len(ym) != 7:
            continue
        entry = by_month.setdefault(
            ym,
            {"month": ym, "sessions": 0, "calls": 0, "totTok": 0, "costUsd": 0.0, "byPf": {}},
        )
        pf_name = str(r[1] or "")
        calls_v = int(r[2] or 0)
        sess_v = int(r[3] or 0)
        tot_v = int(r[4] or 0)
        cost_v = float(r[5] or 0.0)
        entry["calls"] += calls_v
        entry["sessions"] += sess_v
        entry["totTok"] += tot_v
        entry["costUsd"] += cost_v
        if pf_name:
            entry["byPf"][pf_name] = entry["byPf"].get(pf_name, 0) + sess_v
    out: list[dict[str, Any]] = []
    for ym in sorted(by_month.keys(), reverse=True):
        e = by_month[ym]
        out.append(
            {
                "month": ym,
                "sessions": e["sessions"],
                "calls": e["calls"],
                "totTokM": round(e["totTok"] / 1_000_000.0, 2),
                "costUsd": round(e["costUsd"], 2),
                "byPf": e["byPf"],
            }
        )
    return out


def list_archive_months(
    store: TelemetryStore,
    *,
    con: sqlite3.Connection | None = None,
) -> list[dict[str, Any]]:
    """List all calendar months (`YYYY-MM`) present in local SQLite history with closed-month caching.

    Closed historical months (`ts < current_local_month_start`) are cached keyed by
    `(db_epoch, archive_hist_epoch, current_ym, local_tz_sig)`; routine calls only scan
    the current calendar month (`ts >= cur_month_start_ts`) using `idx_calls_ts_turn`.
    """
    now_dt = datetime.now().astimezone()
    cur_ym = now_dt.strftime("%Y-%m")
    cur_month_start_ts = datetime(now_dt.year, now_dt.month, 1).timestamp()
    utc_off = now_dt.utcoffset()
    tz_sig = (time.tzname, int(utc_off.total_seconds()) if utc_off is not None else 0)

    get_hist = getattr(store, "get_cached_archive_hist", None)
    put_hist = getattr(store, "put_cached_archive_hist", None)
    can_cache_hist = callable(get_hist) and callable(put_hist)
    hist_key: tuple[Any, ...] = (
        int(getattr(store, "db_epoch", 0)),
        int(getattr(store, "_archive_hist_epoch", 0)),
        cur_ym,
        tz_sig,
    )
    hist_months = get_hist(hist_key) if can_cache_hist else None

    own_con: sqlite3.Connection | None = None
    c = con
    try:
        if c is None:
            own_con = store._connect(readonly=True)
            c = own_con
        if hist_months is None:
            hist_rows = c.execute(
                """
                SELECT strftime('%Y-%m', c.ts, 'unixepoch', 'localtime') AS ym,
                       c.platform,
                       COUNT(*) AS calls,
                       COUNT(DISTINCT COALESCE(NULLIF(s.parent_session_id, ''), c.session_id)) AS sess,
                       SUM(c.total_tokens) AS tot_tok,
                       SUM(c.cost_usd) AS cost_usd
                FROM calls c
                LEFT JOIN sessions s ON s.platform = c.platform AND s.session_id = c.session_id
                WHERE c.ts > 86400 AND c.ts < ?
                GROUP BY ym, c.platform
                ORDER BY ym DESC, c.platform ASC
                """,
                (cur_month_start_ts,),
            ).fetchall()
            hist_months = _aggregate_archive_month_rows(hist_rows)
            if can_cache_hist:
                put_hist(hist_key, hist_months)

        cur_rows = c.execute(
            """
            SELECT strftime('%Y-%m', c.ts, 'unixepoch', 'localtime') AS ym,
                   c.platform,
                   COUNT(*) AS calls,
                   COUNT(DISTINCT COALESCE(NULLIF(s.parent_session_id, ''), c.session_id)) AS sess,
                   SUM(c.total_tokens) AS tot_tok,
                   SUM(c.cost_usd) AS cost_usd
            FROM calls c
            LEFT JOIN sessions s ON s.platform = c.platform AND s.session_id = c.session_id
            WHERE c.ts >= ?
            GROUP BY ym, c.platform
            ORDER BY ym DESC, c.platform ASC
            """,
            (cur_month_start_ts,),
        ).fetchall()
        cur_months = _aggregate_archive_month_rows(cur_rows)
        if not cur_months:
            return hist_months
        merged_by_ym: dict[str, dict[str, Any]] = {m["month"]: m for m in hist_months}
        for cm in cur_months:
            merged_by_ym[cm["month"]] = cm
        return [merged_by_ym[ym] for ym in sorted(merged_by_ym.keys(), reverse=True)]
    finally:
        if own_con is not None:
            try:
                own_con.close()
            except Exception:
                pass


def get_archive_month_sessions(
    store: TelemetryStore,
    month: str,
    *,
    pf: str = "all",
    client: str = "all",
    q: str = "",
    page: int = 1,
    page_size: int = 20,
    include_titles: bool = True,
    paginate: bool = True,
    con: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    """Query archived sessions for a specific calendar month (`YYYY-MM`) beyond the 30-day hot window."""
    bounds = _parse_archive_month_bounds(month)
    if bounds is None:
        return {"ok": False, "error": "invalid_month"}
    m_start, m_end = bounds
    pf_f = str(pf or "all").strip()
    cl_f = str(client or "all").strip()
    q_low = str(q or "").strip().lower()
    pg = max(1, int(page or 1))
    ps = max(1, min(100, int(page_size or 20)))

    own_con: sqlite3.Connection | None = None
    c = con
    try:
        if c is None:
            own_con = store._connect(readonly=True)
            c = own_con
        # Aggregate per (platform, session_id) in SQL first so we only scan month rows once.
        where_parts = ["c.ts >= ? AND c.ts < ?"]
        params: list[Any] = [m_start, m_end]
        if pf_f and pf_f != "all":
            where_parts.append("c.platform = ?")
            params.append(pf_f)
        if cl_f in ("native", "t3"):
            where_parts.append("c.client = ?")
            params.append(cl_f)
        sql = (
            "SELECT c.platform, c.session_id, "
            "COUNT(*) AS calls, SUM(c.total_tokens) AS tot_tok, SUM(c.output_tokens) AS out_tok, "
            "SUM(c.total_input) AS in_tok, SUM(c.cache_read) AS cr_tok, SUM(c.cost_usd) AS cost_usd, "
            "SUM(COALESCE(c.duration_sec, 0.0) + COALESCE(c.tool_sec, 0.0)) AS dur_sec, "
            "MIN(c.ts) AS min_ts, MAX(c.ts) AS max_ts, MAX(c.model_display) AS dom_model, "
            "MAX(c.client) AS cli "
            f"FROM calls c WHERE {' AND '.join(where_parts)} "
            "GROUP BY c.platform, c.session_id"
        )
        agg_rows = c.execute(sql, params).fetchall()
        if not agg_rows:
            return {
                "ok": True,
                "month": month,
                "total": 0,
                "page": pg,
                "pageSize": ps,
                "summary": {"sessions": 0, "calls": 0, "totTokM": 0.0, "costUsd": 0.0},
                "sessions": [],
            }

        # Load session metadata (title, client, parent_session_id) for matched sessions + parents
        sess_meta: dict[tuple[str, str], tuple[str, str, str]] = {}
        keys = [(str(r[0]), str(r[1])) for r in agg_rows]
        pending = list(keys)
        seen_meta_keys: set[tuple[str, str]] = set()
        for _hop in range(3):
            batch = [k for k in pending if k not in seen_meta_keys]
            if not batch:
                break
            pending = []
            for off in range(0, len(batch), 250):
                chunk = batch[off : off + 250]
                seen_meta_keys.update(chunk)
                vals_sql = ",".join("(?,?)" for _ in chunk)
                mp: list[Any] = []
                for p_v, s_v in chunk:
                    mp.append(p_v)
                    mp.append(s_v)
                for row_m in c.execute(
                    f"WITH _k(pf, sid) AS (VALUES {vals_sql}) "
                    "SELECT s.platform, s.session_id, s.title, s.client, s.parent_session_id "
                    "FROM _k JOIN sessions s ON s.platform = _k.pf AND s.session_id = _k.sid",
                    mp,
                ).fetchall():
                    rk = (str(row_m[0]), str(row_m[1]))
                    par_id = str(row_m[4] or "").strip()
                    sess_meta[rk] = (str(row_m[2] or ""), str(row_m[3] or ""), par_id)
                    if par_id and (rk[0], par_id) not in seen_meta_keys:
                        pending.append((rk[0], par_id))

        def _resolve_root(spf: str, sid: str) -> str:
            cur = sid
            visited = {cur}
            for _ in range(4):
                info = sess_meta.get((spf, cur))
                par = info[2] if info else ""
                if not par or par in visited:
                    break
                visited.add(par)
                cur = par
            return cur

        # Roll up child sessions into their root session within the month
        roots: dict[tuple[str, str], dict[str, Any]] = {}
        for r in agg_rows:
            spf = str(r[0])
            sid = str(r[1])
            root_sid = _resolve_root(spf, sid)
            rk = (spf, root_sid)
            calls_v = int(r[2] or 0)
            tot_v = int(r[3] or 0)
            out_v = int(r[4] or 0)
            in_v = int(r[5] or 0)
            cr_v = int(r[6] or 0)
            cost_v = float(r[7] or 0.0)
            dur_v = float(r[8] or 0.0)
            min_t = float(r[9] or 0.0)
            max_t = float(r[10] or 0.0)
            mod_v = str(r[11] or "")
            cli_v = str(r[12] or "native")

            acc = roots.get(rk)
            if acc is None:
                rmeta = sess_meta.get(rk)
                raw_title = (rmeta[0] if rmeta and rmeta[0] else f"{spf} 会话 {root_sid[:8]}")
                r_client = (rmeta[1] if rmeta and rmeta[1] else cli_v) or "native"
                acc = {
                    "pf": spf,
                    "rawId": root_sid,
                    "title": raw_title,
                    "client": r_client,
                    "model": mod_v,
                    "calls": 0,
                    "children": 0,
                    "totTok": 0,
                    "outTok": 0,
                    "inTok": 0,
                    "crTok": 0,
                    "cost": 0.0,
                    "durSec": 0.0,
                    "startedTs": min_t,
                    "lastTs": max_t,
                    "_bestCalls": -1,
                }
                roots[rk] = acc
            acc["calls"] += calls_v
            if sid != root_sid:
                acc["children"] += 1
            acc["totTok"] += tot_v
            acc["outTok"] += out_v
            acc["inTok"] += in_v
            acc["crTok"] += cr_v
            acc["cost"] += cost_v
            acc["durSec"] += dur_v
            if min_t > 0.0 and (acc["startedTs"] <= 0.0 or min_t < acc["startedTs"]):
                acc["startedTs"] = min_t
            if max_t > acc["lastTs"]:
                acc["lastTs"] = max_t
            if mod_v and calls_v > acc["_bestCalls"]:
                acc["model"] = mod_v
                acc["_bestCalls"] = calls_v

        items: list[dict[str, Any]] = []
        tot_calls_m = 0
        tot_tok_m = 0
        tot_cost_m = 0.0
        for acc in roots.values():
            title_use = acc["title"] if include_titles else f"{acc['pf']} Session {acc['rawId'][:8]}"
            if q_low:
                hay = f"{title_use} {acc['model']} {acc['rawId']} {acc['pf']}".lower()
                if q_low not in hay:
                    continue
            tot_calls_m += acc["calls"]
            tot_tok_m += acc["totTok"]
            tot_cost_m += acc["cost"]
            in_tok = acc["inTok"]
            cache_pct = round((acc["crTok"] / in_tok) * 100.0, 1) if in_tok > 0 else 0.0
            items.append(
                {
                    "pf": acc["pf"],
                    "rawId": acc["rawId"],
                    "title": title_use,
                    "client": acc["client"],
                    "model": acc["model"],
                    "calls": acc["calls"],
                    "children": acc["children"],
                    "totK": round(acc["totTok"] / 1000.0, 1),
                    "outK": round(acc["outTok"] / 1000.0, 1),
                    "cache": cache_pct,
                    "cost": round(acc["cost"], 2),
                    "durSec": round(acc["durSec"], 1),
                    "startedTs": round(acc["startedTs"], 1),
                    "lastTs": round(acc["lastTs"], 1),
                }
            )
        items.sort(key=lambda x: float(x["lastTs"]), reverse=True)
        total_cnt = len(items)
        sliced = items[(pg - 1) * ps : pg * ps] if paginate else items
        return {
            "ok": True,
            "month": month,
            "total": total_cnt,
            "page": pg if paginate else 1,
            "pageSize": ps if paginate else total_cnt,
            "summary": {
                "sessions": total_cnt,
                "calls": tot_calls_m,
                "totTokM": round(tot_tok_m / 1_000_000.0, 2),
                "costUsd": round(tot_cost_m, 2),
            },
            "sessions": sliced,
        }
    finally:
        if own_con is not None:
            try:
                own_con.close()
            except Exception:
                pass
