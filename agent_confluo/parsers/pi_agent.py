"""Strictly read-only parser for Pi Coding Agent & Oh My Pi (omp) local session logs.

Reads ONLY:
  - ~/.pi/agent/sessions/**/*.jsonl (respects $PI_CODING_AGENT_SESSION_DIR and $PI_CODING_AGENT_DIR)
  - ~/.omp/agent/sessions/**/*.jsonl (Oh My Pi fork; respects $OMP_HOME)
  - Optional ~/.pi/agent/confluo-timing.jsonl & ~/.cache/pi-telemetry/pi-telemetry-*.jsonl sidecars
Respects:
  - Native BYOK `usage.cost.total`
  - Official pi-mono `message.durationMs`, `responseModel`, and non-assistant billable
    entries (`usage`, `compaction.usage`, `branch_summary.usage`, `toolResult.usage`)
  - Inline `pi-tps` (`type: "custom", customType: "tps"`) & `confluo-timing.ts` sidecar native TTFT/OTPS
  - Oh My Pi native `message.ttft` (ms), `message.duration` (ms), `completedAt`, and `model_usage`
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import replace as dc_replace
import hashlib
import json
import math
import os
import re
import threading
from pathlib import Path
from typing import Any

from ..models import CallEvent, ParsedFileResult, SessionMeta
from ..pricing import format_model_label, has_specific_model_rate
from .common import (
    classify_and_sanitize_error,
    clean_title,
    extract_json_object_after_key,
    extract_oversized_top_level_type,
    is_safe_regular_file,
    iter_jsonl_bounded,
    jsonl_boundary_fingerprint,
    parse_ts,
    safe_int,
    scandir_safe_regular_files,
)

_PI_SIDECAR_CACHE_LOCK = threading.Lock()
_PI_SIDECAR_CACHE: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()
_PI_SIDECAR_CACHE_MAX = 16

_PI_LARGE_LINE = 262_144
_PI_KEEP_BYTES = 4096
_PI_TS_RE = re.compile(rb'"timestamp"\s*:\s*"?([0-9T:\-\.\+Z]+)"?')
_PI_ROLE_RE = re.compile(rb'"role"\s*:\s*"([^"]+)"')
_PI_TOP_TYPES = frozenset((b"message", b"compaction", b"branch_summary", b"usage", b"model_usage", b"session", b"session_info", b"model_change", b"custom"))
_PI_TOP_TYPE_RE = re.compile(
    rb'(?:(?<=^)|(?<=[{,\s]))"type"\s*:\s*"(message|compaction|branch_summary|usage|model_usage|session|session_info|model_change|custom)"'
)
_PI_ID_RE = re.compile(rb'"id"\s*:\s*"([^"]+)"')
_PI_RESP_ID_RE = re.compile(rb'"(?:responseId|requestId)"\s*:\s*"([^"]+)"')
_PI_MODEL_RE = re.compile(rb'"(?:responseModel|model)"\s*:\s*"([^"]+)"')
_PI_STOP_RE = re.compile(rb'"stopReason"\s*:\s*"([^"]+)"')
_PI_ERR_MSG_RE = re.compile(rb'"errorMessage"\s*:\s*"((?:[^"\\]|\\.){1,512})"')
_PI_DUR_MS_RE = re.compile(rb'"(?:durationMs|duration)"\s*:\s*([0-9]+(?:\.[0-9]+)?)')
_PI_TTFT_MS_RE = re.compile(rb'"ttft"\s*:\s*([0-9]+(?:\.[0-9]+)?)')
_PI_TOOL_RE = re.compile(
    rb'"type"\s*:\s*"(?:toolCall|tool_use)"\s*,\s*(?:"id"\s*:\s*"[^"]*"\s*,\s*)?"name"\s*:\s*"([^"]+)"'
    rb'|"name"\s*:\s*"([^"]+)"\s*,\s*"type"\s*:\s*"(?:toolCall|tool_use)"'
)
_UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_GENERIC_STEMS = frozenset({"session", "transcript", "log", "events"})


def default_pi_root() -> Path:
    env_dir = os.environ.get("PI_CODING_AGENT_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path.home() / ".pi" / "agent"


def default_pi_sessions_dir(root: Path | None = None) -> Path:
    """Resolve Pi session directory, honoring `$PI_CODING_AGENT_SESSION_DIR` when root is not overridden."""
    if root is not None:
        return root / "sessions"
    env_sess = os.environ.get("PI_CODING_AGENT_SESSION_DIR")
    if env_sess:
        return Path(env_sess).expanduser()
    return default_pi_root() / "sessions"


def default_omp_sessions_dir() -> Path:
    """Resolve Oh My Pi (`omp`) session directory (`$OMP_HOME/agent/sessions` or `~/.omp/agent/sessions`)."""
    env_omp = os.environ.get("OMP_HOME")
    if env_omp:
        base = Path(env_omp).expanduser()
        return base / "agent" / "sessions" if (base / "agent").exists() else base / "sessions"
    return Path.home() / ".omp" / "agent" / "sessions"


def pi_session_dirs(root: Path | None = None) -> list[Path]:
    """Return all candidate Pi / Oh My Pi session roots (isolated when `root` is passed explicitly)."""
    if root is not None:
        return [root / "sessions"]
    cands = [default_pi_sessions_dir(None), default_omp_sessions_dir()]
    out: list[Path] = []
    seen: set[str] = set()
    for p in cands:
        key = str(p.expanduser())
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out


def discover_pi_files(root: Path | None = None) -> list[Path]:
    files: list[Path] = []
    seen_ids: set[tuple[int, int] | str] = set()
    for base in pi_session_dirs(root):
        for p, st in scandir_safe_regular_files(base, (".jsonl",), recursive=True):
            dedup_key: tuple[int, int] | str
            if st.st_ino:
                dedup_key = (st.st_dev, st.st_ino)
            else:
                try:
                    dedup_key = str(p.resolve())
                except OSError:
                    dedup_key = str(p)
            if dedup_key not in seen_ids:
                seen_ids.add(dedup_key)
                files.append(p)
    return sorted(files)


def _parse_cost_field(cost_obj: dict[str, Any], key: str) -> float | None:
    val = cost_obj.get(key)
    if val is None or isinstance(val, bool):
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    if math.isfinite(fv) and fv >= 0.0:
        return fv
    return None


def _parse_native_cost_parts(
    usage: dict[str, Any],
    model_raw: str = "",
) -> tuple[float | None, float | None, float | None, float | None]:
    """Return `(total, input_cost, cache_read_cost, cache_write_cost)` from Pi `usage.cost`."""
    cost_obj = usage.get("cost")
    if not isinstance(cost_obj, dict):
        return None, None, None, None
    nc = _parse_cost_field(cost_obj, "total")
    if nc is None:
        return None, None, None, None
    # When `totalFromProvider` is explicitly False, Pi did NOT receive a real provider bill —
    # it multiplied tokens by its local static `models.json` catalog (which may be zero or stale,
    # e.g. $5 Opus 4/5.0 rates on Opus 5.5). Fall back to Confluo's up-to-date 2026 pricing table
    # whenever `total == 0` OR Confluo has an explicit pricing rule for this model.
    if cost_obj.get("totalFromProvider") is False:
        if nc == 0.0 or (model_raw and has_specific_model_rate(model_raw)):
            return None, None, None, None
    return (
        nc,
        _parse_cost_field(cost_obj, "input"),
        _parse_cost_field(cost_obj, "cacheRead"),
        _parse_cost_field(cost_obj, "cacheWrite"),
    )


def _parse_native_cost(usage: dict[str, Any]) -> float | None:
    return _parse_native_cost_parts(usage)[0]


def _parse_ms_to_sec(val: object) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        ms = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(ms) or ms <= 0.0:
        return None
    return ms / 1000.0


def _combine_provider_model(provider: Any, model: Any) -> str:
    m_s = str(model or "").strip()
    p_s = str(provider or "").strip()
    if m_s and p_s and "/" not in m_s:
        return f"{p_s}/{m_s}"
    return m_s


def _decode_pi_json_str(raw: bytes) -> str:
    try:
        return str(json.loads(b'"' + raw + b'"')).strip()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return raw.decode("utf-8", errors="ignore").strip()


def pi_sidecar_paths(root: Path | None = None) -> list[Path]:
    """Return existing optional Pi timing sidecar files (confluo-timing.jsonl & pi-tps exports)."""
    roots: list[Path] = [root] if root is not None else [default_pi_root()]
    cands: list[Path] = []
    seen: set[str] = set()
    for base in roots:
        if not base.is_dir() or base.is_symlink():
            continue
        for pat in ("confluo-timing.jsonl", "tps-*.jsonl", "pi-tps*.jsonl"):
            try:
                for p in sorted(base.glob(pat)):
                    if not is_safe_regular_file(p, root=base):
                        continue
                    rk = str(p.resolve())
                    if rk not in seen:
                        seen.add(rk)
                        cands.append(p)
            except OSError:
                continue
    if root is None:
        cache_dir = Path.home() / ".cache" / "pi-telemetry"
        if cache_dir.is_dir() and not cache_dir.is_symlink():
            try:
                for p in sorted(cache_dir.glob("pi-telemetry-*.jsonl")):
                    if not is_safe_regular_file(p, root=cache_dir):
                        continue
                    rk = str(p.resolve())
                    if rk not in seen:
                        seen.add(rk)
                        cands.append(p)
            except OSError:
                pass
    return cands


def _extract_timing_tuple(obj: dict[str, Any]) -> tuple[float | None, float | None, float | None]:
    """Extract `(ttft_sec, stream_sec, total_sec)` from a `pi-tps` or `confluo-timing` payload."""
    data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
    timing = data.get("timing") if isinstance(data.get("timing"), dict) else data
    ttft_s = _parse_ms_to_sec(timing.get("ttftMs") if timing.get("ttftMs") is not None else timing.get("ttft"))
    stream_s = _parse_ms_to_sec(
        timing.get("streamMs") if timing.get("streamMs") is not None else timing.get("generationMs")
    )
    total_s = _parse_ms_to_sec(
        timing.get("totalMs")
        if timing.get("totalMs") is not None
        else (timing.get("durationMs") if timing.get("durationMs") is not None else timing.get("duration"))
    )
    return ttft_s, stream_s, total_s


def _apply_pi_native_timing(
    ev: CallEvent,
    ttft_s: float | None,
    stream_s: float | None,
    total_s: float | None,
) -> bool:
    """Apply validated native TTFT & decode duration to a Pi CallEvent. Returns True if upgraded."""
    if ttft_s is None or not (0.01 <= ttft_s <= 120.0):
        return False
    dec_s: float | None = None
    if stream_s is not None and stream_s >= 0.05:
        dec_s = stream_s
    elif total_s is not None and total_s > ttft_s + 0.05:
        dec_s = total_s - ttft_s
    elif ev.duration_sec is not None and ev.duration_sec > ttft_s + 0.05:
        dec_s = ev.duration_sec - ttft_s
    if dec_s is None or dec_s < 0.05:
        return False
    if ev.output_tokens > 0 and (ev.output_tokens / dec_s) > 1500.0:
        return False
    eff_dur = total_s if (total_s is not None and total_s >= ttft_s + dec_s * 0.8 and total_s <= 600.0) else (ttft_s + dec_s)
    if not (0.05 <= eff_dur <= 600.0):
        return False
    ev.duration_sec = round(eff_dur, 3)
    ev.ttft_sec = round(ttft_s, 3)
    ev.has_native_timing = True
    return True


def load_pi_sidecar_timings(root: Path | None = None, *, bypass_cache: bool = False) -> dict[str, Any]:
    """Load optional Pi native timing records from confluo-timing.jsonl & pi-tps exports (stat-cached)."""
    paths = pi_sidecar_paths(root)
    sig_parts: list[tuple[str, int, int, int, int]] = []
    valid_paths: list[Path] = []
    for path in paths:
        try:
            st = path.stat()
            sig_parts.append((str(path.resolve()), st.st_mtime_ns, st.st_size, int(st.st_ino), int(st.st_ctime_ns)))
            valid_paths.append(path)
        except OSError:
            continue
    if not valid_paths:
        return {"by_entry": {}, "by_sess": {}, "global": []}
    cache_key = tuple(sig_parts)
    if not bypass_cache:
        with _PI_SIDECAR_CACHE_LOCK:
            cached = _PI_SIDECAR_CACHE.get(cache_key)
            if cached is not None:
                _PI_SIDECAR_CACHE.move_to_end(cache_key)
                return {
                    "by_entry": dict(cached["by_entry"]),
                    "by_sess": {k: list(v) for k, v in cached["by_sess"].items()},
                    "global": list(cached["global"]),
                }

    by_entry: dict[tuple[str, str], dict[str, Any]] = {}
    by_sess: dict[str, list[dict[str, Any]]] = {}
    global_list: list[dict[str, Any]] = []
    for path in valid_paths:
        try:
            with path.open("r", encoding="utf-8", errors="replace") as f:
                file_sid = ""
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    if obj.get("type") == "session" and isinstance(obj.get("id"), str):
                        file_sid = obj["id"].strip()
                        continue
                    # Support both flat confluo-timing records and pi-tps custom entries
                    if obj.get("type") == "custom" and obj.get("customType") not in ("tps", "pi-tps", "confluo_timing"):
                        continue
                    ttft_s, stream_s, total_s = _extract_timing_tuple(obj)
                    if ttft_s is None:
                        continue
                    data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
                    toks = data.get("tokens") if isinstance(data.get("tokens"), dict) else {}
                    out_tok = safe_int(obj.get("outputTokens") or toks.get("output"))
                    sid = str(obj.get("sessionId") or file_sid or "").strip()
                    eid = str(obj.get("entryId") or obj.get("parentId") or "").strip()
                    ts_v = parse_ts(obj.get("ts") or obj.get("timestamp"))
                    rec = {
                        "sid": sid,
                        "eid": eid,
                        "ts": ts_v,
                        "out": out_tok,
                        "ttft_s": ttft_s,
                        "stream_s": stream_s,
                        "total_s": total_s,
                    }
                    if sid and eid:
                        by_entry[(sid, eid)] = rec
                    if sid:
                        by_sess.setdefault(sid, []).append(rec)
                    else:
                        global_list.append(rec)
        except OSError:
            continue
    result = {"by_entry": by_entry, "by_sess": by_sess, "global": global_list}
    with _PI_SIDECAR_CACHE_LOCK:
        _PI_SIDECAR_CACHE[cache_key] = {
            "by_entry": dict(by_entry),
            "by_sess": {k: list(v) for k, v in by_sess.items()},
            "global": list(global_list),
        }
        _PI_SIDECAR_CACHE.move_to_end(cache_key)
        while len(_PI_SIDECAR_CACHE) > _PI_SIDECAR_CACHE_MAX:
            _PI_SIDECAR_CACHE.popitem(last=False)
    return result


def parse_pi_file(
    file_path: Path,
    t3_sessions: dict[str, str] | None = None,
    sidecar_timings: dict[str, Any] | None = None,
    *,
    resume_state: dict[str, Any] | None = None,
    out_state: dict[str, Any] | None = None,
) -> ParsedFileResult:
    """Parse one Pi / Oh My Pi session JSONL file (zero synthetic durations, scoped call_id)."""
    try:
        st = file_path.stat()
    except OSError:
        return ParsedFileResult(platform="Pi", file_path=str(file_path), mtime_ns=0, size_bytes=0, io_error=True)

    stem_low = file_path.stem.lower()
    is_omp = ".omp" in file_path.parts
    t3_map = t3_sessions or {}
    start_offset = 0
    start_line_idx = 1
    if resume_state is not None and not sidecar_timings:
        start_offset = int(resume_state["offset"])
        start_line_idx = int(resume_state["last_line_idx"]) + 1
        session_id = str(resume_state["session_id"])
        cwd = str(resume_state["cwd"])
        session_name = str(resume_state["session_name"])
        first_user_prompt = str(resume_state["first_user_prompt"])
        current_model = str(resume_state["current_model"])
        calls: list[CallEvent] = [dc_replace(c) for c in resume_state["calls"]]
        call_entry_ids: list[str] = list(resume_state["call_entry_ids"])
        entry_id_to_call: dict[str, CallEvent] = {
            eid: ev for eid, ev in zip(call_entry_ids, calls) if eid
        }
        prev_ts = float(resume_state["prev_ts"])
        last_trigger_ts = float(resume_state["last_trigger_ts"])
        error_count = int(resume_state["error_count"])
        checkpoint_count = int(resume_state["checkpoint_count"])
        pending_compaction = bool(resume_state["pending_compaction"])
        last_line_idx = int(resume_state["last_line_idx"])
        is_fork_session = bool(resume_state.get("is_fork_session", False))
        has_session_header = bool(resume_state.get("has_session_header", False))
        session_header_ts = float(resume_state.get("session_header_ts", 0.0))
        fork_parent_id = str(resume_state.get("fork_parent_id", ""))
    else:
        if stem_low in _GENERIC_STEMS and file_path.parent.name:
            session_id = f"{file_path.parent.name}-{file_path.stem}"
        else:
            session_id = file_path.stem
        cwd = ""
        session_name = ""
        first_user_prompt = ""
        current_model = ""
        calls = []
        call_entry_ids = []
        entry_id_to_call = {}
        prev_ts = 0.0
        last_trigger_ts = 0.0
        error_count = 0
        checkpoint_count = 0
        pending_compaction = False
        last_line_idx = 0
        is_fork_session = False
        has_session_header = False
        session_header_ts = 0.0
        fork_parent_id = ""

    def _append_call(
        *,
        line_idx: int,
        raw_cid: str,
        ev_ts: float,
        req_start_ts: float,
        model_raw: str,
        usage: dict[str, Any],
        thinking_chars: int,
        cmd: str,
        is_err: bool,
        err_msg: str = "",
        native_dur_sec: float | None = None,
        native_ttft_sec: float | None = None,
        force_compaction: bool = False,
        consume_trigger: bool = True,
        provider_resp_id: str = "",
    ) -> None:
        nonlocal prev_ts, last_trigger_ts, pending_compaction
        uncached = max(0, safe_int(usage.get("input")))
        c_read = max(0, safe_int(usage.get("cacheRead")))
        c_write = max(0, safe_int(usage.get("cacheWrite")))
        out_tok = max(0, safe_int(usage.get("output")))
        if uncached == 0 and c_read == 0 and c_write == 0 and out_tok == 0:
            return

        ts = ev_ts if ev_ts > 0 else st.st_mtime
        eff_model = model_raw or current_model or "unknown"
        mdisp, msub = format_model_label(eff_model, "Pi")
        native_cost, native_in_cost, native_cr_cost, native_cw_cost = _parse_native_cost_parts(usage, eff_model)

        gap_sec = 0.0
        if prev_ts > 0 and ts > prev_ts:
            gap_sec = min(604800.0, ts - prev_ts)

        # Prefer native monotonic durationMs / duration (pi-mono / omp); else measured span; ZERO synthetic!
        dur_sec: float | None = None
        if native_dur_sec is not None and 0.05 <= native_dur_sec <= 600.0:
            dur_sec = round(native_dur_sec, 3)
        elif req_start_ts > 0 and ts > req_start_ts:
            d_cand = ts - req_start_ts
            if 0.35 <= d_cand <= 180.0:
                dur_sec = round(d_cand, 2)
        elif consume_trigger and last_trigger_ts > 0 and ts > last_trigger_ts:
            d_cand = ts - last_trigger_ts
            if 0.35 <= d_cand <= 180.0:
                dur_sec = round(d_cand, 2)
        if consume_trigger:
            last_trigger_ts = 0.0

        ttft_sec: float | None = None
        has_native_timing = False
        if (
            dur_sec is not None
            and native_ttft_sec is not None
            and 0.01 <= native_ttft_sec < dur_sec - 0.15
            and (out_tok <= 0 or (out_tok / (dur_sec - native_ttft_sec)) <= 1500.0)
        ):
            ttft_sec = round(native_ttft_sec, 3)
            has_native_timing = True

        explicit_reas = max(0, safe_int(usage.get("reasoning")))
        if explicit_reas > 0:
            reas_tok = min(explicit_reas, out_tok) if out_tok > 0 else explicit_reas
        elif thinking_chars > 0:
            reas_tok = min(int(thinking_chars / 3.6), int(out_tok * 0.78))
        else:
            reas_tok = 0

        is_comp = force_compaction or pending_compaction
        if not force_compaction:
            pending_compaction = False

        cid = raw_cid or f"m:{line_idx}"
        resp_clean = (provider_resp_id or "").strip()
        if resp_clean and len(resp_clean) >= 10:
            dkey = f"pi_resp:{resp_clean}"
        elif ev_ts > 0.0 and (has_session_header or is_fork_session or len(raw_cid) >= 8):
            fp_raw = f"{raw_cid}|{ev_ts:.3f}|{eff_model.lower()}|{uncached}|{c_read}|{c_write}|{out_tok}|{cmd}"
            dkey = f"pi_fp:{hashlib.sha256(fp_raw.encode('utf-8')).hexdigest()[:24]}"
        else:
            dkey = ""
        # Pre-fork inherited turns (earlier than fork session header timestamp) yield to the canonical parent
        drank = 1 if (is_fork_session and (session_header_ts <= 0.0 or (ev_ts > 0.0 and ev_ts < session_header_ts))) else 0
        err_kind, err_sum = classify_and_sanitize_error(
            err_msg,
            is_error=is_err,
            is_retry=is_err,
            platform="Pi",
        )
        ev = CallEvent(
            platform="Pi",
            session_id=session_id,
            call_id=f"{session_id}:{cid}:{len(calls) + 1}",
            ts=ts,
            model_raw=eff_model,
            model_display=mdisp,
            model_sub=msub,
            client="native",
            uncached_input=uncached,
            cache_read_tokens=c_read,
            cache_write_tokens=c_write,
            output_tokens=out_tok,
            reasoning_tokens=reas_tok,
            duration_sec=dur_sec,
            ttft_sec=ttft_sec,
            gap_sec=round(gap_sec, 1),
            cmd=cmd,
            is_error=is_err,
            is_retry=is_err,
            is_compaction=is_comp,
            native_cost_usd=native_cost,
            has_native_timing=has_native_timing,
            turn_index=len(calls) + 1,
            error_kind=err_kind,
            error_summary=err_sum,
            native_input_cost_usd=native_in_cost,
            native_cache_read_cost_usd=native_cr_cost,
            native_cache_write_cost_usd=native_cw_cost,
            dedup_key=dkey,
            dedup_rank=drank,
        )
        calls.append(ev)
        call_entry_ids.append(raw_cid)
        if raw_cid:
            entry_id_to_call[raw_cid] = ev
        prev_ts = ts

    offset_tracker: list[int] | None = [] if (out_state is not None and not sidecar_timings) else None
    try:
        for line_idx, (raw_line, tail_bytes, is_oversized) in enumerate(
            iter_jsonl_bounded(
                file_path,
                max_line_bytes=_PI_LARGE_LINE,
                head_keep=_PI_KEEP_BYTES,
                tail_keep=_PI_KEEP_BYTES,
                start_offset=start_offset,
                offset_out=offset_tracker,
            ),
            start=start_line_idx,
        ):
            last_line_idx = line_idx
            if not raw_line.strip():
                continue
            # Fast-path oversized lines (>256 KB, e.g. giant toolResult stdout, base64 images, or huge write toolCall)
            if is_oversized:
                head = raw_line
                et_b = extract_oversized_top_level_type(head, tail_bytes, allowed=_PI_TOP_TYPES)
                if not et_b:
                    tm_fb = _PI_TOP_TYPE_RE.search(tail_bytes) or _PI_TOP_TYPE_RE.search(head)
                    if tm_fb:
                        et_b = tm_fb.group(1)
                    elif _PI_ROLE_RE.search(head) or _PI_ROLE_RE.search(tail_bytes):
                        et_b = b"message"
                if et_b == b"compaction":
                    pending_compaction = True
                    checkpoint_count += 1
                    usage_ov = extract_json_object_after_key(
                        tail_bytes, b"usage", from_end=True
                    ) or extract_json_object_after_key(head, b"usage", from_end=False)
                    if isinstance(usage_ov, dict):
                        tsm = _PI_TS_RE.search(head) or _PI_TS_RE.search(tail_bytes)
                        ev_ts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                        idm = _PI_ID_RE.search(head) or _PI_ID_RE.search(tail_bytes)
                        ov_cid = idm.group(1).decode("utf-8", "ignore") if idm else ""
                        _append_call(
                            line_idx=line_idx,
                            raw_cid=ov_cid,
                            ev_ts=ev_ts,
                            req_start_ts=0.0,
                            model_raw="",
                            usage=usage_ov,
                            thinking_chars=0,
                            cmd="compaction",
                            is_err=False,
                            force_compaction=True,
                            consume_trigger=False,
                        )
                elif et_b in (b"branch_summary", b"usage", b"model_usage"):
                    usage_ov = extract_json_object_after_key(
                        tail_bytes, b"usage", from_end=True
                    ) or extract_json_object_after_key(head, b"usage", from_end=False)
                    if isinstance(usage_ov, dict):
                        tsm = _PI_TS_RE.search(head) or _PI_TS_RE.search(tail_bytes)
                        ev_ts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                        idm = _PI_ID_RE.search(head) or _PI_ID_RE.search(tail_bytes)
                        ov_cid = idm.group(1).decode("utf-8", "ignore") if idm else ""
                        mm = _PI_MODEL_RE.search(tail_bytes) or _PI_MODEL_RE.search(head)
                        ov_model = mm.group(1).decode("utf-8", "ignore") if mm else ""
                        _append_call(
                            line_idx=line_idx,
                            raw_cid=ov_cid,
                            ev_ts=ev_ts,
                            req_start_ts=0.0,
                            model_raw=ov_model,
                            usage=usage_ov,
                            thinking_chars=0,
                            cmd=et_b.decode("ascii"),
                            is_err=False,
                            consume_trigger=False,
                        )
                elif et_b == b"message":
                    rm = _PI_ROLE_RE.search(head) or _PI_ROLE_RE.search(tail_bytes)
                    role_b = rm.group(1) if rm else b""
                    if role_b in (b"user", b"toolResult"):
                        tsm = _PI_TS_RE.search(head) or _PI_TS_RE.search(tail_bytes)
                        if tsm:
                            ts_v = parse_ts(tsm.group(1).decode("utf-8", "ignore"))
                            if ts_v > 0:
                                last_trigger_ts = ts_v
                        if role_b == b"toolResult":
                            usage_ov = extract_json_object_after_key(
                                tail_bytes, b"usage", from_end=True
                            ) or extract_json_object_after_key(head, b"usage", from_end=False)
                            if isinstance(usage_ov, dict):
                                dm = _PI_DUR_MS_RE.search(tail_bytes) or _PI_DUR_MS_RE.search(head)
                                ov_dur = _parse_ms_to_sec(dm.group(1).decode("utf-8", "ignore")) if dm else None
                                idm = _PI_ID_RE.search(head) or _PI_ID_RE.search(tail_bytes)
                                ov_cid = idm.group(1).decode("utf-8", "ignore") if idm else ""
                                _append_call(
                                    line_idx=line_idx,
                                    raw_cid=ov_cid,
                                    ev_ts=last_trigger_ts,
                                    req_start_ts=0.0,
                                    model_raw="",
                                    usage=usage_ov,
                                    thinking_chars=0,
                                    cmd="tool",
                                    is_err=False,
                                    native_dur_sec=ov_dur,
                                    consume_trigger=False,
                                )
                    elif role_b == b"assistant":
                        sm = _PI_STOP_RE.search(tail_bytes) or _PI_STOP_RE.search(head)
                        em_m = _PI_ERR_MSG_RE.search(tail_bytes) or _PI_ERR_MSG_RE.search(head)
                        ov_err_msg = _decode_pi_json_str(em_m.group(1)) if em_m else ""
                        is_err = bool((sm and sm.group(1).lower() == b"error") or ov_err_msg)
                        if is_err:
                            error_count += 1
                        usage_ov = extract_json_object_after_key(
                            tail_bytes, b"usage", from_end=True
                        ) or extract_json_object_after_key(head, b"usage", from_end=False)
                        if isinstance(usage_ov, dict):
                            tsm = _PI_TS_RE.search(head) or _PI_TS_RE.search(tail_bytes)
                            ev_ts = parse_ts(tsm.group(1).decode("utf-8", "ignore")) if tsm else 0.0
                            mm = _PI_MODEL_RE.search(tail_bytes) or _PI_MODEL_RE.search(head)
                            ov_model = mm.group(1).decode("utf-8", "ignore") if mm else ""
                            idm = _PI_ID_RE.search(head) or _PI_ID_RE.search(tail_bytes)
                            ov_cid = idm.group(1).decode("utf-8", "ignore") if idm else ""
                            tlm = _PI_TOOL_RE.search(head) or _PI_TOOL_RE.search(tail_bytes)
                            ov_cmd = (tlm.group(1) or tlm.group(2)).decode("utf-8", "ignore")[:64] if tlm else "final"
                            dm = _PI_DUR_MS_RE.search(tail_bytes) or _PI_DUR_MS_RE.search(head)
                            ov_dur = _parse_ms_to_sec(dm.group(1).decode("utf-8", "ignore")) if dm else None
                            ttm = _PI_TTFT_MS_RE.search(tail_bytes) or _PI_TTFT_MS_RE.search(head)
                            ov_ttft = _parse_ms_to_sec(ttm.group(1).decode("utf-8", "ignore")) if ttm else None
                            rm_resp = _PI_RESP_ID_RE.search(tail_bytes) or _PI_RESP_ID_RE.search(head)
                            ov_resp_id = rm_resp.group(1).decode("utf-8", "ignore") if rm_resp else ""
                            _append_call(
                                line_idx=line_idx,
                                raw_cid=ov_cid,
                                ev_ts=ev_ts,
                                req_start_ts=0.0,
                                model_raw=ov_model,
                                usage=usage_ov,
                                thinking_chars=0,
                                cmd=ov_cmd,
                                is_err=is_err,
                                err_msg=ov_err_msg,
                                native_dur_sec=ov_dur,
                                native_ttft_sec=ov_ttft,
                                provider_resp_id=ov_resp_id,
                            )
                continue
            try:
                obj = json.loads(raw_line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if not isinstance(obj, dict):
                continue

            etype = obj.get("type")
            if etype == "session":
                has_session_header = True
                if isinstance(obj.get("id"), str) and obj["id"]:
                    session_id = obj["id"]
                if isinstance(obj.get("cwd"), str):
                    cwd = obj["cwd"]
                hdr_ts = parse_ts(obj.get("timestamp"))
                if hdr_ts > 0.0:
                    session_header_ts = hdr_ts
                raw_parent = (
                    obj.get("parentSession")
                    or obj.get("parentSessionId")
                    or obj.get("parent_session")
                    or obj.get("parent_session_id")
                    or obj.get("forkedFrom")
                )
                if isinstance(raw_parent, str) and raw_parent.strip():
                    is_fork_session = True
                    ps_str = raw_parent.strip()
                    pm_uuid = _UUID_RE.search(ps_str)
                    cand_psid = pm_uuid.group(0) if pm_uuid else Path(ps_str).stem
                    if cand_psid and cand_psid != session_id:
                        fork_parent_id = cand_psid
                continue

            if etype == "session_info":
                nm = obj.get("name")
                if isinstance(nm, str) and nm.strip():
                    session_name = nm.strip()
                continue

            if etype == "model_change":
                mid = obj.get("modelId") or obj.get("model")
                prov = obj.get("provider")
                comb = _combine_provider_model(prov, mid)
                if comb:
                    current_model = comb
                continue

            if etype == "compaction":
                pending_compaction = True
                checkpoint_count += 1
                comp_usage = obj.get("usage")
                if isinstance(comp_usage, dict):
                    comp_model = _combine_provider_model(obj.get("provider"), obj.get("model"))
                    _append_call(
                        line_idx=line_idx,
                        raw_cid=str(obj.get("id") or ""),
                        ev_ts=parse_ts(obj.get("timestamp")),
                        req_start_ts=0.0,
                        model_raw=comp_model,
                        usage=comp_usage,
                        thinking_chars=0,
                        cmd="compaction",
                        is_err=False,
                        native_dur_sec=_parse_ms_to_sec(obj.get("durationMs") or obj.get("duration")),
                        native_ttft_sec=_parse_ms_to_sec(obj.get("ttft")),
                        force_compaction=True,
                        consume_trigger=False,
                    )
                continue

            if etype == "branch_summary":
                bs_usage = obj.get("usage")
                if isinstance(bs_usage, dict):
                    bs_model = _combine_provider_model(obj.get("provider"), obj.get("model"))
                    _append_call(
                        line_idx=line_idx,
                        raw_cid=str(obj.get("id") or ""),
                        ev_ts=parse_ts(obj.get("timestamp")),
                        req_start_ts=0.0,
                        model_raw=bs_model,
                        usage=bs_usage,
                        thinking_chars=0,
                        cmd="branch_summary",
                        is_err=False,
                        native_dur_sec=_parse_ms_to_sec(obj.get("durationMs") or obj.get("duration")),
                        native_ttft_sec=_parse_ms_to_sec(obj.get("ttft")),
                        consume_trigger=False,
                    )
                continue

            if etype in ("usage", "model_usage"):
                u_obj = obj.get("usage")
                if isinstance(u_obj, dict):
                    u_model = _combine_provider_model(obj.get("provider"), obj.get("model"))
                    u_cmd = str(obj.get("kind") or obj.get("purpose") or etype)[:64]
                    u_err_msg = str(obj.get("errorMessage") or "").strip()
                    u_err = str(obj.get("stopReason") or "").lower() == "error" or bool(u_err_msg)
                    if u_err:
                        error_count += 1
                    _append_call(
                        line_idx=line_idx,
                        raw_cid=str(obj.get("id") or ""),
                        ev_ts=parse_ts(obj.get("timestamp")),
                        req_start_ts=0.0,
                        model_raw=u_model,
                        usage=u_obj,
                        thinking_chars=0,
                        cmd=u_cmd,
                        is_err=u_err,
                        err_msg=u_err_msg,
                        native_dur_sec=_parse_ms_to_sec(obj.get("durationMs") or obj.get("duration")),
                        native_ttft_sec=_parse_ms_to_sec(obj.get("ttft")),
                        consume_trigger=False,
                    )
                continue

            if etype == "custom":
                ctype = str(obj.get("customType") or "").strip().lower()
                if ctype in ("tps", "pi-tps", "confluo_timing") and calls:
                    ttft_s, stream_s, total_s = _extract_timing_tuple(obj)
                    if ttft_s is not None:
                        data_obj = obj.get("data") if isinstance(obj.get("data"), dict) else {}
                        entry_ref = str(data_obj.get("entryId") or obj.get("entryId") or "").strip()
                        pid_ref = str(obj.get("parentId") or "").strip()
                        target_ev = (
                            (entry_id_to_call.get(entry_ref) if entry_ref else None)
                            or (entry_id_to_call.get(pid_ref) if pid_ref else None)
                        )
                        if target_ev is None:
                            c_ts = parse_ts(obj.get("timestamp"))
                            # Match the most recent non-native assistant call within 15s
                            for cand_ev in reversed(calls):
                                if not cand_ev.has_native_timing and (c_ts <= 0 or abs(c_ts - cand_ev.ts) <= 15.0):
                                    target_ev = cand_ev
                                    break
                        if target_ev is not None and not target_ev.has_native_timing:
                            _apply_pi_native_timing(target_ev, ttft_s, stream_s, total_s)
                continue

            if etype != "message":
                continue
            msg = obj.get("message")
            if not isinstance(msg, dict):
                continue
            role = msg.get("role")
            entry_ts = parse_ts(obj.get("timestamp"))
            msg_ts = parse_ts(msg.get("timestamp"))
            comp_ts = parse_ts(msg.get("completedAt"))
            ev_ts = comp_ts or entry_ts or msg_ts
            if role in ("user", "toolResult"):
                if ev_ts > 0:
                    last_trigger_ts = ev_ts
                if role == "toolResult":
                    tr_usage = msg.get("usage")
                    if isinstance(tr_usage, dict):
                        tr_model = _combine_provider_model(msg.get("provider"), msg.get("model"))
                        tr_cmd = str(msg.get("toolName") or "tool")[:64]
                        tr_err_msg = str(msg.get("errorMessage") or "").strip()
                        _append_call(
                            line_idx=line_idx,
                            raw_cid=str(obj.get("id") or ""),
                            ev_ts=ev_ts,
                            req_start_ts=0.0,
                            model_raw=tr_model,
                            usage=tr_usage,
                            thinking_chars=0,
                            cmd=tr_cmd,
                            is_err=bool(msg.get("isError") or tr_err_msg),
                            err_msg=tr_err_msg,
                            native_dur_sec=_parse_ms_to_sec(msg.get("durationMs") or msg.get("duration")),
                            consume_trigger=False,
                        )
                elif not first_user_prompt:
                    c = msg.get("content")
                    if isinstance(c, str):
                        first_user_prompt = c.strip()
                    elif isinstance(c, list):
                        for blk in c:
                            if isinstance(blk, dict) and blk.get("type") == "text" and blk.get("text"):
                                first_user_prompt = str(blk["text"]).strip()
                                break
                continue

            if role != "assistant":
                continue

            # Check API errors BEFORE skipping zero-token lines so failed 0-token calls still record error_count!
            err_msg = str(msg.get("errorMessage") or obj.get("errorMessage") or "").strip()
            is_err = str(msg.get("stopReason") or "").lower() == "error" or bool(err_msg)
            if is_err:
                error_count += 1

            usage = msg.get("usage")
            if not isinstance(usage, dict):
                continue

            cmd = "final"
            thinking_chars = 0
            content = msg.get("content")
            if isinstance(content, list):
                for blk in content:
                    if not isinstance(blk, dict):
                        continue
                    btype = blk.get("type")
                    if btype in ("toolCall", "tool_use") and blk.get("name") and cmd == "final":
                        cmd = str(blk["name"])[:64]
                    elif btype == "thinking" and isinstance(blk.get("thinking"), str):
                        thinking_chars += len(blk["thinking"])

            native_dur_sec = _parse_ms_to_sec(msg.get("durationMs") if msg.get("durationMs") is not None else msg.get("duration"))
            native_ttft_sec = _parse_ms_to_sec(msg.get("ttft"))
            # In pi-mono, msg.timestamp is request start while entry.timestamp (or omp completedAt) is response end
            req_start_ts = msg_ts if (msg_ts > 0 and ev_ts > msg_ts) else 0.0

            model_raw = (
                _combine_provider_model(msg.get("provider"), msg.get("responseModel") or msg.get("model"))
                or str(obj.get("model") or current_model or "unknown")
            )
            resp_id_val = str(
                msg.get("responseId")
                or msg.get("requestId")
                or obj.get("responseId")
                or obj.get("requestId")
                or ""
            ).strip()
            _append_call(
                line_idx=line_idx,
                raw_cid=str(obj.get("id") or ""),
                ev_ts=ev_ts,
                req_start_ts=req_start_ts,
                model_raw=model_raw,
                usage=usage,
                thinking_chars=thinking_chars,
                cmd=cmd,
                is_err=is_err,
                err_msg=err_msg,
                native_dur_sec=native_dur_sec,
                native_ttft_sec=native_ttft_sec,
                provider_resp_id=resp_id_val,
            )
    except OSError:
        return ParsedFileResult(
            platform="Pi",
            file_path=str(file_path),
            mtime_ns=st.st_mtime_ns,
            size_bytes=st.st_size,
            io_error=True,
        )

    if out_state is not None and not sidecar_timings and offset_tracker and len(offset_tracker) == 2 and offset_tracker[1] == 0:
        end_off = offset_tracker[0]
        if end_off > 0:
            fp = jsonl_boundary_fingerprint(file_path, end_off)
            if fp is not None:
                out_state.clear()
                out_state.update(
                    {
                        "platform": "Pi",
                        "ino": st.st_ino,
                        "offset": end_off,
                        "fp": fp,
                        "last_line_idx": last_line_idx,
                        "session_id": session_id,
                        "cwd": cwd,
                        "session_name": session_name,
                        "first_user_prompt": first_user_prompt,
                        "current_model": current_model,
                        "calls": [dc_replace(c) for c in calls],
                        "call_entry_ids": list(call_entry_ids),
                        "prev_ts": prev_ts,
                        "last_trigger_ts": last_trigger_ts,
                        "error_count": error_count,
                        "checkpoint_count": checkpoint_count,
                        "pending_compaction": pending_compaction,
                        "is_fork_session": is_fork_session,
                        "has_session_header": has_session_header,
                        "session_header_ts": session_header_ts,
                        "fork_parent_id": fork_parent_id,
                    }
                )

    # Enrich non-native Pi calls with optional sidecar timings (confluo-timing.jsonl / pi-tps exports)
    if calls and sidecar_timings:
        by_entry = sidecar_timings.get("by_entry") or {}
        sess_recs = list((sidecar_timings.get("by_sess") or {}).get(session_id, []))
        glob_recs = sidecar_timings.get("global") or []
        used_ids: set[int] = set()
        for ci, ev in enumerate(calls):
            if ev.has_native_timing:
                continue
            eid = call_entry_ids[ci]
            matched = by_entry.get((session_id, eid)) if eid else None
            if matched is not None and id(matched) not in used_ids:
                if _apply_pi_native_timing(ev, matched["ttft_s"], matched["stream_s"], matched["total_s"]):
                    used_ids.add(id(matched))
                    continue
            for pool in (sess_recs, glob_recs):
                best = None
                best_dt = 12.1
                for rec in pool:
                    if id(rec) in used_ids:
                        continue
                    if rec["out"] > 0 and ev.output_tokens > 0 and rec["out"] != ev.output_tokens:
                        continue
                    dt = abs(rec["ts"] - ev.ts) if (rec["ts"] > 0 and ev.ts > 0) else 0.0
                    if dt < best_dt:
                        best_dt = dt
                        best = rec
                if best is not None:
                    if _apply_pi_native_timing(ev, best["ttft_s"], best["stream_s"], best["total_s"]):
                        used_ids.add(id(best))
                        break

    t3_key = session_id.lower()
    if t3_key not in t3_map:
        um = _UUID_RE.search(session_id)
        if um and um.group(0).lower() in t3_map:
            t3_key = um.group(0).lower()
    client = "t3" if t3_key in t3_map else "native"
    for c in calls:
        c.session_id = session_id
        c.client = client

    title = clean_title(
        t3_map.get(t3_key)
        or session_name
        or first_user_prompt
        or (Path(cwd).name if cwd else ""),
        fallback=f"{'OMP' if is_omp else 'Pi'} 会话 {session_id[:8]}",
    )
    session = SessionMeta(
        platform="Pi",
        session_id=session_id,
        title=title,
        client=client,
        source_path=str(file_path),
        cwd=cwd,
        originator="Oh My Pi" if is_omp else "Pi",
        updated_ts=calls[-1].ts if calls else st.st_mtime,
        extra_tag="OMP" if is_omp else "",
    )
    return ParsedFileResult(
        platform="Pi",
        file_path=str(file_path),
        mtime_ns=st.st_mtime_ns,
        size_bytes=st.st_size,
        session=session,
        calls=calls,
        error_count=error_count,
        checkpoint_count=checkpoint_count,
    )
