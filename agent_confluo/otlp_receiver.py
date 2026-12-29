"""Pure-local loopback OTLP/HTTP JSON receiver for Claude Code and Grok Build telemetry.

Accepts Grok timing metrics and logs (GROK_EXTERNAL_OTEL=1) and local `POST /v1/logs` OTLP JSON payloads from Claude Code when the user
opts in via official environment variables:
  export CLAUDE_CODE_ENABLE_TELEMETRY=1
  export OTEL_LOGS_EXPORTER=otlp
  export OTEL_EXPORTER_OTLP_PROTOCOL=http/json
  export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:7890

Stores ONLY numeric timing metadata (`ts`, `session_id`, `request_id`, `model`,
`duration_ms`, optional `ttft_ms`, `output_tokens`) into `<cache_dir>/claude_otel_timings.jsonl`
(mode 0600, auto-rotated). NEVER stores prompts, responses, credentials, or PII, and NEVER
proxies traffic.
"""

from __future__ import annotations

from collections import OrderedDict
import gzip
import io
import json
import math
import os
import threading
import time
from pathlib import Path
from typing import Any

from .parsers.common import is_safe_regular_file, parse_ts, safe_int

MAX_OTLP_RAW_BYTES = 512 * 1024  # 512 KB compressed/raw HTTP body
MAX_OTLP_JSON_BYTES = 2 * 1024 * 1024  # 2 MB decompressed JSON limit
_MAX_STORE_BYTES = 4 * 1024 * 1024  # Rotate when > 4 MB
_KEEP_LINES_ON_ROTATE = 8000
_WRITE_LOCK = threading.Lock()
_OTEL_CACHE_LOCK = threading.Lock()
_OTEL_CACHE: OrderedDict[tuple[str, int, int, int, int], dict[str, Any]] = OrderedDict()
_OTEL_CACHE_MAX = 16


def decode_otlp_body(raw_body: bytes, content_encoding: str = "") -> dict[str, Any]:
    """Safely decode an OTLP HTTP/JSON body (supports optional gzip with bomb guard)."""
    enc = content_encoding.strip().lower()
    if enc == "gzip":
        buf = bytearray()
        with gzip.GzipFile(fileobj=io.BytesIO(raw_body)) as gz:
            while True:
                chunk = gz.read(65_536)
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_OTLP_JSON_BYTES:
                    raise ValueError("decompressed_payload_too_large")
        data_bytes = bytes(buf)
    else:
        if len(raw_body) > MAX_OTLP_JSON_BYTES:
            raise ValueError("payload_too_large")
        data_bytes = raw_body
    obj = json.loads(data_bytes.decode("utf-8"))
    if not isinstance(obj, dict):
        raise ValueError("otlp_body_must_be_object")
    return obj


def _extract_any_value(val_obj: Any) -> Any:
    if not isinstance(val_obj, dict):
        return None
    if "stringValue" in val_obj:
        return str(val_obj["stringValue"])
    if "intValue" in val_obj:
        return safe_int(val_obj["intValue"], non_negative=False)
    if "doubleValue" in val_obj:
        try:
            f = float(val_obj["doubleValue"])
            return f if math.isfinite(f) else None
        except (TypeError, ValueError, OverflowError):
            return None
    if "boolValue" in val_obj:
        return bool(val_obj["boolValue"])
    return None


def _attrs_to_dict(attrs: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if not isinstance(attrs, list):
        return out
    for item in attrs:
        if not isinstance(item, dict):
            continue
        k = item.get("key")
        if isinstance(k, str) and k:
            out[k] = _extract_any_value(item.get("value"))
    return out


def _positive_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return f if (math.isfinite(f) and f > 0.0) else None


def extract_claude_otlp_timing_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract sanitized numeric `claude_code.api_request` timing records from OTLP Logs JSON."""
    res_logs = payload.get("resourceLogs")
    if not isinstance(res_logs, list):
        return []

    records: list[dict[str, Any]] = []
    now_ts = time.time()
    for rl in res_logs:
        if not isinstance(rl, dict):
            continue
        res_obj = rl.get("resource") if isinstance(rl.get("resource"), dict) else {}
        res_attrs = _attrs_to_dict(res_obj.get("attributes"))
        scope_logs = rl.get("scopeLogs")
        if not isinstance(scope_logs, list):
            continue
        for sl in scope_logs:
            if not isinstance(sl, dict):
                continue
            log_recs = sl.get("logRecords")
            if not isinstance(log_recs, list):
                continue
            for lr in log_recs:
                if not isinstance(lr, dict):
                    continue
                attrs = _attrs_to_dict(lr.get("attributes"))
                body_val = _extract_any_value(lr.get("body"))
                ev_name = str(attrs.get("event.name") or body_val or "").strip()
                dur_ms = _positive_float(attrs.get("duration_ms"))
                if dur_ms is None:
                    continue
                is_api_req = (
                    "api_request" in ev_name.lower()
                    or ("model" in attrs and ("output_tokens" in attrs or "input_tokens" in attrs))
                )
                if not is_api_req:
                    continue
                if not (50.0 <= dur_ms <= 600_000.0):
                    continue

                ttft_ms = _positive_float(
                    attrs.get("ttft_ms")
                    or attrs.get("time_to_first_token_ms")
                    or attrs.get("gen_ai.client.time_to_first_token_ms")
                )
                ts_raw = lr.get("timeUnixNano") or lr.get("observedTimeUnixNano")
                ts_sec = 0.0
                if ts_raw is not None:
                    ns_i = safe_int(ts_raw)
                    if ns_i > 1_000_000_000_000_000:
                        ts_sec = ns_i / 1_000_000_000.0
                    else:
                        ts_sec = parse_ts(ts_raw)
                if ts_sec <= 0.0:
                    ts_sec = now_ts

                sid = str(attrs.get("session.id") or res_attrs.get("session.id") or "").strip()[:128]
                req_id = str(
                    attrs.get("request_id")
                    or attrs.get("client_request_id")
                    or attrs.get("anthropic.request_id")
                    or ""
                ).strip()[:128]
                model = str(attrs.get("model") or attrs.get("gen_ai.response.model") or "").strip()[:128]
                out_tok = max(0, safe_int(attrs.get("output_tokens")))

                rec: dict[str, Any] = {
                    "ts": round(ts_sec, 3),
                    "session_id": sid,
                    "request_id": req_id,
                    "model": model,
                    "duration_ms": round(dur_ms, 2),
                    "output_tokens": out_tok,
                }
                if ttft_ms is not None and 10.0 <= ttft_ms < dur_ms:
                    rec["ttft_ms"] = round(ttft_ms, 2)
                records.append(rec)
    return records


def append_otlp_records(out_path: Path, records: list[dict[str, Any]]) -> int:
    """Append sanitized timing records atomically (mode 0600) with bounded file rotation."""
    if not records:
        return 0
    if out_path.is_symlink():
        raise RuntimeError(f"Refusing symlinked OTLP timing store: {out_path}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in records]
    payload_bytes = "".join(lines).encode("utf-8")

    with _WRITE_LOCK:
        fd = os.open(str(out_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, payload_bytes)
        finally:
            os.close(fd)
        try:
            os.chmod(out_path, 0o600)
        except OSError:
            pass
        try:
            if out_path.stat().st_size > _MAX_STORE_BYTES:
                tail = out_path.read_text(encoding="utf-8", errors="ignore").splitlines()[-_KEEP_LINES_ON_ROTATE:]
                tmp = out_path.with_name(f".{out_path.name}.{os.getpid()}.tmp")
                tfd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                try:
                    os.write(tfd, ("\n".join(tail) + "\n").encode("utf-8"))
                finally:
                    os.close(tfd)
                os.replace(tmp, out_path)
        except OSError:
            pass
    return len(records)


append_claude_otlp_records = append_otlp_records


def load_claude_otel_timings(path: Path, *, bypass_cache: bool = False) -> dict[str, Any]:
    """Load local Claude Code OTLP timing records indexed by `request_id` and `session_id` (stat-cached)."""
    if not is_safe_regular_file(path, root=path.parent):
        return {"by_req": {}, "by_sess": {}}
    try:
        st = path.stat()
        cache_key = (str(path.resolve()), st.st_mtime_ns, st.st_size, int(st.st_ino), int(st.st_ctime_ns))
    except OSError:
        return {"by_req": {}, "by_sess": {}}
    if not bypass_cache:
        with _OTEL_CACHE_LOCK:
            cached = _OTEL_CACHE.get(cache_key)
            if cached is not None:
                _OTEL_CACHE.move_to_end(cache_key)
                return {
                    "by_req": dict(cached["by_req"]),
                    "by_sess": {k: list(v) for k, v in cached["by_sess"].items()},
                }

    by_req: dict[str, dict[str, Any]] = {}
    by_sess: dict[str, list[dict[str, Any]]] = {}
    try:
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(obj, dict):
                    continue
                dur_ms = _positive_float(obj.get("duration_ms"))
                if dur_ms is None:
                    continue
                ttft_ms = _positive_float(obj.get("ttft_ms"))
                rec = {
                    "ts": parse_ts(obj.get("ts")),
                    "session_id": str(obj.get("session_id") or "").strip(),
                    "request_id": str(obj.get("request_id") or "").strip(),
                    "model": str(obj.get("model") or "").strip(),
                    "dur_sec": dur_ms / 1000.0,
                    "ttft_sec": (ttft_ms / 1000.0) if ttft_ms is not None else None,
                    "out": max(0, safe_int(obj.get("output_tokens"))),
                }
                if rec["request_id"]:
                    by_req[rec["request_id"]] = rec
                if rec["session_id"]:
                    by_sess.setdefault(rec["session_id"], []).append(rec)
    except OSError:
        return {"by_req": {}, "by_sess": {}}
    result = {"by_req": by_req, "by_sess": by_sess}
    with _OTEL_CACHE_LOCK:
        _OTEL_CACHE[cache_key] = {
            "by_req": dict(by_req),
            "by_sess": {k: list(v) for k, v in by_sess.items()},
        }
        _OTEL_CACHE.move_to_end(cache_key)
        while len(_OTEL_CACHE) > _OTEL_CACHE_MAX:
            _OTEL_CACHE.popitem(last=False)
    return result


def grok_join_key(value: str) -> int:
    """Local numeric correlation key. Never persist raw session or prompt IDs."""
    import hashlib
    return int.from_bytes(hashlib.blake2b(value.encode(), digest_size=8).digest(), "big")


def extract_grok_otlp_timing_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    records = []

    def objects(items):
        return (x for x in items if isinstance(x, dict)) if isinstance(items, list) else ()

    def emit(name, point, value, unit, attrs):
        if name not in ("grok_code.turn.ttft", "grok_code.turn.ttfm"):
            return
        value = _positive_float(value)
        ts = _positive_float(point.get("timeUnixNano") or point.get("observedTimeUnixNano"))
        if not value or not ts:
            return
        ms = value * {"s": 1000, "us": .001, "ns": .000001}.get(str(unit), 1)
        if not 0 < ms <= 120000:
            return
        record = {"ts": ts / 1e9, name.split(".")[-1] + "_ms": ms}
        for key, names in (("session", ("session.id", "session_id", "sessionId", "grok_code.session.id")),
                           ("prompt", ("prompt_id", "prompt.id", "turn.id"))):
            for attr in names:
                if isinstance(attrs.get(attr), str) and attrs[attr]:
                    record[key] = grok_join_key(attrs[attr])
                    break
        records.append(record)

    for section in ("Metrics", "Logs"):
        for res in objects(payload.get("resource" + section)):
            resource = res.get("resource")
            base = _attrs_to_dict(resource.get("attributes")) if isinstance(resource, dict) else {}
            for block in objects(res.get("scope" + section)):
                scope = block.get("scope")
                if not isinstance(scope, dict) or scope.get("name") != "ai.xai.grok_code":
                    continue
                for metric in objects(block.get("metrics")):
                    for kind in ("gauge", "sum", "histogram", "exponentialHistogram"):
                        data = metric.get(kind)
                        if not isinstance(data, dict):
                            continue
                        for point in objects(data.get("dataPoints")):
                            if kind in ("histogram", "exponentialHistogram"):
                                if safe_int(point.get("count")) != 1:
                                    continue
                                value = point.get("sum")
                            else:
                                value = point.get("asDouble", point.get("asInt"))
                            emit(metric.get("name"), point, value, metric.get("unit"),
                                 base | _attrs_to_dict(point.get("attributes")))
                for point in objects(block.get("logRecords")):
                    attrs = base | _attrs_to_dict(point.get("attributes"))
                    body = _extract_any_value(point.get("body"))
                    name = point.get("eventName") or attrs.get("event.name") or body
                    emit(name, point, attrs.get("value", attrs.get("duration_ms", body)), attrs.get("unit"), attrs)
                    for key in ("ttft", "ttfm"):
                        emit("grok_code.turn." + key, point, attrs.get(key + "_ms"), "ms", attrs)
    return records
