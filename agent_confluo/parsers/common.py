"""Shared read-only parsing utilities (timestamps, titles, countdown formatting)."""

from __future__ import annotations

from contextlib import contextmanager
from functools import lru_cache
import hashlib
import io
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO, Iterator


_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_MAX_VALID_TS = 4_102_444_800.0  # 2100-01-01T00:00:00Z

_ERR_URL_RE = re.compile(r"(?:https?|wss?)://[^\s\"'<>]+?(?=[,:;)\]]*(?:\s|[\"'<>]|$))", re.I)
_ERR_IPV4_RE = re.compile(
    r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?(?:->\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?)?\b"
)
_ERR_IPV6_BRACKET_RE = re.compile(
    r"\[[0-9a-fA-F:]+\](?::\d+)?(?:->\[[0-9a-fA-F:]+\](?::\d+)?)?"
)
_ERR_IPV6_BARE_RE = re.compile(r"(?<![0-9a-fA-F:])::[0-9a-fA-F:]*[0-9a-fA-F](?::\d+)?\b")
_ERR_UNIX_PATH_RE = re.compile(r"/(?:Users|home)/[^\s\"'<>]+?(?=[,:;)\]]*(?:\s|[\"'<>]|$))")
_ERR_WIN_PATH_RE = re.compile(r"[A-Za-z]:\\[^\s\"'<>]+?(?=[,:;)\]]*(?:\s|[\"'<>]|$))")
_ERR_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_ERR_BEARER_RE = re.compile(r"\b(?:Authorization:\s*)?Bearer\s+[A-Za-z0-9._~+/=-]+", re.I)
_ERR_SK_TOKEN_RE = re.compile(r"\bsk-[A-Za-z0-9_\-]{8,}")
_ERR_AIZA_TOKEN_RE = re.compile(r"\bAIza[0-9A-Za-z_\-]{12,}")
_ERR_SECRET_KV_RE = re.compile(
    r"\b(?:api[_-]?key|access[_-]?token|auth[_-]?token|x-api-key)\s*[=:]\s*[\"']?[A-Za-z0-9._~+/=-]{12,}[\"']?",
    re.I,
)
_ERR_PREFIX_RE = re.compile(
    r"^(?:"
    r"API error\s*\(attempt\s+\d+\)\s*:\s*"
    r"|failed to get load code assist response\s*:\s*"
    r"|request failed\s*:\s*"
    r"|(?:Post|Get|Put|Delete|Patch|Head)\s+\"\"\s*:\s*"
    r")",
    re.I,
)
_ERR_EMPTY_HTTP_METHOD_RE = re.compile(r"\b(?:Post|Get|Put|Delete|Patch|Head)\s+\"\"\s*:\s*", re.I)
_ERR_SPACE_COLON_RE = re.compile(r"\s+:")
_ERR_MULTI_COLON_RE = re.compile(r":(?:\s*:)+")
_ERR_CODE_RES: dict[str, re.Pattern[str]] = {
    code: re.compile(rf"\b{code}\b")
    for code in ("503", "529", "429", "504", "408", "401", "403", "400", "500", "502")
}


def classify_and_sanitize_error(
    raw_msg: str,
    *,
    is_error: bool = False,
    is_retry: bool = False,
    platform: str = "",
) -> tuple[str, str]:
    """Classify an API/transport error into a canonical kind and privacy-sanitized summary (<=96 chars)."""
    _ = platform
    raw_s = str(raw_msg or "").strip()
    if not raw_s and not is_error and not is_retry:
        return "", ""
    if not raw_s:
        return ("retry_recovered", "") if (is_retry and not is_error) else ("other_error", "")

    # 1. Privacy sanitization BEFORE building summary or matching numeric status codes
    redacted = _ERR_URL_RE.sub("", raw_s)
    redacted = _ERR_IPV4_RE.sub("", redacted)
    redacted = _ERR_IPV6_BRACKET_RE.sub("", redacted)
    redacted = _ERR_IPV6_BARE_RE.sub("", redacted)
    redacted = _ERR_UNIX_PATH_RE.sub("", redacted)
    redacted = _ERR_WIN_PATH_RE.sub("", redacted)
    redacted = _ERR_EMAIL_RE.sub("", redacted)
    redacted = _ERR_BEARER_RE.sub("", redacted)
    redacted = _ERR_SK_TOKEN_RE.sub("", redacted)
    redacted = _ERR_AIZA_TOKEN_RE.sub("", redacted)
    redacted = _ERR_SECRET_KV_RE.sub("", redacted)

    # 2. Build concise human-readable summary
    summary = _WS_RE.sub(" ", redacted).strip()
    while True:
        nxt = _ERR_PREFIX_RE.sub("", summary).strip()
        if nxt == summary:
            break
        summary = nxt
    summary = _ERR_EMPTY_HTTP_METHOD_RE.sub("", summary)
    summary = _ERR_SPACE_COLON_RE.sub(":", summary)
    summary = _ERR_MULTI_COLON_RE.sub(":", summary)
    summary = _WS_RE.sub(" ", summary).strip(" :;-")
    if len(summary) > 96:
        summary = summary[:95].rstrip() + "…"

    # 3. Canonical error_kind classification (using full redacted text + stripped summary)
    low = _WS_RE.sub(" ", redacted).strip().lower()
    sum_low = summary.lower()

    def _has_code(code: str) -> bool:
        return bool(_ERR_CODE_RES[code].search(low))

    has_503 = _has_code("503")
    has_unavail = "unavailable" in low
    if (has_503 or has_unavail or _has_code("529") or "overloaded" in low) and (
        "capacity" in low or "overloaded" in low or "overload" in low
    ):
        kind = "capacity_503"
    elif has_503 or "service unavailable" in low or has_unavail:
        kind = "unavailable_503"
    elif (
        _has_code("429")
        or "rate_limit" in low
        or "rate limit" in low
        or "too many requests" in low
        or "resource_exhausted" in low
        or "quota" in low
    ):
        kind = "rate_limit_429"
    elif (
        "unexpected eof" in low
        or "stream reading error" in low
        or ("stream" in low and "eof" in low)
        or low.endswith(": eof")
        or sum_low == "eof"
    ):
        kind = "stream_eof"
    elif (
        "read tcp" in low
        or "write tcp" in low
        or "dial tcp" in low
        or "connection reset" in low
        or "broken pipe" in low
        or "econnrefused" in low
        or "econnreset" in low
        or "network" in low
        or "proxy" in low
        or "tls" in low
        or "socket" in low
    ):
        kind = "net_disconnect"
    elif (
        "timeout" in low
        or "timed out" in low
        or "deadline exceeded" in low
        or _has_code("504")
        or _has_code("408")
    ):
        kind = "timeout"
    elif (
        "not_found" in low
        or "http 404" in low
        or "code 404" in low
        or "requested entity was not found" in low
    ):
        kind = "not_found_404"
    elif (
        _has_code("401")
        or _has_code("403")
        or "unauthorized" in low
        or "permission_denied" in low
        or "authentication" in low
        or "invalid_api_key" in low
        or "unauthenticated" in low
    ):
        kind = "auth_error"
    elif (
        _has_code("400")
        or "invalid_request" in low
        or "context_length" in low
        or "max_tokens" in low
        or "bad request" in low
        or "invalid_argument" in low
    ):
        kind = "bad_request_400"
    elif (
        _has_code("500")
        or _has_code("502")
        or "internal error" in low
        or "bad gateway" in low
        or "internal_error" in low
    ):
        kind = "server_5xx"
    elif (
        "interrupted" in low
        or "aborted" in low
        or "cancelled" in low
        or "canceled" in low
        or "replaced" in low
        or "turn_aborted" in low
    ):
        kind = "aborted"
    else:
        kind = "other_error"

    return kind, summary


def safe_int(val: object, default: int = 0, *, non_negative: bool = True) -> int:
    """Parse integer safely, preserving exact 64-bit ints and rejecting bool/NaN/Inf."""
    if val is None or isinstance(val, bool):
        return default
    res: int | None = None
    if isinstance(val, int):
        res = val
    elif isinstance(val, float):
        res = int(val) if math.isfinite(val) else None
    elif isinstance(val, str):
        s = val.strip()
        if s:
            try:
                res = int(s)
            except ValueError:
                try:
                    f = float(s)
                    res = int(f) if math.isfinite(f) else None
                except ValueError:
                    res = None
    if res is None:
        return default
    if non_negative and res < 0:
        return default
    return res


@lru_cache(maxsize=1)
def _find_zstd_cli() -> tuple[str, tuple[str, ...]] | None:
    """Locate an official zstd decompression CLI if installed (zero required dependencies)."""
    candidates: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("zstd", ("-dc", "--")),
        ("unzstd", ("-c", "--")),
        ("zstdcat", ("--",)),
    )
    for name, args in candidates:
        found = shutil.which(name)
        if found:
            return found, args
    if os.name != "nt":
        for static_bin in ("/opt/homebrew/bin/zstd", "/usr/local/bin/zstd", "/usr/bin/zstd"):
            if os.path.isfile(static_bin) and os.access(static_bin, os.X_OK):
                return static_bin, ("-dc", "--")
    return None


@lru_cache(maxsize=1)
def zstd_decoder_name() -> str | None:
    """Return the active Zstandard decoder backend name, or None if unavailable."""
    try:
        from compression import zstd as _stdlib_zstd  # type: ignore[import-not-found]

        if hasattr(_stdlib_zstd, "open"):
            return "compression.zstd"
    except Exception:
        pass
    try:
        import zstandard as _zstandard  # type: ignore[import-not-found]

        if hasattr(_zstandard, "ZstdDecompressor"):
            return "zstandard"
    except Exception:
        pass
    try:
        import pyzstd as _pyzstd  # type: ignore[import-not-found]

        if hasattr(_pyzstd, "open"):
            return "pyzstd"
    except Exception:
        pass
    if _find_zstd_cli() is not None:
        return "zstd-cli"
    return None


def has_zstd_decoder() -> bool:
    """Return True if local Python stdlib (3.14+), optional zstd pkg, or zstd CLI can stream .zst."""
    return zstd_decoder_name() is not None


def _complete_zstd_prefix(path: Path) -> int:
    """Find committed frames by skipping Zstd block payloads, including optional checksums."""
    with path.open("rb") as f:
        size = os.fstat(f.fileno()).st_size
        end = 0
        while end + 5 <= size:
            magic = int.from_bytes(f.read(4), "little")
            if 0x184D2A50 <= magic <= 0x184D2A5F:
                if end + 8 > size:
                    break
                f.seek(int.from_bytes(f.read(4), "little"), 1)
            elif magic == 0xFD2FB528:
                desc = f.read(1)[0]
                single = bool(desc & 32)
                f.seek((not single) + (0, 1, 2, 4)[desc & 3] + (int(single), 2, 4, 8)[desc >> 6], 1)
                while True:
                    header = f.read(3)
                    if len(header) != 3:
                        return end
                    block = int.from_bytes(header, "little")
                    kind = (block >> 1) & 3
                    if kind == 3:
                        raise OSError("Invalid Zstd block")
                    f.seek(1 if kind == 1 else block >> 3, 1)
                    if block & 1:
                        break
                if desc & 4:
                    f.seek(4, 1)
            else:
                raise OSError("Invalid Zstd magic")
            if f.tell() > size:
                break
            end = f.tell()
        return end


@contextmanager
def open_jsonl_stream(path: Path) -> Iterator[BinaryIO]:
    """Open a plain `.jsonl` or Zstandard-compressed `.jsonl.zst` file as a streaming binary reader."""
    if not path.name.endswith((".zst", ".zstd")):
        with path.open("rb") as f:
            yield f
        return

    if path.suffix == ".zstd":
        end = _complete_zstd_prefix(path)
        if end == 0:
            with io.BytesIO() as empty:
                yield empty
            return
        if end < path.stat().st_size:
            # Only the crash-recovery path needs a private, bounded-memory copy.
            with tempfile.TemporaryDirectory() as tmp:
                prefix = Path(tmp) / "committed.zst"
                with path.open("rb") as src, prefix.open("wb") as dst:
                    while end:
                        block = src.read(min(end, 65536))
                        if not block:
                            raise OSError("Zstd log truncated while reading")
                        dst.write(block)
                        end -= len(block)
                with open_jsonl_stream(prefix) as stream:
                    yield stream
            return

    # Tier 1: Python 3.14+ stdlib compression.zstd
    try:
        from compression import zstd as _stdlib_zstd  # type: ignore[import-not-found]
    except Exception:
        _stdlib_zstd = None
    if _stdlib_zstd is not None and hasattr(_stdlib_zstd, "open"):
        try:
            with _stdlib_zstd.open(path, "rb") as f:
                yield f
        except OSError:
            raise
        except Exception as exc:
            raise OSError(f"compression.zstd failed reading {path.name}: {exc}") from exc
        return

    # Tier 2: Optional python-zstandard
    try:
        import zstandard as _zstandard  # type: ignore[import-not-found]
    except Exception:
        _zstandard = None
    if _zstandard is not None and hasattr(_zstandard, "ZstdDecompressor"):
        dctx = _zstandard.ZstdDecompressor()
        try:
            with path.open("rb") as raw_f:
                with dctx.stream_reader(raw_f, closefd=False, read_across_frames=True) as reader:
                    yield reader
        except OSError:
            raise
        except Exception as exc:
            raise OSError(f"zstandard failed reading {path.name}: {exc}") from exc
        return

    # Tier 3: Optional pyzstd
    try:
        import pyzstd as _pyzstd  # type: ignore[import-not-found]
    except Exception:
        _pyzstd = None
    if _pyzstd is not None and hasattr(_pyzstd, "open"):
        try:
            with _pyzstd.open(path, "rb") as f:
                yield f
        except OSError:
            raise
        except Exception as exc:
            raise OSError(f"pyzstd failed reading {path.name}: {exc}") from exc
        return

    # Tier 4: System zstd / unzstd / zstdcat CLI (O(1) RAM pipe)
    cli = _find_zstd_cli()
    if cli is None:
        raise OSError(f"No Zstandard decoder available to read {path.name}")
    bin_path, flags = cli
    proc = subprocess.Popen(
        [bin_path, *flags, str(path)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    assert proc.stdout is not None
    completed_cleanly = False
    try:
        yield proc.stdout
        completed_cleanly = True
    finally:
        try:
            proc.stdout.close()
        except OSError:
            pass
        if completed_cleanly:
            try:
                rc = proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                rc = -1
        else:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            rc = 0
    if completed_cleanly and rc != 0:
        raise OSError(f"zstd exited with status {rc} while reading {path.name}")


def jsonl_boundary_fingerprint(path: Path, offset: int, *, window: int = 4096) -> tuple[bytes, bytes] | None:
    """Return fast (head_sha256, tail_at_offset_sha256) fingerprint for safe incremental JSONL tail resume."""
    if offset <= 0:
        return None
    try:
        with path.open("rb") as f:
            head = f.read(min(window, offset))
            if not head:
                return None
            if offset <= window:
                h = hashlib.sha256(head).digest()
                return (h, h)
            tail_start = max(0, offset - window)
            f.seek(tail_start)
            tail = f.read(offset - tail_start)
            if len(tail) != offset - tail_start:
                return None
            return (hashlib.sha256(head).digest(), hashlib.sha256(tail).digest())
    except OSError:
        return None


def iter_jsonl_bounded(
    path: Path,
    *,
    max_line_bytes: int = 262_144,
    head_keep: int = 2048,
    tail_keep: int = 2048,
    chunk_size: int = 65_536,
    start_offset: int = 0,
    offset_out: list[int] | None = None,
    complete_only: bool = False,
) -> Iterator[tuple[bytes, bytes, bool]]:
    """Stream JSONL (or `.jsonl.zst`) lines in O(1) memory even if a single line is 100+ MB.

    Yields `(line_or_head, tail_bytes, is_oversized)`:
      - Normal line (`<= max_line_bytes`): `(full_line, b"", False)`
      - Oversized line (`> max_line_bytes`): `(first_head_keep_bytes, last_tail_keep_bytes, True)`
        without ever buffering the middle megabytes in RAM!
    When `start_offset > 0` (uncompressed regular files only), seeks directly to `start_offset`.
    When `offset_out` is provided, appends `[last_complete_nl_offset, has_trailing_partial]` on EOF.
    """
    buf = bytearray()
    oversized = False
    head_buf = b""
    tail_buf = bytearray()
    is_zst = path.name.endswith((".zst", ".zstd"))
    eff_start = start_offset if (start_offset > 0 and not is_zst) else 0
    file_pos = eff_start
    last_complete_pos = eff_start

    stream_cm = path.open("rb") if (eff_start > 0 or (offset_out is not None and not is_zst)) else open_jsonl_stream(path)
    with stream_cm as f:
        if eff_start > 0:
            f.seek(eff_start)
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            chunk_base = file_pos
            file_pos += len(chunk)
            start = 0
            while True:
                nl = chunk.find(b"\n", start)
                if nl < 0:
                    seg = chunk[start:]
                    if not oversized:
                        if len(buf) + len(seg) <= max_line_bytes:
                            buf.extend(seg)
                        else:
                            oversized = True
                            if len(buf) < head_keep:
                                need = head_keep - len(buf)
                                head_buf = bytes(buf) + seg[:need]
                            else:
                                head_buf = bytes(buf[:head_keep])
                            tail_buf.clear()
                            if len(seg) >= tail_keep:
                                tail_buf.extend(seg[-tail_keep:])
                            else:
                                prev_need = tail_keep - len(seg)
                                tail_buf.extend(buf[-prev_need:] if prev_need > 0 else b"")
                                tail_buf.extend(seg)
                            buf.clear()
                    else:
                        if len(seg) >= tail_keep:
                            tail_buf[:] = seg[-tail_keep:]
                        else:
                            tail_buf.extend(seg)
                            if len(tail_buf) > tail_keep:
                                del tail_buf[:-tail_keep]
                    break

                last_complete_pos = chunk_base + nl + 1
                seg = chunk[start:nl]
                if not oversized:
                    if len(buf) + len(seg) <= max_line_bytes:
                        if buf:
                            buf.extend(seg)
                            yield bytes(buf), b"", False
                            buf.clear()
                        else:
                            yield seg, b"", False
                    else:
                        if len(buf) < head_keep:
                            need = head_keep - len(buf)
                            hb = bytes(buf) + seg[:need]
                        else:
                            hb = bytes(buf[:head_keep])
                        if len(seg) >= tail_keep:
                            tb = seg[-tail_keep:]
                        else:
                            prev_need = tail_keep - len(seg)
                            tb = bytes(buf[-prev_need:] if prev_need > 0 else b"") + seg
                        buf.clear()
                        yield hb, tb, True
                else:
                    if len(seg) >= tail_keep:
                        tb = seg[-tail_keep:]
                    else:
                        tail_buf.extend(seg)
                        tb = bytes(tail_buf[-tail_keep:])
                    yield head_buf, tb, True
                    oversized = False
                    head_buf = b""
                    tail_buf.clear()
                start = nl + 1

    has_trailing = 1 if (oversized or buf) else 0
    if offset_out is not None:
        offset_out.clear()
        offset_out.append(last_complete_pos)
        offset_out.append(has_trailing)
    if complete_only:
        return
    if oversized:
        yield head_buf, bytes(tail_buf[-tail_keep:]), True
    elif buf:
        yield bytes(buf), b"", False


def extract_json_object_after_key(buf: bytes, key: bytes, *, from_end: bool = True) -> dict[str, object] | None:
    """Safely decode the balanced JSON object immediately following `"<key>":` in a bounded byte slice.

    Designed for O(1)-memory oversized JSONL line tails/heads (e.g. extracting `"usage": {...}`
    without parsing megabytes of embedded tool_use / base64 payloads).
    """
    if not buf or not key:
        return None
    needle = b'"' + key + b'"'
    pos = buf.rfind(needle) if from_end else buf.find(needle)
    while pos >= 0:
        colon = buf.find(b":", pos + len(needle))
        if colon >= 0:
            brace = buf.find(b"{", colon + 1)
            # Only accept whitespace between key, colon, and opening brace
            if brace >= 0 and not buf[pos + len(needle) : colon].strip() and not buf[colon + 1 : brace].strip():
                try:
                    text = buf[brace:].decode("utf-8", errors="ignore")
                    obj, _ = json.JSONDecoder().raw_decode(text)
                    if isinstance(obj, dict):
                        return obj
                except (json.JSONDecodeError, ValueError):
                    pass
        if from_end:
            pos = buf.rfind(needle, 0, pos)
        else:
            pos = buf.find(needle, pos + len(needle))
    return None


def extract_oversized_top_level_type(
    head: bytes,
    tail: bytes,
    allowed: frozenset[bytes] | None = None,
) -> bytes:
    """Extract the top-level JSON `"type"` string from truncated oversized-line head/tail buffers.

    Tracks JSON string escapes and brace/bracket nesting depth so nested `"type"` fields
    inside `message.content` blocks (e.g. `"type": "text"` / `"tool_use"`) never shadow
    the outer record `"type"` even when JSON keys are alphabetically sorted or `"type"`
    appears near the end of the line.
    """
    _WS = (32, 9, 10, 13)  # space, tab, LF, CR

    def _scan_head(buf: bytes) -> bytes:
        n = len(buf)
        i = 0
        while i < n and buf[i] in _WS:
            i += 1
        if i >= n or buf[i] != 123:  # '{'
            return b""
        depth = 0
        while i < n:
            b = buf[i]
            if b == 34:  # '"'
                j = i + 1
                while j < n:
                    c = buf[j]
                    if c == 92:  # '\\'
                        j += 2
                        continue
                    if c == 34:
                        break
                    j += 1
                if j >= n:
                    break
                if depth == 1 and buf[i + 1 : j] == b"type":
                    k = j + 1
                    while k < n and buf[k] in _WS:
                        k += 1
                    if k < n and buf[k] == 58:  # ':'
                        m = k + 1
                        while m < n and buf[m] in _WS:
                            m += 1
                        if m < n and buf[m] == 34:
                            q = m + 1
                            while q < n:
                                c = buf[q]
                                if c == 92:
                                    q += 2
                                    continue
                                if c == 34:
                                    break
                                q += 1
                            if q < n:
                                val = buf[m + 1 : q]
                                if allowed is None or val in allowed:
                                    return val
                i = j + 1
            elif b in (123, 91):  # '{', '['
                depth += 1
                i += 1
            elif b in (125, 93):  # '}', ']'
                depth -= 1
                i += 1
                if depth <= 0:
                    break
            else:
                i += 1
        return b""

    def _find_open_quote(buf: bytes, close_idx: int) -> int:
        j = close_idx - 1
        while j >= 0:
            if buf[j] == 34:
                bs = 0
                k = j - 1
                while k >= 0 and buf[k] == 92:
                    bs += 1
                    k -= 1
                if (bs & 1) == 0:
                    return j
            j -= 1
        return -1

    def _scan_tail(buf: bytes) -> bytes:
        i = len(buf) - 1
        while i >= 0 and buf[i] in _WS:
            i -= 1
        if i < 0 or buf[i] != 125:  # '}'
            return b""
        depth = 0
        while i >= 0:
            b = buf[i]
            if b in (125, 93):  # '}', ']'
                depth += 1
                i -= 1
            elif b in (123, 91):  # '{', '['
                depth -= 1
                i -= 1
                if depth <= 0:
                    break
            elif b == 34:  # '"'
                j = _find_open_quote(buf, i)
                if j < 0:
                    break
                if depth == 1:
                    val = buf[j + 1 : i]
                    k = j - 1
                    while k >= 0 and buf[k] in _WS:
                        k -= 1
                    if k >= 0 and buf[k] == 58:  # ':'
                        m = k - 1
                        while m >= 0 and buf[m] in _WS:
                            m -= 1
                        if m >= 0 and buf[m] == 34:
                            ko = _find_open_quote(buf, m)
                            if ko >= 0 and buf[ko + 1 : m] == b"type":
                                p = ko - 1
                                while p >= 0 and buf[p] in _WS:
                                    p -= 1
                                if p < 0 or buf[p] in (44, 123):  # ',' or '{'
                                    if allowed is None or val in allowed:
                                        return val
                i = j - 1
            else:
                i -= 1
        return b""

    res = _scan_head(head)
    if res:
        return res
    if tail:
        res = _scan_tail(tail)
        if res:
            return res
    return b""


def is_safe_regular_file(path: Path, root: Path | None = None) -> bool:
    """Return True only if `path` is a non-symlink regular file contained within `root`."""
    try:
        st = os.lstat(path)
        if not stat.S_ISREG(st.st_mode):
            return False
        if root is not None:
            resolved_root = root.resolve()
            resolved_path = path.resolve()
            if not resolved_path.is_relative_to(resolved_root):
                return False
        return True
    except OSError:
        return False


def scandir_safe_regular_files(
    base: Path,
    suffixes: tuple[str, ...],
    *,
    recursive: bool = True,
) -> list[tuple[Path, os.stat_result]]:
    """Walk `base` using `os.scandir` while strictly rejecting symlink roots, dirs, and files.

    Because `base` itself, every traversed subdirectory, and every matched leaf are checked
    with `follow_symlinks=False` / `lstat` + `S_ISREG`, no returned path can escape `base`
    via symlinks — eliminating thousands of per-file `Path.resolve()` syscalls.
    """
    out: list[tuple[Path, os.stat_result]] = []
    try:
        st_base = os.lstat(base)
        if not stat.S_ISDIR(st_base.st_mode):
            return out
    except OSError:
        return out

    stack: list[str] = [str(base)]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    try:
                        if entry.is_symlink():
                            continue
                        if recursive and entry.is_dir(follow_symlinks=False):
                            stack.append(entry.path)
                        elif entry.is_file(follow_symlinks=False):
                            name = entry.name
                            if any(name.endswith(sfx) for sfx in suffixes):
                                st = entry.stat(follow_symlinks=False)
                                if stat.S_ISREG(st.st_mode):
                                    out.append((Path(entry.path), st))
                    except OSError:
                        continue
        except OSError:
            continue
    return out


def sqlite_ro_uri(path: Path) -> str:
    """Build a safe RFC-3986 file:// URI with ?mode=ro (immune to #, ?, % in path)."""
    return f"{path.resolve().as_uri()}?mode=ro"


def sqlite_header_change_counter(path: Path) -> bytes:
    """Read SQLite's 4-byte file-change counter (header bytes 24..28) with zero locks or sidecars.

    Catches in-place SQLite writes even on coarse-mtime filesystems where file size and mtime
    remain unchanged. Returns `b""` if unavailable or shorter than 28 bytes.
    """
    try:
        with path.open("rb") as f:
            hdr = f.read(28)
        return hdr[24:28] if len(hdr) >= 28 else b""
    except OSError:
        return b""


def _configure_ro_sqlite_conn(
    con: sqlite3.Connection,
    *,
    busy_timeout_ms: int = 0,
    disable_mmap: bool = False,
) -> None:
    """Apply strict read-only pragmas and disable WAL checkpoint-on-close when supported."""
    if hasattr(con, "setconfig") and hasattr(sqlite3, "SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE"):
        try:
            con.setconfig(sqlite3.SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
        except Exception:
            pass
    con.execute("PRAGMA query_only=ON")
    if busy_timeout_ms > 0:
        con.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    if disable_mmap:
        con.execute("PRAGMA mmap_size=0")


@contextmanager
def open_third_party_sqlite_ro_with_state(
    db_path: Path,
    *,
    root: Path | None = None,
    max_bytes: int = 128 * 1024 * 1024,
) -> Iterator[tuple[sqlite3.Connection | None, bool]]:
    """Open a third-party SQLite DB read-only with ZERO sidecar creation, yielding `(con, is_degraded)`.

    Tiered strategy:
      1. Quiescent DB (no non-empty `-wal`/`-journal` and `mtime >= 2s` ago):
         `?mode=ro&immutable=1` + `PRAGMA query_only=ON` (0 copy, 0 locks, 0 sidecars).
      2. Active WAL DB with existing non-empty `-shm` and no `-journal`
         (always preferred on POSIX; on Windows preferred when `sz > max_bytes`):
         direct `?mode=ro` + `PRAGMA query_only=ON` + `PRAGMA busy_timeout=1500`
         + `PRAGMA mmap_size=0` + `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE` (0 copy, 0 new sidecars).
         Probes `sqlite_master` before yielding so stale/broken `-shm` (`SQLITE_READONLY_RECOVERY`)
         or lock errors fall back cleanly.
      3. Isolated temp copy (`sz <= max_bytes`): copies DB + optional `-wal` into a `0o700`
         temp directory and opens read-only.
      4. Oversized orphan-WAL degraded fallback (`sz > max_bytes`, no `-journal`):
         opens main DB via `?mode=ro&immutable=1` and sets `is_degraded=True` when a non-empty
         `-wal` exists (caller can apply additive attribution while skipping destructive revokes).
         NEVER uses `immutable=1` when an active `-journal` exists.
    """
    if not is_safe_regular_file(db_path, root=root):
        yield None, False
        return
    try:
        st = db_path.stat()
        sz = st.st_size
        if sz <= 0:
            yield None, False
            return
    except OSError:
        yield None, False
        return

    src_wal = db_path.with_name(f"{db_path.name}-wal")
    src_journal = db_path.with_name(f"{db_path.name}-journal")
    src_shm = db_path.with_name(f"{db_path.name}-shm")

    try:
        has_wal = src_wal.exists() and src_wal.stat().st_size > 0
    except OSError:
        has_wal = True
    try:
        has_journal = src_journal.exists() and src_journal.stat().st_size > 0
    except OSError:
        has_journal = True
    try:
        has_shm = src_shm.exists() and src_shm.stat().st_size > 0
    except OSError:
        has_shm = False

    has_active_sidecar = has_wal or has_journal

    # Tier 1: Quiescent already-checkpointed DB (zero copy, zero locks, zero -shm)
    if not has_active_sidecar and (time.time() - st.st_mtime) >= 2.0:
        con: sqlite3.Connection | None = None
        try:
            uri = f"{db_path.resolve().as_uri()}?mode=ro&immutable=1"
            con = sqlite3.connect(uri, uri=True, timeout=2.0)
            _configure_ro_sqlite_conn(con)
            con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
                con = None
        if con is not None:
            try:
                yield con, False
            finally:
                try:
                    con.close()
                except Exception:
                    pass
            return

    # Tier 2: Direct zero-copy ?mode=ro when existing non-empty -shm is present (and no -journal)
    prefer_direct_wal = has_shm and not has_journal and (os.name != "nt" or sz > max_bytes)
    if prefer_direct_wal:
        con = None
        try:
            uri = f"{db_path.resolve().as_uri()}?mode=ro"
            con = sqlite3.connect(uri, uri=True, timeout=2.0)
            _configure_ro_sqlite_conn(con, busy_timeout_ms=1500, disable_mmap=True)
            con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
                con = None
        if con is not None:
            try:
                yield con, False
            finally:
                try:
                    con.close()
                except Exception:
                    pass
            return

    # Tier 3: Isolated 0o700 temp copy for bounded DBs (skip when an active rollback -journal exists,
    # and mark `is_degraded=True` whenever a non-empty -wal could not be copied completely).
    if sz <= max_bytes and not has_journal:
        tmp_cm: tempfile.TemporaryDirectory[str] | None = None
        con = None
        tier3_degraded = False
        try:
            tmp_cm = tempfile.TemporaryDirectory(prefix="confluo-ro-")
            tmp_dir = tmp_cm.name
            try:
                os.chmod(tmp_dir, 0o700)
            except OSError:
                pass
            dst_db = Path(tmp_dir) / db_path.name
            shutil.copyfile(db_path, dst_db)
            wal_needed = has_wal
            wal_copied = False
            if is_safe_regular_file(src_wal, root=root):
                try:
                    w_sz = src_wal.stat().st_size
                    if w_sz == 0:
                        wal_copied = True
                    else:
                        wal_needed = True
                        if w_sz <= max_bytes:
                            shutil.copyfile(src_wal, dst_db.with_name(f"{dst_db.name}-wal"))
                            wal_copied = True
                except OSError:
                    wal_needed = True
                    wal_copied = False
            else:
                try:
                    if src_wal.exists():
                        wal_needed = True
                except OSError:
                    wal_needed = True
            try:
                post_journal = src_journal.exists() and src_journal.stat().st_size > 0
            except OSError:
                post_journal = True
            if (wal_needed and not wal_copied) or post_journal:
                tier3_degraded = True
            con = sqlite3.connect(str(dst_db), timeout=2.0)
            _configure_ro_sqlite_conn(con)
            con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
                con = None
            if tmp_cm is not None:
                try:
                    tmp_cm.cleanup()
                except Exception:
                    pass
                tmp_cm = None
        if con is not None:
            try:
                yield con, tier3_degraded
            finally:
                try:
                    con.close()
                except Exception:
                    pass
                if tmp_cm is not None:
                    try:
                        tmp_cm.cleanup()
                    except Exception:
                        pass
            return

    # Tier 4: Oversized orphan-WAL degraded fallback (never if an active rollback -journal exists!)
    if sz > max_bytes and not has_journal:
        con = None
        try:
            uri = f"{db_path.resolve().as_uri()}?mode=ro&immutable=1"
            con = sqlite3.connect(uri, uri=True, timeout=2.0)
            _configure_ro_sqlite_conn(con)
            con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        except Exception:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass
                con = None
        if con is not None:
            try:
                yield con, bool(has_wal)
            finally:
                try:
                    con.close()
                except Exception:
                    pass
            return

    yield None, False


@contextmanager
def open_third_party_sqlite_ro(
    db_path: Path,
    *,
    root: Path | None = None,
    max_bytes: int = 128 * 1024 * 1024,
) -> Iterator[sqlite3.Connection | None]:
    """Read a third-party SQLite DB with ZERO side effects in the source directory."""
    with open_third_party_sqlite_ro_with_state(db_path, root=root, max_bytes=max_bytes) as (con, _degraded):
        yield con


def parse_ts(val: object) -> float:
    """Parse ISO-8601 string or numeric epoch (sec or ms) into finite UTC epoch seconds."""
    if val is None or isinstance(val, bool):
        return 0.0
    if isinstance(val, (int, float)):
        num = float(val)
        if not math.isfinite(num) or num <= 0:
            return 0.0
        if num > 1e12:
            num = num / 1000.0
        return num if (0.0 < num <= _MAX_VALID_TS) else 0.0
    if not isinstance(val, str):
        return 0.0
    s = val.strip()
    if not s:
        return 0.0
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        ts = dt.timestamp()
        return ts if (math.isfinite(ts) and 0.0 < ts <= _MAX_VALID_TS) else 0.0
    except (ValueError, OverflowError):
        try:
            num = float(s)
            if not math.isfinite(num) or num <= 0:
                return 0.0
            if num > 1e12:
                num = num / 1000.0
            return num if (0.0 < num <= _MAX_VALID_TS) else 0.0
        except ValueError:
            return 0.0


def clean_title(text: str | None, fallback: str = "未命名会话", max_len: int = 48) -> str:
    """Sanitize a session title into a crisp single-line label."""
    if not text:
        return fallback
    cleaned = _TAG_RE.sub(" ", str(text))
    cleaned = cleaned.replace("<", " ").replace(">", " ")
    cleaned = _WS_RE.sub(" ", cleaned).strip()
    if not cleaned:
        return fallback
    if len(cleaned) > max_len:
        return cleaned[: max_len - 1].rstrip() + "…"
    return cleaned


def format_reset_countdown(reset_ts: float | None, rem_pct: int, now_ts: float | None = None) -> str:
    """Format an epoch reset timestamp into compact Chinese countdown strings."""
    now = time.time() if now_ts is None else now_ts
    if not reset_ts or reset_ts <= 86400:
        return "满额未消耗" if rem_pct >= 99 else "未知"
    diff = int(reset_ts - now)
    if diff <= 0:
        return "即将重置"
    days, rem = divmod(diff, 86400)
    hours, rem = divmod(rem, 3600)
    mins = rem // 60
    if days > 0:
        return f"{days}d {hours:02d}h"
    if hours > 0:
        return f"{hours}h {mins:02d}m"
    return f"{max(1, mins)}m"


def format_relative_age(ts: float, now_ts: float | None = None) -> str:
    """Format a past timestamp into compact Chinese relative age (e.g., 18m前, 3h前, 2天前)."""
    now = time.time() if now_ts is None else now_ts
    diff = max(0.0, now - ts)
    if diff < 90:
        return "刚刚"
    if diff < 3600:
        return f"{int(diff // 60)}m前"
    if diff < 86400:
        return f"{int(diff // 3600)}h前"
    return f"{int(diff // 86400)}天前"


def read_quota_cache_dict(cache_path: Path) -> dict[str, Any]:
    """Read `quota_cache.json` safely as a dict (rejecting symlinks and corrupt JSON)."""
    if not is_safe_regular_file(cache_path):
        return {}
    try:
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


_QUOTA_CACHE_FILE_LOCK = threading.Lock()


def update_quota_cache_dict(cache_path: Path, updates: dict[str, Any]) -> bool:
    """Atomically merge top-level keys into `quota_cache.json` with 0600 permissions (thread-safe)."""
    with _QUOTA_CACHE_FILE_LOCK:
        if cache_path.is_symlink():
            return False
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(cache_path.parent, 0o700)
        except OSError:
            pass
        merged = read_quota_cache_dict(cache_path)
        merged.update(updates)
        tmp_path = cache_path.with_name(
            f".{cache_path.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
        )
        fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tf:
                json.dump(merged, tf, ensure_ascii=False)
        except Exception:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        os.replace(tmp_path, cache_path)
        return True
