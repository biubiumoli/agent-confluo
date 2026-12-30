"""Opt-in Cursor Dashboard Connect JSON client. No credential discovery or redirects."""
from __future__ import annotations

import argparse
import base64
from collections import Counter
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import sys
import threading
import time
from typing import Any
from urllib.parse import urlencode
import uuid
import webbrowser

from .cursor_hooks import atomic_write, safe_id
from .models import QuotaColumn, QuotaWindow
from .parsers.common import format_reset_countdown, is_safe_regular_file, parse_ts


def default_cursor_auth_path() -> Path:
    override = os.getenv("AGENT_CONFLUO_CURSOR_CONFIG")
    if override:
        return Path(override).expanduser()
    if sys.platform == "win32":
        base = Path(os.getenv("APPDATA") or Path.home() / "AppData/Roaming")
    else:
        base = Path(os.getenv("XDG_CONFIG_HOME") or Path.home() / ".config").expanduser()
    return base / "agent-confluo/cursor.json"


def _secret(value):
    return value.strip() if isinstance(value, str) and re.fullmatch(r"[!-~]+", value.strip()) else ""


def _normalize(data):
    kind = data.get("authKind")
    key = _secret(data.get("apiKey")) if kind == "browser_api_key" else ""
    token = _secret(data.get("accessToken")) if kind == "browser_token" else ""
    if not (key or token):
        raise ValueError("invalid Cursor credential")
    email = data.get("email")
    if not isinstance(email, str) or len(email) > 254 or not re.fullmatch(r"[^\s@<>]+@[^\s@<>]+", email):
        email = ""
    if any(v and v in email for v in (key, token)):
        email = ""
    return dict(version=1, authKind=kind, apiKey=key, accessToken=token, email=email,
                createdAt=_number(data.get("createdAt", time.time())))


def load_cursor_auth(path=None) -> dict[str, Any]:
    p = Path(path or default_cursor_auth_path())
    try:
        if p.parent.is_symlink() or not is_safe_regular_file(p) or p.stat().st_size > 16384:
            return {}
        with os.fdopen(os.open(p, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)), "rb") as f:
            raw = f.read(16385)
        if len(raw) <= 16384:
            data = json.loads(raw)
            if isinstance(data, dict) and type(data.get("version")) is int and data["version"] == 1:
                return _normalize(data)
    except (OSError, ValueError, RecursionError):
        pass
    return {}


def save_cursor_auth(data, path=None):
    raw = json.dumps(_normalize(data), allow_nan=False).encode()
    if len(raw) > 16384:
        raise ValueError("oversized Cursor credential")
    atomic_write(Path(path or default_cursor_auth_path()), raw, mode=0o600)


def clear_cursor_auth(path=None):
    p = Path(path or default_cursor_auth_path())
    if p.parent.is_symlink() or p.is_symlink():
        raise ValueError("unsafe credential path")
    p.unlink(missing_ok=True)


def _credentials(path):
    token = os.getenv("CURSOR_AUTH_TOKEN", "").strip()
    key = os.getenv("CURSOR_API_KEY", "").strip()
    if token or key:
        return "env", key, token, ""
    data = load_cursor_auth(path)
    return ("browser", data["apiKey"], data["accessToken"], data["email"]) if data else ("none", "", "", "")


def configured(auth_path=None) -> bool:
    return _credentials(auth_path)[0] != "none"


def auth_status(auth_path=None) -> dict[str, Any]:
    source, _, _, email = _credentials(auth_path)
    return dict(configured=source != "none", source=source, email=email, canLogout=source == "browser")


def _poll(flow, verifier, use_get, timeout):
    params = dict(uuid=flow, verifier=verifier)
    conn = http.client.HTTPSConnection("api2.cursor.sh", timeout=timeout)
    try:
        headers = {"Accept": "application/json"}
        if use_get:
            conn.request("GET", "/auth/poll?" + urlencode(params), headers=headers)
        else:
            headers["Content-Type"] = "application/json"
            conn.request("POST", "/auth/poll", json.dumps(params).encode(), headers)
        response = conn.getresponse()
        raw = response.read(65537)
        if len(raw) > 65536:
            raise ValueError
        return response.status, raw
    finally:
        conn.close()


class CursorBrowserLoginManager:
    """One cancellable PKCE flow. The verifier lives only in the worker."""
    def __init__(self, auth_path=None, on_authenticated=None):
        self.auth_path = auth_path
        self.on_authenticated = on_authenticated
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._state = dict(phase="idle", flowId="", authorizationUrl="", expiresAt=0, message="", errorCode="")

    def get_status(self):
        with self._lock:
            return {**self._state, **auth_status(self.auth_path)}

    def start_login(self):
        with self._lock:
            if self._state["phase"] in ("waiting", "syncing") or auth_status(self.auth_path)["source"] == "env":
                return self.get_status()
            verifier = secrets.token_urlsafe(32)
            challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
            flow = str(uuid.uuid4())
            url = f"https://cursor.com/loginDeepControl?challenge={challenge}&uuid={flow}&mode=login&redirectTarget=sdk"
            self._state = dict(phase="waiting", flowId=flow, authorizationUrl=url,
                               expiresAt=time.time() + 300, message="", errorCode="")
            self._stop = threading.Event()
            threading.Thread(target=self._run, args=(flow, verifier, self._stop), daemon=True,
                             name="cursor-login").start()
            return self.get_status()

    def cancel(self):
        with self._lock:
            self._stop.set()
            self._state.update(phase="cancelled", authorizationUrl="", expiresAt=0, errorCode="")
            return self.get_status()

    def logout(self, cache_dir):
        with self._lock:
            self.cancel()
            clear_cursor_auth(self.auth_path)
            clear_cursor_auth(Path(cache_dir) / "cursor_quota_cache.json")
            self._state.update(phase="idle", flowId="")
            return self.get_status()

    def _run(self, flow, verifier, stop):
        deadline = time.monotonic() + 300
        delay = 1.0
        first, use_get = True, False
        try:
            while not stop.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError
                try:
                    status, raw = _poll(flow, verifier, use_get, min(20, remaining))
                except (OSError, http.client.HTTPException):
                    status, raw = 503, b""
                if status == 404 and first:
                    first = False
                    if raw.strip() != b"Not found":
                        use_get = True
                        continue
                if status == 200:
                    result = json.loads(raw)
                    token = _secret(result.get("accessToken"))
                    if not token:
                        raise ValueError
                    break
                if status not in (404, 429) and status < 500:
                    raise ValueError
                stop.wait(max(0, min(delay, deadline - time.monotonic())))
                delay = min(3, delay * 1.2)
            if stop.is_set():
                return
            if time.monotonic() >= deadline:
                raise TimeoutError
            try:
                key = _secret(_post("CreateUserApiKey", token, {"name": "Agent Confluo"}).get("apiKey"))
            except (_Failure, ValueError):
                # Team policies can reject key creation via HTTP or a Connect error envelope.
                key = ""
            if stop.is_set():
                return
            try:
                email = _post("GetMe", token, {}).get("email", "")
            except Exception:
                email = ""
            sensitive = (token, verifier, key, _secret(result.get("refreshToken")))
            if not isinstance(email, str) or any(v and v in email for v in sensitive):
                email = ""
            with self._lock:
                if stop.is_set():
                    return
                save_cursor_auth(dict(authKind="browser_api_key" if key else "browser_token",
                                      apiKey=key, accessToken="" if key else token, email=email), self.auth_path)
                self._state.update(phase="syncing", authorizationUrl="", expiresAt=0)
            phase, code = "succeeded", ""
            if self.on_authenticated and not stop.is_set():
                try:
                    self.on_authenticated()
                except Exception:
                    # Authentication has already succeeded. Report no exception text from providers.
                    code = "sync_failed"
        except Exception as exc:
            phase, code = "failed", "timeout" if isinstance(exc, TimeoutError) else "login_failed"
        with self._lock:
            if not stop.is_set():
                self._state.update(phase=phase, errorCode=code, authorizationUrl="", expiresAt=0)


class _Failure(Exception):
    pass


def _post(method, token, body):
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
    if method == "exchange_user_api_key":
        path = "/auth/exchange_user_api_key"
    else:
        path = "/aiserver.v1.DashboardService/" + method
        headers["connect-protocol-version"] = "1"
        if method == "GetCurrentPeriodUsage":
            headers["x-cursor-client-type"] = "cli"
    conn = http.client.HTTPSConnection("api2.cursor.sh", timeout=20)
    try:
        conn.request("POST", path, json.dumps(body).encode(), headers)
        res = conn.getresponse()
        if res.status in (401, 403):
            raise _Failure("error:auth")
        if not 200 <= res.status < 300:
            raise _Failure(f"error:http_{res.status}")
        raw = res.read((8 << 20) + 1)
        if len(raw) > 8 << 20:
            raise ValueError
        data = json.loads(raw)
        if not isinstance(data, dict) or any(k in data for k in ("error", "code", "message")):
            raise ValueError
        return data
    finally:
        conn.close()


def _number(n):
    if type(n) not in (int, float) or not 0 <= n <= 10**12:
        raise ValueError
    return n


def _quota(data):
    plan = data["planUsage"]
    used = _number(plan.get("totalSpend", 0))
    limit = _number(plan.get("limit", 0))
    pools = {}
    for field, key in (("autoPercentUsed", "auto_rem"), ("apiPercentUsed", "api_rem"),
                       ("totalPercentUsed", "overall_rem")):
        if field in plan:
            pct = _number(plan[field])
            if pct > 100:
                raise ValueError
            pools[key] = round(100 - pct)
    if not pools:
        if not limit or "totalSpend" not in plan:
            raise ValueError
        pools["overall_rem"] = max(0, round(100 - 100 * used / limit))
    if "auto_rem" in pools and "api_rem" in pools:
        rem = pools["auto_rem"]
    else:
        rem = pools.get("overall_rem", pools.get("auto_rem", pools.get("api_rem")))
    return dict(rem=rem, reset=parse_ts(data.get("billingCycleEnd")),
                plan=safe_id(data.get("plan")) or "Cursor", used_cents=used, limit_cents=limit,
                synced_ts=time.time(), **pools)


def _window(rem, reset, now):
    return QuotaWindow(rem, rem, format_reset_countdown(reset, rem, now_ts=now), reset)


def _event(row, start, end):
    usage = row.get("tokenUsage")
    if not usage:
        return None
    ts = parse_ts(row["timestamp"])
    if not start <= ts <= end:
        return None
    # Dashboard inputTokens is already uncached (unlike SDK interaction.update).
    amounts = [int(_number(usage.get(k, 0))) for k in
               ("inputTokens", "cacheReadTokens", "cacheWriteTokens", "outputTokens")]
    if not any(amounts):
        return None
    cents = usage.get("totalCents")
    if cents is None:
        cents = usage.get("chargedCents", row.get("totalCents", row.get("chargedCents", 0)))
    return dict(ts=ts, model=safe_id(row.get("model")) or "cursor",
                conversation_id=safe_id(row.get("conversationId")), client_type=safe_id(row.get("clientType")),
                uncached_input=amounts[0], cache_read=amounts[1], cache_write=amounts[2],
                output_tokens=amounts[3], billed_cost_usd=_number(cents) / 100)


def _usage(token, days):
    end = int(time.time() * 1000)
    start = end - max(1, min(90, days)) * 86400000
    teams = _post("GetTeams", token, {}).get("teams", [])
    uid = _post("GetMe", token, {})["userId"]
    ids = list(dict.fromkeys(t["id"] for t in teams))
    if any(type(i) is not int or i <= 0 for i in [uid, *ids]):
        raise ValueError
    events = []
    budget = 50
    for team in [None, *ids]:
        body = dict(startDate=str(start), endDate=str(end), pageSize=1000, page=1)
        if team is not None:
            body.update(teamId=team, userId=uid)
        total = None
        seen = 0
        counts = Counter()
        previous = []
        while True:
            if not budget:
                raise _Failure("error:page_limit")
            budget -= 1
            data = _post("GetFilteredUsageEvents", token, body)
            if "usageEventsDisplay" not in data and set(data) - {"totalUsageEventsCount"}:
                raise ValueError
            rows = data.get("usageEventsDisplay", [])
            if not isinstance(rows, list) or len(rows) > 1000:
                raise ValueError
            count = data.get("totalUsageEventsCount", total)
            if count is not None and (type(count) is not int or count < 0 or total not in (None, count)):
                raise ValueError
            total = count
            if not rows and (total or 0) > seen:
                raise ValueError
            # Drop only proven pagination overlap. Identical same-page charges can be real.
            excess = max(0, seen + len(rows) - total) if total is not None else 0
            if excess and (excess > len(previous) or previous[-excess:] != rows[:excess]):
                raise ValueError
            previous = rows
            for row in rows[excess:]:
                seen += 1
                item = _event(row, start / 1000, end / 1000)
                if item:
                    digest = hashlib.sha256(json.dumps([team, item], sort_keys=True).encode()).hexdigest()
                    counts[digest] += 1
                    item["id"] = f"{digest}:{counts[digest]}"
                    events.append(item)
            if seen == total or (total is None and len(rows) < 1000):
                break
            body["page"] += 1
    return events


def read_cache(path, limit=32 << 20):
    try:
        if is_safe_regular_file(path) and path.stat().st_size <= limit:
            return json.loads(path.read_bytes())
    except (OSError, ValueError, RecursionError):
        pass
    return None


def quota_column(path, now):
    data = read_cache(path, 65536)
    if not isinstance(data, dict):
        return None
    try:
        reset = parse_ts(data.get("reset"))
        ts = parse_ts(data["synced_ts"])
        pools = {key: round(value) for key in ("rem", "auto_rem", "api_rem", "overall_rem")
                 if type(value := data.get(key)) in (int, float) and 0 <= value <= 100}
        if not ts or "rem" not in pools:
            return None
        rem = pools["rem"]
        other = None
        source = "Cursor Dashboard API"
        if "auto_rem" in pools and "api_rem" in pools:
            rem = pools["auto_rem"]
            other = _window(pools["api_rem"], reset, now)
            if "overall_rem" in pools:
                source += f" · Overall {pools['overall_rem']}%"
        return QuotaColumn("cursor-main", "Grok Build", "Grok Build", safe_id(data.get("plan")) or "Cursor",
                           source, w7d=_window(rem, reset, now), w5h=other, can_sync=True, synced_ts=ts)
    except (KeyError, ValueError, OverflowError):
        return None


def _t3_limits(path: Path) -> dict:
    """Decode only the root usageLimits object, never sibling values or nested lookalikes."""
    limit = 2 << 20
    if not is_safe_regular_file(path) or path.parent.is_symlink() or path.stat().st_size > limit:
        return {}
    with path.open("rb") as stream:
        buf = stream.read(limit + 1)
    if len(buf) > limit:
        return {}
    depth = 0
    start = None
    # Skip quoted strings (including escaped quotes) while tracking object boundaries.
    for token in re.finditer(rb'"[^"\\]*(?:\\.[^"\\]*)*"|[{}\[\]]', buf):
        pos = token.start()
        if buf[pos] == 34:
            if depth == 1 and buf.startswith(b'"usageLimits"', pos):
                match = re.compile(rb'\s*:\s*(?=\{)').match(buf, token.end())
                if match:
                    start = match.end()
        elif buf[pos] in b"{[":
            depth += 1
        else:
            depth -= 1
            if start is not None and depth == 1:
                return json.loads(buf[start:token.end()])
    return {}


def t3_cursor_quota_column(paths: list[Path], now: float) -> QuotaColumn | None:
    latest = None
    for path in paths:
        try:
            limits = _t3_limits(path)
            checked = parse_ts(limits.get("checkedAt"))
            if not checked or (latest and checked <= latest.synced_ts):
                continue
            windows = limits.get("windows")
            if not isinstance(windows, list):
                continue
            valid = {}
            for win in windows:
                if not isinstance(win, dict):
                    continue
                used = win.get("usedPercent")
                if type(used) in (int, float) and 0 <= used <= 100:
                    valid.setdefault(win.get("id"), (round(100.0 - used), win))
            if not valid:
                continue
            source = "本地 T3 缓存 (~/.t3/caches/cursor.json)"
            other = None
            if "autoPercentUsed" in valid and "apiPercentUsed" in valid:
                rem, primary = valid["autoPercentUsed"]
                api_rem, api = valid["apiPercentUsed"]
                other = _window(api_rem, parse_ts(api.get("resetsAt")), now)
                if "totalPercentUsed" in valid:
                    source += f" · 总计 {valid['totalPercentUsed'][0]}%"
            else:
                rem, primary = valid.get("totalPercentUsed") or valid.get("autoPercentUsed") or next(iter(valid.values()))
            latest = QuotaColumn(
                "cursor-main", "Grok Build", "Grok Build", "Cursor", source + "（零网络请求）",
                w7d=_window(rem, parse_ts(primary.get("resetsAt")), now), w5h=other,
                can_sync=True, live_local=True, synced_ts=checked,
            )
        except (OSError, ValueError, TypeError, OverflowError, RecursionError):
            continue
    return latest


def select_freshest_cursor_quota(api_path: Path, t3_cache_paths: list[Path], now: float) -> QuotaColumn | None:
    api = quota_column(api_path, now)
    local = t3_cursor_quota_column(t3_cache_paths, now)
    return local if local and (not api or local.synced_ts > api.synced_ts) else api


def sync_cursor(cache_dir, days=None, *, force=True, cooldown=900, auth_path=None):
    """Quota only unless a history window is explicitly requested."""
    source, key, token, _ = _credentials(auth_path)
    original_token = token
    if source == "none":
        return "cursor_not_configured", 0.0
    path = cache_dir / "cursor_quota_cache.json"
    now = time.time()
    old = quota_column(path, now)
    if days is None and old and 0 <= now - old.synced_ts < (15 if force else cooldown):
        return "cached", old.synced_ts
    try:
        if not token:
            token = _post("exchange_user_api_key", key, {}).get("accessToken")
            if not isinstance(token, str) or not token.strip():
                raise _Failure("error:auth")
        events = _usage(token, days) if days is not None else None
        snapshot = _quota(_post("GetCurrentPeriodUsage", token, {}))
        writes = [(path, snapshot)]
        if events is not None:
            writes.append((cache_dir / "cursor_account_usage.json", events))
        payloads = []
        for target, obj in writes:
            raw = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
            if target.is_symlink() or any(
                v and (json.dumps(v).encode() in raw or (len(v) >= 8 and v.encode() in raw)) for v in (token, key)
            ):
                raise ValueError
            payloads.append((target, raw))
        if source == "browser" and _credentials(auth_path)[:3] != (source, key, original_token):
            return "cursor_auth_changed", 0.0
        for target, raw in payloads:
            atomic_write(target, raw)
        return "synced", snapshot["synced_ts"]
    except _Failure as exc:
        status = str(exc)
    except TimeoutError:
        status = "error:TimeoutExpired"
    except (OSError, http.client.HTTPException):
        status = "error:io"
    except (ValueError, AttributeError, TypeError, KeyError, RecursionError, OverflowError):
        status = "error:invalid_payload"
    return status, old.synced_ts if old else 0.0


def run_cursor_cli(argv):
    from .cache import default_cache_dir
    parser = argparse.ArgumentParser(prog="confluo cursor")
    parser.add_argument("action", choices=["sync", "status", "login", "logout"])
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--cache-dir", type=Path)
    args = parser.parse_args(argv)
    cache = args.cache_dir.expanduser() if args.cache_dir else default_cache_dir()
    if args.action == "logout":
        try:
            state = CursorBrowserLoginManager().logout(cache)
        except (OSError, ValueError):
            print("Cannot clear Cursor credentials safely.")
            return 1
        print("Cursor local credentials removed." + (" Environment still active." if state["configured"] else ""))
        return 0
    if args.action == "login":
        manager = CursorBrowserLoginManager()
        state = manager.start_login()
        if state["source"] == "env":
            print("Cursor is configured via environment.")
            return 0
        print(state["authorizationUrl"], flush=True)
        try:
            if not args.no_browser:
                try:
                    webbrowser.open(state["authorizationUrl"])
                except (OSError, webbrowser.Error):
                    pass
            while state["phase"] in ("waiting", "syncing"):
                time.sleep(0.25)
                state = manager.get_status()
        except KeyboardInterrupt:
            manager.cancel()
            return 130
        if state["phase"] != "succeeded":
            print("Cursor login failed.")
            return 1
        try:
            clear_cursor_auth(cache / "cursor_quota_cache.json")
        except (OSError, ValueError):
            print("Cursor login succeeded but the quota cache is unsafe or inaccessible.")
            return 1
        note, _ = sync_cursor(cache)
        print("Cursor login succeeded. Quota:", note)
        return int(note not in ("synced", "cached"))
    status = "configured" if configured() else "cursor_not_configured"
    if args.action == "sync":
        status, _ = sync_cursor(cache, args.days)
    quota = quota_column(cache / "cursor_quota_cache.json", time.time())
    usage = read_cache(cache / "cursor_account_usage.json")
    print(f"Cursor {status} · {len(usage) if isinstance(usage, list) else 0} events · "
          f"{str(quota.w7d.rem) + '%' if quota else 'N/A'} remaining")
    if not configured():
        print("Run confluo cursor login or set CURSOR_API_KEY or CURSOR_AUTH_TOKEN to enable Cursor account sync.")
    return int(args.action == "sync" and status != "synced")
