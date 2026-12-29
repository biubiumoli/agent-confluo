"""Opt-in Cursor Dashboard Connect JSON client. No credential discovery or redirects."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import time

from .cursor_hooks import atomic_write, safe_id
from .models import QuotaColumn, QuotaWindow
from .parsers.common import format_reset_countdown, is_safe_regular_file, parse_ts


def configured():
    return bool(os.getenv("CURSOR_AUTH_TOKEN", "").strip() or os.getenv("CURSOR_API_KEY", "").strip())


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


def sync_cursor(cache_dir, days=None, *, force=True, cooldown=900):
    """Quota only unless a history window is explicitly requested."""
    if not configured():
        return "cursor_not_configured", 0.0
    path = cache_dir / "cursor_quota_cache.json"
    now = time.time()
    old = quota_column(path, now)
    if days is None and old and 0 <= now - old.synced_ts < (15 if force else cooldown):
        return "cached", old.synced_ts
    try:
        key = os.getenv("CURSOR_API_KEY", "").strip()
        token = os.getenv("CURSOR_AUTH_TOKEN", "").strip()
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
    parser.add_argument("action", choices=["sync", "status"])
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--cache-dir", type=Path)
    args = parser.parse_args(argv)
    cache = args.cache_dir.expanduser() if args.cache_dir else default_cache_dir()
    status = "configured" if configured() else "cursor_not_configured"
    if args.action == "sync":
        status, _ = sync_cursor(cache, args.days)
    quota = quota_column(cache / "cursor_quota_cache.json", time.time())
    usage = read_cache(cache / "cursor_account_usage.json")
    print(f"Cursor {status} · {len(usage) if isinstance(usage, list) else 0} events · "
          f"{str(quota.w7d.rem) + '%' if quota else 'N/A'} remaining")
    if not configured():
        print("Set CURSOR_API_KEY or CURSOR_AUTH_TOKEN to enable Cursor account sync.")
    return int(args.action == "sync" and status != "synced")
