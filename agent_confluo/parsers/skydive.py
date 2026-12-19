"""Strictly read-only parser for OpenAI Skydive local task & runtime metadata.

Skydive (OpenAI's real-time desktop computer-use agent) shares the user's Codex / ChatGPT
weekly subscription quota pool, but runs over real-time WebRTC streams without writing
per-call token counts to disk. Its local `primary.sqlite3` stores encrypted payload blobs
(`ciphertext`) alongside unencrypted task & step timestamps.

This module reads ONLY unencrypted timestamps, step kinds, and task metadata in strict
read-only SQLite URI mode (`mode=ro`) with ZERO decryption and ZERO network requests,
enabling Agent Confluo to clearly attribute which portion of Codex's shared quota and
activity came from Skydive.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any

from .common import clean_title

_RUN_GAP_SEC = 60.0
_CACHE_LOCK = threading.Lock()
_PARSED_CACHE: dict[str, tuple[tuple[int, int, int, int], dict[str, Any]]] = {}

# Published / empirically calibrated weekly Skydive full-quota hours by OpenAI plan_type.
# Always surfaced as explicit estimates (`est.`) alongside exact observed active runtime.
_PLAN_WEEKLY_HOURS: dict[str, tuple[float, str]] = {
    "prolite": (5.4, "Pro 100 (~5h/周)"),
    "pro100": (5.4, "Pro 100 (~5h/周)"),
    "pro_100": (5.4, "Pro 100 (~5h/周)"),
    "business_premium": (5.4, "Business Premium (~5h/周)"),
    "pro": (10.0, "Pro 200 (~10h/周)"),
    "pro200": (10.0, "Pro 200 (~10h/周)"),
    "pro_200": (10.0, "Pro 200 (~10h/周)"),
    "pro500": (25.0, "Pro 500 (~25h/周)"),
    "pro_500": (25.0, "Pro 500 (~25h/周)"),
    "plus": (1.0, "Plus (~1h/周)"),
    "free": (1.0, "Promo (~1h/周)"),
}


def default_skydive_root() -> Path:
    env_p = os.environ.get("AGENT_CONFLUO_SKYDIVE_ROOT", "").strip()
    if env_p:
        return Path(env_p).expanduser()
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "com.openai.sky.dive"
    if sys.platform == "win32":
        appdata = os.environ.get("APPDATA") or os.environ.get("LOCALAPPDATA")
        if appdata:
            return Path(appdata) / "com.openai.sky.dive"
        return Path.home() / "AppData" / "Roaming" / "com.openai.sky.dive"
    return Path.home() / ".config" / "com.openai.sky.dive"


def discover_skydive_dbs(root: Path | None = None) -> list[Path]:
    """Return all readable Skydive `primary.sqlite3` database files under `Tasks/`."""
    base = root if root is not None else default_skydive_root()
    tasks_dir = base / "Tasks"
    if not tasks_dir.is_dir() or tasks_dir.is_symlink():
        return []
    out: list[Path] = []
    try:
        for child in sorted(tasks_dir.iterdir()):
            if child.is_symlink() or not child.is_dir():
                continue
            db = child / "primary.sqlite3"
            if db.is_file() and not db.is_symlink():
                out.append(db)
    except OSError:
        return []
    return out


def _db_stat_sig(db: Path) -> tuple[int, int, int, int] | None:
    try:
        st = db.stat()
    except OSError:
        return None
    wal = db.with_name(db.name + "-wal")
    try:
        wst = wal.stat()
        w_m, w_s = wst.st_mtime_ns, wst.st_size
    except OSError:
        w_m, w_s = 0, 0
    return (st.st_mtime_ns, st.st_size, w_m, w_s)


def _decode_json_blob(raw: Any) -> dict[str, Any] | None:
    if raw is None:
        return None
    try:
        txt = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        obj = json.loads(txt)
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _parse_skydive_db(db: Path) -> dict[str, Any]:
    """Parse unencrypted `history_items` timestamps and `tasks` metadata strictly read-only."""
    sig = _db_stat_sig(db)
    key = str(db)
    if sig is not None:
        with _CACHE_LOCK:
            cached = _PARSED_CACHE.get(key)
            if cached is not None and cached[0] == sig:
                return cached[1]

    runs: list[dict[str, Any]] = []
    tasks_list: list[dict[str, Any]] = []
    con: sqlite3.Connection | None = None
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1.5)
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}

        # 1. Read unencrypted task metadata (never reads encrypted `files` or `history_items.ciphertext`)
        if "tasks" in tables:
            for tid, raw_rec in con.execute("SELECT id, record FROM tasks ORDER BY id ASC").fetchall():
                obj = _decode_json_blob(raw_rec)
                if not obj:
                    continue
                created = float(obj.get("created") or 0.0)
                act = float(obj.get("activated") or 0.0)
                deact = float(obj.get("deactivated") or 0.0)
                changed = float(obj.get("changed") or 0.0)
                start_ts = act if act > 0 else created
                end_ts = deact if deact > start_ts else (changed if changed > start_ts else start_ts)
                dur_sec = max(0.0, end_ts - start_ts) if (act > 0 and deact > act) else 0.0
                raw_title = str(obj.get("title") or obj.get("request") or "").strip()
                title = clean_title(raw_title, fallback=f"Skydive 任务 #{tid}") if raw_title else f"Skydive 任务 #{tid}"
                if len(title) > 68:
                    title = title[:67] + "…"
                tasks_list.append(
                    {
                        "id": int(tid),
                        "title": title,
                        "hidden": bool(obj.get("hidden", False)),
                        "state": str(obj.get("state") or "done"),
                        "reason": str(obj.get("reason") or ""),
                        "startTs": start_ts,
                        "endTs": end_ts,
                        "durSec": round(dur_sec, 1),
                    }
                )

        # 2. Group `history_items` timestamps into continuous streaming runs (gap <= 60s)
        if "history_items" in tables:
            cur_start = 0.0
            cur_prev = 0.0
            cur_active = 0.0
            cur_steps = 0
            cur_cmds = 0
            cur_reas = 0

            def _flush_run() -> None:
                if cur_steps <= 0 or cur_start <= 0.0:
                    return
                eff_active = max(cur_active, 1.0)
                runs.append(
                    {
                        "startTs": cur_start,
                        "endTs": max(cur_prev, cur_start),
                        "activeSec": round(eff_active, 1),
                        "steps": cur_steps,
                        "commands": cur_cmds,
                        "reasoning": cur_reas,
                    }
                )

            for created_v, kind_v in con.execute(
                "SELECT created, kind FROM history_items WHERE created IS NOT NULL ORDER BY created ASC"
            ):
                try:
                    ts = float(created_v)
                except (TypeError, ValueError):
                    continue
                if ts <= 0.0:
                    continue
                if cur_steps == 0:
                    cur_start = ts
                    cur_prev = ts
                    cur_active = 0.0
                else:
                    dt = ts - cur_prev
                    if dt <= _RUN_GAP_SEC:
                        if dt > 0.0:
                            cur_active += dt
                        cur_prev = ts
                    else:
                        _flush_run()
                        cur_start = ts
                        cur_prev = ts
                        cur_active = 0.0
                        cur_steps = 0
                        cur_cmds = 0
                        cur_reas = 0
                cur_steps += 1
                if kind_v == "command":
                    cur_cmds += 1
                elif kind_v == "reasoning":
                    cur_reas += 1
            _flush_run()
    except sqlite3.Error:
        return {"runs": [], "tasks": []}
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass

    # Attach matching tasks to each continuous run
    for idx, run in enumerate(runs):
        r_s = run["startTs"] - 5.0
        r_e = run["endTs"] + 10.0
        matched = [t for t in tasks_list if r_s <= t["startTs"] <= r_e or r_s <= t["endTs"] <= r_e]
        vis_titles = [t["title"] for t in matched if not t["hidden"] and not t["title"].startswith("Skydive 任务 #")]
        any_titles = [t["title"] for t in matched if not t["title"].startswith("Skydive 任务 #")]
        run["tasks"] = matched
        run["taskCount"] = len(matched)
        run["title"] = (vis_titles[-1] if vis_titles else (any_titles[-1] if any_titles else f"Skydive 实时会话 #{idx + 1}"))
        lt = time.localtime(run["startTs"])
        run["id"] = f"skydive-{lt.tm_year:04d}{lt.tm_mon:02d}{lt.tm_mday:02d}-{lt.tm_hour:02d}{lt.tm_min:02d}{lt.tm_sec:02d}-{idx}"

    parsed = {"runs": runs, "tasks": tasks_list}
    if sig is not None:
        with _CACHE_LOCK:
            _PARSED_CACHE[key] = (sig, parsed)
    return parsed


def _fmt_run_range(start_ts: float, end_ts: float, now_year: int) -> tuple[str, str]:
    ls = time.localtime(start_ts)
    le = time.localtime(end_ts)
    pfx = f"{ls.tm_year:04d}/{ls.tm_mon:02d}/{ls.tm_mday:02d}" if ls.tm_year != now_year else f"{ls.tm_mon:02d}/{ls.tm_mday:02d}"
    short_rng = f"{pfx} {ls.tm_hour:02d}:{ls.tm_min:02d}–{le.tm_hour:02d}:{le.tm_min:02d}"
    full_s = f"{ls.tm_year:04d}-{ls.tm_mon:02d}-{ls.tm_mday:02d} {ls.tm_hour:02d}:{ls.tm_min:02d}:{ls.tm_sec:02d}"
    return short_rng, full_s


def summarize_skydive_for_window(
    start_ts: float,
    end_ts: float,
    *,
    root: Path | None = None,
    now_ts: float | None = None,
) -> dict[str, Any] | None:
    """Summarize Skydive continuous active runtime, tasks, and commands inside `[start_ts, end_ts]`."""
    dbs = discover_skydive_dbs(root)
    if not dbs:
        return None

    now = float(now_ts) if now_ts is not None else time.time()
    now_year = time.localtime(now).tm_year
    runs_out: list[dict[str, Any]] = []
    tot_active = 0.0
    tot_tasks = 0
    tot_cmds = 0
    tot_reas = 0
    tot_steps = 0

    for db in dbs:
        parsed = _parse_skydive_db(db)
        for run in parsed.get("runs") or ():
            r_s = float(run["startTs"])
            r_e = float(run["endTs"])
            if r_e < start_ts or r_s > end_ts:
                continue
            # Proportionally clip active time if a run straddles window start/end
            ov_s = max(r_s, start_ts)
            ov_e = min(r_e, end_ts)
            full_span = max(1.0, r_e - r_s)
            frac = max(0.0, min(1.0, (ov_e - ov_s) / full_span)) if (r_e > r_s) else 1.0
            eff_active = round(float(run["activeSec"]) * frac, 1)
            if eff_active <= 0.0:
                continue
            short_rng, full_start = _fmt_run_range(r_s, r_e, now_year)
            tasks_in = [
                {
                    "id": t["id"],
                    "title": t["title"],
                    "state": t["state"],
                    "reason": t["reason"],
                    "durSec": t["durSec"],
                    "time": time.strftime("%H:%M:%S", time.localtime(t["startTs"])) if t["startTs"] > 0 else "—",
                }
                for t in (run.get("tasks") or ())
                if not t.get("hidden")
            ]
            if not tasks_in and run.get("tasks"):
                tasks_in = [
                    {
                        "id": t["id"],
                        "title": t["title"],
                        "state": t["state"],
                        "reason": t["reason"],
                        "durSec": t["durSec"],
                        "time": time.strftime("%H:%M:%S", time.localtime(t["startTs"])) if t["startTs"] > 0 else "—",
                    }
                    for t in run["tasks"][:25]
                ]
            tot_active += eff_active
            tot_tasks += int(run["taskCount"])
            tot_cmds += int(run["commands"])
            tot_reas += int(run["reasoning"])
            tot_steps += int(run["steps"])
            runs_out.append(
                {
                    "id": run["id"],
                    "title": run["title"],
                    "startTs": r_s,
                    "endTs": r_e,
                    "timeRange": short_rng,
                    "fullStart": full_start,
                    "activeSec": eff_active,
                    "taskCount": int(run["taskCount"]),
                    "commands": int(run["commands"]),
                    "reasoning": int(run["reasoning"]),
                    "steps": int(run["steps"]),
                    "tasks": tasks_in[:30],
                }
            )

    if not runs_out:
        return None

    runs_out.sort(key=lambda r: r["endTs"], reverse=True)
    return {
        "activeSec": round(tot_active, 1),
        "activeHours": round(tot_active / 3600.0, 2),
        "sessions": len(runs_out),
        "taskCount": tot_tasks,
        "commands": tot_cmds,
        "reasoning": tot_reas,
        "steps": tot_steps,
        "runs": runs_out,
    }


def estimate_skydive_quota_share(
    summary: dict[str, Any] | None,
    *,
    codex_used_pct: float | None,
    plan_type: str = "",
) -> dict[str, Any] | None:
    """Estimate Skydive's share of Codex's shared 7-day subscription quota pool."""
    if not summary or float(summary.get("activeSec") or 0.0) <= 0.0:
        return None
    p_key = (plan_type or "").strip().lower().replace("-", "_").replace(" ", "_")
    weekly_h, plan_ref = _PLAN_WEEKLY_HOURS.get(p_key, (5.4, "Pro 100 (~5h/周)"))
    active_h = float(summary["activeSec"]) / 3600.0
    raw_est = round((active_h / weekly_h) * 100.0, 1)
    if codex_used_pct is not None and codex_used_pct >= 0.0:
        used_p = round(min(100.0, max(0.0, float(codex_used_pct))), 1)
        sky_est = round(min(used_p, raw_est), 1)
        cdx_est = round(max(0.0, used_p - sky_est), 1)
    else:
        used_p = None
        sky_est = round(min(100.0, raw_est), 1)
        cdx_est = None

    compact_runs = [
        {
            "title": r["title"],
            "timeRange": r["timeRange"],
            "activeSec": r["activeSec"],
            "taskCount": r["taskCount"],
            "commands": r["commands"],
        }
        for r in (summary.get("runs") or ())[:12]
    ]
    return {
        "activeSec": summary["activeSec"],
        "activeHours": summary["activeHours"],
        "sessions": summary["sessions"],
        "taskCount": summary["taskCount"],
        "commands": summary["commands"],
        "weeklyRefH": weekly_h,
        "planRef": plan_ref,
        "usedPct": used_p,
        "skydiveEstPct": sky_est,
        "codexEstPct": cdx_est,
        "runs": compact_runs,
    }
