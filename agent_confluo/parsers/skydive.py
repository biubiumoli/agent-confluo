"""Strictly read-only parser for OpenAI Skydive local task, action & runtime telemetry.

Skydive (OpenAI's real-time desktop computer-use agent) shares the user's Codex / ChatGPT
weekly subscription quota pool, but runs over real-time WebRTC streams without writing
per-call token counts to disk. Its local databases store:
  1. `primary.sqlite3`: encrypted payload blobs (`ciphertext`) alongside unencrypted
     `tasks` metadata and `history_items` timestamps / step kinds (`reasoning`, `command`,
     `command_result`, `user_text`) linked via `task_ids`.
  2. `LocalInputStatistics/activity.sqlite3`: per-hour Skydive desktop input counters
     (`clicks`, `keyPresses`, `scrolls`, `drags`, `characters`, `words`, `millimeters`,
     `activeSeconds`).

This module reads ONLY unencrypted timestamps, step kinds, task metadata, and input
counters in strict read-only SQLite URI mode (`mode=ro`) with ZERO decryption and ZERO
network requests, and dynamically calibrates Skydive's quota burn rate (`%/hour`) using
pure-Skydive empty windows between observed Codex `rate_limits.used_percent` snapshots.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import threading
import time
from bisect import bisect_right
from datetime import datetime
from pathlib import Path
from typing import Any

from .common import clean_title

_RUN_GAP_SEC = 60.0
_CACHE_LOCK = threading.Lock()
_PARSED_CACHE: dict[str, tuple[tuple[int, int, int, int], dict[str, Any]]] = {}
_ACT_CACHE: dict[str, tuple[tuple[int, int, int, int], dict[str, dict[str, float]]]] = {}

# Published / baseline weekly Skydive full-quota hours by OpenAI plan_type (used only when
# no pure-Skydive empty window is available in the current 7d cycle for dynamic calibration).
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


def default_skydive_activity_db(root: Path | None = None) -> Path | None:
    """Resolve Skydive's `LocalInputStatistics/activity.sqlite3` (isolated when `root` is custom)."""
    if root is not None:
        local_cand = root / "LocalInputStatistics" / "activity.sqlite3"
        return local_cand if (local_cand.is_file() and not local_cand.is_symlink()) else None
    if sys.platform == "darwin":
        gc = (
            Path.home()
            / "Library"
            / "Group Containers"
            / "2DC432GLL2.com.openai.sky.Skydive"
            / "Library"
            / "Application Support"
            / "LocalInputStatistics"
            / "activity.sqlite3"
        )
        if gc.is_file() and not gc.is_symlink():
            return gc
    cand = default_skydive_root() / "LocalInputStatistics" / "activity.sqlite3"
    return cand if (cand.is_file() and not cand.is_symlink()) else None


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


def _percentile_sorted(vals: list[float], p: float) -> float | None:
    n = len(vals)
    if n == 0:
        return None
    idx = min(n - 1, max(0, int(round((n - 1) * p))))
    return round(vals[idx], 2)


def _load_skydive_activity_hours(root: Path | None = None) -> dict[str, dict[str, float]]:
    """Load per-hour Skydive desktop input counters from `activity.sqlite3` strictly read-only."""
    adb = default_skydive_activity_db(root)
    if adb is None:
        return {}
    sig = _db_stat_sig(adb)
    key = str(adb)
    if sig is not None:
        with _CACHE_LOCK:
            cached = _ACT_CACHE.get(key)
            if cached is not None and cached[0] == sig:
                return cached[1]
    by_hour: dict[str, dict[str, float]] = {}
    con: sqlite3.Connection | None = None
    try:
        con = sqlite3.connect(f"file:{adb}?mode=ro", uri=True, timeout=1.0)
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "activity" in tables:
            for hr, metric, total in con.execute("SELECT local_hour, metric, total FROM activity").fetchall():
                if not hr or not metric or total is None:
                    continue
                try:
                    val = float(total)
                except (TypeError, ValueError):
                    continue
                by_hour.setdefault(str(hr), {})[str(metric)] = val
    except sqlite3.Error:
        return {}
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
    if sig is not None:
        with _CACHE_LOCK:
            _ACT_CACHE[key] = (sig, by_hour)
    return by_hour


def _empty_input_stats() -> dict[str, Any]:
    return {
        "clicks": 0,
        "keyPresses": 0,
        "scrolls": 0,
        "drags": 0,
        "characters": 0,
        "words": 0,
        "meters": 0.0,
    }


def _compute_run_hour_weights(start_ts: float, end_ts: float) -> dict[str, float]:
    """Split `[start_ts, end_ts]` into local `YYYY-MM-DDTHH` hour buckets with exact overlapping seconds."""
    if end_ts <= start_ts:
        lt = time.localtime(start_ts)
        return {f"{lt.tm_year:04d}-{lt.tm_mon:02d}-{lt.tm_mday:02d}T{lt.tm_hour:02d}": 1.0}
    weights: dict[str, float] = {}
    cur = start_ts
    while cur < end_ts:
        dt_obj = datetime.fromtimestamp(cur)
        hr_key = dt_obj.strftime("%Y-%m-%dT%H")
        next_hr = dt_obj.replace(minute=0, second=0, microsecond=0).timestamp() + 3600.0
        seg_end = min(end_ts, next_hr)
        if seg_end <= cur:
            seg_end = min(end_ts, cur + 3600.0)
        weights[hr_key] = weights.get(hr_key, 0.0) + (seg_end - cur)
        cur = seg_end
    return weights


def _build_run_activity_bins(
    run_events: list[tuple[float, str, float | None]],
    start_ts: float,
    end_ts: float,
) -> list[list[Any]]:
    """Build compact per-minute/multi-minute activity curve `[[label, cmds, reasoning, avgCmdSec], ...]`."""
    if not run_events:
        return []
    span = max(60.0, end_ts - start_ts)
    if span <= 45 * 60.0:
        bin_sec = 60.0
    elif span <= 90 * 60.0:
        bin_sec = 120.0
    else:
        bin_sec = max(180.0, round((span / 42.0) / 60.0) * 60.0)
    b0 = (start_ts // bin_sec) * bin_sec
    nb = max(1, min(48, int((end_ts - b0) // bin_sec) + 1))
    # [cmds, reasoning, lat_sum, lat_cnt]
    buckets: list[list[Any]] = [[0, 0, 0.0, 0] for _ in range(nb)]
    for ts, kind, lat in run_events:
        bi = int((ts - b0) // bin_sec)
        bi = 0 if bi < 0 else (nb - 1 if bi >= nb else bi)
        b = buckets[bi]
        if kind == "command":
            b[0] += 1
        elif kind == "reasoning":
            b[1] += 1
        if lat is not None:
            b[2] += lat
            b[3] += 1
    out: list[list[Any]] = []
    for bi, b in enumerate(buckets):
        lt = time.localtime(b0 + bi * bin_sec)
        lbl = f"{lt.tm_hour:02d}:{lt.tm_min:02d}"
        avg_lat = round(b[2] / b[3], 2) if b[3] > 0 else None
        out.append([lbl, b[0], b[1], avg_lat])
    return out


def _parse_skydive_db(db: Path, *, root: Path | None = None) -> dict[str, Any]:
    """Parse unencrypted `history_items` timestamps/step kinds and `tasks` metadata strictly read-only."""
    sig = _db_stat_sig(db)
    key = str(db)
    if sig is not None:
        with _CACHE_LOCK:
            cached = _PARSED_CACHE.get(key)
            if cached is not None and cached[0] == sig:
                return cached[1]

    runs: list[dict[str, Any]] = []
    tasks_list: list[dict[str, Any]] = []
    # Per-task step counters populated directly from `history_items.record.task_ids`
    task_step_stats: dict[int, list[Any]] = {}  # tid -> [cmds, reas, results, min_ts, max_ts, lats]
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
            cur_results = 0
            cur_lats: list[float] = []
            cur_events: list[tuple[float, str, float | None]] = []
            last_cmd_ts: float | None = None

            def _flush_run() -> None:
                if cur_steps <= 0 or cur_start <= 0.0:
                    return
                eff_active = max(cur_active, 1.0)
                lats_s = sorted(cur_lats)
                run_end = max(cur_prev, cur_start)
                runs.append(
                    {
                        "startTs": cur_start,
                        "endTs": run_end,
                        "activeSec": round(eff_active, 1),
                        "steps": cur_steps,
                        "commands": cur_cmds,
                        "reasoning": cur_reas,
                        "results": cur_results,
                        "cmdP50": _percentile_sorted(lats_s, 0.50),
                        "cmdP95": _percentile_sorted(lats_s, 0.95),
                        "cmdsPerMin": round(cur_cmds / max(1.0 / 60.0, eff_active / 60.0), 1) if cur_cmds > 0 else 0.0,
                        "bins": _build_run_activity_bins(cur_events, cur_start, run_end),
                        "hourWeights": _compute_run_hour_weights(cur_start, run_end),
                    }
                )

            for created_v, kind_v, raw_rec in con.execute(
                "SELECT created, kind, record FROM history_items WHERE created IS NOT NULL ORDER BY created ASC"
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
                        cur_results = 0
                        cur_lats = []
                        cur_events = []
                        last_cmd_ts = None

                step_lat: float | None = None
                cur_steps += 1
                if kind_v == "command":
                    cur_cmds += 1
                    last_cmd_ts = ts
                elif kind_v == "reasoning":
                    cur_reas += 1
                elif kind_v == "command_result":
                    cur_results += 1
                    if last_cmd_ts is not None:
                        lat_v = ts - last_cmd_ts
                        if 0.0 <= lat_v <= 60.0:
                            cur_lats.append(lat_v)
                            step_lat = lat_v
                        last_cmd_ts = None
                cur_events.append((ts, str(kind_v or ""), step_lat))

                # Link step counts & latency to unencrypted `task_ids` (never touches `ciphertext`)
                rec_obj = _decode_json_blob(raw_rec)
                if rec_obj and isinstance(rec_obj.get("task_ids"), list):
                    for raw_tid in rec_obj["task_ids"]:
                        try:
                            tid_i = int(raw_tid)
                        except (TypeError, ValueError):
                            continue
                        slot = task_step_stats.get(tid_i)
                        if slot is None:
                            slot = [0, 0, 0, ts, ts, []]
                            task_step_stats[tid_i] = slot
                        if kind_v == "command":
                            slot[0] += 1
                        elif kind_v == "reasoning":
                            slot[1] += 1
                        elif kind_v == "command_result":
                            slot[2] += 1
                        if ts < slot[3]:
                            slot[3] = ts
                        if ts > slot[4]:
                            slot[4] = ts
                        if step_lat is not None:
                            slot[5].append(step_lat)
            _flush_run()
    except sqlite3.Error:
        return {"runs": [], "tasks": []}
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass

    # Enrich each task with its exact linked command/reasoning counts & duration fallback
    for t in tasks_list:
        slot = task_step_stats.get(t["id"])
        if slot is not None:
            t["commands"] = slot[0]
            t["reasoning"] = slot[1]
            t["results"] = slot[2]
            if t["durSec"] <= 0.0 and slot[4] > slot[3]:
                t["durSec"] = round(slot[4] - slot[3], 1)
            lats_t = sorted(slot[5])
            t["cmdP50"] = _percentile_sorted(lats_t, 0.50)
        else:
            t["commands"] = 0
            t["reasoning"] = 0
            t["results"] = 0
            t["cmdP50"] = None

    # Attach matching tasks to each continuous run
    for idx, run in enumerate(runs):
        r_s = run["startTs"] - 5.0
        r_e = run["endTs"] + 10.0
        matched = [t for t in tasks_list if r_s <= t["startTs"] <= r_e or r_s <= t["endTs"] <= r_e]
        vis_titles = [t["title"] for t in matched if not t["hidden"] and not t["title"].startswith("Skydive 任务 #")]
        any_titles = [t["title"] for t in matched if not t["title"].startswith("Skydive 任务 #")]
        run["tasks"] = matched
        run["taskCount"] = len(matched)
        run["title"] = (
            vis_titles[-1] if vis_titles else (any_titles[-1] if any_titles else f"Skydive 实时会话 #{idx + 1}")
        )
        lt = time.localtime(run["startTs"])
        run["id"] = f"skydive-{lt.tm_year:04d}{lt.tm_mon:02d}{lt.tm_mday:02d}-{lt.tm_hour:02d}{lt.tm_min:02d}{lt.tm_sec:02d}-{idx}"

    parsed = {"runs": runs, "tasks": tasks_list}
    if sig is not None:
        with _CACHE_LOCK:
            _PARSED_CACHE[key] = (sig, parsed)
    return parsed


def _allocate_input_stats_to_runs(
    runs: list[dict[str, Any]],
    act_hours: dict[str, dict[str, float]],
) -> dict[str, dict[str, Any]]:
    """Proportionally allocate hourly `activity.sqlite3` input stats across runs overlapping each hour."""
    if not runs or not act_hours:
        return {}
    hr_total_sec: dict[str, float] = {}
    for run in runs:
        for hr, sec in (run.get("hourWeights") or {}).items():
            hr_total_sec[hr] = hr_total_sec.get(hr, 0.0) + sec

    per_run: dict[str, dict[str, Any]] = {}
    for run in runs:
        acc = {
            "clicks": 0.0,
            "keyPresses": 0.0,
            "scrolls": 0.0,
            "drags": 0.0,
            "characters": 0.0,
            "words": 0.0,
            "millimeters": 0.0,
        }
        has_any = False
        for hr, sec in (run.get("hourWeights") or {}).items():
            hdata = act_hours.get(hr)
            tot_s = hr_total_sec.get(hr, 0.0)
            if not hdata or tot_s <= 0.0:
                continue
            share = min(1.0, max(0.0, sec / tot_s))
            has_any = True
            for k in acc:
                if k in hdata:
                    acc[k] += hdata[k] * share
        if has_any:
            per_run[run["id"]] = {
                "clicks": int(round(acc["clicks"])),
                "keyPresses": int(round(acc["keyPresses"])),
                "scrolls": int(round(acc["scrolls"])),
                "drags": int(round(acc["drags"])),
                "characters": int(round(acc["characters"])),
                "words": int(round(acc["words"])),
                "meters": round(acc["millimeters"] / 1000.0, 1),
            }
    return per_run


def _fmt_run_range(start_ts: float, end_ts: float, now_year: int) -> tuple[str, str]:
    ls = time.localtime(start_ts)
    le = time.localtime(end_ts)
    pfx = (
        f"{ls.tm_year:04d}/{ls.tm_mon:02d}/{ls.tm_mday:02d}"
        if ls.tm_year != now_year
        else f"{ls.tm_mon:02d}/{ls.tm_mday:02d}"
    )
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
    """Summarize Skydive active runtime, tasks, desktop actions, latency, and input stats in `[start_ts, end_ts]`."""
    dbs = discover_skydive_dbs(root)
    if not dbs:
        return None

    now = float(now_ts) if now_ts is not None else time.time()
    now_year = time.localtime(now).tm_year
    act_hours = _load_skydive_activity_hours(root)

    all_runs: list[dict[str, Any]] = []
    for db in dbs:
        parsed = _parse_skydive_db(db, root=root)
        all_runs.extend(parsed.get("runs") or ())
    if not all_runs:
        return None

    run_input_map = _allocate_input_stats_to_runs(all_runs, act_hours)

    runs_out: list[dict[str, Any]] = []
    tot_active = 0.0
    tot_tasks = 0
    tot_cmds = 0
    tot_reas = 0
    tot_steps = 0
    agg_in = _empty_input_stats()
    has_input_stats = False

    for run in all_runs:
        r_s = float(run["startTs"])
        r_e = float(run["endTs"])
        if r_e < start_ts or r_s > end_ts:
            continue
        ov_s = max(r_s, start_ts)
        ov_e = min(r_e, end_ts)
        full_span = max(1.0, r_e - r_s)
        frac = max(0.0, min(1.0, (ov_e - ov_s) / full_span)) if (r_e > r_s) else 1.0
        eff_active = round(float(run["activeSec"]) * frac, 1)
        if eff_active <= 0.0:
            continue
        short_rng, full_start = _fmt_run_range(r_s, r_e, now_year)
        vis_tasks = [t for t in (run.get("tasks") or ()) if not t.get("hidden")]
        src_tasks = vis_tasks if vis_tasks else list(run.get("tasks") or ())[:30]
        tasks_in = [
            {
                "id": t["id"],
                "title": t["title"],
                "state": t["state"],
                "reason": t["reason"],
                "durSec": t["durSec"],
                "commands": int(t.get("commands") or 0),
                "reasoning": int(t.get("reasoning") or 0),
                "cmdP50": t.get("cmdP50"),
                "time": time.strftime("%H:%M:%S", time.localtime(t["startTs"])) if t["startTs"] > 0 else "—",
            }
            for t in src_tasks[:30]
        ]

        r_in = run_input_map.get(run["id"])
        r_in_scaled: dict[str, Any] | None = None
        if r_in:
            has_input_stats = True
            r_in_scaled = {
                "clicks": int(round(r_in["clicks"] * frac)),
                "keyPresses": int(round(r_in["keyPresses"] * frac)),
                "scrolls": int(round(r_in["scrolls"] * frac)),
                "drags": int(round(r_in["drags"] * frac)),
                "characters": int(round(r_in["characters"] * frac)),
                "words": int(round(r_in["words"] * frac)),
                "meters": round(r_in["meters"] * frac, 1),
            }
            for k in ("clicks", "keyPresses", "scrolls", "drags", "characters", "words"):
                agg_in[k] += r_in_scaled[k]
            agg_in["meters"] = round(agg_in["meters"] + r_in_scaled["meters"], 1)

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
                "cmdP50": run.get("cmdP50"),
                "cmdP95": run.get("cmdP95"),
                "cmdsPerMin": run.get("cmdsPerMin", 0.0),
                "inputStats": r_in_scaled,
                "bins": run.get("bins") or [],
                "tasks": tasks_in,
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
        "inputStats": agg_in if has_input_stats else None,
        "runs": runs_out,
    }


def calibrate_skydive_burn_rate(
    runs: list[dict[str, Any]],
    rl_snapshots: list[tuple[float, float]],
    codex_call_ts_toks: list[tuple[float, int]],
) -> dict[str, Any] | None:
    """Dynamically calibrate Skydive's `%/hour` quota burn rate from pure-Skydive empty windows.

    Examines consecutive Codex `rate_limits.used_percent` snapshots `(t_a, u_a) -> (t_b, u_b)`
    within the current 7-day reset cycle where:
      - `u_b - u_a >= 3.0%`
      - Skydive was active for `>= 0.20h` (12 min) inside `[t_a, t_b]`
      - Codex consumed `<= 3M` tokens in the half-open interval `(t_a + 1s, t_b + 5s]` (pure Skydive gap)
    Returns calibrated `{ratePctPerH, weeklyRefH, winCount, sampleH, sampleDeltaPct}` or `None`.
    """
    if not runs or len(rl_snapshots) < 2:
        return None
    snaps = sorted(rl_snapshots, key=lambda x: x[0])
    # Precompute prefix sums on sorted Codex call timestamps for O(log N) range token sums
    c_sorted = sorted(codex_call_ts_toks, key=lambda x: x[0])
    c_ts = [x[0] for x in c_sorted]
    c_pref = [0]
    acc = 0
    for _, tok in c_sorted:
        acc += int(tok)
        c_pref.append(acc)

    def _codex_toks_between(t0: float, t1: float) -> int:
        if t1 <= t0 or not c_ts:
            return 0
        lo = bisect_right(c_ts, t0)
        hi = bisect_right(c_ts, t1)
        if hi <= lo:
            return 0
        return c_pref[hi] - c_pref[lo]

    def _sky_hours_between(t0: float, t1: float) -> float:
        sec = 0.0
        for r in runs:
            r_s = float(r["startTs"])
            r_e = float(r["endTs"])
            ov_s = max(r_s, t0)
            ov_e = min(r_e, t1)
            if ov_e > ov_s:
                span = max(1.0, r_e - r_s)
                sec += float(r["activeSec"]) * ((ov_e - ov_s) / span)
        return sec / 3600.0

    pure_du = 0.0
    pure_h = 0.0
    win_cnt = 0
    for i in range(1, len(snaps)):
        ta, ua = snaps[i - 1]
        tb, ub = snaps[i]
        du = ub - ua
        if du < 3.0 or tb <= ta + 60.0:
            continue
        sh = _sky_hours_between(ta, tb)
        if sh < 0.20:
            continue
        mid_tok = _codex_toks_between(ta + 1.0, tb + 5.0)
        if mid_tok <= 3_000_000:
            pure_du += du
            pure_h += sh
            win_cnt += 1

    if win_cnt == 0 or pure_h < 0.20 or pure_du <= 0.0:
        return None
    rate = pure_du / pure_h
    if not (3.0 <= rate <= 60.0):
        return None
    return {
        "calibrated": True,
        "ratePctPerH": round(rate, 1),
        "weeklyRefH": round(100.0 / rate, 2),
        "winCount": win_cnt,
        "sampleH": round(pure_h, 2),
        "sampleDeltaPct": round(pure_du, 1),
    }


def estimate_skydive_quota_share(
    summary: dict[str, Any] | None,
    *,
    codex_used_pct: float | None,
    plan_type: str = "",
    calibration: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Estimate Skydive's share of Codex's shared 7-day subscription quota pool."""
    if not summary or float(summary.get("activeSec") or 0.0) <= 0.0:
        return None
    p_key = (plan_type or "").strip().lower().replace("-", "_").replace(" ", "_")
    base_weekly_h, plan_ref = _PLAN_WEEKLY_HOURS.get(p_key, (5.4, "Pro 100 (~5h/周)"))

    calibrated = bool(calibration and calibration.get("calibrated") and calibration.get("weeklyRefH"))
    if calibrated and calibration is not None:
        weekly_h = float(calibration["weeklyRefH"])
        rate_pct_h = float(calibration["ratePctPerH"])
        cal_wins = int(calibration.get("winCount") or 0)
        cal_sample_h = float(calibration.get("sampleH") or 0.0)
        cal_sample_du = float(calibration.get("sampleDeltaPct") or 0.0)
    else:
        weekly_h = base_weekly_h
        rate_pct_h = round(100.0 / weekly_h, 1)
        cal_wins = 0
        cal_sample_h = 0.0
        cal_sample_du = 0.0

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
        "inputStats": summary.get("inputStats"),
        "weeklyRefH": weekly_h,
        "ratePctPerH": rate_pct_h,
        "calibrated": calibrated,
        "calWinCount": cal_wins,
        "calSampleH": cal_sample_h,
        "calSampleDeltaPct": cal_sample_du,
        "planRef": plan_ref,
        "usedPct": used_p,
        "skydiveEstPct": sky_est,
        "codexEstPct": cdx_est,
        "runs": compact_runs,
    }
