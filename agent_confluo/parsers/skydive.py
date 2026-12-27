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

from .common import clean_title, is_safe_regular_file, open_third_party_sqlite_ro

_RUN_GAP_SEC = 60.0
_CACHE_LOCK = threading.Lock()
_PARSED_CACHE: dict[str, tuple[tuple[int, int, int, int], dict[str, Any]]] = {}
_ACT_CACHE: dict[str, tuple[tuple[int, int, int, int], dict[str, dict[str, float]]]] = {}
_ACT_INFLIGHT: dict[str, tuple[threading.Event, float, list[dict[str, dict[str, float]] | None]]] = {}
_ACT_LOAD_TIMEOUT_SEC = 0.5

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


def _macos_skydive_gc_app_support() -> Path:
    return (
        Path.home()
        / "Library"
        / "Group Containers"
        / "2DC432GLL2.com.openai.sky.Skydive"
        / "Library"
        / "Application Support"
    )


def _is_safe_activity_db(cand: Path, containment_root: Path) -> bool:
    """Ensure `LocalInputStatistics/activity.sqlite3` cannot escape `containment_root` via directory or file symlinks."""
    try:
        if containment_root.is_symlink() or cand.parent.is_symlink() or cand.is_symlink():
            return False
    except OSError:
        return False
    return is_safe_regular_file(cand, root=containment_root)


def default_skydive_activity_db(root: Path | None = None) -> Path | None:
    """Resolve Skydive's `LocalInputStatistics/activity.sqlite3` (isolated when `root` is custom).

    On macOS 14+, `~/Library/Group Containers/<TeamID>.*` is MACL-protected by
    `kTCCServiceSystemPolicyAppData`, so opening it from a background LaunchAgent or
    ad-hoc binary pops a modal OS prompt and blocks kernel `open()` indefinitely until
    clicked. We therefore skip the macOS Group Container by default unless explicitly
    opted in via `AGENT_CONFLUO_SKYDIVE_GROUP_CONTAINER=1`.
    """
    if root is not None:
        local_cand = root / "LocalInputStatistics" / "activity.sqlite3"
        return local_cand if _is_safe_activity_db(local_cand, root) else None
    eff_root = default_skydive_root()
    cand = eff_root / "LocalInputStatistics" / "activity.sqlite3"
    if _is_safe_activity_db(cand, eff_root):
        return cand
    if sys.platform == "darwin":
        allow_gc = os.environ.get("AGENT_CONFLUO_SKYDIVE_GROUP_CONTAINER", "").strip().lower()
        if allow_gc in ("1", "true", "yes", "on"):
            gc_root = _macos_skydive_gc_app_support()
            gc = gc_root / "LocalInputStatistics" / "activity.sqlite3"
            if _is_safe_activity_db(gc, gc_root):
                return gc
    return None


def discover_skydive_dbs(root: Path | None = None) -> list[Path]:
    """Return all readable Skydive `primary.sqlite3` database files under `Tasks/`."""
    base = root if root is not None else default_skydive_root()
    if base.is_symlink():
        return []
    tasks_dir = base / "Tasks"
    if not tasks_dir.is_dir() or tasks_dir.is_symlink():
        return []
    out: list[Path] = []
    try:
        for child in sorted(tasks_dir.iterdir()):
            if child.is_symlink() or not child.is_dir():
                continue
            db = child / "primary.sqlite3"
            if is_safe_regular_file(db, root=base):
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


def _read_activity_sqlite_ro(adb: Path, *, root: Path | None = None) -> dict[str, dict[str, float]] | None:
    """Read `activity.sqlite3` via isolated read-only SQLite helper (zero sidecars in source dir)."""
    eff_root = root if root is not None else adb.parent.parent
    if not _is_safe_activity_db(adb, eff_root):
        return None
    by_hour: dict[str, dict[str, float]] = {}
    try:
        with open_third_party_sqlite_ro(adb, root=eff_root) as con:
            if con is None:
                return None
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
            return by_hour
    except (sqlite3.Error, OSError):
        return None


_ORIG_READ_ACTIVITY_SQLITE_RO = _read_activity_sqlite_ro


def _load_skydive_activity_hours(
    root: Path | None = None,
    *,
    timeout_sec: float = _ACT_LOAD_TIMEOUT_SEC,
) -> dict[str, dict[str, float]]:
    """Load per-hour Skydive desktop input counters strictly read-only with bounded non-blocking probe.

    Single-flight isolation prevents a stalled OS open() (e.g., macOS TCC AppData prompt or
    locked volume) from ever freezing HTTP snapshot handlers or leaking blocked threads.
    """
    adb = default_skydive_activity_db(root)
    if adb is None:
        return {}
    if root is not None:
        eff_root = root
    else:
        default_root = default_skydive_root()
        eff_root = default_root if _is_safe_activity_db(adb, default_root) else _macos_skydive_gc_app_support()
    if not _is_safe_activity_db(adb, eff_root):
        return {}
    sig = _db_stat_sig(adb)
    key = str(adb)
    if sig is not None:
        with _CACHE_LOCK:
            cached = _ACT_CACHE.get(key)
            if cached is not None and cached[0] == sig:
                return cached[1]

    now_mono = time.monotonic()
    with _CACHE_LOCK:
        cached = _ACT_CACHE.get(key)
        if sig is not None and cached is not None and cached[0] == sig:
            return cached[1]
        existing = _ACT_INFLIGHT.get(key)
        if existing is not None:
            ev, started_mono, result_box = existing
            spawn_worker = False
        else:
            ev = threading.Event()
            started_mono = now_mono
            result_box = [None]
            _ACT_INFLIGHT[key] = (ev, started_mono, result_box)
            spawn_worker = True

    if spawn_worker:
        def _worker() -> None:
            try:
                fn = _read_activity_sqlite_ro
                if fn is _ORIG_READ_ACTIVITY_SQLITE_RO:
                    res = fn(adb, root=eff_root)
                else:
                    try:
                        res = fn(adb, root=eff_root)
                    except TypeError:
                        res = fn(adb)
                result_box[0] = res
                if res is not None and sig is not None:
                    with _CACHE_LOCK:
                        _ACT_CACHE[key] = (sig, res)
            finally:
                with _CACHE_LOCK:
                    cur = _ACT_INFLIGHT.get(key)
                    if cur is not None and cur[0] is ev:
                        _ACT_INFLIGHT.pop(key, None)
                ev.set()

        t = threading.Thread(target=_worker, name="confluo-skydive-act", daemon=True)
        t.start()

    rem = max(0.0, float(timeout_sec) - (time.monotonic() - started_mono))
    if rem > 0.0:
        ev.wait(timeout=rem)
    if ev.is_set():
        res = result_box[0]
        return res if res is not None else {}
    with _CACHE_LOCK:
        prev = _ACT_CACHE.get(key)
        return prev[1] if prev is not None else {}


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
    try:
        with open_third_party_sqlite_ro(db, root=(root if root is not None else db.parent)) as con:
            if con is None:
                return {"runs": [], "tasks": []}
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
            #    and attribute every active dt conservatively across concurrent `task_ids` (`dt / k`)
            #    so `sum(task.exclSec) + unlinkedSec == run.activeSec` with zero double-counting.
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
                # Per-run task stats: tid -> [cmds, reas, results, excl_sec, first_ts, last_ts, lats]
                cur_task_stats: dict[int, list[Any]] = {}
                cur_unlinked_sec = 0.0
                cur_unlinked_cmds = 0
                cur_unlinked_reas = 0
                prev_tids: list[int] = []

                def _ensure_tstat(tid_i: int, ts_v: float) -> list[Any]:
                    slot = cur_task_stats.get(tid_i)
                    if slot is None:
                        slot = [0, 0, 0, 0.0, ts_v, ts_v, []]
                        cur_task_stats[tid_i] = slot
                    else:
                        if ts_v < slot[4]:
                            slot[4] = ts_v
                        if ts_v > slot[5]:
                            slot[5] = ts_v
                    return slot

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
                            "unlinkedSec": round(cur_unlinked_sec, 1),
                            "unlinkedCommands": cur_unlinked_cmds,
                            "unlinkedReasoning": cur_unlinked_reas,
                            "_taskStats": cur_task_stats,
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

                    # Extract unencrypted `task_ids` (never touches `ciphertext`)
                    cur_tids: list[int] = []
                    rec_obj = _decode_json_blob(raw_rec)
                    if rec_obj and isinstance(rec_obj.get("task_ids"), list):
                        seen_tid: set[int] = set()
                        for raw_tid in rec_obj["task_ids"]:
                            try:
                                tid_i = int(raw_tid)
                            except (TypeError, ValueError):
                                continue
                            if tid_i not in seen_tid:
                                seen_tid.add(tid_i)
                                cur_tids.append(tid_i)

                    if cur_steps == 0:
                        cur_start = ts
                        cur_prev = ts
                        cur_active = 0.0
                    else:
                        dt = ts - cur_prev
                        if dt <= _RUN_GAP_SEC:
                            if dt > 0.0:
                                cur_active += dt
                                tids_for_dt = cur_tids if cur_tids else prev_tids
                                if tids_for_dt:
                                    share = dt / float(len(tids_for_dt))
                                    for tid_i in tids_for_dt:
                                        slot = _ensure_tstat(tid_i, ts)
                                        slot[3] += share
                                else:
                                    cur_unlinked_sec += dt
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
                            cur_task_stats = {}
                            cur_unlinked_sec = 0.0
                            cur_unlinked_cmds = 0
                            cur_unlinked_reas = 0
                            prev_tids = []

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

                    if cur_tids:
                        for tid_i in cur_tids:
                            slot = _ensure_tstat(tid_i, ts)
                            if kind_v == "command":
                                slot[0] += 1
                            elif kind_v == "reasoning":
                                slot[1] += 1
                            elif kind_v == "command_result":
                                slot[2] += 1
                            if step_lat is not None:
                                slot[6].append(step_lat)
                    else:
                        if kind_v == "command":
                            cur_unlinked_cmds += 1
                        elif kind_v == "reasoning":
                            cur_unlinked_reas += 1
                    prev_tids = cur_tids
                _flush_run()
    except (sqlite3.Error, OSError):
        return {"runs": [], "tasks": []}

    tasks_by_id = {t["id"]: t for t in tasks_list}

    # Attach per-run task breakdowns (strictly scoped to this run's events + time range)
    for idx, run in enumerate(runs):
        r_s = run["startTs"] - 5.0
        r_e = run["endTs"] + 10.0
        tstats: dict[int, list[Any]] = run.pop("_taskStats", {})
        cand_ids: set[int] = set(tstats.keys())
        for t in tasks_list:
            if r_s <= t["startTs"] <= r_e or r_s <= t["endTs"] <= r_e:
                cand_ids.add(t["id"])

        matched: list[dict[str, Any]] = []
        for tid_i in sorted(cand_ids):
            meta = tasks_by_id.get(tid_i)
            slot = tstats.get(tid_i)
            if meta is not None:
                title_v = meta["title"]
                hidden_v = bool(meta["hidden"])
                state_v = meta["state"]
                reason_v = meta["reason"]
                meta_start = float(meta["startTs"])
                meta_dur = float(meta["durSec"])
            else:
                title_v = f"Skydive 任务 #{tid_i}"
                hidden_v = True
                state_v = "done"
                reason_v = ""
                meta_start = 0.0
                meta_dur = 0.0

            if slot is not None:
                excl_sec = round(float(slot[3]), 1)
                cmds_t = int(slot[0])
                reas_t = int(slot[1])
                res_t = int(slot[2])
                t_start = float(slot[4]) if slot[4] > 0 else meta_start
                lats_t = sorted(slot[6])
                p50_t = _percentile_sorted(lats_t, 0.50)
                time_attr = True
                dur_v = excl_sec
            else:
                cmds_t = 0
                reas_t = 0
                res_t = 0
                t_start = meta_start
                p50_t = None
                time_attr = False
                dur_v = meta_dur

            matched.append(
                {
                    "id": tid_i,
                    "title": title_v,
                    "hidden": hidden_v,
                    "state": state_v,
                    "reason": reason_v,
                    "startTs": t_start,
                    "durSec": dur_v,
                    "timeAttributed": time_attr,
                    "commands": cmds_t,
                    "reasoning": reas_t,
                    "results": res_t,
                    "cmdP50": p50_t,
                }
            )

        matched.sort(key=lambda x: (x["startTs"] if x["startTs"] > 0 else 1e18, x["id"]))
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

    eff_root = root if root is not None else default_skydive_root()
    all_runs: list[dict[str, Any]] = []
    for db in dbs:
        parsed = _parse_skydive_db(db, root=eff_root)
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
        all_run_tasks = list(run.get("tasks") or ())
        # Surface all primary tasks AND all substantive background (`hidden=True`) tasks (>= 5s or >= 3 cmds)
        shown_tasks = [
            t for t in all_run_tasks
            if (not t.get("hidden")) or float(t.get("durSec") or 0.0) >= 5.0 or int(t.get("commands") or 0) >= 3
        ]
        if len(shown_tasks) > 40:
            top_ids = {t["id"] for t in sorted(shown_tasks, key=lambda x: (-float(x.get("durSec") or 0.0), -int(x.get("commands") or 0)))[:40]}
            shown_tasks = [t for t in shown_tasks if t["id"] in top_ids]
        shown_ids = {t["id"] for t in shown_tasks}
        omitted_sec = sum(
            float(t.get("durSec") or 0.0)
            for t in all_run_tasks
            if t["id"] not in shown_ids and t.get("timeAttributed")
        )
        omitted_cmds = sum(
            int(t.get("commands") or 0)
            for t in all_run_tasks
            if t["id"] not in shown_ids
        )
        omitted_reas = sum(
            int(t.get("reasoning") or 0)
            for t in all_run_tasks
            if t["id"] not in shown_ids
        )
        unlinked_sec = round((float(run.get("unlinkedSec") or 0.0) + omitted_sec) * frac, 1)
        unlinked_cmds = int(run.get("unlinkedCommands") or 0) + omitted_cmds
        unlinked_reas = int(run.get("unlinkedReasoning") or 0) + omitted_reas

        tasks_in = [
            {
                "id": t["id"],
                "title": t["title"],
                "hidden": bool(t.get("hidden", False)),
                "state": t["state"],
                "reason": t["reason"],
                "durSec": round(float(t["durSec"]) * frac, 1) if t.get("timeAttributed") else float(t["durSec"]),
                "timeAttributed": bool(t.get("timeAttributed", False)),
                "commands": int(t.get("commands") or 0),
                "reasoning": int(t.get("reasoning") or 0),
                "cmdP50": t.get("cmdP50"),
                "time": time.strftime("%H:%M:%S", time.localtime(t["startTs"])) if t["startTs"] > 0 else "—",
            }
            for t in shown_tasks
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
                "unlinkedSec": unlinked_sec,
                "unlinkedCommands": unlinked_cmds,
                "unlinkedReasoning": unlinked_reas,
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


def resolve_skydive_rate_context(
    plan_type: str = "",
    calibration: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Resolve effective weekly full-quota hours and `%/h` burn rate (calibrated or plan baseline)."""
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
    return {
        "weeklyRefH": weekly_h,
        "ratePctPerH": rate_pct_h,
        "calibrated": calibrated,
        "planRef": plan_ref,
        "calWinCount": cal_wins,
        "calSampleH": cal_sample_h,
        "calSampleDeltaPct": cal_sample_du,
    }


def annotate_skydive_quota_shares(
    summary: dict[str, Any] | None,
    *,
    rate_ctx: dict[str, Any],
    cycle_start_ts: float | None = None,
    cap_scale: float = 1.0,
) -> None:
    """Attach conservative per-run & per-task 7-day quota share estimates in-place."""
    if not summary:
        return
    weekly_h = max(0.25, float(rate_ctx.get("weeklyRefH") or 5.4))
    rate_pct_h = float(rate_ctx.get("ratePctPerH") or round(100.0 / weekly_h, 1))
    calibrated = bool(rate_ctx.get("calibrated"))
    plan_ref = str(rate_ctx.get("planRef") or "Pro 100 (~5h/周)")
    scale_clamped = max(0.0, min(1.0, float(cap_scale)))

    for r in summary.get("runs") or ():
        in_cur = bool(cycle_start_ts is not None and float(r.get("endTs") or 0.0) >= float(cycle_start_ts))
        eff_scale = scale_clamped if in_cur else 1.0
        run_h = float(r.get("activeSec") or 0.0) / 3600.0
        r["quotaEstPct"] = round((run_h / weekly_h) * 100.0 * eff_scale, 1)
        r["inCurrentCycle"] = in_cur
        r["quotaRatePctPerH"] = rate_pct_h
        r["quotaWeeklyRefH"] = weekly_h
        r["quotaCalibrated"] = calibrated
        r["quotaPlanRef"] = plan_ref

        for tk in r.get("tasks") or ():
            if tk.get("timeAttributed"):
                tk_h = float(tk.get("durSec") or 0.0) / 3600.0
                tk["quotaEstPct"] = round((tk_h / weekly_h) * 100.0 * eff_scale, 2)
            else:
                tk["quotaEstPct"] = None

        unl_h = float(r.get("unlinkedSec") or 0.0) / 3600.0
        r["unlinkedQuotaEstPct"] = round((unl_h / weekly_h) * 100.0 * eff_scale, 2)


def estimate_skydive_quota_share(
    summary: dict[str, Any] | None,
    *,
    codex_used_pct: float | None,
    plan_type: str = "",
    calibration: dict[str, Any] | None = None,
    cycle_start_ts: float | None = None,
) -> dict[str, Any] | None:
    """Estimate Skydive's share of Codex's shared 7-day subscription quota pool."""
    if not summary or float(summary.get("activeSec") or 0.0) <= 0.0:
        return None
    rc = resolve_skydive_rate_context(plan_type=plan_type, calibration=calibration)
    weekly_h = float(rc["weeklyRefH"])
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
    cap_scale = (sky_est / raw_est) if (raw_est > 0.0 and sky_est < raw_est) else 1.0

    compact_runs = [
        {
            "title": r["title"],
            "timeRange": r["timeRange"],
            "activeSec": r["activeSec"],
            "taskCount": r["taskCount"],
            "commands": r["commands"],
            "quotaEstPct": round(((float(r["activeSec"]) / 3600.0) / weekly_h) * 100.0 * cap_scale, 1),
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
        "ratePctPerH": rc["ratePctPerH"],
        "calibrated": rc["calibrated"],
        "calWinCount": rc["calWinCount"],
        "calSampleH": rc["calSampleH"],
        "calSampleDeltaPct": rc["calSampleDeltaPct"],
        "planRef": rc["planRef"],
        "cycleStartTs": round(float(cycle_start_ts), 3) if cycle_start_ts is not None else None,
        "capScale": round(cap_scale, 4),
        "usedPct": used_p,
        "skydiveEstPct": sky_est,
        "codexEstPct": cdx_est,
        "runs": compact_runs,
    }
