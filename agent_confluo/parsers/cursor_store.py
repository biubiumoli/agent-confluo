"""Bounded, schema-specific reads of Cursor's local conversation DAG."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
import json
from pathlib import Path
import sqlite3

from .common import is_safe_regular_file, open_third_party_sqlite_ro_with_state

_MAX_BLOB = 4 * 1024 * 1024


def _varint(data: bytes, offset: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 70, 7):
        if offset >= len(data):
            break
        byte = data[offset]
        offset += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, offset
    raise ValueError("invalid varint")


def _fields(data: bytes) -> dict:
    """Decode one level only. Callers traverse a fixed number of schema edges."""
    if not isinstance(data, bytes) or len(data) > _MAX_BLOB:
        return {}
    fields = defaultdict(list)
    pos = 0
    for _ in range(32768):
        if pos == len(data):
            return fields
        tag, pos = _varint(data, pos)
        num, wire = divmod(tag, 8)
        if not num or wire not in (0, 1, 2, 5):
            raise ValueError("invalid field")
        if wire == 0:
            value, pos = _varint(data, pos)
        else:
            if wire == 2:
                size, pos = _varint(data, pos)
            else:
                size = 8 if wire == 1 else 4
            if pos + size > len(data):
                raise ValueError("truncated field")
            value = data[pos:pos + size]
            pos += size
        fields[num].append(value)
    raise ValueError("too many fields")


def _one(fields, num, default=0):
    return fields.get(num, [default])[-1]


def _blob(con, key):
    if isinstance(key, bytes):
        key = key.hex() if len(key) == 32 else key.decode("ascii")
    if not isinstance(key, str) or len(key) != 64:
        return {}
    row = con.execute("SELECT data FROM blobs WHERE id=? AND length(data)<=?", (key, _MAX_BLOB)).fetchone()
    return _fields(row[0]) if row else {}


@dataclass
class RunTiming:
    ttft: list[float | None] = field(default_factory=list)
    thinking_ms: list[int] = field(default_factory=list)
    tools: list[tuple[float, float]] = field(default_factory=list)
    user_completed_ms: int = 0
    used_tokens: int = 0
    started_ms: int = 0
    finished_ms: int = 0


def read_run_timing(path: Path, checkpoint: str, request_id: str) -> RunTiming:
    """Checkpoint f52 identifies the SDK request, not T3's orchestration run."""
    with open_third_party_sqlite_ro_with_state(path) as (con, degraded):
        if con is None or degraded:
            return RunTiming()
        try:
            state = _blob(con, checkpoint)
            last = _fields(_one(state, 52))
            target = request_id.encode() or _one(last, 1)
            for ref in reversed(state.get(8, [])[-256:]):
                turn = _fields(_one(_blob(con, ref), 1))
                if target and _one(turn, 3) != target:
                    continue
                timing = RunTiming(used_tokens=_one(_fields(_one(state, 5)), 1),
                                   started_ms=_one(last, 3), finished_ms=_one(last, 4))
                user = _blob(con, _one(turn, 1))
                anchor = _one(user, 25)
                timing.user_completed_ms = _one(user, 26)
                first = tool_end = thinking = 0
                for step_ref in turn.get(2, [])[:4096]:
                    step = _blob(con, step_ref)
                    if not step:
                        break
                    if 2 in step:
                        tool = _fields(_one(step, 2))
                        start, end = _one(tool, 59), _one(tool, 60)
                        if 0 < start <= end:
                            timing.tools.append((start / 1000, end / 1000))
                        tool_end = max(tool_end, end)
                        continue
                    if 1 not in step and 3 not in step:
                        continue
                    if tool_end:
                        _add_step(timing, first, anchor, thinking)
                        anchor, first, thinking, tool_end = tool_end, 0, 0, 0
                    if 3 in step:
                        message = _fields(_one(step, 3))
                        thinking = _one(message, 2)
                        start = _one(message, 3)
                    else:
                        start = _one(_fields(_one(step, 1)), 2)
                    if start and (not first or start < first):
                        first = start
                if first:
                    _add_step(timing, first, anchor, thinking)
                return timing
        except (sqlite3.Error, ValueError, TypeError, OverflowError):
            pass
    return RunTiming()


def _add_step(timing, first, anchor, thinking):
    delta = (first - anchor) / 1000
    timing.ttft.append(delta if anchor and 0.01 <= delta <= 120 else None)
    timing.thinking_ms.append(thinking)


def sdk_indexes(roots):
    paths = set()
    for root in roots:
        if root.is_symlink() or not root.is_dir():
            continue
        for pattern in ("index.db", "*/index.db", "*/sdk-agent-store/*/index.db"):
            for path in root.glob(pattern):
                if safe_child(path, root):
                    paths.add(path)
    return sorted(paths)


def safe_child(path, root):
    return is_safe_regular_file(path, root=root) and not any(
        parent.is_symlink() for parent in path.parents if parent == root or root in parent.parents
    )


def agent_stores(index):
    stores = {}
    for path in index.parent.glob("agents/*/store.db"):
        if not safe_child(path, index.parent):
            continue
        try:
            with open_third_party_sqlite_ro_with_state(path) as (con, _):
                if con is None:
                    continue
                row = con.execute("SELECT value FROM meta WHERE key='0' AND length(value)<65536").fetchone()
                if row:
                    value = row[0]
                    meta = json.loads(value if value.startswith("{") else bytes.fromhex(value))
                    stores[meta["agentId"]] = path
        except (sqlite3.Error, ValueError, TypeError, KeyError, AttributeError, RecursionError):
            continue
    return stores


def sdk_runs(index):
    """Read only run metadata and usage, never result text."""
    with open_third_party_sqlite_ro_with_state(index) as (con, degraded):
        if con is None or degraded:
            raise sqlite3.OperationalError("SDK index unavailable")
        con.row_factory = sqlite3.Row
        cols = {r[1] for r in con.execute("PRAGMA table_info(runs)")}
        agents = {r[1] for r in con.execute("PRAGMA table_info(agents)")}
        if not {"run_id", "agent_id", "status", "usage_json", "model", "started_at", "finished_at"} <= cols:
            return {}
        select = [f"r.{k}" if k in cols else f"NULL AS {k}" for k in
                  ("request_id", "latest_checkpoint_ref_json", "model_params_json")]
        select.extend(f"a.{k}" if k in agents else f"NULL AS {k}" for k in ("name", "workspace_ref"))
        join = "LEFT JOIN agents a ON a.agent_id=r.agent_id" if agents else ""
        rows = con.execute(f"""SELECT r.run_id,r.agent_id,r.model,r.status,r.started_at,r.finished_at,
                              r.usage_json,{','.join(select)} FROM runs r {join}""")
        return {row["run_id"]: dict(row) for row in rows}


def timing_for(run, stores):
    path = stores.get(run["agent_id"])
    if not path:
        return RunTiming()
    try:
        checkpoint = json.loads(run["latest_checkpoint_ref_json"] or "{}").get("blobId")
    except (TypeError, ValueError, AttributeError, RecursionError):
        return RunTiming()
    return read_run_timing(path, checkpoint, run["request_id"] or "")
