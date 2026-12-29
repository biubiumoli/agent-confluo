"""Opt-in Cursor hooks. Only allowlisted telemetry crosses the stdin boundary."""
from __future__ import annotations

from _thread import allocate_lock
from collections import deque
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import stat
import sys
import time

EVENTS = ("beforeSubmitPrompt", "afterAgentThought", "afterAgentResponse", "stop", "subagentStop")
TOKENS = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens")
_ROTATE = 4 << 20
_LOCK = allocate_lock()


def safe_id(value):
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,159}", value):
        if not value.lower().startswith(("sk-", "key_", "eyj", "cursor_api_key", "crsr_")):
            return value
    return ""


def _check(path):
    if any(p.is_symlink() for p in (path, path.parent)) or (path.exists() and not path.is_file()):
        raise ValueError("unsafe file")


def atomic_write(path, data, mode=0o600):
    import tempfile
    _check(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


@contextmanager
def _locked(path):
    lock = path.with_suffix(".lock")
    _check(lock)
    with _LOCK, os.fdopen(os.open(lock, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600), "r+b") as f:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX)
        yield  # Closing the descriptor releases the process lock.


def _flags(params):
    if isinstance(params, list):
        params = {p.get("id") or p.get("key"): p.get("value") for p in params if isinstance(p, dict)}
    result = {}
    if isinstance(params, dict):
        for key in ("reasoning_effort", "context", "fast"):
            value = params.get(key)
            if isinstance(value, bool) or (key == "context" and isinstance(value, int) and 0 < value <= 10000000):
                result[key] = value
            elif isinstance(value, str) and re.fullmatch(
                r"none|minimal|low|medium|high|xhigh|max|auto|true|false|on|off|default|normal|[0-9]{1,7}[km]?", value
            ):
                result[key] = value
    return result


def collect(path, payload, event=None):
    event = event or payload.get("hook_event_name") or payload.get("event")
    sid = safe_id(payload.get("conversation_id"))
    gid = safe_id(payload.get("generation_id"))
    if event not in EVENTS or not sid:
        return
    if event == "subagentStop":
        # Cursor sends the parent's generation here, even for independent child usage.
        sid = safe_id(payload.get("child_conversation_id")) or sid
        gid = safe_id(payload.get("subagent_id")) or gid
    row = dict(event=event, ts=time.time(), conversation_id=sid, generation_id=gid)
    for key in ("model", "model_id"):
        value = safe_id(payload.get(key))
        if value:
            row[key] = value
    flags = _flags(payload.get("model_params"))
    if flags:
        row["model_params"] = flags
    for key in (*TOKENS, "duration_ms"):
        value = payload.get(key)
        if type(value) in (float, int) and 0 <= value <= 10**12:
            row[key] = int(value)
    line = (json.dumps(row, separators=(",", ":")) + "\n").encode()
    _check(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with _locked(path):
        _check(path)
        fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(fd, "ab") as stream:
            os.chmod(path, 0o600)
            stream.write(line)
        if path.stat().st_size > _ROTATE:
            with path.open("rb") as src:
                src.seek(max(0, path.stat().st_size - _ROTATE))
                if src.tell():
                    src.readline()
                tail = deque(src, maxlen=8000)
            atomic_write(path, b"".join(tail))


def _command(event, cache):
    import shlex
    import subprocess
    args = [sys.executable, "-m", "agent_confluo", "hook", "cursor", "--event", event]
    if cache:
        args.extend(["--cache-dir", str(cache)])
    return subprocess.list2cmdline(args) if os.name == "nt" else shlex.join(args)


def _managed(entry, event):
    import shlex
    if not isinstance(entry, dict) or not isinstance(entry.get("command"), str):
        return False
    try:
        args = shlex.split(entry["command"], posix=os.name != "nt")
    except ValueError:
        return False
    return (args[1:7] == ["-m", "agent_confluo", "hook", "cursor", "--event", event]
            and (len(args) == 7 or (len(args) == 9 and args[7] == "--cache-dir")))


def _read_config(path):
    _check(path)
    exists = path.exists()
    config = json.loads(path.read_bytes()) if exists else {"version": 1, "hooks": {}}
    if isinstance(config, dict):
        config.setdefault("hooks", {})
        config.setdefault("version", 1)
    if (not isinstance(config, dict) or not isinstance(config.get("hooks"), dict)
            or type(config["version"]) is not int or config["version"] < 1):
        raise ValueError("invalid hooks")
    return config


def hooks_state(path: Path | None = None) -> str:
    path = path or Path.home() / ".cursor/hooks.json"
    try:
        hooks = _read_config(path)["hooks"]
        count = sum(isinstance(hooks.get(event), list) and any(_managed(e, event) for e in hooks[event])
                    for event in EVENTS)
    except (OSError, ValueError, RecursionError):
        return "not_installed"
    return "installed" if count == len(EVENTS) else "partial" if count else "not_installed"


def desktop_detected(roots: list[Path] | None = None) -> bool:
    if roots is None:
        home = Path.home()
        roots = [home / ".grok/agent-host-daemon"]
        if sys.platform == "darwin":
            roots.extend([Path("/Applications/Cursor.app"), home / "Library/Application Support/Cursor"])
        elif sys.platform == "win32":
            roots.extend([Path(os.getenv("APPDATA") or home / "AppData/Roaming") / "Cursor",
                          Path(os.getenv("LOCALAPPDATA") or home / "AppData/Local") / "Programs/cursor"])
        else:
            roots.append(home / ".config/Cursor")
    return any(not root.is_symlink() and root.is_dir() for root in roots)


def setup(path, cache, ledger, status=False, uninstall=False):
    config = _read_config(path)
    exists = path.exists()
    hooks = config["hooks"]
    changed = False
    registered = []
    for event in EVENTS:
        old = hooks.get(event, [])
        if not isinstance(old, list):
            raise ValueError("invalid event")
        new = [e for e in old if not _managed(e, event)]
        if len(new) < len(old):
            registered.append(event)
        if status:
            continue
        if not uninstall:
            new.append({"command": _command(event, cache)})
        if new != old:
            changed = True
            if new:
                hooks[event] = new
            else:
                del hooks[event]
    if status:
        _check(ledger)
        count = 0
        if ledger.exists():
            with ledger.open("rb") as src:
                count = sum(1 for line in src if line.strip())
        state = "installed" if len(registered) == len(EVENTS) else "partial" if registered else "not installed"
        print(f"Cursor hooks {state} ({path})\nEvents: {', '.join(registered)}\nLedger: {ledger} ({count} events)")
    else:
        if changed:
            mode = stat.S_IMODE(path.stat().st_mode) if exists else 0o600
            atomic_write(path, (json.dumps(config, ensure_ascii=False, indent=2) + "\n").encode(), mode)
        print(f"Cursor hooks {'uninstalled' if uninstall else 'installed'} ({path})")


def _run_hook(event, cache):
    try:
        data = getattr(sys.stdin, "buffer", sys.stdin).read((2 << 20) + 1)
        if isinstance(data, str):
            data = data.encode()
        if 0 < len(data) <= 2 << 20:
            from .paths import default_cache_dir
            root = Path(cache).expanduser().absolute() if cache else default_cache_dir()
            collect(root / "cursor_hook_events.jsonl", json.loads(data), event)
    except Exception:
        pass  # Never block the editor on malformed input or local I/O errors.
    print("{}")
    return 0


def run_hooks_cli(argv):
    # Skip argparse for the two command forms generated by _command.
    if argv[:3] == ["hook", "cursor", "--event"] and len(argv) in (4, 6) and argv[3] in EVENTS:
        if len(argv) == 4:
            return _run_hook(argv[3], None)
        if argv[4] == "--cache-dir" and not argv[5].startswith("-"):
            return _run_hook(argv[3], argv[5])

    import argparse
    from .paths import default_cache_dir
    hook = argv[0] == "hook"
    parser = argparse.ArgumentParser(prog="confluo " + argv[0])
    parser.add_argument("target", choices=["cursor" if hook else "cursor-hooks"])
    parser.add_argument("--cache-dir", type=Path)
    if hook:
        parser.add_argument("--event")
    else:
        parser.add_argument("--hooks-file", type=Path, default=Path.home() / ".cursor/hooks.json")
        group = parser.add_mutually_exclusive_group()
        group.add_argument("--status", action="store_true")
        group.add_argument("--uninstall", action="store_true")
    args = parser.parse_args(argv[1:])
    if hook:
        return _run_hook(args.event, args.cache_dir)
    cache = args.cache_dir.expanduser().absolute() if args.cache_dir else None
    ledger = (cache or default_cache_dir()) / "cursor_hook_events.jsonl"
    try:
        setup(args.hooks_file.expanduser(), cache, ledger, args.status, args.uninstall)
        return 0
    except (OSError, ValueError, RecursionError):
        print("Cannot safely read or update Cursor hooks configuration.", file=sys.stderr)
        return 1
