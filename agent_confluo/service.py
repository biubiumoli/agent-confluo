"""Optional, opt-in OS background service manager for Agent Confluo (off by default).

Zero third-party dependencies — supports:
  - macOS:   ~/Library/LaunchAgents/com.agentconfluo.server.plist (launchctl)
  - Linux:   ~/.config/systemd/user/agent-confluo.service (systemctl --user)
  - Windows: %APPDATA%\\Microsoft\\Windows\\Start Menu\\Programs\\Startup\\agent-confluo.vbs

Security invariants:
  - Strictly loopback bind hosts only (127.0.0.1, localhost, ::1).
  - Deterministic non-zero port (1..65535) required for bookmarkable background services.
  - Rejects control characters and properly escapes XML / systemd / VBScript templates.
  - Never installed automatically; only created when the user explicitly runs `confluo service install`.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
import ipaddress
import json
import os
from pathlib import Path
import plistlib
import re
import shlex
import shutil
import signal
import site
import socket
import subprocess
import tempfile
import sys
import time
from typing import Any
import urllib.request
from xml.parsers.expat import ExpatError
from xml.sax.saxutils import escape as xml_escape

from .parsers.common import is_safe_regular_file
from .server import is_loopback_port_listening


SERVICE_LABEL = "com.agentconfluo.server"
MACOS_PROCESS_NAME = "Agent Confluo"
SYSTEMD_UNIT_NAME = "agent-confluo.service"
WINDOWS_STARTUP_FILENAME = "agent-confluo.vbs"
SERVER_PID_FILENAME = "server.pid.json"
FOREGROUND_PID_FILENAME = "server-fg.pid.json"
MANAGED_SERVICE_PID_FILENAME = "managed_service.pid.json"
MANAGED_SERVICE_ENV_KEY = "AGENT_CONFLUO_MANAGED_SERVICE"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_SERVICE_PORT_SCAN_LIMIT = 50
_WIN_PYTHON_EXE_RE = re.compile(r"^pythonw?(?:\d+(?:\.\d+)*)?(?:\.exe)?$", re.IGNORECASE)
_WIN_PYTHONW_EXE_RE = re.compile(r"^pythonw(?:\d+(?:\.\d+)*)?(?:\.exe)?$", re.IGNORECASE)
_WIN_CONFLUO_EXE_RE = re.compile(r"^(?:agent-confluo|confluo)(?:\.exe|\.cmd|\.bat)?$", re.IGNORECASE)
_WIN_CONFLUO_SCRIPT_RE = re.compile(r"^(?:agent-confluo|confluo)(?:-script\.pyw?|\.pyw?)?$", re.IGNORECASE)
_NON_SERVER_SUBCOMMANDS = frozenset({"service", "cloud", "update", "-h", "--help", "--version"})
_PYTHON_FLAGS_WITH_ARG = frozenset({"-W", "-X"})
# Strictly non-secret directory/config path overrides forwarded to background services.
# Credentials/API tokens are NEVER serialized into service files.
SERVICE_PASSTHROUGH_ENV_KEYS: tuple[str, ...] = (
    "ANTIGRAVITY_HOME",
    "CODEX_HOME",
    "CLAUDE_CONFIG_DIR",
    "PI_CODING_AGENT_DIR",
    "PI_CODING_AGENT_SESSION_DIR",
    "T3CODE_HOME",
    "T3_HOME",
    "AGENT_CONFLUO_CACHE_DIR",
    "AGENT_CONFLUO_THEMES_DIR",
    "AGENT_CONFLUO_CLOUD_CONFIG",
    "AGENT_CONFLUO_CODEX_ZST_DAYS",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
)
_RESERVED_SERVICE_ENV_KEYS = frozenset({"HOME", "PATH", "PYTHONPATH", MANAGED_SERVICE_ENV_KEY})


def _has_control_chars(s: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in s)


def _validate_optional_dir(dir_path: Path | None, flag_name: str) -> str | None:
    if dir_path is None:
        return None
    raw = str(dir_path.expanduser().resolve())
    if _has_control_chars(raw):
        raise ValueError(f"Invalid control character in {flag_name} path.")
    return raw


def collect_service_env_overrides(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Capture user-configured non-secret path overrides from the environment."""
    src = os.environ if environ is None else environ
    out: dict[str, str] = {}
    for key in SERVICE_PASSTHROUGH_ENV_KEYS:
        val = (src.get(key) or "").strip()
        if not val or _has_control_chars(val):
            continue
        out[key] = val
    return out


def validate_service_params(host: str, port: int, themes_dir: Path | None = None) -> tuple[str, int, str | None]:
    clean_host = (host or "").strip()
    if clean_host not in _LOOPBACK_HOSTS:
        raise ValueError(
            f"Refusing non-loopback host {host!r}; background service only supports 127.0.0.1, localhost, or ::1."
        )
    if not isinstance(port, int) or isinstance(port, bool) or not (1 <= port <= 65535):
        raise ValueError(f"Invalid service port {port!r}: expected an integer between 1 and 65535.")
    clean_themes = _validate_optional_dir(themes_dir, "--themes-dir")
    return clean_host, port, clean_themes


def _is_loopback_port_free(host: str, port: int) -> bool:
    bind_host = "127.0.0.1" if host == "localhost" else host
    if is_loopback_port_listening(bind_host, port):
        return False
    family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((bind_host, port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def select_available_service_port(host: str, requested_port: int) -> tuple[int, int | None]:
    """Return `(selected_port, conflict_from_port)` by advancing sequentially if `requested_port` is occupied."""
    if _is_loopback_port_free(host, requested_port):
        return requested_port, None
    end_port = min(65535, requested_port + _SERVICE_PORT_SCAN_LIMIT)
    for cand in range(requested_port + 1, end_port + 1):
        if _is_loopback_port_free(host, cand):
            return cand, requested_port
    bind_host = "127.0.0.1" if host == "localhost" else host
    family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        sock.bind((bind_host, 0))
        return int(sock.getsockname()[1]), requested_port
    finally:
        sock.close()


def build_service_path(base_env_path: str | None = None, home_dir: Path | None = None) -> str:
    home = home_dir if home_dir is not None else Path.home()
    raw_env = base_env_path if base_env_path is not None else os.environ.get("PATH", "")
    parts: list[str] = []
    seen: set[str] = set()
    candidates = [
        str(home / ".local" / "bin"),
        *raw_env.split(os.pathsep),
        "/opt/homebrew/bin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
        "/usr/sbin",
        "/sbin",
    ]
    for item in candidates:
        p = item.strip()
        if not p or _has_control_chars(p) or p in seen:
            continue
        if p.startswith(("/var/folders/", "/tmp/", "/private/tmp/")):
            continue
        seen.add(p)
        parts.append(p)
    return os.pathsep.join(parts)


def resolve_launch_command(
    *,
    host: str,
    port: int,
    themes_dir: str | None = None,
    cache_dir: str | None = None,
    platform_name: str | None = None,
    python_exe: str | None = None,
) -> tuple[list[str], str | None]:
    """Build deterministic argv and optional WorkingDirectory for the background service."""
    plat = platform_name or sys.platform
    exe_path = Path(python_exe or sys.executable).resolve()
    pkg_parent = str(Path(__file__).resolve().parent.parent)

    tail = ["--host", host, "--port", str(port), "--no-open"]
    if cache_dir:
        tail.extend(["--cache-dir", cache_dir])
    if themes_dir:
        tail.extend(["--themes-dir", themes_dir])

    if plat == "win32":
        pythonw = exe_path.with_name("pythonw.exe")
        py_bin = str(pythonw if pythonw.is_file() else exe_path)
        return [py_bin, "-m", "agent_confluo", *tail], pkg_parent

    sibling_cli = exe_path.parent / "confluo"
    if sibling_cli.is_file() and os.access(sibling_cli, os.X_OK):
        return [str(sibling_cli), *tail], None

    return [str(exe_path), "-m", "agent_confluo", *tail], pkg_parent


def macos_plist_path(home_dir: Path | None = None) -> Path:
    home = home_dir if home_dir is not None else Path.home()
    return home / "Library" / "LaunchAgents" / f"{SERVICE_LABEL}.plist"


def macos_log_path(home_dir: Path | None = None) -> Path:
    home = home_dir if home_dir is not None else Path.home()
    return home / "Library" / "Logs" / "agent-confluo.log"


def macos_launcher_dir(home_dir: Path | None = None) -> Path:
    home = home_dir if home_dir is not None else Path.home()
    return home / "Library" / "Application Support" / MACOS_PROCESS_NAME


def build_macos_launcher_pythonpath(pkg_root: str) -> str:
    """Build PYTHONPATH combining `pkg_root` and active venv site-packages (e.g. for `zstandard`)."""
    py_paths: list[str] = [pkg_root]
    try:
        for sp in site.getsitepackages():
            sp_res = str(Path(sp).resolve())
            if sp_res not in py_paths and os.path.isdir(sp_res):
                py_paths.append(sp_res)
    except Exception:
        pass
    return os.pathsep.join(py_paths)


def prepare_macos_named_launcher(
    *,
    python_exe: str | None = None,
    pkg_parent: str | None = None,
    home_dir: Path | None = None,
    env_path: str | None = None,
) -> tuple[Path, str] | None:
    """Create a zero-extra-block APFS clone named 'Agent Confluo' so macOS Activity Monitor
    displays 'Agent Confluo' instead of 'python3.12'. Falls back cleanly to None on failure."""
    real_py = Path(python_exe or sys.executable).resolve()
    if not real_py.is_file():
        return None
    pkg_root = str(Path(pkg_parent).resolve() if pkg_parent else Path(__file__).resolve().parent.parent)
    pythonpath_val = build_macos_launcher_pythonpath(pkg_root)
    home = home_dir if home_dir is not None else Path.home()
    launcher_dir = macos_launcher_dir(home)
    bin_dir = launcher_dir / "bin"
    launcher_bin = bin_dir / MACOS_PROCESS_NAME

    try:
        bin_dir.mkdir(parents=True, exist_ok=True)
        if launcher_bin.exists() or launcher_bin.is_symlink():
            launcher_bin.unlink()
        cp_res = subprocess.run(
            ["cp", "-c", str(real_py), str(launcher_bin)],
            check=False,
            capture_output=True,
        )
        if cp_res.returncode != 0 or not launcher_bin.is_file():
            shutil.copy2(real_py, launcher_bin)
        os.chmod(launcher_bin, 0o755)
        (launcher_dir / "pyvenv.cfg").write_text(
            f"home = {real_py.parent}\ninclude-system-site-packages = false\n",
            encoding="utf-8",
        )
        probe_env = dict(os.environ)
        probe_env["HOME"] = str(home)
        probe_env["PYTHONPATH"] = pythonpath_val
        if env_path:
            probe_env["PATH"] = env_path
        probe = subprocess.run(
            [str(launcher_bin), "-c", "import agent_confluo; print(agent_confluo.__version__)"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
            env=probe_env,
        )
        if probe.returncode == 0 and probe.stdout.strip():
            return launcher_bin, pkg_root
    except Exception:
        pass

    shutil.rmtree(launcher_dir, ignore_errors=True)
    return None


def linux_unit_path(home_dir: Path | None = None, xdg_config_home: str | None = None) -> Path:
    home = home_dir if home_dir is not None else Path.home()
    xdg = xdg_config_home if xdg_config_home is not None else os.environ.get("XDG_CONFIG_HOME", "")
    base = Path(xdg) if xdg and os.path.isabs(xdg) else (home / ".config")
    return base / "systemd" / "user" / SYSTEMD_UNIT_NAME


def windows_startup_path(appdata: str | None = None, home_dir: Path | None = None) -> Path:
    raw = appdata if appdata is not None else os.environ.get("APPDATA", "")
    base = Path(raw) if raw else ((home_dir if home_dir is not None else Path.home()) / "AppData" / "Roaming")
    return base / "Microsoft" / "Windows" / "Start Menu" / "Programs" / "Startup" / WINDOWS_STARTUP_FILENAME


def _pid_state_dir(*, home_dir: Path | None = None) -> Path:
    home = home_dir if home_dir is not None else Path.home()
    return home / ".config" / "agent-confluo"


def managed_service_pid_path(
    *,
    host: str | None = None,
    port: int | None = None,
    home_dir: Path | None = None,
) -> Path:
    """Return the managed background service PID/state file path.

    When `(host, port)` is provided, returns `~/.config/agent-confluo/service-{safe_host}-{port}.pid.json`;
    otherwise returns the managed pointer file `~/.config/agent-confluo/managed_service.pid.json`.
    """
    base_dir = _pid_state_dir(home_dir=home_dir)
    if host is not None and port is not None:
        norm_host = _normalize_loopback_host(host)
        safe_host = re.sub(r"[^a-zA-Z0-9.-]", "_", norm_host)
        return base_dir / f"service-{safe_host}-{int(port)}.pid.json"
    return base_dir / MANAGED_SERVICE_PID_FILENAME


def foreground_pid_path(*, home_dir: Path | None = None) -> Path:
    """Return the foreground CLI PID/state file path (`~/.config/agent-confluo/server-fg.pid.json`)."""
    return _pid_state_dir(home_dir=home_dir) / FOREGROUND_PID_FILENAME


def server_pid_path(
    *,
    home_dir: Path | None = None,
    managed: bool | None = None,
    host: str | None = None,
    port: int | None = None,
) -> Path:
    """Return the runtime PID/state file path (separated for managed services vs foreground CLI)."""
    if home_dir is None:
        env_p = (os.environ.get("AGENT_CONFLUO_PID_FILE") or "").strip()
        if env_p and not _has_control_chars(env_p):
            return Path(env_p).expanduser()
    if managed is True:
        return managed_service_pid_path(host=host, port=port, home_dir=home_dir)
    if managed is False:
        return foreground_pid_path(home_dir=home_dir)
    return _pid_state_dir(home_dir=home_dir) / SERVER_PID_FILENAME


def _write_pid_payload_atomic(path: Path, payload: dict[str, Any], eff_pid: int) -> bool:
    try:
        if path.is_symlink() or path.parent.is_symlink():
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
        tmp = path.with_name(f".{path.name}.{eff_pid}.{time.time_ns()}.tmp")
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
        except Exception:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            return False
        os.replace(tmp, path)
        return True
    except OSError:
        return False


def write_server_pid_file(
    *,
    host: str,
    port: int,
    mode: str = "live",
    version: str = "",
    pid: int | None = None,
    managed: bool | None = None,
    started_at: float | None = None,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
) -> Path | None:
    """Atomically record the running Agent Confluo server PID, managed flag, & loopback endpoint (mode 0600).

    Managed services (`AGENT_CONFLUO_MANAGED_SERVICE=1`) write `service-{safe_host}-{port}.pid.json`
    (and update `managed_service.pid.json`); foreground CLI invocations write ONLY `server-fg.pid.json`
    so they never overwrite or clear managed service PID state.
    """
    clean_host = (host or "").strip()
    if clean_host not in _LOOPBACK_HOSTS or not isinstance(port, int) or isinstance(port, bool) or not (1 <= port <= 65535):
        return None
    eff_pid = os.getpid() if pid is None else int(pid)
    if eff_pid <= 0:
        return None
    eff_managed = (
        ((os.environ.get(MANAGED_SERVICE_ENV_KEY) or "").strip() == "1")
        if managed is None
        else bool(managed)
    )
    eff_started = round(time.time(), 3) if started_at is None else round(float(started_at), 3)
    payload = {
        "pid": eff_pid,
        "host": clean_host,
        "port": port,
        "mode": str(mode or "live"),
        "version": str(version or ""),
        "managed": eff_managed,
        "started_at": eff_started,
        "startedAt": eff_started,
    }
    if pid_path is not None:
        return pid_path if _write_pid_payload_atomic(pid_path, payload, eff_pid) else None
    if home_dir is None:
        env_p = (os.environ.get("AGENT_CONFLUO_PID_FILE") or "").strip()
        if env_p and not _has_control_chars(env_p):
            env_path = Path(env_p).expanduser()
            return env_path if _write_pid_payload_atomic(env_path, payload, eff_pid) else None
    if eff_managed:
        ep_path = managed_service_pid_path(host=clean_host, port=port, home_dir=home_dir)
        ok_ep = _write_pid_payload_atomic(ep_path, payload, eff_pid)
        ptr_path = managed_service_pid_path(home_dir=home_dir)
        _write_pid_payload_atomic(ptr_path, payload, eff_pid)
        return ep_path if ok_ep else None
    fg_path = foreground_pid_path(home_dir=home_dir)
    return fg_path if _write_pid_payload_atomic(fg_path, payload, eff_pid) else None


def _read_single_pid_file(path: Path) -> dict[str, Any] | None:
    """Safely read & validate a single runtime PID/state file (rejects symlinks/non-loopback)."""
    try:
        if path.is_symlink() or not path.is_file():
            return None
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        pid_val = raw.get("pid")
        host_val = str(raw.get("host") or "").strip()
        port_val = raw.get("port")
        if (
            not isinstance(pid_val, int)
            or isinstance(pid_val, bool)
            or pid_val <= 0
            or host_val not in _LOOPBACK_HOSTS
            or not isinstance(port_val, int)
            or isinstance(port_val, bool)
            or not (1 <= port_val <= 65535)
        ):
            return None
        raw_started = raw.get("started_at") if raw.get("started_at") is not None else raw.get("startedAt")
        started_val = float(raw_started or 0.0)
        return {
            "pid": pid_val,
            "host": host_val,
            "port": port_val,
            "mode": str(raw.get("mode") or ""),
            "version": str(raw.get("version") or ""),
            "managed": bool(raw.get("managed", False)),
            "started_at": started_val,
            "startedAt": started_val,
        }
    except Exception:
        return None


def read_server_pid_file(
    *,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
    host: str | None = None,
    port: int | None = None,
    managed_only: bool = False,
    foreground_only: bool = False,
) -> dict[str, Any] | None:
    """Safely read & validate runtime server PID/state files with strict managed vs foreground isolation."""
    if managed_only and foreground_only:
        return None

    norm_host = _normalize_loopback_host(host) if host is not None else None

    def _matches(info: dict[str, Any] | None) -> bool:
        if info is None:
            return False
        if managed_only and info.get("managed") is not True:
            return False
        if foreground_only and info.get("managed") is not False:
            return False
        if norm_host is not None and _normalize_loopback_host(str(info["host"])) != norm_host:
            return False
        if port is not None and int(info["port"]) != int(port):
            return False
        return True

    if pid_path is not None:
        info = _read_single_pid_file(pid_path)
        return info if _matches(info) else None

    if home_dir is None:
        env_p = (os.environ.get("AGENT_CONFLUO_PID_FILE") or "").strip()
        if env_p and not _has_control_chars(env_p):
            info = _read_single_pid_file(Path(env_p).expanduser())
            return info if _matches(info) else None

    state_dir = _pid_state_dir(home_dir=home_dir)
    legacy_path = state_dir / SERVER_PID_FILENAME

    if foreground_only:
        for cand in (foreground_pid_path(home_dir=home_dir), legacy_path):
            info = _read_single_pid_file(cand)
            if _matches(info):
                return info
        return None

    if managed_only:
        candidates: list[Path] = []
        if host is not None and port is not None:
            candidates.append(managed_service_pid_path(host=host, port=port, home_dir=home_dir))
        candidates.append(managed_service_pid_path(home_dir=home_dir))
        for cand in candidates:
            info = _read_single_pid_file(cand)
            if _matches(info):
                return info
        if host is None and port is None and state_dir.is_dir():
            best_info: dict[str, Any] | None = None
            for cand in sorted(state_dir.glob("service-*.pid.json")):
                info = _read_single_pid_file(cand)
                if _matches(info):
                    assert info is not None
                    if best_info is None or float(info.get("started_at") or 0.0) > float(best_info.get("started_at") or 0.0):
                        best_info = info
            if best_info is not None:
                return best_info
        legacy_info = _read_single_pid_file(legacy_path)
        return legacy_info if _matches(legacy_info) else None

    candidates = []
    if host is not None and port is not None:
        candidates.append(managed_service_pid_path(host=host, port=port, home_dir=home_dir))
    candidates.extend(
        [
            managed_service_pid_path(home_dir=home_dir),
            foreground_pid_path(home_dir=home_dir),
            legacy_path,
        ]
    )
    for cand in candidates:
        info = _read_single_pid_file(cand)
        if _matches(info):
            return info
    return None


def _unlink_pid_file_if_matches(
    path: Path,
    expected_pid: int | None,
    *,
    require_managed: bool | None = None,
) -> None:
    try:
        if path.is_symlink() or not path.is_file():
            return
        cur = _read_single_pid_file(path)
        if expected_pid is not None and cur is not None and cur["pid"] != expected_pid:
            return
        if require_managed is not None and cur is not None and bool(cur.get("managed")) is not require_managed:
            return
        path.unlink(missing_ok=True)
    except OSError:
        return


def clear_server_pid_file(
    *,
    expected_pid: int | None = None,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
    managed: bool | None = None,
    host: str | None = None,
    port: int | None = None,
) -> None:
    """Remove runtime PID/state file(s) strictly scoped to managed service vs foreground CLI."""
    if pid_path is not None:
        _unlink_pid_file_if_matches(pid_path, expected_pid)
        return
    if home_dir is None:
        env_p = (os.environ.get("AGENT_CONFLUO_PID_FILE") or "").strip()
        if env_p and not _has_control_chars(env_p):
            _unlink_pid_file_if_matches(Path(env_p).expanduser(), expected_pid)
            return

    state_dir = _pid_state_dir(home_dir=home_dir)
    legacy_path = state_dir / SERVER_PID_FILENAME

    if managed is True:
        if host is not None and port is not None:
            _unlink_pid_file_if_matches(
                managed_service_pid_path(host=host, port=port, home_dir=home_dir),
                expected_pid,
            )
        _unlink_pid_file_if_matches(managed_service_pid_path(home_dir=home_dir), expected_pid)
        if expected_pid is not None:
            _unlink_pid_file_if_matches(legacy_path, expected_pid, require_managed=True)
        return

    if managed is False:
        _unlink_pid_file_if_matches(foreground_pid_path(home_dir=home_dir), expected_pid)
        return

    if expected_pid is not None:
        if host is not None and port is not None:
            _unlink_pid_file_if_matches(
                managed_service_pid_path(host=host, port=port, home_dir=home_dir),
                expected_pid,
            )
        _unlink_pid_file_if_matches(managed_service_pid_path(home_dir=home_dir), expected_pid)
        _unlink_pid_file_if_matches(foreground_pid_path(home_dir=home_dir), expected_pid)
    _unlink_pid_file_if_matches(legacy_path, expected_pid)


def render_macos_plist(
    program_args: list[str],
    *,
    working_dir: str | None,
    log_path: Path,
    home_dir: Path,
    env_path: str,
    pythonpath: str | None = None,
    extra_env: Mapping[str, str] | None = None,
) -> str:
    args_xml = "\n".join(f"    <string>{xml_escape(a)}</string>" for a in program_args)
    wd_block = (
        f"\n  <key>WorkingDirectory</key>\n  <string>{xml_escape(working_dir)}</string>\n"
        if working_dir
        else ""
    )
    log_str = xml_escape(str(log_path))
    home_str = xml_escape(str(home_dir))
    path_str = xml_escape(env_path)
    pypath_block = (
        f"\n    <key>PYTHONPATH</key>\n    <string>{xml_escape(pythonpath)}</string>"
        if pythonpath
        else ""
    )
    extra_blocks: list[str] = []
    if extra_env:
        for k in sorted(extra_env):
            if k in _RESERVED_SERVICE_ENV_KEYS or _has_control_chars(k):
                continue
            v = str(extra_env[k]).strip()
            if not v or _has_control_chars(v):
                continue
            extra_blocks.append(f"\n    <key>{xml_escape(k)}</key>\n    <string>{xml_escape(v)}</string>")
    extra_xml = "".join(extra_blocks)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" '
        '"http://www.apple.com/DTDs/PropertyList-1.0.dtd">\n'
        '<plist version="1.0">\n'
        "<dict>\n"
        "  <key>Label</key>\n"
        f"  <string>{SERVICE_LABEL}</string>\n\n"
        "  <key>ProgramArguments</key>\n"
        "  <array>\n"
        f"{args_xml}\n"
        "  </array>\n"
        f"{wd_block}\n"
        "  <key>EnvironmentVariables</key>\n"
        "  <dict>\n"
        "    <key>HOME</key>\n"
        f"    <string>{home_str}</string>\n"
        "    <key>PATH</key>\n"
        f"    <string>{path_str}</string>\n"
        f"    <key>{MANAGED_SERVICE_ENV_KEY}</key>\n"
        f"    <string>1</string>{pypath_block}{extra_xml}\n"
        "  </dict>\n\n"
        "  <key>RunAtLoad</key>\n"
        "  <true/>\n\n"
        "  <key>KeepAlive</key>\n"
        "  <true/>\n\n"
        "  <key>ProcessType</key>\n"
        "  <string>Interactive</string>\n\n"
        "  <key>StandardOutPath</key>\n"
        f"  <string>{log_str}</string>\n\n"
        "  <key>StandardErrorPath</key>\n"
        f"  <string>{log_str}</string>\n"
        "</dict>\n"
        "</plist>\n"
    )


def _systemd_quote(arg: str) -> str:
    escaped = arg.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
    return f'"{escaped}"'


def render_linux_systemd_unit(
    program_args: list[str],
    *,
    working_dir: str | None,
    env_path: str,
    extra_env: Mapping[str, str] | None = None,
) -> str:
    exec_start = " ".join(_systemd_quote(a) for a in program_args)
    wd_line = f"WorkingDirectory={_systemd_quote(working_dir)}\n" if working_dir else ""
    env_lines = [
        f"Environment={_systemd_quote(f'PATH={env_path}')}\n",
        f"Environment={_systemd_quote(f'{MANAGED_SERVICE_ENV_KEY}=1')}\n",
    ]
    if extra_env:
        for k in sorted(extra_env):
            if k in _RESERVED_SERVICE_ENV_KEYS or _has_control_chars(k):
                continue
            v = str(extra_env[k]).strip()
            if not v or _has_control_chars(v):
                continue
            env_lines.append(f"Environment={_systemd_quote(f'{k}={v}')}\n")
    env_block = "".join(env_lines)
    return (
        "[Unit]\n"
        "Description=Agent Confluo Local Agent Platform Analytics Dashboard (loopback only)\n"
        "After=network.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        f"{wd_line}"
        f"{env_block}"
        f"ExecStart={exec_start}\n"
        "Restart=on-failure\n"
        "RestartSec=3\n\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )


def render_windows_vbs(
    program_args: list[str],
    *,
    working_dir: str | None,
    extra_env: Mapping[str, str] | None = None,
) -> str:
    cmd = subprocess.list2cmdline(program_args)
    vbs_cmd = cmd.replace('"', '""')
    lines = [
        "' Agent Confluo optional background login launcher (loopback only)",
        'Set sh = CreateObject("WScript.Shell")',
        'Set procEnv = sh.Environment("Process")',
        f'procEnv("{MANAGED_SERVICE_ENV_KEY}") = "1"',
    ]
    if extra_env:
        for k in sorted(extra_env):
            if k in _RESERVED_SERVICE_ENV_KEYS or _has_control_chars(k):
                continue
            v = str(extra_env[k]).strip()
            if not v or _has_control_chars(v):
                continue
            vk = k.replace('"', '""')
            vv = v.replace('"', '""')
            lines.append(f'procEnv("{vk}") = "{vv}"')
    if working_dir:
        vbs_wd = working_dir.replace('"', '""')
        lines.append(f'sh.CurrentDirectory = "{vbs_wd}"')
    lines.append(f'sh.Run "{vbs_cmd}", 0, False')
    return "\r\n".join(lines) + "\r\n"


def extract_endpoint_from_argv(argv: list[str]) -> tuple[str, int] | None:
    """Extract `(host, port)` from a service launch argv list."""
    host: str | None = None
    port: int | None = None
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok == "--host" and i + 1 < len(argv):
            host = argv[i + 1].strip()
            i += 2
            continue
        if tok.startswith("--host="):
            host = tok.split("=", 1)[1].strip()
        elif tok == "--port" and i + 1 < len(argv):
            try:
                port = int(argv[i + 1].strip())
            except ValueError:
                port = None
            i += 2
            continue
        elif tok.startswith("--port="):
            try:
                port = int(tok.split("=", 1)[1].strip())
            except ValueError:
                port = None
        i += 1
    if host is None and port is None:
        return None
    eff_host = host if host in _LOOPBACK_HOSTS else "127.0.0.1"
    eff_port = port if (port is not None and 1 <= port <= 65535) else 7890
    return eff_host, eff_port


def read_installed_service_endpoint(
    *,
    platform_name: str | None = None,
    home_dir: Path | None = None,
    xdg_config_home: str | None = None,
    appdata: str | None = None,
) -> tuple[str, int] | None:
    """Read the configured `(host, port)` from an already-installed background service file."""
    plat = platform_name or sys.platform
    try:
        if plat == "darwin":
            plist = macos_plist_path(home_dir)
            if not plist.is_file():
                return None
            parsed = plistlib.loads(plist.read_bytes())
            args = parsed.get("ProgramArguments")
            if isinstance(args, list):
                return extract_endpoint_from_argv([str(x) for x in args])
            return None

        if plat.startswith("linux"):
            unit = linux_unit_path(home_dir, xdg_config_home=xdg_config_home)
            if not unit.is_file():
                return None
            for line in unit.read_text(encoding="utf-8").splitlines():
                s = line.strip()
                if s.startswith("ExecStart="):
                    raw_cmd = s.split("=", 1)[1].strip().replace("%%", "%")
                    return extract_endpoint_from_argv(shlex.split(raw_cmd))
            return None

        if plat == "win32":
            launcher = windows_startup_path(appdata=appdata, home_dir=home_dir)
            if not launcher.is_file():
                return None
            text = launcher.read_text(encoding="utf-8", errors="replace")
            m_host = re.search(r'--host(?:\s+|=)(?:"")?([^\s"]+)', text)
            m_port = re.search(r'--port(?:\s+|=)(?:"")?(\d+)', text)
            if not m_host and not m_port:
                return None
            args_list: list[str] = []
            if m_host:
                args_list.extend(["--host", m_host.group(1)])
            if m_port:
                args_list.extend(["--port", m_port.group(1)])
            return extract_endpoint_from_argv(args_list)
    except Exception:
        return None
    return None


def _split_win_cmdline(cmd: str) -> list[str]:
    """Split a Windows `subprocess.list2cmdline` string into argv tokens preserving backslashes."""
    tokens: list[str] = []
    cur: list[str] = []
    in_quote = False
    i = 0
    n = len(cmd)
    while i < n:
        ch = cmd[i]
        if ch == "\\":
            bs = 0
            while i < n and cmd[i] == "\\":
                bs += 1
                i += 1
            if i < n and cmd[i] == '"':
                cur.append("\\" * (bs // 2))
                if bs % 2 == 1:
                    cur.append('"')
                else:
                    in_quote = not in_quote
                i += 1
            else:
                cur.append("\\" * bs)
        elif ch == '"':
            in_quote = not in_quote
            i += 1
        elif ch.isspace() and not in_quote:
            if cur:
                tokens.append("".join(cur))
                cur = []
            i += 1
        else:
            cur.append(ch)
            i += 1
    if cur:
        tokens.append("".join(cur))
    return tokens


def read_windows_vbs_config(
    *,
    appdata: str | None = None,
    home_dir: Path | None = None,
    launcher_path: Path | None = None,
) -> dict[str, Any] | None:
    """Parse host, port, cache_dir, themes_dir, and allowlisted extra_env from `agent-confluo.vbs`."""
    launcher = launcher_path if launcher_path is not None else windows_startup_path(appdata=appdata, home_dir=home_dir)
    if not launcher.is_file():
        return None
    try:
        text = launcher.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None

    host = "127.0.0.1"
    port = 7890
    cache_dir: str | None = None
    themes_dir: str | None = None
    extra_env: dict[str, str] = {}
    parsed_argv: list[str] = []

    for line in text.splitlines():
        s = line.strip()
        m_env = re.match(r'^procEnv\("((?:[^"]|"")+)"\)\s*=\s*"((?:[^"]|"")+)"$', s)
        if m_env:
            k = m_env.group(1).replace('""', '"').strip()
            v = m_env.group(2).replace('""', '"').strip()
            if k in SERVICE_PASSTHROUGH_ENV_KEYS and v and not _has_control_chars(v):
                extra_env[k] = v
            continue
        m_run = re.match(r'^sh\.Run\s+"((?:[^"]|"")+)"\s*,\s*0\s*,\s*False$', s, re.IGNORECASE)
        if m_run:
            raw_cmd = m_run.group(1).replace('""', '"')
            argv = _split_win_cmdline(raw_cmd)
            parsed_argv = argv
            ep = extract_endpoint_from_argv(argv)
            if ep is not None:
                host, port = ep
            i = 0
            while i < len(argv):
                tok = argv[i]
                if tok == "--cache-dir" and i + 1 < len(argv):
                    cache_dir = argv[i + 1].strip() or None
                    i += 2
                    continue
                if tok.startswith("--cache-dir="):
                    cache_dir = tok.split("=", 1)[1].strip() or None
                elif tok == "--themes-dir" and i + 1 < len(argv):
                    themes_dir = argv[i + 1].strip() or None
                    i += 2
                    continue
                elif tok.startswith("--themes-dir="):
                    themes_dir = tok.split("=", 1)[1].strip() or None
                i += 1

    if host == "127.0.0.1" and port == 7890:
        fallback_ep = read_installed_service_endpoint(platform_name="win32", appdata=appdata, home_dir=home_dir)
        if fallback_ep is not None:
            host, port = fallback_ep

    return {
        "host": host,
        "port": port,
        "cache_dir": cache_dir,
        "themes_dir": themes_dir,
        "extra_env": extra_env,
        "argv": parsed_argv,
    }


def _normalize_loopback_host(host: str) -> str:
    raw = (host or "").strip()
    if raw == "localhost":
        return "127.0.0.1"
    try:
        return str(ipaddress.ip_address(raw))
    except ValueError:
        return raw


def _parse_windows_netstat_endpoint(local_addr: str) -> tuple[str, int] | None:
    """Parse Windows `netstat` Local Address (`127.0.0.1:7890` or `[::1]:7890`) into `(norm_ip, port)`."""
    raw = (local_addr or "").strip()
    if not raw:
        return None
    if raw.startswith("["):
        end = raw.find("]")
        if end < 0 or end + 2 > len(raw) or raw[end + 1] != ":":
            return None
        host_part = raw[1:end]
        port_part = raw[end + 2 :]
    else:
        if ":" not in raw:
            return None
        host_part, port_part = raw.rsplit(":", 1)
    if "%" in host_part:
        host_part = host_part.split("%", 1)[0]
    if not port_part.isdigit():
        return None
    port_num = int(port_part)
    if not (1 <= port_num <= 65535):
        return None
    try:
        norm_ip = str(ipaddress.ip_address(host_part))
    except ValueError:
        return None
    return norm_ip, port_num


def _find_windows_listening_pid(host: str, port: int) -> int | None:
    """Locate the PID owning an exact loopback TCP/TCPv6 LISTENING socket on `(host, port)` via `netstat -ano`."""
    if port <= 0 or port > 65535:
        return None
    bind_host = "127.0.0.1" if host == "localhost" else (host or "").strip()
    if not bind_host:
        return None
    try:
        target_ip = str(ipaddress.ip_address(bind_host))
    except ValueError:
        return None
    proto_arg = "TCPv6" if ":" in bind_host else "TCP"
    creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        proc = subprocess.run(
            ["netstat", "-ano", "-p", proto_arg],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
            creationflags=creation_flags,
        )
        if proc.returncode != 0:
            return None
    except Exception:
        return None

    for line in (proc.stdout or "").splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[0].upper() not in ("TCP", "TCPV6"):
            continue
        parsed_ep = _parse_windows_netstat_endpoint(parts[1])
        if parsed_ep is None:
            continue
        ep_ip, ep_port = parsed_ep
        state = parts[3].upper()
        pid_str = parts[4]
        if state != "LISTENING" or ep_ip != target_ip or ep_port != port:
            continue
        if pid_str.isdigit():
            pid_val = int(pid_str)
            if pid_val > 0:
                return pid_val
    return None


def _is_confluo_server_cmdline(cmdline: str, *, require_managed: bool = False) -> bool:
    """Strictly verify a Windows command line is an Agent Confluo server invocation (never substring matches)."""
    tokens = _split_win_cmdline((cmdline or "").strip())
    if not tokens:
        return False
    exe_base = tokens[0].replace("\\", "/").rsplit("/", 1)[-1].lower()
    server_args: list[str] | None = None
    invocation_kind = ""

    if _WIN_PYTHON_EXE_RE.fullmatch(exe_base):
        i = 1
        while i < len(tokens):
            tok = tokens[i]
            if tok == "-c" or tok.startswith("-c"):
                return False
            if tok == "-m" and i + 1 < len(tokens):
                if tokens[i + 1] == "agent_confluo":
                    invocation_kind = "module"
                    server_args = tokens[i + 2 :]
                    break
                return False
            if tok == "-magent_confluo":
                invocation_kind = "module"
                server_args = tokens[i + 1 :]
                break
            if tok.startswith("-"):
                if tok in _PYTHON_FLAGS_WITH_ARG:
                    i += 2
                elif tok.startswith(("-W", "-X")) or (len(tok) > 1 and set(tok[1:]).issubset(set("bBEdhiIOqRsSuvVP"))):
                    i += 1
                else:
                    return False
                continue
            script_base = tok.replace("\\", "/").rsplit("/", 1)[-1].lower()
            if _WIN_CONFLUO_SCRIPT_RE.fullmatch(script_base):
                invocation_kind = "agent-confluo" if script_base.startswith("agent-confluo") else "confluo"
                server_args = tokens[i + 1 :]
                break
            return False
    elif _WIN_CONFLUO_EXE_RE.fullmatch(exe_base):
        invocation_kind = "agent-confluo" if exe_base.startswith("agent-confluo") else "confluo"
        server_args = tokens[1:]
    else:
        return False

    if server_args is None:
        return False
    if server_args and server_args[0].lower() in _NON_SERVER_SUBCOMMANDS:
        return False
    if any(t in ("-h", "--help", "--version") for t in server_args):
        return False

    has_host = any(t == "--host" or t.startswith("--host=") for t in server_args)
    has_port = any(t == "--port" or t.startswith("--port=") for t in server_args)
    has_no_open = "--no-open" in server_args
    has_server_flag = has_host or has_port or has_no_open

    if require_managed:
        is_pythonw = bool(_WIN_PYTHONW_EXE_RE.fullmatch(exe_base))
        return invocation_kind == "module" and is_pythonw and has_host and has_port and has_no_open
    if invocation_kind in ("module", "agent-confluo"):
        return True
    return has_server_flag


def _query_windows_process_info(pid: int) -> tuple[str | None, float | None]:
    """Query `(CommandLine, creation_unix_ts)` for `pid` on Windows (`(None, None)` if unreadable)."""
    if pid <= 0 or pid == os.getpid():
        return "", None
    creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    ps_script = (
        f"$p = Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}'; "
        "if ($p) { "
        "$ts = if ($p.CreationDate) { ([DateTimeOffset]$p.CreationDate).ToUnixTimeSeconds() } else { 0 }; "
        "@{ cmd = $p.CommandLine; created = $ts } | ConvertTo-Json -Compress "
        "}"
    )
    ps_cmd = [
        "powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        ps_script,
    ]
    try:
        proc = subprocess.run(
            ps_cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
            creationflags=creation_flags,
        )
        if proc.returncode == 0:
            raw = (proc.stdout or "").strip()
            if not raw:
                return "", None
            if raw.startswith("{"):
                try:
                    parsed = json.loads(raw)
                    if isinstance(parsed, dict):
                        cmd = str(parsed.get("cmd") or "").strip()
                        created_raw = parsed.get("created")
                        created_ts = float(created_raw) if isinstance(created_raw, (int, float)) and created_raw > 0 else None
                        return cmd, created_ts
                except Exception:
                    pass
            return raw, None
    except Exception:
        pass
    return None, None


def _is_windows_confluo_process(pid: int, *, require_managed: bool = False) -> bool | None:
    """Strictly verify `pid` is a running Agent Confluo server process on Windows (True/False, or None if unreadable)."""
    if pid <= 0 or pid == os.getpid():
        return False
    cmdline, _ = _query_windows_process_info(pid)
    if cmdline is None:
        return None
    if not cmdline:
        return False
    return _is_confluo_server_cmdline(cmdline, require_managed=require_managed)


def _is_legacy_pid_file_without_managed(
    *,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
) -> bool:
    path = pid_path if pid_path is not None else server_pid_path(home_dir=home_dir)
    try:
        if path.is_symlink() or not path.is_file():
            return False
        raw = json.loads(path.read_text(encoding="utf-8"))
        return isinstance(raw, dict) and ("managed" not in raw)
    except Exception:
        return False


def _terminate_windows_pid(pid: int) -> bool:
    """Safely terminate a verified Windows Agent Confluo server PID."""
    if pid <= 0 or pid == os.getpid():
        return False
    creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        proc = subprocess.run(
            ["taskkill", "/PID", str(int(pid)), "/T", "/F"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
            creationflags=creation_flags,
        )
        if proc.returncode == 0:
            return True
    except Exception:
        pass
    try:
        os.kill(int(pid), signal.SIGTERM)
        return True
    except OSError:
        return False


def _query_windows_parent_pid(pid: int) -> int | None:
    """Query `ParentProcessId` for `pid` on Windows via CIM, or None if unavailable."""
    if pid <= 0:
        return None
    creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    ps_script = (
        f"$p = Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}'; "
        "if ($p) { $p.ParentProcessId }"
    )
    try:
        proc = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", ps_script],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
            creationflags=creation_flags,
        )
        if proc.returncode == 0:
            raw = (proc.stdout or "").strip()
            if raw.isdigit():
                val = int(raw)
                return val if val > 0 else None
    except Exception:
        pass
    return None


def _is_windows_child_process(child_pid: int, ancestor_pid: int, *, max_depth: int = 4) -> bool:
    """Return True if `child_pid` has `ancestor_pid` as an ancestor within `max_depth` hops."""
    if child_pid <= 0 or ancestor_pid <= 0 or child_pid == ancestor_pid:
        return False
    cur = child_pid
    seen: set[int] = {cur}
    for _ in range(max_depth):
        ppid = _query_windows_parent_pid(cur)
        if ppid is None:
            return False
        if ppid == ancestor_pid:
            return True
        if ppid in seen:
            return False
        seen.add(ppid)
        cur = ppid
    return False


def _matches_installed_windows_vbs_fallback(pid: int, *, home_dir: Path | None = None) -> bool:
    """Allow exact VBS-configured `python.exe` fallback ONLY when VBS itself does not use `pythonw`."""
    vbs_cfg = read_windows_vbs_config(home_dir=home_dir)
    if not vbs_cfg:
        return False
    vbs_argv = vbs_cfg.get("argv")
    if not isinstance(vbs_argv, list) or len(vbs_argv) < 3:
        return False
    vbs_exe_base = str(vbs_argv[0]).replace("\\", "/").rsplit("/", 1)[-1].lower()
    if _WIN_PYTHONW_EXE_RE.fullmatch(vbs_exe_base):
        return False
    cmdline, _ = _query_windows_process_info(pid)
    if not cmdline:
        return False
    tokens = _split_win_cmdline(cmdline.strip())
    if len(tokens) != len(vbs_argv):
        return False
    if tokens[0].replace("\\", "/").lower() != str(vbs_argv[0]).replace("\\", "/").lower():
        return False
    return tokens[1:] == [str(a) for a in vbs_argv[1:]] and _is_confluo_server_cmdline(cmdline, require_managed=False)


def _verify_windows_launched_service(
    *,
    host: str,
    port: int,
    proc: Any,
    old_pid: int | None = None,
    launch_ts: float = 0.0,
    prev_pid_info: dict[str, Any] | None = None,
    is_wrapper: bool = False,
    home_dir: Path | None = None,
) -> tuple[bool, int | None, str]:
    """Strictly verify a newly spawned Windows managed service is alive, healthy, and owns `(host, port)`."""
    if not is_wrapper:
        rc_early = proc.poll()
        if rc_early is not None:
            return False, None, f"process exited with code {rc_early}"

    healthy = _wait_health(host, port)
    if not is_wrapper:
        rc_child = proc.poll()
        if rc_child is not None:
            return False, None, f"process exited with code {rc_child}"

    if not healthy:
        return False, None, "health check failed"

    new_listen_pid = _find_windows_listening_pid(host, port)
    if new_listen_pid is None or new_listen_pid <= 0:
        return False, None, "could not verify listening PID"
    if old_pid is not None and new_listen_pid == old_pid:
        return False, new_listen_pid, f"port is still owned by previous process pid={old_pid}"

    if _is_windows_confluo_process(new_listen_pid) is not True:
        return False, new_listen_pid, f"listening PID {new_listen_pid} is not a verified Agent Confluo server"

    proc_pid = getattr(proc, "pid", None)
    direct_match = (
        not is_wrapper
        and isinstance(proc_pid, int)
        and not isinstance(proc_pid, bool)
        and proc_pid > 0
        and new_listen_pid == proc_pid
    )

    managed_pid_info = read_server_pid_file(
        host=host,
        port=port,
        home_dir=home_dir,
        managed_only=True,
    )
    pid_file_match = False
    if managed_pid_info is not None and managed_pid_info.get("managed") is True:
        file_pid = int(managed_pid_info["pid"])
        file_started = float(managed_pid_info.get("started_at") or managed_pid_info.get("startedAt") or 0.0)
        prev_pid = int(prev_pid_info["pid"]) if prev_pid_info is not None else None
        prev_started = (
            float(prev_pid_info.get("started_at") or prev_pid_info.get("startedAt") or 0.0)
            if prev_pid_info is not None
            else 0.0
        )
        is_fresh = (
            (launch_ts <= 0.0 or file_started <= 0.0 or file_started >= launch_ts - 2.0)
            and (prev_pid_info is None or file_pid != prev_pid or file_started > prev_started)
        )
        if file_pid == new_listen_pid and (old_pid is None or file_pid != old_pid) and is_fresh:
            pid_file_match = True

    child_match = False
    if (
        not direct_match
        and isinstance(proc_pid, int)
        and not isinstance(proc_pid, bool)
        and proc_pid > 0
    ):
        child_match = _is_windows_child_process(new_listen_pid, proc_pid)

    owner_ok = bool(child_match or pid_file_match) if is_wrapper else bool(direct_match or child_match)
    if not owner_ok:
        return (
            False,
            new_listen_pid,
            f"listening PID {new_listen_pid} does not match newly launched service",
        )

    if not is_wrapper:
        rc_final = proc.poll()
        if rc_final is not None:
            return False, new_listen_pid, f"process exited with code {rc_final}"

    return True, new_listen_pid, ""


def _stop_windows_managed_service(
    *,
    host: str | None = None,
    port: int | None = None,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
    allow_endpoint_fallback: bool = True,
) -> tuple[bool, int | None]:
    """Stop any verified running Agent Confluo managed server on Windows and confirm port release.

    Never kills unverified or unrelated PIDs, and never kills an explicitly unmanaged foreground CLI.
    Returns `(stopped_and_released, target_pid)`.
    """
    installed_ep = read_installed_service_endpoint(platform_name="win32", home_dir=home_dir)
    lookup_host = host or (installed_ep[0] if installed_ep else None)
    lookup_port = port or (installed_ep[1] if installed_ep else None)
    pid_info = read_server_pid_file(
        pid_path=pid_path,
        home_dir=home_dir,
        host=lookup_host,
        port=lookup_port,
        managed_only=True,
    )
    if pid_info is None and lookup_host is None and lookup_port is None:
        pid_info = read_server_pid_file(pid_path=pid_path, home_dir=home_dir, managed_only=True)
    fg_info = read_server_pid_file(home_dir=home_dir, foreground_only=True) if pid_path is None else None
    eff_host = host or (installed_ep[0] if installed_ep else (pid_info["host"] if pid_info else "127.0.0.1"))
    eff_port = port or (installed_ep[1] if installed_ep else (pid_info["port"] if pid_info else 7890))
    eff_norm_host = _normalize_loopback_host(eff_host)

    # 1. Primary path: strictly managed PID file + verified managed Confluo server identity
    #    AND exact listening endpoint ownership (plus optional start-time consistency check).
    rejected_pids: set[int] = set()
    if pid_info is not None:
        cand_pid = int(pid_info["pid"])
        cand_host = str(pid_info["host"])
        cand_port = int(pid_info["port"])
        cand_managed = bool(pid_info.get("managed", False))
        cand_started = float(pid_info.get("started_at") or pid_info.get("startedAt") or 0.0)
        same_target = (port is None) or (
            cand_port == eff_port and _normalize_loopback_host(cand_host) == eff_norm_host
        )
        is_recorded_fg = fg_info is not None and int(fg_info["pid"]) == cand_pid
        if same_target and cand_pid != os.getpid() and cand_managed and not is_recorded_fg:
            listen_pid_primary = _find_windows_listening_pid(cand_host, cand_port)
            owns_endpoint = listen_pid_primary == cand_pid
            verified = _is_windows_confluo_process(cand_pid, require_managed=True)
            if verified is False and pid_path is None and _matches_installed_windows_vbs_fallback(cand_pid, home_dir=home_dir):
                verified = True
            if verified is True and owns_endpoint:
                started_ok = True
                if cand_started > 0.0:
                    _, created_ts = _query_windows_process_info(cand_pid)
                    if created_ts is not None and abs(created_ts - cand_started) > 120.0:
                        started_ok = False
                if not started_ok:
                    # Explicit creation-time mismatch (likely PID reuse): refuse to kill and
                    # prevent endpoint fallback from re-accepting this same PID.
                    rejected_pids.add(cand_pid)
                    return False, cand_pid
                stopped = _terminate_windows_pid(cand_pid)
                if not stopped:
                    return False, cand_pid
                released = _wait_port_released(cand_host, cand_port, attempts=20)
                if released:
                    clear_server_pid_file(
                        expected_pid=cand_pid,
                        pid_path=pid_path,
                        home_dir=home_dir,
                        managed=True,
                        host=cand_host,
                        port=cand_port,
                    )
                    return True, cand_pid
                return False, cand_pid
            if owns_endpoint:
                # Managed PID is still actively listening on the managed endpoint, but identity
                # could not be verified safely (e.g. python.exe without VBS or unreadable CIM):
                # refuse to kill an unverified PID, preserve PID file, and report failure.
                rejected_pids.add(cand_pid)
                return False, cand_pid
            if (
                not allow_endpoint_fallback
                and listen_pid_primary is not None
                and listen_pid_primary != os.getpid()
                and not (fg_info is not None and int(fg_info["pid"]) == listen_pid_primary)
                and _probe_health(cand_host, cand_port)
            ):
                return False, listen_pid_primary

    # 2. Legacy fallback (only when an installed VBS launcher exists / fallback enabled):
    #    confirm `/api/health` + exact listening PID + not foreground + strict managed Confluo command line.
    if allow_endpoint_fallback and _probe_health(eff_host, eff_port):
        listen_pid = _find_windows_listening_pid(eff_host, eff_port)
        if listen_pid is not None and listen_pid != os.getpid():
            if listen_pid in rejected_pids:
                return False, listen_pid
            if fg_info is not None and int(fg_info["pid"]) == listen_pid:
                # Explicitly recorded as an unmanaged foreground CLI — refuse to terminate it!
                return False, None
            if pid_path is None:
                legacy_info = _read_single_pid_file(_pid_state_dir(home_dir=home_dir) / SERVER_PID_FILENAME)
                if (
                    legacy_info is not None
                    and int(legacy_info["pid"]) == listen_pid
                    and legacy_info.get("managed") is False
                    and not _is_legacy_pid_file_without_managed(home_dir=home_dir)
                ):
                    return False, None
            verified = _is_windows_confluo_process(listen_pid, require_managed=True)
            if verified is True:
                stopped = _terminate_windows_pid(listen_pid)
                if not stopped:
                    return False, listen_pid
                released = _wait_port_released(eff_host, eff_port, attempts=20)
                if released:
                    clear_server_pid_file(
                        expected_pid=listen_pid,
                        pid_path=pid_path,
                        home_dir=home_dir,
                        managed=True,
                        host=eff_host,
                        port=eff_port,
                    )
                    return True, listen_pid
                return False, listen_pid

    return False, None


def _probe_health(host: str, port: int, timeout: float = 0.6) -> bool:
    host_disp = f"[{host}]" if ":" in host else host
    url = f"http://{host_disp}:{port}/api/health"
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url, timeout=timeout) as resp:
            if resp.status != 200:
                return False
            data = json.loads(resp.read(4096).decode("utf-8", "replace"))
            return isinstance(data, dict) and data.get("ok") is True and "version" in data
    except Exception:
        return False


def _wait_health(host: str, port: int, attempts: int = 18) -> bool:
    for _ in range(attempts):
        if _probe_health(host, port, timeout=0.4):
            return True
        time.sleep(0.2)
    return False


def _format_url(host: str, port: int) -> str:
    host_disp = f"[{host}]" if ":" in host else host
    return f"http://{host_disp}:{port}"


def _wait_port_released(host: str, port: int, attempts: int = 12) -> bool:
    """Wait until `(host, port)` becomes free, returning True if released and False if still occupied."""
    for idx in range(max(1, attempts)):
        if _is_loopback_port_free(host, port):
            return True
        if idx + 1 < attempts:
            time.sleep(0.15)
    return _is_loopback_port_free(host, port)


def _service_hooks(path: Path, cache_dir: Path | None, *, uninstall: bool) -> int:
    from . import cursor_hooks
    from .cache import default_cache_dir

    try:
        cache = cache_dir.expanduser().absolute() if cache_dir is not None else None
        ledger = (cache or default_cache_dir()) / "cursor_hook_events.jsonl"
        cursor_hooks.setup(path, cache, ledger, status=False, uninstall=uninstall)
    except (OSError, ValueError, RecursionError):
        action = "uninstalled" if uninstall else "installed"
        print(f"[Agent Confluo] Warning: Service {action}, but could not update Cursor hooks in {path}.",
              file=sys.stderr)
        return 1
    return 0


def install_service(
    *,
    host: str = "127.0.0.1",
    port: int = 7890,
    themes_dir: Path | None = None,
    cache_dir: Path | None = None,
    with_cursor_hooks: bool = False,
    hooks_file: Path | None = None,
) -> int:
    rc = _install_service(host=host, port=port, themes_dir=themes_dir, cache_dir=cache_dir)
    if rc or not with_cursor_hooks:
        return rc
    path = hooks_file.expanduser() if hooks_file else Path.home() / ".cursor/hooks.json"
    return _service_hooks(path, cache_dir, uninstall=False)


def _install_service(
    *,
    host: str = "127.0.0.1",
    port: int = 7890,
    themes_dir: Path | None = None,
    cache_dir: Path | None = None,
) -> int:
    clean_host, requested_port, clean_themes = validate_service_params(host, port, themes_dir)
    clean_cache = _validate_optional_dir(cache_dir, "--cache-dir")
    extra_env = collect_service_env_overrides()
    if clean_cache is not None:
        extra_env["AGENT_CONFLUO_CACHE_DIR"] = clean_cache
    if clean_themes is not None:
        extra_env["AGENT_CONFLUO_THEMES_DIR"] = clean_themes

    def _pick_port() -> int:
        selected, conflict_from = select_available_service_port(clean_host, requested_port)
        if conflict_from is not None:
            print(
                f"[Agent Confluo] Port {conflict_from} is already in use; "
                f"automatically switched background service to free port {selected}.",
                flush=True,
            )
        return selected

    if sys.platform == "darwin":
        home = Path.home()
        plist = macos_plist_path(home)
        log_path = macos_log_path(home)
        env_path = build_service_path(home_dir=home)
        plist.parent.mkdir(parents=True, exist_ok=True)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        uid = os.getuid()
        domain = f"gui/{uid}"
        target = f"{domain}/{SERVICE_LABEL}"
        # Stop any existing Confluo service first so reinstalling on the same port never falsely detects self-conflict.
        subprocess.run(["launchctl", "bootout", target], check=False, capture_output=True)
        for _ in range(15):
            chk = subprocess.run(["launchctl", "print", target], check=False, capture_output=True)
            if chk.returncode != 0:
                break
            time.sleep(0.15)
        if plist.exists():
            _wait_port_released(clean_host, requested_port)

        clean_port = _pick_port()
        url = _format_url(clean_host, clean_port)
        argv, wd = resolve_launch_command(
            host=clean_host,
            port=clean_port,
            themes_dir=clean_themes,
            cache_dir=clean_cache,
        )
        pythonpath: str | None = None
        named = prepare_macos_named_launcher(home_dir=home, env_path=env_path)
        if named is not None:
            launcher_bin, pkg_root = named
            tail = ["--host", clean_host, "--port", str(clean_port), "--no-open"]
            if clean_cache:
                tail.extend(["--cache-dir", clean_cache])
            if clean_themes:
                tail.extend(["--themes-dir", clean_themes])
            argv = [str(launcher_bin), "-m", "agent_confluo", *tail]
            wd = pkg_root
            pythonpath = build_macos_launcher_pythonpath(pkg_root)
        content = render_macos_plist(
            argv,
            working_dir=wd,
            log_path=log_path,
            home_dir=home,
            env_path=env_path,
            pythonpath=pythonpath,
            extra_env=extra_env,
        )
        plist.write_text(content, encoding="utf-8")
        subprocess.run(["launchctl", "enable", target], check=False, capture_output=True)
        boot = None
        for attempt in range(4):
            boot = subprocess.run(
                ["launchctl", "bootstrap", domain, str(plist)],
                check=False,
                capture_output=True,
                text=True,
            )
            if boot.returncode == 0:
                break
            time.sleep(0.35 * (attempt + 1))
        if boot is None or boot.returncode != 0:
            err = ((boot.stderr or boot.stdout) if boot is not None else "").strip()
            print(f"[Agent Confluo] Wrote {plist}, but launchctl bootstrap failed: {err}", file=sys.stderr)
            return 1
        subprocess.run(["launchctl", "kickstart", "-k", target], check=False, capture_output=True)
        healthy = _wait_health(clean_host, clean_port)
        print(f"[Agent Confluo] Installed macOS LaunchAgent: {plist}")
        if named is not None:
            print(f"[Agent Confluo] Process name: {MACOS_PROCESS_NAME} (Activity Monitor)")
        if extra_env:
            print(f"[Agent Confluo] Preserved path overrides: {', '.join(sorted(extra_env))}")
        print(f"[Agent Confluo] Dashboard URL: {url} ({'LIVE' if healthy else 'starting...'})")
        print(f"[Agent Confluo] Logs: {log_path}")
        print("[Agent Confluo] Remove anytime with: confluo service uninstall")
        return 0

    if sys.platform.startswith("linux"):
        home = Path.home()
        unit = linux_unit_path(home)
        unit.parent.mkdir(parents=True, exist_ok=True)
        if unit.exists() and shutil.which("systemctl"):
            subprocess.run(["systemctl", "--user", "stop", SYSTEMD_UNIT_NAME], check=False, capture_output=True)
            _wait_port_released(clean_host, requested_port)
        clean_port = _pick_port()
        url = _format_url(clean_host, clean_port)
        argv, wd = resolve_launch_command(
            host=clean_host,
            port=clean_port,
            themes_dir=clean_themes,
            cache_dir=clean_cache,
        )
        content = render_linux_systemd_unit(
            argv,
            working_dir=wd,
            env_path=build_service_path(home_dir=home),
            extra_env=extra_env,
        )
        unit.write_text(content, encoding="utf-8")
        if shutil.which("systemctl"):
            subprocess.run(["systemctl", "--user", "daemon-reload"], check=False, capture_output=True)
            en = subprocess.run(
                ["systemctl", "--user", "enable", "--now", SYSTEMD_UNIT_NAME],
                check=False,
                capture_output=True,
                text=True,
            )
            if en.returncode == 0:
                healthy = _wait_health(clean_host, clean_port)
                print(f"[Agent Confluo] Installed systemd user service: {unit}")
                if extra_env:
                    print(f"[Agent Confluo] Preserved path overrides: {', '.join(sorted(extra_env))}")
                print(f"[Agent Confluo] Dashboard URL: {url} ({'LIVE' if healthy else 'starting...'})")
                print("[Agent Confluo] Remove anytime with: confluo service uninstall")
                return 0
            err = (en.stderr or en.stdout or "").strip()
            print(f"[Agent Confluo] Wrote {unit}, but `systemctl --user` could not start it: {err}", file=sys.stderr)
            print("[Agent Confluo] If you are inside WSL or a container without systemd, run `confluo` directly.", file=sys.stderr)
            return 1
        print(f"[Agent Confluo] Wrote {unit} (systemctl not found; start manually with `confluo`).")
        return 0

    if sys.platform == "win32":
        launcher = windows_startup_path()
        launcher.parent.mkdir(parents=True, exist_ok=True)
        existing_ep = read_installed_service_endpoint(platform_name="win32") if launcher.exists() else None
        stopped_pid: int | None = None
        if existing_ep is not None:
            stopped, stopped_pid = _stop_windows_managed_service(
                host=existing_ep[0],
                port=existing_ep[1],
                allow_endpoint_fallback=True,
            )
            released = _wait_port_released(existing_ep[0], existing_ep[1], attempts=20)
            if (stopped_pid is not None and not stopped) or not released:
                print(
                    f"[Agent Confluo] Failed to stop existing Windows background server on "
                    f"{existing_ep[0]}:{existing_ep[1]} (port still occupied); aborting reinstall.",
                    file=sys.stderr,
                )
                return 1
        clean_port = _pick_port()
        url = _format_url(clean_host, clean_port)
        argv, wd = resolve_launch_command(
            host=clean_host,
            port=clean_port,
            themes_dir=clean_themes,
            cache_dir=clean_cache,
        )
        launcher.write_text(render_windows_vbs(argv, working_dir=wd, extra_env=extra_env), encoding="utf-8")
        prev_pid_info = read_server_pid_file(host=clean_host, port=clean_port, managed_only=True)
        launch_ts = time.time()
        creation_flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        try:
            proc_env = dict(os.environ)
            proc_env.update(extra_env)
            proc_env[MANAGED_SERVICE_ENV_KEY] = "1"
            proc = subprocess.Popen(
                argv,
                cwd=wd,
                env=proc_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=creation_flags,
            )
        except OSError as exc:
            print(f"[Agent Confluo] Wrote {launcher}, but could not start background process now: {exc}", file=sys.stderr)
            return 1
        exe_name = Path(argv[0]).name.lower() if argv else ""
        is_wrapper = exe_name in ("wscript.exe", "cscript.exe", "wscript", "cscript")
        verified_ok, _new_pid, fail_detail = _verify_windows_launched_service(
            host=clean_host,
            port=clean_port,
            proc=proc,
            old_pid=stopped_pid,
            launch_ts=launch_ts,
            prev_pid_info=prev_pid_info,
            is_wrapper=is_wrapper,
        )
        if not verified_ok:
            detail = f" ({fail_detail})" if fail_detail else ""
            print(
                f"[Agent Confluo] Wrote {launcher}, but background server failed verification at {url}{detail}.",
                file=sys.stderr,
            )
            return 1
        print(f"[Agent Confluo] Installed Windows Startup launcher: {launcher}")
        if extra_env:
            print(f"[Agent Confluo] Preserved path overrides: {', '.join(sorted(extra_env))}")
        print(f"[Agent Confluo] Dashboard URL: {url} (LIVE)")
        print("[Agent Confluo] Remove anytime with: confluo service uninstall")
        return 0

    print(f"[Agent Confluo] Background service installation is not supported on platform {sys.platform!r}.", file=sys.stderr)
    return 1


def uninstall_service(*, remove_cursor_hooks: bool = False, hooks_file: Path | None = None) -> int:
    from . import cursor_hooks

    rc = _uninstall_service()
    if rc:
        return rc
    path = hooks_file.expanduser() if hooks_file else Path.home() / ".cursor/hooks.json"
    if cursor_hooks.hooks_state(path) != "not_installed":
        if remove_cursor_hooks:
            return _service_hooks(path, None, uninstall=True)
        print(f"[Agent Confluo] Note: Cursor hooks are still registered in {path}. "
              "Run 'confluo setup cursor-hooks --uninstall' to remove them.")
    return 0


def _uninstall_service() -> int:
    if sys.platform == "darwin":
        plist = macos_plist_path()
        launcher_dir = macos_launcher_dir()
        uid = os.getuid()
        subprocess.run(["launchctl", "bootout", f"gui/{uid}/{SERVICE_LABEL}"], check=False, capture_output=True)
        existed = plist.exists()
        if existed:
            plist.unlink()
        if launcher_dir.exists():
            shutil.rmtree(launcher_dir, ignore_errors=True)
        print(
            f"[Agent Confluo] Uninstalled macOS LaunchAgent ({plist})."
            if existed
            else "[Agent Confluo] macOS LaunchAgent was not installed (stopped if running)."
        )
        return 0

    if sys.platform.startswith("linux"):
        unit = linux_unit_path()
        if shutil.which("systemctl"):
            subprocess.run(["systemctl", "--user", "disable", "--now", SYSTEMD_UNIT_NAME], check=False, capture_output=True)
        existed = unit.exists()
        if existed:
            unit.unlink()
        if shutil.which("systemctl"):
            subprocess.run(["systemctl", "--user", "daemon-reload"], check=False, capture_output=True)
        print(
            f"[Agent Confluo] Uninstalled systemd user service ({unit})."
            if existed
            else "[Agent Confluo] systemd user service was not installed."
        )
        return 0

    if sys.platform == "win32":
        launcher = windows_startup_path()
        existed = launcher.exists()
        existing_ep = read_installed_service_endpoint(platform_name="win32") if existed else None
        stopped = False
        stopped_pid: int | None = None
        if existed:
            stopped, stopped_pid = _stop_windows_managed_service(
                host=existing_ep[0] if existing_ep else None,
                port=existing_ep[1] if existing_ep else None,
                allow_endpoint_fallback=True,
            )
            launcher.unlink()
        else:
            # No installed launcher: ONLY stop a server if a managed service PID file explicitly
            # proves it was launched as a managed service — NEVER touch an unrelated foreground CLI!
            pid_info = read_server_pid_file(managed_only=True)
            if pid_info is not None and pid_info.get("managed") is True:
                stopped, stopped_pid = _stop_windows_managed_service(
                    host=str(pid_info["host"]),
                    port=int(pid_info["port"]),
                    allow_endpoint_fallback=False,
                )
        stop_failed = stopped_pid is not None and not stopped
        if stop_failed:
            if existed:
                print(
                    f"[Agent Confluo] Removed Windows Startup launcher ({launcher}), "
                    f"but failed to stop background server (pid={stopped_pid}).",
                    file=sys.stderr,
                )
            else:
                print(
                    f"[Agent Confluo] Windows Startup launcher was not installed, "
                    f"but failed to stop active background server (pid={stopped_pid}).",
                    file=sys.stderr,
                )
            return 1
        if stopped and existed:
            print(
                f"[Agent Confluo] Stopped background server (pid={stopped_pid}) and removed Windows Startup launcher ({launcher})."
            )
        elif stopped:
            print(
                f"[Agent Confluo] Stopped background server (pid={stopped_pid}); Windows Startup launcher was not installed."
            )
        elif existed:
            print(f"[Agent Confluo] Removed Windows Startup launcher ({launcher}).")
        else:
            print("[Agent Confluo] Windows Startup launcher was not installed.")
        return 0

    print(f"[Agent Confluo] Unsupported platform {sys.platform!r}.", file=sys.stderr)
    return 1


def is_service_installed(
    *,
    platform_name: str | None = None,
    home_dir: Path | None = None,
    xdg_config_home: str | None = None,
    appdata: str | None = None,
) -> bool:
    """Return True if the optional Agent Confluo background service file exists on this OS."""
    plat = platform_name or sys.platform
    if plat == "darwin":
        return macos_plist_path(home_dir).is_file()
    if plat.startswith("linux"):
        return linux_unit_path(home_dir, xdg_config_home=xdg_config_home).is_file()
    if plat == "win32":
        return windows_startup_path(appdata=appdata, home_dir=home_dir).is_file()
    return False


def migrate_macos_plist_process_type(plist_path: Path | None = None) -> bool:
    """Upgrade the generated LaunchAgent XML in place, preserving its permissions."""
    path = macos_plist_path() if plist_path is None else plist_path
    if not is_safe_regular_file(path):
        return False
    try:
        original = path.read_bytes()
        parsed = plistlib.loads(original)
    except (OSError, ValueError, ExpatError):
        return False
    if not isinstance(parsed, dict) or parsed.get("ProcessType") != "Background":
        return False
    updated = re.sub(
        rb"(<key>ProcessType</key>\s*<string>)Background(</string>)",
        rb"\g<1>Interactive\2",
        original,
        count=1,
    )
    if updated == original:
        return False
    mode = path.stat().st_mode & 0o7777
    temp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
            temp_path = Path(temp.name)
            temp.write(updated)
        temp_path.chmod(mode)
        os.replace(temp_path, path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    return True


def restart_service() -> int:
    if sys.platform == "darwin":
        plist = macos_plist_path()
        if not plist.exists():
            print("[Agent Confluo] Service is not installed. Run `confluo service install` first.", file=sys.stderr)
            return 1
        domain = f"gui/{os.getuid()}"
        target = f"{domain}/{SERVICE_LABEL}"
        migrated = migrate_macos_plist_process_type(plist)
        if migrated:
            print("[Agent Confluo] Upgraded macOS LaunchAgent ProcessType to Interactive.")
            subprocess.run(["launchctl", "bootout", target], check=False, capture_output=True)
            # bootout can return before launchd finishes unloading the job.
            for attempt in range(5):
                if attempt:
                    time.sleep(0.3)
                res = subprocess.run(["launchctl", "bootstrap", domain, str(plist)], check=False, capture_output=True, text=True)
                if res.returncode == 0:
                    break
            else:
                print(f"[Agent Confluo] Failed to reload LaunchAgent: {(res.stderr or res.stdout).strip()}", file=sys.stderr)
                return 1
        res = subprocess.run(["launchctl", "kickstart", "-k", target], check=False, capture_output=True, text=True)
        if res.returncode != 0:
            if migrated:
                print(f"[Agent Confluo] Failed to restart service: {(res.stderr or res.stdout).strip()}", file=sys.stderr)
                return 1
            subprocess.run(["launchctl", "bootstrap", domain, str(plist)], check=False, capture_output=True)
            subprocess.run(["launchctl", "kickstart", "-k", target], check=False, capture_output=True)
        print("[Agent Confluo] Restarted macOS LaunchAgent.")
        return 0

    if sys.platform.startswith("linux"):
        if not linux_unit_path().exists():
            print("[Agent Confluo] Service is not installed. Run `confluo service install` first.", file=sys.stderr)
            return 1
        res = subprocess.run(["systemctl", "--user", "restart", SYSTEMD_UNIT_NAME], check=False, capture_output=True, text=True)
        if res.returncode != 0:
            print(f"[Agent Confluo] Failed to restart service: {(res.stderr or res.stdout).strip()}", file=sys.stderr)
            return 1
        print("[Agent Confluo] Restarted systemd user service.")
        return 0

    if sys.platform == "win32":
        launcher = windows_startup_path()
        if not launcher.exists():
            print("[Agent Confluo] Service is not installed. Run `confluo service install` first.", file=sys.stderr)
            return 1
        cfg = read_windows_vbs_config(launcher_path=launcher) or {
            "host": "127.0.0.1",
            "port": 7890,
            "cache_dir": None,
            "themes_dir": None,
            "extra_env": {},
        }
        eff_host, eff_port, _ = validate_service_params(str(cfg["host"]), int(cfg["port"]))
        cache_dir = cfg.get("cache_dir")
        themes_dir = cfg.get("themes_dir")
        extra_env = dict(cfg.get("extra_env") or {})

        stopped, stopped_pid = _stop_windows_managed_service(
            host=eff_host,
            port=eff_port,
            allow_endpoint_fallback=True,
        )
        released = _wait_port_released(eff_host, eff_port, attempts=20)
        if (stopped_pid is not None and not stopped) or not released:
            print(
                f"[Agent Confluo] Failed to restart Windows background server: "
                f"{eff_host}:{eff_port} is still occupied (existing server could not be stopped cleanly).",
                file=sys.stderr,
            )
            return 1

        argv, wd = resolve_launch_command(
            host=eff_host,
            port=eff_port,
            themes_dir=themes_dir,
            cache_dir=cache_dir,
            platform_name="win32",
        )
        launcher.write_text(render_windows_vbs(argv, working_dir=wd, extra_env=extra_env), encoding="utf-8")
        prev_pid_info = read_server_pid_file(host=eff_host, port=eff_port, managed_only=True)
        launch_ts = time.time()
        creation_flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        try:
            proc_env = dict(os.environ)
            proc_env.update(extra_env)
            proc_env[MANAGED_SERVICE_ENV_KEY] = "1"
            proc = subprocess.Popen(
                argv,
                cwd=wd,
                env=proc_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=creation_flags,
            )
        except OSError as exc:
            print(f"[Agent Confluo] Failed to restart Windows background server: {exc}", file=sys.stderr)
            return 1
        url = _format_url(eff_host, eff_port)
        exe_name = Path(argv[0]).name.lower() if argv else ""
        is_wrapper = exe_name in ("wscript.exe", "cscript.exe", "wscript", "cscript")
        verified_ok, _new_pid, fail_detail = _verify_windows_launched_service(
            host=eff_host,
            port=eff_port,
            proc=proc,
            old_pid=stopped_pid,
            launch_ts=launch_ts,
            prev_pid_info=prev_pid_info,
            is_wrapper=is_wrapper,
        )
        if not verified_ok:
            detail = f" ({fail_detail})" if fail_detail else ""
            print(
                f"[Agent Confluo] Failed to verify restarted Windows background server at {url}{detail}.",
                file=sys.stderr,
            )
            return 1
        print(f"[Agent Confluo] Restarted Windows background server at {url} (LIVE).")
        return 0

    print("[Agent Confluo] Run `confluo service uninstall` then `confluo service install` to restart on this OS.")
    return 0


def service_status(*, host: str | None = None, port: int | None = None) -> int:
    detected = read_installed_service_endpoint() if (host is None or port is None) else None
    eff_host = host if host is not None else (detected[0] if detected is not None else "127.0.0.1")
    eff_port = port if port is not None else (detected[1] if detected is not None else 7890)
    clean_host, clean_port, _ = validate_service_params(eff_host, eff_port)
    url = _format_url(clean_host, clean_port)
    live = _probe_health(clean_host, clean_port)
    if sys.platform == "darwin":
        plist = macos_plist_path()
        installed = plist.exists()
        state = "not installed"
        pid = "-"
        if installed:
            uid = os.getuid()
            pr = subprocess.run(
                ["launchctl", "print", f"gui/{uid}/{SERVICE_LABEL}"],
                check=False,
                capture_output=True,
                text=True,
            )
            if pr.returncode == 0:
                state = "loaded"
                seen_state = False
                seen_pid = False
                for line in pr.stdout.splitlines():
                    s = line.strip()
                    if not seen_state and s.startswith("state ="):
                        state = s.split("=", 1)[1].strip()
                        seen_state = True
                    elif not seen_pid and s.startswith("pid ="):
                        pid = s.split("=", 1)[1].strip()
                        seen_pid = True
            else:
                state = "installed (not loaded)"
        print(f"[Agent Confluo] Service: {state} (pid={pid})")
        print(f"[Agent Confluo] Config:  {plist} ({'exists' if installed else 'absent'})")
        print(f"[Agent Confluo] Health:  {url} -> {'OK' if live else 'unreachable'}")
        print(f"[Agent Confluo] Logs:    {macos_log_path()}")
        return 0 if (installed and live) else 1

    if sys.platform.startswith("linux"):
        unit = linux_unit_path()
        installed = unit.exists()
        state = "not installed"
        if installed and shutil.which("systemctl"):
            res = subprocess.run(
                ["systemctl", "--user", "is-active", SYSTEMD_UNIT_NAME],
                check=False,
                capture_output=True,
                text=True,
            )
            state = (res.stdout or res.stderr or "unknown").strip()
        elif installed:
            state = "installed (systemctl unavailable)"
        print(f"[Agent Confluo] Service: {state}")
        print(f"[Agent Confluo] Config:  {unit} ({'exists' if installed else 'absent'})")
        print(f"[Agent Confluo] Health:  {url} -> {'OK' if live else 'unreachable'}")
        return 0 if (installed and live) else 1

    if sys.platform == "win32":
        launcher = windows_startup_path()
        installed = launcher.exists()
        print(f"[Agent Confluo] Startup: {launcher} ({'exists' if installed else 'absent'})")
        print(f"[Agent Confluo] Health:  {url} -> {'OK' if live else 'unreachable'}")
        return 0 if (installed and live) else 1

    print(f"[Agent Confluo] Health: {url} -> {'OK' if live else 'unreachable'}")
    return 0 if live else 1


def build_service_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-confluo service",
        description="Optional OS auto-start background service for Agent Confluo (off by default; loopback-only).",
    )
    sub = p.add_subparsers(dest="action", required=True)

    p_ins = sub.add_parser("install", help="Install & start optional login background service (macOS/Linux/Windows)")
    p_ins.add_argument("--port", type=int, default=7890, help="Local loopback port (default: 7890; auto-switches on conflict)")
    p_ins.add_argument("--host", default="127.0.0.1", help="Loopback bind host (default: 127.0.0.1)")
    p_ins.add_argument("--cache-dir", default=None, help="Optional directory for the incremental SQLite index & local cache")
    p_ins.add_argument("--themes-dir", default=None, help="Optional custom external themes directory")

    p_ins.add_argument("--with-cursor-hooks", action="store_true", help="Also install local Cursor telemetry hooks")
    p_ins.add_argument("--hooks-file", type=Path, help="Optional custom hooks.json path for --with-cursor-hooks")

    p_un = sub.add_parser("uninstall", help="Stop and remove the background service")
    p_un.add_argument("--remove-cursor-hooks", action="store_true", help="Remove only Confluo-managed Cursor hooks")
    p_un.add_argument("--hooks-file", type=Path, help="Optional custom hooks.json path for --remove-cursor-hooks / reminder check")
    sub.add_parser("restart", help="Restart the installed background service")

    p_st = sub.add_parser("status", help="Show background service status and live health")
    p_st.add_argument("--port", type=int, default=None, help="Port to probe (default: auto-read installed service port)")
    p_st.add_argument("--host", default=None, help="Host to probe (default: auto-read installed service host)")
    return p


def run_service_cli(argv: list[str]) -> int:
    args = build_service_parser().parse_args(argv)
    try:
        if args.action == "install":
            td = Path(args.themes_dir) if args.themes_dir else None
            cd = Path(args.cache_dir) if args.cache_dir else None
            return install_service(host=args.host, port=args.port, themes_dir=td, cache_dir=cd,
                                   with_cursor_hooks=args.with_cursor_hooks, hooks_file=args.hooks_file)
        if args.action == "uninstall":
            return uninstall_service(remove_cursor_hooks=args.remove_cursor_hooks, hooks_file=args.hooks_file)
        if args.action == "restart":
            return restart_service()
        if args.action == "status":
            return service_status(host=args.host, port=args.port)
    except ValueError as exc:
        print(f"[Agent Confluo] Error: {exc}", file=sys.stderr)
        return 2
    return 2
