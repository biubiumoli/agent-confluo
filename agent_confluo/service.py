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
import sys
import time
from typing import Any
import urllib.request
from xml.sax.saxutils import escape as xml_escape

from .server import is_loopback_port_listening


SERVICE_LABEL = "com.agentconfluo.server"
MACOS_PROCESS_NAME = "Agent Confluo"
SYSTEMD_UNIT_NAME = "agent-confluo.service"
WINDOWS_STARTUP_FILENAME = "agent-confluo.vbs"
SERVER_PID_FILENAME = "server.pid.json"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_SERVICE_PORT_SCAN_LIMIT = 50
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
_RESERVED_SERVICE_ENV_KEYS = frozenset({"HOME", "PATH", "PYTHONPATH"})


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


def server_pid_path(*, home_dir: Path | None = None) -> Path:
    """Return the runtime PID/state file path under `~/.config/agent-confluo/server.pid.json`."""
    if home_dir is None:
        env_p = (os.environ.get("AGENT_CONFLUO_PID_FILE") or "").strip()
        if env_p and not _has_control_chars(env_p):
            return Path(env_p).expanduser()
    home = home_dir if home_dir is not None else Path.home()
    return home / ".config" / "agent-confluo" / SERVER_PID_FILENAME


def write_server_pid_file(
    *,
    host: str,
    port: int,
    mode: str = "live",
    version: str = "",
    pid: int | None = None,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
) -> Path | None:
    """Atomically record the running Agent Confluo server PID & loopback endpoint (mode 0600)."""
    clean_host = (host or "").strip()
    if clean_host not in _LOOPBACK_HOSTS or not isinstance(port, int) or not (1 <= port <= 65535):
        return None
    eff_pid = os.getpid() if pid is None else int(pid)
    if eff_pid <= 0:
        return None
    path = pid_path if pid_path is not None else server_pid_path(home_dir=home_dir)
    try:
        if path.is_symlink() or path.parent.is_symlink():
            return None
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
        payload = {
            "pid": eff_pid,
            "host": clean_host,
            "port": port,
            "mode": str(mode or "live"),
            "version": str(version or ""),
            "startedAt": round(time.time(), 3),
        }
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
            return None
        os.replace(tmp, path)
        return path
    except OSError:
        return None


def read_server_pid_file(
    *,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
) -> dict[str, Any] | None:
    """Safely read & validate the runtime server PID/state file (rejects symlinks/non-loopback)."""
    path = pid_path if pid_path is not None else server_pid_path(home_dir=home_dir)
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
        return {
            "pid": pid_val,
            "host": host_val,
            "port": port_val,
            "mode": str(raw.get("mode") or ""),
            "version": str(raw.get("version") or ""),
            "startedAt": float(raw.get("startedAt") or 0.0),
        }
    except Exception:
        return None


def clear_server_pid_file(
    *,
    expected_pid: int | None = None,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
) -> None:
    """Remove the runtime PID/state file (only if it still matches `expected_pid` when given)."""
    path = pid_path if pid_path is not None else server_pid_path(home_dir=home_dir)
    try:
        if path.is_symlink() or not path.is_file():
            return
        if expected_pid is not None:
            cur = read_server_pid_file(pid_path=path)
            if cur is not None and cur["pid"] != expected_pid:
                return
        path.unlink(missing_ok=True)
    except OSError:
        return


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
        f"    <string>{path_str}</string>{pypath_block}{extra_xml}\n"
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
    env_lines = [f"Environment={_systemd_quote(f'PATH={env_path}')}\n"]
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
    ]
    clean_extra: list[tuple[str, str]] = []
    if extra_env:
        for k in sorted(extra_env):
            if k in _RESERVED_SERVICE_ENV_KEYS or _has_control_chars(k):
                continue
            v = str(extra_env[k]).strip()
            if not v or _has_control_chars(v):
                continue
            clean_extra.append((k, v))
    if clean_extra:
        lines.append('Set procEnv = sh.Environment("Process")')
        for k, v in clean_extra:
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
    }


def _find_windows_listening_pid(host: str, port: int) -> int | None:
    """Locate the PID owning a loopback TCP LISTENING socket on `(host, port)` via `netstat -ano`."""
    if port <= 0:
        return None
    creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        proc = subprocess.run(
            ["netstat", "-ano", "-p", "TCP"],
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

    bind_host = "127.0.0.1" if host == "localhost" else host
    target_addrs = {f"{bind_host}:{port}", f"[{bind_host}]:{port}"}
    if bind_host == "127.0.0.1":
        target_addrs.add(f"0.0.0.0:{port}")
    elif bind_host == "::1":
        target_addrs.add(f"[::]:{port}")

    for line in (proc.stdout or "").splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[0].upper() != "TCP":
            continue
        local_addr = parts[1]
        state = parts[3].upper()
        pid_str = parts[4]
        if state != "LISTENING" or local_addr not in target_addrs:
            continue
        if pid_str.isdigit():
            pid_val = int(pid_str)
            if pid_val > 0:
                return pid_val
    return None


def _is_windows_confluo_process(pid: int) -> bool | None:
    """Verify `pid` is a running Agent Confluo process on Windows (True/False, or None if unreadable)."""
    if pid <= 0 or pid == os.getpid():
        return False
    creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    ps_cmd = [
        "powershell.exe",
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        f"(Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}').CommandLine",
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
            cmdline = (proc.stdout or "").strip().lower()
            if not cmdline:
                return False
            return ("agent_confluo" in cmdline) or ("agent-confluo" in cmdline) or ("confluo" in cmdline)
    except Exception:
        pass
    return None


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


def _stop_windows_managed_service(
    *,
    host: str | None = None,
    port: int | None = None,
    pid_path: Path | None = None,
    home_dir: Path | None = None,
) -> tuple[bool, int | None]:
    """Stop any verified running Agent Confluo background server on Windows and wait for port release."""
    pid_info = read_server_pid_file(pid_path=pid_path, home_dir=home_dir)
    installed_ep = read_installed_service_endpoint(platform_name="win32", home_dir=home_dir)
    eff_host = host or (installed_ep[0] if installed_ep else (pid_info["host"] if pid_info else "127.0.0.1"))
    eff_port = port or (installed_ep[1] if installed_ep else (pid_info["port"] if pid_info else 7890))

    # 1. Try PID recorded in `~/.config/agent-confluo/server.pid.json` first
    if pid_info is not None:
        cand_pid = int(pid_info["pid"])
        cand_host = str(pid_info["host"])
        cand_port = int(pid_info["port"])
        same_target = (port is None or cand_port == eff_port)
        if same_target and cand_pid != os.getpid():
            verified = _is_windows_confluo_process(cand_pid)
            if verified is None and _probe_health(cand_host, cand_port):
                verified = _find_windows_listening_pid(cand_host, cand_port) == cand_pid
            if verified is True:
                stopped = _terminate_windows_pid(cand_pid)
                if stopped:
                    _wait_port_released(cand_host, cand_port, attempts=20)
                    clear_server_pid_file(expected_pid=cand_pid, pid_path=pid_path, home_dir=home_dir)
                    return True, cand_pid

    # 2. Fallback for older versions (e.g. v0.2.3) that predated server.pid.json:
    #    only act if `/api/health` proves an Agent Confluo server owns `(eff_host, eff_port)`.
    if _probe_health(eff_host, eff_port):
        listen_pid = _find_windows_listening_pid(eff_host, eff_port)
        if listen_pid is not None and listen_pid != os.getpid():
            verified = _is_windows_confluo_process(listen_pid)
            if verified is not False:
                stopped = _terminate_windows_pid(listen_pid)
                if stopped:
                    _wait_port_released(eff_host, eff_port, attempts=20)
                    clear_server_pid_file(expected_pid=listen_pid, pid_path=pid_path, home_dir=home_dir)
                    return True, listen_pid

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


def _wait_port_released(host: str, port: int, attempts: int = 12) -> None:
    for _ in range(attempts):
        if _is_loopback_port_free(host, port):
            return
        time.sleep(0.15)


def install_service(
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
        if existing_ep is not None:
            _stop_windows_managed_service(host=existing_ep[0], port=existing_ep[1])
            _wait_port_released(existing_ep[0], existing_ep[1])
        clean_port = _pick_port()
        url = _format_url(clean_host, clean_port)
        argv, wd = resolve_launch_command(
            host=clean_host,
            port=clean_port,
            themes_dir=clean_themes,
            cache_dir=clean_cache,
        )
        launcher.write_text(render_windows_vbs(argv, working_dir=wd, extra_env=extra_env), encoding="utf-8")
        creation_flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        try:
            proc_env = dict(os.environ)
            proc_env.update(extra_env)
            subprocess.Popen(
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
        healthy = _wait_health(clean_host, clean_port)
        print(f"[Agent Confluo] Installed Windows Startup launcher: {launcher}")
        if extra_env:
            print(f"[Agent Confluo] Preserved path overrides: {', '.join(sorted(extra_env))}")
        print(f"[Agent Confluo] Dashboard URL: {url} ({'LIVE' if healthy else 'starting...'})")
        print("[Agent Confluo] Remove anytime with: confluo service uninstall")
        return 0

    print(f"[Agent Confluo] Background service installation is not supported on platform {sys.platform!r}.", file=sys.stderr)
    return 1


def uninstall_service() -> int:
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
        existing_ep = read_installed_service_endpoint(platform_name="win32") if launcher.exists() else None
        stopped, stopped_pid = _stop_windows_managed_service(
            host=existing_ep[0] if existing_ep else None,
            port=existing_ep[1] if existing_ep else None,
        )
        existed = launcher.exists()
        if existed:
            launcher.unlink()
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


def restart_service() -> int:
    if sys.platform == "darwin":
        plist = macos_plist_path()
        if not plist.exists():
            print("[Agent Confluo] Service is not installed. Run `confluo service install` first.", file=sys.stderr)
            return 1
        uid = os.getuid()
        target = f"gui/{uid}/{SERVICE_LABEL}"
        res = subprocess.run(["launchctl", "kickstart", "-k", target], check=False, capture_output=True, text=True)
        if res.returncode != 0:
            subprocess.run(["launchctl", "bootstrap", f"gui/{uid}", str(plist)], check=False, capture_output=True)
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

        _stop_windows_managed_service(host=eff_host, port=eff_port)
        _wait_port_released(eff_host, eff_port, attempts=20)

        argv, wd = resolve_launch_command(
            host=eff_host,
            port=eff_port,
            themes_dir=themes_dir,
            cache_dir=cache_dir,
            platform_name="win32",
        )
        launcher.write_text(render_windows_vbs(argv, working_dir=wd, extra_env=extra_env), encoding="utf-8")
        creation_flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        try:
            proc_env = dict(os.environ)
            proc_env.update(extra_env)
            subprocess.Popen(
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
        healthy = _wait_health(eff_host, eff_port)
        url = _format_url(eff_host, eff_port)
        print(f"[Agent Confluo] Restarted Windows background server at {url} ({'LIVE' if healthy else 'starting...'}).")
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

    sub.add_parser("uninstall", help="Stop and remove the background service")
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
            return install_service(host=args.host, port=args.port, themes_dir=td, cache_dir=cd)
        if args.action == "uninstall":
            return uninstall_service()
        if args.action == "restart":
            return restart_service()
        if args.action == "status":
            return service_status(host=args.host, port=args.port)
    except ValueError as exc:
        print(f"[Agent Confluo] Error: {exc}", file=sys.stderr)
        return 2
    return 2
