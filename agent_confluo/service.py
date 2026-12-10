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
import site
import socket
import subprocess
import sys
import time
import urllib.request
from xml.sax.saxutils import escape as xml_escape

from .server import is_loopback_port_listening


SERVICE_LABEL = "com.agentconfluo.server"
MACOS_PROCESS_NAME = "Agent Confluo"
SYSTEMD_UNIT_NAME = "agent-confluo.service"
WINDOWS_STARTUP_FILENAME = "agent-confluo.vbs"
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


def _probe_health(host: str, port: int, timeout: float = 0.6) -> bool:
    host_disp = f"[{host}]" if ":" in host else host
    url = f"http://{host_disp}:{port}/api/health"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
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
        already_running_same = (
            existing_ep == (clean_host, requested_port) and _probe_health(clean_host, requested_port)
        )
        clean_port = requested_port if already_running_same else _pick_port()
        url = _format_url(clean_host, clean_port)
        argv, wd = resolve_launch_command(
            host=clean_host,
            port=clean_port,
            themes_dir=clean_themes,
            cache_dir=clean_cache,
        )
        launcher.write_text(render_windows_vbs(argv, working_dir=wd, extra_env=extra_env), encoding="utf-8")
        if not already_running_same:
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
        existed = launcher.exists()
        if existed:
            launcher.unlink()
        print(
            f"[Agent Confluo] Removed Windows Startup launcher ({launcher}). If an instance is still running, end pythonw.exe in Task Manager."
            if existed
            else "[Agent Confluo] Windows Startup launcher was not installed."
        )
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
