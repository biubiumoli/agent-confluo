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
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.request
from xml.sax.saxutils import escape as xml_escape


SERVICE_LABEL = "com.agentconfluo.server"
MACOS_PROCESS_NAME = "Agent Confluo"
SYSTEMD_UNIT_NAME = "agent-confluo.service"
WINDOWS_STARTUP_FILENAME = "agent-confluo.vbs"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _has_control_chars(s: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in s)


def validate_service_params(host: str, port: int, themes_dir: Path | None = None) -> tuple[str, int, str | None]:
    clean_host = (host or "").strip()
    if clean_host not in _LOOPBACK_HOSTS:
        raise ValueError(
            f"Refusing non-loopback host {host!r}; background service only supports 127.0.0.1, localhost, or ::1."
        )
    if not isinstance(port, int) or isinstance(port, bool) or not (1 <= port <= 65535):
        raise ValueError(f"Invalid service port {port!r}: expected an integer between 1 and 65535.")
    clean_themes: str | None = None
    if themes_dir is not None:
        raw_td = str(themes_dir.expanduser().resolve())
        if _has_control_chars(raw_td):
            raise ValueError("Invalid control character in --themes-dir path.")
        clean_themes = raw_td
    return clean_host, port, clean_themes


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
    platform_name: str | None = None,
    python_exe: str | None = None,
) -> tuple[list[str], str | None]:
    """Build deterministic argv and optional WorkingDirectory for the background service."""
    plat = platform_name or sys.platform
    exe_path = Path(python_exe or sys.executable).resolve()
    pkg_parent = str(Path(__file__).resolve().parent.parent)

    tail = ["--host", host, "--port", str(port), "--no-open"]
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
        probe_env["PYTHONPATH"] = pkg_root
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
        f"    <string>{path_str}</string>{pypath_block}\n"
        "  </dict>\n\n"
        "  <key>RunAtLoad</key>\n"
        "  <true/>\n\n"
        "  <key>KeepAlive</key>\n"
        "  <true/>\n\n"
        "  <key>ProcessType</key>\n"
        "  <string>Background</string>\n\n"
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
) -> str:
    exec_start = " ".join(_systemd_quote(a) for a in program_args)
    wd_line = f"WorkingDirectory={_systemd_quote(working_dir)}\n" if working_dir else ""
    env_line = f"Environment={_systemd_quote(f'PATH={env_path}')}\n"
    return (
        "[Unit]\n"
        "Description=Agent Confluo Local Agent Platform Analytics Dashboard (loopback only)\n"
        "After=network.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        f"{wd_line}"
        f"{env_line}"
        f"ExecStart={exec_start}\n"
        "Restart=on-failure\n"
        "RestartSec=3\n\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )


def render_windows_vbs(program_args: list[str], *, working_dir: str | None) -> str:
    cmd = subprocess.list2cmdline(program_args)
    vbs_cmd = cmd.replace('"', '""')
    lines = [
        "' Agent Confluo optional background login launcher (loopback only)",
        'Set sh = CreateObject("WScript.Shell")',
    ]
    if working_dir:
        vbs_wd = working_dir.replace('"', '""')
        lines.append(f'sh.CurrentDirectory = "{vbs_wd}"')
    lines.append(f'sh.Run "{vbs_cmd}", 0, False')
    return "\r\n".join(lines) + "\r\n"


def _probe_health(host: str, port: int, timeout: float = 0.6) -> bool:
    host_disp = f"[{host}]" if ":" in host else host
    url = f"http://{host_disp}:{port}/api/health"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status == 200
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


def install_service(*, host: str = "127.0.0.1", port: int = 7890, themes_dir: Path | None = None) -> int:
    clean_host, clean_port, clean_themes = validate_service_params(host, port, themes_dir)
    argv, wd = resolve_launch_command(host=clean_host, port=clean_port, themes_dir=clean_themes)
    url = _format_url(clean_host, clean_port)

    if sys.platform == "darwin":
        home = Path.home()
        plist = macos_plist_path(home)
        log_path = macos_log_path(home)
        env_path = build_service_path(home_dir=home)
        plist.parent.mkdir(parents=True, exist_ok=True)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        pythonpath: str | None = None
        named = prepare_macos_named_launcher(home_dir=home, env_path=env_path)
        if named is not None:
            launcher_bin, pkg_root = named
            tail = ["--host", clean_host, "--port", str(clean_port), "--no-open"]
            if clean_themes:
                tail.extend(["--themes-dir", clean_themes])
            argv = [str(launcher_bin), "-m", "agent_confluo", *tail]
            wd = pkg_root
            pythonpath = pkg_root
        content = render_macos_plist(
            argv,
            working_dir=wd,
            log_path=log_path,
            home_dir=home,
            env_path=env_path,
            pythonpath=pythonpath,
        )
        plist.write_text(content, encoding="utf-8")
        uid = os.getuid()
        domain = f"gui/{uid}"
        target = f"{domain}/{SERVICE_LABEL}"
        subprocess.run(["launchctl", "bootout", target], check=False, capture_output=True)
        # launchd tears down bootout asynchronously; wait briefly so bootstrap does not race with error 5.
        for _ in range(15):
            chk = subprocess.run(["launchctl", "print", target], check=False, capture_output=True)
            if chk.returncode != 0:
                break
            time.sleep(0.15)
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
        print(f"[Agent Confluo] Dashboard URL: {url} ({'LIVE' if healthy else 'starting...'})")
        print(f"[Agent Confluo] Logs: {log_path}")
        print("[Agent Confluo] Remove anytime with: confluo service uninstall")
        return 0

    if sys.platform.startswith("linux"):
        home = Path.home()
        unit = linux_unit_path(home)
        unit.parent.mkdir(parents=True, exist_ok=True)
        content = render_linux_systemd_unit(
            argv,
            working_dir=wd,
            env_path=build_service_path(home_dir=home),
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
        launcher.write_text(render_windows_vbs(argv, working_dir=wd), encoding="utf-8")
        creation_flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        try:
            subprocess.Popen(
                argv,
                cwd=wd,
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


def service_status(*, host: str = "127.0.0.1", port: int = 7890) -> int:
    clean_host, clean_port, _ = validate_service_params(host, port)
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
    p_ins.add_argument("--port", type=int, default=7890, help="Local loopback port (default: 7890)")
    p_ins.add_argument("--host", default="127.0.0.1", help="Loopback bind host (default: 127.0.0.1)")
    p_ins.add_argument("--themes-dir", default=None, help="Optional custom external themes directory")

    sub.add_parser("uninstall", help="Stop and remove the background service")
    sub.add_parser("restart", help="Restart the installed background service")

    p_st = sub.add_parser("status", help="Show background service status and live health")
    p_st.add_argument("--port", type=int, default=7890, help="Port to probe for live health (default: 7890)")
    p_st.add_argument("--host", default="127.0.0.1", help="Host to probe for live health (default: 127.0.0.1)")
    return p


def run_service_cli(argv: list[str]) -> int:
    args = build_service_parser().parse_args(argv)
    try:
        if args.action == "install":
            td = Path(args.themes_dir) if args.themes_dir else None
            return install_service(host=args.host, port=args.port, themes_dir=td)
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
