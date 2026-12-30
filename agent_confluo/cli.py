"""Command-line entry point for Agent Confluo."""

from __future__ import annotations

import os
from pathlib import Path
import sys

from . import __version__


def build_parser():
    import argparse
    p = argparse.ArgumentParser(
        prog="agent-confluo",
        description="Agent Confluo — local-first, read-only usage & log analytics dashboard for Agent platforms (Antigravity, Claude Code, Codex, Pi, Grok Build, DSH & T3 Code).",
        epilog=(
            "Optional background auto-start service (off by default):\n"
            "  confluo service install [--port 7890] [--host 127.0.0.1] [--cache-dir DIR] [--themes-dir DIR] [--with-cursor-hooks]\n"
            "  confluo service status | restart | uninstall [--remove-cursor-hooks]\n\n"
            "Opt-in update checker & CLI upgrader (zero background checks by default):\n"
            "  confluo update [--check] [--force] [--no-restart]\n\n"
            "Optional Cursor telemetry:\n  confluo setup cursor-hooks [--status | --uninstall]\n"
            "  confluo cursor login [--no-browser] | logout | status | sync [--days 30]"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "--port",
        type=int,
        default=7890,
        help="Local loopback port (default: 7890; auto-switches to a free port on conflict, or 0 for OS ephemeral port)",
    )
    p.add_argument("--host", default="127.0.0.1", help="Loopback bind host (default: 127.0.0.1)")
    p.add_argument("--demo", action="store_true", help="Serve 100%% synthetic demo dataset (zero local logs read)")
    p.add_argument("--no-open", action="store_true", help="Do not auto-open browser on startup")
    p.add_argument("--sync-quota", action="store_true", help="Sync official `agy usage --json` once on startup (respects cooldown)")
    p.add_argument("--cache-dir", default=None, help="Optional directory for the incremental SQLite index & local cache")
    p.add_argument("--themes-dir", default=None, help="Optional directory containing external custom theme packs")
    p.add_argument("--version", action="version", version=f"agent-confluo {__version__}")
    return p


def _set_process_title(name: str = "agent-confluo") -> None:
    """Set a friendly process name on Linux via prctl(PR_SET_NAME) with zero external deps."""
    if sys.platform.startswith("linux"):
        try:
            import ctypes

            libc = ctypes.CDLL(None)
            # PR_SET_NAME = 15 (Linux kernel truncates at 15 bytes + NUL)
            libc.prctl(15, name.encode("utf-8")[:15], 0, 0, 0)
        except Exception:
            pass


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    if raw_argv and raw_argv[0] in ("hook", "setup"):
        from .cursor_hooks import run_hooks_cli
        return run_hooks_cli(raw_argv)
    if raw_argv and raw_argv[0] == "cursor":
        from .cursor_account import run_cursor_cli
        return run_cursor_cli(raw_argv[1:])
    if raw_argv and raw_argv[0] == "service":
        from .service import run_service_cli
        return run_service_cli(raw_argv[1:])
    if raw_argv and raw_argv[0] == "cloud":
        from .cloud_sync import run_cloud_cli
        return run_cloud_cli(raw_argv[1:])
    if raw_argv and raw_argv[0] == "update":
        from .updater import run_update_cli
        return run_update_cli(raw_argv[1:])

    _set_process_title("agent-confluo")
    args = build_parser().parse_args(raw_argv)
    import threading
    import webbrowser
    from .cloud_sync import CloudSyncWorker, load_cloud_config
    from .server import create_server
    from .service import MANAGED_SERVICE_ENV_KEY, clear_server_pid_file, write_server_pid_file

    cache_dir = Path(args.cache_dir).expanduser() if args.cache_dir else None
    themes_dir = Path(args.themes_dir).expanduser() if args.themes_dir else None
    if cache_dir is not None:
        os.environ["AGENT_CONFLUO_CACHE_DIR"] = str(cache_dir)

    is_managed_service = (os.environ.get(MANAGED_SERVICE_ENV_KEY) or "").strip() == "1"

    def _on_port_fallback(req_port: int, new_port: int) -> None:
        print(
            f"[Agent Confluo] Port {req_port} is already in use; automatically switched to free port {new_port} "
            "(use --port to specify another).",
            flush=True,
        )

    try:
        server, ctx = create_server(
            host=args.host,
            port=args.port,
            demo=args.demo,
            cache_dir=cache_dir,
            themes_dir=themes_dir,
            auto_fallback_port=not is_managed_service,
            on_port_fallback=_on_port_fallback,
        )
    except (ValueError, OSError, RuntimeError) as exc:
        print(f"[Agent Confluo] Error: {exc}", file=sys.stderr)
        return 2

    if args.sync_quota and not args.demo and ctx.store is not None:
        qres = ctx.sync_quotas(force=False, policy="open15m", min_cooldown_sec=900)
        if qres.get("agyMissing") and not qres.get("codexSynced"):
            print("[Agent Confluo] Quota check: `agy` CLI not found in PATH (install official Antigravity CLI to sync AGY quotas).", flush=True)
        else:
            print(
                f"[Agent Confluo] Quota check: {qres.get('status')} (agy={qres.get('agyStatus')}, codex={qres.get('codexStatus')})",
                flush=True,
            )

    actual_port = int(server.server_address[1])
    host_disp = f"[{args.host}]" if ":" in args.host else args.host
    url = f"http://{host_disp}:{actual_port}"
    mode_lbl = "DEMO (100% synthetic)" if args.demo else "LIVE (local read-only)"
    print(f"[Agent Confluo v{__version__}] Serving {mode_lbl} at {url}", flush=True)
    if not args.demo and ctx.store is not None:
        installed, _ = ctx.store.get_source_summary()
        active = [k for k, v in installed.items() if v]
        print(
            f"[Agent Confluo] Indexed local logs in {ctx.store.last_scan_ms:.1f}ms · Detected: {', '.join(active) or 'none'}",
            flush=True,
        )

    ext_themes = ctx.get_external_themes().get("themes") or []
    if ext_themes:
        print(f"[Agent Confluo] Loaded {len(ext_themes)} external theme(s) from {ctx.themes_dir}", flush=True)

    # Pre-warm slim HTML/art cache and all 5 primary local ranges asynchronously (`include_turns=False`)
    def _warm_cache() -> None:
        try:
            ctx.get_index_html_bundle()
            if not args.demo and ctx.store is not None:
                ctx.get_snapshot_bytes(
                    rng="7d",
                    pf="all",
                    client="all",
                    mod=None,
                    mod_pf=None,
                    include_turns=False,
                )
                ctx.warm_primary_ranges_async(ranges=("1d", "today", "1h", "14d", "30d"))
        except Exception:
            pass

    threading.Thread(target=_warm_cache, name="confluo-warm", daemon=True).start()

    pid_written = False
    pid_host = "127.0.0.1" if args.host == "localhost" else args.host
    if not args.demo and actual_port > 0:
        pid_written = (
            write_server_pid_file(
                host=pid_host,
                port=actual_port,
                mode="live",
                version=__version__,
                managed=is_managed_service,
            )
            is not None
        )

    cloud_worker: CloudSyncWorker | None = None
    if not args.demo:
        cloud_cfg = load_cloud_config()
        if cloud_cfg is not None:
            cloud_worker = CloudSyncWorker(ctx, cloud_cfg)
            cloud_worker.start()
            print(
                f"[Agent Confluo] Cloud snapshot sync enabled -> {cloud_cfg.endpoint_host()} "
                f"(change-gated, min {cloud_cfg.min_interval_sec}s)",
                flush=True,
            )

    if not args.no_open:
        try:
            webbrowser.open(url)
        except Exception:
            pass

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[Agent Confluo] Stopped.")
    finally:
        if cloud_worker is not None:
            cloud_worker.stop()
        if pid_written:
            clear_server_pid_file(
                expected_pid=os.getpid(),
                managed=is_managed_service,
                host=pid_host,
                port=actual_port,
            )
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
