"""Opt-in, zero-dependency GitHub update checker & safe CLI updater for Agent Confluo.

Privacy & security invariants:
  - Makes ZERO network calls by default (strictly opt-in via explicit CLI `confluo update`
    or user-triggered dashboard check / opt-in daily check policy).
  - Read-only HTTPS GET against official GitHub API only; never follows redirects, never
    sends tokens, cookies, or local usage data.
  - Never executes remote code from HTTP endpoints; upgrades run strictly via explicit
    user CLI invocation (`confluo update`), matching the detected install method cleanly.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from importlib import metadata as importlib_metadata
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any

from . import __version__
from .cache import default_cache_dir
from .parsers.common import is_safe_regular_file


GITHUB_REPO = "biubiumoli/agent-confluo"
GITHUB_REPO_URL = f"https://github.com/{GITHUB_REPO}"
GITHUB_GIT_INSTALL_URL = f"git+{GITHUB_REPO_URL}"
GITHUB_RELEASES_API = f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest"
GITHUB_MAIN_COMMIT_API = f"https://api.github.com/repos/{GITHUB_REPO}/commits?sha=main&per_page=1"

DEFAULT_UPDATE_COOLDOWN_SEC = 86_400  # 24 hours
MANUAL_BURST_COOLDOWN_SEC = 15
UPDATE_TIMEOUT_SEC = 8.0
_SEMVER_RE = re.compile(r"^\s*v?(\d+(?:\.\d+)*)")
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")


def default_update_cache_path(cache_dir: Path | None = None) -> Path:
    base = cache_dir if cache_dir is not None else default_cache_dir()
    return base / "update_cache.json"


def parse_semver(raw: str | None) -> tuple[int, ...] | None:
    if not raw or not isinstance(raw, str):
        return None
    m = _SEMVER_RE.match(raw)
    if not m:
        return None
    try:
        return tuple(int(part) for part in m.group(1).split("."))
    except ValueError:
        return None


def is_newer_version(latest: str | None, current: str | None = None) -> bool:
    cur = __version__ if current is None else current
    lt = parse_semver(latest)
    ct = parse_semver(cur)
    if lt is None or ct is None:
        return False
    max_len = max(len(lt), len(ct))
    lt_pad = lt + (0,) * (max_len - len(lt))
    ct_pad = ct + (0,) * (max_len - len(ct))
    return lt_pad > ct_pad


def _clean_summary(text: str | None, max_len: int = 220) -> str:
    if not text or not isinstance(text, str):
        return ""
    lines: list[str] = []
    for raw_line in text.splitlines():
        s = raw_line.strip().lstrip("#*-• ").strip()
        if not s:
            continue
        lines.append(s)
        if len(" · ".join(lines)) >= max_len:
            break
    joined = " · ".join(lines)
    cleaned = "".join(ch if (ord(ch) >= 32 and ord(ch) != 127) else " " for ch in joined).strip()
    if len(cleaned) > max_len:
        return cleaned[: max_len - 1].rstrip() + "…"
    return cleaned


def _safe_github_url(url: str | None) -> str:
    if isinstance(url, str):
        u = url.strip()
        if u == GITHUB_REPO_URL or u.startswith(f"{GITHUB_REPO_URL}/"):
            return u
    return GITHUB_REPO_URL


def _run_git(repo_root: Path, args: list[str], timeout: float = 3.0) -> tuple[int, str]:
    git_bin = shutil.which("git")
    if not git_bin:
        return 127, ""
    try:
        proc = subprocess.run(
            [git_bin, "-C", str(repo_root), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        )
        return proc.returncode, (proc.stdout or "").strip()
    except Exception:
        return 1, ""


def _read_pep610_commit() -> str:
    """Read VCS commit SHA recorded by uv/pipx/pip in PEP 610 direct_url.json if present."""
    try:
        dist = importlib_metadata.distribution("agent-confluo")
        raw = dist.read_text("direct_url.json")
        if not raw:
            return ""
        obj = json.loads(raw)
        if isinstance(obj, dict):
            vcs = obj.get("vcs_info")
            if isinstance(vcs, dict):
                cid = str(vcs.get("commit_id") or "").strip().lower()
                if _SHA_RE.fullmatch(cid):
                    return cid
    except Exception:
        pass
    return ""


def detect_install_info(
    *,
    pkg_file: Path | None = None,
    python_exe: str | None = None,
) -> dict[str, Any]:
    """Detect how Agent Confluo is installed (git / uv / pipx / pip) and local commit SHA."""
    pkg_path = (pkg_file or Path(__file__)).resolve()
    repo_root = pkg_path.parent.parent
    exe_str = str(Path(python_exe or sys.executable).resolve()).replace("\\", "/").lower()
    pkg_str = str(pkg_path).replace("\\", "/").lower()

    method = "pip"
    local_commit = ""
    branch = ""
    dirty = False
    is_git_repo = (repo_root / ".git").exists()

    if "/uv/tools/agent-confluo/" in exe_str or "/uv/tools/agent-confluo/" in pkg_str:
        method = "uv"
        local_commit = _read_pep610_commit()
    elif "/pipx/venvs/agent-confluo/" in exe_str or "/pipx/venvs/agent-confluo/" in pkg_str:
        method = "pipx"
        local_commit = _read_pep610_commit()
    elif is_git_repo:
        method = "git"
        rc, head_sha = _run_git(repo_root, ["rev-parse", "HEAD"])
        if rc == 0 and _SHA_RE.fullmatch(head_sha.lower()):
            local_commit = head_sha.lower()
        rc_b, br = _run_git(repo_root, ["rev-parse", "--abbrev-ref", "HEAD"])
        if rc_b == 0:
            branch = br
        rc_s, st = _run_git(repo_root, ["status", "--porcelain"])
        if rc_s == 0 and st:
            dirty = True
    else:
        local_commit = _read_pep610_commit()

    cli_cmd = "python3 -m agent_confluo update" if (method == "git" and not shutil.which("confluo")) else "confluo update"
    if method == "git":
        raw_cmd = f"git -C {repo_root} pull --ff-only"
    elif method == "uv":
        raw_cmd = "uv tool upgrade agent-confluo --reinstall"
    elif method == "pipx":
        raw_cmd = f"pipx install --force {GITHUB_GIT_INSTALL_URL}"
    else:
        raw_cmd = f"pip install --upgrade --force-reinstall --no-deps {GITHUB_GIT_INSTALL_URL}"

    return {
        "method": method,
        "repoRoot": str(repo_root) if method == "git" else "",
        "commit": local_commit,
        "commitShort": local_commit[:7] if local_commit else "",
        "branch": branch,
        "dirty": dirty,
        "upgradeCommand": cli_cmd,
        "rawCommand": raw_cmd,
    }


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise urllib.error.HTTPError(req.full_url, code, f"Refused redirect to {newurl}", headers, fp)


def _github_get_json(url: str, timeout: float = UPDATE_TIMEOUT_SEC) -> tuple[int, Any, str]:
    opener = urllib.request.build_opener(_NoRedirectHandler())
    last_err = ""
    for attempt in range(2):
        req = urllib.request.Request(
            url,
            headers={
                "Accept": "application/vnd.github+json",
                "User-Agent": f"AgentConfluo/{__version__}",
                "X-GitHub-Api-Version": "2022-11-28",
                "Connection": "close",
            },
            method="GET",
        )
        try:
            with opener.open(req, timeout=timeout) as resp:
                status = int(getattr(resp, "status", 200))
                raw = resp.read(524_288).decode("utf-8", "replace")
                obj = json.loads(raw)
                return status, (obj if isinstance(obj, (dict, list)) else None), ""
        except urllib.error.HTTPError as exc:
            return int(exc.code), None, str(exc.reason or f"HTTP {exc.code}")
        except Exception as exc:
            last_err = str(exc)[:160]
            if attempt == 0:
                time.sleep(0.35)
                continue
    return 0, None, last_err


def _write_cache_atomic(cache_path: Path, data: dict[str, Any]) -> None:
    if cache_path.is_symlink():
        return
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(cache_path.parent, 0o700)
    except OSError:
        pass
    tmp = cache_path.with_name(f".{cache_path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, separators=(",", ":"))
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        return
    os.replace(tmp, cache_path)


def _reconcile_cached_status(
    cached: dict[str, Any],
    install_info: dict[str, Any],
) -> dict[str, Any]:
    """Re-evaluate `hasUpdate` against the currently running version/commit (auto-clears after upgrade)."""
    out = dict(cached)
    cur_ver = __version__
    cur_sha = str(install_info.get("commit") or "")
    out["currentVersion"] = cur_ver
    out["currentCommit"] = cur_sha[:7] if cur_sha else ""
    out["installMethod"] = install_info["method"]
    out["upgradeCommand"] = install_info["upgradeCommand"]
    out["rawCommand"] = install_info["rawCommand"]
    out["repoUrl"] = GITHUB_REPO_URL
    out["releaseUrl"] = _safe_github_url(out.get("releaseUrl"))

    source = str(out.get("source") or "")
    if source == "release":
        out["hasUpdate"] = is_newer_version(out.get("latestVersion"), cur_ver)
    elif source == "commit":
        latest_full = str(out.get("latestCommitFull") or out.get("latestCommit") or "").lower()
        if not cur_sha or not latest_full:
            out["hasUpdate"] = False
        elif latest_full.startswith(cur_sha) or cur_sha.startswith(latest_full):
            out["hasUpdate"] = False
        elif install_info["method"] == "git" and install_info.get("repoRoot"):
            rc, _ = _run_git(Path(install_info["repoRoot"]), ["merge-base", "--is-ancestor", latest_full, "HEAD"])
            out["hasUpdate"] = rc != 0
        else:
            out["hasUpdate"] = True
    else:
        out["hasUpdate"] = False
    return out


def load_cached_update_status(
    cache_path: Path | None = None,
    *,
    install_info: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Read local cached update status with ZERO network calls."""
    info = install_info if install_info is not None else detect_install_info()
    cp = cache_path if cache_path is not None else default_update_cache_path()
    base: dict[str, Any] = {
        "ok": True,
        "checked": False,
        "checkedAt": 0.0,
        "status": "never_checked",
        "currentVersion": __version__,
        "currentCommit": info["commitShort"],
        "latestVersion": "",
        "latestCommit": "",
        "latestCommitFull": "",
        "hasUpdate": False,
        "source": "",
        "summary": "",
        "publishedAt": "",
        "releaseUrl": GITHUB_REPO_URL,
        "repoUrl": GITHUB_REPO_URL,
        "installMethod": info["method"],
        "upgradeCommand": info["upgradeCommand"],
        "rawCommand": info["rawCommand"],
    }
    if not is_safe_regular_file(cp):
        return base
    try:
        raw = json.loads(cp.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return base
        merged = {**base, **raw}
        merged["checked"] = bool(merged.get("checkedAt"))
        return _reconcile_cached_status(merged, info)
    except Exception:
        return base


def check_for_updates(
    cache_path: Path | None = None,
    *,
    force: bool = False,
    cooldown_sec: int = DEFAULT_UPDATE_COOLDOWN_SEC,
    timeout: float = UPDATE_TIMEOUT_SEC,
    fetcher: Callable[[str, float], tuple[int, dict[str, Any] | None, str]] | None = None,
    install_info: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Check GitHub for newer releases or main commits, respecting strict cooldown & caching."""
    info = install_info if install_info is not None else detect_install_info()
    cp = cache_path if cache_path is not None else default_update_cache_path()
    cached = load_cached_update_status(cp, install_info=info)
    now = time.time()
    checked_at = float(cached.get("checkedAt") or 0.0)

    if not force and checked_at > 0.0 and 0.0 <= (now - checked_at) < max(60, cooldown_sec):
        return {**cached, "ok": True, "status": "cached"}
    if force and checked_at > 0.0 and 0.0 <= (now - checked_at) < MANUAL_BURST_COOLDOWN_SEC:
        return {**cached, "ok": True, "status": "cooldown_15s"}

    get_json = fetcher if fetcher is not None else _github_get_json

    # 1. Prefer official GitHub Release tags when present
    rc_rel, rel_obj, err_rel = get_json(GITHUB_RELEASES_API, timeout)
    result: dict[str, Any] | None = None
    if rc_rel == 200 and isinstance(rel_obj, dict) and not rel_obj.get("draft"):
        tag = str(rel_obj.get("tag_name") or "").strip()
        if tag:
            latest_ver = tag.lstrip("vV")
            rel_name = str(rel_obj.get("name") or "").strip()
            body = _clean_summary(rel_obj.get("body") or rel_name)
            result = {
                "ok": True,
                "checked": True,
                "checkedAt": now,
                "status": "checked",
                "source": "release",
                "latestVersion": latest_ver,
                "latestCommit": "",
                "latestCommitFull": "",
                "summary": body or f"Release {tag}",
                "publishedAt": str(rel_obj.get("published_at") or ""),
                "releaseUrl": _safe_github_url(rel_obj.get("html_url")),
            }

    # 2. Fallback to latest `main` commit if no GitHub Release exists yet (404)
    if result is None and rc_rel == 404:
        rc_cmt, cmt_raw, err_cmt = get_json(GITHUB_MAIN_COMMIT_API, timeout)
        cmt_obj = cmt_raw[0] if (isinstance(cmt_raw, list) and cmt_raw and isinstance(cmt_raw[0], dict)) else (
            cmt_raw if isinstance(cmt_raw, dict) else None
        )
        if rc_cmt == 200 and isinstance(cmt_obj, dict):
            sha = str(cmt_obj.get("sha") or "").strip().lower()
            if _SHA_RE.fullmatch(sha):
                c_inner = cmt_obj.get("commit") if isinstance(cmt_obj.get("commit"), dict) else {}
                c_msg = str(c_inner.get("message") or "").splitlines()[0] if c_inner.get("message") else ""
                committer = c_inner.get("committer") if isinstance(c_inner.get("committer"), dict) else {}
                result = {
                    "ok": True,
                    "checked": True,
                    "checkedAt": now,
                    "status": "checked",
                    "source": "commit",
                    "latestVersion": __version__,
                    "latestCommit": sha[:7],
                    "latestCommitFull": sha,
                    "summary": _clean_summary(c_msg, max_len=160),
                    "publishedAt": str(committer.get("date") or ""),
                    "releaseUrl": _safe_github_url(cmt_obj.get("html_url")),
                }
        else:
            err_rel = err_cmt or err_rel
            rc_rel = rc_cmt

    if result is None:
        fail_status = "rate_limited" if rc_rel in (403, 429) else "offline"
        return {
            **cached,
            "ok": False,
            "status": fail_status,
            "error": err_rel or f"HTTP {rc_rel}",
        }

    final = _reconcile_cached_status({**cached, **result}, info)
    if final.get("source") == "commit" and not info.get("commit"):
        final["status"] = "checked_no_local_commit"
    try:
        _write_cache_atomic(
            cp,
            {
                "checkedAt": final["checkedAt"],
                "source": final["source"],
                "latestVersion": final["latestVersion"],
                "latestCommit": final["latestCommit"],
                "latestCommitFull": final["latestCommitFull"],
                "summary": final["summary"],
                "publishedAt": final["publishedAt"],
                "releaseUrl": final["releaseUrl"],
            },
        )
    except Exception:
        pass
    return final


def _print_update_report(status: dict[str, Any]) -> None:
    cur_label = f"v{status.get('currentVersion', __version__)}"
    if status.get("currentCommit"):
        cur_label += f" ({status['currentCommit']})"
    print(f"[Agent Confluo] Current: {cur_label} · install={status.get('installMethod', 'pip')}")
    if not status.get("ok"):
        print(f"[Agent Confluo] Could not reach GitHub ({status.get('status')}: {status.get('error', 'network error')}).")
        return

    src = status.get("source")
    if src == "release":
        lat_label = f"v{status.get('latestVersion')}"
    elif src == "commit":
        lat_label = f"main@{status.get('latestCommit')}"
    else:
        lat_label = "unknown"

    if status.get("hasUpdate"):
        print(f"[Agent Confluo] Update available -> {lat_label}")
        if status.get("summary"):
            print(f"[Agent Confluo] Summary: {status['summary']}")
        print(f"[Agent Confluo] Details: {status.get('releaseUrl', GITHUB_REPO_URL)}")
        print(f"[Agent Confluo] Upgrade: {status.get('upgradeCommand', 'confluo update')}")
    else:
        print(f"[Agent Confluo] Up to date ({lat_label}).")
        if status.get("summary"):
            print(f"[Agent Confluo] Latest:  {status['summary']}")


def run_self_update(*, check_only: bool = False, force: bool = False, no_restart: bool = False) -> int:
    info = detect_install_info()
    cache_path = default_update_cache_path()
    status = check_for_updates(cache_path, force=True, install_info=info)
    _print_update_report(status)

    if check_only:
        return 0 if status.get("ok") else 1

    if status.get("ok") and not status.get("hasUpdate") and not force:
        print("[Agent Confluo] Already up to date (pass --force to reinstall anyway).")
        return 0

    method = info["method"]
    cmd: list[str]
    cwd: str | None = None

    if method == "git":
        repo_root = Path(info["repoRoot"])
        if info.get("dirty"):
            print(
                f"[Agent Confluo] Refusing to overwrite uncommitted local changes in {repo_root}. "
                "Commit or stash your edits first, then re-run `confluo update`.",
                file=sys.stderr,
            )
            return 2
        git_bin = shutil.which("git")
        if not git_bin:
            print("[Agent Confluo] `git` binary not found in PATH.", file=sys.stderr)
            return 1
        cmd = [git_bin, "-C", str(repo_root), "pull", "--ff-only"]
        cwd = str(repo_root)
    elif method == "uv":
        uv_bin = shutil.which("uv")
        if not uv_bin:
            print("[Agent Confluo] `uv` binary not found in PATH.", file=sys.stderr)
            return 1
        cmd = [uv_bin, "tool", "upgrade", "agent-confluo", "--reinstall"]
    elif method == "pipx":
        pipx_bin = shutil.which("pipx")
        if not pipx_bin:
            print("[Agent Confluo] `pipx` binary not found in PATH.", file=sys.stderr)
            return 1
        cmd = [pipx_bin, "install", "--force", GITHUB_GIT_INSTALL_URL]
    else:
        cmd = [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--upgrade",
            "--force-reinstall",
            "--no-deps",
            GITHUB_GIT_INSTALL_URL,
        ]

    print(f"[Agent Confluo] Running upgrade: {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=cwd, check=False)
    if proc.returncode != 0:
        print(f"[Agent Confluo] Upgrade command exited with status {proc.returncode}.", file=sys.stderr)
        return proc.returncode

    try:
        cache_path.unlink(missing_ok=True)
    except OSError:
        pass

    print("[Agent Confluo] Upgrade completed successfully.")
    if not no_restart:
        from .service import is_service_installed, restart_service

        if is_service_installed():
            print("[Agent Confluo] Detected installed background service; restarting to load the new version…")
            restart_service()
    return 0


def build_update_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-confluo update",
        description="Opt-in GitHub update checker and safe CLI upgrader for Agent Confluo.",
    )
    p.add_argument(
        "-c",
        "--check",
        action="store_true",
        help="Check GitHub for updates without modifying local installation",
    )
    p.add_argument(
        "--force",
        action="store_true",
        help="Run the upgrade command even if already up to date",
    )
    p.add_argument(
        "--no-restart",
        action="store_true",
        help="Do not automatically restart the background service after upgrading",
    )
    return p


def run_update_cli(argv: list[str]) -> int:
    args = build_update_parser().parse_args(argv)
    return run_self_update(
        check_only=bool(args.check),
        force=bool(args.force),
        no_restart=bool(args.no_restart),
    )
