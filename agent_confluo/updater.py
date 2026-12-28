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
from collections import OrderedDict
from collections.abc import Callable
import http.client
from importlib import metadata as importlib_metadata
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any

from . import __version__
from .cache import default_cache_dir
from .parsers.common import is_safe_regular_file

_INSTALL_INFO_CACHE_LOCK = threading.Lock()
_INSTALL_INFO_CACHE: OrderedDict[tuple[Any, ...], tuple[float, dict[str, Any]]] = OrderedDict()
_INSTALL_INFO_CACHE_MAX = 16
_GIT_INSTALL_INFO_TTL_SEC = 10.0
_GIT_ANCESTOR_CACHE: OrderedDict[tuple[str, str, str], bool] = OrderedDict()
_GIT_ANCESTOR_CACHE_MAX = 64


GITHUB_REPO = "biubiumoli/agent-confluo"
GITHUB_REPO_URL = f"https://github.com/{GITHUB_REPO}"
GITHUB_GIT_INSTALL_URL = f"git+{GITHUB_REPO_URL}"
GITHUB_RELEASES_API = f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest"
GITHUB_MAIN_COMMIT_API = f"https://api.github.com/repos/{GITHUB_REPO}/commits?sha=main&per_page=1"

DEFAULT_UPDATE_COOLDOWN_SEC = 86_400  # 24 hours
MANUAL_BURST_COOLDOWN_SEC = 15
UPDATE_TIMEOUT_SEC = 8.0
LOCAL_HEALTH_PROBE_HOST = "127.0.0.1"
LOCAL_HEALTH_PROBE_PORT = 7890
LOCAL_HEALTH_PROBE_TIMEOUT_SEC = 0.4
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

_SEMVER_RE = re.compile(r"^\s*v?(\d+(?:\.\d+)*)")
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
_FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_TAG_RE = re.compile(r"^v?\d+(?:\.\d+){1,3}$")
_RELEASE_TAG_URL_RE = re.compile(
    rf"^{re.escape(GITHUB_REPO_URL)}/releases/tag/(v?\d+(?:\.\d+){{1,3}})$"
)
_ARCHIVE_COMMIT_URL_RE = re.compile(
    rf"^{re.escape(GITHUB_REPO_URL)}/archive/([0-9a-f]{{40}})\.tar\.gz$"
)
_CLI_VERSION_RE = re.compile(r"agent-confluo\s+v?(\d+(?:\.\d+)*)", re.IGNORECASE)
_PROBE_INSTALLED_SNIPPET = (
    "import importlib.metadata as m, json, sys\n"
    "sys.path = [p for p in sys.path if p not in ('', '.')]\n"
    "import agent_confluo\n"
    "du = None\n"
    "try:\n"
    "    raw = m.distribution('agent-confluo').read_text('direct_url.json')\n"
    "    du = json.loads(raw) if raw else None\n"
    "except Exception:\n"
    "    pass\n"
    "print(json.dumps({'version': str(getattr(agent_confluo, '__version__', '')), 'direct_url': du}))\n"
)
_PROBE_GIT_SNIPPET = (
    "import json, agent_confluo\n"
    "print(json.dumps({'version': str(getattr(agent_confluo, '__version__', '')), 'direct_url': None}))\n"
)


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
        if (
            (u == GITHUB_REPO_URL or u.startswith(f"{GITHUB_REPO_URL}/"))
            and ".." not in u
            and not any(ord(ch) <= 32 or ord(ch) == 127 for ch in u)
        ):
            return u
    return GITHUB_REPO_URL


def _safe_release_tag(tag: Any) -> str:
    if not isinstance(tag, str):
        return ""
    clean = tag.strip()
    return clean if _TAG_RE.fullmatch(clean) else ""


def _canonical_tag_archive_url(tag: str) -> str:
    clean = _safe_release_tag(tag)
    if not clean:
        return ""
    return f"{GITHUB_REPO_URL}/archive/refs/tags/{clean}.tar.gz"


def _canonical_commit_archive_url(sha: str) -> str:
    if not isinstance(sha, str):
        return ""
    clean = sha.strip().lower()
    if not _FULL_SHA_RE.fullmatch(clean):
        return ""
    return f"{GITHUB_REPO_URL}/archive/{clean}.tar.gz"


def _safe_release_wheel_url(url: Any, tag: str) -> str:
    """Validate a GitHub Release wheel URL against the exact canonical repo/tag/filename URL."""
    clean_tag = _safe_release_tag(tag)
    if not clean_tag or not isinstance(url, str):
        return ""
    tag_ver = clean_tag.lstrip("vV")
    expected_name = f"agent_confluo-{tag_ver}-py3-none-any.whl"
    expected_url = f"{GITHUB_REPO_URL}/releases/download/{clean_tag}/{expected_name}"
    return expected_url if url.strip() == expected_url else ""


def _extract_release_wheel_url(rel_obj: dict[str, Any], tag: str) -> str:
    """Return the validated canonical `.whl` asset download URL from a GitHub Release payload."""
    clean_tag = _safe_release_tag(tag)
    if not clean_tag:
        return ""
    tag_ver = clean_tag.lstrip("vV")
    expected_name = f"agent_confluo-{tag_ver}-py3-none-any.whl"
    expected_url = f"{GITHUB_REPO_URL}/releases/download/{clean_tag}/{expected_name}"
    assets = rel_obj.get("assets")
    if not isinstance(assets, list):
        return ""
    for asset in assets:
        if not isinstance(asset, dict):
            continue
        if str(asset.get("name") or "").strip() != expected_name:
            continue
        state = asset.get("state")
        if state is not None and str(state).strip().lower() != "uploaded":
            continue
        size = asset.get("size")
        if isinstance(size, int) and not isinstance(size, bool) and size <= 0:
            continue
        if str(asset.get("browser_download_url") or "").strip() == expected_url:
            return expected_url
    return ""


def _safe_archive_url(url: Any, *, tag: str = "", commit_sha: str = "") -> str:
    if not isinstance(url, str):
        return ""
    raw = url.strip()
    if tag:
        cand = _canonical_tag_archive_url(tag)
        if cand and raw == cand:
            return cand
    if commit_sha:
        cand = _canonical_commit_archive_url(commit_sha)
        if cand and raw == cand:
            return cand
    return ""


def resolve_install_target(status: dict[str, Any] | None) -> str:
    """Resolve the safest lightweight upstream install target URL for uv/pipx/pip.

    Priority (strictly canonical GitHub HTTPS URLs for `GITHUB_REPO` only):
      1. Validated GitHub Release `.whl` asset (~6 MiB, zero build step)
      2. Canonical GitHub Release tag tarball `archive/refs/tags/<tag>.tar.gz` (~19 MiB)
      3. Canonical commit tarball `archive/<40-hex-sha>.tar.gz` (~19 MiB, commit-only mode)
      4. `git+https://github.com/biubiumoli/agent-confluo` fallback
    """
    if isinstance(status, dict):
        source = str(status.get("source") or "")
        if source == "release":
            tag = _safe_release_tag(status.get("latestTag"))
            if not tag:
                m_tag = _RELEASE_TAG_URL_RE.fullmatch(_safe_github_url(status.get("releaseUrl")))
                if m_tag:
                    tag = m_tag.group(1)
            if tag:
                wheel_url = _safe_release_wheel_url(status.get("wheelUrl"), tag)
                if wheel_url:
                    return wheel_url
                archive_url = _safe_archive_url(status.get("archiveUrl"), tag=tag) or _canonical_tag_archive_url(tag)
                if archive_url:
                    return archive_url
        elif source == "commit":
            sha = str(status.get("latestCommitFull") or "").strip().lower()
            archive_url = _safe_archive_url(status.get("archiveUrl"), commit_sha=sha) or _canonical_commit_archive_url(sha)
            if archive_url:
                return archive_url
    return GITHUB_GIT_INSTALL_URL


def _format_raw_command(
    method: str,
    *,
    repo_root: str = "",
    target: str = GITHUB_GIT_INSTALL_URL,
) -> str:
    if method == "git":
        return f"git -C {repo_root} pull --ff-only"
    if method == "uv":
        return f"uv tool install --force --reinstall --refresh {target}"
    if method == "pipx":
        return f"pipx install --force {target}"
    return f"pip install --upgrade --force-reinstall {target}"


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


def _parse_direct_url_obj(obj: Any) -> dict[str, Any]:
    """Parse a PEP 610 `direct_url.json` object into normalized install-origin metadata."""
    empty = {
        "commit": "",
        "directUrl": "",
        "editable": False,
        "sourceKind": "",
        "isLocal": False,
    }
    if not isinstance(obj, dict):
        return empty

    url = str(obj.get("url") or "").strip()
    is_local = url.lower().startswith("file://")
    vcs = obj.get("vcs_info")
    dir_info = obj.get("dir_info")
    archive_info = obj.get("archive_info")

    commit = ""
    if isinstance(vcs, dict):
        cid = str(vcs.get("commit_id") or "").strip().lower()
        if _SHA_RE.fullmatch(cid):
            commit = cid
    if not commit and url:
        m_arc = _ARCHIVE_COMMIT_URL_RE.fullmatch(url)
        if m_arc:
            commit = m_arc.group(1)

    editable = bool(isinstance(dir_info, dict) and dir_info.get("editable"))
    if is_local:
        if editable:
            source_kind = "editable_local"
        elif isinstance(dir_info, dict):
            source_kind = "local_dir"
        elif isinstance(archive_info, dict):
            source_kind = "local_archive"
        elif isinstance(vcs, dict):
            source_kind = "local_git"
        else:
            source_kind = "local_archive"
    elif isinstance(vcs, dict):
        source_kind = "git"
    elif isinstance(archive_info, dict):
        source_kind = "remote_archive"
    elif url:
        source_kind = "remote"
    else:
        source_kind = ""

    return {
        "commit": commit,
        "directUrl": url,
        "editable": editable,
        "sourceKind": source_kind,
        "isLocal": is_local,
    }


def _read_pep610_origin(
    *,
    pkg_file: Path | None = None,
    direct_url_obj: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Read PEP 610 `direct_url.json` metadata without leaking host interpreter state into synthetic tests."""
    if direct_url_obj is not None:
        return _parse_direct_url_obj(direct_url_obj)

    if pkg_file is not None:
        try:
            site_pkgs = pkg_file.resolve().parent.parent
            if site_pkgs.is_dir():
                for pattern in ("agent_confluo-*.dist-info", "agent-confluo-*.dist-info"):
                    for dist_dir in sorted(site_pkgs.glob(pattern)):
                        du_path = dist_dir / "direct_url.json"
                        if is_safe_regular_file(du_path):
                            raw = du_path.read_text(encoding="utf-8")
                            return _parse_direct_url_obj(json.loads(raw))
        except Exception:
            pass
        return _parse_direct_url_obj(None)

    try:
        dist = importlib_metadata.distribution("agent-confluo")
        raw = dist.read_text("direct_url.json")
        if raw:
            return _parse_direct_url_obj(json.loads(raw))
    except Exception:
        pass
    return _parse_direct_url_obj(None)


def _read_pep610_commit() -> str:
    """Read VCS or canonical archive commit SHA recorded in PEP 610 direct_url.json if present."""
    return str(_read_pep610_origin().get("commit") or "")


def _resolve_git_dir(repo_root: Path) -> Path | None:
    dot_git = repo_root / ".git"
    try:
        if dot_git.is_dir():
            return dot_git
        if dot_git.is_file():
            txt = dot_git.read_text(encoding="utf-8", errors="ignore").strip()
            if txt.lower().startswith("gitdir:"):
                raw = txt.split(":", 1)[1].strip()
                p = Path(raw)
                return p if p.is_absolute() else (repo_root / p).resolve()
    except OSError:
        pass
    return None


def _git_repo_stat_sig(repo_root: Path) -> tuple[Any, ...] | None:
    """Fast stat signature of `.git/HEAD`, active branch ref, `packed-refs`, and `index` (zero subprocesses)."""
    git_dir = _resolve_git_dir(repo_root)
    if git_dir is None:
        return None
    head_p = git_dir / "HEAD"
    try:
        hst = head_p.stat()
        head_txt = head_p.read_text(encoding="utf-8", errors="ignore").strip()
    except OSError:
        return (str(git_dir), 0, 0, "")
    ref_m = ref_s = pr_m = pr_s = idx_m = idx_s = 0
    if head_txt.startswith("ref:"):
        ref_rel = head_txt[4:].strip()
        if ref_rel and not ref_rel.startswith("/") and ".." not in Path(ref_rel).parts:
            try:
                rst = (git_dir / ref_rel).stat()
                ref_m, ref_s = rst.st_mtime_ns, rst.st_size
            except OSError:
                pass
    try:
        pst = (git_dir / "packed-refs").stat()
        pr_m, pr_s = pst.st_mtime_ns, pst.st_size
    except OSError:
        pass
    try:
        ist = (git_dir / "index").stat()
        idx_m, idx_s = ist.st_mtime_ns, ist.st_size
    except OSError:
        pass
    return (str(git_dir), hst.st_mtime_ns, hst.st_size, head_txt, ref_m, ref_s, pr_m, pr_s, idx_m, idx_s)


def detect_install_info(
    *,
    pkg_file: Path | None = None,
    python_exe: str | None = None,
    direct_url_obj: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Detect how Agent Confluo is installed (git / uv / pipx / pip), origin metadata, and local commit SHA."""
    pkg_path = (pkg_file or Path(__file__)).resolve()
    repo_root = pkg_path.parent.parent
    raw_exe_path = Path(python_exe or sys.executable)
    raw_exe_str = str(raw_exe_path).replace("\\", "/").lower()
    res_exe_str = str(raw_exe_path.resolve()).replace("\\", "/").lower()
    pkg_str = str(pkg_path).replace("\\", "/").lower()

    git_sig = _git_repo_stat_sig(repo_root)
    is_git_repo = git_sig is not None or (repo_root / ".git").exists()
    du_sig = (
        json.dumps(direct_url_obj, sort_keys=True, separators=(",", ":"))
        if direct_url_obj is not None
        else None
    )
    cache_key: tuple[Any, ...] = (str(pkg_path), raw_exe_str, du_sig, git_sig, is_git_repo)
    now_mono = time.monotonic()
    with _INSTALL_INFO_CACHE_LOCK:
        hit = _INSTALL_INFO_CACHE.get(cache_key)
        if hit is not None:
            cached_at, cached_info = hit
            if (not is_git_repo) or (now_mono - cached_at) < _GIT_INSTALL_INFO_TTL_SEC:
                _INSTALL_INFO_CACHE.move_to_end(cache_key)
                return dict(cached_info)
            _INSTALL_INFO_CACHE.pop(cache_key, None)

    method = "pip"
    local_commit = ""
    branch = ""
    dirty = False
    origin = _read_pep610_origin(pkg_file=pkg_file, direct_url_obj=direct_url_obj)
    source_kind = str(origin.get("sourceKind") or "")
    editable = bool(origin.get("editable"))
    is_local_source = bool(origin.get("isLocal"))

    exe_venv_root = raw_exe_path.parent.parent
    has_uv_receipt = (exe_venv_root / "uv-receipt.toml").is_file()
    has_pipx_meta = (exe_venv_root / "pipx_metadata.json").is_file()

    # Check git working tree FIRST so editable installs (`uv tool install -e .`,
    # `pipx install -e .`, `pip install -e .`) pointing at a local git checkout
    # are never overwritten with a remote wheel/tarball.
    if is_git_repo:
        method = "git"
        source_kind = "editable_git" if editable else "git_checkout"
        rc, head_sha = _run_git(repo_root, ["rev-parse", "HEAD"])
        if rc == 0 and _SHA_RE.fullmatch(head_sha.lower()):
            local_commit = head_sha.lower()
        rc_b, br = _run_git(repo_root, ["rev-parse", "--abbrev-ref", "HEAD"])
        if rc_b == 0:
            branch = br
        rc_s, st = _run_git(repo_root, ["status", "--porcelain"])
        if rc_s == 0 and st:
            dirty = True
    elif (
        has_uv_receipt
        or "/uv/tools/agent-confluo/" in raw_exe_str
        or "/uv/tools/agent-confluo/" in res_exe_str
        or "/uv/tools/agent-confluo/" in pkg_str
    ):
        method = "uv"
        local_commit = str(origin.get("commit") or "")
    elif (
        has_pipx_meta
        or "/pipx/venvs/agent-confluo/" in raw_exe_str
        or "/pipx/venvs/agent-confluo/" in res_exe_str
        or "/pipx/venvs/agent-confluo/" in pkg_str
    ):
        method = "pipx"
        local_commit = str(origin.get("commit") or "")
    else:
        local_commit = str(origin.get("commit") or "")

    cli_cmd = "python3 -m agent_confluo update" if (method == "git" and not shutil.which("confluo")) else "confluo update"
    raw_cmd = _format_raw_command(
        method,
        repo_root=str(repo_root) if method == "git" else "",
        target=GITHUB_GIT_INSTALL_URL,
    )

    result = {
        "method": method,
        "repoRoot": str(repo_root) if method == "git" else "",
        "commit": local_commit,
        "commitShort": local_commit[:7] if local_commit else "",
        "branch": branch,
        "dirty": dirty,
        "editable": editable,
        "sourceKind": source_kind,
        "isLocalSource": is_local_source,
        "upgradeCommand": cli_cmd,
        "rawCommand": raw_cmd,
    }
    with _INSTALL_INFO_CACHE_LOCK:
        _INSTALL_INFO_CACHE[cache_key] = (time.monotonic(), dict(result))
        _INSTALL_INFO_CACHE.move_to_end(cache_key)
        while len(_INSTALL_INFO_CACHE) > _INSTALL_INFO_CACHE_MAX:
            _INSTALL_INFO_CACHE.popitem(last=False)
    return result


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
    """Re-evaluate `hasUpdate` and re-validate download URLs against the running version/commit."""
    out = dict(cached)
    cur_ver = __version__
    cur_sha = str(install_info.get("commit") or "")
    out["currentVersion"] = cur_ver
    out["currentCommit"] = cur_sha[:7] if cur_sha else ""
    out["installMethod"] = install_info["method"]
    out["installSourceKind"] = str(install_info.get("sourceKind") or "")
    out["upgradeCommand"] = install_info["upgradeCommand"]
    out["repoUrl"] = GITHUB_REPO_URL
    out["releaseUrl"] = _safe_github_url(out.get("releaseUrl"))

    source = str(out.get("source") or "")
    if source == "release":
        tag = _safe_release_tag(out.get("latestTag"))
        if not tag:
            m_tag = _RELEASE_TAG_URL_RE.fullmatch(out["releaseUrl"])
            if m_tag:
                tag = m_tag.group(1)
        out["latestTag"] = tag
        out["wheelUrl"] = _safe_release_wheel_url(out.get("wheelUrl"), tag)
        out["archiveUrl"] = _safe_archive_url(out.get("archiveUrl"), tag=tag) or _canonical_tag_archive_url(tag)
        out["hasUpdate"] = is_newer_version(out.get("latestVersion"), cur_ver)
    elif source == "commit":
        latest_full = str(out.get("latestCommitFull") or out.get("latestCommit") or "").lower()
        out["latestTag"] = ""
        out["wheelUrl"] = ""
        out["archiveUrl"] = _safe_archive_url(out.get("archiveUrl"), commit_sha=latest_full) or _canonical_commit_archive_url(latest_full)
        if not cur_sha or not latest_full:
            out["hasUpdate"] = False
        elif latest_full.startswith(cur_sha) or cur_sha.startswith(latest_full):
            out["hasUpdate"] = False
        elif install_info["method"] == "git" and install_info.get("repoRoot"):
            anc_key = (str(install_info["repoRoot"]), cur_sha, latest_full)
            with _INSTALL_INFO_CACHE_LOCK:
                is_anc = _GIT_ANCESTOR_CACHE.get(anc_key)
                if is_anc is not None:
                    _GIT_ANCESTOR_CACHE.move_to_end(anc_key)
            if is_anc is None:
                rc, _ = _run_git(Path(install_info["repoRoot"]), ["merge-base", "--is-ancestor", latest_full, "HEAD"])
                is_anc = rc == 0
                with _INSTALL_INFO_CACHE_LOCK:
                    _GIT_ANCESTOR_CACHE[anc_key] = is_anc
                    _GIT_ANCESTOR_CACHE.move_to_end(anc_key)
                    while len(_GIT_ANCESTOR_CACHE) > _GIT_ANCESTOR_CACHE_MAX:
                        _GIT_ANCESTOR_CACHE.popitem(last=False)
            out["hasUpdate"] = not is_anc
        else:
            out["hasUpdate"] = True
    else:
        out["latestTag"] = ""
        out["wheelUrl"] = ""
        out["archiveUrl"] = ""
        out["hasUpdate"] = False

    target = resolve_install_target(out)
    out["installTarget"] = target
    out["rawCommand"] = _format_raw_command(
        install_info["method"],
        repo_root=str(install_info.get("repoRoot") or ""),
        target=target,
    )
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
        "latestTag": "",
        "latestCommit": "",
        "latestCommitFull": "",
        "hasUpdate": False,
        "source": "",
        "summary": "",
        "publishedAt": "",
        "releaseUrl": GITHUB_REPO_URL,
        "repoUrl": GITHUB_REPO_URL,
        "wheelUrl": "",
        "archiveUrl": "",
        "installTarget": GITHUB_GIT_INSTALL_URL,
        "installMethod": info["method"],
        "installSourceKind": str(info.get("sourceKind") or ""),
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
            clean_tag = _safe_release_tag(tag)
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
                "latestTag": clean_tag,
                "latestCommit": "",
                "latestCommitFull": "",
                "wheelUrl": _extract_release_wheel_url(rel_obj, clean_tag),
                "archiveUrl": _canonical_tag_archive_url(clean_tag),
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
                    "latestTag": "",
                    "latestCommit": sha[:7],
                    "latestCommitFull": sha,
                    "wheelUrl": "",
                    "archiveUrl": _canonical_commit_archive_url(sha),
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
                "latestTag": final["latestTag"],
                "latestCommit": final["latestCommit"],
                "latestCommitFull": final["latestCommitFull"],
                "wheelUrl": final["wheelUrl"],
                "archiveUrl": final["archiveUrl"],
                "summary": final["summary"],
                "publishedAt": final["publishedAt"],
                "releaseUrl": final["releaseUrl"],
            },
        )
    except Exception:
        pass
    return final


def _probe_installed_package(
    *,
    method: str,
    repo_root: str = "",
    python_exe: str | None = None,
    timeout: float = 10.0,
) -> tuple[bool, str, str, dict[str, Any] | None, str]:
    """Inspect the newly installed version & commit in a fresh subprocess (never stale in-memory state)."""
    py_bin = python_exe or sys.executable
    if method == "git" and repo_root:
        repo_path = Path(repo_root)
        env = dict(os.environ)
        existing_pp = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root
        try:
            proc = subprocess.run(
                [py_bin, "-c", _PROBE_GIT_SNIPPET],
                cwd=repo_root,
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                obj = json.loads(proc.stdout.strip().splitlines()[-1])
                ver = str(obj.get("version") or "").strip()
                rc_g, head_sha = _run_git(repo_path, ["rev-parse", "HEAD"])
                commit = head_sha.lower() if (rc_g == 0 and _SHA_RE.fullmatch(head_sha.lower())) else ""
                if ver:
                    return True, ver, commit, None, ""
            err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:200]
            return False, "", "", None, err
        except Exception as exc:
            return False, "", "", None, str(exc)[:200]

    # For uv / pipx / pip: invoke un-resolved venv interpreter from its own bin dir so cwd cannot shadow site-packages
    probe_err = ""
    py_path = Path(py_bin)
    if py_path.exists():
        run_cwd = str(py_path.parent) if py_path.parent.is_dir() else None
        try:
            proc = subprocess.run(
                [py_bin, "-c", _PROBE_INSTALLED_SNIPPET],
                cwd=run_cwd,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                obj = json.loads(proc.stdout.strip().splitlines()[-1])
                ver = str(obj.get("version") or "").strip()
                du = obj.get("direct_url") if isinstance(obj.get("direct_url"), dict) else None
                commit = str(_parse_direct_url_obj(du).get("commit") or "")
                if ver:
                    return True, ver, commit, du, ""
            probe_err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:200]
        except Exception as exc:
            probe_err = str(exc)[:200]
    else:
        probe_err = f"interpreter not found: {py_bin}"

    # Fallback: query installed CLI entrypoint `--version` if interpreter path changed
    cli_bin = shutil.which("confluo") or shutil.which("agent-confluo")
    if cli_bin:
        try:
            proc = subprocess.run(
                [cli_bin, "--version"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            )
            raw_out = (proc.stdout or proc.stderr or "").strip()
            m_ver = _CLI_VERSION_RE.search(raw_out)
            if proc.returncode == 0 and m_ver:
                return True, m_ver.group(1), "", None, ""
        except Exception:
            pass

    return False, "", "", None, probe_err or "could not determine installed version"


def _warn_if_path_shadowed(upgraded_version: str) -> None:
    """Warn if `confluo` on PATH points to an older installation shadowing the upgraded environment."""
    cli_bin = shutil.which("confluo")
    if not cli_bin or not upgraded_version:
        return
    try:
        proc = subprocess.run(
            [cli_bin, "--version"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
        )
        raw_out = (proc.stdout or proc.stderr or "").strip()
        m_ver = _CLI_VERSION_RE.search(raw_out)
        if proc.returncode == 0 and m_ver:
            cli_ver = m_ver.group(1)
            if is_newer_version(upgraded_version, cli_ver):
                print(
                    f"[Agent Confluo] Warning: `confluo` on PATH ({cli_bin}) still reports v{cli_ver} "
                    f"while this environment is now v{upgraded_version}. Check your PATH order.",
                    file=sys.stderr,
                )
    except Exception:
        pass


def probe_local_running_server(
    *,
    host: str = LOCAL_HEALTH_PROBE_HOST,
    port: int = LOCAL_HEALTH_PROBE_PORT,
    timeout: float = LOCAL_HEALTH_PROBE_TIMEOUT_SEC,
) -> dict[str, Any] | None:
    """Strictly loopback-only fast probe of `/api/health` bypassing any HTTP_PROXY env vars."""
    clean_host = (host or "").strip()
    if clean_host not in _LOOPBACK_HOSTS:
        return None
    if not isinstance(port, int) or isinstance(port, bool) or not (1 <= port <= 65535):
        return None
    host_disp = f"[{clean_host}]" if ":" in clean_host else clean_host
    conn: http.client.HTTPConnection | None = None
    try:
        conn = http.client.HTTPConnection(clean_host, port, timeout=timeout)
        conn.request(
            "GET",
            "/api/health",
            headers={
                "Host": f"{host_disp}:{port}",
                "Connection": "close",
            },
        )
        resp = conn.getresponse()
        if resp.status != 200:
            return None
        raw = resp.read(4096).decode("utf-8", "replace")
        data = json.loads(raw)
        if not isinstance(data, dict) or data.get("ok") is not True:
            return None
        ver = str(data.get("version") or "").strip()
        if not ver:
            return None
        return {
            "host": clean_host,
            "port": port,
            "url": f"http://{host_disp}:{port}",
            "version": ver,
            "mode": str(data.get("mode") or ""),
        }
    except Exception:
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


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


def _format_ver_label(version: str, commit: str = "") -> str:
    lbl = f"v{version}" if version else "unknown"
    if commit:
        lbl += f" ({commit[:7]})"
    return lbl


def run_self_update(*, check_only: bool = False, force: bool = False, no_restart: bool = False) -> int:
    info = detect_install_info()
    cache_path = default_update_cache_path()
    status = check_for_updates(cache_path, force=True, install_info=info)
    _print_update_report(status)

    if check_only:
        return 0 if status.get("ok") else 1

    had_update = bool(status.get("ok") and status.get("hasUpdate"))
    if status.get("ok") and not had_update and not force:
        print("[Agent Confluo] Already up to date (pass --force to reinstall anyway).")
        return 0

    method = info["method"]
    target = resolve_install_target(status)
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
    else:
        if info.get("editable"):
            manual_cmd = _format_raw_command(method, target=target)
            print(
                "[Agent Confluo] Refusing to overwrite an editable local installation (non-git directory). "
                f"To replace it with upstream GitHub explicitly, run:\n  {manual_cmd}",
                file=sys.stderr,
            )
            return 2
        if method == "uv":
            uv_bin = shutil.which("uv")
            if not uv_bin:
                print("[Agent Confluo] `uv` binary not found in PATH.", file=sys.stderr)
                return 1
            if info.get("isLocalSource"):
                print(
                    f"[Agent Confluo] Current uv install points to a local source ({info.get('sourceKind') or 'local'}); "
                    f"switching to upstream {target}…",
                    flush=True,
                )
            cmd = [uv_bin, "tool", "install", "--force", "--reinstall", "--refresh", target]
        elif method == "pipx":
            pipx_bin = shutil.which("pipx")
            if not pipx_bin:
                print("[Agent Confluo] `pipx` binary not found in PATH.", file=sys.stderr)
                return 1
            cmd = [pipx_bin, "install", "--force", target]
        else:
            cmd = [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--upgrade",
                "--force-reinstall",
                target,
            ]

    before_ver = __version__
    before_commit = str(info.get("commit") or "")

    print(f"[Agent Confluo] Running upgrade: {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=cwd, check=False)
    if proc.returncode != 0:
        print(f"[Agent Confluo] Upgrade command exited with status {proc.returncode}.", file=sys.stderr)
        return proc.returncode

    probe_ok, after_ver, after_commit, _after_du, probe_err = _probe_installed_package(
        method=method,
        repo_root=str(info.get("repoRoot") or ""),
    )
    if not probe_ok or not after_ver:
        print(
            f"[Agent Confluo] Upgrade command exited 0, but post-upgrade verification failed ({probe_err}).",
            file=sys.stderr,
        )
        return 1

    src = str(status.get("source") or "")
    expected_ver = str(status.get("latestVersion") or "")
    expected_commit = str(status.get("latestCommitFull") or "").lower()

    if had_update and src == "release" and expected_ver and is_newer_version(expected_ver, after_ver):
        print(
            f"[Agent Confluo] Upgrade verification failed: installed version is still v{after_ver} "
            f"(expected v{expected_ver}).",
            file=sys.stderr,
        )
        return 1

    if (
        had_update
        and src == "commit"
        and expected_commit
        and after_commit
        and before_commit
        and (after_commit.startswith(before_commit) or before_commit.startswith(after_commit))
        and not is_newer_version(after_ver, before_ver)
    ):
        print(
            f"[Agent Confluo] Upgrade verification failed: installed commit is still {after_commit[:7]} "
            f"(expected {expected_commit[:7]}).",
            file=sys.stderr,
        )
        return 1

    try:
        cache_path.unlink(missing_ok=True)
    except OSError:
        pass

    before_lbl = _format_ver_label(before_ver, before_commit)
    after_lbl = _format_ver_label(after_ver, after_commit)
    changed = (after_ver != before_ver) or bool(after_commit and after_commit != before_commit)
    if changed:
        print(f"[Agent Confluo] Upgrade verified: {before_lbl} -> {after_lbl}.")
    else:
        print(f"[Agent Confluo] Reinstall verified: {after_lbl}.")

    if method != "git":
        _warn_if_path_shadowed(after_ver)

    from .service import is_service_installed, read_server_pid_file, restart_service

    if is_service_installed():
        if not no_restart:
            print("[Agent Confluo] Detected installed background service; restarting to load the new version…")
            rc_restart = restart_service()
            if isinstance(rc_restart, int) and rc_restart != 0:
                print(
                    f"[Agent Confluo] Warning: background service restart failed (exit {rc_restart}); "
                    f"run `confluo service restart` to load v{after_ver}.",
                    file=sys.stderr,
                )
                return rc_restart
        else:
            print(
                f"[Agent Confluo] Background service was not restarted (--no-restart); "
                f"run `confluo service restart` to load v{after_ver}."
            )
    else:
        probe_candidates: list[tuple[str, int]] = []
        for pid_info in (
            read_server_pid_file(foreground_only=True),
            read_server_pid_file(managed_only=True),
        ):
            if pid_info is not None:
                ep = (str(pid_info["host"]), int(pid_info["port"]))
                if ep not in probe_candidates:
                    probe_candidates.append(ep)
        default_ep = (LOCAL_HEALTH_PROBE_HOST, LOCAL_HEALTH_PROBE_PORT)
        if default_ep not in probe_candidates:
            probe_candidates.append(default_ep)
        running: dict[str, Any] | None = None
        for cand_host, cand_port in probe_candidates:
            if cand_host == LOCAL_HEALTH_PROBE_HOST and cand_port == LOCAL_HEALTH_PROBE_PORT:
                running = probe_local_running_server()
            else:
                running = probe_local_running_server(host=cand_host, port=cand_port)
            if running is not None:
                break
        if running is not None:
            print(
                f"[Agent Confluo] Note: an unmanaged Agent Confluo process (v{running['version']}) "
                f"is still running at {running['url']}."
            )
            print(
                f"[Agent Confluo] Restart that process (stop it with Ctrl+C and run `confluo`, "
                f"or enable `confluo service install`) so the browser loads v{after_ver}."
            )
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
