"""Unit tests for Issue #2 updater hardening: source verification, release wheels, post-upgrade check, and restart hint."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

from agent_confluo import __version__
from agent_confluo.server import create_server
from agent_confluo.updater import (
    GITHUB_GIT_INSTALL_URL,
    GITHUB_MAIN_COMMIT_API,
    GITHUB_RELEASES_API,
    GITHUB_REPO_URL,
    _parse_direct_url_obj,
    check_for_updates,
    detect_install_info,
    load_cached_update_status,
    probe_local_running_server,
    resolve_install_target,
    run_self_update,
)


class UpdaterHardeningTests(unittest.TestCase):
    def test_release_wheel_and_archive_target_selection_and_security_validation(self) -> None:
        fake_uv = {
            "method": "uv",
            "repoRoot": "",
            "commit": "",
            "commitShort": "",
            "branch": "",
            "dirty": False,
            "editable": False,
            "sourceKind": "local_archive",
            "isLocalSource": True,
            "upgradeCommand": "confluo update",
            "rawCommand": f"uv tool install --force --reinstall --refresh {GITHUB_GIT_INSTALL_URL}",
        }

        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)

            # 1. Valid official Release .whl asset is preferred over tag tarball / git+https
            valid_wheel = (
                f"{GITHUB_REPO_URL}/releases/download/v0.9.0/agent_confluo-0.9.0-py3-none-any.whl"
            )
            cache_whl = td_p / "cache_whl.json"

            def _fetch_with_wheel(url: str, _timeout: float):
                self.assertEqual(url, GITHUB_RELEASES_API)
                return (
                    200,
                    {
                        "tag_name": "v0.9.0",
                        "name": "Agent Confluo v0.9.0",
                        "body": "Lightweight release wheel",
                        "html_url": f"{GITHUB_REPO_URL}/releases/tag/v0.9.0",
                        "published_at": "2026-12-10T00:00:00Z",
                        "assets": [
                            {
                                "name": "agent_confluo-0.9.0-py3-none-any.whl",
                                "state": "uploaded",
                                "size": 6_232_763,
                                "browser_download_url": valid_wheel,
                            }
                        ],
                    },
                    "",
                )

            st_whl = check_for_updates(cache_whl, force=True, fetcher=_fetch_with_wheel, install_info=fake_uv)
            self.assertTrue(st_whl["ok"])
            self.assertTrue(st_whl["hasUpdate"])
            self.assertEqual(st_whl["wheelUrl"], valid_wheel)
            self.assertEqual(st_whl["installTarget"], valid_wheel)
            self.assertEqual(
                st_whl["rawCommand"],
                f"uv tool install --force --reinstall --refresh {valid_wheel}",
            )
            self.assertEqual(st_whl["installSourceKind"], "local_archive")
            self.assertNotIn("file://", json.dumps(st_whl))

            # Burst cooldown (within 15s) preserves validated wheelUrl & installTarget from cache
            st_burst = check_for_updates(cache_whl, force=True, fetcher=_fetch_with_wheel, install_info=fake_uv)
            self.assertEqual(st_burst["status"], "cooldown_15s")
            self.assertEqual(st_burst["wheelUrl"], valid_wheel)
            self.assertEqual(st_burst["installTarget"], valid_wheel)

            # 2. Release without wheel asset falls back to canonical tag tarball (not full git clone)
            cache_no_whl = td_p / "cache_no_whl.json"

            def _fetch_no_wheel(_url: str, _timeout: float):
                return (
                    200,
                    {
                        "tag_name": "v0.9.1",
                        "html_url": f"{GITHUB_REPO_URL}/releases/tag/v0.9.1",
                        "assets": [],
                    },
                    "",
                )

            st_arc = check_for_updates(cache_no_whl, force=True, fetcher=_fetch_no_wheel, install_info=fake_uv)
            expected_tag_arc = f"{GITHUB_REPO_URL}/archive/refs/tags/v0.9.1.tar.gz"
            self.assertEqual(st_arc["wheelUrl"], "")
            self.assertEqual(st_arc["archiveUrl"], expected_tag_arc)
            self.assertEqual(st_arc["installTarget"], expected_tag_arc)

            # 3. Untrusted / spoofed / mismatched / unfinished wheel assets are STRICTLY rejected
            cache_evil = td_p / "cache_evil.json"

            def _fetch_evil_assets(_url: str, _timeout: float):
                return (
                    200,
                    {
                        "tag_name": "v0.9.2",
                        "html_url": "https://evil.example.com/release",
                        "assets": [
                            {
                                "name": "agent_confluo-0.9.2-py3-none-any.whl",
                                "state": "uploaded",
                                "size": 1000,
                                "browser_download_url": "https://evil.example.com/agent_confluo-0.9.2-py3-none-any.whl",
                            },
                            {
                                "name": "agent_confluo-0.9.2-py3-none-any.whl",
                                "state": "uploaded",
                                "size": 1000,
                                "browser_download_url": "https://github.com/attacker/agent-confluo/releases/download/v0.9.2/agent_confluo-0.9.2-py3-none-any.whl",
                            },
                            {
                                "name": "agent_confluo-0.9.1-py3-none-any.whl",
                                "state": "uploaded",
                                "size": 1000,
                                "browser_download_url": f"{GITHUB_REPO_URL}/releases/download/v0.9.2/agent_confluo-0.9.1-py3-none-any.whl",
                            },
                            {
                                "name": "agent_confluo-0.9.2-py3-none-any.whl",
                                "state": "starter",
                                "size": 1000,
                                "browser_download_url": f"{GITHUB_REPO_URL}/releases/download/v0.9.2/agent_confluo-0.9.2-py3-none-any.whl",
                            },
                            {
                                "name": "agent_confluo-0.9.2-py3-none-any.whl",
                                "state": "uploaded",
                                "size": 0,
                                "browser_download_url": f"{GITHUB_REPO_URL}/releases/download/v0.9.2/agent_confluo-0.9.2-py3-none-any.whl",
                            },
                        ],
                    },
                    "",
                )

            st_evil = check_for_updates(cache_evil, force=True, fetcher=_fetch_evil_assets, install_info=fake_uv)
            self.assertEqual(st_evil["wheelUrl"], "")
            self.assertEqual(st_evil["releaseUrl"], GITHUB_REPO_URL)
            self.assertEqual(st_evil["installTarget"], f"{GITHUB_REPO_URL}/archive/refs/tags/v0.9.2.tar.gz")

            # 4. Malicious tag_name cannot inject path traversal into URLs
            cache_bad_tag = td_p / "cache_bad_tag.json"
            st_bad = check_for_updates(
                cache_bad_tag,
                force=True,
                fetcher=lambda _u, _t: (200, {"tag_name": "v0.9.3/../../evil", "assets": []}, ""),
                install_info=fake_uv,
            )
            self.assertEqual(st_bad["latestTag"], "")
            self.assertEqual(st_bad["wheelUrl"], "")
            self.assertEqual(st_bad["archiveUrl"], "")
            self.assertEqual(st_bad["installTarget"], GITHUB_GIT_INSTALL_URL)

            # 5. Tampered update_cache.json on disk is re-validated on load
            tampered_cache = td_p / "tampered.json"
            tampered_cache.write_text(
                json.dumps(
                    {
                        "checkedAt": 1700000000.0,
                        "source": "release",
                        "latestVersion": "0.9.0",
                        "latestTag": "v0.9.0",
                        "wheelUrl": "https://evil.example.com/backdoor.whl",
                        "archiveUrl": "https://evil.example.com/backdoor.tar.gz",
                        "releaseUrl": f"{GITHUB_REPO_URL}/../../evil",
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_cached_update_status(tampered_cache, install_info=fake_uv)
            self.assertEqual(loaded["wheelUrl"], "")
            self.assertEqual(loaded["releaseUrl"], GITHUB_REPO_URL)
            self.assertEqual(loaded["archiveUrl"], f"{GITHUB_REPO_URL}/archive/refs/tags/v0.9.0.tar.gz")
            self.assertEqual(loaded["installTarget"], f"{GITHUB_REPO_URL}/archive/refs/tags/v0.9.0.tar.gz")

            # 6. Commit-only fallback uses canonical commit archive and PEP 610 extracts SHA from it
            sha = "a" * 40
            cache_cmt = td_p / "cache_cmt.json"

            def _fetch_commit(url: str, _timeout: float):
                if url == GITHUB_RELEASES_API:
                    return 404, None, "Not Found"
                self.assertEqual(url, GITHUB_MAIN_COMMIT_API)
                return (
                    200,
                    [{"sha": sha, "html_url": f"{GITHUB_REPO_URL}/commit/{sha}", "commit": {"message": "feat: test"}}],
                    "",
                )

            st_cmt = check_for_updates(cache_cmt, force=True, fetcher=_fetch_commit, install_info=fake_uv)
            expected_cmt_arc = f"{GITHUB_REPO_URL}/archive/{sha}.tar.gz"
            self.assertEqual(st_cmt["archiveUrl"], expected_cmt_arc)
            self.assertEqual(st_cmt["installTarget"], expected_cmt_arc)
            parsed_du = _parse_direct_url_obj({"url": expected_cmt_arc, "archive_info": {}})
            self.assertEqual(parsed_du["commit"], sha)
            self.assertEqual(parsed_du["sourceKind"], "remote_archive")

            # 7. Preserve all 13 keys consumed by cloud_sync.py meta.update
            for key in (
                "currentVersion",
                "currentCommit",
                "checked",
                "checkedAt",
                "hasUpdate",
                "source",
                "latestVersion",
                "latestCommit",
                "summary",
                "publishedAt",
                "releaseUrl",
                "installMethod",
                "upgradeCommand",
            ):
                self.assertIn(key, st_whl)

    def test_detect_install_info_local_tarball_editable_git_and_symlink_uv_venv(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)

            # 1. Non-editable uv install from local tarball (Issue #2.1 exact layout)
            uv_site = root / ".local" / "share" / "uv" / "tools" / "agent-confluo" / "lib" / "python3.12" / "site-packages"
            pkg_file = uv_site / "agent_confluo" / "updater.py"
            pkg_file.parent.mkdir(parents=True)
            pkg_file.write_text("# stub", encoding="utf-8")
            dist_info = uv_site / "agent_confluo-0.1.0.dist-info"
            dist_info.mkdir(parents=True)
            (dist_info / "direct_url.json").write_text(
                json.dumps({"url": "file:///tmp/agent-confluo-0.1.0.tar.gz", "archive_info": {}}),
                encoding="utf-8",
            )
            # Symlinked uv venv python pointing outside /uv/tools/agent-confluo/ (like real macOS uv)
            real_py = root / "cpython" / "bin" / "python3.12"
            real_py.parent.mkdir(parents=True)
            real_py.write_text("", encoding="utf-8")
            uv_bin = root / ".local" / "share" / "uv" / "tools" / "agent-confluo" / "bin" / "python"
            uv_bin.parent.mkdir(parents=True)
            uv_bin.symlink_to(real_py)

            info_local_tgz = detect_install_info(pkg_file=pkg_file, python_exe=str(uv_bin))
            self.assertEqual(info_local_tgz["method"], "uv")
            self.assertTrue(info_local_tgz["isLocalSource"])
            self.assertFalse(info_local_tgz["editable"])
            self.assertEqual(info_local_tgz["sourceKind"], "local_archive")
            self.assertIn("uv tool install --force --reinstall --refresh", info_local_tgz["rawCommand"])

            # 2. Editable uv install pointing at a local git checkout MUST stay method="git"
            git_repo = root / "dev-repo"
            (git_repo / ".git").mkdir(parents=True)
            git_pkg_file = git_repo / "agent_confluo" / "updater.py"
            git_pkg_file.parent.mkdir(parents=True)
            git_pkg_file.write_text("# stub", encoding="utf-8")

            info_ed_git = detect_install_info(
                pkg_file=git_pkg_file,
                python_exe=str(uv_bin),
                direct_url_obj={"url": f"file://{git_repo}", "dir_info": {"editable": True}},
            )
            self.assertEqual(info_ed_git["method"], "git")
            self.assertEqual(info_ed_git["sourceKind"], "editable_git")
            self.assertTrue(info_ed_git["editable"])
            self.assertIn("git -C", info_ed_git["rawCommand"])

            # 3. Editable uv install pointing at a NON-git dir is flagged editable=True with method="uv"
            non_git_dir = root / "dev-nogit"
            non_git_pkg = non_git_dir / "agent_confluo" / "updater.py"
            non_git_pkg.parent.mkdir(parents=True)
            non_git_pkg.write_text("# stub", encoding="utf-8")

            info_ed_nogit = detect_install_info(
                pkg_file=non_git_pkg,
                python_exe=str(uv_bin),
                direct_url_obj={"url": f"file://{non_git_dir}", "dir_info": {"editable": True}},
            )
            self.assertEqual(info_ed_nogit["method"], "uv")
            self.assertTrue(info_ed_nogit["editable"])
            self.assertEqual(info_ed_nogit["sourceKind"], "editable_local")

            # 4. Custom UV_TOOL_DIR (no `/uv/tools/` in path) detected via `uv-receipt.toml`
            custom_tool = root / "custom-tools" / "agent-confluo"
            custom_py = custom_tool / "bin" / "python"
            custom_py.parent.mkdir(parents=True)
            custom_py.symlink_to(real_py)
            (custom_tool / "uv-receipt.toml").write_text('[tool]\nrequirements = [{ name = "agent-confluo" }]\n', encoding="utf-8")
            custom_pkg = custom_tool / "lib" / "python3.12" / "site-packages" / "agent_confluo" / "updater.py"
            custom_pkg.parent.mkdir(parents=True)
            custom_pkg.write_text("# stub", encoding="utf-8")
            info_custom_uv = detect_install_info(
                pkg_file=custom_pkg,
                python_exe=str(custom_py),
                direct_url_obj={"url": "file:///tmp/old.tar.gz", "archive_info": {}},
            )
            self.assertEqual(info_custom_uv["method"], "uv")
            self.assertTrue(info_custom_uv["isLocalSource"])

    def test_run_self_update_uv_local_source_post_check_and_false_success_rejection(self) -> None:
        wheel_url = f"{GITHUB_REPO_URL}/releases/download/v0.9.0/agent_confluo-0.9.0-py3-none-any.whl"
        uv_local_info = {
            "method": "uv",
            "repoRoot": "",
            "commit": "",
            "commitShort": "",
            "branch": "",
            "dirty": False,
            "editable": False,
            "sourceKind": "local_archive",
            "isLocalSource": True,
            "upgradeCommand": "confluo update",
            "rawCommand": f"uv tool install --force --reinstall --refresh {wheel_url}",
        }
        status_has_update = {
            "ok": True,
            "checked": True,
            "checkedAt": 1700000000.0,
            "status": "checked",
            "currentVersion": "0.1.0",
            "currentCommit": "",
            "latestVersion": "0.9.0",
            "latestTag": "v0.9.0",
            "latestCommit": "",
            "latestCommitFull": "",
            "hasUpdate": True,
            "source": "release",
            "summary": "Release v0.9.0",
            "publishedAt": "2026-12-10T00:00:00Z",
            "releaseUrl": f"{GITHUB_REPO_URL}/releases/tag/v0.9.0",
            "repoUrl": GITHUB_REPO_URL,
            "wheelUrl": wheel_url,
            "archiveUrl": f"{GITHUB_REPO_URL}/archive/refs/tags/v0.9.0.tar.gz",
            "installTarget": wheel_url,
            "installMethod": "uv",
            "installSourceKind": "local_archive",
            "upgradeCommand": "confluo update",
            "rawCommand": f"uv tool install --force --reinstall --refresh {wheel_url}",
        }

        with tempfile.TemporaryDirectory() as td:
            cache_path = Path(td) / "update_cache.json"
            cache_path.write_text('{"checkedAt":1}', encoding="utf-8")

            # Case 1: False success — command exits 0, but fresh probe still sees old v0.1.0!
            ran_cmds: list[list[str]] = []

            def _fake_run(cmd, **_kw):
                ran_cmds.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0)

            out_buf = io.StringIO()
            err_buf = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=uv_local_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_has_update),
                patch("agent_confluo.updater.shutil.which", side_effect=lambda name: "/usr/bin/uv" if name == "uv" else None),
                patch("agent_confluo.updater.subprocess.run", side_effect=_fake_run),
                patch("agent_confluo.updater._probe_installed_package", return_value=(True, "0.1.0", "", None, "")),
                patch("agent_confluo.service.is_service_installed", return_value=True),
                patch("agent_confluo.service.restart_service") as mock_restart,
                patch("sys.stdout", out_buf),
                patch("sys.stderr", err_buf),
            ):
                rc = run_self_update()

            self.assertEqual(rc, 1)
            self.assertEqual(
                ran_cmds,
                [["/usr/bin/uv", "tool", "install", "--force", "--reinstall", "--refresh", wheel_url]],
            )
            self.assertIn("switching to upstream", out_buf.getvalue())
            self.assertNotIn("Upgrade verified", out_buf.getvalue())
            self.assertIn("still v0.1.0", err_buf.getvalue())
            self.assertIn("expected v0.9.0", err_buf.getvalue())
            self.assertTrue(cache_path.exists(), "Cache must not be cleared on failed verification")
            mock_restart.assert_not_called()

            # Case 2: Successful verified upgrade + unmanaged local running server hint!
            out_ok = io.StringIO()
            err_ok = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=uv_local_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_has_update),
                patch("agent_confluo.updater.shutil.which", side_effect=lambda name: "/usr/bin/uv" if name == "uv" else None),
                patch("agent_confluo.updater.subprocess.run", side_effect=_fake_run),
                patch("agent_confluo.updater._probe_installed_package", return_value=(True, "0.9.0", "", None, "")),
                patch("agent_confluo.service.is_service_installed", return_value=False),
                patch(
                    "agent_confluo.updater.probe_local_running_server",
                    return_value={"host": "127.0.0.1", "port": 7890, "url": "http://127.0.0.1:7890", "version": "0.1.0", "mode": "live"},
                ),
                patch("sys.stdout", out_ok),
                patch("sys.stderr", err_ok),
            ):
                rc_ok = run_self_update()

            self.assertEqual(rc_ok, 0)
            self.assertFalse(cache_path.exists(), "Cache should be cleared after verified upgrade")
            stdout_txt = out_ok.getvalue()
            self.assertIn("Upgrade verified:", stdout_txt)
            self.assertIn("v0.9.0", stdout_txt)
            self.assertIn("unmanaged Agent Confluo process (v0.1.0)", stdout_txt)
            self.assertIn("http://127.0.0.1:7890", stdout_txt)
            self.assertIn("Restart that process", stdout_txt)

            # Case 3: --force reinstall when already up to date succeeds cleanly when version stays same
            status_same = {**status_has_update, "latestVersion": __version__, "hasUpdate": False}
            out_force = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=uv_local_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_same),
                patch("agent_confluo.updater.shutil.which", side_effect=lambda name: "/usr/bin/uv" if name == "uv" else None),
                patch("agent_confluo.updater.subprocess.run", side_effect=_fake_run),
                patch("agent_confluo.updater._probe_installed_package", return_value=(True, __version__, "", None, "")),
                patch("agent_confluo.service.is_service_installed", return_value=False),
                patch("agent_confluo.updater.probe_local_running_server", return_value=None),
                patch("sys.stdout", out_force),
            ):
                rc_force = run_self_update(force=True)

            self.assertEqual(rc_force, 0)
            self.assertIn(f"Reinstall verified: v{__version__}", out_force.getvalue())

            # Case 4: Editable non-git install refuses to overwrite (exit code 2)
            ed_nogit_info = {**uv_local_info, "editable": True, "sourceKind": "editable_local"}
            out_ed = io.StringIO()
            err_ed = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=ed_nogit_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_has_update),
                patch("agent_confluo.updater.subprocess.run") as mock_sub,
                patch("sys.stdout", out_ed),
                patch("sys.stderr", err_ed),
            ):
                rc_ed = run_self_update()

            self.assertEqual(rc_ed, 2)
            mock_sub.assert_not_called()
            self.assertIn("editable local installation", err_ed.getvalue())

            # Case 5: Service installed + --no-restart prints restart reminder without restarting
            out_nr = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=uv_local_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_has_update),
                patch("agent_confluo.updater.shutil.which", side_effect=lambda name: "/usr/bin/uv" if name == "uv" else None),
                patch("agent_confluo.updater.subprocess.run", side_effect=_fake_run),
                patch("agent_confluo.updater._probe_installed_package", return_value=(True, "0.9.0", "", None, "")),
                patch("agent_confluo.service.is_service_installed", return_value=True),
                patch("agent_confluo.service.restart_service") as mock_restart_nr,
                patch("sys.stdout", out_nr),
            ):
                rc_nr = run_self_update(no_restart=True)

            self.assertEqual(rc_nr, 0)
            mock_restart_nr.assert_not_called()
            self.assertIn("confluo service restart", out_nr.getvalue())

    def test_probe_local_running_server_loopback_only_and_bypasses_proxy(self) -> None:
        # Rejects non-loopback hosts immediately
        self.assertIsNone(probe_local_running_server(host="example.com", port=7890))
        self.assertIsNone(probe_local_running_server(host="0.0.0.0", port=7890))
        self.assertIsNone(probe_local_running_server(host="127.0.0.1", port=0))

        # Detects real local Confluo server even when HTTP_PROXY / ALL_PROXY point to a dead proxy
        srv, ctx = create_server(host="127.0.0.1", port=0, demo=True)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            port = ctx.bound_port
            with patch.dict(
                os.environ,
                {
                    "HTTP_PROXY": "http://127.0.0.1:1",
                    "http_proxy": "http://127.0.0.1:1",
                    "ALL_PROXY": "socks5://127.0.0.1:1",
                },
            ):
                found = probe_local_running_server(host="127.0.0.1", port=port, timeout=1.0)
            self.assertIsNotNone(found)
            assert found is not None
            self.assertEqual(found["version"], __version__)
            self.assertEqual(found["url"], f"http://127.0.0.1:{port}")
            self.assertEqual(found["mode"], "demo")
        finally:
            srv.shutdown()
            srv.server_close()

        # Closed port returns None cleanly
        self.assertIsNone(probe_local_running_server(host="127.0.0.1", port=port, timeout=0.3))

    def test_commit_false_success_probe_failure_pipx_wheel_and_live_probe(self) -> None:
        from agent_confluo.updater import _probe_installed_package, _warn_if_path_shadowed

        # 1. Real subprocess probe on the live git checkout returns exact __version__ and 40-char commit SHA
        repo_root = str(Path(__file__).resolve().parent.parent)
        ok, ver, commit, _du, err = _probe_installed_package(method="git", repo_root=repo_root)
        self.assertTrue(ok, err)
        self.assertEqual(ver, __version__)
        self.assertEqual(len(commit), 40)

        # 2. Commit-only update that leaves commit unchanged fails verification (exit code 1)
        old_sha = "1" * 40
        new_sha = "2" * 40
        pipx_info = {
            "method": "pipx",
            "repoRoot": "",
            "commit": old_sha,
            "commitShort": old_sha[:7],
            "branch": "",
            "dirty": False,
            "editable": False,
            "sourceKind": "git",
            "isLocalSource": False,
            "upgradeCommand": "confluo update",
            "rawCommand": f"pipx install --force {GITHUB_GIT_INSTALL_URL}",
        }
        status_cmt = {
            "ok": True,
            "checked": True,
            "checkedAt": 1700000000.0,
            "status": "checked",
            "currentVersion": __version__,
            "currentCommit": old_sha[:7],
            "latestVersion": __version__,
            "latestTag": "",
            "latestCommit": new_sha[:7],
            "latestCommitFull": new_sha,
            "hasUpdate": True,
            "source": "commit",
            "summary": "feat: new commit",
            "publishedAt": "2026-12-10T00:00:00Z",
            "releaseUrl": f"{GITHUB_REPO_URL}/commit/{new_sha}",
            "repoUrl": GITHUB_REPO_URL,
            "wheelUrl": "",
            "archiveUrl": f"{GITHUB_REPO_URL}/archive/{new_sha}.tar.gz",
            "installTarget": f"{GITHUB_REPO_URL}/archive/{new_sha}.tar.gz",
            "installMethod": "pipx",
            "installSourceKind": "git",
            "upgradeCommand": "confluo update",
            "rawCommand": f"pipx install --force {GITHUB_REPO_URL}/archive/{new_sha}.tar.gz",
        }
        ran_cmds: list[list[str]] = []
        with tempfile.TemporaryDirectory() as td:
            cache_path = Path(td) / "update_cache.json"
            out_buf = io.StringIO()
            err_buf = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=pipx_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_cmt),
                patch("agent_confluo.updater.shutil.which", side_effect=lambda name: "/usr/bin/pipx" if name == "pipx" else None),
                patch("agent_confluo.updater.subprocess.run", side_effect=lambda cmd, **_kw: (ran_cmds.append(list(cmd)), subprocess.CompletedProcess(cmd, 0))[1]),
                patch("agent_confluo.updater._probe_installed_package", return_value=(True, __version__, old_sha, None, "")),
                patch("sys.stdout", out_buf),
                patch("sys.stderr", err_buf),
            ):
                rc = run_self_update()
            self.assertEqual(rc, 1)
            self.assertEqual(ran_cmds, [["/usr/bin/pipx", "install", "--force", f"{GITHUB_REPO_URL}/archive/{new_sha}.tar.gz"]])
            self.assertIn(f"still {old_sha[:7]}", err_buf.getvalue())

            # 3. Broken post-upgrade probe fails cleanly (exit code 1)
            out_probe = io.StringIO()
            err_probe = io.StringIO()
            with (
                patch("agent_confluo.updater.detect_install_info", return_value=pipx_info),
                patch("agent_confluo.updater.default_update_cache_path", return_value=cache_path),
                patch("agent_confluo.updater.check_for_updates", return_value=status_cmt),
                patch("agent_confluo.updater.shutil.which", side_effect=lambda name: "/usr/bin/pipx" if name == "pipx" else None),
                patch("agent_confluo.updater.subprocess.run", return_value=subprocess.CompletedProcess([], 0)),
                patch("agent_confluo.updater._probe_installed_package", return_value=(False, "", "", None, "ImportError")),
                patch("sys.stdout", out_probe),
                patch("sys.stderr", err_probe),
            ):
                rc_p = run_self_update()
            self.assertEqual(rc_p, 1)
            self.assertIn("post-upgrade verification failed", err_probe.getvalue())

        # 4. PATH shadowing warning triggers when PATH `confluo` reports an older version
        warn_err = io.StringIO()
        with (
            patch("agent_confluo.updater.shutil.which", return_value="/usr/local/bin/confluo"),
            patch("agent_confluo.updater.subprocess.run", return_value=subprocess.CompletedProcess([], 0, stdout="agent-confluo 0.1.0\n", stderr="")),
            patch("sys.stderr", warn_err),
        ):
            _warn_if_path_shadowed("0.9.0")
        self.assertIn("still reports v0.1.0", warn_err.getvalue())

        # 5. Direct resolve_install_target fallback sanity
        self.assertEqual(resolve_install_target(None), GITHUB_GIT_INSTALL_URL)


if __name__ == "__main__":
    unittest.main()
