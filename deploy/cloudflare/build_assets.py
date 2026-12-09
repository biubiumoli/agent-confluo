#!/usr/bin/env python3
"""Build slim static assets for self-hosted Cloudflare Workers deployment.

Pure Python 3.10+ standard library (zero Node/npm build steps):
  1. Extracts inline base64 theme illustrations from `agent_confluo/web/index.html`
     into immutable hashed files under `dist/assets/art/`, shrinking the HTML from
     ~6.7 MB to ~600 KB for fast mobile & cross-network loads.
  2. Copies built-in Chinese Aesthetics WebP assets into `dist/assets/cn/`.
  3. Optionally bundles your local external themes when `--themes-dir` is passed.
  4. Computes exact `HTML_ETAG`, `THEMES_ETAG`, and `HTML_CSP` (`script-src 'sha256-...'`)
     and optionally patches them directly into your local `wrangler.jsonc`.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import shutil
import sys


REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from agent_confluo.themes import load_external_themes, read_theme_asset  # noqa: E402


_DATA_URI_RE = re.compile(r"data:image/(webp|png|jpeg|jpg);base64,([A-Za-z0-9+/=]+)")
_SCRIPT_RE = re.compile(r"<script>([\s\S]*)</script>")
_ALLOWED_IMG_SUFFIXES = frozenset({".webp", ".png", ".jpg", ".jpeg"})


def _sha256_etag(raw: bytes) -> str:
    return f'"{hashlib.sha256(raw).hexdigest()[:20]}"'


def _build_html_and_art(src_html: Path, out_dir: Path) -> tuple[bytes, int, str]:
    text = src_html.read_text(encoding="utf-8")
    art_dir = out_dir / "assets" / "art"
    art_dir.mkdir(parents=True, exist_ok=True)

    extracted = 0

    def _replace(match: re.Match[str]) -> str:
        nonlocal extracted
        ext = "jpg" if match.group(1) == "jpeg" else match.group(1)
        raw = base64.b64decode(match.group(2))
        digest = hashlib.sha256(raw).hexdigest()[:16]
        fname = f"{digest}.{ext}"
        target = art_dir / fname
        if not target.exists():
            target.write_bytes(raw)
        extracted += 1
        return f"/assets/art/{fname}"

    slim_text = _DATA_URI_RE.sub(_replace, text)
    script_match = _SCRIPT_RE.search(slim_text)
    if not script_match:
        raise RuntimeError("Could not locate inline <script> block in index.html")

    script_sha256 = base64.b64encode(
        hashlib.sha256(script_match.group(1).encode("utf-8")).digest()
    ).decode("ascii")
    html_csp = (
        "default-src 'self'; "
        f"script-src 'sha256-{script_sha256}'; "
        "worker-src 'self'; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; "
        "connect-src 'self'; "
        "font-src 'self' data:; "
        "base-uri 'none'; "
        "frame-ancestors 'none'"
    )

    slim_bytes = slim_text.encode("utf-8")
    (out_dir / "index.html").write_bytes(slim_bytes)
    return slim_bytes, extracted, html_csp


def _copy_cn_assets(src_cn_dir: Path, out_dir: Path) -> int:
    dst_cn_dir = out_dir / "assets" / "cn"
    dst_cn_dir.mkdir(parents=True, exist_ok=True)
    count = 0
    if src_cn_dir.is_dir():
        for src in sorted(src_cn_dir.iterdir()):
            if src.is_file() and not src.is_symlink() and src.suffix.lower() == ".webp":
                shutil.copy2(src, dst_cn_dir / src.name)
                count += 1
    return count


def _bundle_private_themes(themes_dir: Path | None, out_dir: Path) -> tuple[bytes, int, int]:
    priv_dir = out_dir / "private-themes"
    priv_dir.mkdir(parents=True, exist_ok=True)

    themes_list = []
    asset_count = 0
    if themes_dir is not None:
        themes_list, asset_roots = load_external_themes(themes_dir)
        for tid, folder in asset_roots.items():
            for fp in sorted(folder.rglob("*")):
                if not fp.is_file() or fp.is_symlink() or fp.suffix.lower() not in _ALLOWED_IMG_SUFFIXES:
                    continue
                rel = fp.relative_to(folder).as_posix()
                loaded = read_theme_asset(asset_roots, tid, rel)
                if loaded is None:
                    continue
                data, _mime = loaded
                dst = priv_dir / "assets" / tid / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_bytes(data)
                asset_count += 1

    payload = {
        "ok": True,
        "themesDir": "cloud-private",
        "themes": themes_list,
    }
    themes_bytes = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    (priv_dir / "themes.json").write_bytes(themes_bytes)
    return themes_bytes, len(themes_list), asset_count


def _patch_wrangler_vars(wrangler_path: Path, html_etag: str, themes_etag: str, html_csp: str) -> None:
    text = wrangler_path.read_text(encoding="utf-8")
    replacements = {
        "HTML_ETAG": html_etag,
        "THEMES_ETAG": themes_etag,
        "HTML_CSP": html_csp,
    }
    for key, val in replacements.items():
        encoded = json.dumps(val)
        pattern = re.compile(rf'("{re.escape(key)}"\s*:\s*)"(?:\\.|[^"\\])*"')
        new_text, n = pattern.subn(rf"\1{encoded}", text, count=1)
        if n == 0:
            raise RuntimeError(f"Could not find var {key!r} in {wrangler_path}")
        text = new_text
    wrangler_path.write_text(text, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build slim static assets for Cloudflare Workers deployment.")
    parser.add_argument(
        "--out",
        default=str(Path(__file__).resolve().parent / "dist"),
        help="Output static assets directory (default: deploy/cloudflare/dist)",
    )
    parser.add_argument(
        "--themes-dir",
        default=None,
        help="Optional local custom themes directory to bundle privately (e.g. ~/.config/agent-confluo/themes)",
    )
    parser.add_argument(
        "--write-wrangler",
        default=None,
        help="Optional path to your local wrangler.jsonc to auto-update HTML_ETAG, THEMES_ETAG, and HTML_CSP",
    )
    args = parser.parse_args(argv)

    out_dir = Path(args.out).expanduser().resolve()
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    src_html = REPO_ROOT / "agent_confluo" / "web" / "index.html"
    src_cn = REPO_ROOT / "agent_confluo" / "web" / "assets" / "cn"
    themes_dir = Path(args.themes_dir).expanduser().resolve() if args.themes_dir else None

    slim_bytes, extracted_art, html_csp = _build_html_and_art(src_html, out_dir)
    cn_count = _copy_cn_assets(src_cn, out_dir)
    themes_bytes, theme_count, theme_asset_count = _bundle_private_themes(themes_dir, out_dir)

    html_etag = _sha256_etag(slim_bytes)
    themes_etag = _sha256_etag(themes_bytes)

    if args.write_wrangler:
        wrangler_path = Path(args.write_wrangler).expanduser().resolve()
        _patch_wrangler_vars(wrangler_path, html_etag, themes_etag, html_csp)

    summary = {
        "out_dir": str(out_dir),
        "slim_html_bytes": len(slim_bytes),
        "extracted_art_images": extracted_art,
        "cn_assets": cn_count,
        "private_themes": theme_count,
        "private_theme_assets": theme_asset_count,
        "HTML_ETAG": html_etag,
        "THEMES_ETAG": themes_etag,
        "HTML_CSP": html_csp,
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
