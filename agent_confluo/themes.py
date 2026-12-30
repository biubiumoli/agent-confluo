"""External user-customizable theme loader for Agent Confluo.

Allows users to keep personal or custom themes outside the open-source repository under:
  - $AGENT_CONFLUO_THEMES_DIR (highest priority)
  - %APPDATA%/agent-confluo/themes (Windows)
  - ${XDG_CONFIG_HOME:-~/.config}/agent-confluo/themes (macOS / Linux)

Supports two zero-build formats:
  1. Folder pack: `<themes_dir>/<slug>/theme.json` + local PNG/JPEG/WebP images
     (served strictly same-origin via `/api/themes/asset/<theme_id>/<rel_path>`).
  2. Standalone single file: `<themes_dir>/<slug>.json` (optional `data:image/...` URIs).

Security invariants:
  - Rejects symlinks, path traversal, and non-image magic bytes (no SVG/HTML assets).
  - Sanitizes all CSS color values and sticker placement coordinates (zero raw HTML/CSS injection).
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote

from .parsers.common import is_safe_regular_file


_THEME_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_SAFE_COLOR_RE = re.compile(
    r"^(?:#[0-9a-fA-F]{3,8}|rgba?\(\s*\d{1,3}\s*,\s*\d{1,3}\s*,\s*\d{1,3}(?:\s*,\s*(?:0|1|0?\.\d+))?\s*\))$"
)
_SAFE_DATA_IMG_RE = re.compile(r"^data:image/(?:png|jpeg|webp);base64,[A-Za-z0-9+/=]{16,}$")
_MAX_JSON_BYTES = 16 * 1024 * 1024  # allow standalone single-file packs with embedded base64 art
_MAX_ASSET_BYTES = 12 * 1024 * 1024
_STICKER_SLOTS = frozenset({
    "qo", "ac", "ov", "pl", "mo", "dg", "se",
    "actMid", "verMid", "ovMid", "modMid", "sessMid", "sessFoot",
})
_ALLOWED_EFFECTS = frozenset({
    "none", "snow", "bubbles", "jellyfish", "stars", "dandelions", "butterflies", "feathers",
    "goldfoil", "petals", "inkmist", "maple", "osmanthus",
})
_ALLOWED_MOTIFS = frozenset({
    "cat", "pastel", "star", "lofi", "prince", "whale", "forest", "dream", "totoro", "winter", "cn",
})
_ALLOWED_PETS = frozenset({
    "cat", "sleep", "yarn", "garden", "butterfly", "star", "vinyl", "coffee",
    "prince", "rose", "whale", "forest", "dream", "totoro", "snow", "cottage", "cn",
})

_DAY_DEFAULTS: dict[str, Any] = {
    "mode": "day",
    "bg": "#faf6ef",
    "sfHex": "#fffdf9",
    "sf": "rgba(255,253,249,0.92)",
    "well": "rgba(241,233,221,0.58)",
    "pillBg": "rgba(120,96,74,0.08)",
    "pillAct": "#fffefb",
    "edge": "rgba(120,96,74,0.14)",
    "edgeS": "rgba(120,96,74,0.24)",
    "ink": "#382c24",
    "ink2": "#665549",
    "ink3": "#8c7a6b",
    "grid": "rgba(120,96,74,0.11)",
    "track": "rgba(120,96,74,0.13)",
    "c": "#3a87b8",
    "cTx": "#246691",
    "a": "#df7a57",
    "aTx": "#b55233",
    "r": "#a56cc1",
    "rTx": "#7d4599",
    "g": "#52a37a",
    "gTx": "#2f7a55",
    "w": "#d9922b",
    "wTx": "#a46610",
    "t": "#0d8a9c",
    "tTx": "#0a6473",
    "actCol": "#df7a57",
    "cardSh": "0 4px 16px rgba(96,74,56,0.06)",
    "tipBg": "rgba(255,253,249,0.97)",
    "tipSh": "0 8px 24px rgba(72,54,40,0.14)",
}

_NIGHT_DEFAULTS: dict[str, Any] = {
    "mode": "night",
    "bg": "#111622",
    "sfHex": "#182032",
    "sf": "rgba(24,32,50,0.88)",
    "well": "rgba(11,16,28,0.62)",
    "pillBg": "rgba(255,255,255,0.07)",
    "pillAct": "rgba(255,255,255,0.15)",
    "edge": "rgba(180,205,245,0.14)",
    "edgeS": "rgba(180,205,245,0.26)",
    "ink": "#f1f5fc",
    "ink2": "#c4d1e6",
    "ink3": "#8ea2c2",
    "grid": "rgba(180,205,245,0.11)",
    "track": "rgba(255,255,255,0.11)",
    "c": "#5bc0eb",
    "cTx": "#8ad8f8",
    "a": "#f4a261",
    "aTx": "#f9be87",
    "r": "#c792ea",
    "rTx": "#dcb6f7",
    "g": "#63d297",
    "gTx": "#8ae4b4",
    "w": "#f2c14e",
    "wTx": "#f7d47c",
    "t": "#38d2e6",
    "tTx": "#5ce1f0",
    "actCol": "#5bc0eb",
    "cardSh": "0 6px 22px rgba(0,0,0,0.34)",
    "tipBg": "rgba(18,24,38,0.97)",
    "tipSh": "0 10px 28px rgba(0,0,0,0.48)",
}

_COLOR_KEYS = (
    "bg",
    "sfHex",
    "sf",
    "well",
    "pillBg",
    "pillAct",
    "edge",
    "edgeS",
    "ink",
    "ink2",
    "ink3",
    "grid",
    "track",
    "c",
    "cTx",
    "a",
    "aTx",
    "r",
    "rTx",
    "g",
    "gTx",
    "w",
    "wTx",
    "t",
    "tTx",
    "actCol",
    "tipBg",
)


def default_themes_dir() -> Path:
    """Return the default external custom themes directory across macOS, Linux, and Windows."""
    env_dir = os.environ.get("AGENT_CONFLUO_THEMES_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / "agent-confluo" / "themes"
    else:
        xdg = os.environ.get("XDG_CONFIG_HOME")
        if xdg and os.path.isabs(xdg):
            return Path(xdg) / "agent-confluo" / "themes"
    return Path.home() / ".config" / "agent-confluo" / "themes"


def _detect_image_mime(head: bytes) -> str | None:
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if len(head) >= 12 and head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    return None


def _sanitize_color(val: Any) -> str | None:
    if not isinstance(val, str):
        return None
    s = val.strip()
    if len(s) > 48:
        return None
    return s if _SAFE_COLOR_RE.fullmatch(s) else None


def _clamp_num(val: Any, lo: float, hi: float, ndigits: int = 2) -> float | None:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    f = float(val)
    if f < lo:
        return lo
    if f > hi:
        return hi
    return round(f, ndigits)


def _resolve_img_ref(
    raw_src: Any,
    *,
    theme_id: str,
    theme_folder: Path | None,
) -> str | None:
    if not isinstance(raw_src, str) or not raw_src.strip():
        return None
    s = raw_src.strip()
    if s.startswith("data:image/"):
        return s if _SAFE_DATA_IMG_RE.fullmatch(s) else None
    if theme_folder is None:
        return None
    # Relative local asset file inside the theme folder (no .., no leading /, no symlinks)
    rel = Path(s)
    if rel.is_absolute() or ".." in rel.parts:
        return None
    cand = theme_folder / rel
    if not is_safe_regular_file(cand, root=theme_folder):
        return None
    try:
        st = cand.stat()
        if st.st_size <= 0 or st.st_size > _MAX_ASSET_BYTES:
            return None
        with cand.open("rb") as f:
            if _detect_image_mime(f.read(16)) is None:
                return None
    except OSError:
        return None
    rel_posix = "/".join(quote(part, safe="") for part in rel.parts)
    return f"/api/themes/asset/{quote(theme_id, safe='')}/{rel_posix}"


def _sanitize_stickers(
    raw_stickers: Any,
    *,
    theme_id: str,
    theme_folder: Path | None,
) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    if not isinstance(raw_stickers, dict):
        return out
    for slot, items in raw_stickers.items():
        if slot not in _STICKER_SLOTS:
            continue
        item_list = items if isinstance(items, list) else [items]
        clean_items: list[dict[str, Any]] = []
        for item in item_list[:4]:
            if not isinstance(item, dict):
                continue
            src = _resolve_img_ref(item.get("src"), theme_id=theme_id, theme_folder=theme_folder)
            if not src:
                continue
            entry: dict[str, Any] = {"src": src}
            h = _clamp_num(item.get("height"), 16, 96)
            entry["height"] = h if h is not None else 36
            for pos_key in ("top", "bottom", "left", "right"):
                v = _clamp_num(item.get(pos_key), -64, 240)
                if v is not None:
                    entry[pos_key] = v
            lpct = _clamp_num(item.get("leftPct"), 2, 98)
            if lpct is not None:
                entry["leftPct"] = lpct
            rot = _clamp_num(item.get("rotate"), -45, 45)
            if rot is not None:
                entry["rotate"] = rot
            op = _clamp_num(item.get("opacity"), 0.15, 1.0)
            if op is not None:
                entry["opacity"] = op
            if item.get("flipX") is True:
                entry["flipX"] = True
            if item.get("flipY") is True:
                entry["flipY"] = True
            if item.get("centerX") is True:
                entry["centerX"] = True
            pet = str(item.get("pet") or "").strip().lower()
            if pet in _ALLOWED_PETS:
                entry["pet"] = pet
            entry["desktopOnly"] = bool(item.get("desktopOnly", slot != "mo"))
            clean_items.append(entry)
        if clean_items:
            out[slot] = clean_items
    return out


def _sanitize_bg_overlays(
    raw_overlays: Any,
    *,
    theme_id: str,
    theme_folder: Path | None,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not isinstance(raw_overlays, list):
        return out
    for item in raw_overlays[:6]:
        if not isinstance(item, dict):
            continue
        src = _resolve_img_ref(item.get("src"), theme_id=theme_id, theme_folder=theme_folder)
        if not src:
            continue
        x = _clamp_num(item.get("x"), -0.2, 1.2, 6)
        y = _clamp_num(item.get("y"), -0.2, 1.2, 6)
        w = _clamp_num(item.get("w"), 0.01, 1.2, 6)
        h = _clamp_num(item.get("h"), 0.01, 1.2, 6)
        if x is None or y is None or w is None or h is None:
            continue
        entry: dict[str, Any] = {"src": src, "x": x, "y": y, "w": w, "h": h}
        op = _clamp_num(item.get("opacity"), 0.05, 1.0, 2)
        if op is not None:
            entry["opacity"] = op
        if item.get("desktopOnly") is True:
            entry["desktopOnly"] = True
        out.append(entry)
    return out


def _normalize_theme_doc(
    raw: dict[str, Any],
    *,
    fallback_id: str,
    theme_folder: Path | None,
) -> dict[str, Any] | None:
    tid = str(raw.get("id") or fallback_id).strip()
    if not _THEME_ID_RE.fullmatch(tid):
        return None
    name = str(raw.get("name") or tid).strip()[:24]
    if not name:
        return None
    mode = "night" if str(raw.get("mode") or "day").strip().lower() == "night" else "day"
    base = dict(_NIGHT_DEFAULTS if mode == "night" else _DAY_DEFAULTS)

    # Allow bgImage / bg_image / wallpaper alias OR bg if bg looks like a file/data URI
    raw_bg_img = raw.get("bgImage") or raw.get("bg_image") or raw.get("wallpaper")
    raw_bg_field = raw.get("bg")
    if raw_bg_img is None and isinstance(raw_bg_field, str) and not raw_bg_field.strip().startswith(("#", "rgb")):
        raw_bg_img = raw_bg_field
        raw_bg_field = None

    bg_url = _resolve_img_ref(raw_bg_img, theme_id=tid, theme_folder=theme_folder)
    stickers = _sanitize_stickers(raw.get("stickers"), theme_id=tid, theme_folder=theme_folder)
    bg_overlays = _sanitize_bg_overlays(raw.get("bgOverlays"), theme_id=tid, theme_folder=theme_folder)
    has_art = bool(bg_url or stickers or bg_overlays)

    raw_grp = str(raw.get("grp") or ("art" if has_art else mode)).strip().lower()
    grp = raw_grp if raw_grp in ("art", "cn", "day", "night") else ("art" if has_art else mode)

    palette_src = raw.get("colors") if isinstance(raw.get("colors"), dict) else raw
    for k in _COLOR_KEYS:
        if k == "bg" and raw_bg_field is None and palette_src is raw:
            continue
        val = _sanitize_color(palette_src.get(k))
        if val is not None:
            base[k] = val

    # If user gave sfHex without explicit sf, match sf alpha cleanly
    if "sfHex" in palette_src and "sf" not in palette_src:
        sf_hex = _sanitize_color(palette_src.get("sfHex"))
        if sf_hex and sf_hex.startswith("#") and len(sf_hex) == 7:
            r, g, b = int(sf_hex[1:3], 16), int(sf_hex[3:5], 16), int(sf_hex[5:7], 16)
            base["sf"] = f"rgba({r},{g},{b},{0.92 if mode == 'day' else 0.88})"

    effect = str(raw.get("effect") or "none").strip().lower()
    if effect not in _ALLOWED_EFFECTS:
        effect = "none"
    motif = str(raw.get("motif") or "").strip().lower()
    if motif not in _ALLOWED_MOTIFS:
        motif = ""

    tip = str(raw.get("tip") or f"自定义本地主题 · {name}").strip()[:120]
    raw_name_en = raw.get("nameEn") or raw.get("name_en")
    name_en = str(raw_name_en).strip()[:32] if isinstance(raw_name_en, str) and raw_name_en.strip() else ""
    raw_tip_en = raw.get("tipEn") or raw.get("tip_en")
    tip_en = str(raw_tip_en).strip()[:160] if isinstance(raw_tip_en, str) and raw_tip_en.strip() else ""
    swatches_raw = raw.get("sw")
    sw: list[str] = []
    if isinstance(swatches_raw, list):
        for s in swatches_raw[:3]:
            sc = _sanitize_color(s)
            if sc:
                sw.append(sc)
    if len(sw) < 3:
        sw = [base["sfHex"], base["c"], base["a"]]

    out: dict[str, Any] = {
        **base,
        "id": tid,
        "grp": grp,
        "mode": mode,
        "tex": "",
        "art": f"ext:{tid}" if has_art else None,
        "name": name,
        "tip": tip,
        "sw": sw,
        "custom": True,
        "bgUrl": bg_url,
        "stickers": stickers,
        "effect": effect,
    }
    if bg_overlays:
        out["bgOverlays"] = bg_overlays
    if motif:
        out["motif"] = motif
    if name_en:
        out["nameEn"] = name_en
    if tip_en:
        out["tipEn"] = tip_en
    return out


def load_external_themes(themes_dir: Path | None = None) -> tuple[list[dict[str, Any]], dict[str, Path]]:
    """Discover and validate external user themes from `themes_dir`.

    Returns `(normalized_themes, {theme_id: folder_path_for_asset_serving})`.
    """
    base = themes_dir if themes_dir is not None else default_themes_dir()
    if not base.is_dir() or base.is_symlink():
        return [], {}

    themes: list[dict[str, Any]] = []
    asset_roots: dict[str, Path] = {}
    seen_ids: set[str] = set()

    try:
        entries = sorted(base.iterdir(), key=lambda p: p.name.lower())
    except OSError:
        return [], {}

    for entry in entries:
        if entry.name.startswith(".") or entry.is_symlink():
            continue
        json_path: Path | None = None
        folder: Path | None = None
        fallback_id = entry.stem
        if entry.is_dir():
            cand = entry / "theme.json"
            if is_safe_regular_file(cand, root=entry):
                json_path = cand
                folder = entry
                fallback_id = entry.name
        elif entry.suffix.lower() == ".json" and is_safe_regular_file(entry, root=base):
            json_path = entry

        if json_path is None:
            continue
        try:
            if json_path.stat().st_size > _MAX_JSON_BYTES:
                continue
            raw = json.loads(json_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(raw, dict):
            continue
        norm = _normalize_theme_doc(raw, fallback_id=fallback_id, theme_folder=folder)
        if norm is None or norm["id"] in seen_ids:
            continue
        seen_ids.add(norm["id"])
        themes.append(norm)
        if folder is not None:
            asset_roots[norm["id"]] = folder

    return themes, asset_roots


def read_theme_asset(
    asset_roots: dict[str, Path],
    theme_id: str,
    rel_path: str,
) -> tuple[bytes, str] | None:
    """Safely read a validated PNG/JPEG/WebP image asset inside a custom theme folder."""
    if not _THEME_ID_RE.fullmatch(theme_id):
        return None
    folder = asset_roots.get(theme_id)
    if folder is None or folder.is_symlink() or not folder.is_dir():
        return None
    rel = Path(rel_path)
    if rel.is_absolute() or ".." in rel.parts or not rel.parts:
        return None
    cand = folder / rel
    if not is_safe_regular_file(cand, root=folder):
        return None
    try:
        st = cand.stat()
        if st.st_size <= 0 or st.st_size > _MAX_ASSET_BYTES:
            return None
        data = cand.read_bytes()
    except OSError:
        return None
    mime = _detect_image_mime(data[:16])
    if mime is None:
        return None
    return data, mime
