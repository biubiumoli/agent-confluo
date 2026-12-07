# Custom Local Themes Guide

[简体中文](CUSTOM_THEMES.md) | English

Agent Confluo supports loading external local theme packs outside the open-source repository with zero build scripts, zero Base64 conversion steps, and zero source-code edits. You can keep personal wallpapers, custom palettes, or private theme packs completely separate from the main codebase.

## 1. Themes Directory

Agent Confluo automatically scans the directory below. Adding or editing theme files requires no server restart; simply reload the dashboard tab.

| Operating System | Default Path | Override Options |
| :--- | :--- | :--- |
| macOS and Linux | `~/.config/agent-confluo/themes/` (respects `$XDG_CONFIG_HOME`) | `AGENT_CONFLUO_THEMES_DIR` or `--themes-dir <path>` |
| Windows | `%APPDATA%\agent-confluo\themes\` | `AGENT_CONFLUO_THEMES_DIR` or `--themes-dir <path>` |

> Tip: If you store personal themes in a separate private Git repository, either clone it directly to the default path above or pass `--themes-dir <repo_path>`. For security, symlinks inside the themes directory are rejected; pass the real directory path directly.

## 2. Quick Start: Mount a Wallpaper in 4 Lines

Create a folder inside your themes directory (for example, `my-sunset/`), place a wallpaper image (`bg.webp`, `bg.jpg`, or `bg.png`) inside it, and add `theme.json`:

```text
~/.config/agent-confluo/themes/
└── my-sunset/
    ├── theme.json
    └── bg.webp
```

Minimal `theme.json` (unspecified palette tokens automatically inherit WCAG AA day/night defaults):

```json
{
  "id": "my_sunset",
  "name": "Warm Sunset",
  "mode": "day",
  "bg": "bg.webp"
}
```

Reload the dashboard and open the Art theme group to see your theme, complete with 0% to 100% card transparency controls and `Cover` / `Contain` background fitting.

## 3. Full Schema Reference

External themes support two zero-build formats:

1. **Folder pack (recommended)**: `<themes_dir>/<folder>/theme.json` alongside local PNG, JPEG, or WebP images (up to 12 MB per image).
2. **Standalone portable JSON**: `<themes_dir>/<slug>.json`, where `bg` and sticker `src` values may use inline Data URLs (`data:image/webp;base64,<encoded_bytes>`, plus `png` and `jpeg`), or omit images for solid minimalist themes.

### Fields

| Field | Required | Description |
| :--- | :---: | :--- |
| `id` | No | Unique identifier (defaults to folder or filename); allows `A-Z`, `a-z`, `0-9`, `_`, and `-` up to 32 characters |
| `name` | Yes | Display label in the theme bar (recommended 2 to 12 characters, max 24) |
| `nameEn` | No | Optional English display label shown when the UI is in English (max 32 characters; falls back to `name`) |
| `mode` | No | `"day"` (light card base) or `"night"` (dark card base), defaults to `"day"`; controls high-contrast defaults and text legibility halos |
| `grp` | No | Group tab: `"art"`, `"day"`, or `"night"` (defaults to `"art"` when artwork is present, otherwise matches `mode`) |
| `tip` | No | Hover tooltip description (max 120 characters) |
| `tipEn` | No | Optional English tooltip description shown when the UI is in English (max 160 characters) |
| `bg` or `bgImage` | No | Relative image path (such as `"bg.webp"`) or inline PNG, JPEG, or WebP Data URL |
| `bgOverlays` | No | Optional pixel-locked backdrop overlay array (up to 6 items, supporting static or animated transparent WebP/PNG); each item specifies `src`, 6-decimal normalized backdrop coordinates (`x`, `y`, `w`, `h`), and optional `opacity` / `desktopOnly`, staying pixel-aligned across `Cover` / `Contain` and any viewport resize |
| `effect` | No | Optional CSS ambient effect: `"none"`, `"snow"`, `"bubbles"`, `"jellyfish"` (bubbles + rising luminous jellyfish), `"stars"`, `"dandelions"`, `"butterflies"`, or `"feathers"` (defaults to `"none"`) |
| `motif` | No | Optional immersive vector motif suite: `"cat"`, `"pastel"`, `"star"`, `"lofi"`, `"prince"`, `"whale"`, `"forest"`, `"dream"`, `"totoro"`, or `"winter"`; automatically adds matched low-opacity card watermarks, chapter ornaments, bespoke long card-edge trims, and adaptive open-header linear accents |
| `colors` | No | Optional overrides for theme color tokens (validated `#hex`, `rgb()`, or `rgba()` values only) |
| `stickers` | No | Optional card-edge and interior-whitespace decorative stickers in whitelisted slots, with optional click-interactive hero presets (`pet`) |

### Color Token Overrides

```json
"colors": {
  "bg": "#faf6ef",
  "sfHex": "#fffdf9",
  "ink": "#382c24",
  "ink2": "#665549",
  "ink3": "#8c7a6b",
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
  "actCol": "#df7a57"
}
```

- `c`, `a`, `r`, `g`, and `w` map to Codex, Antigravity, Claude Code, Pi, and warning accent colors; `*Tx` tokens provide high-contrast text variants.
- Updating `sfHex` alone automatically derives matching translucent card surfaces for the selected mode.

## 4. Visual Composition and Sticker Slots

### Recommended Wallpaper Specs

- **Aspect ratio and format**: 16:9 or 16:10 landscape (`1920×1080` to `2880×1800`), encoded as WebP at quality 82 to 88 (roughly 300 KB to 1.5 MB).
- **Center breathing room**: Dashboard cards occupy roughly 68% to 85% of the central viewport width. Place primary artwork subjects along the outer 15% to 20% left/right edges or corners while keeping the center calm and low-contrast so telemetry text stays effortless to read.

### Sticker Example

Use transparent-background PNG or WebP images for stickers:

```json
{
  "id": "matcha_garden",
  "name": "Matcha Garden",
  "mode": "day",
  "tip": "Soft watercolor garden with bamboo shadows and wind chimes",
  "bg": "bg.webp",
  "motif": "forest",
  "stickers": {
    "qo": [{ "src": "stickers/windbell.png", "top": -20, "leftPct": 68, "height": 38, "rotate": -4, "pet": "forest" }],
    "ac": [{ "src": "stickers/teacup.png", "bottom": -12, "left": 36, "height": 30 }],
    "mo": [{ "src": "stickers/leaf.png", "height": 28 }],
    "sessFoot": [{ "src": "stickers/moss.png", "height": 30, "pet": "garden" }]
  }
}
```

Available sticker slots:

- **Outer card-edge slots**:
  - `qo`: Quota strip outer border
  - `ac`: Annual token activity card outer border
  - `ov`: Overview KPI card outer border
  - `pl`: Platform comparison card outer border
  - `mo`: Inline icon on the top-right corner of the model table header (only `src` and `height` needed)
  - `dg`: Diagnostics section outer border
  - `se`: Sessions section outer border
- **Interior whitespace slots** (safely tucked into desktop breathing room and automatically hidden whenever space gets tight):
  - `ovMid`: Open header space inside the Overview KPI card
  - `modMid`: Open header space inside the Models table card
  - `sessFoot`: Open footer band below the Sessions list
  - `actMid` / `verMid` / `sessMid`: Optional open header bands for Activity, Diagnostics, and Sessions (when left unoccupied on themes with `motif` enabled, wide open header spaces automatically display subtle theme-matched linear motifs such as constellations, audio waveforms, or botanical sprigs)

Supported sticker attributes: `src`, `height` (16 to 96 px), `top` / `bottom` / `left` / `right` (-64 to 240 px), `leftPct` (2 to 98% horizontal positioning), `rotate` (-45 to 45 deg), `opacity` (0.15 to 1.0), `flipX`, `flipY`, `centerX`, `desktopOnly` (defaults to `true`, except `mo`), and optional `pet` (`"cat"`, `"sleep"`, `"yarn"`, `"garden"`, `"butterfly"`, `"star"`, `"vinyl"`, `"coffee"`, `"prince"`, `"rose"`, `"whale"`, `"forest"`, `"dream"`, `"totoro"`, `"snow"`, `"cottage"`; recommended for 3 to 4 hero stickers per theme to trigger click particles and live-data quote bubbles without cluttering the interface).

## 5. Security Guarantees

- Image assets are verified by binary magic bytes to permit only PNG, JPEG, and WebP (blocking SVG and HTML to prevent script injection).
- Stickers are rendered strictly via safe DOM APIs; raw HTML or CSS snippets in theme JSON are never evaluated.
- Symlinks and directory traversal are blocked; all local assets are served strictly same-origin from `/api/themes/asset/<theme_id>/<filename>` under zero external network requests and strict SHA-256 CSP.
