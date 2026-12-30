<div align="center">

# Agent Confluo

**Local-First Usage & Log Analytics Dashboard for AI Agent Platforms**

[简体中文](README.md) | English

*Confluo* (Latin: "flowing together") unifies local execution logs from Agent platforms—**Antigravity**, **Claude Code**, **Codex**, **Pi**, **Grok Build**, **DSH**, and **T3 Code**—into a single strictly read-only, ultra-lightweight, zero-external-network analytics dashboard.

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776ab?style=flat-square)](https://www.python.org/)
[![Minimal Dependencies](https://img.shields.io/badge/Dependencies-Py3.14%2B%20Stdlib%20%7C%20%3C3.14%20zstandard-16a34a?style=flat-square)](#quick-start)
[![Local Only](https://img.shields.io/badge/Privacy-127.0.0.1%20Air--Gapped-0ea5e9?style=flat-square)](#privacy-and-read-only-architecture)
[![License: MIT](https://img.shields.io/badge/License-MIT-f59e0b?style=flat-square)](LICENSE)

</div>

![Agent Confluo Day Art Overview](docs/screenshots/en/demo_a1_cat.png)

> Note: Every screenshot in this document is captured strictly in `--demo` mode using 100% synthetic data. No personal logs or account details are included in this repository.

## Interface and Theme Showcase

Agent Confluo ships with **28 built-in themes** (8 original illustrated **Art** themes, **8 original Chinese Aesthetics themes** spanning ink-wash, gold-foil mineral landscape, Song lotus, gongbi pavilion, contemporary jade-silk, misty pagoda, spring contour scroll, and porcelain-indigo night, plus 12 day/night minimalist palettes), 0% to 100% card transparency controls, `Cover` / `Contain` backdrop fitting, and built-in English / Chinese (`中 / EN`) UI switching that automatically follows your browser language.

Each art and Chinese theme features layered, non-intrusive visual craftsmanship: **bespoke long card-edge trims** (washi tape, gilded astrolabe rulers, jazz staves, ocean waves, forest vines, and Chinese cloud-scroll fretwork), **low-opacity storybook & landscape watermarks** layered strictly beneath dashboard metrics, **adaptive open-header linear motifs** that fill unused header breathing room, and **hand-painted clickable watercolor stickers** with zero idle overhead, subtle click particles, and bilingual live-data quote bubbles. All 32 Chinese theme WebP backdrops and transparent watercolor stickers lazy-load on demand to keep initial startup instantaneous, with GPU-composited `60 fps / 0 Layout` ambient motion.

| Emerald Gold-Foil (Chinese Day · Gold-Leaf Landscape & Watercolor Stickers) | Porcelain Indigo Night (Chinese Night · Auspicious Clouds & Osmanthus) |
| :---: | :---: |
| ![Agent Confluo Emerald Gold-Foil Chinese Theme](docs/screenshots/en/demo_cn1_emerald.png) | ![Agent Confluo Porcelain Indigo Night Chinese Theme](docs/screenshots/en/demo_cn8_porcelain.png) |
| **Starlight Atlas (Night Art · Constellations & Gilded Trim)** | **Daylight Garnet (Minimalist Day)** |
| ![Agent Confluo Starlight Atlas Night Theme](docs/screenshots/en/demo_a3_starlight.png) | ![Agent Confluo Daylight Garnet Minimalist Day Theme](docs/screenshots/en/demo_k2d_day.png) |
| **Models & Diagnostics (Vinyl Jazz Cat · Waveforms & Interactive Quote)** | **Single-Session Turn-by-Turn Cache Decay and Gap Zoom Modal** |
| ![Agent Confluo Models and Diagnostics](docs/screenshots/en/demo_a4_jazzcat.png) | ![Agent Confluo Session Zoom Modal](docs/screenshots/en/demo_session_zoom.png) |

## Core Features

### Multi-Platform Discovery and Unified Analytics

Automatically detects installed Agent platforms on startup and cleanly hides uninstalled platforms so the dashboard never displays empty placeholder cards.

- **Antigravity**: Parses session transcripts and summary metadata to surface native Time to First Token (TTFT), generation speed, reasoning output, and tool execution traces.
- **Codex**: Streams large rollout logs and 7d+ `.jsonl.zst` compressed archives efficiently, recovers ephemeral `codex-bridge` GPT calls with strict real-rollout deduplication, and reads subscription quota snapshots directly from local disk logs without making network calls.
- **Claude Code**: Deduplicates streaming chunks by message identifier, isolates sidechain subagents from main sessions, and supports passive status-line quota snapshots.
- **Pi**: Parses local session logs and preserves native bring-your-own-key cost figures.
- **DSH (DeepSeek Harness)**: Reads JSONL, Zstd and optional `.segments/sessions.sqlite` under `$DSH_HOME/sessions/` (default `~/.dsh/sessions/`). Excludes inherited calls and duplicate imports. BYOK costs use model rates, with no subscription quota bar.
- **T3 Code**: Maps sessions initiated through T3 via a read-only attribution table, tagging Native versus T3 usage cleanly without ever double-counting.

### Reconciled Metrics and Interactive Diagnostics

- **Unified Token Accounting**: Faithfully reconciles additive schemas (Antigravity, Claude Code, Pi) and inclusive schemas (Codex) into one consistent Total Token definition covering cached input and reasoning output.
- **True Time-Bucketed Trends**: Buckets activity accurately across 1 hour (per minute), 1 day (per 10 minutes), 7 days, and 30 days (daily), rendering honest gaps during idle periods without synthetic interpolation.
- **Speed and Cache Decay Decomposition**: Separates pure Output Tokens Per Second (OTPS) from End-to-End speed (E2E), and tracks prompt-cache hit rates across 9 inter-turn gap intervals (from under 30 seconds to over 1 hour), excluding first and compaction turns.
- **Annual Activity and Session Drill-Down**: Includes a 52-week annual heatmap (daily, weekly, and cumulative views), a 24-hour throughput heatmap, nested subagent inspection, and full-screen interactive zoom modals for every chart.

### Lightweight Background Daemon and Near-Real-Time Sync

- **3-Second Lightweight Change Detection**: While the dashboard tab is visible, a ~100-byte version endpoint checks local file changes every 3 seconds and refreshes the UI only when new calls arrive (zero idle redraws, paused automatically when the tab is hidden).
- **Bounded-Memory Streaming Parsers**: All 4 JSONL parsers use chunked bounded-line streaming, parsing 600+ MB log files containing oversized single-line compaction payloads in hundreds of milliseconds with under 2 MB of peak parser heap.
- **Incremental Local SQLite Cache**: Indexes files incrementally by path, modification timestamp, and byte size, paired with single-flight in-memory snapshot caching to eliminate redundant disk scans.

### Air-Gapped Frontend and External Custom Themes

- **Minimal Runtime Dependencies**: Zero external dependencies on Python 3.14+ (uses stdlib `compression.zstd`); on Python 3.10–3.13 installs only the lightweight prebuilt `zstandard` wheel to stream Codex `.jsonl.zst` archives (still degrades gracefully to system `zstd` CLI or rotation-safe cache preservation when run directly from source, with zero Node.js build steps).
- **100% Local Static Assets**: Loads zero external CDNs, fonts, or remote scripts; static CSS is inlined locally and protected by a dynamically hashed SHA-256 Content Security Policy (CSP).
- **Non-Invasive Custom Themes**: Drop personal wallpapers, palettes, or private theme packs into your local themes directory without modifying source code or running build scripts. See the [Custom Local Themes Guide](docs/CUSTOM_THEMES.en.md).

## Privacy and Read-Only Architecture

Agent Confluo observes local Agent platform logs strictly read-only without interfering with running sessions. See [SECURITY.md](SECURITY.md) for the complete threat model.

1. **Zero Side Effects on Third-Party Directories**: Rejects symlinks outside authorized roots and copies third-party SQLite databases into an isolated `0700` temporary directory with `PRAGMA query_only=ON`, preventing lock contention or stray `-wal` / `-shm` files in third-party app directories.
2. **Zero Credential Access**: Never reads authentication files, OAuth tokens, browser cookies, OS keychains, or environment API keys.
3. **No Background Quota Polling**: Never runs background timers against provider quota APIs. Codex limits are read purely from local disk logs with zero network traffic. Antigravity quota sync **requires installing the official `agy` CLI** and runs only on dashboard open past a 15-minute cooldown or when clicking manual sync (configurable to 10-minute active cooldown or manual-only). Without `agy`, all local log analytics and charts still work completely.
4. **Loopback-Only Hardened HTTP Server**: Refuses non-loopback bind addresses and enforces exact-port `Host` checks, same-origin `Origin` and `Sec-Fetch-Site` validation, and custom CSRF headers.

## Quick Start

### Requirements

- OS: macOS, Linux, or Windows
- Python 3.10 or higher (stdlib-only on Python 3.14+; auto-installs lightweight `zstandard` on Python 3.10–3.13 for Codex `.jsonl.zst` archives)
- A modern desktop browser (Chrome, Safari, Edge, or Firefox)
- (Optional) Official `agy` CLI on `PATH`: only needed if you want to sync live Antigravity subscription quotas (all local log analytics and charts work without it)

### Install as a Global CLI Command (Recommended)

Install with `uv` or `pipx` to launch `agent-confluo` (or the shorthand `confluo`) from any directory and open `http://127.0.0.1:7890`:

```bash
# Install with uv (recommended)
uv tool install git+https://github.com/biubiumoli/agent-confluo

# Or install with pipx
pipx install git+https://github.com/biubiumoli/agent-confluo

# Launch from any directory
agent-confluo
# Or use the shorthand alias
confluo
```

> On slow or proxied networks, install the lightweight ~6 MB `.whl` directly from [GitHub Releases](https://github.com/biubiumoli/agent-confluo/releases/latest) (`uv tool install <release .whl URL>`) to skip cloning screenshot history and build steps. Running `confluo update` also prefers the official Release `.whl` (falling back to the release tag tarball) and verifies the installed version afterward.

### Run Instantly Without Installing

Try the dashboard immediately in an isolated environment using `uvx`:

```bash
uvx --from git+https://github.com/biubiumoli/agent-confluo agent-confluo
```

### Run from Source

```bash
git clone https://github.com/biubiumoli/agent-confluo.git
cd agent-confluo

# Option 1: Install editable CLI command
pip install -e .
agent-confluo

# Option 2: Run directly without installation
python3 -m agent_confluo
```

### Pure Demo Mode

Preview the full dashboard using 100% synthetic data without reading any local Agent platform logs:

```bash
agent-confluo --demo
# Or from source
python3 -m agent_confluo --demo
```

### Optional: Auto-Start Background Service (Off by Default)

By default, `Agent Confluo` **never** installs any startup items or background daemons—it runs only while invoked in your terminal. If you want `http://127.0.0.1:7890` always ready from a browser bookmark without keeping a terminal open, you can explicitly opt in to a strictly loopback-only background service (removable anytime with one command):

```bash
# Install & start background login service (macOS LaunchAgent / Linux systemd --user / Windows Startup)
confluo service install
# Optional custom port, cache dir, or themes dir (automatically switches to a free port on conflict):
# confluo service install --port 7890 --cache-dir ~/.cache/agent-confluo --themes-dir ~/.config/agent-confluo/themes

# Inspect service state, PID, live health on the installed port, and log path
confluo service status

# Restart the background service
confluo service restart

# Stop and cleanly remove the login background service
confluo service uninstall
```

> Running from a source clone without global install? Use `python3 -m agent_confluo service install` / `uninstall`.

### Optional: Check & Upgrade to Latest GitHub Updates (Off by Default)

Agent Confluo makes **zero automatic external network requests** by default. When you want to track upstream updates safely:

- **Dashboard UI (both local & self-hosted cloud)**: Click the version pill next to the title to open **Version & Updates**, check manually on demand, or opt in to **Check Daily (24h local cache)**. When an update is available, the dashboard shows a lightweight badge and a copyable CLI upgrade command—never auto-downloading or executing remote code silently.
- **Safe CLI upgrader**:

```bash
# Check GitHub for newer releases or main commits without modifying local files
confluo update --check

# Auto-detect your install method (git / uv tool / pipx / pip), upgrade, and restart the background service if installed
confluo update
```

### Optional: Native Timing Add-ons for Pi & Claude Code (Zero Proxy)

Antigravity (`conversations/*.db`), Codex (`item_completed`), and Oh My Pi (`~/.omp/agent/sessions/`) report native hardware-measured TTFT & OTPS out of the box. For official Pi and Claude Code, Agent Confluo works zero-config with measured E2E speed plus dynamic rolling Theil-Sen regression (`~`), and also supports two optional zero-proxy upgrades:

- **Official Pi (upgrade to 100% measured TTFT + OTPS)**:
  - Option 1: Install the lightweight extension [extras/pi-extension/confluo-timing.ts](extras/pi-extension/confluo-timing.ts) (appends numeric timing metadata only to `~/.pi/agent/confluo-timing.jsonl`; zero prompts, zero network):
    ```bash
    mkdir -p ~/.pi/agent/extensions
    cp extras/pi-extension/confluo-timing.ts ~/.pi/agent/extensions/
    ```
  - Option 2: If you already use `pi-tps`, Agent Confluo automatically parses inline `customType: "tps"` session entries and `~/.cache/pi-telemetry/` exports.
- **Claude Code (optional local loopback OTLP receiver for exact `duration_ms`)**:
  - While Agent Confluo is running on `127.0.0.1:7890`, point Claude Code's official OTLP JSON exporter to loopback (stores only numeric `claude_code.api_request` timings; zero proxying, zero prompt capture):
    ```bash
    export CLAUDE_CODE_ENABLE_TELEMETRY=1
    export OTEL_LOGS_EXPORTER=otlp
    export OTEL_EXPORTER_OTLP_PROTOCOL=http/json
    export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:7890
    ```

### Optional: Remote & Mobile Access (Off by Default)

By default, Agent Confluo strictly binds to loopback with **zero external exposure**. If you want to view your workstation's dashboard from your phone or another computer, we recommend choosing between two self-hosted architectures depending on whether you need offline viewing or a custom domain:

| Option | Recommended For | Custom Domain? | Works When Host Sleeps? | Highlights |
| :--- | :--- | :---: | :---: | :--- |
| **Option A: Tailscale Private Mesh** | **Fastest Zero-Domain Setup (3 min)** | Not needed | No (host must be awake) | Install Tailscale on host & phone under one account; encrypted private `*.ts.net` HTTPS with zero cloud deployment and live local refresh/quota sync |
| **Option B: Cloudflare Workers + KV + Access Snapshots** | **★ Our Recommended Cloud Architecture** | Optional (custom domain best; free `*.workers.dev` also supported) | **Yes** | Host pushes gzipped incremental diffs one-way to your own Cloudflare KV; mobile/remote browsers view read-only snapshots behind Zero Trust email OTP with zero open host ports and generous free tiers |

#### Option A: Tailscale Private Mesh (No Domain, Live Local View)

1. Install [Tailscale](https://tailscale.com/) on both your workstation and phone and sign in to the same account.
2. Start the local loopback background service and expose it privately to your Tailnet:

```bash
confluo service install
tailscale serve --bg 7890
```

Open the printed `https://<machine>.<tailnet>.ts.net` URL on your phone (strictly accessible only inside your private Tailnet).

#### Option B: Cloudflare Workers + KV + Access Private Snapshots (★ Our Recommended Cloud Architecture)

Agent Confluo ships with a built-in, opt-in incremental snapshot publisher (`confluo cloud push` / `confluo cloud status` — strictly silent with zero network calls unless configured) plus a complete, sanitized deployment kit and pure-Python asset builder in the repository:

- Reference Worker: [deploy/cloudflare/worker.mjs](deploy/cloudflare/worker.mjs)
- Pure-Python slim HTML + ETag/CSP builder: [deploy/cloudflare/build_assets.py](deploy/cloudflare/build_assets.py)
- Config templates: [deploy/cloudflare/wrangler.jsonc.example](deploy/cloudflare/wrangler.jsonc.example), [deploy/cloudflare/cloud.json.example](deploy/cloudflare/cloud.json.example)
- Full step-by-step walkthrough: [Cloudflare Self-Hosted Deployment Guide](deploy/cloudflare/README.en.md)

> Privacy boundary: Option B uploads only aggregated usage and performance metric snapshots (never raw conversation text, prompts, code snippets, or local credentials; set `"include_titles": false` in `cloud.json` to redact session titles). All snapshots remain exclusively inside your own Cloudflare account and KV namespace.

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--port` | `7890` | Local loopback HTTP port; if already in use, warns about the conflict, automatically switches to the next free port, and reports the deployed URL (`0` requests an OS ephemeral port) |
| `--host` | `127.0.0.1` | Loopback bind address (`127.0.0.1`, `localhost`, or `::1` only) |
| `--demo` | Off | Serve the 100% synthetic 5-platform demo dataset without reading disk logs |
| `--no-open` | Off | Start the local server without automatically opening a browser tab |
| `--sync-quota` | Off | Run one cooldown-guarded `agy usage --json` sync at startup (requires official `agy` CLI) |
| `--cache-dir` | User cache dir | Override the incremental SQLite index & local cache directory (also reads `AGENT_CONFLUO_CACHE_DIR`) |
| `--themes-dir` | User config dir | Override external custom themes directory (also reads `AGENT_CONFLUO_THEMES_DIR`) |
| `--version` | None | Print the installed version and exit |

<details>
<summary>Default discovery paths and environment variable overrides</summary>

All platform log roots, cache paths, custom theme directories, and cloud config paths can be overridden via environment variables. Running `confluo service install` automatically preserves active non-secret path overrides in the installed background service (tokens and credentials are never written to service files).

| Component | Default Path | Override Env Var / Flag |
| :--- | :--- | :--- |
| Antigravity logs | `~/.gemini/antigravity/brain/<conversation_id>/.system_generated/logs/transcript.jsonl`, `conversations/*.db` (incl. `antigravity-cli`), and summary database | `ANTIGRAVITY_HOME`, `GEMINI_CLI_HOME` |
| Codex logs | JSONL session files under `~/.codex/sessions/`, `session_index.jsonl`, and `state_5.sqlite` | `CODEX_HOME` |
| Claude Code logs | JSONL files under `~/.claude/{projects,transcripts}/`, `~/.config/claude/projects/`, and `stats-cache.json` | `CLAUDE_CONFIG_DIR` (comma-separated supported) |
| Pi / Oh My Pi logs | JSONL session files under `~/.pi/agent/sessions/`, `~/.omp/agent/sessions/`, and optional `confluo-timing.jsonl` | `PI_CODING_AGENT_DIR`, `PI_CODING_AGENT_SESSION_DIR`, `OMP_HOME` |
| T3 Code attribution | `~/.t3/userdata/statev2.sqlite` or desktop userdata dir (falls back to legacy `state.sqlite`) | `T3CODE_HOME`, `T3_HOME` |
| Incremental SQLite cache | macOS & Linux: `${XDG_CACHE_HOME:-~/.cache}/agent-confluo/index.sqlite`<br>Windows: `%LOCALAPPDATA%\agent-confluo\cache\index.sqlite` | `--cache-dir` or `AGENT_CONFLUO_CACHE_DIR` |
| External themes directory | macOS & Linux: `${XDG_CONFIG_HOME:-~/.config}/agent-confluo/themes/`<br>Windows: `%APPDATA%\agent-confluo\themes\` | `--themes-dir` or `AGENT_CONFLUO_THEMES_DIR` |
| Optional cloud sync config | macOS & Linux: `${XDG_CONFIG_HOME:-~/.config}/agent-confluo/cloud.json`<br>Windows: `%APPDATA%\agent-confluo\cloud.json` | `AGENT_CONFLUO_CLOUD_CONFIG` |

</details>

## Running Tests

All unit tests run against isolated temporary synthetic fixtures without touching real user logs:

```bash
python3 -m unittest discover -s tests -v
```

The test suite verifies all 5 platform parsers, streaming chunk deduplication, additive versus inclusive token math, T3 attribution and revocation, digit-for-digit metric reconciliation, SQLite read-only isolation and ownership guards, demo parity, CLI error handling, and loopback security boundaries.

## Contributing and License

Issues and pull requests are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) before submitting changes.

Licensed under the [MIT License](LICENSE). Third-party embedded CSS license notices are listed in [THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md).
