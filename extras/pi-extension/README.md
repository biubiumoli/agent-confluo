# Optional Pi Extension: Native TTFT & OTPS for Agent Confluo

Official `badlogic/pi-mono` writes `durationMs` into session JSONL logs (giving Agent Confluo exact E2E TPS), but does not persist Time-to-First-Token (`ttftMs`) on disk by default.

You have **three zero-proxy ways** to get 100% hardware-measured native TTFT & OTPS for Pi in Agent Confluo:

1. **Use `confluo-timing.ts` (recommended for official Pi — ~80 lines, zero dependencies)**:
   ```bash
   mkdir -p ~/.pi/agent/extensions
   cp extras/pi-extension/confluo-timing.ts ~/.pi/agent/extensions/confluo-timing.ts
   ```
   Restart Pi. After every assistant reply, it appends numeric timing metadata (`ts`, `sessionId`, `entryId`, `model`, `outputTokens`, `ttftMs`, `streamMs`, `durationMs` — **zero prompts, zero responses, zero network calls**) to `~/.pi/agent/confluo-timing.jsonl`. Agent Confluo detects it automatically on the next refresh.

2. **Already using [`monotykamary/pi-tps`](https://github.com/monotykamary/pi-tps)?**
   No extra setup required! Agent Confluo automatically reads `pi-tps` inline `type: "custom", customType: "tps"` entries inside `~/.pi/agent/sessions/**/*.jsonl` as well as `/tps-export` files in `~/.cache/pi-telemetry/`.

3. **Already using [`Oh My Pi` (`omp`)](https://github.com/can1357/oh-my-pi)?**
   No extra setup required! Agent Confluo automatically scans `~/.omp/agent/sessions/**/*.jsonl` and reads native `ttft` and `duration` fields directly.
