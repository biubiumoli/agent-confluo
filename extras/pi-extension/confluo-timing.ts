/**
 * Agent Confluo — Lightweight Pi Timing Extension (Zero Proxy · Zero Network · Zero Prompts)
 *
 * Captures sub-millisecond native TTFT and streaming decode duration via Pi's official
 * ExtensionAPI (`turn_start`, `message_start`, `message_update`, `message_end`) and appends
 * numeric timing records to `~/.pi/agent/confluo-timing.jsonl` (mode 0600).
 *
 * Install:
 *   mkdir -p ~/.pi/agent/extensions
 *   cp confluo-timing.ts ~/.pi/agent/extensions/confluo-timing.ts
 */

import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

interface PiEventContext {
  sessionManager?: {
    getSessionId?: () => string | undefined;
    getLeafId?: () => string | null | undefined;
  };
}

interface PiExtensionAPI {
  on: (event: string, handler: (event: any, ctx?: PiEventContext) => void | Promise<void>) => void;
}

function resolveSidecarPath(): string {
  const base = process.env.PI_CODING_AGENT_DIR
    ? path.resolve(process.env.PI_CODING_AGENT_DIR.replace(/^~(?=$|\/)/, os.homedir()))
    : path.join(os.homedir(), ".pi", "agent");
  return path.join(base, "confluo-timing.jsonl");
}

function appendTimingRecord(rec: Record<string, unknown>): void {
  try {
    const outPath = resolveSidecarPath();
    fs.mkdirSync(path.dirname(outPath), { recursive: true, mode: 0o700 });
    fs.appendFileSync(outPath, JSON.stringify(rec) + "\n", { encoding: "utf8", mode: 0o600 });
  } catch {
    // Never interrupt Pi execution if disk write fails
  }
}

export default function (pi: PiExtensionAPI): void {
  let reqStartPerf = 0;
  let firstChunkPerf = 0;

  pi.on("turn_start", () => {
    reqStartPerf = performance.now();
    firstChunkPerf = 0;
  });

  pi.on("message_start", (event: any) => {
    if (event?.message?.role === "assistant") {
      if (reqStartPerf <= 0) {
        reqStartPerf = performance.now();
      }
      firstChunkPerf = 0;
    }
  });

  pi.on("message_update", (event: any) => {
    if (firstChunkPerf <= 0 && reqStartPerf > 0) {
      const role = event?.message?.role;
      if (!role || role === "assistant") {
        firstChunkPerf = performance.now();
      }
    }
  });

  pi.on("message_end", (event: any, ctx?: PiEventContext) => {
    const msg = event?.message;
    if (!msg || msg.role !== "assistant") return;

    const endPerf = performance.now();
    const startPerf = reqStartPerf > 0 ? reqStartPerf : 0;
    const firstPerf = firstChunkPerf > 0 ? firstChunkPerf : 0;
    reqStartPerf = 0;
    firstChunkPerf = 0;

    if (startPerf <= 0 || endPerf <= startPerf) return;

    const durationMs = Math.round((endPerf - startPerf) * 100) / 100;
    const ttftMs = firstPerf > startPerf ? Math.round((firstPerf - startPerf) * 100) / 100 : null;
    const streamMs = firstPerf > startPerf && endPerf >= firstPerf ? Math.round((endPerf - firstPerf) * 100) / 100 : null;

    const usage = msg.usage && typeof msg.usage === "object" ? msg.usage : {};
    const outTok = Number(usage.output ?? usage.output_tokens ?? 0);
    const sessionId = ctx?.sessionManager?.getSessionId?.() ?? "";
    const entryId = ctx?.sessionManager?.getLeafId?.() ?? "";

    appendTimingRecord({
      ts: Date.now() / 1000,
      sessionId,
      entryId,
      model: String(msg.responseModel ?? msg.model ?? ""),
      outputTokens: Number.isFinite(outTok) ? Math.max(0, Math.round(outTok)) : 0,
      ttftMs,
      streamMs,
      durationMs,
    });
  });
}
