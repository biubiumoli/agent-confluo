/**
 * Agent Confluo native TTFT & decode-speed timing extension for Pi Coding Agent.
 *
 * Records zero-PII streaming timing metrics (`ttftMs`, `streamMs`, `totalMs`) via
 * `pi.appendEntry("confluo_timing", ...)` directly inside Pi's session JSONL so
 * Agent Confluo computes exact native TTFT and OTPS without heuristics.
 *
 * Usage:
 *   pi --extension /path/to/confluo-timing.ts
 *   # or place in ~/.pi/agent/extensions/confluo-timing.ts
 */

interface PendingTiming {
  timing: {
    ttftMs: number;
    streamMs: number;
    totalMs: number;
  };
  tokens: {
    output: number;
  };
}

export default function registerConfluoTimingExtension(pi: any) {
  let reqStartPerf: number | null = null;
  let firstTokPerf: number | null = null;
  let lastTokPerf: number | null = null;
  let pending: PendingTiming | null = null;

  const flushPending = (entryId?: string) => {
    if (!pending) return;
    const payload: Record<string, unknown> = {
      timing: pending.timing,
      tokens: pending.tokens,
    };
    if (entryId) {
      payload.entryId = entryId;
    }
    pending = null;
    try {
      if (typeof pi?.appendEntry === "function") {
        pi.appendEntry("confluo_timing", payload);
      }
    } catch {
      // Never interfere with agent execution if session entry write is unavailable.
    }
  };

  pi.on("before_provider_request", () => {
    flushPending();
    reqStartPerf = performance.now();
    firstTokPerf = null;
    lastTokPerf = null;
  });

  pi.on("message_start", (event: any) => {
    if (event?.message?.role !== "assistant") return;
    if (reqStartPerf === null) {
      reqStartPerf = performance.now();
      firstTokPerf = null;
      lastTokPerf = null;
    }
  });

  pi.on("message_update", (event: any) => {
    const ame = event?.assistantMessageEvent;
    const t = String(ame?.type || "");
    const isDelta =
      t === "text_delta" ||
      t === "thinking_delta" ||
      t === "toolcall_delta";
    if (!isDelta) return;
    if (typeof ame?.delta === "string" && ame.delta.length === 0) return;

    const nowP = performance.now();
    if (firstTokPerf === null) {
      firstTokPerf = nowP;
    }
    lastTokPerf = nowP;
  });

  pi.on("message_end", (event: any) => {
    const msg = event?.message;
    if (!msg || msg.role !== "assistant") return;
    const endPerf = performance.now();
    const startP = reqStartPerf;
    const firstP = firstTokPerf;
    const lastP = lastTokPerf;

    reqStartPerf = null;
    firstTokPerf = null;
    lastTokPerf = null;

    if (startP === null || firstP === null) return;

    const measuredTotal = Math.max(0, endPerf - startP);
    const nativeDur = Number(msg?.durationMs || msg?.duration || 0);
    const totalMs =
      Number.isFinite(nativeDur) && nativeDur >= 20 ? nativeDur : measuredTotal;
    if (totalMs < 20) return;

    const rawTtft = Math.max(10, firstP - startP);
    const ttftMs = Math.round(
      totalMs > 60 ? Math.min(rawTtft, totalMs - 10) : rawTtft
    );
    const measuredStream = Math.max(
      lastP !== null ? lastP - firstP : 0,
      endPerf - firstP
    );
    const streamMs = Math.round(
      Math.max(measuredStream, totalMs > ttftMs ? totalMs - ttftMs : 0)
    );
    if (ttftMs < 10 || streamMs < 50) return;

    const outTok = Math.max(0, Number(msg?.usage?.output || 0));
    pending = {
      timing: {
        ttftMs,
        streamMs,
        totalMs: Math.round(totalMs),
      },
      tokens: {
        output: Number.isFinite(outTok) ? outTok : 0,
      },
    };
  });

  pi.on("turn_end", (event: any) => {
    const entryId =
      typeof event?.messageEntryId === "string" ? event.messageEntryId.trim() : "";
    flushPending(entryId || undefined);
  });

  pi.on("agent_end", () => {
    flushPending();
  });

  pi.on("session_shutdown", () => {
    flushPending();
  });
}
