"""Transparent API-equivalent pricing and model normalization table.

All prices are USD per 1,000,000 tokens:
  (input_per_1m, cache_read_per_1m, cache_write_per_1m, output_per_1m)

For BYOK platforms (e.g., Pi) where logs record native `cost.total`, native cost
takes precedence; for subscription harnesses (Antigravity, Codex, Claude Code),
these published / tier-equivalent API rates compute equivalent spend and prompt-cache
savings transparently.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ModelRate:
    input_per_1m: float
    cache_read_per_1m: float
    cache_write_per_1m: float
    output_per_1m: float


# Prefix-matched (lowercase) reference pricing table, most specific first.
# Cache-read rates reflect published 2026 tiers: up to 95% off (0.05x) on Gemini 4,
# OpenAI GPT-5/6, and Claude 5; 90% off (0.10x) on Gemini 3/2.5 and Claude 3/4.
_PRICING_RULES: list[tuple[str, ModelRate]] = [
    # Gemini 4 / Antigravity family (API-equivalent tier rates, 95% implicit cache-read discount)
    ("gemini-4-neon", ModelRate(2.50, 0.125, 2.50, 15.00)),
    ("gemini-4-carbon", ModelRate(1.50, 0.075, 1.50, 9.00)),
    ("gemini-4-hydrogen", ModelRate(0.60, 0.03, 0.60, 3.60)),
    ("gemini-4-argon", ModelRate(0.35, 0.0175, 0.35, 1.80)),
    ("gemini-3", ModelRate(2.00, 0.20, 2.00, 12.00)),
    ("gemini-2.5-pro", ModelRate(1.25, 0.125, 1.25, 10.00)),
    ("gemini-2.5-flash", ModelRate(0.30, 0.03, 0.30, 2.50)),
    ("gemini", ModelRate(1.25, 0.125, 1.25, 10.00)),
    # OpenAI / Codex family (most-specific mini/nano tiers first!)
    ("gpt-6.2-astra", ModelRate(2.50, 0.125, 2.50, 15.00)),
    ("gpt-6.2-sol", ModelRate(1.25, 0.0625, 1.25, 10.00)),
    ("gpt-6.1-sol", ModelRate(1.25, 0.0625, 1.25, 10.00)),
    ("gpt-6-astra", ModelRate(2.50, 0.125, 2.50, 15.00)),
    ("gpt-5-nano", ModelRate(0.05, 0.005, 0.05, 0.40)),
    ("gpt-5-mini", ModelRate(0.25, 0.025, 0.25, 2.00)),
    ("gpt-5.4", ModelRate(2.00, 0.10, 2.00, 12.00)),
    ("gpt-5.3", ModelRate(1.75, 0.0875, 1.75, 10.00)),
    ("gpt-5", ModelRate(1.50, 0.075, 1.50, 10.00)),
    ("codex-auto-review", ModelRate(0.60, 0.03, 0.60, 3.00)),
    ("codex-mini", ModelRate(0.50, 0.025, 0.50, 2.00)),
    ("o3-pro", ModelRate(10.00, 2.50, 10.00, 40.00)),
    ("o3-mini", ModelRate(1.10, 0.275, 1.10, 4.40)),
    ("o3", ModelRate(2.00, 0.50, 2.00, 8.00)),
    ("o4-mini", ModelRate(1.10, 0.275, 1.10, 4.40)),
    ("gpt-4o-mini", ModelRate(0.15, 0.075, 0.15, 0.60)),
    ("gpt-4o", ModelRate(2.50, 1.25, 2.50, 10.00)),
    # Anthropic / Claude family (explicit 1.25x 5m cache-write pricing; 95% read on 5.x, 90% on 3/4.x)
    ("claude-opus-5", ModelRate(5.00, 0.25, 6.25, 25.00)),
    ("claude-sonnet-5", ModelRate(3.00, 0.15, 3.75, 15.00)),
    ("claude-opus-4-6", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4.6", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4-5", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4.5", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4-1", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-opus-4.1", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-opus-4", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-sonnet-4", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-haiku-4-5", ModelRate(1.00, 0.10, 1.25, 5.00)),
    ("claude-haiku-4.5", ModelRate(1.00, 0.10, 1.25, 5.00)),
    ("claude-haiku-4", ModelRate(0.80, 0.08, 1.00, 4.00)),
    ("claude-3-opus", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-3-7-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3-5-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3-5-haiku", ModelRate(0.80, 0.08, 1.00, 4.00)),
    ("claude", ModelRate(3.00, 0.30, 3.75, 15.00)),
]

_DEFAULT_RATE = ModelRate(2.00, 0.20, 2.00, 10.00)


def lookup_rate(model_raw: str) -> ModelRate:
    m = (model_raw or "").strip().lower()
    # Strip multi-level provider prefixes like "openrouter/openai/gpt-5.4" -> "gpt-5.4"
    if "/" in m:
        m = m.rsplit("/", 1)[-1]
    for prefix, rate in _PRICING_RULES:
        if m.startswith(prefix):
            return rate
        # Boundary-safe match so e.g. "o3" never hijacks "qwen-pro3", while supporting Bedrock/Vertex delimiters
        if len(prefix) >= 3 and re.search(rf"(?:^|[-_.@:]){re.escape(prefix)}(?:$|[-_.@:0-9])", m):
            return rate
    return _DEFAULT_RATE


def compute_cost_and_savings(
    model_raw: str,
    uncached_input: int,
    cache_read: int,
    cache_write: int,
    output_tokens: int,
    native_cost_usd: float | None = None,
) -> tuple[float, float]:
    """Return `(cost_usd, net_cache_savings_usd)`."""
    rate = lookup_rate(model_raw)
    has_native = (
        native_cost_usd is not None
        and not isinstance(native_cost_usd, bool)
        and math.isfinite(float(native_cost_usd))
        and float(native_cost_usd) >= 0.0
    )
    if has_native:
        cost = float(native_cost_usd)
        if cost == 0.0:
            return 0.0, 0.0
    else:
        cost = (
            uncached_input * rate.input_per_1m
            + cache_read * rate.cache_read_per_1m
            + cache_write * rate.cache_write_per_1m
            + output_tokens * rate.output_per_1m
        ) / 1_000_000.0
    # Net savings = cache-read discount minus explicit cache-write surcharge
    read_discount = cache_read * (rate.input_per_1m - rate.cache_read_per_1m)
    write_surcharge = cache_write * max(0.0, rate.cache_write_per_1m - rate.input_per_1m)
    saved = max(0.0, (read_discount - write_surcharge) / 1_000_000.0)
    return cost, saved


def format_model_label(model_raw: str, platform: str = "", effort: str = "") -> tuple[str, str]:
    """Normalize raw model IDs into clean (display_name, sub_badge)."""
    raw = (model_raw or "unknown").strip()
    if "/" in raw:
        raw = raw.rsplit("/", 1)[-1]
    low = raw.lower()
    is_pi = platform == "Pi"

    def _finish(label: str, default_sub: str) -> tuple[str, str]:
        if is_pi:
            pi_lbl = label if label.startswith("Pi · ") else f"Pi · {label}"
            return pi_lbl, effort or "byok"
        return label, effort or default_sub

    # Antigravity / Gemini
    if low.startswith("gemini-4-neon"):
        sub = "xhigh" if "xhigh" in low else "high" if "high" in low else "std"
        return _finish("Gemini 4 Neon", sub)
    if low.startswith("gemini-4-hydrogen"):
        sub = "tiered-high" if "tiered" in low else "high" if "high" in low else "std"
        return _finish("Gemini 4 Hydrogen", sub)
    if low.startswith("gemini-4-carbon"):
        return _finish("Gemini 4 Carbon", "high" if "high" in low else "std")
    if low.startswith("gemini-4-argon"):
        return _finish("Gemini 4 Argon", "fast")
    if low.startswith("gemini-3"):
        return _finish(raw.replace("-", " ").title(), "std")
    if low.startswith("gemini-2.5-pro"):
        return _finish("Gemini 2.5 Pro", "pro")
    if low.startswith("gemini-2.5-flash"):
        return _finish("Gemini 2.5 Flash", "flash")

    # Codex / OpenAI
    if low == "gpt-6.2-astra":
        return _finish("GPT-6.2-Astra", "high")
    if low == "gpt-6.2-sol":
        return _finish("GPT-6.2-Sol", "std")
    if low == "codex-auto-review":
        return _finish("Codex Auto-Review", "guardian")
    if low.startswith("gpt-"):
        pretty = "GPT-" + raw[4:]
        return _finish(pretty, "std")

    # Claude (handles direct Anthropic, Bedrock, and Vertex model IDs)
    if "claude-opus-5-5" in low or "claude-opus-5.5" in low:
        sub = "high" if "high" in low else "max"
        return ("Pi · Opus 5.5" if is_pi else "Claude Opus 5.5"), effort or ("byok" if is_pi else sub)
    if "claude-sonnet-5-5" in low or "claude-sonnet-5.5" in low:
        sub = "high" if "high" in low else "std"
        return ("Pi · Sonnet 5.5" if is_pi else "Claude Sonnet 5.5"), effort or ("byok" if is_pi else sub)
    if "claude-opus-4-6" in low or "claude-opus-4.6" in low:
        return ("Pi · Opus 4.6" if is_pi else "Claude Opus 4.6"), effort or ("byok" if is_pi else "max")
    if "claude-sonnet-4-6" in low or "claude-sonnet-4.6" in low:
        return ("Pi · Sonnet 4.6" if is_pi else "Claude Sonnet 4.6"), effort or ("byok" if is_pi else "std")
    if "claude-opus-4-5" in low or "claude-opus-4.5" in low:
        return ("Pi · Opus 4.5" if is_pi else "Claude Opus 4.5"), effort or ("byok" if is_pi else "max")
    if "claude-sonnet-4-5" in low or "claude-sonnet-4.5" in low:
        return ("Pi · Sonnet 4.5" if is_pi else "Claude Sonnet 4.5"), effort or ("byok" if is_pi else "std")
    if "claude-haiku-4-5" in low or "claude-haiku-4.5" in low:
        return ("Pi · Haiku 4.5" if is_pi else "Claude Haiku 4.5"), effort or ("byok" if is_pi else "fast")
    if "claude-opus-4-1" in low or "claude-opus-4.1" in low:
        return ("Pi · Opus 4.1" if is_pi else "Claude Opus 4.1"), effort or ("byok" if is_pi else "max")
    if "claude-opus-4" in low:
        return ("Pi · Opus 4" if is_pi else "Claude Opus 4"), effort or ("byok" if is_pi else "max")
    if "claude-sonnet-4" in low:
        return ("Pi · Sonnet 4" if is_pi else "Claude Sonnet 4"), effort or ("byok" if is_pi else "std")
    if "claude-haiku-4" in low:
        return ("Pi · Haiku 4" if is_pi else "Claude Haiku 4"), effort or ("byok" if is_pi else "fast")
    if "claude-3-7-sonnet" in low or "claude-3.7-sonnet" in low:
        return ("Pi · Sonnet 3.7" if is_pi else "Claude Sonnet 3.7"), effort or ("byok" if is_pi else "std")
    if "claude-3-5-sonnet" in low or "claude-3.5-sonnet" in low:
        return ("Pi · Sonnet 3.5" if is_pi else "Claude Sonnet 3.5"), effort or ("byok" if is_pi else "std")
    if "claude-3-5-haiku" in low or "claude-3.5-haiku" in low:
        return ("Pi · Haiku 3.5" if is_pi else "Claude Haiku 3.5"), effort or ("byok" if is_pi else "fast")
    if "claude-3-opus" in low:
        return ("Pi · Opus 3" if is_pi else "Claude Opus 3"), effort or ("byok" if is_pi else "max")

    return _finish(raw, "std")
