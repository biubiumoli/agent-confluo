"""Transparent API-equivalent pricing and model normalization table.

All prices are USD per 1,000,000 tokens:
  (input_per_1m, cache_read_per_1m, cache_write_per_1m, output_per_1m)

For BYOK platforms (e.g., Pi) where logs record native `cost.total`, native cost
takes precedence; for subscription harnesses (Antigravity, Codex, Claude Code),
these published / tier-equivalent API rates compute equivalent spend and prompt-cache
savings transparently.
"""

from __future__ import annotations

from functools import lru_cache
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
    # Gemini 4 / Antigravity family (Official Google Gemini API Standard tier, 95% implicit cache-read discount)
    ("gemini-4-carbon", ModelRate(4.00, 0.20, 4.00, 20.00)),
    ("gemini-4-neon", ModelRate(3.00, 0.15, 3.00, 15.00)),
    ("gemini-4-hydrogen", ModelRate(1.50, 0.075, 1.50, 7.50)),
    ("gemini-helium", ModelRate(1.50, 0.075, 1.50, 7.50)),
    ("gemini-4-argon", ModelRate(0.35, 0.0175, 0.35, 1.80)),
    ("gemini-3.8-flash", ModelRate(0.75, 0.075, 0.75, 3.75)),
    ("gemini-3.7-flash", ModelRate(0.75, 0.075, 0.75, 3.75)),
    ("gemini-3.6-flash", ModelRate(0.75, 0.075, 0.75, 3.75)),
    ("gemini-3.5-flash-lite", ModelRate(0.30, 0.03, 0.30, 2.50)),
    ("gemini-3", ModelRate(2.00, 0.20, 2.00, 12.00)),
    ("gemini-2.5-pro", ModelRate(1.25, 0.125, 1.25, 10.00)),
    ("gemini-2.5-flash", ModelRate(0.30, 0.03, 0.30, 2.50)),
    ("gemini", ModelRate(1.25, 0.125, 1.25, 10.00)),
    # OpenAI / Codex family (Official OpenAI API Standard tier; most-specific mini/nano tiers first!)
    ("gpt-6.3-astra", ModelRate(8.00, 0.40, 8.00, 40.00)),
    ("gpt-6.2-astra", ModelRate(8.00, 0.40, 8.00, 40.00)),
    ("gpt-6-astra", ModelRate(8.00, 0.40, 8.00, 40.00)),
    ("gpt-6.2-sol", ModelRate(2.00, 0.10, 2.00, 10.00)),
    ("gpt-6.1-sol", ModelRate(2.00, 0.10, 2.00, 10.00)),
    ("gpt-6-luna", ModelRate(0.10, 0.01, 0.10, 0.50)),
    ("gpt-5.4-nano", ModelRate(0.20, 0.02, 0.20, 1.25)),
    ("gpt-5.4-mini", ModelRate(0.75, 0.075, 0.75, 4.50)),
    ("gpt-5.4", ModelRate(2.50, 0.25, 2.50, 15.00)),
    ("gpt-5-nano", ModelRate(0.05, 0.005, 0.05, 0.40)),
    ("gpt-5-mini", ModelRate(0.25, 0.025, 0.25, 2.00)),
    ("gpt-5.3", ModelRate(1.75, 0.175, 1.75, 14.00)),
    ("gpt-5", ModelRate(1.50, 0.075, 1.50, 10.00)),
    ("codex-auto-review", ModelRate(0.60, 0.03, 0.60, 3.00)),
    ("codex-mini", ModelRate(0.50, 0.025, 0.50, 2.00)),
    ("o3-pro", ModelRate(10.00, 2.50, 10.00, 40.00)),
    ("o3-mini", ModelRate(1.10, 0.275, 1.10, 4.40)),
    ("o3", ModelRate(2.00, 0.50, 2.00, 8.00)),
    ("o4-mini", ModelRate(1.10, 0.275, 1.10, 4.40)),
    ("gpt-4o-mini", ModelRate(0.15, 0.075, 0.15, 0.60)),
    ("gpt-4o", ModelRate(2.50, 1.25, 2.50, 10.00)),
    # Anthropic / Claude family (explicit 1.25x 5m cache-write pricing; 90% cache-read discount)
    ("claude-opus-5-5", ModelRate(4.00, 0.40, 5.00, 20.00)),
    ("claude-opus-5.5", ModelRate(4.00, 0.40, 5.00, 20.00)),
    ("claude-opus-5", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-sonnet-5", ModelRate(2.00, 0.20, 2.50, 10.00)),
    ("claude-haiku-5", ModelRate(0.80, 0.08, 1.00, 4.00)),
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
    ("claude-opus", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-haiku", ModelRate(1.00, 0.10, 1.25, 5.00)),
    ("claude", ModelRate(3.00, 0.30, 3.75, 15.00)),
    # Alibaba Qwen family (Model Studio / DashScope published USD tiers; ~80% implicit cache-read discount)
    ("qwen4-35b", ModelRate(0.14, 0.03, 0.14, 1.00)),
    ("qwen3.5-35b", ModelRate(0.14, 0.03, 0.14, 1.00)),
    ("qwen3-30b", ModelRate(0.14, 0.03, 0.14, 1.00)),
    ("qwen3.5-flash", ModelRate(0.10, 0.02, 0.10, 0.40)),
    ("qwen3-flash", ModelRate(0.10, 0.02, 0.10, 0.40)),
    ("qwen-flash", ModelRate(0.10, 0.02, 0.10, 0.40)),
    ("qwen-turbo", ModelRate(0.10, 0.02, 0.10, 0.40)),
    ("qwen3-coder", ModelRate(0.40, 0.08, 0.40, 1.60)),
    ("qwen3.5-plus", ModelRate(0.40, 0.08, 0.40, 1.60)),
    ("qwen-plus", ModelRate(0.40, 0.08, 0.40, 1.60)),
    ("qwen3-max", ModelRate(1.20, 0.24, 1.20, 6.00)),
    ("qwen-max", ModelRate(1.20, 0.24, 1.20, 6.00)),
    ("qwen3-235b", ModelRate(1.20, 0.24, 1.20, 6.00)),
    ("qwen", ModelRate(0.20, 0.04, 0.20, 1.00)),
]

_DEFAULT_RATE = ModelRate(2.00, 0.20, 2.00, 10.00)

_COMPILED_PRICING_RULES: tuple[tuple[str, re.Pattern[str] | None, ModelRate], ...] = tuple(
    (
        prefix,
        re.compile(rf"(?:^|[-_.@:]){re.escape(prefix)}(?:$|[-_.@:0-9])") if len(prefix) >= 3 else None,
        rate,
    )
    for prefix, rate in _PRICING_RULES
)
_CLAUDE_VER_RE = re.compile(r"claude-(opus|sonnet|haiku)-(\d{1,2})(?:[-.](\d{1,2})(?=$|[-_.@:]))?")
_CLAUDE3_VER_RE = re.compile(r"claude-3(?:[-.](\d{1,2}))?-(opus|sonnet|haiku)")


@lru_cache(maxsize=4096)
def lookup_rate(model_raw: str) -> ModelRate:
    m = (model_raw or "").strip().lower()
    # Strip multi-level provider prefixes like "openrouter/openai/gpt-5.4" -> "gpt-5.4"
    if "/" in m:
        m = m.rsplit("/", 1)[-1]
    for prefix, pat, rate in _COMPILED_PRICING_RULES:
        if m.startswith(prefix):
            return rate
        # Boundary-safe match so e.g. "o3" never hijacks "qwen-pro3", while supporting Bedrock/Vertex delimiters
        if pat is not None and pat.search(m):
            return rate
    return _DEFAULT_RATE


def service_tier_multiplier(service_tier: str) -> float:
    """Return official API billing multiplier for a provider service tier (`priority`/`fast` = 2x, `flex` = 0.5x)."""
    st = (service_tier or "").strip().lower()
    if st in ("priority", "fast"):
        return 2.0
    if st == "flex":
        return 0.5
    return 1.0


def compute_cost_and_savings(
    model_raw: str,
    uncached_input: int,
    cache_read: int,
    cache_write: int,
    output_tokens: int,
    native_cost_usd: float | None = None,
    service_tier: str = "",
) -> tuple[float, float]:
    """Return `(cost_usd, net_cache_savings_usd)` respecting official service tier multipliers."""
    rate = lookup_rate(model_raw)
    mult = service_tier_multiplier(service_tier)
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
        ) * mult / 1_000_000.0
    # Net savings = cache-read discount minus explicit cache-write surcharge (scaled by active service tier)
    read_discount = cache_read * (rate.input_per_1m - rate.cache_read_per_1m) * mult
    write_surcharge = cache_write * max(0.0, rate.cache_write_per_1m - rate.input_per_1m) * mult
    saved = max(0.0, (read_discount - write_surcharge) / 1_000_000.0)
    return cost, saved


@lru_cache(maxsize=4096)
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
    if low == "gpt-6.3-astra":
        return _finish("GPT-6.3-Astra", "high")
    if low == "gpt-6.2-astra":
        return _finish("GPT-6.2-Astra", "high")
    if low == "gpt-6.2-sol":
        return _finish("GPT-6.2-Sol", "std")
    if low == "gpt-6-luna":
        return _finish("GPT-6-Luna", "fast")
    if low == "codex-auto-review":
        return _finish("Codex Auto-Review", "guardian")
    if low.startswith("gpt-"):
        pretty = "GPT-" + raw[4:]
        return _finish(pretty, "std")

    # Claude (generic version parser covering 4.x / 5.x / future releases + Bedrock/Vertex IDs)
    m_cl = _CLAUDE_VER_RE.search(low)
    if m_cl:
        fam = m_cl.group(1).title()
        ver = f"{m_cl.group(2)}.{m_cl.group(3)}" if m_cl.group(3) else m_cl.group(2)
        default_sub = "high" if "high" in low else ("max" if fam == "Opus" else "fast" if fam == "Haiku" else "std")
        label = f"Pi · {fam} {ver}" if is_pi else f"Claude {fam} {ver}"
        return label, effort or ("byok" if is_pi else default_sub)
    m_cl3 = _CLAUDE3_VER_RE.search(low)
    if m_cl3:
        fam = m_cl3.group(2).title()
        ver = f"3.{m_cl3.group(1)}" if m_cl3.group(1) else "3"
        default_sub = "max" if fam == "Opus" else "fast" if fam == "Haiku" else "std"
        label = f"Pi · {fam} {ver}" if is_pi else f"Claude {fam} {ver}"
        return label, effort or ("byok" if is_pi else default_sub)

    return _finish(raw, "std")
