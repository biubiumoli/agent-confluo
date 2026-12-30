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
    ("gemini-4-helium", ModelRate(1.50, 0.075, 1.50, 7.50)),
    ("gemini-helium", ModelRate(1.50, 0.075, 1.50, 7.50)),
    # Gemini 4 Argon is deprecated and routed to Carbon tier ($4 / $0.20 / $20)
    ("gemini-4-argon", ModelRate(4.00, 0.20, 4.00, 20.00)),
    # Intro pricing ($0.75/$0.075/$3.75) through 2026-12-31 UTC; switches to $1.50/$0.15/$7.50 on 2027-01-01 UTC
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
    ("gpt-6-astra", ModelRate(10.00, 1.00, 10.00, 50.00)),
    ("gpt-6.2-sol", ModelRate(2.00, 0.10, 2.00, 10.00)),
    ("gpt-6.1-sol", ModelRate(2.00, 0.10, 2.00, 10.00)),
    ("gpt-6.1-terra", ModelRate(1.00, 0.05, 1.00, 5.00)),
    ("gpt-6-terra", ModelRate(1.00, 0.05, 1.00, 5.00)),
    ("gpt-6-luna", ModelRate(0.10, 0.01, 0.10, 0.50)),
    ("gpt-5.6-sol", ModelRate(5.00, 0.50, 5.00, 30.00)),
    ("gpt-5.4-nano", ModelRate(0.20, 0.02, 0.20, 1.25)),
    ("gpt-5.4-mini", ModelRate(0.75, 0.075, 0.75, 4.50)),
    ("gpt-5.4", ModelRate(2.50, 0.25, 2.50, 15.00)),
    ("gpt-5-nano", ModelRate(0.05, 0.005, 0.05, 0.40)),
    ("gpt-5-mini", ModelRate(0.25, 0.025, 0.25, 2.00)),
    ("gpt-5.3", ModelRate(1.75, 0.175, 1.75, 14.00)),
    ("gpt-5", ModelRate(1.50, 0.075, 1.50, 10.00)),
    ("codex-auto-review", ModelRate(0.60, 0.03, 0.60, 3.00)),
    ("codex-mini", ModelRate(0.50, 0.025, 0.50, 2.00)),
    ("o3-pro", ModelRate(20.00, 5.00, 20.00, 80.00)),
    ("o3-mini", ModelRate(1.10, 0.275, 1.10, 4.40)),
    ("o3", ModelRate(2.00, 0.50, 2.00, 8.00)),
    ("o4-mini", ModelRate(1.10, 0.275, 1.10, 4.40)),
    ("gpt-4o-mini", ModelRate(0.15, 0.075, 0.15, 0.60)),
    ("gpt-4o", ModelRate(2.50, 1.25, 2.50, 10.00)),
    # Anthropic / Claude family (explicit 1.25x 5m / 2.0x 1h cache-write; 95% cache-read on 5.5+, 90% on <=5.0/4/3)
    ("claude-opus-5-6", ModelRate(4.00, 0.20, 5.00, 20.00)),
    ("claude-opus-5.6", ModelRate(4.00, 0.20, 5.00, 20.00)),
    ("claude-opus-5-5", ModelRate(4.00, 0.20, 5.00, 20.00)),
    ("claude-opus-5.5", ModelRate(4.00, 0.20, 5.00, 20.00)),
    ("claude-opus-5", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-sonnet-5-6", ModelRate(2.00, 0.10, 2.50, 10.00)),
    ("claude-sonnet-5.6", ModelRate(2.00, 0.10, 2.50, 10.00)),
    ("claude-sonnet-5-5", ModelRate(2.00, 0.10, 2.50, 10.00)),
    ("claude-sonnet-5.5", ModelRate(2.00, 0.10, 2.50, 10.00)),
    ("claude-sonnet-5", ModelRate(2.00, 0.20, 2.50, 10.00)),
    ("claude-haiku-5", ModelRate(0.80, 0.08, 1.00, 4.00)),
    ("claude-opus-4-6", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4.6", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4-5", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4.5", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-opus-4-1", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-opus-4.1", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-opus-4", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-sonnet-4", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-haiku-4-5", ModelRate(1.00, 0.10, 1.25, 5.00)),
    ("claude-haiku-4.5", ModelRate(1.00, 0.10, 1.25, 5.00)),
    ("claude-haiku-4", ModelRate(0.80, 0.08, 1.00, 4.00)),
    ("claude-3-opus", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-3-0-opus", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-3.0-opus", ModelRate(15.00, 1.50, 18.75, 75.00)),
    ("claude-3-7-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3.7-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3-5-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3.5-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3-0-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3.0-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-3-5-haiku", ModelRate(0.80, 0.08, 1.00, 4.00)),
    ("claude-3.5-haiku", ModelRate(0.80, 0.08, 1.00, 4.00)),
    ("claude-3-haiku", ModelRate(0.25, 0.03, 0.30, 1.25)),
    ("claude-3-0-haiku", ModelRate(0.25, 0.03, 0.30, 1.25)),
    ("claude-3.0-haiku", ModelRate(0.25, 0.03, 0.30, 1.25)),
    ("claude-opus", ModelRate(5.00, 0.50, 6.25, 25.00)),
    ("claude-sonnet", ModelRate(3.00, 0.30, 3.75, 15.00)),
    ("claude-haiku", ModelRate(1.00, 0.10, 1.25, 5.00)),
    ("claude", ModelRate(3.00, 0.30, 3.75, 15.00)),
    # DeepSeek family (Official 2026 Peak USD/1M; Pi native component costs handle Peak/Off-Peak automatically)
    ("deepseek-v4.1-pro", ModelRate(1.32, 0.044, 1.32, 3.96)),
    ("deepseek-v4-pro", ModelRate(1.32, 0.044, 1.32, 3.96)),
    ("deepseek-v4.1-flash", ModelRate(0.30, 0.006, 0.30, 1.20)),
    ("deepseek-v4-flash", ModelRate(0.30, 0.006, 0.30, 1.20)),
    ("deepseek-flash", ModelRate(0.30, 0.006, 0.30, 1.20)),
    ("deepseek-reasoner", ModelRate(0.55, 0.14, 0.55, 2.19)),
    ("deepseek-r1", ModelRate(0.55, 0.14, 0.55, 2.19)),
    ("deepseek-chat", ModelRate(0.28, 0.028, 0.28, 0.42)),
    ("deepseek-v3", ModelRate(0.28, 0.028, 0.28, 0.42)),
    ("deepseek", ModelRate(0.28, 0.028, 0.28, 0.42)),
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
    ("grok-4.7", ModelRate(2.00, 0.50, 2.00, 6.00)),
    ("grok-4.6", ModelRate(2.00, 0.50, 2.00, 6.00)),
    ("grok-4.5", ModelRate(2.00, 0.30, 2.00, 6.00)),
    ("grok-4.3", ModelRate(1.25, 0.20, 1.25, 2.50)),
    ("grok-4.20", ModelRate(1.25, 0.20, 1.25, 2.50)),
    ("grok-4-20", ModelRate(1.25, 0.20, 1.25, 2.50)),
    ("grok-4.1-fast", ModelRate(0.20, 0.05, 0.20, 0.50)),
    ("grok-4-1-fast", ModelRate(0.20, 0.05, 0.20, 0.50)),
    ("grok-4-fast", ModelRate(0.20, 0.05, 0.20, 0.50)),
    ("grok-code-fast", ModelRate(1.00, 0.20, 1.00, 2.00)),
    ("grok-4", ModelRate(3.00, 0.75, 3.00, 15.00)),
    ("grok-3", ModelRate(3.00, 0.75, 3.00, 15.00)),
    ("grok", ModelRate(2.00, 0.50, 2.00, 6.00)),
    ("composer-2.5", ModelRate(1.25, 0.125, 1.25, 5.00)),
    ("composer", ModelRate(1.25, 0.125, 1.25, 5.00)),
]

_DEFAULT_RATE = ModelRate(2.00, 0.20, 2.00, 10.00)
_GEMINI_38_FLASH_STD_TS = 1798761600.0  # 2027-01-01T00:00:00Z (intro pricing ends 2026-12-31T23:59:59Z)
_GEMINI_38_FLASH_STD_RATE = ModelRate(1.50, 0.15, 1.50, 7.50)

# Broad family-level fallback prefixes (kept for unpriced/subscription estimates, but
# excluded from overriding non-zero BYOK/Pi native catalog costs in `has_specific_model_rate`).
_GENERIC_FAMILY_PREFIXES: frozenset[str] = frozenset(
    {
        "gemini",
        "claude",
        "claude-opus",
        "claude-sonnet",
        "claude-haiku",
        "deepseek",
        "qwen",
        "grok",
    }
)

# Strip colon-separated provider prefixes (`google:gemini-2.5-pro`, `vertex_ai:google:gemini-2.5-pro`, `openai:o3`)
# ONLY when the RHS begins with a known model family or vendor/region prefix — NEVER strip colon tag suffixes
# such as `:free`, `:thinking`, `:beta`, `:online`, `:nitro`, `:exacto`, `:high`, or Bedrock `:0`.
_REGION_DOT_OPT = r"(?:(?:us|eu|ap|apac|global|ca|jp|au|uk|gov)\.)?"
_KNOWN_VENDORS_PAT = (
    r"(?:anthropic|openai|google|meta|deepseek|qwen|alibaba|amazon|cohere|mistral|"
    r"vertex|vertex_ai|bedrock|openrouter|azure|fireworks|together|groq|litellm|dashscope|cloudflare|xai|x-ai)"
)
_COLON_PFX_SEG_RE = re.compile(r"^[a-z][a-z0-9_.-]*$")
_KNOWN_COLON_RHS_RE = re.compile(
    rf"^(?:gemini|gpt|o3(?:$|[-_.@:])|o4(?:$|[-_.@:])|codex|claude|deepseek|qwen|grok|composer|{_REGION_DOT_OPT}{_KNOWN_VENDORS_PAT}[.:])"
)
_VENDOR_DOT_PFX_RE = re.compile(rf"^{_REGION_DOT_OPT}{_KNOWN_VENDORS_PAT}\.")

# Tuple layout: (prefix, allow_startswith, boundary_regex, rate)
_COMPILED_PRICING_RULES: tuple[tuple[str, bool, re.Pattern[str], ModelRate], ...] = tuple(
    (
        prefix,
        len(prefix) >= 3,
        re.compile(
            rf"(?:^|[-_.@:]){re.escape(prefix)}(?:$|[-_.@:0-9])"
            if len(prefix) >= 3
            else rf"(?:^|[-_.@:]){re.escape(prefix)}(?:$|[-_.@:])"
        ),
        rate,
    )
    for prefix, rate in _PRICING_RULES
)
_CLAUDE_VER_RE = re.compile(r"claude-(opus|sonnet|haiku)-(\d{1,2})(?:[-.](\d{1,2})(?=$|[-_.@:]))?")
_CLAUDE3_VER_RE = re.compile(r"claude-3(?:[-.](\d{1,2}))?-(opus|sonnet|haiku)")


def normalize_model_id(model_raw: str) -> str:
    """Normalize provider-prefixed model IDs while preserving OpenRouter/tag colon suffixes (`:free`, `:thinking`, `:high`, `:0`)."""
    m = (model_raw or "").strip().lower()
    if not m:
        return ""
    if "/" in m:
        m = m.rsplit("/", 1)[-1]
    for _ in range(4):
        if ":" not in m:
            break
        left, right = m.split(":", 1)
        if _COLON_PFX_SEG_RE.fullmatch(left) and _KNOWN_COLON_RHS_RE.search(right):
            m = right
        else:
            break
    for _ in range(4):
        nxt = _VENDOR_DOT_PFX_RE.sub("", m)
        if nxt == m:
            break
        m = nxt
    return m


@lru_cache(maxsize=4096)
def _match_pricing_rule(model_raw: str) -> tuple[str, ModelRate] | None:
    m = normalize_model_id(model_raw)
    if not m:
        return None
    for prefix, allow_sw, pat, rate in _COMPILED_PRICING_RULES:
        if allow_sw and m.startswith(prefix):
            return prefix, rate
        # Boundary-safe match so e.g. "o3" matches "openai:o3"/"o3-2025-04-16" yet never hijacks "qwen-pro3"/"foo3"
        if pat.search(m):
            return prefix, rate
    return None


@lru_cache(maxsize=4096)
def lookup_rate(model_raw: str) -> ModelRate:
    hit = _match_pricing_rule(model_raw)
    return hit[1] if hit is not None else _DEFAULT_RATE


@lru_cache(maxsize=4096)
def has_explicit_rate(model_raw: str) -> bool:
    """Return True when `model_raw` matches any entry in `_PRICING_RULES` (not `_DEFAULT_RATE`)."""
    return _match_pricing_rule(model_raw) is not None


@lru_cache(maxsize=4096)
def has_specific_model_rate(model_raw: str) -> bool:
    """Return True only when `model_raw` matches a specific model rule (excluding broad family fallbacks)."""
    hit = _match_pricing_rule(model_raw)
    return hit is not None and hit[0] not in _GENERIC_FAMILY_PREFIXES


_GROK_FLAGSHIP = re.compile(r"^(grok-4(?:\.[7653]|[.-]20))(?=$|[-@:])")
_GROK_FAST_SKU = re.compile(r"^grok-(?:4[.-]1|4|code)-fast(?:$|[-@:])")


@lru_cache(maxsize=4096)
def grok_fast_model(model_raw: str, fast: bool = False) -> str:
    """Return the flagship base ID for Fast mode, never a standalone Fast SKU."""
    model = normalize_model_id(model_raw)
    match = _GROK_FLAGSHIP.match(model)
    return match[1] if match and (fast or re.search(r"[-@:._]fast(?=$|[-@:._])", model[match.end():])) else ""


def service_tier_multiplier(service_tier: str, model_raw: str = "") -> float:
    """Return official API billing multiplier for a provider service tier.

    - OpenAI / Codex `priority`/`fast` = `2.0x`
    - Google Gemini `priority`/`fast` = `1.8x`
    - `flex` = `0.5x`
    """
    st = (service_tier or "").strip().lower()
    if not st and grok_fast_model(model_raw):
        st = "fast"
    if st in ("priority", "fast"):
        m = normalize_model_id(model_raw)
        if st == "fast" and _GROK_FAST_SKU.match(m):
            return 1.0
        if m.startswith("gemini"):
            return 1.8
        return 2.0
    if st == "flex":
        return 0.5
    return 1.0


def long_context_multipliers(model_raw: str, total_input: int, *, platform: str = "") -> tuple[float, float]:
    """Return `(input_mult, output_mult)` for published long-context pricing tiers.

    - OpenAI flagship/GPT-6 models (`gpt-6*`, `gpt-5.6*`, `gpt-5.4` non-mini/nano):
      requests with `total_input > 272_000` bill 2.0x input/cached-input and 1.5x output.
    - Grok flagships: 2x above 256k on Grok Build, 200k elsewhere.
    - Google `gemini-2.5-pro`: requests with `total_input > 200_000` bill 2.0x input/cached-input and 1.5x output.
    - Gemini 4 and Claude 4/5 have flat context pricing (no >200K surcharge).
    """
    if total_input <= 200_000:
        return 1.0, 1.0
    m = normalize_model_id(model_raw)
    if _GROK_FLAGSHIP.match(m):
        if platform == "Grok Build" and total_input <= 256_000:
            return 1.0, 1.0
        return 2.0, 2.0
    if m.startswith("gemini-2.5-pro"):
        return 2.0, 1.5
    if total_input > 272_000:
        if (
            m.startswith("gpt-6")
            or m.startswith("gpt-5.6")
            or (m.startswith("gpt-5.4") and "mini" not in m and "nano" not in m)
        ):
            return 2.0, 1.5
    return 1.0, 1.0


def _finite_nonneg(val: float | None) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    if math.isfinite(fv) and fv >= 0.0:
        return fv
    return None


def compute_cost_and_savings(
    model_raw: str,
    uncached_input: int,
    cache_read: int,
    cache_write: int,
    output_tokens: int,
    native_cost_usd: float | None = None,
    service_tier: str = "",
    *,
    platform: str = "",
    cache_write_1h: int = 0,
    call_ts: float | None = None,
    native_input_cost_usd: float | None = None,
    native_cache_read_cost_usd: float | None = None,
    native_cache_write_cost_usd: float | None = None,
) -> tuple[float, float]:
    """Return `(cost_usd, net_cache_savings_usd)` respecting service tiers, long-context tiers, 1h cache writes, and Pi native cost parts."""
    rate = lookup_rate(model_raw)
    m_clean = normalize_model_id(model_raw)
    if (
        call_ts is not None
        and not isinstance(call_ts, bool)
        and math.isfinite(float(call_ts))
        and float(call_ts) >= _GEMINI_38_FLASH_STD_TS
        and m_clean.startswith("gemini-3.8-flash")
    ):
        rate = _GEMINI_38_FLASH_STD_RATE

    tier_mult = service_tier_multiplier(service_tier, model_raw)
    total_in = max(0, uncached_input) + max(0, cache_read) + max(0, cache_write)
    lc_in_mult, lc_out_mult = long_context_multipliers(model_raw, total_in, platform=platform)
    in_mult = tier_mult * lc_in_mult
    out_mult = tier_mult * lc_out_mult

    cw_1h = max(0, min(cache_write, int(cache_write_1h or 0)))
    cw_5m = max(0, cache_write - cw_1h)
    cw_1h_rate = max(rate.cache_write_per_1m, rate.input_per_1m * 2.0)

    nc = _finite_nonneg(native_cost_usd)
    if nc is not None:
        cost = nc
        if cost == 0.0:
            return 0.0, 0.0
        ni_c = _finite_nonneg(native_input_cost_usd)
        ncr_c = _finite_nonneg(native_cache_read_cost_usd)
        ncw_c = _finite_nonneg(native_cache_write_cost_usd)
        eff_in_per_tok: float | None = None
        if uncached_input > 0 and ni_c is not None and ni_c > 0.0:
            cand_rate = ni_c / uncached_input
            if 0.0 < cand_rate <= 0.0005:  # <= $500 / 1M tokens sanity guard
                eff_in_per_tok = cand_rate
        elif cache_read > 0 and ncr_c is not None and ncr_c > 0.0 and rate.cache_read_per_1m > 0.0:
            # 100% cache-hit turn (uncached_input == 0): infer effective input rate via canonical cache-read ratio
            ratio = rate.input_per_1m / rate.cache_read_per_1m
            cand_rate = (ncr_c / cache_read) * ratio
            if 0.0 < cand_rate <= 0.0005:
                eff_in_per_tok = cand_rate
        if eff_in_per_tok is not None:
            if cache_read > 0:
                if ncr_c is not None:
                    rd_usd = max(0.0, cache_read * eff_in_per_tok - ncr_c)
                else:
                    rd_usd = cache_read * max(0.0, eff_in_per_tok - (rate.cache_read_per_1m * in_mult / 1_000_000.0))
            else:
                rd_usd = 0.0
            if cache_write > 0:
                if ncw_c is not None:
                    ws_usd = max(0.0, ncw_c - cache_write * eff_in_per_tok)
                else:
                    ws_usd = 0.0
            else:
                ws_usd = 0.0
            return cost, max(0.0, rd_usd - ws_usd)
    else:
        cost = (
            (
                uncached_input * rate.input_per_1m
                + cache_read * rate.cache_read_per_1m
                + cw_5m * rate.cache_write_per_1m
                + cw_1h * cw_1h_rate
            )
            * in_mult
            + output_tokens * rate.output_per_1m * out_mult
        ) / 1_000_000.0
    # Net savings = cache-read discount minus explicit cache-write surcharge (scaled by active tier & long-context)
    read_discount = cache_read * (rate.input_per_1m - rate.cache_read_per_1m) * in_mult
    write_surcharge = (
        cw_5m * max(0.0, rate.cache_write_per_1m - rate.input_per_1m)
        + cw_1h * max(0.0, cw_1h_rate - rate.input_per_1m)
    ) * in_mult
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

    normalized = normalize_model_id(raw)
    if platform == "DSH" and normalized.startswith("deepseek-"):
        suffix = normalized.removeprefix("deepseek-")
        if suffix == "flash":
            suffix = "v4.1-flash"
        return _finish("DeepSeek " + suffix.replace("-", " ").title(), "byok")
    if normalized.startswith(("grok", "composer")):
        fast_base = grok_fast_model(normalized)
        label = (fast_base or normalized).replace("grok-4-20", "grok-4.20").replace("grok-4-1-fast", "grok-4.1-fast")
        display, sub = _finish(label.replace("-", " ").title(), "std")
        return display, "fast" if fast_base else sub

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
    if low.startswith(("gemini-helium", "gemini-4-helium")):
        return _finish("Gemini Helium", "high" if "high" in low else "std")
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
    if low == "gpt-6.1-sol":
        return _finish("GPT-6.1-Sol", "std")
    if low == "gpt-6.1-terra":
        return _finish("GPT-6.1-Terra", "std")
    if low == "gpt-6-terra":
        return _finish("GPT-6-Terra", "std")
    if low == "gpt-5.6-sol":
        return _finish("GPT-5.6-Sol", "std")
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
