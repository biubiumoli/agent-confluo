"""Core normalized telemetry data structures for Agent Confluo."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


HARNESS_REGISTRY: list[dict[str, str]] = [
    {
        "id": "Antigravity",
        "short": "AGY",
        "path": "~/.gemini/antigravity/brain/",
        "colKey": "a",
        "txKey": "aTx",
        "defaultStatus": "长输出 · 高流速",
    },
    {
        "id": "Claude Code",
        "short": "Claude",
        "path": "~/.claude/projects/",
        "colKey": "r",
        "txKey": "rTx",
        "defaultStatus": "高缓存 · 缺原生 TTFT",
    },
    {
        "id": "Codex",
        "short": "Codex",
        "path": "~/.codex/sessions/",
        "colKey": "c",
        "txKey": "cTx",
        "defaultStatus": "短步高频 · 缓存优",
    },
    {
        "id": "Pi",
        "short": "Pi",
        "path": "~/.pi/agent/sessions/",
        "colKey": "g",
        "txKey": "gTx",
        "defaultStatus": "原生自带成本 · BYOK",
    },
    {
        "id": "Grok Build",
        "short": "Grok",
        "path": "~/.t3/userdata/ · ~/.cursor/projects/ · Cursor/state.vscdb · ~/.grok/sessions/",
        "colKey": "w",
        "txKey": "wTx",
        "defaultStatus": "Grok 4.7 · Cursor 引擎",
    },
    {
        "id": "DSH", "short": "DSH", "path": "~/.dsh/sessions/",
        "colKey": "t", "txKey": "tTx", "defaultStatus": "原生全链路 · DeepSeek Harness",
    },
]

HARNESS_BY_ID: dict[str, dict[str, str]] = {h["id"]: h for h in HARNESS_REGISTRY}


@dataclass(slots=True)
class CallEvent:
    """One deduplicated model API call normalized across all harnesses.

    Token accounting invariant (Official Total Token formula):
      - total_input = uncached_input + cache_read_tokens + cache_write_tokens
      - total_tokens = total_input + output_tokens
      - output_tokens already includes reasoning_tokens where applicable.
    """

    platform: str
    session_id: str
    call_id: str
    ts: float  # Unix epoch seconds (UTC)
    model_raw: str
    model_display: str
    model_sub: str
    client: str  # "native" or "t3"
    uncached_input: int
    cache_read_tokens: int
    cache_write_tokens: int
    output_tokens: int
    reasoning_tokens: int
    duration_sec: float | None = None
    ttft_sec: float | None = None
    tool_sec: float = 0.0
    gap_sec: float = 0.0
    cmd: str = "step"
    is_error: bool = False
    is_retry: bool = False
    is_compaction: bool = False
    native_cost_usd: float | None = None
    has_native_timing: bool = False
    turn_index: int = 1
    retry_count: int = 0
    decode_sec: float | None = None
    thinking_sec: float | None = None
    error_kind: str = ""
    error_summary: str = ""
    service_tier: str = ""
    cache_write_1h_tokens: int = 0
    native_input_cost_usd: float | None = None
    native_cache_read_cost_usd: float | None = None
    native_cache_write_cost_usd: float | None = None
    dedup_key: str = ""
    dedup_rank: int = 0
    billed_cost_usd: float | None = None

    @property
    def total_input(self) -> int:
        return self.uncached_input + self.cache_read_tokens + self.cache_write_tokens

    @property
    def total_tokens(self) -> int:
        return self.total_input + self.output_tokens


@dataclass(slots=True)
class SessionMeta:
    """Lightweight session metadata read strictly read-only from local logs."""

    platform: str
    session_id: str
    title: str
    client: str = "native"
    source_path: str = ""
    cwd: str = ""
    originator: str = ""
    updated_ts: float = 0.0
    extra_tag: str = ""
    parent_session_id: str = ""
    role_label: str = ""
    format_version: int = 0
    delegation_depth: int = 0


@dataclass(slots=True)
class QuotaWindow:
    rem: int | None
    est: int | None
    reset: str
    reset_ts: float | None = None


@dataclass(slots=True)
class QuotaColumn:
    id: str
    platform: str
    label: str
    plan: str
    source: str
    w7d: QuotaWindow | None = None
    w5h: QuotaWindow | None = None
    can_sync: bool = False
    live_local: bool = False
    synced_ts: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "platform": self.platform,
            "label": self.label,
            "plan": self.plan,
            "source": self.source,
            "w7d": (
                {
                    "rem": self.w7d.rem,
                    "est": self.w7d.est,
                    "reset": self.w7d.reset,
                    "syncedReset": self.w7d.reset,
                }
                if self.w7d
                else None
            ),
            "w5h": (
                {
                    "rem": self.w5h.rem,
                    "est": self.w5h.est,
                    "reset": self.w5h.reset,
                    "syncedReset": self.w5h.reset,
                }
                if self.w5h
                else None
            ),
            "canSync": self.can_sync,
            "liveLocal": self.live_local,
            "syncedTs": self.synced_ts,
        }


@dataclass(slots=True)
class ParsedFileResult:
    """Output of parsing a single local log file for incremental SQLite indexing."""

    platform: str
    file_path: str
    mtime_ns: int
    size_bytes: int
    session: SessionMeta | None = None
    extra_sessions: list[SessionMeta] = field(default_factory=list)
    calls: list[CallEvent] = field(default_factory=list)
    rate_limit_json: str | None = None
    rate_limit_ts: float = 0.0
    error_count: int = 0
    checkpoint_count: int = 0
    io_error: bool = False
