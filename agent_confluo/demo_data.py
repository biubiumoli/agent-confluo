"""100% synthetic Demo dataset for `--demo` mode and open-source screenshots.

ZERO personal user logs, paths, titles, UUIDs, or credentials are ever read or included.
"""

from __future__ import annotations

import math
import time
from typing import Any


_DEMO_HARNESSES: list[dict[str, Any]] = [
    {
        "id": "Antigravity",
        "short": "AGY",
        "path": "~/.gemini/antigravity/brain/",
        "colKey": "a",
        "txKey": "aTx",
        "status": "长输出 · 高流速",
        "native": {"out": 2.86, "cost": 69.7, "calls": 1919, "sess": 20},
        "t3": {"out": 1.75, "cost": 42.7, "calls": 1176, "sess": 12},
        "saved": 183.9,
        "inTot": 642.0,
        "uncached": 38.5,
        "thinkPct": "18.5%",
        "cache": 94.0,
        "cacheBreak": {
            "read": 94.0,
            "write": None,
            "warm": 97.2,
            "note": "续轮缓存命中 97.2% · 未命中输入 38.5M",
        },
        "ttft": 2.32,
        "vis": 38.4,
        "raw": 62.6,
        "stepOut": "1,489 tok",
        "waste": 5.1,
    },
    {
        "id": "Claude Code",
        "short": "Claude",
        "path": "~/.claude/projects/",
        "colKey": "r",
        "txKey": "rTx",
        "status": "高缓存 · 缺原生 TTFT",
        "native": {"out": 1.42, "cost": 54.0, "calls": 1640, "sess": 28},
        "t3": {"out": 0.78, "cost": 29.6, "calls": 890, "sess": 16},
        "saved": 142.0,
        "inTot": 510.0,
        "uncached": 24.2,
        "thinkPct": "22.1%",
        "cache": 95.2,
        "cacheBreak": {
            "read": 95.2,
            "write": 3.4,
            "warm": 98.1,
            "note": "缓存读占比优秀 · 5m 写缓存连续复用均已回本",
        },
        "ttft": None,
        "vis": 31.0,
        "raw": None,
        "stepOut": "870 tok",
        "waste": 4.3,
    },
    {
        "id": "Codex",
        "short": "Codex",
        "path": "~/.codex/sessions/",
        "colKey": "c",
        "txKey": "cTx",
        "status": "短步高频 · 缓存优",
        "native": {"out": 3.86, "cost": 115.8, "calls": 12028, "sess": 174},
        "t3": {"out": 0.68, "cost": 20.4, "calls": 2122, "sess": 31},
        "saved": 428.5,
        "inTot": 1930.0,
        "uncached": 27.6,
        "thinkPct": "27.3%",
        "cache": 98.6,
        "cacheBreak": {
            "read": 98.6,
            "write": None,
            "warm": 99.3,
            "note": "高频连续对话前缀复用极佳 · 仅少量首轮冷启动",
        },
        "ttft": 3.48,
        "vis": 21.6,
        "raw": 46.5,
        "stepOut": "178 tok",
        "waste": 6.4,
    },
    {
        "id": "Pi",
        "short": "Pi",
        "path": "~/.pi/agent/sessions/",
        "colKey": "g",
        "txKey": "gTx",
        "status": "原生自带成本 · BYOK",
        "native": {"out": 0.92, "cost": 19.4, "calls": 620, "sess": 14},
        "t3": {"out": 0.24, "cost": 5.1, "calls": 165, "sess": 4},
        "saved": 38.6,
        "inTot": 188.0,
        "uncached": 16.2,
        "thinkPct": "N/A",
        "cache": 91.4,
        "cacheBreak": {
            "read": 91.4,
            "write": 6.1,
            "warm": 95.6,
            "note": "缓存写占比略高 · 建议单任务连贯交互 ≥2 轮再切换",
        },
        "ttft": None,
        "vis": 28.4,
        "raw": None,
        "stepOut": "1,475 tok",
        "waste": 3.9,
    },
    {
        "id": "Grok Build", "short": "Grok", "path": "~/.t3/userdata/ · ~/.cursor/projects/ · Cursor/state.vscdb · ~/.grok/sessions/",
        "colKey": "w", "txKey": "wTx", "status": "Grok 4.7 · Cursor 引擎",
        "native": {"out": 0.04, "cost": 2.5, "calls": 12, "sess": 2},
        "t3": {"out": 0.24, "cost": 29.5, "calls": 54, "sess": 8},
        "saved": 44.0, "inTot": 24.0, "uncached": 2.4, "thinkPct": "42%", "cache": 90.0,
        "cacheBreak": {"read": 90.0, "write": 0.0, "warm": 94.0, "note": "Grok 4.7 · Cursor 引擎"},
        "ttft": 1.05, "vis": 36.0, "raw": 165.0, "stepOut": "4,242 tok", "waste": 2.4,
    },
    {
        "id": "DSH", "short": "DSH", "path": "~/.dsh/sessions/", "colKey": "t", "txKey": "tTx",
        "status": "原生全链路 · DeepSeek Harness",
        "native": {"out": 0.4, "cost": 3.1, "calls": 160, "sess": 12},
        "t3": {"out": 0, "cost": 0, "calls": 0, "sess": 0},
        "saved": 18, "inTot": 20, "uncached": 1.2, "thinkPct": "35%", "cache": 94,
        "cacheBreak": {"read": 94, "write": 0, "warm": 97, "note": "DeepSeek Harness"},
        "ttft": 0.72, "vis": 54, "raw": 94, "stepOut": "2,500 tok", "waste": 1.2,
    },
]

_DEMO_MODELS: list[dict[str, Any]] = [
    {"id": "Gemini 2.5 Pro", "sub": "thinking", "pf": "Antigravity", "calls": 1895, "cache": 95.2, "ttft": 2.40, "vis": 39.4, "raw": 64.2, "waste": 4.9, "cost": 86.2, "saved": 141.0, "out": 3.32, "totTok": 462.5, "sp": [35.8, 38.4, 41.6, 37.2, 43.1, 40.5, 39.4]},
    {"id": "Gemini 2.5 Flash", "sub": "fast", "pf": "Antigravity", "calls": 1200, "cache": 92.1, "ttft": 2.15, "vis": 35.8, "raw": 58.6, "waste": 5.4, "cost": 26.2, "saved": 42.9, "out": 1.29, "totTok": 184.1, "sp": [31.4, 36.8, 33.9, 38.5, 34.2, 37.9, 35.8]},
    {"id": "Claude Opus 4.6", "sub": "max", "pf": "Claude Code", "calls": 1680, "cache": 95.6, "ttft": None, "vis": 30.2, "raw": None, "waste": 4.5, "cost": 62.4, "saved": 106.0, "out": 1.48, "totTok": 348.2, "sp": [27.4, 31.2, 29.1, 32.8, 28.9, 31.6, 30.2]},
    {"id": "Claude Sonnet 4.6", "sub": "std", "pf": "Claude Code", "calls": 850, "cache": 94.4, "ttft": None, "vis": 32.7, "raw": None, "waste": 3.9, "cost": 21.2, "saved": 36.0, "out": 0.72, "totTok": 164.0, "sp": [29.8, 34.2, 31.5, 35.1, 30.9, 33.8, 32.7]},
    {"id": "GPT-5.4", "sub": "high", "pf": "Codex", "calls": 12750, "cache": 98.7, "ttft": 3.65, "vis": 20.9, "raw": 46.5, "waste": 6.9, "cost": 130.6, "saved": 409.5, "out": 4.18, "totTok": 1742.0, "sp": [21.9, 18.4, 24.8, 19.2, 22.9, 17.8, 20.9]},
    {"id": "GPT-5.3-Codex", "sub": "review", "pf": "Codex", "calls": 1400, "cache": 97.6, "ttft": 1.50, "vis": 29.7, "raw": 47.0, "waste": 1.8, "cost": 5.6, "saved": 19.0, "out": 0.36, "totTok": 192.5, "sp": [26.8, 31.4, 28.2, 32.5, 27.9, 30.6, 29.7]},
    {"id": "Grok 4.7", "sub": "std", "pf": "Grok Build", "calls": 66, "cache": 90.0, "ttft": 1.05, "vis": 36.0, "raw": 165.0, "waste": 2.4, "cost": 32.0, "saved": 44.0, "out": 0.28, "totTok": 24.28, "sp": [34, 37, 35, 32, 39, 38, 36]},
    {"id": "DeepSeek V4 Pro", "sub": "byok", "pf": "DSH", "calls": 96, "cache": 94, "ttft": 0.88, "vis": 46, "raw": 78, "waste": 1.5, "cost": 2.7, "saved": 16, "out": 0.24, "totTok": 12.24, "sp": [75, 76, 79, 81, 77, 76, 78]},
    {"id": "DeepSeek V4.1 Flash", "sub": "byok", "pf": "DSH", "calls": 64, "cache": 94, "ttft": 0.48, "vis": 66, "raw": 118, "waste": 0.8, "cost": 0.4, "saved": 2, "out": 0.16, "totTok": 8.16, "sp": [112, 116, 118, 120, 119, 117, 118]},
    {"id": "Pi · Sonnet 4.6", "sub": "byok", "pf": "Pi", "calls": 785, "cache": 91.4, "ttft": None, "vis": 28.4, "raw": None, "waste": 3.9, "cost": 24.5, "saved": 38.6, "out": 1.16, "totTok": 189.2, "sp": [25.2, 29.6, 26.8, 31.1, 26.4, 29.8, 28.4]},
]

_DEMO_QUOTAS: list[dict[str, Any]] = [
    {
        "id": "agy-claude",
        "platform": "Antigravity",
        "colKey": "a",
        "txKey": "aTx",
        "label": "AGY · Claude/GPT 池",
        "plan": "AI Ultra",
        "source": "演示数据 · 实时模式需安装官方 agy CLI（agy usage --json，零后台轮询）",
        "w7d": {"rem": 96, "est": 94, "reset": "满额未消耗", "syncedReset": "满额未消耗"},
        "w5h": {"rem": 100, "est": 98, "reset": "满额", "syncedReset": "满额"},
        "canSync": True,
        "liveLocal": False,
        "isEst": False,
    },
    {
        "id": "agy-gemini",
        "platform": "Antigravity",
        "colKey": "a",
        "txKey": "aTx",
        "label": "AGY · Gemini 池",
        "plan": "AI Ultra",
        "source": "演示数据 · 实时模式需安装官方 agy CLI（agy usage --json，零后台轮询）",
        "w7d": {"rem": 35, "est": 38, "reset": "3d 14h", "syncedReset": "3d 14h"},
        "w5h": {"rem": 90, "est": 92, "reset": "4h 16m", "syncedReset": "4h 16m"},
        "canSync": True,
        "liveLocal": False,
        "isEst": False,
    },
    {
        "id": "claude-main",
        "platform": "Claude Code",
        "colKey": "r",
        "txKey": "rTx",
        "label": "Claude Code",
        "plan": "Max 5x",
        "source": "演示数据 · Claude Code 官方 statusLine 本地快照",
        "w7d": {"rem": 74, "est": 76, "reset": "4d 02h", "syncedReset": "4d 02h"},
        "w5h": {"rem": 66, "est": 69, "reset": "2h 50m", "syncedReset": "2h 50m"},
        "canSync": False,
        "liveLocal": True,
        "isEst": False,
    },
    {
        "id": "codex-main",
        "platform": "Codex",
        "colKey": "c",
        "txKey": "cTx",
        "label": "Codex",
        "plan": "ProLite",
        "source": "演示数据 · 本地 ~/.codex/sessions JSONL 原生 rate_limits",
        "w7d": {"rem": 95, "est": 95, "reset": "6d 11h", "syncedReset": "6d 11h"},
        "w5h": None,
        "canSync": False,
        "liveLocal": True,
        "isEst": False,
    },
    {
        "id": "cursor-main",
        "platform": "Grok Build",
        "colKey": "w",
        "txKey": "wTx",
        "label": "Grok Build",
        "plan": "Cursor Pro",
        "source": "演示数据 · Cursor 账期额度",
        "w7d": {"rem": 82, "est": 82, "reset": "12d 04h", "syncedReset": "12d 04h"},
        "w5h": {"rem": 94, "est": 94, "reset": "12d 04h", "syncedReset": "12d 04h"},
        "canSync": True,
        "liveLocal": False,
        "isEst": False,
    },
]

_DEMO_SESSIONS: list[dict[str, Any]] = [
    {
        "id": "demo-517a054f",
        "ageHours": 0.3,
        "when": "18m前",
        "pf": "Antigravity",
        "client": "t3",
        "model": "Gemini 2.5 Pro",
        "title": "跨模块架构重构与多阶段验证流水线",
        "calls": 5,
        "cache": 91.8,
        "cacheBreak": {"read": 91.8, "write": None, "warm": 97.4, "note": "主会话 5 轮 · 续轮缓存命中 97.4%"},
        "tag": "含2条/btw",
        "turns": [
            {"n": 1, "ageH": 3.2, "cmd": "read_file", "gap": 0, "inK": 42.0, "cache": 82.0, "out": 488, "reas": 162, "ttft": 2.4, "raw": 62.5, "vis": 27.8, "p": 2.4, "r": 3.2, "d": 6.1, "t": 0.45, "cpt": 0.18, "miss": False, "retry": False},
            {"n": 2, "ageH": 3.1, "cmd": "run_command", "gap": 19, "inK": 64.3, "cache": 96.2, "out": 712, "reas": 210, "ttft": 2.1, "raw": 64.1, "vis": 31.8, "p": 2.1, "r": 4.5, "d": 9.2, "t": 2.80, "cpt": 0.22, "miss": False, "retry": False},
            {"n": 3, "ageH": 3.0, "cmd": "edit_file", "gap": 35, "inK": 78.1, "cache": 97.4, "out": 1120, "reas": 115, "ttft": 1.9, "raw": 65.2, "vis": 54.6, "p": 1.9, "r": 2.0, "d": 14.5, "t": 0.35, "cpt": 0.29, "miss": False, "retry": False},
            {"n": 4, "ageH": 0.4, "cmd": "pytest", "gap": 348, "inK": 92.6, "cache": 69.2, "out": 640, "reas": 268, "ttft": 6.8, "raw": 61.9, "vis": 18.9, "p": 6.8, "r": 5.1, "d": 7.8, "t": 6.40, "cpt": 0.44, "miss": True, "retry": True},
            {"n": 5, "ageH": 0.3, "cmd": "final", "gap": 24, "inK": 98.4, "cache": 98.5, "out": 815, "reas": 72, "ttft": 2.0, "raw": 64.8, "vis": 53.1, "p": 2.0, "r": 1.4, "d": 10.6, "t": 0.00, "cpt": 0.24, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-01a22e10",
        "ageHours": 0.7,
        "when": "42m前",
        "pf": "Codex",
        "client": "native",
        "model": "GPT-5.4",
        "title": "分布式任务调度器与增量缓存压测工具",
        "calls": 8,
        "cache": 96.4,
        "cacheBreak": {"read": 96.4, "write": None, "warm": 99.1, "note": "主会话 8 轮 · 续轮缓存命中 99.1%"},
        "tag": "跨日续聊",
        "turns": [
            {"n": 1, "ageH": 74.0, "cmd": "exec", "gap": 0, "inK": 28.2, "cache": 98.9, "out": 132, "reas": 0, "ttft": 3.1, "raw": 46.1, "vis": 26.9, "p": 3.1, "r": 0.0, "d": 1.8, "t": 0.07, "cpt": 0.05, "miss": False, "retry": False},
            {"n": 2, "ageH": 74.0, "cmd": "exec", "gap": 8, "inK": 29.0, "cache": 97.7, "out": 53, "reas": 0, "ttft": 3.4, "raw": 45.4, "vis": 10.8, "p": 3.4, "r": 0.0, "d": 1.5, "t": 0.04, "cpt": 0.04, "miss": False, "retry": False},
            {"n": 3, "ageH": 74.0, "cmd": "exec", "gap": 14, "inK": 34.8, "cache": 94.1, "out": 140, "reas": 0, "ttft": 2.9, "raw": 46.8, "vis": 28.0, "p": 2.9, "r": 0.0, "d": 2.1, "t": 0.84, "cpt": 0.08, "miss": False, "retry": False},
            {"n": 4, "ageH": 73.0, "cmd": "exec", "gap": 22, "inK": 39.7, "cache": 96.6, "out": 252, "reas": 84, "ttft": 3.3, "raw": 47.5, "vis": 19.5, "p": 3.3, "r": 1.9, "d": 3.4, "t": 0.07, "cpt": 0.11, "miss": False, "retry": True},
            {"n": 5, "ageH": 72.0, "cmd": "exec", "gap": 412, "inK": 76.4, "cache": 52.3, "out": 584, "reas": 172, "ttft": 14.2, "raw": 46.9, "vis": 15.5, "p": 14.2, "r": 3.8, "d": 8.6, "t": 1.15, "cpt": 0.52, "miss": True, "retry": False},
            {"n": 6, "ageH": 0.8, "cmd": "exec", "gap": 38, "inK": 102.4, "cache": 98.5, "out": 290, "reas": 74, "ttft": 3.1, "raw": 45.9, "vis": 22.8, "p": 3.1, "r": 1.6, "d": 4.7, "t": 0.31, "cpt": 0.16, "miss": False, "retry": False},
            {"n": 7, "ageH": 0.75, "cmd": "exec", "gap": 14, "inK": 108.1, "cache": 99.5, "out": 385, "reas": 88, "ttft": 2.7, "raw": 47.1, "vis": 27.4, "p": 2.7, "r": 1.9, "d": 6.3, "t": 0.22, "cpt": 0.18, "miss": False, "retry": False},
            {"n": 8, "ageH": 0.7, "cmd": "final", "gap": 11, "inK": 112.6, "cache": 99.7, "out": 628, "reas": 64, "ttft": 2.6, "raw": 47.3, "vis": 35.5, "p": 2.6, "r": 1.5, "d": 11.8, "t": 0.00, "cpt": 0.21, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-cl9021a4",
        "ageHours": 3.5,
        "when": "3h前",
        "pf": "Claude Code",
        "client": "t3",
        "model": "Claude Opus 4.6",
        "title": "React 虚拟列表性能排查与内存泄漏定位",
        "calls": 4,
        "cache": 95.6,
        "cacheBreak": {"read": 95.6, "write": 3.2, "warm": 97.5, "note": "主会话 4 轮 · 缓存写占 3.2%，续轮缓存命中 97.5%"},
        "tag": "高缓存",
        "turns": [
            {"n": 1, "ageH": 3.6, "cmd": "Read", "gap": 0, "inK": 48.0, "cache": 86.2, "out": 520, "reas": 140, "ttft": "-", "raw": "-", "vis": 28.4, "p": 2.2, "r": 2.8, "d": 8.6, "t": 0.50, "cpt": 0.21, "miss": False, "retry": False},
            {"n": 2, "ageH": 3.55, "cmd": "Bash", "gap": 18, "inK": 72.4, "cache": 96.8, "out": 680, "reas": 190, "ttft": "-", "raw": "-", "vis": 31.5, "p": 1.9, "r": 3.4, "d": 10.2, "t": 2.10, "cpt": 0.24, "miss": False, "retry": False},
            {"n": 3, "ageH": 3.52, "cmd": "Edit", "gap": 26, "inK": 86.1, "cache": 97.5, "out": 940, "reas": 110, "ttft": "-", "raw": "-", "vis": 34.2, "p": 1.8, "r": 2.1, "d": 12.4, "t": 0.30, "cpt": 0.26, "miss": False, "retry": False},
            {"n": 4, "ageH": 3.5, "cmd": "final", "gap": 15, "inK": 92.0, "cache": 98.2, "out": 760, "reas": 85, "ttft": "-", "raw": "-", "vis": 32.8, "p": 1.7, "r": 1.6, "d": 11.0, "t": 0.00, "cpt": 0.22, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-grok01", "ageHours": 3.0, "when": "3h前", "pf": "Grok Build",
        "client": "t3", "model": "Grok 4.7", "title": "CLI integration tests",
        "calls": 1, "cache": 90.0, "tag": "零重试",
        "cacheBreak": {"read": 90.0, "write": 0.0, "warm": 90.0, "note": "Grok 4.7 · Cursor 引擎"},
        "turns": [
            {"n": 1, "ageH": 3.0, "cmd": "final", "gap": 0, "inK": 100, "cache": 90, "out": 3600,
             "reas": 1440, "ttft": 1.05, "raw": 165, "vis": 94.5, "p": 1.05, "r": 8, "d": 13.82,
             "t": 12, "cpt": 0.0866, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-dsh01", "ageHours": 3.0, "when": "3h前", "pf": "DSH",
        "client": "native", "model": "DeepSeek V4 Pro", "title": "Streaming parser tests",
        "calls": 1, "cache": 90.0, "tag": "零重试",
        "cacheBreak": {"read": 90.0, "write": 0.0, "warm": 90.0, "note": "DeepSeek Harness"},
        "turns": [
            {"n": 1, "ageH": 3.0, "cmd": "final", "gap": 0, "inK": 100, "cache": 90, "out": 3600,
             "reas": 1440, "ttft": 0.88, "raw": 78, "vis": 46, "p": 0.88, "r": 8, "d": 38.15,
             "t": 12, "cpt": 0.0866, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-pi4820b1",
        "ageHours": 9.2,
        "when": "9h前",
        "pf": "Pi",
        "client": "native",
        "model": "Pi · Sonnet 4.6",
        "title": "本地 JSONL 增量扫描器压测脚本",
        "calls": 4,
        "cache": 91.4,
        "cacheBreak": {"read": 91.4, "write": 5.8, "warm": 94.3, "note": "短会话共 4 轮 · 首轮建缓存占比偏高属正常现象"},
        "tag": "零重试",
        "turns": [
            {"n": 1, "ageH": 9.3, "cmd": "read", "gap": 0, "inK": 24.0, "cache": 82.5, "out": 310, "reas": 0, "ttft": "-", "raw": "-", "vis": 27.2, "p": 1.8, "r": 0.0, "d": 6.2, "t": 0.40, "cpt": 0.06, "miss": False, "retry": False},
            {"n": 2, "ageH": 9.25, "cmd": "bash", "gap": 14, "inK": 38.2, "cache": 92.8, "out": 460, "reas": 0, "ttft": "-", "raw": "-", "vis": 28.9, "p": 1.6, "r": 0.0, "d": 8.4, "t": 1.50, "cpt": 0.08, "miss": False, "retry": False},
            {"n": 3, "ageH": 9.22, "cmd": "edit", "gap": 21, "inK": 45.6, "cache": 94.6, "out": 520, "reas": 0, "ttft": "-", "raw": "-", "vis": 29.5, "p": 1.5, "r": 0.0, "d": 9.1, "t": 0.30, "cpt": 0.09, "miss": False, "retry": False},
            {"n": 4, "ageH": 9.2, "cmd": "final", "gap": 12, "inK": 49.0, "cache": 95.4, "out": 410, "reas": 0, "ttft": "-", "raw": "-", "vis": 28.1, "p": 1.5, "r": 0.0, "d": 7.6, "t": 0.00, "cpt": 0.07, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-agy8821c",
        "ageHours": 54.0,
        "when": "2天前",
        "pf": "Antigravity",
        "client": "native",
        "model": "Gemini 2.5 Flash",
        "title": "看板 22 套主题 WCAG 对比度自动化校验",
        "calls": 4,
        "cache": 93.5,
        "cacheBreak": {"read": 93.5, "write": None, "warm": 96.8, "note": "主会话 4 轮 · 续轮缓存命中 96.8%"},
        "tag": "低延迟",
        "turns": [
            {"n": 1, "ageH": 54.1, "cmd": "read_file", "gap": 0, "inK": 35.0, "cache": 84.0, "out": 420, "reas": 96, "ttft": 2.2, "raw": 58.4, "vis": 30.2, "p": 2.2, "r": 2.0, "d": 5.4, "t": 0.35, "cpt": 0.12, "miss": False, "retry": False},
            {"n": 2, "ageH": 54.08, "cmd": "edit_file", "gap": 22, "inK": 54.2, "cache": 95.6, "out": 680, "reas": 112, "ttft": 2.0, "raw": 59.8, "vis": 34.8, "p": 2.0, "r": 2.2, "d": 8.6, "t": 0.25, "cpt": 0.16, "miss": False, "retry": False},
            {"n": 3, "ageH": 54.04, "cmd": "run_command", "gap": 16, "inK": 68.4, "cache": 97.1, "out": 540, "reas": 88, "ttft": 2.1, "raw": 59.1, "vis": 33.1, "p": 2.1, "r": 1.7, "d": 6.8, "t": 1.40, "cpt": 0.14, "miss": False, "retry": False},
            {"n": 4, "ageH": 54.0, "cmd": "final", "gap": 19, "inK": 74.0, "cache": 97.9, "out": 610, "reas": 64, "ttft": 2.0, "raw": 60.0, "vis": 36.4, "p": 2.0, "r": 1.2, "d": 7.8, "t": 0.00, "cpt": 0.13, "miss": False, "retry": False},
        ],
    },
    {
        "id": "demo-cdx7740f",
        "ageHours": 118.0,
        "when": "5天前",
        "pf": "Codex",
        "client": "t3",
        "model": "GPT-5.3-Codex",
        "title": "PR #148 并发锁竞争与 SQLite 只读连接审查",
        "calls": 4,
        "cache": 97.8,
        "cacheBreak": {"read": 97.8, "write": None, "warm": 98.9, "note": "极高缓存复用 · 平均首字仅 1.5s"},
        "tag": "高命中",
        "turns": [
            {"n": 1, "ageH": 118.1, "cmd": "diff", "gap": 0, "inK": 22.0, "cache": 94.2, "out": 260, "reas": 34, "ttft": 1.6, "raw": 46.8, "vis": 29.4, "p": 1.6, "r": 0.8, "d": 4.1, "t": 0.18, "cpt": 0.04, "miss": False, "retry": False},
            {"n": 2, "ageH": 118.07, "cmd": "exec", "gap": 11, "inK": 36.4, "cache": 98.5, "out": 310, "reas": 42, "ttft": 1.5, "raw": 47.2, "vis": 31.2, "p": 1.5, "r": 0.9, "d": 4.8, "t": 0.32, "cpt": 0.05, "miss": False, "retry": False},
            {"n": 3, "ageH": 118.03, "cmd": "exec", "gap": 14, "inK": 44.8, "cache": 99.0, "out": 290, "reas": 30, "ttft": 1.4, "raw": 47.4, "vis": 32.0, "p": 1.4, "r": 0.7, "d": 4.5, "t": 0.25, "cpt": 0.05, "miss": False, "retry": False},
            {"n": 4, "ageH": 118.0, "cmd": "final", "gap": 9, "inK": 48.2, "cache": 99.3, "out": 380, "reas": 28, "ttft": 1.5, "raw": 47.0, "vis": 33.5, "p": 1.5, "r": 0.6, "d": 6.0, "t": 0.00, "cpt": 0.06, "miss": False, "retry": False},
        ],
    },
]


def _apportion_calls(weights: list[int], target_total: int) -> list[int | None]:
    """Apportion `target_total` exactly across active buckets (largest-remainder method)."""
    active_idx = [i for i, w in enumerate(weights) if w > 0]
    if not active_idx or target_total <= 0:
        return [None for _ in weights]
    sum_w = sum(weights[i] for i in active_idx) or 1
    exact = [(i, target_total * weights[i] / sum_w) for i in active_idx]
    floors = {i: int(math.floor(val)) for i, val in exact}
    rem = target_total - sum(floors.values())
    # Give +1 to buckets with largest fractional remainders
    if rem > 0:
        ranked = sorted(exact, key=lambda kv: (kv[1] - floors[kv[0]], weights[kv[0]]), reverse=True)
        for i, _ in ranked[:rem]:
            floors[i] += 1
    elif rem < 0:
        ranked = sorted(exact, key=lambda kv: (kv[1] - floors[kv[0]], -weights[kv[0]]))
        for i, _ in ranked[:-rem]:
            if floors[i] > 0:
                floors[i] -= 1
    out: list[int | None] = [None for _ in weights]
    for i in active_idx:
        out[i] = floors[i] if floors[i] > 0 else None
    return out


def _jtr(i: int, s: int) -> float:
    x = math.sin((i + 1) * 12.9898 + s * 78.233) * 43758.5453
    return (x - math.floor(x)) * 2.0 - 1.0


def _build_demo_activity(today: Any = None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build 52-week Sunday-aligned synthetic activity ending strictly on today (zero future dates)."""
    from datetime import date, timedelta

    if today is None:
        today = date.today()
    days_since_sun = (today.weekday() + 1) % 7
    this_sun = today - timedelta(days=days_since_sun)
    grid_start = this_sun - timedelta(days=51 * 7)
    total_days = (today - grid_start).days + 1
    seed = 4219

    def rnd() -> float:
        nonlocal seed
        seed = (seed * 16807) % 2147483647
        return (seed - 1) / 2147483646.0

    days: list[dict[str, Any]] = []
    month_cols: list[dict[str, Any]] = []
    seen_months: set[tuple[int, int]] = set()
    for idx in range(total_days):
        dt = grid_start + timedelta(days=idx)
        w = idx // 7
        d = idx % 7
        if (dt.year, dt.month) not in seen_months and (dt.day <= 7 or idx == 0):
            seen_months.add((dt.year, dt.month))
            month_cols.append({"col": w, "label": f"{dt.month}月"})
        base = 0.0
        if w < 17:
            base = rnd() * 0.25 if rnd() < 0.08 else 0.0
        elif w < 24:
            base = 0.18 + rnd() * 0.62 if rnd() < 0.68 else 0.0
        elif w < 31:
            base = 0.22 + rnd() * 0.95 if rnd() < 0.78 else 0.0
        elif w < 39:
            base = 0.35 + rnd() * 1.95 if rnd() < 0.86 else 0.0
        else:
            base = 0.22 + rnd() * 1.15 if rnd() < 0.74 else 0.0
        if (w == 32 and d <= 5) or (w == 33 and d >= 2) or (w == 36 and d >= 4) or (w == 38 and d >= 2) or (w == 50 and d == 5) or (w == 51 and d == 0):
            base = 1.65 + rnd() * 1.45
        if w == 24 and d == 2:
            base = 2.45
        tot_scale = 160.0
        agy = round(base * tot_scale * (0.20 + rnd() * 0.05), 1)
        cdx = round(base * tot_scale * (0.56 + rnd() * 0.08), 1)
        cld = round(base * tot_scale * (0.16 + rnd() * 0.04), 1)
        pi = round(max(0.0, base * tot_scale - agy - cdx - cld), 1)
        days.append(
            {
                "w": w,
                "d": d,
                "idx": idx,
                "m": dt.month,
                "day": dt.day,
                "iso": dt.isoformat(),
                "lbl": f"{dt.year}/{dt.month}月{dt.day}日" if dt.year != today.year else f"{dt.month}月{dt.day}日",
                "byPf": {"Antigravity": agy, "Claude Code": cld, "Codex": cdx, "Pi": pi, "Grok Build": round(base * 3.5, 1), "DSH": round(base * 3, 1)},
            }
        )
    if len(month_cols) > 12:
        month_cols = month_cols[-12:]
    return days, month_cols


_CACHED_DEMO_ACT_DAY: int = -1
_CACHED_DEMO_ACT: tuple[list[dict[str, Any]], list[dict[str, Any]]] = ([], [])


def _get_demo_activity() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    global _CACHED_DEMO_ACT_DAY, _CACHED_DEMO_ACT
    from datetime import date

    today = date.today()
    ord_day = today.toordinal()
    if _CACHED_DEMO_ACT_DAY != ord_day:
        _CACHED_DEMO_ACT = _build_demo_activity(today)
        _CACHED_DEMO_ACT_DAY = ord_day
    return _CACHED_DEMO_ACT


def build_demo_snapshot(
    *,
    rng: str = "7d",
    pf: str = "all",
    client: str = "all",
    mod: str | None = None,
    mod_pf: str | None = None,
) -> dict[str, Any]:
    """Return a pure synthetic 5-platform + T3 Demo snapshot matching the live API contract."""
    from datetime import date, datetime, timedelta

    if rng not in ("1h", "today", "1d", "7d", "14d", "30d"):
        rng = "7d"
    valid_pfs = {h["id"] for h in _DEMO_HARNESSES}
    if pf != "all" and pf not in valid_pfs:
        pf = "all"
    if client not in ("all", "native", "t3"):
        client = "all"

    now_ts = time.time()
    now_dt = datetime.fromtimestamp(now_ts).astimezone()
    today = now_dt.date()
    today_mid = datetime(today.year, today.month, today.day).astimezone()
    today_elapsed_h = max(0.5, (now_ts - today_mid.timestamp()) / 3600.0)
    today_nb = max(6, min(144, int(round(today_elapsed_h * 6.0))))
    today_step = 1 if today_nb <= 6 else (3 if today_nb <= 18 else (6 if today_nb <= 48 else (12 if today_nb <= 96 else 24)))
    today_bg = 1 if today_nb <= 18 else (3 if today_nb <= 48 else 6)
    today_sp_pts = max(1, min(24, math.ceil(today_nb / 6)))
    scale_map = {"1h": 0.032, "today": round(0.16 * max(0.18, today_nb / 144.0), 4), "1d": 0.16, "7d": 1.0, "14d": 1.95, "30d": 3.9}
    adj_map = {
        "1h": {"cache": 1.1, "ttft": -0.35, "vis": 4.2, "raw": 2.8, "waste": -1.8, "spUnit": "每 5 分钟 · 12 点", "spPts": 12, "unitNote": "每分钟 · 60 点", "step": 10, "barGroup": 5, "compress": 0},
        "today": {"cache": -0.9, "ttft": 0.22, "vis": -1.8, "raw": -1.1, "waste": 0.9, "spUnit": f"逐小时 · {today_sp_pts} 点", "spPts": today_sp_pts, "unitNote": f"每 10 分钟 · {today_nb} 点", "step": today_step, "barGroup": today_bg, "compress": 1},
        "1d": {"cache": -1.6, "ttft": 0.42, "vis": -3.4, "raw": -2.1, "waste": 1.5, "spUnit": "逐小时 · 24 点", "spPts": 24, "unitNote": "每 10 分钟 · 144 点", "step": 24, "barGroup": 6, "compress": 1},
        "7d": {"cache": 0.0, "ttft": 0.0, "vis": 0.0, "raw": 0.0, "waste": 0.0, "spUnit": "逐日 · 7 点", "spPts": 7, "unitNote": "逐日 · 7 点", "step": 1, "barGroup": 1, "compress": 4},
        "14d": {"cache": 0.0, "ttft": 0.0, "vis": 0.0, "raw": 0.0, "waste": 0.0, "spUnit": "逐日 · 14 点", "spPts": 14, "unitNote": "逐日 · 14 点", "step": 2, "barGroup": 1, "compress": 8},
        "30d": {"cache": 0.6, "ttft": -0.15, "vis": 1.3, "raw": 0.9, "waste": -0.8, "spUnit": "逐日 · 30 点", "spPts": 30, "unitNote": "逐日 · 30 点", "step": 6, "barGroup": 1, "compress": 17},
    }
    sc = scale_map[rng]
    adj = adj_map[rng]
    installed = {"Antigravity": True, "Claude Code": True, "Codex": True, "Pi": True, "Grok Build": True, "DSH": True, "T3": True}

    def cli_factor(pid: str) -> float:
        if client == "all":
            return 1.0
        h = next(x for x in _DEMO_HARNESSES if x["id"] == pid)
        t3_share = h["t3"]["out"] / max(0.01, h["native"]["out"] + h["t3"]["out"])
        return t3_share if client == "t3" else (1.0 - t3_share)

    # Models in scope
    pf_mods = [m for m in _DEMO_MODELS if pf == "all" or m["pf"] == pf]
    if mod and not any(m["id"] == mod and (not mod_pf or m["pf"] == mod_pf) for m in pf_mods):
        mod = None
        mod_pf = None
    if mod and pf != "all":
        mod_pf = pf
    scoped_mods = [m for m in pf_mods if (not mod or m["id"] == mod) and (not mod_pf or not mod or m["pf"] == mod_pf)]
    sel_mod = scoped_mods[0] if (mod and scoped_mods) else None
    eff_pf = sel_mod["pf"] if sel_mod else pf
    mod_share = (
        sel_mod["totTok"] / max(1.0, sum(m["totTok"] for m in _DEMO_MODELS if m["pf"] == sel_mod["pf"]))
        if sel_mod
        else 1.0
    )

    harnesses_out = []
    for h in _DEMO_HARNESSES:
        cf = cli_factor(h["id"])
        tot_all = h["inTot"] + h["native"]["out"] + h["t3"]["out"]
        out_all = h["native"]["out"] + h["t3"]["out"]
        cost_all = h["native"]["cost"] + h["t3"]["cost"]
        calls_all = h["native"]["calls"] + h["t3"]["calls"]
        sess_all = h["native"]["sess"] + h["t3"]["sess"]
        t3_pct = int(round(h["t3"]["out"] / out_all * 100)) if client == "all" else (100 if client == "t3" else 0)
        h_cache = min(99.6, round(h["cache"] + adj["cache"], 1))
        h_vis = round(h["vis"] + adj["vis"], 1)
        h_e2e = round(h_vis * 1.24, 1)
        h_raw = None if h["raw"] is None else max(h_e2e, round(h["raw"] + adj["raw"], 1))
        h_ttft_num = None if h["ttft"] is None else max(0.8, round(h["ttft"] + adj["ttft"], 2))
        h_ttft = "N/A" if h_ttft_num is None else f"{h_ttft_num:.2f}s"
        h_waste = f"{max(0.5, round(h['waste'] + adj['waste'], 1)):.1f}%"
        h_in_m = round(h["inTot"] * sc * cf, 2)
        h_unc_m = round(h["uncached"] * sc * cf, 2)
        h_cr_m = round(max(0.0, h_in_m * h_cache / 100.0), 2)
        h_cw_pct = h["cacheBreak"].get("write") or 0.0
        h_cw_m = round(h_in_m * h_cw_pct / 100.0, 2) if h_cw_pct else 0.0
        h_out_m = round(out_all * sc * cf, 2)
        h_reas_pct = float(h["thinkPct"].rstrip("%")) / 100.0 if h["thinkPct"] != "N/A" else 0.0
        h_reas_m = round(h_out_m * h_reas_pct, 2)
        h_calls_n = max(1, round(calls_all * sc * cf))
        harnesses_out.append(
            {
                "id": h["id"],
                "short": h["short"],
                "path": h["path"],
                "colKey": h["colKey"],
                "txKey": h["txKey"],
                "status": h["status"],
                "tot": round(tot_all * sc * cf, 2),
                "inTot": h_in_m,
                "uncached": h_unc_m,
                "cacheRead": h_cr_m,
                "cacheWrite": h_cw_m,
                "out": h_out_m,
                "reas": h_reas_m,
                "cost": round(cost_all * sc * cf, 1),
                "calls": h_calls_n,
                "sess": max(1, round(sess_all * sc * cf)),
                "saved": round(h["saved"] * sc * cf, 1),
                "t3Pct": t3_pct,
                "t3Out": 0.0 if client == "native" else round(h["t3"]["out"] * sc, 2),
                "t3Cost": 0.0 if client == "native" else round(h["t3"]["cost"] * sc, 1),
                "thinkPct": h["thinkPct"],
                "cachePct": h_cache,
                "cacheBreak": {**h["cacheBreak"], "read": h_cache, "warm": min(99.7, round(h["cacheBreak"]["warm"] + adj["cache"] * 0.5, 1))},
                "ttftStr": h_ttft,
                "ttftP50": h_ttft_num,
                "ttftP95": round(h_ttft_num * 2.1, 2) if h_ttft_num is not None else None,
                "durP50": round(max(2.0, 12.5 - h_e2e * 0.12), 2),
                "durP95": round(max(6.0, 34.0 - h_e2e * 0.2), 2),
                "durN": h_calls_n,
                "rpmAvg": round(max(1.2, h_calls_n / max(10.0, 480.0 * sc)), 1),
                "rpmPeak": max(3, int(round(h_calls_n / max(4.0, 120.0 * sc)))),
                "tpmAvgK": round(max(12.0, (tot_all * sc * cf * 1000.0) / max(10.0, 480.0 * sc)), 1),
                "tpmPeakK": round(max(45.0, (tot_all * sc * cf * 1000.0) / max(4.0, 120.0 * sc)), 1),
                "cacheSpeedup": None,
                "speedStr": f"{'N/A' if h_raw is None else f'{h_raw:.1f}'} / {h_e2e:.1f}",
                "raw": h_raw,
                "rawEst": False,
                "e2e": h_e2e,
                "vis": h_vis,
                "stepOut": h["stepOut"],
                "wasteStr": h_waste,
            }
        )

    models_out = []
    for mi, m in enumerate(pf_mods):
        cf = cli_factor(m["pf"])
        m_vis = round(m["vis"] + adj["vis"], 1)
        m_e2e = round(m_vis * 1.24, 1)
        m_raw = None if m["raw"] is None else max(m_e2e, round(m["raw"] + adj["raw"], 1))
        m_ttft = None if m["ttft"] is None else max(0.8, round(m["ttft"] + adj["ttft"], 2))
        m_cache = min(99.6, round(m["cache"] + adj["cache"], 1))
        m_tot_m = round(m["totTok"] * sc * cf, 2)
        m_out_m = round(m["out"] * sc * cf, 2)
        m_in_m = round(max(0.0, m_tot_m - m_out_m), 2)
        m_cr_m = round(m_in_m * m_cache / 100.0, 2)
        m_unc_m = round(max(0.0, m_in_m - m_cr_m), 2)
        m_calls_n = max(1, round(m["calls"] * sc * cf))
        sp_e2e = [round(max(8.0, m_e2e + _jtr(i, mi + 3 + adj["spPts"]) * (5.6 if rng != "30d" else 4.2)), 1) for i in range(adj["spPts"])]
        sp_otps = (
            [None for _ in range(adj["spPts"])]
            if m_raw is None
            else [round(max(sp_e2e[i] + 4.0, m_raw + _jtr(i, mi + 11 + adj["spPts"]) * 4.5), 1) for i in range(adj["spPts"])]
        )
        models_out.append(
            {
                "id": m["id"],
                "sub": m["sub"],
                "pf": m["pf"],
                "calls": m_calls_n,
                "sess": max(1, round(18 * sc * cf)),
                "cache": m_cache,
                "ttft": m_ttft,
                "ttftEst": False,
                "ttftP50": m_ttft,
                "ttftP95": round(m_ttft * 2.1, 2) if m_ttft is not None else None,
                "durP50": round(max(2.0, 12.0 - m_e2e * 0.11), 2),
                "durP95": round(max(5.5, 32.0 - m_e2e * 0.18), 2),
                "durN": m_calls_n,
                "rpmAvg": round(max(1.0, m_calls_n / max(10.0, 480.0 * sc)), 1),
                "rpmPeak": max(2, int(round(m_calls_n / max(4.0, 120.0 * sc)))),
                "tpmAvgK": round(max(8.0, (m_tot_m * 1000.0) / max(10.0, 480.0 * sc)), 1),
                "tpmPeakK": round(max(30.0, (m_tot_m * 1000.0) / max(4.0, 120.0 * sc)), 1),
                "cacheSpeedup": None,
                "e2e": m_e2e,
                "vis": m_vis,
                "raw": m_raw,
                "rawEst": False,
                "fitR": None,
                "fitN": 0,
                "waste": max(0.5, round(m["waste"] + adj["waste"], 1)),
                "cost": round(m["cost"] * sc * cf, 1),
                "saved": round(m["saved"] * sc * cf, 1),
                "inTot": m_in_m,
                "uncached": m_unc_m,
                "cacheRead": m_cr_m,
                "cacheWrite": 0.0,
                "out": m_out_m,
                "reas": round(m_out_m * 0.21, 2),
                "reasPct": 21.0,
                "totTok": m_tot_m,
                "sp": sp_otps,
                "spEst": False,
                "spE2e": sp_e2e,
                "spUnit": adj["spUnit"],
            }
        )

    # KPI reconciled strictly with scoped models
    tot_tok_m = round(sum(m["totTok"] * sc * cli_factor(m["pf"]) for m in scoped_mods), 2)
    out_m = round(sum(m["out"] * sc * cli_factor(m["pf"]) for m in scoped_mods), 2)
    cost_sum = round(sum(m["cost"] * sc * cli_factor(m["pf"]) for m in scoped_mods), 1)
    saved_sum = round(sum(m["saved"] * sc * cli_factor(m["pf"]) for m in scoped_mods), 1)
    w_calls = sum(m["calls"] * cli_factor(m["pf"]) for m in scoped_mods) or 1.0
    w_out = sum(m["out"] * cli_factor(m["pf"]) for m in scoped_mods) or 0.01
    cache_avg = min(99.6, round(sum(m["cache"] * m["calls"] * cli_factor(m["pf"]) for m in scoped_mods) / w_calls + adj["cache"], 1))
    vis_avg = round(sum(m["vis"] * m["out"] * cli_factor(m["pf"]) for m in scoped_mods) / w_out + adj["vis"], 1)
    waste_avg = max(0.8, round(sum(m["waste"] * m["calls"] * cli_factor(m["pf"]) for m in scoped_mods) / w_calls + adj["waste"], 1))
    raw_mods = [m for m in scoped_mods if m["raw"] is not None]
    e2e_avg = round(vis_avg * 1.24, 1)
    if not raw_mods:
        raw_sub = f"正文 {vis_avg:.1f}"
        raw_avg = None
    elif len(raw_mods) == 1:
        raw_avg = max(e2e_avg, round(raw_mods[0]["raw"] + adj["raw"], 1))
        raw_sub = f"E2E {e2e_avg:.1f}"
    else:
        rvals = [round(m["raw"] + adj["raw"], 1) for m in raw_mods]
        raw_avg = max(e2e_avg, round(sum(rvals) / len(rvals), 1))
        raw_sub = f"E2E {e2e_avg:.1f}"
    ttft_mods = [m for m in scoped_mods if m["ttft"] is not None]
    ttft_avg = round(sum(max(0.8, m["ttft"] + adj["ttft"]) for m in ttft_mods) / len(ttft_mods), 2) if ttft_mods else None
    sess_sum = max(1, round(sum(h["sess"] for h in harnesses_out if eff_pf == "all" or h["id"] == eff_pf) * (mod_share if sel_mod else 1.0)))

    # Series (7d / 1h / 1d / 30d dynamically anchored to today!)
    if rng == "7d":
        labels = [(today - timedelta(days=6 - i)).strftime("%m/%d") for i in range(7)]
        base_calls = {
            "Antigravity": [742, 310, 553, 598, 214, 526, 152],
            "Claude Code": [520, 380, 610, 410, 250, 210, 150],
            "Codex": [4340, 3330, 5185, 1087, 196, 0, 12],
            "DSH": [18, 25, 22, 27, 21, 23, 24],
            "Grok Build": [7, 11, 8, 13, 10, 5, 12],
            "Pi": [145, 102, 188, 116, 84, 96, 54],
        }
    elif rng == "1h":
        now_dt = datetime.fromtimestamp(now_ts).astimezone().replace(second=0, microsecond=0)
        labels = [(now_dt - timedelta(minutes=59 - i)).strftime("%H:%M") for i in range(60)]
        base_calls = {}
        for hi, h in enumerate(_DEMO_HARNESSES):
            arr = []
            for i in range(60):
                in_b = (5 <= i <= 16) or (23 <= i <= 36) or (i == 41) or (46 <= i <= 57)
                if not in_b or (hi == 0 and i < 10) or (hi == 3 and not (26 <= i <= 55)):
                    arr.append(0)
                else:
                    arr.append(max(1, round((14 if h["id"] == "Codex" else 6) * (0.7 + 0.45 * _jtr(i, hi + 1)))))
            base_calls[h["id"]] = arr
    elif rng in ("today", "1d"):
        n_10m = today_nb if rng == "today" else 144
        labels = [f"{i // 6:02d}:{(i % 6) * 10:02d}" for i in range(n_10m)]
        h_act = [0.22, 0.18, 0.12, 0.05, 0, 0, 0, 0, 0.02, 0.09, 0.15, 0.18, 0.11, 0.14, 0.24, 0.29, 0.26, 0.21, 0.16, 0.19, 0.28, 0.34, 0.31, 0.26]
        base_calls = {}
        for hi, h in enumerate(_DEMO_HARNESSES):
            arr = []
            for i in range(n_10m):
                hr = i // 6
                a = h_act[hr]
                if a <= 0 or (hr == 12 and i % 6 in (2, 3)) or (hi == 3 and hr < 13):
                    arr.append(0)
                else:
                    arr.append(max(1, round(a * (140 if h["id"] == "Codex" else 36) * (0.65 + 0.4 * _jtr(i, hi + 9)))))
            base_calls[h["id"]] = arr
    else:
        days = adj["spPts"]
        labels = [(today - timedelta(days=days - 1 - i)).strftime("%m/%d") for i in range(days)]
        base_calls = {}
        for hi, h in enumerate(_DEMO_HARNESSES):
            arr = []
            for i in range(days):
                if (h["id"] == "Codex" and i in (9, 16, 28)) or (h["id"] == "Antigravity" and i == 10):
                    arr.append(0)
                else:
                    w = 0.55 + 0.45 * math.sin(i * 0.55 + hi)
                    arr.append(max(20, round(w * (3200 if h["id"] == "Codex" else 560))))
            base_calls[h["id"]] = arr

    by_pf_series: dict[str, dict[str, Any]] = {}
    for h_out, h_raw in zip(harnesses_out, _DEMO_HARNESSES):
        pid = h_out["id"]
        if sel_mod and sel_mod["pf"] != pid:
            continue
        raw_c = base_calls[pid]
        sum_c = sum(raw_c) or 1
        target_tok = (sel_mod["totTok"] * sc * cli_factor(pid)) if sel_mod else h_out["tot"]
        target_cost = (sel_mod["cost"] * sc * cli_factor(pid)) if sel_mod else h_out["cost"]
        target_calls = (max(1, round(sel_mod["calls"] * sc * cli_factor(pid)))) if sel_mod else h_out["calls"]
        skey = sel_mod["id"] if sel_mod else pid
        calls_arr = _apportion_calls(raw_c, int(target_calls))
        tps_arr = [round(max(8.0, (sel_mod["vis"] if sel_mod else h_raw["vis"]) + adj["vis"] + _jtr(i, 5) * 4.2), 1) if calls_arr[i] else None for i in range(len(raw_c))]
        e2e_arr = [round(v * 1.24, 1) if v is not None else None for v in tps_arr]
        otps_base = sel_mod["raw"] if sel_mod else h_raw["raw"]
        otps_arr = (
            [None for _ in raw_c]
            if otps_base is None
            else [round(max(e2e_arr[i] + 4.0, otps_base + adj["raw"] + _jtr(i, 6) * 3.8), 1) if e2e_arr[i] is not None else None for i in range(len(raw_c))]
        )
        waste_arr = [round(max(0.5, h_raw["waste"] + adj["waste"] + _jtr(i, 8) * 1.9), 1) if calls_arr[i] else None for i in range(len(raw_c))]
        retry_arr = [int(round((calls_arr[i] or 0) * (waste_arr[i] or 0.0) / 100.0)) if calls_arr[i] else 0 for i in range(len(raw_c))]
        by_pf_series[skey] = {
            "tok": [round(target_tok * c / sum_c, 2) if calls_arr[i] else None for i, c in enumerate(raw_c)],
            "cost": [round(target_cost * c / sum_c, 2) if calls_arr[i] else None for i, c in enumerate(raw_c)],
            "calls": calls_arr,
            "cache": [min(99.6, round(h_out["cachePct"] + _jtr(i, 2) * 1.8, 1)) if calls_arr[i] else None for i in range(len(raw_c))],
            "tps": tps_arr,
            "e2e": e2e_arr,
            "otps": otps_arr,
            "otpsEst": False,
            "waste": waste_arr,
            "retryCnt": retry_arr,
        }

    n_pts = len(labels)
    agg_keys = list(by_pf_series.keys()) if (sel_mod or eff_pf == "all") else [k for k in by_pf_series if k == eff_pf]
    if not agg_keys:
        agg_keys = list(by_pf_series.keys())
    any_act = [any((by_pf_series[k]["calls"][i] or 0) > 0 for k in agg_keys) for i in range(n_pts)]
    agg_vis = [
        round(sum(by_pf_series[k]["tps"][i] for k in agg_keys if by_pf_series[k]["tps"][i] is not None) / max(1, sum(1 for k in agg_keys if by_pf_series[k]["tps"][i] is not None)), 1)
        if any_act[i]
        else None
        for i in range(n_pts)
    ]
    agg_e2e = [round(v * 1.24, 1) if v is not None else None for v in agg_vis]
    agg_raw = None if raw_avg is None else [round(max(agg_e2e[i] + 4.0, raw_avg + _jtr(i, 6) * 3.4), 1) if agg_e2e[i] is not None else None for i in range(n_pts)]
    agg_retry = [sum(by_pf_series[k]["retryCnt"][i] for k in agg_keys) for i in range(n_pts)]
    agg_calls = [sum(by_pf_series[k]["calls"][i] or 0 for k in agg_keys) for i in range(n_pts)]
    call_sum = sum(agg_calls)
    agg_waste = [round((agg_retry[i] / agg_calls[i]) * 100.0, 1) if agg_calls[i] > 0 else None for i in range(n_pts)]

    len_bins = {
        "labels": ["60t", "170t", "400t", "780t", "1.6k", "3.8k"],
        "raw": None if raw_avg is None else [round(raw_avg - 1.2 + i * 0.5, 1) for i in range(6)],
        "rawEst": False,
        "e2e": [round(14.2 + i * 6.5 + adj["vis"] * 0.4, 1) for i in range(6)],
        "vis": [round(10.3 + i * 4.8 + adj["vis"] * 0.4, 1) for i in range(6)],
    }

    gap_bins = [
        {"b": "<30s", "byPf": {"Antigravity": 96.8, "Claude Code": 97.6, "Codex": 99.3, "Pi": 94.2}, "nByPf": {"Antigravity": 2210, "Claude Code": 1820, "Codex": 6840, "Pi": 550}, "n": 11420},
        {"b": "30-60s", "byPf": {"Antigravity": 95.4, "Claude Code": 96.4, "Codex": 98.8, "Pi": 92.6}, "nByPf": {"Antigravity": 520, "Claude Code": 440, "Codex": 1760, "Pi": 120}, "n": 2840},
        {"b": "1-3m", "byPf": {"Antigravity": 93.1, "Claude Code": 94.8, "Codex": 97.9, "Pi": 90.4}, "nByPf": {"Antigravity": 280, "Claude Code": 240, "Codex": 880, "Pi": 60}, "n": 1460},
        {"b": "3-5m", "byPf": {"Antigravity": 86.4, "Claude Code": 90.2, "Codex": 96.2, "Pi": 83.5}, "nByPf": {"Antigravity": 130, "Claude Code": 110, "Codex": 415, "Pi": 35}, "n": 690},
        {"b": "5-10m", "byPf": {"Antigravity": 61.2, "Claude Code": 72.5, "Codex": 89.5, "Pi": 58.0}, "nByPf": {"Antigravity": 86, "Claude Code": 68, "Codex": 242, "Pi": 24}, "n": 420},
        {"b": "10-30m", "byPf": {"Antigravity": 38.5, "Claude Code": 48.0, "Codex": 68.4, "Pi": 35.2}, "nByPf": {"Antigravity": 52, "Claude Code": 45, "Codex": 154, "Pi": 14}, "n": 265},
        {"b": "30-45m", "byPf": {"Antigravity": 31.0, "Claude Code": 39.5, "Codex": 56.0, "Pi": 27.5}, "nByPf": {"Antigravity": 18, "Claude Code": 16, "Codex": 44, "Pi": 6}, "n": 84},
        {"b": "45-60m", "byPf": {"Antigravity": 24.8, "Claude Code": 31.2, "Codex": 44.5, "Pi": 21.8}, "nByPf": {"Antigravity": 11, "Claude Code": 10, "Codex": 27, "Pi": 4}, "n": 52},
        {"b": ">1h", "byPf": {"Antigravity": 12.6, "Claude Code": 16.8, "Codex": 21.4, "Pi": 10.9}, "nByPf": {"Antigravity": 28, "Claude Code": 24, "Codex": 88, "Pi": 10}, "n": 150},
    ]

    for bucket in gap_bins:
        bucket["byPf"]["Grok Build"] = round(bucket["byPf"]["Pi"] * 0.96, 1)
        count = max(1, round(bucket["nByPf"]["Pi"] * 0.08))
        bucket["nByPf"]["Grok Build"] = count
        bucket["byPf"]["DSH"] = min(99, round(bucket["byPf"]["Pi"] * 1.03, 1))
        bucket["nByPf"]["DSH"] = count * 2
        bucket["n"] += count * 3

    hours_raw = [
        ("00h", "08:00 PT", 38.7, 45.7, 303),
        ("02h", "10:00 PT", 40.8, 46.9, 359),
        ("04h", "12:00 PT", 42.5, 47.5, 177),
        ("06h", "14:00 PT", 41.2, 46.4, 88),
        ("08h", "16:00 PT", 37.8, 44.8, 64),
        ("10h", "18:00 PT", 34.9, 45.4, 71),
        ("12h", "20:00 PT", 36.5, 43.9, 52),
        ("14h", "22:00 PT", 39.1, 43.3, 25),
        ("16h", "00:00 PT", 39.8, 45.0, 87),
        ("18h", "02:00 PT", 38.0, 44.2, 63),
        ("20h", "04:00 PT", 36.3, 43.5, 95),
        ("22h", "06:00 PT", 33.7, 41.9, 134),
    ]
    hours = [
        [
            h_loc,
            h_pt,
            e2e_v,
            p95_v,
            n_v,
            round(e2e_v * 0.96, 1),
            round(e2e_v / 1.24, 1),
            None if raw_avg is None else round(max(e2e_v + 6.0, raw_avg + (e2e_v - 38.5) * 0.7), 1),
            False,
        ]
        for h_loc, h_pt, e2e_v, p95_v, n_v in hours_raw
    ]

    max_age_h = {"1h": 1.0, "today": today_elapsed_h, "1d": 24.0, "7d": 168.0, "14d": 336.0, "30d": 720.0}[rng]
    vis_sess: list[dict[str, Any]] = []
    for s in _DEMO_SESSIONS:
        if not (
            s["ageHours"] <= max_age_h
            and (pf == "all" or s["pf"] == pf)
            and (client == "all" or s["client"] == client)
            and (not mod or (s["model"] == mod and (not mod_pf or s["pf"] == mod_pf)))
        ):
            continue
        enriched_turns = []
        for tr in s["turns"]:
            t_ts = now_ts - float(tr["ageH"]) * 3600.0
            t_dt = datetime.fromtimestamp(t_ts).astimezone()
            dur_s = round(float(tr["p"]) + float(tr["r"]) + float(tr["d"]), 2)
            e2e_t = round(float(tr["out"]) / max(0.5, dur_s), 1)
            enriched_turns.append(
                {
                    **tr,
                    "tsStr": t_dt.strftime("%m/%d %H:%M:%S"),
                    "tsFull": t_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "uncK": round(float(tr["inK"]) * (1.0 - float(tr["cache"]) / 100.0), 1),
                    "ttftEst": False,
                    "rawEst": False,
                    "e2e": e2e_t,
                    "hasDur": True,
                    "durSec": dur_s,
                    "compaction": False,
                    "err": False,
                }
            )
        t_first_dt = datetime.fromtimestamp(now_ts - float(s["turns"][0]["ageH"]) * 3600.0).astimezone()
        t_last_dt = datetime.fromtimestamp(now_ts - float(s["turns"][-1]["ageH"]) * 3600.0).astimezone()
        s_raw_vals = [float(tr["raw"]) for tr in s["turns"] if isinstance(tr["raw"], (int, float))]
        s_ttft_vals = [float(tr["ttft"]) for tr in s["turns"] if isinstance(tr["ttft"], (int, float))]
        s_e2e_avg = round(sum(tr["e2e"] for tr in enriched_turns) / max(1, len(enriched_turns)), 1)
        s_raw_avg = round(sum(s_raw_vals) / len(s_raw_vals), 1) if s_raw_vals else None
        s_ttft_avg = round(sum(s_ttft_vals) / len(s_ttft_vals), 2) if s_ttft_vals else None
        vis_sess.append(
            {
                **s,
                "rawId": s["id"],
                "mainCalls": len(enriched_turns),
                "truncated": False,
                "startedAt": t_first_dt.strftime("%m/%d %H:%M"),
                "lastActiveAt": t_last_dt.strftime("%m/%d %H:%M"),
                "startedFull": t_first_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "lastActiveFull": t_last_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "ttft": s_ttft_avg,
                "ttftEst": False,
                "e2eTps": s_e2e_avg,
                "rawTps": s_raw_avg,
                "rawEst": False,
                "rollup": {
                    "totK": round(sum(tr["inK"] + tr["out"] / 1000.0 for tr in enriched_turns), 1),
                    "outK": round(sum(tr["out"] for tr in enriched_turns) / 1000.0, 1),
                    "cache": s["cache"],
                    "ttft": s_ttft_avg,
                    "ttftEst": False,
                    "e2eTps": s_e2e_avg,
                    "visTps": round(sum(tr["vis"] for tr in enriched_turns) / max(1, len(enriched_turns)), 1),
                    "rawTps": s_raw_avg,
                    "rawEst": False,
                    "durSec": round(sum(tr["durSec"] + tr["t"] for tr in enriched_turns), 1),
                    "cost": round(sum(tr["cpt"] for tr in enriched_turns), 2),
                },
                "gapBins": [],
                "children": [],
                "childSummary": {"count": 0, "calls": 0, "totK": 0.0, "outK": 0.0, "cost": 0.0},
                "turns": enriched_turns,
            }
        )

    sources = [
        {
            "id": h["id"],
            "short": h["short"],
            "path": h["path"],
            "colKey": h["colKey"],
            "txKey": h["txKey"],
            "detected": True,
            "fileCount": h["native"]["sess"] + h["t3"]["sess"],
            "callCount": h["native"]["calls"] + h["t3"]["calls"],
            "status": f"演示数据集 · {h['status']}",
        }
        for h in _DEMO_HARNESSES
    ]

    act_days, month_cols = _get_demo_activity()
    return {
        "meta": {
            "mode": "demo",
            "generatedAt": now_ts,
            "scanMs": 0.4,
            "lastScanTs": now_ts,
            "quotaSyncTime": "演示快照",
            "quotaSyncedTs": now_ts,
            "rng": rng,
            "pf": pf,
            "client": client,
            "mod": mod,
            "modPf": mod_pf if mod else None,
        },
        "installed": installed,
        "sources": sources,
        "quotas": _DEMO_QUOTAS,
        "actDays": act_days,
        "actMonthCols": month_cols,
        "kpi": {
            "totTokM": tot_tok_m,
            "outM": out_m,
            "reasM": round(out_m * 0.21, 2),
            "reasPct": 21.0,
            "inTotM": round(max(0.0, tot_tok_m - out_m), 2),
            "uncachedM": round(max(0.0, (tot_tok_m - out_m) * (1.0 - cache_avg / 100.0)), 2),
            "cacheReadM": round(max(0.0, (tot_tok_m - out_m) * (cache_avg / 100.0)), 2),
            "cacheWriteM": 0.0,
            "costUsd": cost_sum,
            "savedUsd": saved_sum,
            "cachePct": cache_avg,
            "warmCachePct": min(99.6, round(cache_avg + 1.9, 1)),
            "cacheWritePct": 3.4 if eff_pf == "Claude Code" else (6.1 if eff_pf == "Pi" else 1.2),
            "e2eTps": e2e_avg,
            "visTps": vis_avg,
            "rawTpsAvg": raw_avg,
            "rawEst": False,
            "rawSubTxt": raw_sub,
            "rawBreakdown": "",
            "ttftAvg": ttft_avg,
            "ttftEst": False,
            "ttftP50": ttft_avg,
            "ttftP95": round(ttft_avg * 2.1, 2) if ttft_avg is not None else None,
            "ttftN": call_sum if ttft_avg is not None else 0,
            "durP50": round(max(2.0, 12.5 - e2e_avg * 0.12), 2),
            "durP95": round(max(6.0, 34.0 - e2e_avg * 0.2), 2),
            "durN": call_sum,
            "activeMins": max(1, int(round(480 * sc))),
            "rpmAvg": round(max(1.2, call_sum / max(10.0, 480.0 * sc)), 1),
            "rpmPeak": max(4, int(round(call_sum / max(4.0, 120.0 * sc)))),
            "tpmAvgK": round(max(12.0, (tot_tok_m * 1000.0) / max(10.0, 480.0 * sc)), 1),
            "tpmPeakK": round(max(45.0, (tot_tok_m * 1000.0) / max(4.0, 120.0 * sc)), 1),
            "cacheSpeedup": None,
            "calls": call_sum,
            "sess": sess_sum,
            "wastePct": waste_avg,
            "missCnt": 0,
            "compactionCount": adj["compress"],
            "compressCnt": adj["compress"],
            "barSummary": f"续轮命中 {min(99.6, round(cache_avg + 1.9, 1)):.1f}% · 压缩 {adj['compress']} 次",
        },
        "harnesses": harnesses_out,
        "series": {
            "labels": labels,
            "step": adj["step"],
            "unitNote": adj["unitNote"],
            "barGroup": adj["barGroup"],
            "byPf": by_pf_series,
            "agg": {
                "rawTps": agg_raw,
                "rawEst": False,
                "e2eTps": agg_e2e,
                "visTps": agg_vis,
                "wastePct": agg_waste,
                "retryCnt": agg_retry,
            },
        },
        "models": models_out,
        "diagnostics": {
            "lenBins": len_bins,
            "gapBins": gap_bins,
            "hours": hours,
        },
        "sessions": vis_sess,
    }
