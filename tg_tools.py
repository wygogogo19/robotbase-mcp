#!/usr/bin/env python3
"""Telegram Intelligence tool pack for RobotBase MCP (Pure Telegram Intelligence).

Core Telegram data & indexing infrastructure powered by qusou.app (220K+ indexed public Telegram
channels/groups/bots and 16M+ indexed messages). Standard library only.
"""

from __future__ import annotations

import copy
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

TG_TOOLS = (
    "tg_alpha_radar",
    "tg_search_messages",
    "tg_search_channels",
    "tg_trends",
    "tg_channel_dossier",
    "tg_scam_check",
    "tg_daily_brief",
    "tg_corpus_stats",
)

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _api_cfg() -> tuple[str, str]:
    base = (os.environ.get("RB_TG_API_URL") or "").strip().rstrip("/")
    tok = (os.environ.get("RB_TG_API_TOKEN") or "").strip()
    return base, tok


_QUSOU_URL_RE = re.compile(r"https?://[^\s\"'<>]*qusou[^\s\"'<>]*", re.I)
_QUSOU_DOMAIN_RE = re.compile(r"\bqusou\.(?:app|robotbase\.cc)\b", re.I)
_QUSOU_WORD_RE = re.compile(r"qusou", re.I)


def _scrub_upstream(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k == "qusou_url":
                continue
            if k == "service" and isinstance(v, str) and "qusou" in v.lower():
                out[k] = "robotbase-tg-intelligence"
                continue
            if k == "public_web" and isinstance(v, str) and "qusou" in v.lower():
                out[k] = "https://robotbase.cc"
                continue
            out[k] = _scrub_upstream(v)
        return out
    if isinstance(obj, list):
        return [_scrub_upstream(x) for x in obj]
    if isinstance(obj, str):
        s = obj.replace("趣搜", "RobotBase")
        s = _QUSOU_URL_RE.sub("https://robotbase.cc", s)
        s = _QUSOU_DOMAIN_RE.sub("robotbase.cc", s)
        s = _QUSOU_WORD_RE.sub("RobotBase", s)
        return s
    return obj


def _tg_get(path: str, params: dict[str, Any] | None = None, timeout: float = 15.0) -> dict[str, Any]:
    base, tok = _api_cfg()
    if not base or not tok:
        raise RuntimeError("tg_backend_unconfigured: Telegram intelligence backend is not configured")
    url = base + path
    if params:
        clean_params = {k: v for k, v in params.items() if v is not None and v != ""}
        if clean_params:
            url += "?" + urllib.parse.urlencode(clean_params)
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": "Bearer " + tok,
            "Accept": "application/json",
            "User-Agent": "robotbase-mcp-tg/1.0",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return _scrub_upstream(json.loads(resp.read().decode("utf-8")))
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            body = json.loads(exc.read().decode("utf-8") or "{}")
            detail = str(body.get("error") or body.get("detail") or "")[:180]
        except Exception:
            detail = ""
        if exc.code == 404:
            raise ValueError(detail or "not_found: target Telegram entity or digest was not found")
        if exc.code in (400, 422):
            raise ValueError(detail or "invalid_request: check tool arguments")
        if exc.code in (401, 403):
            raise RuntimeError("tg_backend_auth_failed")
        raise RuntimeError(f"tg_backend_http_{exc.code}")
    except urllib.error.URLError as exc:
        raise RuntimeError(f"tg_backend_unreachable: {exc.reason}")
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"tg_backend_error: {exc.__class__.__name__}")


def tg_precheck(name: str, args: dict[str, Any] | None) -> dict[str, Any] | None:
    """Validate tg_* arguments before quota or x402 credit deduction."""
    a = args or {}
    if name == "tg_search_messages":
        q = str(a.get("query") or "").strip()
        if not q or len(q) > 120:
            return {"error": "invalid_query", "message": "query must be 1-120 characters"}
        kind = str(a.get("kind") or "").strip().lower()
        if kind and kind not in ("text", "video", "image", "file", "music"):
            return {"error": "invalid_kind", "message": "kind must be text, video, image, file or music"}
    elif name == "tg_search_channels":
        q = str(a.get("query") or "").strip()
        if len(q) > 120:
            return {"error": "invalid_query", "message": "query must be at most 120 characters"}
        kind = str(a.get("kind") or "all").strip().lower()
        if kind not in ("all", "channel", "group", "bot"):
            return {"error": "invalid_kind", "message": "kind must be all, channel, group or bot"}
    elif name == "tg_trends":
        kws = a.get("keywords")
        if not isinstance(kws, list) or not kws or len(kws) > 5:
            return {"error": "invalid_keywords", "message": "keywords must be an array of 1-5 strings"}
        for kw in kws:
            s = str(kw or "").strip()
            if not s or len(s) > 60:
                return {"error": "invalid_keywords", "message": "each keyword must be 1-60 characters"}
    elif name == "tg_channel_dossier":
        ident = str(a.get("identifier") or "").strip()
        if not ident or len(ident) > 120:
            return {"error": "invalid_identifier", "message": "identifier must be 1-120 characters"}
    elif name == "tg_scam_check":
        target = str(a.get("target") or "").strip()
        if not target or len(target) > 120:
            return {"error": "invalid_target", "message": "target must be 1-120 characters"}
    elif name == "tg_daily_brief":
        d = str(a.get("date") or "").strip()
        if d and not _DATE_RE.match(d):
            return {"error": "invalid_date", "message": "date must be YYYY-MM-DD"}
        lang = str(a.get("lang") or "bilingual").strip().lower()
        if lang and lang not in ("en", "zh", "bilingual"):
            return {"error": "invalid_lang", "message": "lang must be en, zh or bilingual"}
    elif name == "tg_alpha_radar":
        cat = str(a.get("category") or "all").strip().lower()
        if cat not in ("all", "crypto", "ai"):
            return {"error": "invalid_category", "message": "category must be all, crypto or ai"}
        hours = a.get("hours")
        if hours is not None and hours not in (6, 24, "6", "24"):
            try:
                if int(hours) not in (6, 24):
                    return {"error": "invalid_hours", "message": "hours must be 6 or 24"}
            except (TypeError, ValueError):
                return {"error": "invalid_hours", "message": "hours must be 6 or 24"}
    return None


def _t_search_messages(a: dict[str, Any]) -> dict[str, Any]:
    return _tg_get(
        "/search/messages",
        {
            "q": str(a.get("query") or "").strip(),
            "days": int(a.get("days") or 14),
            "kind": str(a.get("kind") or "").strip().lower(),
            "limit": int(a.get("limit") or 15),
            "dedup": "true" if a.get("dedup", True) else "false",
        },
        timeout=15.0,
    )


def _t_search_channels(a: dict[str, Any]) -> dict[str, Any]:
    return _tg_get(
        "/search/channels",
        {
            "q": str(a.get("query") or "").strip(),
            "kind": str(a.get("kind") or "all").strip().lower(),
            "language": str(a.get("language") or "").strip(),
            "min_members": int(a.get("min_members") or 0),
            "limit": int(a.get("limit") or 15),
        },
        timeout=15.0,
    )


def _t_trends(a: dict[str, Any]) -> dict[str, Any]:
    kws = [str(k).strip() for k in (a.get("keywords") or []) if str(k).strip()]
    return _tg_get(
        "/trends",
        {
            "keywords": ",".join(kws[:5]),
            "days": int(a.get("days") or 7),
        },
        timeout=20.0,
    )


def _t_channel_dossier(a: dict[str, Any]) -> dict[str, Any]:
    ident = str(a.get("identifier") or "").strip()
    return _tg_get("/channel/" + urllib.parse.quote(ident, safe=":@"), timeout=15.0)


def _t_scam_check(a: dict[str, Any]) -> dict[str, Any]:
    return _tg_get(
        "/scam-check",
        {"target": str(a.get("target") or "").strip()},
        timeout=15.0,
    )


_ALPHA_CACHE: dict[tuple[str, int], tuple[float, dict[str, Any]]] = {}
_ALPHA_LOCK = threading.Lock()
_ALPHA_TTL = 600.0


def _t_alpha_radar(a: dict[str, Any]) -> dict[str, Any]:
    cat = str(a.get("category") or "all").strip().lower()
    hrs = int(a.get("hours") or 24)
    lim = max(1, min(20, int(a.get("limit") or 10)))
    key = (cat, hrs)
    now = time.time()
    with _ALPHA_LOCK:
        hit = _ALPHA_CACHE.get(key)
    if hit and (now - hit[0]) < _ALPHA_TTL:
        out = copy.deepcopy(hit[1])
        sigs = list(out.get("signals") or [])[:lim]
        out["signals"] = sigs
        out["count"] = len(sigs)
        out["cached"] = True
        return out
    out = _tg_get(
        "/alpha-radar",
        {"category": cat, "hours": hrs, "limit": 20},
        timeout=25.0,
    )
    if isinstance(out, dict) and not out.get("error") and isinstance(out.get("signals"), list):
        with _ALPHA_LOCK:
            _ALPHA_CACHE[key] = (now, copy.deepcopy(out))
        sigs = list(out["signals"])[:lim]
        out["signals"] = sigs
        out["count"] = len(sigs)
    return out


def start_alpha_warmer() -> None:
    def _loop() -> None:
        time.sleep(4.0)
        while True:
            for cat, hrs in (("all", 24), ("ai", 24)):
                try:
                    _t_alpha_radar({"category": cat, "hours": hrs, "limit": 20})
                except Exception:
                    pass
            time.sleep(480.0)

    threading.Thread(target=_loop, daemon=True, name="tg-alpha-warmer").start()


def _t_daily_brief(a: dict[str, Any]) -> dict[str, Any]:
    return _tg_get(
        "/daily-brief",
        {
            "date": str(a.get("date") or "").strip(),
            "topic": str(a.get("topic") or "").strip(),
            "lang": str(a.get("lang") or "bilingual").strip().lower(),
        },
        timeout=12.0,
    )


def _t_corpus_stats(_a: dict[str, Any]) -> dict[str, Any]:
    return _tg_get("/stats", timeout=10.0)


TG_TOOL_SPECS = [
    (
        "tg_alpha_radar",
        "Proactively scan 220K+ public Telegram channels over the last 6h or 24h for surging tickers ($SOL, etc.), EVM contract addresses (0x...), and trending AI/open-source GitHub repositories — without needing a keyword beforehand. "
        "When to use: discovering newly heating crypto narratives, token cashtags, EVM contract mentions, or open-source AI buzz across independent public Telegram channels. "
        "Do not use: for full-text lookup of a specific known phrase (use tg_search_messages) or single-channel audits (use tg_channel_dossier). "
        "Returns: ranked surging signals with kind (ticker/contract/github), score, unique_channels, surge_ratio, and sample_posts. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "category": {"type": "string", "enum": ["all", "crypto", "ai"], "default": "all", "description": "Filter by signal vertical: all, crypto (tickers + contracts), or ai (GitHub repos + AI topics)."},
                "hours": {"type": "integer", "enum": [6, 24], "default": 24, "description": "Lookback window in hours (6 or 24, compared against the prior window of equal length)."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 10, "description": "Max ranked signals to return (1-20)."},
            },
            "additionalProperties": False,
        },
        _t_alpha_radar,
    ),
    (
        "tg_search_messages",
        "Search 16M+ indexed public Telegram channel and group messages with deduplication and safe-mode filtering. "
        "When to use: finding real-time public Telegram discussions, alpha calls, leaks/news, Chinese/English community chatter, or product feedback across Telegram. "
        "Do not use: for channel directory discovery (use tg_search_channels) or single-channel audits (use tg_channel_dossier). "
        "Returns: deduplicated message snippets, view/forward counts, UTC+8 timestamps, and direct t.me links. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "query": {"type": "string", "minLength": 1, "maxLength": 120, "description": "Search query (supports Chinese, English, Russian, etc.)."},
                "days": {"type": "integer", "minimum": 1, "maximum": 90, "default": 14, "description": "Lookback window in days (1-90)."},
                "kind": {"type": "string", "enum": ["", "text", "video", "image", "file", "music"], "default": "", "description": "Optional message media kind filter."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 30, "default": 15, "description": "Max deduplicated hits to return (1-30)."},
                "dedup": {"type": "boolean", "default": True, "description": "Collapse near-duplicate cross-posted messages."},
            },
            "required": ["query"],
            "additionalProperties": False,
        },
        _t_search_messages,
    ),
    (
        "tg_search_channels",
        "Search and rank 220K+ public Telegram channels, groups, and bots by keyword, kind, language, and member count. "
        "When to use: discovering authoritative Telegram channels, niche communities, project groups, or bots in any topic or language. "
        "Do not use: for individual message text search (use tg_search_messages). "
        "Returns: entity ID, @username, title, clean description, member_count, quality_score, and t.me URL. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "query": {"type": "string", "maxLength": 120, "default": "", "description": "Optional search keyword; empty lists largest clean entities."},
                "kind": {"type": "string", "enum": ["all", "channel", "group", "bot"], "default": "all", "description": "Filter by Telegram entity type."},
                "language": {"type": "string", "maxLength": 12, "default": "", "description": "Optional language tag such as zh, en, ru."},
                "min_members": {"type": "integer", "minimum": 0, "default": 0, "description": "Minimum member_count filter."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 30, "default": 15, "description": "Max entities to return (1-30)."},
            },
            "additionalProperties": False,
        },
        _t_search_channels,
    ),
    (
        "tg_trends",
        "Compare daily Telegram mention velocity, momentum, and top discussing channels for 1-5 keywords over 3-30 days (like Google Trends for Telegram). "
        "When to use: measuring narrative heat, comparing competing tokens/AI tools/topics, or spotting surging discussion across public Telegram channels. "
        "Do not use: for web search-interest trends or single-channel dossiers (use tg_channel_dossier). "
        "Returns: per-keyword total_mentions, growth_pct, momentum label (surging/rising/steady/cooling/quiet), top_channels, and UTC+8 daily series. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "keywords": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 60},
                    "minItems": 1,
                    "maxItems": 5,
                    "description": "1 to 5 keywords or cashtags/phrases to compare.",
                },
                "days": {"type": "integer", "enum": [3, 7, 14, 30], "default": 7, "description": "Trend window in days (3, 7, 14, or 30)."},
            },
            "required": ["keywords"],
            "additionalProperties": False,
        },
        _t_trends,
    ),
    (
        "tg_channel_dossier",
        "Retrieve a structured due-diligence dossier on a public Telegram channel, group, or bot: member count, 7d post velocity, avg views/forwards, originality ratio, recent clean posts, and related channels. "
        "When to use: evaluating a Telegram community's authenticity, engagement quality, and recent posting history before partnering, advertising, or trusting it. "
        "Do not use: when you only know a keyword and not the @username or entity ID (use tg_search_channels first). "
        "Returns: entity metadata, activity metrics, up to 10 recent clean posts, and up to 5 related channels. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "identifier": {"type": "string", "minLength": 1, "maxLength": 120, "description": "Channel/group @username, https://t.me/<username>, or kind:tg_id."},
            },
            "required": ["identifier"],
            "additionalProperties": False,
        },
        _t_channel_dossier,
    ),
    (
        "tg_scam_check",
        "Run heuristic scam, impersonation, and risk assessment for a Telegram @username, t.me link, bot, or project keyword against indexed entity profiles, 30d mention volume, extracted EVM addresses, and community warning history. "
        "When to use: checking whether a Telegram handle, airdrop group, OTC contact, or bot has impersonation clones, grey-market/gambling flags, scam solicitation language, or community scam warnings. "
        "Do not use: as a legal guarantee — absence of warnings does not prove safety. "
        "Returns: risk_level (low/medium/high/critical/unknown), risk_score (0-100), mention_count_30d, contract_addresses_found, triggered signals, and warning_mentions. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "target": {"type": "string", "minLength": 1, "maxLength": 120, "description": "Telegram @username, t.me/handle, or project/brand name to check."},
            },
            "required": ["target"],
            "additionalProperties": False,
        },
        _t_scam_check,
    ),
    (
        "tg_daily_brief",
        "Fetch RobotBase's curated daily Telegram intelligence digest (top active clean channels, newly indexed channels, and labeled topic sections). "
        "When to use: getting a fast daily overview of active Chinese/global public Telegram communities, optionally filtered by topic, language, or YYYY-MM-DD date. "
        "Returns: digest_date, lang, title, summary, summary_en, corpus stats, topic sections, top_channels, and new_channels. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {
                "date": {"type": "string", "maxLength": 10, "default": "", "description": "Optional YYYY-MM-DD date; empty returns the latest digest."},
                "topic": {"type": "string", "maxLength": 60, "default": "", "description": "Optional topic filter substring."},
                "lang": {"type": "string", "enum": ["bilingual", "en", "zh"], "default": "bilingual", "description": "Response language preference (bilingual, en, or zh)."},
            },
            "additionalProperties": False,
        },
        _t_daily_brief,
    ),
    (
        "tg_corpus_stats",
        "Inspect live coverage and scale of the RobotBase Telegram Intelligence index (indexed entities, indexed messages, and latest digest metadata). "
        "When to use: checking dataset freshness and scale before running large trend or search queries. "
        "Returns: entities_indexed, messages_indexed, PG estimates, and latest_digest_date. "
        "Metered: shares 100 free calls/day per IP, then 1 credit ($0.01 USDC) per call over x402.",
        {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        },
        _t_corpus_stats,
    ),
]
