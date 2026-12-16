#!/usr/bin/env python3
"""RobotBase MCP user-usage event notifications to CT 9209 Hermes bot (1:1 parity with qusou mcp).

Standard library only. Queues notifications in a background daemon thread (1 msg/s, max 2000)
and deduplicates noisy events with an in-memory TTL map so MCP handlers never block or fail.
Only external visitors arriving via Cloudflare (is_cf=True, non-loopback/non-private IP) trigger alerts.
Directory/monitoring crawlers have passive handshake/tools/list/no-auth-402 alerts suppressed while
real Agent handshakes, all tools/call usage, paid x402 events, and errors remain active.
"""

from __future__ import annotations

import ipaddress
import json
import os
import queue
import re
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

_CST = timezone(timedelta(hours=8))

DEFAULT_URL = "http://10.210.254.101:18099/notify"
TOKEN_FILE = "/etc/robotbase/hermes-notify.token"

FREE_MILESTONES = frozenset({1, 2, 3, 4, 5, 10, 25, 50, 75, 90, 95, 100})

_CRAWLER_RE = re.compile(
    r"(probe|checkup|liveness|crawler|mcpbeat|talaria|histor|alalanet|glama|"
    r"doesitmcp|contextdog|mcphub|agentsieve|anlyon|glimind|beyond-probe|"
    r"botsrated|botpolis|agent-collector|securemyagent|toolrator|prongbot|"
    r"agenstry|scanner|monitor|uptime|census|directory|indexer|validator|"
    r"auditor|benchmark|status|radar-indexer|snapshot)",
    re.I,
)

_MAX_SEEN = 2048
_seen: dict[tuple[str, ...], float] = {}
_seen_lock = threading.Lock()

_queue: "queue.Queue[str]" = queue.Queue(maxsize=2000)
_started = False
_worker_lock = threading.Lock()


def enabled() -> bool:
    if os.environ.get("RB_MCP_EVENT_NOTIFY", "1").strip().lower() in {"0", "false", "no", "off"}:
        return False
    return os.path.exists(os.environ.get("RB_HERMES_NOTIFY_TOKEN_FILE", TOKEN_FILE))


def bj_now_str() -> str:
    return datetime.now(_CST).strftime("%Y-%m-%d %H:%M:%S")


def is_private_or_loopback(ip: str) -> bool:
    s = (ip or "").strip()
    if not s:
        return True
    try:
        addr = ipaddress.ip_address(s)
        return addr.is_loopback or addr.is_private or addr.is_link_local
    except ValueError:
        return s in ("localhost", "unknown")


def is_directory_crawler(client_label: str = "", ua: str = "") -> bool:
    blob = f"{client_label} {ua}".strip()
    return bool(blob) and bool(_CRAWLER_RE.search(blob))


def mask_addr(addr: str) -> str:
    a = (addr or "").strip()
    if len(a) <= 14:
        return a
    return f"{a[:6]}...{a[-4:]}"


def visitor_line(client_ip: str, ctx: dict[str, Any] | None) -> str:
    c = ctx or {}
    country = str(c.get("country") or "").strip()
    ua = str(c.get("ua") or "").strip()
    parts = [p for p in (country, client_ip, ua[:60] if ua else "") if p]
    return " · ".join(parts) if parts else (client_ip or "unknown")


def arg_summary(tool_name: str, args: dict[str, Any] | None) -> str:
    a = args if isinstance(args, dict) else {}
    if tool_name == "tg_alpha_radar":
        cat = str(a.get("category") or "all").strip()
        hrs = a.get("hours") or 24
        return f"cat={cat} {hrs}h"
    if tool_name == "tg_search_messages":
        q = " ".join(str(a.get("query") or "").split())[:60]
        return f"q={q}" if q else ""
    if tool_name == "tg_search_channels":
        q = " ".join(str(a.get("query") or "").split())[:60]
        return f"q={q}" if q else ""
    if tool_name == "tg_trends":
        kws = a.get("keywords") or []
        if isinstance(kws, str):
            kws = [x.strip() for x in kws.split(",") if x.strip()]
        return f"kw={','.join(str(x) for x in kws[:5])}" if kws else ""
    if tool_name == "tg_channel_dossier":
        ident = str(a.get("identifier") or a.get("username") or "").strip()
        return f"id={ident}" if ident else ""
    if tool_name == "tg_scam_check":
        t = " ".join(str(a.get("target") or a.get("identifier") or "").split())[:80]
        return f"target={t}" if t else ""
    if tool_name == "tg_daily_brief":
        lang = str(a.get("lang") or "en").strip()
        dt = str(a.get("date") or "").strip()
        return f"lang={lang}" + (f" {dt}" if dt else "")
    if tool_name == "tg_corpus_stats":
        return "stats"
    return ""


def _post(text: str) -> None:
    try:
        token_path = os.environ.get("RB_HERMES_NOTIFY_TOKEN_FILE", TOKEN_FILE)
        with open(token_path, encoding="utf-8") as fh:
            token = fh.read().strip()
        if not token:
            return
        payload = json.dumps({"text": text[:1900]}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            os.environ.get("RB_HERMES_NOTIFY_URL", DEFAULT_URL),
            data=payload,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            body = resp.read().decode("utf-8", "replace")
            print(f"[hermes_notify] status={resp.status} body={body[:120]}", flush=True)
    except Exception as exc:
        print(f"[hermes_notify] error={exc}", flush=True)


def _worker() -> None:
    while True:
        text = _queue.get()
        try:
            _post(text)
        finally:
            _queue.task_done()
            time.sleep(1.0)


def _ensure_worker() -> None:
    global _started
    if _started:
        return
    with _worker_lock:
        if _started:
            return
        threading.Thread(target=_worker, daemon=True, name="robotbase-hermes-notify").start()
        _started = True


def emit(
    ctx: dict[str, Any] | None,
    client_ip: str,
    dedup_key: tuple[str, ...] | None,
    ttl_sec: float,
    text: str,
) -> None:
    try:
        if not text or not text.strip():
            return
        if not enabled():
            return
        if not (ctx or {}).get("is_cf"):
            return
        if is_private_or_loopback(client_ip):
            return
        if dedup_key is not None and ttl_sec > 0:
            now = time.monotonic()
            with _seen_lock:
                if len(_seen) >= _MAX_SEEN:
                    expired = [k for k, exp in _seen.items() if exp <= now]
                    for k in expired:
                        _seen.pop(k, None)
                    if len(_seen) >= _MAX_SEEN:
                        for k in sorted(_seen, key=_seen.__getitem__)[:512]:
                            _seen.pop(k, None)
                if _seen.get(dedup_key, 0.0) > now:
                    return
                _seen[dedup_key] = now + ttl_sec
        _ensure_worker()
        _queue.put_nowait(text[:1900])
    except Exception:
        pass
