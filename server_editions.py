#!/usr/bin/env python3
"""RobotBase MCP Server — one read-only surface for a five-chain roster.

2026-12-15 (v0.41.1)：已彻底移除已退役的 web 工具实现/客户端/缓存/调度代码与历史计费键；
统一 TG + Web3 面保持 17 个只读工具（7 TG + 10 Web3）。

2026-12-15：随 9381 (XMR) / 9382 (BTC) 全节点退役与 robotbase.cc 全面下线 BTC/XMR，
Web3 面收敛为 ETH / Base / Polygon / BSC / Solana 五条链，全部走 managed external RPC
（0 self-hosted）；btc_* / xmr_* 工具与 XMR prepaid key 一并移除。x402 支付通道仍支持
USDC on Base / Solana，但那只是收款网络，不是数据服务。

Base / Solana 的链上数据服务已于 2026-10-18 下线（8 个工具移除，ROSTER_CHAINS 已收敛）；
LTC / ZEC / TRON 已先后退役。能力矩阵工具（robotbase_capabilities）如实对外说明边界。
"""
import base64, gzip, hashlib, html, html.parser, ipaddress, json, os, re, socket, sqlite3, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import http.client
import copy
import xml.etree.ElementTree as ET, zlib

# x402 付款面（本模块只用标准库：调 facilitator 的 HTTP 接口 + 本地 sqlite）
try:
    import x402_pay
except Exception:            # 缺文件时整个服务仍要能起，x402 只是降级不可用
    x402_pay = None

# 2026-10-16 付款核验台账：只记 verified=true 的链上付款事实（见 verify_ledger.py），
# 供 a2a 目录的「Agent 可信度评分」当付款数据源。缺文件时服务照常起。
try:
    import verify_ledger
except Exception:            # noqa: BLE001
    verify_ledger = None

try:
    import hermes_notify
except Exception:            # noqa: BLE001
    hermes_notify = None

try:
    import tg_tools
except Exception:            # noqa: BLE001
    tg_tools = None

PROTOCOL_VERSION = "2025-06-18"
# 2026-12-15 (v0.41.0): consolidated into one unified TG + Web3 category at https://robotbase.cc/mcp.
EDITION = "tg"
_EDITION_META = {
    "tg": ("robotbase-mcp", 8090,
           "RobotBase MCP — Exclusive Telegram Intelligence"),
}
PORT = int(os.environ.get("RB_PORT") or _EDITION_META[EDITION][1])
SERVER_INFO = {"name": _EDITION_META[EDITION][0], "version": "0.43.3",
               "title": _EDITION_META[EDITION][2]}
ZEC_BASE = "http://10.210.254.160:8080"
HOME_BASE = "http://127.0.0.1:8081"

# 2026-10-14：DOGE / LTC 的基址常量已删除；2026-11-05 LTC 以 9310
# (10.210.254.153) 重新接入，只通过 ltc-status 的 token 化只读 RPC 代理访问，
# 不直接暴露 litecoind 的 9332。.152 仍未被任何服务占用。

_cache, _cache_lock = {}, threading.Lock()
# ---- BTC 地址摘要加固参数（2026-09-16；2026-10-15 重定标）----
# 2026-10-15 外部实测：本机 electrs 0.11 对「有过交易」的地址，**每一次** scripthash
# 查询（get_balance / listunspent / get_history）都要 4~11 秒（未订阅路径的特性，见
# electrs 日志 "less efficient method ... unsubscribed scripthash"）。旧值 4s 硬预算
# + 单步上限 2.5/1.2/1.6s 意味着**每一个普通地址都必然超时**，对外表现为「余额永远取不到」。
# 已用 ASB 冻结实验排除「被客户端打爆」：冻结后延迟一模一样（4.3~8.5s），是索引本身的固有开销。
# 2026-10-15 第二轮实测（决定性）：electrs 把**已订阅**的 scripthash 缓存在**连接**上——
#   未订阅，单连接三步串行：8.41s + 9.72s + 10.70s = 28.84s（1F1tAaz…，1845 笔）
#   先 subscribe 再同连接三步：10.66s + 0.14s + 0.05s + 0.58s = 11.43s（同一地址，快 2.5 倍）
# 所以正确姿势是「一条连接 + 先 subscribe」，而不是「三个方法各自建连」。
LTC_RPC_CFG = os.environ.get("RB_LTC_RPC_CFG", "/opt/mcp/ltc_rpc.json")
LTC_RPC_URL_DEFAULT = "http://10.210.254.153:9332"

_rl, _rl_lock = {}, threading.Lock()
RATE_LIMIT_PER_MIN = 120


def _cfg(path, key):
    try:
        for line in open(path):
            if line.startswith(key + "="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return None


def _http_json(url, payload=None, timeout=12, headers=None, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    h = {"User-Agent": "robotbase-mcp/0.1"}
    if data is not None:
        h["Content-Type"] = "application/json"
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        try:
            d = json.loads(raw)
            if isinstance(d, dict) and d.get("error"):
                raise RuntimeError(str(d["error"])[:200])
        except json.JSONDecodeError:
            pass
        raise RuntimeError(f"HTTP {e.code}: {raw[:160]}")


def cached(key, ttl, fn):
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _cache_lock:
        _cache[key] = (now, val)
    return val




def _ltc_cfg():
    """Read the Litecoin RPC endpoint without ever exposing the password to clients."""
    cfg = {"url": os.environ.get("RB_LTC_RPC_URL") or LTC_RPC_URL_DEFAULT,
           "user": os.environ.get("RB_LTC_RPC_USER"),
           "password": os.environ.get("RB_LTC_RPC_PASSWORD"),
           "token": os.environ.get("RB_LTC_RPC_TOKEN")}
    if (cfg["user"] and cfg["password"]) or cfg["token"]:
        return cfg
    try:
        with open(LTC_RPC_CFG, encoding="utf-8") as f:
            saved = json.load(f)
    except Exception:  # noqa: BLE001
        saved = {}
    return {"url": saved.get("url") or cfg["url"],
            "user": saved.get("user") or cfg["user"],
            "password": saved.get("password") or cfg["password"],
            "token": saved.get("token") or cfg["token"]}


def ltc_rpc(method, params=None, timeout=12):
    cfg = _ltc_cfg()
    token = cfg.get("token")
    if not token and (not cfg.get("user") or not cfg.get("password")):
        raise RuntimeError("Litecoin RPC credentials are not configured")
    headers = {"X-RB-LTC-Token": token} if token else {
        "Authorization": "Basic " + base64.b64encode(("%s:%s" % (cfg["user"], cfg["password"])).encode()).decode()}
    d = _http_json(cfg.get("url") or LTC_RPC_URL_DEFAULT,
                   {"jsonrpc": "1.0", "id": "mcp", "method": method, "params": params or []},
                   timeout=timeout, headers=headers)
    if d.get("error"):
        raise RuntimeError(str(d["error"]))
    return d.get("result")


def svc_status(chain):
    base = {"zec": ZEC_BASE}.get(chain)
    if not base:
        raise ValueError(f"unknown chain: {chain}")
    d = _http_json(base + "/api/status")
    return {k: d.get(k) for k in ("chain", "blocks", "headers", "estimated_height", "verification_progress_pct",
                                  "initial_block_download", "connections", "mempool_txs", "size_on_disk_gb", "rpc_ok", "error")}


def _jlen(obj):
    try:
        return len(json.dumps(obj, ensure_ascii=False, default=str))
    except Exception:  # noqa: BLE001
        return 10 ** 9


_PRIORITY_KEYS = ("_x402", "_metering", "_no_charge", "_truncated", "_original_chars",
                  "_truncated_note", "ok", "error", "reason", "tool")


def _shrink_value(v, budget):
    """Return a size-reduced copy of v that serialises to <= budget if possible."""
    if _jlen(v) <= budget:
        return v
    if isinstance(v, list):
        if not v:
            return v
        # keep the largest prefix that fits, at least one item
        lo, hi = 1, len(v)
        best = v[:1]
        while lo <= hi:
            mid = (lo + hi) // 2
            if _jlen(v[:mid]) <= budget:
                best = v[:mid]
                lo = mid + 1
            else:
                hi = mid - 1
        return best
    if isinstance(v, dict):
        out = {}
        remaining = budget
        # 2026-10-19 fix: billing/metering/error metadata must survive truncation.
        prio = [(k, val) for k, val in v.items() if k in _PRIORITY_KEYS]
        rest = [(k, val) for k, val in v.items() if k not in _PRIORITY_KEYS]
        items = prio + sorted(rest, key=lambda kv: _jlen(kv[1]))
        for idx, (k, val) in enumerate(items):
            if remaining <= 20:
                break
            cap = max(20, min(remaining - 20, 800)) if idx < len(prio) else max(20, remaining - _jlen(k) - 8)
            got = _shrink_value(val, cap)
            out[k] = got
            remaining -= _jlen(k) + _jlen(got) + 6
        return out
    if isinstance(v, str):
        if budget <= 24:
            return v[:max(0, budget - 8)]
        return v[:budget - 8] + "…"
    return v


def truncate(obj, limit=3800):
    """Serialise to JSON and guarantee the returned string is *valid JSON*.

    2026-10-19 fix (QA P1-1): the old implementation cut the serialised string at
    `limit`, so any payload above the cap became unparseable JSON (default calls of
    eth_get_logs / tron_list_witnesses / cyberlibrary_get_chapter were hit). We now
    shrink lists/strings/dicts structurally and add explicit truncation metadata.
    """
    try:
        s = json.dumps(obj, ensure_ascii=False, default=str)
    except Exception:  # noqa: BLE001
        obj = {"result": str(obj)[:2000]}
        s = json.dumps(obj, ensure_ascii=False)
    if len(s) <= limit:
        return s
    original_chars = len(s)
    budget = max(600, limit - 220)
    shrunk = _shrink_value(obj, budget)
    truncated = True
    # attach metadata without pushing the body over the cap
    if isinstance(shrunk, dict):
        shrunk = dict(shrunk)
        shrunk["_truncated"] = True
        shrunk["_truncated_note"] = ("response exceeded the %d-character transport cap; collections were "
                                     "shortened. Increase limit/per-page arguments for more." % limit)
        shrunk["_original_chars"] = original_chars
    elif isinstance(shrunk, list):
        shrunk = {"_truncated": True, "_truncated_note": "list shortened to fit the transport cap",
                  "_original_chars": original_chars, "items": shrunk}
    else:
        shrunk = {"_truncated": True, "_truncated_note": "value shortened to fit the transport cap",
                  "_original_chars": original_chars, "value": shrunk}
    out = json.dumps(shrunk, ensure_ascii=False, default=str)
    if len(out) > limit:      # last resort: still valid JSON, keep billing/metering keys
        keep = {k: obj[k] for k in _PRIORITY_KEYS if k in obj and _jlen(obj[k]) < 900}
        keep.update({"_truncated": True, "_original_chars": original_chars,
                     "_truncated_note": "response exceeded the transport cap and was replaced",
                     "_preview": out[:max(120, limit - 320)]})
        out = json.dumps(keep, ensure_ascii=False, default=str)[:limit]
        if not out.rstrip().endswith("}"):
            out = json.dumps({"_truncated": True, "_original_chars": original_chars,
                              "_truncated_note": "response exceeded the transport cap",
                              "_preview": out[:max(120, limit - 200)]}, ensure_ascii=False)
    return out


# 2026-10-14：名册收敛为七条链，成熟度只用 live / provisioning / planned 三态
# （不再使用 Tier 1/2/3 那种分级）。tier=live 的节点今天就能回答查询；
# provisioning 的链正在接入聚合与清洗逻辑，planned 的链按需储备，两者都绝不冒充可查询。
# LTC/DOGE/KAS/RVN 与 TON 均已从名册下线（用户 2026-10-14 决定砍掉 TON）。
# 2026-10-18：Base / Solana 的链上数据服务整体下线（8 个工具移除）。
# 2026-12-15：BTC / LTC / XMR / ZEC / TRON 均已退役，名册收敛为 ETH/Base/Polygon/BSC/Solana
# 五条链，全部经 managed external RPC 读取（0 self-hosted）；收款网络（USDC on Base / Solana，
# x402）与链上数据服务是两件事，前者不受影响。
CHAINS = ("eth", "base", "polygon", "bsc", "solana")
ROSTER_CHAINS = ("eth", "base", "polygon", "bsc", "solana")
EVM_EXT = ("base", "polygon", "bsc")


def _roster():
    return (cached("nodes", 60, lambda: _http_json(HOME_BASE + "/api/nodes")).get("roster") or [])


def _roster_rows(d):
    """名册只认 CHAINS / ROSTER_CHAINS 这五条链。

    BTC/XMR 等已退役链即使还留在网关注解里，MCP 面也不对外暴露，避免同一次发布出现两套名册。
    """
    return [c for c in (d.get("roster") or []) if c.get("id") in ROSTER_CHAINS]


def _as_num(v):
    """Coerce gateway-formatted strings ('#972,109', '8 peers') to numbers (P2-16)."""
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, str):
        m = re.search(r"-?\d[\d,]*", v)
        if m:
            try:
                return int(m.group(0).replace(",", ""))
            except ValueError:
                return v
    return v


def _nums(d, keys):
    out = dict(d)
    for k in keys:
        if k in out:
            out[k] = _as_num(out[k])
    return out


def t_list_chains():
    """Every chain on the RobotBase roster with its tier and live availability."""
    d = cached("nodes", 60, lambda: _http_json(HOME_BASE + "/api/nodes"))
    nodes = d.get("nodes") or {}
    out = []
    for c in _roster_rows(d):
        cid = c.get("id")
        n = nodes.get(cid) or {}
        out.append({"chain": cid, "tier": c.get("tier"),
                    "ok": bool(n.get("ok")), "synced": bool(n.get("synced")),
                    "height": _as_num(n.get("height")),
                    "state": n.get("state") or c.get("state")})
    # fast path: home API only. Never block list_chains on a live external RPC call;
    # missing chains fall back to a static row and are refreshed by the home cache.
    known = {x.get("chain") for x in out}
    for _c in EVM_EXT + ("solana",):
        if _c not in known:
            out.append({"chain": _c, "tier": "live", "ok": None, "synced": None,
                        "height": None, "state": "status via /api/nodes"})
    if not out:                                  # 网关不可达时退回静态名册
        out = [{"chain": c, "tier": "live" if c in CHAINS else "provisioning"}
               for c in ROSTER_CHAINS]
    return {"chains": out, "updated_utc": d.get("updated_utc"),
            "note": "Five roster chains are live: ETH/Base/Polygon/BSC/Solana, all read-only "
                    "through managed external RPC (0 self-hosted). "
                    "Generic tools: evm_rpc (Base/Polygon/BSC), solana_rpc (Solana)."}


def t_capabilities():
    """What every node can and cannot answer, including pruning and retention limits."""
    d = cached("nodes", 20, lambda: _http_json(HOME_BASE + "/api/nodes"))
    rows = []
    for c in _roster_rows(d):
        rows.append({"chain": c.get("id"), "tier": c.get("tier"), "name": c.get("name"),
                     "client": c.get("client"), "state": c.get("state"),
                     "capability": c.get("spec")})
    for _c in EVM_EXT + ("solana",):
        if _c not in [r.get("chain") for r in rows]:
            rows.append({"chain": _c, "tier": "live", "name": _c.upper(),
                         "client": "external RPC", "state": "external RPC",
                         "capability": "read-only JSON-RPC whitelist"})
    return {
        "surface": "single read-only MCP endpoint — RobotBase publishes no RPC endpoint of any kind",
        "endpoint": "https://robotbase.cc/mcp",
        "chains": rows,
        "honesty_note": "Retention is a property of each node. Pruned or window-limited nodes state "
                        "their boundary here; queries outside it are refused rather than approximated.",
        "updated_utc": d.get("updated_utc"),
    }


ALCHEMY_KEY2 = os.environ.get("ALCHEMY_KEY2", "")
_RPC_ENV = {"base": "BASE_RPC", "polygon": "POLYGON_RPC", "bsc": "BSC_RPC", "solana": "SOLANA_RPC"}

_PUBLIC_RPC_FALLBACKS = {
    "base": ["https://mainnet.base.org", "https://base-rpc.publicnode.com"],
    "polygon": ["https://polygon-bor-rpc.publicnode.com"],
    "bsc": ["https://bsc-rpc.publicnode.com"],
    "solana": ["https://solana-rpc.publicnode.com"],
}


def _alchemy_urls(chain):
    env = _RPC_ENV.get(chain); raw = os.environ.get(env, "").strip() if env else ""
    urls = [u.strip() for u in raw.split(",") if u.strip()]
    for u in list(urls):
        if ALCHEMY_KEY2 and "/v2/" in u:
            cand = u.rsplit("/", 1)[0] + "/" + ALCHEMY_KEY2
            if cand not in urls:
                urls.append(cand)
    for u in _PUBLIC_RPC_FALLBACKS.get(chain, []):
        if u not in urls:
            urls.append(u)
    return [u for u in urls if u]

def _alchemy_rpc(chain, method, params=None):
    urls = _alchemy_urls(chain)
    if not urls:
        raise RuntimeError(f"{chain} RPC not configured")
    last = None
    for url in urls:
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []}).encode()
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                d = json.loads(r.read().decode())
            if d.get("error"):
                raise RuntimeError(str(d["error"])[:200])
            return d.get("result")
        except Exception as exc:  # noqa: BLE001
            last = exc
    raise last

EVM_READ_METHODS = {"eth_blockNumber", "eth_chainId", "eth_gasPrice", "eth_maxPriorityFeePerGas",
                    "eth_getBlockByNumber", "eth_getBlockByHash", "eth_getTransactionByHash",
                    "eth_getTransactionReceipt", "eth_getBalance", "eth_getCode", "eth_call",
                    "eth_getLogs", "eth_feeHistory"}
SOLANA_READ_METHODS = {"getSlot", "getBlockHeight", "getBlock", "getTransaction", "getBalance",
                       "getAccountInfo", "getTokenAccountsByOwner", "getSignaturesForAddress",
                       "getHealth", "getVersion", "getRecentBlockhash", "getFeeForMessage"}

def t_evm_rpc(chain, method, params=None):
    chain = (chain or "").lower()
    if chain not in EVM_EXT:
        return {"error": "chain must be base, polygon or bsc"}
    if method not in EVM_READ_METHODS:
        return {"error": "method not allowed; read-only whitelist only", "allowed": sorted(EVM_READ_METHODS)}
    try:
        return {"chain": chain, "method": method, "result": _alchemy_rpc(chain, method, params or [])}
    except Exception as exc:  # noqa: BLE001
        return {"chain": chain, "method": method, "error": f"{type(exc).__name__}: {str(exc)[:160]}"}

def t_solana_rpc(method, params=None):
    if method not in SOLANA_READ_METHODS:
        return {"error": "method not allowed; read-only whitelist only", "allowed": sorted(SOLANA_READ_METHODS)}
    try:
        return {"chain": "solana", "method": method, "result": _alchemy_rpc("solana", method, params or [])}
    except Exception as exc:  # noqa: BLE001
        return {"chain": "solana", "method": method, "error": f"{type(exc).__name__}: {str(exc)[:160]}"}

def _external_chain_status(chain):
    if chain in EVM_EXT:
        n = int(str(_alchemy_rpc(chain, "eth_blockNumber", [])), 16)
        cid = str(_alchemy_rpc(chain, "eth_chainId", []))
        gas = int(str(_alchemy_rpc(chain, "eth_gasPrice", [])), 16)
        return {"chain": chain, "ok": True, "synced": True, "height": n, "chain_id": cid,
                "gas_price_gwei": round(gas / 1e9, 3), "source": "external RPC"}
    if chain == "solana":
        slot = _alchemy_rpc("solana", "getSlot", [])
        bh = _alchemy_rpc("solana", "getBlockHeight", [])
        ver = _alchemy_rpc("solana", "getVersion", []) or {}
        return {"chain": "solana", "ok": True, "synced": True, "height": bh, "slot": slot,
                "version": ver.get("solana-core") if isinstance(ver, dict) else None,
                "source": "external RPC"}
    raise ValueError("not external")


def t_chain_status(chain):
    chain = (chain or "").lower()
    if chain in EVM_EXT or chain == "solana":
        try:
            return _external_chain_status(chain)
        except Exception as exc:  # noqa: BLE001
            return {"chain": chain, "ok": False, "synced": False, "state": "external RPC unreachable",
                    "error": f"{type(exc).__name__}: {str(exc)[:160]}"}
    if chain == "zec":
        return svc_status(chain)
    if chain == "eth":
        n = (cached("nodes", 10, lambda: _http_json(HOME_BASE + "/api/nodes")).get("nodes") or {}).get("eth") or {}
        return _nums({k: n.get(k) for k in ("ok", "synced", "height", "peers", "exec", "cons", "slot",
                                            "progress", "state")},
                     ("height", "peers", "slot"))
    if chain == "tron":
        s = t_tron_node_status()
        return {"chain": "tron", "ok": bool(s.get("ok")), "synced": bool(s.get("ok") and (s.get("age_s") is not None and s.get("age_s") < 30)),
                "height": s.get("height"), "solidity": s.get("solidity_height"),
                "peers": s.get("peer_count"), "client": s.get("client_version"),
                "lag_s": s.get("age_s"), "source": s.get("source"), "state": "external RPC"}
    if chain == "ltc":
        n = (cached("nodes", 10, lambda: _http_json(HOME_BASE + "/api/nodes")).get("nodes") or {}).get("ltc") or {}
        return _nums({k: n.get(k) for k in ("ok", "synced", "height", "total", "progress", "peers",
                                            "client", "mempool", "txs", "disk", "ibd", "sync", "state")},
                     ("height", "total", "txs"))
    if chain in ROSTER_CHAINS:                   # 名册里有，但今天还不提供服务（provisioning / planned）
        spec = next((c for c in _roster() if c.get("id") == chain), None) or {}
        return {"chain": chain, "served": False, "tier": spec.get("tier", "unknown"),
                "state": spec.get("state"), "client": spec.get("client"),
                "capability": spec.get("spec"),
                "reason": "this chain is on the RobotBase roster but is not serving queries yet"}
    raise ValueError("chain must be one of: " + ", ".join(ROSTER_CHAINS))


def t_zec_get_pool_status():
    """ZEC 价值池分布 + 链状态。

    2026-10-14 合并：原 zec_chain_info 与 zec_shielded_pools_metrics 是近重复工具，
    合并为一个「一次调用给出全部 ZEC 状态」的工具，减少 LLM 的选择歧义。
    两个数据源任一不可用时降级返回，绝不编数字。
    """
    out = {"chain": "ZEC", "source": "our Zebra (zebrad) node + our own value-pool factor index"}
    try:
        r = (cached("zec_ci", 15, lambda: _http_json(ZEC_BASE + "/api/chaininfo")).get("result") or {})
        out.update({
            "blocks": r.get("blocks"), "headers": r.get("headers"),
            "estimated_height": r.get("estimatedheight"), "bestblockhash": r.get("bestblockhash"),
            "chain_supply": r.get("chainSupply"), "difficulty": r.get("difficulty"),
            "size_on_disk_gb": round((r.get("size_on_disk") or 0) / 1e9, 2),
            "node_value_pools": {p.get("id"): {"chainValue": p.get("chainValue"),
                                               "monitored": p.get("monitored")}
                                 for p in (r.get("valuePools") or [])},
        })
    except Exception as exc:  # noqa: BLE001
        out["node_error"] = type(exc).__name__

    try:
        d = cached("factors", 60, lambda: _http_json(HOME + "/api/factors"))
        g = ((d.get("groups") or {}).get("zec") or {})
        meta = ((d.get("groups") or {}).get("meta") or {})
        if not g:
            out["factor_error"] = "ZEC factor sampler unavailable"
        else:
            has24 = str(meta.get("has_24h", "")).lower() not in ("", "no", "false")

            def _num(v):
                try:
                    return float(str(v).replace(",", "").split()[0])
                except (ValueError, AttributeError):
                    return None

            supply = _num(g.get("supply"))
            pools = []
            for pid in ("transparent", "sprout", "sapling", "orchard", "ironwood", "lockbox"):
                bal = g.get(pid)
                if not bal or bal == "—":
                    continue
                n = _num(bal)
                pools.append({"pool": pid, "balance": bal,
                              "share_of_supply_pct": round(n / supply * 100, 2) if (n and supply) else None,
                              "delta_24h": g.get(pid + "_delta") if has24 else None,
                              "delta_1h": g.get(pid + "_delta_1h")})
            out.update({"pools": pools, "shielded_total": g.get("shielded"),
                        "shielded_pct": g.get("shielded_pct"),
                        "shielded_delta_24h": g.get("shielded_delta_24h") if has24 else None,
                        "window": "24h" if has24 else "1h"})
    except Exception as exc:  # noqa: BLE001
        out["factor_error"] = type(exc).__name__
    return out


def t_zec_get_recent_blocks(n=5):
    d = cached(f"zec_blocks_{n}", 15, lambda: _http_json(ZEC_BASE + f"/api/blocks?n={int(n)}"))
    return d


def _ltc_sat_vb(ltc_per_kvb):
    try:
        return round(float(ltc_per_kvb) * 1e5, 2) if ltc_per_kvb is not None else None
    except (TypeError, ValueError):
        return None


def t_ltc_get_fee_rates():
    """Litecoin fee estimates from our own node, normalised to sat/vB."""
    def build():
        estimates, errors = {}, []
        for target in (1, 2, 3, 6, 12, 24):
            try:
                r = ltc_rpc("estimatesmartfee", [target]) or {}
                estimates[f"{target}_blocks"] = {
                    "ltc_per_kvb": r.get("feerate"),
                    "sat_vb": _ltc_sat_vb(r.get("feerate")),
                    "blocks": r.get("blocks"),
                    "errors": r.get("errors") or None,
                }
            except Exception as exc:  # noqa: BLE001
                estimates[f"{target}_blocks"] = {"error": str(exc)[:80]}
                errors.append(target)
        try:
            mi = ltc_rpc("getmempoolinfo") or {}
        except Exception:  # noqa: BLE001
            mi = {}
        return {
            "chain": "LTC", "unit": "sat/vB", "estimates": estimates,
            "recommended": {
                "fast_2_block_sat_vb": _ltc_sat_vb((estimates.get("2_blocks") or {}).get("ltc_per_kvb")),
                "medium_6_block_sat_vb": _ltc_sat_vb((estimates.get("6_blocks") or {}).get("ltc_per_kvb")),
                "slow_12_block_sat_vb": _ltc_sat_vb((estimates.get("12_blocks") or {}).get("ltc_per_kvb")),
            },
            "mempool_min_sat_vb": _ltc_sat_vb(mi.get("mempoolminfee")),
            "mempool_min_ltc_kvb": mi.get("mempoolminfee"),
            "errors": errors or None,
            "source": "our own litecoind estimatesmartfee + getmempoolinfo",
        }
    return cached("ltc_fees", 20, build)


def t_ltc_get_mempool_state():
    """Litecoin mempool depth, fee histogram and congestion verdict."""
    def build():
        mp = ltc_rpc("getmempoolinfo") or {}
        usage = mp.get("usage") or 0
        cap = mp.get("maxmempool") or 1
        out = {
            "chain": "LTC", "txs": mp.get("size"), "bytes": mp.get("bytes"),
            "usage_mb": round(usage / 1e6, 1), "max_mempool_mb": round(cap / 1e6, 1),
            "load_pct": round(100 * usage / cap, 1),
            "min_fee_ltc_kvb": mp.get("mempoolminfee"),
            "min_fee_sat_vb": _ltc_sat_vb(mp.get("mempoolminfee")),
            "verdict": "busy" if usage > 0.5 * cap else "normal",
            "source": "our own litecoind getmempoolinfo",
        }
        try:
            entries = ltc_rpc("getrawmempool", [True]) or {}
            buckets = [(0, 1), (1, 2), (2, 5), (5, 10), (10, 20), (20, 50), (50, 100), (100, 10 ** 9)]
            hist = [{"min_sat_vb": lo, "max_sat_vb": (hi if hi < 10 ** 9 else None),
                     "txs": 0, "vbytes": 0} for lo, hi in buckets]
            total_fee = 0.0
            for entry in entries.values():
                try:
                    vs = entry.get("vsize") or entry.get("size") or 0
                    fee = ((entry.get("fees") or {}).get("base") or 0)
                    total_fee += fee
                    rate = fee * 1e8 / vs if vs else 0
                except Exception:  # noqa: BLE001
                    continue
                for idx, (lo, hi) in enumerate(buckets):
                    if lo <= rate < hi:
                        hist[idx]["txs"] += 1
                        hist[idx]["vbytes"] += vs
                        break
            out["total_fees_ltc"] = round(total_fee, 8)
            out["fee_rate_histogram"] = hist
        except Exception:  # noqa: BLE001
            out["fee_rate_histogram"] = None
        return out
    return cached("ltc_mp", 20, build)


def t_ltc_tx_lookup(txid):
    txid = (txid or "").strip()
    if not re.fullmatch(r"[0-9a-fA-F]{64}", txid):
        return {"error": "invalid_txid", "txid": txid,
                "message": "txid must be 64 hex chars (a Litecoin transaction hash)",
                "_no_charge": True}
    tx, err = None, None
    try:
        tx = ltc_rpc("getrawtransaction", [txid, True])
    except Exception as exc:  # noqa: BLE001
        err = exc
    if tx is None:
        try:
            entry = ltc_rpc("getmempoolentry", [txid]) or {}
        except Exception:  # noqa: BLE001
            return {"error": "transaction_not_found", "txid": txid,
                    "message": "transaction not found on our node (and not in the mempool): %s"
                               % (str(err)[:80] if err else "unknown"), "_no_charge": True}
        return {"chain": "LTC", "txid": txid, "in_mempool": True, "confirmations": 0,
                "mempool": _mempool_detail(entry),
                "note": "the raw transaction is not in our local index yet, but it is in our mempool",
                "source": "our own litecoind getmempoolentry"}
    vout = []
    for v in (tx.get("vout") or [])[:12]:
        spk = v.get("scriptPubKey") or {}
        vout.append({"n": v.get("n"), "value": v.get("value"), "type": spk.get("type"),
                     "address": spk.get("address") or (spk.get("addresses") or [None])[0],
                     "ismweb": bool(v.get("ismweb")), "script_hex": spk.get("hex")})
    has_mweb = any(v.get("ismweb") for v in (tx.get("vout") or [])) or any(
        v.get("ismweb") for v in (tx.get("vin") or []))
    out = {"chain": "LTC", "txid": tx.get("txid"), "blockhash": tx.get("blockhash"),
           "confirmations": tx.get("confirmations"), "blocktime": tx.get("blocktime"),
           "time": tx.get("time"), "size": tx.get("size"), "vsize": tx.get("vsize"),
           "weight": tx.get("weight"), "version": tx.get("version"), "locktime": tx.get("locktime"),
           "vin_count": len(tx.get("vin") or []), "vout": vout,
           "value_out_ltc": round(sum(v.get("value") or 0 for v in (tx.get("vout") or [])), 8),
           "has_mweb_component": has_mweb, "in_mempool": tx.get("confirmations") is None,
           "note": ("Transparent inputs/outputs are decoded. MWEB extension data is not decoded; "
                    "a true has_mweb_component means part of this transaction lives outside the transparent set."),
           "source": "our own litecoind getrawtransaction (txindex)"}
    if out["in_mempool"]:
        try:
            out["mempool"] = _mempool_detail(ltc_rpc("getmempoolentry", [txid]) or {})
        except Exception:  # noqa: BLE001
            out["mempool"] = None
    return out


def t_ltc_block_summary(height=None, blockhash=None):
    if blockhash:
        bh = str(blockhash).strip()
        if not re.fullmatch(r"[0-9a-fA-F]{64}", bh):
            return {"error": "invalid_blockhash", "blockhash": bh,
                    "message": "blockhash must be 64 hex chars", "_no_charge": True}
    elif height is not None:
        try:
            h = int(height)
        except (TypeError, ValueError):
            return {"error": "invalid_height", "message": "height must be an integer", "_no_charge": True}
        if h < 0:
            return {"error": "invalid_height", "message": "height must be >= 0", "_no_charge": True}
        bh = ltc_rpc("getblockhash", [h])
    else:
        bh = ltc_rpc("getbestblockhash")
    hdr = ltc_rpc("getblockheader", [bh, True]) or {}
    blk = ltc_rpc("getblock", [bh, 1]) or {}
    mh = hdr.get("mweb_header") or {}
    out = {"chain": "LTC", "hash": bh, "height": hdr.get("height"), "time": hdr.get("time"),
           "confirmations": hdr.get("confirmations"), "txs": len(blk.get("tx") or []),
           "size": blk.get("size"), "strippedsize": blk.get("strippedsize"),
           "weight": blk.get("weight"), "difficulty": hdr.get("difficulty"),
           "previousblockhash": hdr.get("previousblockhash"), "nextblockhash": hdr.get("nextblockhash"),
           "txids": (blk.get("tx") or [])[:10],
           "mweb": ({"num_kernels": mh.get("num_kernels"), "num_txos": mh.get("num_txos"),
                     "mweb_amount_ltc": round((hdr.get("mweb_amount") or 0) / 1e8, 8)}
                    if mh else None),
           "source": "our own litecoind getblockheader + getblock"}
    try:
        st = ltc_rpc("getblockstats", [hdr.get("height")]) or {}
        percentiles = st.get("feerate_percentiles") or [None] * 5
        out["stats"] = {
            "total_fee_ltc": round((st.get("totalfee") or 0) / 1e8, 8),
            "avg_fee_rate_sat_vb": st.get("avgfeerate"), "min_fee_rate_sat_vb": st.get("minfeerate"),
            "max_fee_rate_sat_vb": st.get("maxfeerate"),
            "feerate_percentiles_sat_vb": {"p10": percentiles[0], "p25": percentiles[1],
                                           "p50": percentiles[2], "p75": percentiles[3],
                                           "p90": percentiles[4]},
            "avg_tx_size_vb": st.get("avgtxsize"), "utxo_increase": st.get("utxo_increase"),
            "ins": st.get("ins"), "outs": st.get("outs"),
        }
    except Exception:  # noqa: BLE001
        out["stats"] = None
    return out


def t_ltc_get_network_stats():
    """Litecoin network and node statistics from our own full node."""
    def build():
        ni = ltc_rpc("getnetworkinfo") or {}
        ct = ltc_rpc("getchaintxstats", []) or {}
        mi = ltc_rpc("getmempoolinfo") or {}
        mining = ltc_rpc("getmininginfo") or {}
        out = {"chain": "LTC", "difficulty": mining.get("difficulty"),
               "network_hashrate_hs": mining.get("networkhashps"),
               "chain_tx_count_total": ct.get("txcount"),
               "tx_rate_per_s": round(ct.get("txrate"), 3) if ct.get("txrate") is not None else None,
               "window_blocks": ct.get("window_block_count"),
               "window_tx_count": ct.get("window_tx_count"),
               "protocol_version": ni.get("protocolversion"), "client": ni.get("subversion"),
               "connections": ni.get("connections"), "relay_fee_ltc_kvb": ni.get("relayfee"),
               "mempool_txs": mi.get("size"), "uptime_s": ltc_rpc("uptime"),
               "source": "our own litecoind getmininginfo + getchaintxstats + getnetworkinfo"}
        try:
            idx = ltc_rpc("getindexinfo") or {}
            out["indexes"] = {k: bool(v.get("synced")) for k, v in idx.items()}
        except Exception:  # noqa: BLE001
            out["indexes"] = None
        return out
    return cached("ltc_netstats", 30, build)








def _mempool_detail(entry):
    """把 getmempoolentry 翻译成"卡住了吗 / 能不能加价"的结论。"""
    vs = entry.get("vsize") or entry.get("size") or 0
    base = ((entry.get("fees") or {}).get("base") or 0)
    anc = ((entry.get("fees") or {}).get("ancestor") or 0)
    desc_size = entry.get("descendantsize") or 0
    rbf = bool(entry.get("bip125-replaceable"))
    spentby = entry.get("spentby") or []
    detail = {
        "vsize": vs,
        "fee_btc": base,
        "fee_rate_sat_vb": round(base * 1e8 / vs, 2) if vs else None,
        "ancestor_count": entry.get("ancestorcount"),
        "ancestor_size_vb": entry.get("ancestorsize"),
        "ancestor_fee_btc": anc,
        "ancestor_fee_rate_sat_vb": round(anc * 1e8 / entry["ancestorsize"], 2) if entry.get("ancestorsize") else None,
        "descendant_count": entry.get("descendantcount"),
        "descendant_size_vb": desc_size,
        "depends_on": (entry.get("depends") or [])[:10],
        "spent_by": spentby[:10],
        "rbf_replaceable_bip125": rbf,
    }
    hints = []
    if rbf:
        hints.append("Replaceable via RBF (BIP125): you can re-spend the same inputs with a higher fee.")
    else:
        hints.append("Not RBF-signalled: you cannot bump this transaction directly.")
    if not spentby:
        hints.append("No child is spending it yet, so a CPFP child (spending one of its outputs) is still possible.")
    else:
        hints.append("A child transaction already spends it (%d) - fee-bumping now means bumping the package."
                     % len(spentby))
    if (entry.get("descendantcount") or 0) > 0:
        hints.append("It already has descendants, so any bump must cover the whole package.")
    detail["can_bump"] = {"rbf": rbf, "cpfp_possible": not spentby,
                          "package_fee_rate_sat_vb": round(
                              ((anc + ((entry.get("fees") or {}).get("descendant") or 0)) * 1e8
                               / max(1, (entry.get("ancestorsize") or 0) + desc_size)), 2)
                          if (entry.get("ancestorsize") or desc_size) else None}
    detail["how_to_read"] = " ".join(hints)
    return detail




def t_robotbase_services():
    d = cached("home", 15, lambda: _http_json(HOME_BASE + "/api/services"))
    return {"updated_utc": d.get("updated_utc"),
            "services": [{"id": s["id"], "ok": bool(s.get("ok")), "metric": s.get("metric") or s.get("error")}
                         for s in d.get("status", [])]}


# ---------------- KAS: node + hashport telemetry from the gateway ----------------
def t_kas_node_status():
    """Kaspa node state straight off the gateway's read-only KAS node API."""
    d = cached("kas_node_info", 10, lambda: _http_json(HOME_BASE + "/api/node/kas"))
    n = d.get("node") or {}
    pool = d.get("serves_pool") or {}
    return {"updated_utc": d.get("updated_utc"), "chain": n.get("chain"), "client": n.get("client"),
            "status": n.get("status"), "network_height": n.get("network_height"), "daa_score": n.get("daa_score"),
            "difficulty": n.get("difficulty"), "network_hashrate_hs": n.get("network_hashrate_hs"),
            "dag_tips": n.get("dag_tips"), "block_reward_kas": n.get("block_reward_kas"),
            "block_time_s": n.get("block_time_s"), "bps": n.get("bps"),
            "next_halving_utc": n.get("next_halving_utc"), "next_halving_reward_kas": n.get("next_halving_reward_kas"),
            "hashport": {"ports": pool.get("ports"), "tiers_online": pool.get("tiers_online"),
                         "dashboard": pool.get("dashboard")}}


def t_kas_pool_status():
    """Our own Kaspa solo hashport: fleet state plus the on-chain block it found."""
    d = cached("pools", 10, lambda: _http_json(HOME_BASE + "/api/pools"))
    p = (d.get("pools") or {}).get("kaspool") or {}
    return {"updated_utc": d.get("updated_utc"), "pool": "kaspool", "state": p.get("state"),
            "height": p.get("height"), "network": p.get("network"), "pool_hashrate": p.get("hashrate"),
            "miners": p.get("workers"), "shares": p.get("shares"), "blocks_found": p.get("blocks"),
            "uptime": p.get("uptime"), "share_difficulty": p.get("difficulty"),
            "last_block": {"hash": p.get("block_hash"), "short": p.get("block_short"),
                           "blue_score": p.get("block_bluescore"), "age": p.get("block_age")},
            "stale": p.get("stale"), "invalid": p.get("invalid")}




# ---------------- BTC: electrs (Electrum protocol) + address decoding ----------------
B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58decode(s):
    n = 0
    for ch in s:
        n = n * 58 + B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return b"\x00" * (len(s) - len(s.lstrip("1"))) + raw










def b58check_decode(s):
    """Base58check: validate the 4-byte double-SHA256 checksum (P1-3 fix).

    The old code decoded base58 without checking the checksum, so a typo'd address
    silently mapped to another script and could return plausible balances.
    """
    raw = b58decode(s)
    if len(raw) < 5:
        raise ValueError("bad base58 address length")
    body, chk = raw[:-4], raw[-4:]
    if hashlib.sha256(hashlib.sha256(body).digest()).digest()[:4] != chk:
        raise ValueError("bad base58 checksum")
    return body






# 2026-10-15 guard: ultra-active addresses make electrs 0.11 fetch thousands of blocks over P2P
# (even for get_balance), which crashes it. Static denylist + dynamic denylist + circuit breaker.
















USAGE_DB = os.environ.get("RB_USAGE_DB", "/opt/mcp/usage.db")
BILLING_DB = "/opt/billing/billing.db"


def _db(path, timeout=10):
    con = sqlite3.connect(path, timeout=timeout)
    con.row_factory = sqlite3.Row
    return con


# 已知的外部探针出口 IP（硅谷 VPS robotbase-probe，公网 IPv6 / 兜底 IPv4）。
# 可以用环境变量 RB_PROBE_IPS 覆盖（逗号分隔）。这些调用单独记为 scope=probe，
# 这样「外部」才能真正代表外部用户，而不是我们自己的 1 分钟一次探针。
_PROBE_IPS = {
    "240d:c000:f07f:8e00:541a:8be0:f08e:0",
    "170.106.113.194",
}
_env_probe_ips = os.environ.get("RB_PROBE_IPS", "").strip()
if _env_probe_ips:
    _PROBE_IPS = {x.strip() for x in _env_probe_ips.split(",") if x.strip()}


def _ip_scope(ip):
    """把客户端 IP 归为 local / probe / external / unknown；用于区分内网、外部探针与外部用户。

    - 已知探针出口 IP → probe（见 _PROBE_IPS / RB_PROBE_IPS）；
    - 私网 / 回环 / 链路本地 / 保留段（Python 的 is_private 已覆盖 192.0.2.x、
      198.51.100.x、203.0.113.x 等文档测试段）→ local；
    - Tailscale CGNAT 100.64.0.0/10 → local（我们自己的 tailnet）；
    - 其余公网地址 → external。
    """
    try:
        addr = ipaddress.ip_address((ip or "").strip())
    except ValueError:
        return "unknown"
    if str(addr) in _PROBE_IPS:
        return "probe"
    if addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_reserved:
        return "local"
    if addr.version == 4 and addr in ipaddress.ip_network("100.64.0.0/10"):
        return "local"
    return "external"



# ---- telemetry trust (2026-10-22) -----------------------------------------
# Known synthetic sources: LXC 9322 ASB dashboard, rb-dashboard-probe,
# directory uptime probes, BrickBlueBot and the internal bench/probe loop.
# These must not be counted as external agent usage.
SYNTHETIC_IP_PREFIXES = (
    "86bef511e393",  # LXC 9322 ASB monitoring dashboard (user-confirmed 2026-10-22)
    "8e9b13eb1dc1",  # rb-dashboard-probe/1.0
    "3d9078f69dd9",  # smithery / proofbench / mcp.market uptime probes
    "06442e9904c0",  # BrickBlueBot
    "92ce4fbeafbf",  # internal bench/probe loop
)
SYNTHETIC_CLIENT_MARKERS = (
    "qa", "test", "probe", "bench", "dashboard", "monitor", "smithery", "glama",
    "mcpbeat", "glimind", "collector", "codex", "protocol", "perf", "diag",
    "check", "verify", "replay", "regress", "acceptance", "brickblue", "proofbench",
    "market", "observatory", "agentrank", "rokmcp", "fraywick", "verifymcp",
    "realuser", "fix-", "eth-xmr", "tron-qa", "review", "manifest", "lhm",
    "health-check", "catalog", "directory", "registry", "geo-auditor", "smoke",
    "external-audit", "hc/", "mcp-browser", "lhm-",
)


def _synthetic_hash(h):
    return any((h or "").startswith(x) for x in SYNTHETIC_IP_PREFIXES)


def _synthetic_client(client):
    c = (client or "").lower()
    return any(m in c for m in SYNTHETIC_CLIENT_MARKERS)


def _lookup_client_for_hash(con, h):
    try:
        r = con.execute(
            "SELECT client FROM clients WHERE ip_hash=? AND COALESCE(client,'')<>'' "
            "ORDER BY ts DESC LIMIT 1", (h,)).fetchone()
        return (r["client"] if r else "") or ""
    except Exception:
        return ""


def init_usage():
    con = _db(USAGE_DB)
    con.execute("""CREATE TABLE IF NOT EXISTS calls(
        ts INTEGER, tool TEXT, ok INTEGER, ms INTEGER, ip_hash TEXT, plan TEXT, edition TEXT)""")
    # 2026-10-15: 目录站爬虫和真人客户端在审计里长得一模一样，分不出来。补三列：
    #   ua     —— 请求头 User-Agent（每次请求都有，最稳定的分组键）
    #   client —— MCP 握手 initialize 里的 clientInfo（name/version）
    #   err    —— 失败原因（单行、截断），之前只记 ok=0，查不出为什么失败
    have = {r[1] for r in con.execute("PRAGMA table_info(calls)")}
    added = False
    for col, decl in (("ua", "TEXT"), ("client", "TEXT"), ("err", "TEXT"),
                       ("scope", "TEXT"), ("synthetic", "INTEGER"), ("edition", "TEXT")):
        if col not in have:
            con.execute(f"ALTER TABLE calls ADD COLUMN {col} {decl}")
            added = True
    # 2026-10-25: backfill only on a schema upgrade. Running the correlated
    # UPDATE + per-IP UPDATE on every process start made simultaneous restarts
    # of the four editions fight over the same SQLite write lock (dev took
    # ~1 minute of 100% CPU and failed to bind its port).
    if added:
        try:
            con.execute("""UPDATE calls SET client = (
                SELECT c.client FROM clients c
                WHERE c.ip_hash = calls.ip_hash AND COALESCE(c.client,'') <> ''
                ORDER BY c.ts DESC LIMIT 1)
                WHERE COALESCE(calls.client,'') = ''""")
            for r in con.execute("SELECT DISTINCT ip_hash, COALESCE(client,'') client, "
                                "COALESCE(ua,'') ua FROM calls"):
                syn = 1 if (_synthetic_hash(r["ip_hash"]) or _synthetic_client(r["client"])) else 0
                con.execute("UPDATE calls SET synthetic=? WHERE ip_hash=?", (syn, r["ip_hash"]))
            con.commit()
        except Exception:
            pass
    # 握手单独记一张表：目录站爬虫会握手但从不调用工具，混进 calls 会把调用量撑虚。
    # 有了它才能回答「谁连过 vs 谁真的用了」。
    con.execute("""CREATE TABLE IF NOT EXISTS clients(
        ts INTEGER, ip_hash TEXT, client TEXT, ua TEXT, proto TEXT)""")
    # 2026-10-22：域名级归因（只记 host，不记 path/query），用于 per-domain 成功率/时延。
    con.execute("""CREATE TABLE IF NOT EXISTS domains(
        ts INTEGER, tool TEXT, host TEXT, ok INTEGER, ms INTEGER,
        scope TEXT, synthetic INTEGER)""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_domains_ts ON domains(ts)")
    con.commit()
    con.close()


def log_client(ip, client, ua, proto):
    try:
        con = _db(USAGE_DB)
        con.execute("INSERT INTO clients(ts,ip_hash,client,ua,proto) VALUES(?,?,?,?,?)",
                    (int(time.time()), hashlib.sha256((ip or "").encode()).hexdigest()[:16],
                     (client or "")[:80], (ua or "")[:160], (proto or "")[:20]))
        con.commit()
        con.close()
    except Exception:
        pass


def log_call(tool, ok, ms, ip, plan, ua="", client="", err=""):
    try:
        h = hashlib.sha256((ip or "").encode()).hexdigest()[:16]
        con = _db(USAGE_DB)
        client = (client or _lookup_client_for_hash(con, h) or "")[:80]
        syn = 1 if (_synthetic_hash(h) or _synthetic_client(client)) else 0
        con.execute("INSERT INTO calls(ts,tool,ok,ms,ip_hash,plan,ua,client,err,scope,synthetic,edition) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (int(time.time()), tool, 1 if ok else 0, int(ms), h, plan,
                     (ua or "")[:160], client,
                     (err or "").replace("\n", " ")[:180], _ip_scope(ip), syn, EDITION))
        con.commit()
        con.close()
    except Exception:
        pass


def _arg_hosts(name, args):
    """从工具参数里取域名（只 host，不含 path/query），用于域名级归因。"""
    if not isinstance(args, dict):
        return []
    urls = []
    if isinstance(args.get("urls"), list):
        urls = args.get("urls") or []
    elif args.get("url"):
        urls = [args.get("url")]
    out = []
    for u in urls:
        try:
            h = (urllib.parse.urlsplit(str(u or "")).hostname or "").strip().rstrip(".").lower()
            if h and h not in out:
                out.append(h)
        except Exception:  # noqa: BLE001
            pass
    return out[:10]


def log_domains(tool, args, ok, ms, ip, client=""):
    try:
        hosts = _arg_hosts(tool, args)
        if not hosts:
            return
        h = hashlib.sha256((ip or "").encode()).hexdigest()[:16]
        con = _db(USAGE_DB)
        client = (client or _lookup_client_for_hash(con, h) or "")[:80]
        syn = 1 if (_synthetic_hash(h) or _synthetic_client(client)) else 0
        sc = _ip_scope(ip)
        for host in hosts:
            con.execute("INSERT INTO domains(ts,tool,host,ok,ms,scope,synthetic) "
                        "VALUES(?,?,?,?,?,?,?)",
                        (int(time.time()), tool, host[:120], 1 if ok else 0,
                         int(ms), sc, syn))
        con.commit()
        con.close()
    except Exception:  # noqa: BLE001
        pass


def _percentile(vals, p):
    """简单 percentile（线性插值）；用于工具级 p50/p95 时延。"""
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    return int(round(s[lo] + (s[hi] - s[lo]) * (k - lo)))


def _has_billing():
    try:
        open(BILLING_DB).close()
        return True
    except OSError:
        return False


_CLIENT_ERR = {"invalid_url", "query_required", "query_too_long", "invalid_action", "invalid_txid"}
_TARGET_ERR = {"robots_disallowed", "unsupported_content_type", "extract_empty", "doc_empty",
               "content_too_short", "blocked_by_site", "empty_map", "transaction_not_found"}


def _err_class(reason):
    """错误三分类：client=调用方输入；target=目标站/内容；platform=平台/后端。"""
    r = str(reason or "").lower()
    if r in _CLIENT_ERR or r.startswith("query_"):
        return "client"
    # 2026-10-20: tool-level input validation raises ValueError/TypeError and used to be
    # classified as a platform error (e.g. btc_get_transaction with a bad txid). It is caller input.
    if r.startswith(("valueerror:", "typeerror:")):
        return "client"
    if r in _TARGET_ERR or re.match(r"^http_[45]\d\d$", r):
        return "target"
    return "platform"


def _reason_list(d):
    return [{"reason": k, "calls": v, "cls": _err_class(k)}
            for k, v in sorted(d.items(), key=lambda kv: -kv[1])[:8]]


def usage_stats(hours=24):
    since = int(time.time()) - hours * 3600
    con = _db(USAGE_DB)
    total = con.execute("SELECT COUNT(*) c FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0", (since,)).fetchone()["c"]
    errs = con.execute("SELECT COUNT(*) c FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0 AND ok=0", (since,)).fetchone()["c"]
    top = con.execute("SELECT tool, COUNT(*) c, AVG(ms) avg_ms FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0 GROUP BY tool ORDER BY c DESC LIMIT 15",
                      (since,)).fetchall()
    clients = con.execute("SELECT COUNT(DISTINCT ip_hash) c FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0", (since,)).fetchone()["c"]
    keyed = con.execute("SELECT COUNT(*) c FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0 AND plan='key'", (since,)).fetchone()["c"]
    scope_rows = con.execute(
        "SELECT COALESCE(scope,'unknown') s, COUNT(*) n, "
        "       SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END) bad "
        "FROM calls WHERE ts>=? GROUP BY s", (since,)).fetchall()
    scopes = {r["s"]: r["n"] for r in scope_rows}
    scope_bad = {r["s"]: (r["bad"] or 0) for r in scope_rows}
    _qa_pat = re.compile(r"(robotbase-qa|rbtest-retest|rb-acceptance|rb-fetch-check|rb-final-check|"
                         r"prod-smoke|m15-verifier|rb-sweep|fix-verify|robotbase-x402-e2e|"
                         r"codex-mcp-client|rb-dashboard-probe)", re.I)
    raw_rows = con.execute(
        "SELECT tool, ok, ms, ts, COALESCE(err,'') err, COALESCE(scope,'unknown') scope, "
        "       COALESCE(NULLIF(client,''),NULLIF(ua,''),'unknown') who, COALESCE(ua,'') ua, "
        "       COALESCE(synthetic,0) synthetic, COALESCE(client,'') client, ip_hash "
        "FROM calls WHERE ts>=?", (since,)).fetchall()
    agg = {}
    for r in raw_rows:
        t2 = r["tool"] or ""
        a = agg.setdefault(t2, {"calls": 0, "errors": 0, "ms": [], "last": 0, "invalid": 0,
                                "qa_calls": 0, "qa_errors": 0, "ext_calls": 0, "ext_errors": 0,
                                "real_ext_calls": 0, "real_ext_errors": 0,
                                "probe_calls": 0, "probe_errors": 0, "reasons": {},
                                "reasons_scope": {}, "ms_scope": {},
                                "classes": {"all": {"client": 0, "target": 0, "platform": 0}}})
        ok = bool(r["ok"])
        ms = int(r["ms"] or 0)
        sc = r["scope"]
        who = r["who"] or ""
        ua = r["ua"] or ""
        # 2026-10-22：优先使用入库时/synthetic 标记；旧启发式仅作兜底。
        syn = bool(r["synthetic"])
        qa = syn or bool(_qa_pat.search(who + " " + ua)) or (
            sc not in ("external", "probe") and (who == "robotbase-home/1.0" or who == "unknown"
                                                  or who.startswith("curl/") or who.startswith("Python-urllib")))
        a["calls"] += 1
        a["ms"].append(ms)
        a["ms_scope"].setdefault(sc, []).append(ms)
        a["last"] = max(a["last"], int(r["ts"] or 0))
        if not ok:
            a["errors"] += 1
            key = (r["err"] or "(no reason)").replace("\n", " ")[:120]
            a["reasons"][key] = a["reasons"].get(key, 0) + 1
            cls = _err_class(key)
            a["reasons_scope"].setdefault(sc, {})[key] = \
                a["reasons_scope"].setdefault(sc, {}).get(key, 0) + 1
            for _s in ("all", sc):
                _c = a["classes"].setdefault(_s, {"client": 0, "target": 0, "platform": 0})
                _c[cls] = _c.get(cls, 0) + 1
        if r["err"] == "invalid_url":
            a["invalid"] += 1
        if qa:
            a["qa_calls"] += 1
            if not ok:
                a["qa_errors"] += 1
        real_ext = (sc == "external" and not syn and bool((r["client"] or "").strip()))
        if real_ext:
            a["real_ext_calls"] += 1
            if not ok:
                a["real_ext_errors"] += 1
        if sc == "external":
            # Keep the legacy field, but only verified external clients count.
            if real_ext:
                a["ext_calls"] += 1
                if not ok:
                    a["ext_errors"] += 1
        elif sc == "probe":
            a["probe_calls"] += 1
            if not ok:
                a["probe_errors"] += 1
    tool_stats = []
    for t2, a in sorted(agg.items(), key=lambda kv: (-kv[1]["calls"], kv[0])):
        ms_vals = a["ms"]
        tool_stats.append({
            "tool": t2, "calls": a["calls"], "errors": a["errors"],
            "avg_ms": round(sum(ms_vals) / len(ms_vals)) if ms_vals else 0,
            "p50_ms": _percentile(ms_vals, 0.5), "p95_ms": _percentile(ms_vals, 0.95),
            "max_ms": max(ms_vals) if ms_vals else 0, "last_ts": a["last"],
            "invalid_url_calls": a["invalid"],
            "qa_calls": a["qa_calls"], "qa_errors": a["qa_errors"],
            "external_calls": a["ext_calls"], "external_errors": a["ext_errors"],
            "real_external_calls": a["real_ext_calls"],
            "real_external_errors": a["real_ext_errors"],
            "probe_calls": a["probe_calls"], "probe_errors": a["probe_errors"],
            "errs_by_reason": _reason_list(a["reasons"]),
            "errs_by_reason_external": _reason_list(a["reasons_scope"].get("external", {})),
            "errs_by_reason_local": _reason_list(a["reasons_scope"].get("local", {})),
            "errs_by_reason_probe": _reason_list(a["reasons_scope"].get("probe", {})),
            "err_classes": {_s: a["classes"].get(_s, {"client": 0, "target": 0, "platform": 0})
                            for _s in ("all", "external", "local", "probe")},
            **{f"{m}_ms_{_s}": (round(sum(v) / len(v)) if (v := a["ms_scope"].get(_s)) else None)
               for _s in ("external", "local", "probe")
               for m in ("avg",)},
            **{f"p50_ms_{_s}": _percentile(a["ms_scope"].get(_s, []), 0.5)
               for _s in ("external", "local", "probe")},
            **{f"p95_ms_{_s}": _percentile(a["ms_scope"].get(_s, []), 0.95)
               for _s in ("external", "local", "probe")},
            **{f"max_ms_{_s}": (max(a["ms_scope"][_s]) if a["ms_scope"].get(_s) else None)
               for _s in ("external", "local", "probe")},
        })
    by_client = con.execute(
        "SELECT COALESCE(NULLIF(client,''), NULLIF(ua,''), 'unknown') name, "
        "       COALESCE(scope,'unknown') scope, COUNT(*) n, "
        "       SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END) bad "
        "FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0 GROUP BY name, scope ORDER BY n DESC LIMIT 20", (since,)).fetchall()
    by_error = con.execute(
        "SELECT COALESCE(NULLIF(err,''), '(no reason recorded)') reason, COUNT(*) n "
        "FROM calls WHERE ts>=? AND COALESCE(synthetic,0)=0 AND ok=0 GROUP BY reason ORDER BY n DESC LIMIT 12", (since,)).fetchall()
    top_domains = []
    top_domains_external = []
    try:
        drows = con.execute(
            "SELECT host, COUNT(*) n, SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END) bad, "
            "       AVG(ms) avg_ms FROM domains WHERE ts>=? GROUP BY host "
            "ORDER BY n DESC LIMIT 25", (since,)).fetchall()
        top_domains = [{"host": r["host"], "calls": r["n"], "errors": r["bad"] or 0,
                        "avg_ms": round(r["avg_ms"] or 0)} for r in drows]
        dex = con.execute(
            "SELECT host, COUNT(*) n, SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END) bad, "
            "       AVG(ms) avg_ms FROM domains WHERE ts>=? AND scope='external' "
            "GROUP BY host ORDER BY n DESC LIMIT 25", (since,)).fetchall()
        top_domains_external = [{"host": r["host"], "calls": r["n"], "errors": r["bad"] or 0,
                                 "avg_ms": round(r["avg_ms"] or 0)} for r in dex]
    except Exception:  # noqa: BLE001
        pass
    conns = con.execute(
        "SELECT client, COUNT(*) n, COUNT(DISTINCT ip_hash) ips, MAX(ts) last "
        "FROM clients WHERE ts>=? AND COALESCE(client,'')<>'' "
        "GROUP BY client ORDER BY n DESC LIMIT 12", (since,)).fetchall()
    con.close()
    active_keys = 0
    if _has_billing():
        try:
            bcon = _db(BILLING_DB)
            active_keys = bcon.execute("SELECT COUNT(*) c FROM api_keys WHERE active=1").fetchone()["c"]
            bcon.close()
        except Exception:
            active_keys = 0
    _syn_calls = sum(1 for r in raw_rows if r["synthetic"])
    _syn_errs = sum(1 for r in raw_rows if r["synthetic"] and not r["ok"])
    _real_ext_rows = [r for r in raw_rows
                      if (not r["synthetic"]) and r["scope"] == "external"
                      and (r["client"] or "").strip()]
    _real_ext_calls = len(_real_ext_rows)
    _real_ext_ips = {r["ip_hash"] for r in _real_ext_rows}
    _real_ext_clients = len(_real_ext_ips)
    _real_ext_by_client = {}
    for r in _real_ext_rows:
        _c = (r["client"] or "").strip()
        if _c:
            _real_ext_by_client[_c] = _real_ext_by_client.get(_c, 0) + 1
    _syn_clients = len({r["ip_hash"] for r in raw_rows if r["synthetic"]})
    return {"window_hours": hours, "total_calls": total, "errors": errs, "unique_clients": clients,
            "keyed_calls": keyed, "active_keys": active_keys,
            "synthetic_calls": _syn_calls, "synthetic_errors": _syn_errs, "synthetic_clients": _syn_clients,
            "real_external_calls": _real_ext_calls,
            "real_external_clients": _real_ext_clients,
            "unknown_source_calls": sum(1 for r in raw_rows if (not r["synthetic"]) and not (r["client"] or "").strip()),
            "local_calls": scopes.get("local", 0), "external_calls": scopes.get("external", 0),
            "probe_calls": scopes.get("probe", 0), "probe_errors": scope_bad.get("probe", 0),
            "unknown_scope_calls": scopes.get("unknown", 0),
            "top_tools": [{"tool": r["tool"], "calls": r["c"], "avg_ms": round(r["avg_ms"] or 0)} for r in top],
            "top_tools_real_external": sorted(
                [{"tool": t["tool"], "calls": t["real_external_calls"]} for t in tool_stats
                 if t["real_external_calls"]], key=lambda x: -x["calls"])[:10],
            "top_clients_real_external": sorted(
                [{"client": k, "calls": v} for k, v in _real_ext_by_client.items()],
                key=lambda x: -x["calls"])[:10],
            "tool_stats": tool_stats,
            "top_clients": [{"client": r["name"], "scope": r["scope"], "calls": r["n"],
                             "errors": r["bad"] or 0} for r in by_client],
            "top_errors": [{"reason": r["reason"], "calls": r["n"]} for r in by_error],
            "top_domains": top_domains,
            "top_domains_external": top_domains_external,
            "connectors": [{"client": r["client"], "handshakes": r["n"], "ips": r["ips"],
                            "last_seen_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(r["last"]))}
                           for r in conns]}


def usage_hourly(hours=24):
    since = int(time.time()) - hours * 3600
    con = _db(USAGE_DB)
    rows = con.execute("SELECT ts FROM calls WHERE ts>=?", (since,)).fetchall()
    con.close()
    buckets = {}
    for r in rows:
        key = r["ts"] // 3600
        buckets[key] = buckets.get(key, 0) + 1
    now_h = int(time.time()) // 3600
    series = []
    for i in range(hours - 1, -1, -1):
        h = now_h - i
        series.append({"hour": time.strftime("%m-%d %H:00", time.localtime(h * 3600)), "calls": buckets.get(h, 0)})
    return series


def verify_key(key):
    """**已停用**：付费现在只走 x402，不再有 API key 档位。

    2026-10-16 起，MCP 的付费访问只有一条路径：调用时带
    `params._meta["x402/payment"]`（首次结算 + 之后重放同一载荷扣信用）。
    X-API-Key 一律按匿名处理——它不再授予任何额度或速率档位。
    保留此函数是为了让 `_plan()` 的调用点不必改动，行为上是恒等返回 "anon"。
    """
    return "anon"


# =================== v0.5.0: mining / fee / attribution intelligence =============
# Every datum here comes from infrastructure we run ourselves. Chains where we have
# no source are reported as unavailable rather than filled with a guess.

KAS_BLOCK_DB = os.environ.get("RB_KAS_BLOCK_DB", "/var/lib/robotbase-home/kas_blocks.db")
HOME = HOME_BASE

# Halving schedules (public consensus rules) + the live height comes from our nodes.
HALVING = {
    "btc":  {"next_height": 1050000, "interval": 210000, "reward": "3.125", "next_reward": "1.5625",
             "block_time_s": 600, "unit": "BTC", "note": "4-year epoch, 210,000 blocks"},
    "zec":  {"next_height": 4406400, "interval": 1680000, "reward": "1.5625", "next_reward": "0.78125",
             "block_time_s": 75, "unit": "ZEC", "note": "post-Blossom 1,680,000-block interval"},
}

ZIP317_FEE = 0.00001          # Zcash conventional fee per logical action (ZIP-317)


def _heights():
    """Live heights from the gateway (our own nodes)."""
    d = cached("nodes", 15, lambda: _http_json(HOME + "/api/nodes"))
    out = {}
    for cid, node in (d.get("nodes") or {}).items():
        h = str(node.get("height") or "").replace("#", "").replace(",", "")
        try:
            out[cid] = int(float(h))
        except ValueError:
            out[cid] = None
    return out


def t_pow_halving_oracle():
    heights = _heights()
    out = []
    for cid, spec in HALVING.items():
        cur = heights.get(cid)
        if spec["next_height"] is None:
            out.append({"chain": cid.upper(), "next_halving": None,
                        "reason": spec["note"], "current_reward": spec["reward"] + " " + spec["unit"]})
            continue
        remaining = None if cur is None else max(0, spec["next_height"] - cur)
        item = {"chain": cid.upper(), "height": cur, "next_halving_height": spec["next_height"],
                "blocks_remaining": remaining,
                "eta_days": round(remaining * spec["block_time_s"] / 86400, 1) if remaining is not None else None,
                "reward_now": spec["reward"] + " " + spec["unit"],
                "reward_after": spec["next_reward"] + " " + spec["unit"],
                "schedule": spec["note"]}
        out.append(item)
    # Kaspa / Ravencoin retired from the roster on 2026-10-13 — nothing appended here.
    return {"chains": out, "source": "our own full nodes + published consensus schedules",
            "note": "heights are read live; schedules are protocol constants, not estimates"}




# 2026-10-14 P0 工具治理：
#   get_recommended_fee_rate  → 并入 t_btc_get_fee_rates
#   mempool_congestion_status → 并入 t_btc_get_mempool_state
#   zec_shielded_pools_metrics→ 并入 t_zec_get_pool_status
# 三个函数体已删除，避免同一份数据出现两个入口让 LLM 选错。
ZIP317_NOTE = ("Zcash fees are protocol-fixed: the ZIP-317 conventional fee ({:.8f} ZEC per logical "
               "action) is a consensus rule, not a market auction. There is no ZEC fee estimator tool."
               ).format(ZIP317_FEE)


def t_kas_pool_attribution_intel(hours=24):
    """Local Kaspa block->pool attribution index (we index every block ourselves)."""
    hours = max(1, min(24 * 30, int(hours or 24)))
    since = int(time.time()) - hours * 3600
    try:
        con = sqlite3.connect("file:" + KAS_BLOCK_DB + "?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
        total = con.execute("SELECT COUNT(*) c FROM blocks WHERE ts>=?", (since,)).fetchone()["c"]
        rows = con.execute("SELECT pool, COUNT(*) c FROM blocks WHERE ts>=? GROUP BY pool ORDER BY c DESC",
                           (since,)).fetchall()
        overall = con.execute("SELECT COUNT(*) c, MIN(ts) a, MAX(ts) b FROM blocks").fetchone()
        latest = [dict(r) for r in con.execute("SELECT hash, ts, blue, pool FROM blocks ORDER BY ts DESC LIMIT 3")]
        con.close()
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": f"{type(exc).__name__}: {str(exc)[:80]}"}
    pools = [{"pool": r["pool"], "blocks": r["c"],
              "share_pct": round(100.0 * r["c"] / total, 2) if total else None} for r in rows]
    return {"window_hours": hours, "blocks_in_window": total,
            "pool_distribution": pools,
            "index": {"blocks_indexed": overall["c"],
                      "from": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(overall["a"])),
                      "to": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(overall["b"]))},
            "latest_blocks": latest,
            "source": "our own Kaspa block index (every block we sample from our kaspad is attributed to the "
                      "pool that found it)",
            "note": "this is chain-wide pool attribution computed locally — not a third-party API"}




def _mask(addr):
    a = str(addr or "")
    return a[:10] + "…" + a[-6:] if len(a) > 20 else a




# ============ v0.5.1: ZEC coinbase attribution =============
# Lives on our own node and is read-only by construction.


def t_zec_block_attribution_intel(blocks=200):
    """MVP attribution: shielded coinbases, output roles and readable pool tags.

    Everything here is provable from the chain itself: (a) whether a coinbase
    carries a shielded output, (b) which coinbase outputs are consensus funding
    streams (the lockbox, seen in ~every block) versus real miner payouts, and
    (c) the pool tag a miner printed into its own coinbase text. No third-party
    label list is applied, so we only ever repeat what a miner wrote itself.
    """
    try:
        blocks = max(10, min(500, int(blocks or 200)))
    except (TypeError, ValueError):
        blocks = 200
    try:
        d = _http_json(ZEC_BASE + "/api/coinbase-scan?blocks=%d" % blocks, timeout=90)
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": "%s: %s" % (type(exc).__name__, str(exc)[:100])}
    return {
        "window": d.get("window"),
        "scanned_blocks": d.get("scanned_blocks"),
        "rpc_errors": d.get("rpc_errors"),
        "shielded_coinbase_blocks": d.get("shielded_coinbase_blocks"),
        "shielded_coinbase_pct": d.get("shielded_coinbase_pct"),
        "recurring_funding_outputs": d.get("recurring_funding_outputs"),
        "miner_payout_addresses_top": d.get("miner_payout_addresses_top"),
        "coinbase_tags_top": d.get("coinbase_tags_top"),
        "tag_named_blocks": d.get("tag_named_blocks"),
        "tag_named_pct": d.get("tag_named_pct"),
        "tagged_blocks": d.get("tagged_blocks"),
        "tag_matched": d.get("tag_matched"),
        "shielded_heights_sample": d.get("shielded_heights_sample"),
        "source": "our Zebra node, getblock verbosity 2 (coinbase script + vout + vShieldedOutput)",
        "scope": "chain facts only — no third-party pool label list is applied",
        "reading_the_data": {
            "recurring_funding_outputs": "an address paying out in >=60% of blocks is a consensus "
                                         "funding stream (lockbox), NOT a miner payout",
            "miner_payout_addresses_top": "coinbase outputs with those funding streams excluded",
            "coinbase_tags_top": "the pool name each miner printed into its own coinbase text; "
                                 "'no readable tag' means the miner embedded none",
        },
        "why_it_matters": "the share of block rewards that land in a shielded pool is a privacy metric "
                          "the usual block explorers do not expose to models at all",
    }


# ============== 2026-10-14 P1：风险情报工具（计量计费，轻量聚合）==================
# 用户指令：P1 主打「高价值风控工具 + 轻量聚合」，不做通用 RPC 转发。
# 数据源一律是公开聚合接口（risk dataset + external RPC），只读、不接触私钥、不托管资金。
# 计费：每个 IP 每天 5 次免费；超出后走 x402（USDC）。2026-10-16 起不再发放 API key。
RISK_TOOLS = ()
RISK_FREE_PER_DAY = 5
FREE_CALLS_PER_DAY = int(os.environ.get("RB_FREE_CALLS_PER_DAY", "100"))
RISK_DB = os.environ.get("RB_RISK_DB", "/opt/mcp/risk_quota.db")
GOPLUS_BASE = os.environ.get("RB_GOPLUS_BASE", "https://api.gopluslabs.io/api/v1")
TRONGRID_BASE = os.environ.get("RB_TRONGRID_BASE", "https://api.trongrid.io")
USDT_TRC20_CONTRACT = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
USDT_DECIMALS = 6
TRON_FINALITY_BLOCKS = 19          # 波场 SR 共识的不可逆深度（约 57 秒）
# 2026-10-16：/billing/pricing 的 API-key 商店已整体退役（不再卖 key、不再按月订阅），
# 付费只走 x402。充值指引统一指向首页定价段。
TOPUP_URL = "https://robotbase.cc/try"

# ---- 2026-10-15 修复：账本一致性 / 重试安全 --------------------------------
# 外部实测发现：客户端拿不到响应（链路抖动、工具耗时 24s 超过客户端超时重试），
# 但额度已经扣掉。5 次调用里出现 2 次——用户既没拿到数据、又少了 1 次免费额度。
#  ① 本地格式校验移到门禁之前：地址写错应该提示「地址写错」，而不是先吃 402；
#  ② 同一次查询在 RISK_DEDUP_TTL 秒内重复提交不再扣费，直接回同一份结论；
#  ③ 每条 _metering 都带 charged_this_call，用户能确认这一次到底扣没扣。
RISK_DEDUP_TTL = 300
RISK_DEDUP_MAX = 256
_risk_dedup, _risk_dedup_lock = {}, threading.Lock()
# 付费调用的幂等窗口：同一个 payer 对同一工具、同一参数在窗口内重复提交，
# 直接回缓存，不再扣信用。客户端超时重试不该被收两次钱。
PAID_DEDUP_TTL = 300
PAID_DEDUP_MAX = 512
_paid_dedup, _paid_dedup_lock = {}, threading.Lock()

_REQ = threading.local()


def _client_ip():
    return getattr(_REQ, "ip", "") or "unknown"


def _client_plan():
    return getattr(_REQ, "plan", "anon")


class PaymentRequired(Exception):
    """免费额度用尽——这不是「错误」，是要求充值。"""


def _bj_day():
    """配额按北京时间自然日切分，服务器时区不参与。"""
    return time.strftime("%Y-%m-%d", time.gmtime(time.time() + 8 * 3600))


def init_risk_db():
    con = _db(RISK_DB)
    con.execute("""CREATE TABLE IF NOT EXISTS risk_quota(
        day TEXT NOT NULL, ip_hash TEXT NOT NULL, used INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(day, ip_hash))""")
    # 历史遗留：P2 时代按 API key 计数（/billing/v1/usage 的用量看板数据源）。
    # 2026-10-16 起不再发放任何 API key，这张表不再写入，保留只为免去做破坏性迁移。
    con.execute("""CREATE TABLE IF NOT EXISTS key_usage(
        day TEXT NOT NULL, key_hash TEXT NOT NULL, used INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(day, key_hash))""")
    con.commit()
    con.close()


RISK_FREE_GLOBAL_PER_DAY = int(os.environ.get("RB_RISK_FREE_GLOBAL", "1000"))


def _quota_subject():
    """免费额度的计数主体：IPv4 按单个地址，IPv6 按 /64（一台机器通常拿到整段 /64）。"""
    ip = _client_ip().split(",")[0].strip()
    try:
        a = ipaddress.ip_address(ip)
        if a.version == 6:
            if a.ipv4_mapped:
                return str(a.ipv4_mapped)
            return str(ipaddress.ip_network(ip + "/64", strict=False))
        return str(a)
    except ValueError:
        return ip


def _risk_quota(consume=True):
    """返回 (allowed, used, limit)：按 IP 的每日免费额度。

    2026-10-16：不再有 API key 档，免费额度只按 IP 记；超出后由 x402 信用余额接管
    （见 call_tool 的 x402 分支），所以这里不会再出现 limit<0。
    """
    h = hashlib.sha256(_quota_subject().encode()).hexdigest()[:16]
    d = _bj_day()
    con = _db(RISK_DB)
    try:
        row = con.execute("SELECT used FROM risk_quota WHERE day=? AND ip_hash=?", (d, h)).fetchone()
        used = row["used"] if row else 0
        g = con.execute("SELECT used FROM risk_quota WHERE day=? AND ip_hash='__global__'", (d,)).fetchone()
        gused = g["used"] if g else 0
        # 全站每日免费总量封顶：轮换 IP 刷免费额度时，总量也有上限
        if gused >= RISK_FREE_GLOBAL_PER_DAY:
            return False, max(used, RISK_FREE_PER_DAY), RISK_FREE_PER_DAY
        if not consume:
            return used < RISK_FREE_PER_DAY, used, RISK_FREE_PER_DAY
        if used >= RISK_FREE_PER_DAY:
            return False, used, RISK_FREE_PER_DAY
        con.execute("INSERT INTO risk_quota(day, ip_hash, used) VALUES(?,?,1) "
                    "ON CONFLICT(day, ip_hash) DO UPDATE SET used=used+1", (d, h))
        con.execute("INSERT INTO risk_quota(day, ip_hash, used) VALUES(?,'__global__',1) "
                    "ON CONFLICT(day, ip_hash) DO UPDATE SET used=used+1", (d,))
        con.commit()
        return True, used + 1, RISK_FREE_PER_DAY
    finally:
        con.close()


def _risk_gate():
    """风险工具的统一门禁（只查不扣）：额度用尽就抛 PaymentRequired。

    真正的扣减放在 _risk_commit()，只有确实向上游查过、返回了结论的调用才计费；
    地址格式错误这类本地校验失败不占用户额度。
    """
    allowed, used, limit = _risk_quota(False)
    if not allowed:
        raise PaymentRequired(
            "Payment Required. The free allowance for RobotBase metered tools (risk + library) is %d calls/day per IP and "
            "is used up for today (Beijing time, resets 00:00 Asia/Shanghai). Pay in USDC with x402: "
            "read accepts[] from structuredContent, sign one EIP-3009 authorization, and retry this same "
            "call with it in params._meta[\"x402/payment\"]. There is no API key - after the first "
            "settlement, keep sending that same payment payload with each call and it will not be "
            "settled again; each call just spends one credit." % (limit,))
    return _meter_payload(used, limit, pending=True)


def _meter_payload(used, limit, pending=False, charged=None):
    if limit < 0:
        # limit < 0 = 这次调用走的是 x402 付费额度（2026-10-16 起不再有 API key 档）
        return {"x402": {"paid": True, "metered_by": "x402 credit balance"}}
    payload = {"free_tier": {"used_today": used, "limit_per_day": limit,
                             "resets": "00:00 Asia/Shanghai",
                             "more_calls_via": "x402 USDC payment - there is no API key"}}
    if pending:
        payload["free_tier"]["remaining_today"] = max(0, limit - used)
    if charged is not None:
        payload["free_tier"]["charged_this_call"] = bool(charged)
    return payload


def _risk_precheck(name, args):
    """风险工具的本地格式校验（与各工具内部正则保持同一套）。

    None = 参数看起来合法；dict = 本地校验失败：不进门禁、不扣额度。
    """
    a = args or {}
    if name == "tron_check_address_risk":
        v = (a.get("address") or "").strip()
        if _tron_addr_normalize(v) is None:
            return {"address": v, "chain": "TRON", "checked": False,
                    "error": "not a valid TRON address (base58 checksum failed; expected T + 33 chars "
                             "or 41-hex)"}
    elif name == "tron_verify_usdt_transfer":
        v = (a.get("txid") or "").strip()
        if not re.fullmatch(r"[0-9a-fA-F]{64}", v):
            return {"txid": v, "chain": "TRON", "verified": False,
                    "error": "not a TRON transaction id (expected 64 hex chars)"}
        et = (a.get("expected_to") or "").strip()
        if et and _tron_addr_normalize(et) is None:
            return {"txid": v, "chain": "TRON", "verified": False,
                    "error": "expected_to is not a valid TRON address (base58 checksum failed)"}
    elif name.startswith("cyberlibrary_"):
        a = args or {}
        if name not in ("cyberlibrary_catalog_index", "cyberlibrary_service_info", "cyberlibrary_verify_quote", "cyberlibrary_search_passages", "cyberlibrary_rag_context", "cyberlibrary_semantic_search", "cyberlibrary_search"):
            if not (a.get("lang") or "").strip():
                return {"tool": name, "checked": False,
                        "error": "missing required argument: lang (e.g. zh-cn, en)"}
            if name not in ("cyberlibrary_language_shard", "cyberlibrary_search_books",
                            "cyberlibrary_fulltext_search") and not (a.get("slug") or "").strip():
                return {"tool": name, "checked": False,
                        "error": "missing required argument: slug"}
        if name == "cyberlibrary_verify_quote":
            qq = (a.get("quote") or "").strip()
            if len(qq) < 4:
                return {"tool": name, "checked": False,
                        "error": "quote must be at least 4 characters"}
            if len(qq) > 500:
                return {"tool": name, "checked": False,
                        "error": "quote must be at most 500 characters"}
        q = (a.get("query") or "").strip()
        if name in ("cyberlibrary_search_passages", "cyberlibrary_rag_context", "cyberlibrary_semantic_search", "cyberlibrary_search"):
            if len(q) < 2:
                return {"tool": name, "checked": False,
                        "error": "query must be at least 2 characters"}
            if len(q) > (300 if name in ("cyberlibrary_rag_context", "cyberlibrary_semantic_search", "cyberlibrary_search") else 120):
                return {"tool": name, "checked": False, "error": "query too long"}
        if name in ("cyberlibrary_search_books", "cyberlibrary_fulltext_search"):
            if len(q) < 2:
                return {"tool": name, "checked": False,
                        "error": "query must be at least 2 characters"}
            if len(q) > 120:
                return {"tool": name, "checked": False, "error": "query must be at most 120 characters"}
    return None


def _risk_commit(used_before, limit):
    """结算一次真实查询：扣掉今天的 1 次免费额度并返回最终计量信息。"""
    if limit < 0:
        return _meter_payload(0, -1)
    allowed, used, _l = _risk_quota(True)
    return _meter_payload(used if allowed else used_before + 1, limit)


_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _tron_addr_normalize(addr):
    """Return canonical base58 TRON address, or None if the address is invalid.

    2026-10-19 (QA P0-1): risk scoring used a regex only, so a base58 string with a
    broken checksum was scored `low / 100` and charged. We now verify the checksum
    (and accept the 41-hex form used by node RPC).
    """
    a = (addr or "").strip()
    if re.fullmatch(r"T[1-9A-HJ-NP-Za-km-z]{33}", a):
        try:
            raw = b58check_decode(a)
        except ValueError:
            return None
        if len(raw) == 21 and raw[0] == 0x41:
            return a
        return None
    if re.fullmatch(r"(?:41)?[0-9a-fA-F]{40}", a):
        hx = a.lower()
        if not hx.startswith("41"):
            hx = "41" + hx
        return _tron_b58(hx)
    return None


def _b58encode(raw):
    n = int.from_bytes(raw, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _B58_ALPHABET[r] + out
    for byte in raw:                       # 保留前导零字节
        if byte == 0:
            out = "1" + out
        else:
            break
    return out


def _tron_hex_to_address(h):
    """external RPC 返回的 0x/41 前缀 hex 转 base58check 地址。"""
    h = h[2:] if h.startswith("0x") else h
    raw = bytes.fromhex(h)
    if len(raw) == 20:
        raw = b"\x41" + raw
    return _b58encode(raw + hashlib.sha256(hashlib.sha256(raw).digest()).digest()[:4])


def _goplus_tron(address):
    d = _http_json("%s/address_security/%s?chain_id=tron" % (GOPLUS_BASE, address), timeout=12)
    return d.get("result") or {}


_TRON_HIGH_FLAGS = ("sanctioned", "money_laundering", "mixer", "cybercrime", "darkweb_transactions",
                    "phishing_activities", "stealing_attack", "blacklist_doubt", "financial_crime",
                    "honeypot_related_address")
_TRON_MED_FLAGS = ("gas_abuse", "fake_kyc", "fake_token", "malicious_mining_activities",
                   "fake_standard_interface", "reinit", "blackmail_activities")


def t_tron_check_address_risk(address):
    """TRON 地址风控：司法/黑灰产标签 + 账户画像，给出安全评分。"""
    addr = (address or "").strip()
    norm = _tron_addr_normalize(addr)
    if norm is None:
        return {"address": addr, "chain": "TRON",
                "error": "not a valid TRON address (base58 checksum failed); no score was produced",
                "checked": False, "safety_score": None, "_no_charge": True}
    addr = norm
    out = {"address": addr, "chain": "TRON", "asset_scope": "TRX / TRC-20",
           "sources": ["address risk dataset", "external RPC /v1/accounts"]}
    account, flags = {}, {}
    try:
        d = _http_json("%s/v1/accounts/%s" % (TRONGRID_BASE, addr), timeout=12)
        rows = d.get("data") or []
        if rows:
            a = rows[0]
            account = {"activated": True, "is_contract": bool(a.get("code")),
                       "created_at_ms": a.get("create_time"),
                       "balance_trx": round((a.get("balance") or 0) / 1e6, 6),
                       "trc20_holdings": len(a.get("trc20") or [])}
            if a.get("create_time"):
                age_days = max(0, int((time.time() * 1000 - a["create_time"]) / 86400000))
                account["age_days"] = age_days
            # 2026-10-19 fix (全量扫描 P2): external RPC 的 account 对象不带 code 时会把合约
            # 地址标成 is_contract=false；用本地 java-tron getcontract 复核。
            if not account.get("is_contract"):
                h = _tron_hex(addr)
                if h:
                    try:
                        _ctr = _tron("wallet/getcontract", {"value": h}) or {}
                        if _ctr.get("bytecode") or _ctr.get("code_hash") or _ctr.get("contract_address"):
                            account["is_contract"] = True
                            account["has_code"] = True
                    except Exception:  # noqa: BLE001
                        pass
        else:
            account = {"activated": False}
    except Exception as exc:  # noqa: BLE001
        out["tron_account_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:100])
    try:
        flags = _goplus_tron(addr)
    except Exception as exc:  # noqa: BLE001
        out["goplus_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:100])

    high = [f for f in _TRON_HIGH_FLAGS if str(flags.get(f, "0")) == "1"]
    med = [f for f in _TRON_MED_FLAGS if str(flags.get(f, "0")) == "1"]
    bad_contracts = int(flags.get("number_of_malicious_contracts_created") or 0)

    if not flags and not account:
        out.update({"checked": False, "risk_level": "unknown",
                    "reason": "both upstream sources were unavailable; no score is invented",
                    "_no_charge": True})
        return out
    if account.get("activated") is False:
        out.update({"checked": True, "account": account, "flags_raw": flags or None,
                    "risk_level": "unknown", "safety_score": None,
                    "hit_flags": high + med,
                    "scoring": "not scored: the account is not activated, so there is no history to judge",
                    "not_covered": ["no transaction history for an unactivated account",
                                    "counterparty graph depth (who paid whom) is not scored in this call"],
                    "disclaimer": ("Labels come from the public risk dataset dataset as fetched at call "
                                   "time; RobotBase relays them verbatim, forms no legal opinion, and this "
                                   "is not compliance advice."),
                    "note": "The address is not activated on TRON, so there is no transaction history "
                            "to judge. Not activated is not the same as clean."})
        return out

    score = 100
    score -= 50 * len(high)
    score -= 12 * len(med)
    if bad_contracts:
        score -= 20
    if account.get("age_days") is not None and account["age_days"] < 7:
        score -= 8
    if account.get("is_contract"):
        score -= 5
    score = max(0, min(100, score))
    level = "high" if high else ("medium" if (med or bad_contracts) else "low")
    out.update({"checked": True, "risk_level": level, "safety_score": score,
                "hit_flags": high + med,
                "malicious_contracts_created": bad_contracts,
                "account": account,
                "flags_raw": {k: v for k, v in flags.items() if str(v) not in ("0", "", "None")},
                "scoring": "100 minus 50 per judicial/black-market hit, 12 per medium flag, "
                           "20 for created malicious contracts, 8 if the account is under 7 days old, "
                           "5 if it is a contract address",
                "not_covered": ["TRON 'judicial freeze' status is not in this dataset - TronScan's "
                                "security endpoint now requires an API key and is not queried here",
                                "counterparty graph depth (who paid whom) is not scored in this call"],
                "disclaimer": "Labels come from the public risk dataset dataset as fetched at call time; "
                              "RobotBase relays them verbatim, forms no legal opinion, and this is not "
                              "compliance advice."})
    return out


def _tron_usdt_parse_local(tx):
    """用**我们自己的节点**解析一笔 USDT 交易。本地没有这笔则返回 None。

    取数全部来自自有 java-tron；from/to/金额优先取 receipt 日志里的 Transfer 事件
    （那是链上真正发生了什么），calldata 只用来判 call_kind（transfer / approve / …）。
    """
    raw = _tron("wallet/gettransactionbyid", {"value": tx}) or {}
    info = _tron("wallet/gettransactioninfobyid", {"value": tx}) or {}
    if not raw and not info:
        return None
    out = {"txid": tx, "chain": "TRON", "network": "mainnet"}
    contract = ((raw.get("raw_data") or {}).get("contract") or [{}])[0]
    ctype = contract.get("type")
    value = (contract.get("parameter") or {}).get("value") or {}
    out.update({"found": True, "contract_type": ctype,
                "status": ((raw.get("ret") or [{}])[0].get("contractRet")
                           or (info.get("receipt") or {}).get("result") or "UNKNOWN")})
    from_addr, to_addr, amount_raw, is_usdt = None, None, None, False
    try:
        from_addr = _tron_b58("41" + (value.get("owner_address") or "").rjust(40, "0")[-40:])
    except Exception:  # noqa: BLE001
        pass
    if ctype == "TriggerSmartContract":
        token = value.get("contract_address") or ""
        data = value.get("data") or ""
        is_usdt = (token[-40:].lower() == TRON_USDT_HEX[2:].lower())
        method = data[:8]
        if method == "a9059cbb" and len(data) >= 136:
            out["call_kind"] = "transfer"
            try:
                to_addr = _tron_b58("41" + data[32:72])
                amount_raw = int(data[72:136], 16)
            except Exception:  # noqa: BLE001
                pass
        elif method == "23b872dd" and len(data) >= 200:
            out["call_kind"] = "transfer_from"
            try:
                to_addr = _tron_b58("41" + data[96:136])
                amount_raw = int(data[136:200], 16)
            except Exception:  # noqa: BLE001
                pass
        elif method == "095ea7b3" and len(data) >= 136:
            # approve 只授权额度、不转移任何 USDT，绝不能判成到账（2026-10-15 修复）
            out["call_kind"] = "approve"
            try:
                out["spender"] = _tron_b58("41" + data[32:72])
                out["allowance_usdt"] = round(int(data[72:136], 16) / (10 ** USDT_DECIMALS), 6)
            except Exception:  # noqa: BLE001
                pass
        elif method == "39509351" and len(data) >= 136:
            out["call_kind"] = "increase_allowance"
        elif method:
            out["call_kind"] = "other_contract_call"
        else:
            out["call_kind"] = "unknown"
        out["token_contract"] = USDT_TRC20_CONTRACT if is_usdt else (token and _safe_b58(token))
        out["method"] = method
    elif ctype == "TransferContract":
        out["call_kind"] = "native_trx_transfer"
        out["note"] = "this is a native TRX transfer, not a TRC-20 USDT transfer"
        try:
            to_addr = _tron_b58("41" + (value.get("to_address") or "").rjust(40, "0")[-40:])
            amount_raw = value.get("amount")
        except Exception:  # noqa: BLE001
            pass
    else:
        out["call_kind"] = "unknown"
    # receipt 日志才是「真正发生了什么」：有 Transfer 事件就以它为准
    logs = _tron_decode_trc20_logs(info)
    if logs:
        lg = logs[0]
        to_addr = lg.get("to")
        if not from_addr:
            from_addr = lg.get("from")
        if lg.get("amount_atomic") is not None:
            amount_raw = lg.get("amount_atomic")
        out["moved_source"] = "receipt_transfer_log"
    elif amount_raw is not None:
        out["moved_source"] = "calldata_intent"
    block = info.get("blockNumber")
    if block:
        out["block_number"] = block
        out["block_time_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                              time.gmtime((info.get("blockTimeStamp") or 0) / 1000))
    out["fee_trx"] = round((info.get("fee") or 0) / 1e6, 6) if info.get("fee") else None
    receipt = (info.get("receipt") or {}).get("result")
    if receipt:
        out["receipt_result"] = receipt
    try:
        solidified = _http_json(TRON_SOLIDITY + "/walletsolidity/gettransactionbyid",
                                {"value": tx}, timeout=10)
        out["finalized"] = bool(solidified and solidified.get("txID"))
    except Exception:  # noqa: BLE001
        out["finalized"] = False
    if not out["finalized"] and block:
        tip = ((_tron_tip() or {}).get("block_header") or {}).get("raw_data", {}).get("number")
        if tip:
            conf = int(tip) - int(block) + 1
            out["confirmations"] = conf
            out["blocks_until_finality"] = max(0, TRON_FINALITY_BLOCKS - conf)
    if amount_raw is not None and is_usdt:
        out["amount_usdt"] = round(amount_raw / (10 ** USDT_DECIMALS), 6)
    if from_addr:
        out["from"] = from_addr
    if to_addr:
        out["to"] = to_addr
    return out


def _tron_usdt_parse_trongrid(tx):
    """回落到 external RPC 解析（窗口外的交易只能走这条路）。返回 None 表示查不到。"""
    try:
        raw = _http_json("%s/wallet/gettransactionbyid" % TRONGRID_BASE, {"value": tx}, timeout=15)
    except Exception as exc:  # noqa: BLE001
        return {"_error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}
    if not raw or not raw.get("txID"):
        return None
    out = {"txid": tx, "chain": "TRON", "network": "mainnet"}
    contract = ((raw.get("raw_data") or {}).get("contract") or [{}])[0]
    ctype = contract.get("type")
    value = (contract.get("parameter") or {}).get("value") or {}
    out.update({"found": True, "contract_type": ctype,
                "status": ((raw.get("ret") or [{}])[0].get("contractRet") or "UNKNOWN")})
    amount_raw, to_addr, from_addr, is_usdt = None, None, None, False
    try:
        from_addr = _tron_hex_to_address(value.get("owner_address", ""))
    except Exception:  # noqa: BLE001
        pass
    if ctype == "TriggerSmartContract":
        token = value.get("contract_address") or ""
        data = value.get("data") or ""
        try:
            is_usdt = _tron_hex_to_address(token) == USDT_TRC20_CONTRACT
        except Exception:  # noqa: BLE001
            is_usdt = False
        method = data[:8]
        if method == "a9059cbb" and len(data) >= 136:
            out["call_kind"] = "transfer"
            try:
                to_addr = _tron_hex_to_address(data[32:72])
                amount_raw = int(data[72:136], 16)
            except Exception:  # noqa: BLE001
                pass
        elif method == "23b872dd" and len(data) >= 200:
            out["call_kind"] = "transfer_from"
            try:
                to_addr = _tron_hex_to_address(data[96:136])
                amount_raw = int(data[136:200], 16)
            except Exception:  # noqa: BLE001
                pass
        elif method == "095ea7b3" and len(data) >= 136:
            out["call_kind"] = "approve"
            try:
                out["spender"] = _tron_hex_to_address(data[32:72])
                out["allowance_usdt"] = round(int(data[72:136], 16) / (10 ** USDT_DECIMALS), 6)
            except Exception:  # noqa: BLE001
                pass
        elif method == "39509351" and len(data) >= 136:
            out["call_kind"] = "increase_allowance"
        elif method:
            out["call_kind"] = "other_contract_call"
        else:
            out["call_kind"] = "unknown"
        out["token_contract"] = USDT_TRC20_CONTRACT if is_usdt else (token and _safe_b58(token))
        out["method"] = method
    elif ctype == "TransferContract":
        out["call_kind"] = "native_trx_transfer"
        out["note"] = "this is a native TRX transfer, not a TRC-20 USDT transfer"
        try:
            to_addr = _tron_hex_to_address(value.get("to_address", ""))
            amount_raw = value.get("amount")
        except Exception:  # noqa: BLE001
            pass
    else:
        out["call_kind"] = "unknown"
    info = {}
    try:
        info = _http_json("%s/wallet/gettransactioninfobyid" % TRONGRID_BASE, {"value": tx}, timeout=15) or {}
    except Exception:  # noqa: BLE001
        pass
    block = info.get("blockNumber")
    if block:
        out["block_number"] = block
        out["block_time_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                              time.gmtime((info.get("blockTimeStamp") or 0) / 1000))
    out["fee_trx"] = round((info.get("fee") or 0) / 1e6, 6) if info.get("fee") else None
    receipt = (info.get("receipt") or {}).get("result")
    if receipt:
        out["receipt_result"] = receipt
    finalized = False
    try:
        solidified = _http_json("%s/walletsolidity/gettransactionbyid" % TRONGRID_BASE, {"value": tx}, timeout=15)
        finalized = bool(solidified and solidified.get("txID"))
    except Exception:  # noqa: BLE001
        finalized = False
    out["finalized"] = finalized
    if not finalized and block:
        try:
            nb = _http_json("%s/wallet/getnowblock" % TRONGRID_BASE, {}, timeout=12) or {}
            height = ((nb.get("block_header") or {}).get("raw_data") or {}).get("number")
            if height:
                conf = int(height) - int(block) + 1
                out["confirmations"] = conf
                out["blocks_until_finality"] = max(0, TRON_FINALITY_BLOCKS - conf)
        except Exception:  # noqa: BLE001
            pass
    if amount_raw is not None and is_usdt:
        out["amount_usdt"] = round(amount_raw / (10 ** USDT_DECIMALS), 6)
    if from_addr:
        out["from"] = from_addr
    if to_addr:
        out["to"] = to_addr
    return out


def _tron_usdt_verdict(out, expected_to, expected_amount_usdt):
    """判定逻辑（与改造前逐字一致）：必须真的解析出收款方与金额才算一笔 USDT 转账。"""
    status = out.get("status")
    is_usdt = bool(out.get("token_contract") == USDT_TRC20_CONTRACT)
    to_addr = out.get("to")
    amount_raw = out.get("amount_usdt")
    finalized = bool(out.get("finalized"))
    is_transfer_call = bool(amount_raw is not None and to_addr)
    checks = {"status_success": status == "SUCCESS",
              "is_usdt_trc20": is_usdt,
              "is_transfer_call": is_transfer_call,
              "finalized": finalized}
    required = ["status_success", "is_usdt_trc20", "is_transfer_call"]
    if expected_to:
        checks["recipient_matches"] = (expected_to.strip() == (to_addr or ""))
        required.append("recipient_matches")
    if expected_amount_usdt is not None:
        try:
            checks["amount_matches"] = abs(float(expected_amount_usdt) - (amount_raw or 0)) < 1e-6
        except (TypeError, ValueError):
            checks["amount_matches"] = False
        required.append("amount_matches")
    out["checks"] = checks
    out["verified"] = all(checks[k] for k in required)
    if out["verified"] and finalized:
        out["verdict"] = "USDT arrived and is irreversible"
    elif out["verified"]:
        out["verdict"] = "confirmed but not yet finalized (wait for 19 blocks)"
    elif is_usdt and not is_transfer_call:
        out["not_a_transfer"] = True
        out["verdict"] = ("not verified: this transaction does not transfer USDT - it is a '%s' call on the "
                          "USDT contract, so no USDT moved. Do not release value on this txid."
                          % out.get("call_kind"))
    else:
        out["verdict"] = "not verified - see checks"
    return out


def t_tron_verify_usdt_transfer(txid, expected_to=None, expected_amount_usdt=None):
    """TRC-20 USDT 到账核验：终局性、金额、收付款方，一次给全。

    2026-10-16：改为**本地优先**。窗口内（约 6 天）走我们自己的 java-tron（毫秒级、不依赖第三方）；
    本地查不到时**回落 external RPC**——本地的空结果只代表"超出保留窗口"，绝不等于"没到账"。
    """
    tx = (txid or "").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", tx):
        return {"txid": txid, "chain": "TRON", "verified": False,
                "error": "not a TRON transaction id (expected 64 hex chars)", "_no_charge": True}
    out = None
    try:
        out = _tron_usdt_parse_local(tx)
    except Exception:  # noqa: BLE001
        out = None
    if out is not None:
        out["source"] = "external RPC"
        if not TRON_EXTERNAL:
            out["retention_window"] = _tron_window() or None
    else:
        tg = _tron_usdt_parse_trongrid(tx)
        if tg is None:
            return {"txid": tx, "chain": "TRON", "found": False, "verified": False,
                    "reason": ("not found on our own node (outside its ~6 day retention window) nor on "
                               "external RPC - the transaction id does not exist on the chain"),
                    "source": "external RPC (miss)"}
        if tg.get("_error"):
            return {"txid": tx, "chain": "TRON", "verified": False, "error": tg["_error"],
                    "_no_charge": True}
        out = tg
        out["source"] = "external RPC"
    return _tron_usdt_verdict(out, expected_to, expected_amount_usdt)


def _safe_b58(h):
    try:
        return _tron_hex_to_address(h)
    except Exception:  # noqa: BLE001
        return h


TOOLS = [    ("list_chains",
     "List every chain on the RobotBase roster with its state. "
     "When to use: the user asks which chains are supported, which nodes are online, or where to start. "
     "Do not use: for one chain's live health call chain_status; for what a node can and cannot answer call robotbase_capabilities. "
     "Returns: chains[], each {chain, tier (live|provisioning|planned), ok, synced, height, state}.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_list_chains()),    ("chain_status",
     "Live run-time state of one chain's node. "
     "When to use: is this chain's node synced, healthy or lagging; what is its height, peer count, mempool depth or client version. "
     "Do not use: fees (that is eth_get_fee_rates); a specific payment (that is eth_get_transaction). "
     "Returns: chain, ok, synced, height, peers, mempool, client, state; a chain that is not live yet returns served=false plus its tier instead of an error.",
     {"type": "object", "properties": {"chain": {"type": "string",
                                                 "enum": ["eth", "base", "polygon", "bsc", "solana"],
                                                 "description": "Chain id: eth / base / polygon / bsc / solana"}},
      "required": ["chain"], "additionalProperties": False}, lambda a: t_chain_status(a.get("chain"))),    ("robotbase_capabilities",
     "Per-chain capability, retention boundary and fee model. "
     "When to use: before promising that some query is possible, or when a tool refused a query as out of range. "
     "Do not use: for live numbers (that is chain_status). "
     "Returns: one row per chain {chain, tier, name, client, state, capability}, plus the fee models we support and an honesty note. "
     "Key fact: RobotBase publishes no RPC endpoint - every read path is this MCP surface.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_capabilities()),    ("zec_get_pool_status",
     "Zcash chain state plus the distribution of all six value pools, in one call. "
     "When to use: how much ZEC sits in each shielded pool, the shielded share of supply, and whether the ZEC node is caught up. "
     "Do not use: we do not index Zcash transactions or wallets; for node peers and disk usage call chain_status. "
     "Returns: blocks/headers/estimated_height/chain_supply/difficulty/size_on_disk_gb, node_value_pools, "
     "pools[] with {pool, balance, share_of_supply_pct, delta_1h, delta_24h}, shielded_total, shielded_pct.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_zec_get_pool_status()),    ("zec_get_recent_blocks",
     "The most recent Zcash blocks. "
     "When to use: checking whether ZEC is producing blocks normally and at what interval. "
     "Do not use: for shielded-pool supply (that is zec_get_pool_status). "
     "Returns: for the last N blocks (default 5, max 20): height, hash, time, difficulty.",
     {"type": "object", "properties": {"n": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5,
                                             "description": "How many recent blocks to return; default 5"}},
      "additionalProperties": False}, lambda a: t_zec_get_recent_blocks(a.get("n", 5))),        ("ltc_get_fee_rates",
     "Litecoin fee rates for confirmation targets, plus the mempool floor, read from our own litecoind. "
     "When to use: pricing an LTC payment or deciding when a transfer will confirm cheaply. "
     "Do not use: to measure backlog depth (that is ltc_get_mempool_state) or for Bitcoin fees (btc_get_fee_rates). "
     "Returns: estimates for 1/2/3/6/12/24-block targets in LTC/kvB and sat/vB, recommended fast_2_block_sat_vb / medium_6_block_sat_vb / slow_12_block_sat_vb, mempool_min_sat_vb.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_ltc_get_fee_rates()),
    ("ltc_get_mempool_state",
     "Litecoin mempool depth, fee-rate histogram and a busy/normal verdict. "
     "When to use: deciding whether now is a good moment to settle LTC, or how deep the pending backlog is. "
     "Do not use: to choose a fee (that is ltc_get_fee_rates). "
     "Returns: txs, bytes, usage_mb, max_mempool_mb, load_pct, min_fee_sat_vb, total_fees_ltc, verdict and a fee_rate_histogram.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_ltc_get_mempool_state()),
    ("ltc_get_transaction",
     "Look up one Litecoin transaction by txid: the settlement check for an LTC payment. "
     "When to use: did an LTC payment arrive, which block is it in, how many confirmations does it have, or is it still pending. "
     "Do not use: for a whole block (that is ltc_get_block); this node has no address index, so there is no LTC address-history tool. "
     "Returns: txid, blockhash, confirmations, blocktime, size/vsize/weight, vin_count, up to 12 transparent outputs with address and value, value_out_ltc, has_mweb_component, and mempool detail when unconfirmed. MWEB extension data is not decoded.",
     {"type": "object", "properties": {"txid": {"type": "string", "pattern": "^[0-9a-fA-F]{64}$",
                                                "description": "Litecoin transaction hash (64 hex chars)"}},
      "required": ["txid"], "additionalProperties": False}, lambda a: t_ltc_tx_lookup(a.get("txid"))),
    ("ltc_get_block",
     "Litecoin block summary by height or hash; omit both for the chain tip. "
     "When to use: an overview of an LTC block, fee totals, MWEB activity, or confirming which block a payment landed in. "
     "Do not use: to fetch a single payment (that is ltc_get_transaction). "
     "Returns: hash, height, time, confirmations, txs, size, weight, difficulty, previous/next hash, the first ten txids, MWEB summary, and block-stats (total fees, fee-rate percentiles, UTXO change).",
     {"type": "object", "properties": {"height": {"type": "integer", "description": "Block height (optional)"},
                                       "blockhash": {"type": "string", "description": "Block hash (optional; use instead of height)"}},
      "additionalProperties": False}, lambda a: t_ltc_block_summary(a.get("height"), a.get("blockhash"))),
    ("ltc_get_network_stats",
     "Litecoin network and node statistics from our own full node. "
     "When to use: network difficulty or hashrate, chain transaction throughput, node version, peers, uptime, relay fee or index health. "
     "Do not use: for fee advice (ltc_get_fee_rates), mempool depth (ltc_get_mempool_state) or a transaction lookup (ltc_get_transaction). "
     "Returns: difficulty, network_hashrate_hs, chain_tx_count_total, tx_rate_per_s, window_blocks/window_tx_count, protocol_version, client, connections, relay_fee_ltc_kvb, mempool_txs, uptime_s, indexes.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_ltc_get_network_stats()),
    ("eth_get_block",
     "One Ethereum block by number, tag (latest/finalized/safe) or hash: timestamp, transaction count, gas "
     "used against the limit, base fee, block builder and size. "
     "When to use: block-level context - how full is Ethereum right now, when a block was produced, what the "
     "base fee was, or which builder produced it. "
     "Do not use: for a transaction (eth_get_transaction) or for fees across blocks (eth_get_fee_rates). "
     "Returns: found, number, hash, parent_hash, timestamp, age_s, tx_count, gas_used, gas_limit, gas_used_pct, "
     "base_fee_gwei, miner, size_bytes. "
     "Boundary: served via managed external RPC; a miss means the block was not returned by upstream RPC, "
     "not proof of non-existence.",
     {"type": "object", "properties": {
        "height": {"description": "Block number (integer or hex), or a tag like latest / finalized / safe"},
        "block_hash": {"type": "string", "description": "0x + 64 hex block hash; takes precedence"}},
      "additionalProperties": False}, lambda a: t_eth_get_block(a.get("height"), a.get("block_hash"))),
    ("eth_get_logs",
     "Ethereum event logs over a block range, optionally filtered by contract address and event signature, "
     "with ERC-20 Transfer logs decoded (token, from, to, amount). "
     "When to use: find transfers or contract events in a window - 'who moved this token in the last N "
     "blocks', or watch a contract's activity without an indexer. "
     "Do not use: for a single transaction (eth_get_transaction) or to scan huge ranges (max 50 blocks per "
     "call; wide ranges auto-narrow to the latest 5 blocks if upstream RPC rejects them, and results truncate with a flag). "
     "Returns: filter, matched, returned, truncated, logs[] with block_number, tx_hash, address, topics, data "
     "and a decoded block for ERC-20 Transfers. "
     "Boundary: served via managed external RPC (default 5-block window, max 50 blocks per call; "
     "high-volume contracts may be auto-narrowed to the latest 5 blocks).",
     {"type": "object", "properties": {
        "from_block": {"description": "Integer or hex or tag; defaults to 4 blocks back (5-block window)"},
        "to_block": {"description": "Integer or hex or tag; defaults to latest"},
        "address": {"type": "string", "description": "Optional contract address filter"},
        "topic0": {"type": "string", "description": "Optional event signature hash filter"},
        "limit": {"type": "integer", "minimum": 1, "maximum": 1000, "description": "Max logs to return (default 50)"}},
      "additionalProperties": False},
     lambda a: t_eth_get_logs(a.get("from_block"), a.get("to_block"), a.get("address"),
                              a.get("topic0"), a.get("limit"))),
    ("zec_get_treestate",
     "Zcash shielded commitment-tree state: the Sapling, Orchard and Ironwood anchor roots at a given block. "
     "When to use: shielded-pool depth - how the shielded sets advance over time, or the anchor a wallet or "
     "prover needs to recognise. "
     "Do not use: for pool supplies (zec_get_pool_status) or a transaction (zec_get_transaction). "
     "Returns: block_hash, height, time, pools{sapling, orchard, ironwood}{final_root, final_state}.",
     {"type": "object", "properties": {"block_hash": {"type": "string", "description": "64 hex block hash"},
                                       "height": {"type": "integer", "description": "Block height instead of a hash"}},
      "additionalProperties": False}, lambda a: t_zec_get_treestate(a.get("block_hash"), a.get("height"))),
    ("zec_get_network_stats",
     "Zcash network and node state: mempool size and bytes, node version, difficulty, network hashrate, chain "
     "progress and disk, block subsidy, and the funding streams (including Zcash Community Grants). "
     "When to use: macro questions about Zcash - how much hashrate secures it, whether our node is caught up, "
     "what the block subsidy and funding allocations currently are. "
     "Do not use: for shielded-pool supplies (zec_get_pool_status) or our node's own sync state "
     "(zec_get_pool_status / chain_status). "
     "Returns: mempool, network, difficulty, network_hashrate_hs, blockchain, height, verification_progress, "
     "size_on_disk_gb, block_reward_zec, funding_streams[], lockbox_streams[].",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_zec_get_network_stats()),
    ("tron_list_proposals",
     "Tron governance proposals: id, proposer, state, approvals, expiry and the parameters they would change. "
     "When to use: governance or staking questions, or checking whether a chain-parameter change is pending. "
     "Do not use: for the current parameter values (tron_get_chain_economics) or the witness list "
     "(tron_list_witnesses). "
     "Returns: total_proposals, by_state{}, top_by_approvals[] with proposal_id, proposer, approvals, state, "
     "parameters{}.",
     {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 100,
        "description": "How many top proposals to return (default 20)"}},
      "additionalProperties": False}, lambda a: t_tron_list_proposals(a.get("limit"))),
    ("eth_get_transaction",
     "Ethereum transaction check by hash: success or reverted, gas used, fee paid, confirmations, whether the "
     "block is finalized, and any ERC-20 transfers decoded from the receipt logs (token, from, to, amount). "
     "When to use: did this ETH or ERC-20 payment actually settle, is it irreversible, who paid whom and how much. "
     "Do not use: for fee estimation (eth_get_fee_rates) . "
     "Returns: found, status, block_number, from, to, value_eth, gas_used, fee_eth, confirmations, finalized, "
     "erc20_transfers[]. A miss is reported as absent from *our* upstream RPC only - never as proof of non-existence. "
     "Boundary: served via managed external RPC; pending or very old transactions may occasionally miss "
     "depending on upstream provider indexing.",
     {"type": "object", "properties": {"txid": {"type": "string", "description": "0x + 64 hex transaction hash"}},
      "required": ["txid"], "additionalProperties": False}, lambda a: t_eth_transaction(a.get("txid"))),
    ("eth_get_fee_rates",
     "Ethereum fee market from our ETH RPC (external RPC): current and next base fee, priority-fee percentiles over the "
     "last blocks, and the estimated ETH cost of a plain transfer and of an ERC-20 transfer. "
     "When to use: pricing an Ethereum transaction, or deciding what tip gets included quickly. "
     "Do not use: for a specific payment (that is eth_get_transaction). "
     "Returns: base_fee_gwei, next_base_fee_gwei, base_fee_last_blocks_gwei, priority_percentiles_gwei, "
     "estimated_cost{simple_eth_transfer_21000_gas_eth, erc20_transfer_65000_gas_eth}.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_eth_fee_rates()),
    ("eth_get_account",
     "Ethereum account state from our ETH RPC (external RPC): ETH balance, nonce, and whether the address is a contract. "
     "When to use: balance and account type before sizing a transfer, or telling an EOA from a contract. "
     "Do not use: for ERC-20 token balances (eth_read_contract with balanceOf) or address risk scoring. "
     "Returns: address, balance_eth, nonce, is_contract, code_size_bytes.",
     {"type": "object", "properties": {"address": {"type": "string", "description": "0x + 40 hex address"}},
      "required": ["address"], "additionalProperties": False}, lambda a: t_eth_account(a.get("address"))),
    ("eth_read_contract",
     "Read-only (eth_call) against any Ethereum contract, executed by our ETH RPC (external RPC). ERC-20 helpers "
     "balanceOf / allowance / decimals / symbol / name / totalSupply are built in; any other function can be "
     "called by passing its 4-byte `selector` plus ABI-encoded `parameter`. Nothing is signed or written. "
     "When to use: an agent needs an on-chain value without trusting a third-party API - a USDT/USDC balance, "
     "token decimals, an allowance, or any view function. "
     "Do not use: to send a transaction (this never writes), or for a historical balance. "
     "Returns: ok, contract, function, selector, output_type, value, value_human for known-decimals tokens.",
     {"type": "object", "properties": {
        "contract": {"type": "string", "description": "0x + 40 hex contract address"},
        "function": {"type": "string", "description": "balanceOf | allowance | decimals | symbol | name | totalSupply, or a label for a raw selector"},
        "argument": {"type": "string", "description": "Ethereum address argument (balanceOf / allowance)"},
        "argument2": {"type": "string", "description": "Second address argument (allowance)"},
        "selector": {"type": "string", "description": "Explicit 4-byte selector hex for non-ERC-20 calls"},
        "parameter": {"type": "string", "description": "ABI-encoded parameter hex (with an explicit selector)"},
        "output_type": {"type": "string", "enum": ["uint256", "address", "string", "bool"]}},
      "required": ["contract", "function"], "additionalProperties": False},
     lambda a: t_eth_read_contract(a.get("contract"), a.get("function"), a.get("argument"),
                                   a.get("argument2"), a.get("selector"), a.get("parameter"),
                                   a.get("output_type"))),
    ("zec_get_transaction",
     "Zcash transaction check by txid from our own Zebra node: confirmations, block height and time, whether it "
     "is in the active chain, size, and how much of it is transparent versus shielded. "
     "When to use: did this ZEC payment land, how deep is it, and does it involve shielded inputs/outputs. "
     "Do not use: to learn shielded amounts or parties - shielded values are hidden by the protocol and only a "
     "viewing key held by a party to the transaction can read them; this tool reports the shielded *shape* "
     "(spend/output/action counts) and says so explicitly rather than guessing. "
     "Returns: found, confirmations, block_height, block_hash, block_time, in_active_chain, size_bytes, "
     "transparent{inputs, outputs, total_output_zec}, shielded{sapling_spends, sapling_outputs, orchard_actions}, "
     "has_shielded_component, not_disclosed_by_protocol[].",
     {"type": "object", "properties": {"txid": {"type": "string", "description": "64 hex char Zcash transaction id"}},
      "required": ["txid"], "additionalProperties": False}, lambda a: t_zec_transaction(a.get("txid"))),
    ("tron_get_node_status",
     "TRON node state from external RPC: tip height, finalized (solidity) height and how far "
     "solidity lags, peers, client version, transactions in the tip block. "
     "When to use: is the TRON node we operate synced and healthy, and how far behind is the finalized state. "
     "Do not use: for historical blocks or transactions - historical reads are available through external RPC. "
     "Returns: height, solidity_height, solidity_lag_blocks, age_s, tx_in_tip_block, peer_count, client_version.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_tron_node_status()),
    ("tron_get_block",
     "One Tron block by height or block id, read via external RPC: producer, timestamp, transaction count "
     "split by contract type, and the tx ids in it. "
     "When to use: inspect a specific block, or confirm which block a transaction landed in. "
     "Do not use: for the tip only (tron_get_current_block) or for a transaction itself (tron_get_transaction). "
     "Boundary: Tron reads use external RPC with full history. An empty result "
     "means 'outside our window', NOT 'the block does not exist'. "
     "Returns: found, number, block_id, parent_hash, timestamp_ms, tx_count, tx_by_type, producer_address, "
     "tx_ids, retention_window.",
     {"type": "object", "properties": {"height": {"type": "integer", "description": "Block height"},
        "block_id": {"type": "string", "description": "Block id (64 hex chars); takes precedence over height"}},
      "additionalProperties": False}, lambda a: t_tron_block(a.get("height"), a.get("block_id"))),
    ("tron_get_transaction",
     "One Tron transaction by txid: success or reverted, energy used, the call it made, and - this is the "
     "important part - any TRC-20 transfers decoded from the receipt logs (token, from, to, amount). "
     "When to use: did this USDT payment really land, for how much, from whom, and is it finalized. "
     "Do not use: for address risk scoring (tron_check_address_risk) or for blocks (tron_get_block). "
     "Boundary: Tron reads use external RPC with full history; an empty result means 'not found "
     "our window', NOT 'the payment did not arrive' - fall back to an indexer before saying a payment is missing. "
     "Returns: found, block_number, status, contract_type, owner/to/contract_address, amount_trx, "
     "trc20_transfers[], energy_used, confirmations, finalized, retention_window.",
     {"type": "object", "properties": {"txid": {"type": "string", "description": "64 hex char Tron transaction id"}},
      "required": ["txid"], "additionalProperties": False}, lambda a: t_tron_transaction(a.get("txid"))),
    ("tron_get_current_block",
     "The current (tip) TRON block: number, id, parent, timestamp, transaction count and a breakdown by "
     "contract type, plus the producing witness. "
     "When to use: how busy TRON is right now, what is in the block being produced, who produced it. "
     "Do not use: to fetch an older block - external RPC serves both tip and historical blocks. "
     "Returns: number, block_id, parent_hash, timestamp_ms, age_s, tx_count, tx_by_type, producer_address.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_tron_current_block()),
    ("tron_get_account",
     "TRON account state read via external RPC: TRX balance, whether the account is activated, "
     "energy and bandwidth (used / limit), whether it is a witness, and account age. "
     "When to use: TRX balance and resource state before sizing a transfer, or checking whether an address exists on chain. "
     "Do not use: for USDT/TRC-20 token balances (use tron_read_contract with balanceOf) or for address risk "
     "scoring (that is tron_check_address_risk). "
     "Returns: found, address, trx_balance, name, created_ms, last_operation_ms, is_witness, has_code, energy, bandwidth.",
     {"type": "object", "properties": {"address": {"type": "string",
        "description": "TRON address, base58 (T...) or 41-hex"}}, "required": ["address"],
      "additionalProperties": False}, lambda a: t_tron_account(a.get("address"))),
    ("tron_get_contract",
     "TRON contract metadata: name, creator, whether its ABI is published on chain, the function list, "
     "code hash and whether it looks like a TRC-20. "
     "When to use: before calling a contract, or to tell an unverified contract from a published one. "
     "Do not use: for risk/backdoor analysis (that is tron_check_address_risk). "
     "Returns: found, address, name, creator, has_abi, abi_entry_count, is_trc20, functions, code_hash.",
     {"type": "object", "properties": {"address": {"type": "string", "description": "TRON contract address"}},
      "required": ["address"], "additionalProperties": False}, lambda a: t_tron_contract(a.get("address"))),
    ("tron_read_contract",
     "Read-only (constant) call against any TRON contract, executed via external RPC. TRC-20 helpers "
     "balanceOf / allowance / decimals / symbol / name / totalSupply are built in; any other function can be "
     "called with a raw selector plus ABI-encoded parameter. No state is changed and no key is involved. "
     "When to use: an agent needs an on-chain value without trusting a third-party API - USDT balance of an "
     "address, token decimals, an allowance, or any view function. "
     "Do not use: to send a transaction (this never writes), or to look up a historical balance. "
     "Returns: ok, contract, function, output_type, value (decoded), value_human for 6-decimal tokens, raw, energy_used.",
     {"type": "object", "properties": {
        "contract": {"type": "string", "description": "Contract address (base58 or 41-hex)"},
        "function": {"type": "string", "description": "balanceOf | allowance | decimals | symbol | name | totalSupply, or a raw selector like 'foo(uint256)'"},
        "argument": {"type": "string", "description": "TRON address argument (for balanceOf / allowance)"},
        "argument2": {"type": "string", "description": "Second address argument (for allowance)"},
        "parameter": {"type": "string", "description": "Raw ABI-encoded parameter hex, for raw selectors"},
        "output_type": {"type": "string", "enum": ["uint256", "address", "string", "bool"]}},
      "required": ["contract", "function"], "additionalProperties": False},
     lambda a: t_tron_read_contract(a.get("contract"), a.get("function"), a.get("argument"),
                                    a.get("argument2"), a.get("parameter"), a.get("output_type"))),
    ("tron_get_chain_economics",
     "TRON chain economics straight off our node: energy price (sun per energy unit), transaction fee, "
     "account creation fee, witness pay per block, total energy and bandwidth limits, maintenance interval "
     "and the next maintenance time, unfreeze delay. "
     "When to use: working out what a transaction will actually cost in TRX, or how TRON's resource market "
     "is currently priced. "
     "Do not use: for Bitcoin fees (btc_get_fee_rates). "
     "Returns: energy_fee_sun_per_unit, transaction_fee_sun, create_account_fee_trx, witness_pay_per_block_trx, "
     "maintenance_interval_s, next_maintenance_ms, unfreeze_delay_days, latest_energy_price.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_tron_chain_economics()),
    ("tron_list_witnesses",
     "TRON super representatives and candidates: who is producing blocks, how many they produced, how many "
     "they missed, votes and websites - read via external RPC. "
     "When to use: governance or staking questions about TRON, or checking the health of block production. "
     "Do not use: for account balances (tron_get_account). "
     "Returns: registered_witnesses, active_block_producers, top_by_blocks_produced[] with address, url, "
     "blocks_produced, blocks_missed, votes, in_active_set.",
     {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 200,
        "description": "How many top producers to return (default 30)"}},
      "additionalProperties": False}, lambda a: t_tron_list_witnesses(a.get("limit"))),
    ("robotbase_services",
     "Live availability of every service behind the RobotBase gateway: the chain nodes, Web3 Agent Hub, AITOKENS and MCP itself. "
     "When to use: an overall platform health check, or finding which service is down. "
     "Do not use: for a single chain's node state (chain_status) or its capability boundary (robotbase_capabilities). "
     "Returns: services[] {name, ok, detail} plus an overall ok flag.",
     {"type": "object", "properties": {}, "additionalProperties": False}, lambda a: t_robotbase_services()),
    ("tron_check_address_risk",
     "TRON address risk intelligence: judicial and black-market labels, account profile and a 0-100 safety score. "
     "When to use: before accepting USDT from a counterparty - OTC settlement, merchant payout, or any "
     "agent that must not receive tainted funds; also to sanity-check an address you are about to pay. "
     "Do not use: to confirm that a specific transfer arrived (that is tron_verify_usdt_transfer). "
     "Returns: risk_level (low|medium|high|unknown), safety_score, hit_flags (sanctioned / money_laundering / "
     "mixer / cybercrime / phishing / blacklist_doubt ...), malicious_contracts_created, account {activated, "
     "age_days, balance_trx, is_contract, trc20_holdings}, not_covered[] and a disclaimer. "
     "Metered: 100 free calls/day per IP, then 0.01 USDC per call over x402. There is no API key: "
     "the 402 answer carries the machine-readable terms in structuredContent.accepts[].",
     {"type": "object", "properties": {"address": {"type": "string",
                                                   "description": "TRON base58 address (T...)"}},
      "required": ["address"], "additionalProperties": False},
     lambda a: t_tron_check_address_risk(a.get("address"))),
    ("tron_verify_usdt_transfer",
     "TRC-20 USDT settlement check by transaction id: did it land, is it irreversible, how much, from and to whom. "
     "When to use: an agent or a merchant must confirm a USDT payment before releasing value - this is the "
     "settlement check that closes an automated trade loop. "
     "Do not use: to assess the counterparty (that is tron_check_address_risk). "
     "Data source: external RPC "
     "(sub-second, no third party); it falls back to external RPC automatically for older transactions, and says "
     "which one answered in `source`. A local miss is never reported as 'not found' by itself. "
     "Returns: found, status (SUCCESS|FAILED), finalized (present on the solidity/irreversible chain), "
     "confirmations, blocks_until_finality, block_number, block_time_utc, amount_usdt, from, to, fee_trx, "
     "checks {}, verified and a plain-language verdict. Pass expected_to / expected_amount_usdt to have the "
     "recipient and amount matched for you. "
     "Metered: 100 free calls/day per IP, then 0.01 USDC per call over x402. There is no API key: "
     "the 402 answer carries the machine-readable terms in structuredContent.accepts[].",
     {"type": "object", "properties": {"txid": {"type": "string", "description": "TRON transaction id (64 hex chars)"},
                                       "expected_to": {"type": "string", "description": "Optional: the recipient you expect"},
                                       "expected_amount_usdt": {"type": "number", "description": "Optional: the USDT amount you expect"}},
      "required": ["txid"], "additionalProperties": False},
     lambda a: t_tron_verify_usdt_transfer(a.get("txid"), a.get("expected_to"), a.get("expected_amount_usdt"))),
]


# ---- 2026-10-18: CyberLibrary tools bundled into RobotBase MCP (proxied to the 9301 internal bridge) ----
LIBRARY_INTERNAL = os.environ.get("RB_LIBRARY_INTERNAL", "http://10.210.254.120/internal/mcp")


_LIB_TTL = {
    "cyberlibrary_catalog_index": 300, "cyberlibrary_language_shard": 300,
    "cyberlibrary_book_meta": 300, "cyberlibrary_get_toc": 300,
    "cyberlibrary_cite": 300, "cyberlibrary_service_info": 300,
    "cyberlibrary_get_chapter": 300, "cyberlibrary_get_markdown": 300,
    "cyberlibrary_get_chunks": 300, "cyberlibrary_search_books": 60,
    "cyberlibrary_fulltext_search": 60, "cyberlibrary_search_passages": 60,
    "cyberlibrary_rag_context": 60, "cyberlibrary_semantic_search": 60,
    "cyberlibrary_verify_quote": 60,
}


def _library_call(name, args):
    """Forward one CyberLibrary tool call to the 9301/9302 internal bridge.

    The bridge is LAN-only and marked X-Internal, so the CyberLibrary side does no
    billing of its own: RobotBase is the single paid surface.
    2026-10-19 (QA P2-12): cache successful read results briefly - passages/full-text
    used to take 8-27s, so retries of the same query were needlessly expensive.
    """
    key = "lib:%s:%s" % (name, hashlib.sha256(
        json.dumps(args or {}, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:16])
    ttl = _LIB_TTL.get(name, 120)
    def _do():
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": {"name": name, "arguments": args or {}}}).encode()
        req = urllib.request.Request(
            LIBRARY_INTERNAL, data=body, method="POST",
            headers={"Content-Type": "application/json",
                     "Accept": "application/json, text/event-stream",
                     "Host": "www.cyberlibrary.org"})
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                return json.loads(r.read() or b"{}")
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError("CyberLibrary backend unavailable: %s" % str(exc)[:160])

    def _fetch():
        out = _do()
        if out.get("error"):
            raise RuntimeError(str((out["error"] or {}).get("message") or "library error")[:300])
        res = out.get("result")
        if not isinstance(res, dict):
            return res if res is not None else {}
        inner_err = bool(res.get("isError"))
        text = ""
        try:
            text = str((res.get("content") or [{}])[0].get("text") or "")
        except Exception:  # noqa: BLE001
            text = ""
        if inner_err:
            return {"error": (text.strip() or "library error")[:400], "tool": name,
                    "checked": False, "_no_charge": True}
        sc = res.get("structuredContent")
        if isinstance(sc, dict) and sc:
            return sc
        if text:
            try:
                parsed = json.loads(text)
                return parsed if isinstance(parsed, (dict, list)) else {"result": parsed}
            except Exception:  # noqa: BLE001
                return {"text": text, "format": "text"}
        return res

    try:
        result = cached(key, ttl, _fetch)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(str(exc)[:300])
    if isinstance(result, dict) and result.get("error"):
        with _cache_lock:                 # never cache an error payload
            _cache.pop(key, None)
    if isinstance(result, (dict, list)):
        return json.loads(json.dumps(result, ensure_ascii=False, default=str))
    return result

# ---- 2026-10-18: CyberLibrary tools bundled into RobotBase MCP (proxied to 9301 internal bridge) ----
LIBRARY_TOOL_SPECS = [
    ('cyberlibrary_catalog_index', 'Every language catalog in Cyber Library with item counts and the corpus generation date. When to use: first call in any session - it tells you which languages exist and how large each is, so you can pick a language before fetching a shard. Do not use: to list actual books (call cyberlibrary_language_shard) or to read a book (call cyberlibrary_get_markdown / cyberlibrary_get_chapter). Returns: {generated_at, total_items, readable_items, languages[]} where each language entry carries {lang, total_items, url|pages}.', {'type': 'object', 'properties': {}}, lambda a, _n='cyberlibrary_catalog_index': _library_call(_n, a)),
    ('cyberlibrary_language_shard', "One page of the book catalog for a language. Large languages are paginated (for example en = 25 pages x 2500 books); small languages are a single shard. When to use: browse or sample what a language holds, or locate a book title. Do not use: to search by keyword across the whole corpus (that is the planned cyberlibrary_fulltext_search) or to get one book's metadata when you already know its slug (call cyberlibrary_book_meta). Returns: {lang, page, total_pages, total_items, count, books[]} with books trimmed to `limit`.", {'type': 'object', 'properties': {'lang': {'type': 'string', 'description': 'Language code, e.g. en, zh-cn, zh-tw, de.'}, 'page': {'type': 'integer', 'description': '1-based page for paginated languages. Default 1.'}, 'limit': {'type': 'integer', 'description': 'Max books to return (1-2500). Default 100.'}}, 'required': ['lang']}, lambda a, _n='cyberlibrary_language_shard': _library_call(_n, a)),
    ('cyberlibrary_book_meta', 'Metadata for exactly one book: title, author, genre, chapter count, word count, source URL and every access URL (HTML page, Markdown mirror, first chapter). When to use: you have a lang+slug and need to decide whether the book is worth fetching, or you need chapter_count before pulling a specific chapter. Do not use: to read content (call cyberlibrary_get_chapter or cyberlibrary_get_markdown). Returns: one catalog record object.', {'type': 'object', 'properties': {'lang': {'type': 'string', 'description': 'Language code, e.g. zh-cn.'}, 'slug': {'type': 'string', 'description': 'Book slug from the catalog, e.g. 23825.'}}, 'required': ['lang', 'slug']}, lambda a, _n='cyberlibrary_book_meta': _library_call(_n, a)),
    ('cyberlibrary_get_toc', 'Table of contents for one book: ordered chapters with their real titles. When to use: right after cyberlibrary_book_meta, to pick which chapter to read; this is the cheapest way to survey a long book (single HTML read regardless of chapter count). Do not use: to read prose (call cyberlibrary_get_chapter). Returns: {lang, slug, total_chapters, page, total_pages, chapters[{chapter, title, url}]}.', {'type': 'object', 'properties': {'lang': {'type': 'string'}, 'slug': {'type': 'string'}, 'page': {'type': 'integer', 'description': '1-based page of the chapter list. Default 1.'}, 'per_page': {'type': 'integer', 'description': 'Chapters per page (1-500). Default 100.'}}, 'required': ['lang', 'slug']}, lambda a, _n='cyberlibrary_get_toc': _library_call(_n, a)),
    ('cyberlibrary_get_chapter', 'Clean Markdown of a single chapter - the recommended way to put Cyber Library text into an agent context. Chapter 0/1 are both accepted for the opening chapter. When to use: after cyberlibrary_get_toc, to read the specific chapter you care about without pulling the whole book. Do not use: to read an entire book in one shot (use cyberlibrary_get_markdown, but mind the size). Returns: {chapter, title, chars_total, chars_returned, truncated, markdown, markdown_url}.', {'type': 'object', 'properties': {'lang': {'type': 'string'}, 'slug': {'type': 'string'}, 'chapter': {'type': 'integer', 'description': 'Chapter number from cyberlibrary_get_toc.'}, 'max_chars': {'type': 'integer', 'description': 'Truncate Markdown to this many characters (1000-100000). Default 20000.'}}, 'required': ['lang', 'slug', 'chapter']}, lambda a, _n='cyberlibrary_get_chapter': _library_call(_n, a)),
    ('cyberlibrary_get_markdown', "Whole-book Markdown mirror, including the book's own metadata header and summary. When to use: you need the complete text and have checked chapter_count/word_count via cyberlibrary_book_meta, or you specifically want the book-level summary block. Do not use: for long books where you only need part of the text - prefer cyberlibrary_get_toc + cyberlibrary_get_chapter, which is far cheaper. Returns: {chars_total, chars_returned, truncated, markdown, markdown_url}.", {'type': 'object', 'properties': {'lang': {'type': 'string'}, 'slug': {'type': 'string'}, 'max_chars': {'type': 'integer', 'description': 'Truncate to this many characters (1000-200000). Default 40000.'}}, 'required': ['lang', 'slug']}, lambda a, _n='cyberlibrary_get_markdown': _library_call(_n, a)),
    ('cyberlibrary_cite', 'Ready-to-paste citation for one book: title, author, canonical page URL, Markdown URL, license and the public-domain territory notice. When to use: before quoting or summarising a book, so the answer carries a verifiable source. Do not use: to fetch content (use cyberlibrary_get_chapter). Returns: {title, author, page_url, markdown_url, license, source_url, citation, notice}.', {'type': 'object', 'properties': {'lang': {'type': 'string'}, 'slug': {'type': 'string'}}, 'required': ['lang', 'slug']}, lambda a, _n='cyberlibrary_cite': _library_call(_n, a)),
    ('cyberlibrary_search_books', 'Search the catalog by title or author within one language, returning matching book records (title, author, lang, slug, chapter_count, word_count and URLs). When to use: you have a title or author and need the lang+slug that every other tool requires. Do not use: to find words inside the text of books - that is cyberlibrary_fulltext_search. Returns: {query, lang, searched_languages, matches_returned, books[\']}.', {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Substring matched against title and author (case-insensitive).'}, 'lang': {'type': 'string', 'description': 'Language code to search in (required), e.g. en, zh-cn.'}, 'limit': {'type': 'integer', 'description': 'Max books to return (1-100). Default 20.'}}, 'required': ['query', 'lang']}, lambda a, _n='cyberlibrary_search_books': _library_call(_n, a)),
    ('cyberlibrary_fulltext_search', 'Full-text search inside the actual book text (a 26 GB corpus of chapter Markdown), returning the matching passage plus the book, chapter and canonical source URL for each hit. When to use: you need to locate where a phrase, name or quotation occurs in the corpus, or to ground an answer in a verifiable passage. Do not use: to find a book by title (call cyberlibrary_search_books, which is far cheaper). Strongly prefer passing lang: English alone is 79% of the corpus (20.4 GB), so a language-scoped search is typically 10-100x faster and more relevant. Returns: {query, lang, searched_languages, skipped_languages, scanned_mb, elapsed_ms, results[{lang, book, chapter, source_url, match, snippet}]}.', {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Literal phrase to find (2-120 chars, case-insensitive).'}, 'lang': {'type': 'string', 'description': 'Language code to search within (strongly recommended), e.g. zh-cn, en, fr.'}, 'limit': {'type': 'integer', 'description': 'Max passages to return (1-50). Default 10.'}, 'snippet_chars': {'type': 'integer', 'description': 'Characters of context around each hit (100-2000). Default 400.'}}, 'required': ['query']}, lambda a, _n='cyberlibrary_fulltext_search': _library_call(_n, a)),
    ('cyberlibrary_service_info', 'Discovery endpoints for Cyber Library: MCP endpoint, tools list, Server Card, usage stats, catalog API, llms.txt / llms-full manifest, OpenAPI and the HTML search UI. When to use: you need a machine-readable entry point or want to know what else this service exposes. Do not use: for book data itself. Returns: a flat map of named endpoint URLs plus version and citation guidance.', {'type': 'object', 'properties': {}}, lambda a, _n='cyberlibrary_service_info': _library_call(_n, a)),
    ('cyberlibrary_get_chunks', 'Stable paragraph-level chunks for one book, each with a permanent chunk_id (lang:slug:chapter:para), citation text and canonical URL. When to use: you need RAG-ready passages with deterministic IDs instead of whole chapters, or you want to cache/index exact passages. Do not use: to read a whole chapter (cyberlibrary_get_chapter) or to search across books (cyberlibrary_verify_quote / cyberlibrary_fulltext_search). Returns: {lang, slug, title, license, corpus_version, total_chunks, chunks[{chunk_id, chapter, para, text, citation, url}]}.', {'type': 'object', 'properties': {'lang': {'type': 'string', 'description': 'Language code, e.g. zh-cn, en.'}, 'slug': {'type': 'string', 'description': 'Book slug from the catalog.'}, 'chapter': {'type': 'integer', 'description': 'Optional chapter number; omit for the whole book.'}, 'start': {'type': 'integer', 'description': '1-based chunk offset. Default 1.'}, 'limit': {'type': 'integer', 'description': 'Chunks to return (1-100). Default 50.'}, 'max_chars': {'type': 'integer', 'description': 'Per-chunk character cap (200-8000). Default 2000.'}}, 'required': ['lang', 'slug']}, lambda a, _n='cyberlibrary_get_chunks': _library_call(_n, a)),
    ('cyberlibrary_verify_quote', 'Verify whether a quotation actually occurs in the Cyber Library corpus and return the exact passage, book, chapter, permanent chunk_id and citation. When to use: before citing a quotation, to catch model hallucination, or to ground a claim in a verifiable source. Do not use: to find a book by title (cyberlibrary_search_books) or to read a chapter (cyberlibrary_get_chapter). Matching is exact substring first, then fuzzy (>=90% of the quote). Returns: {quote, verified, match_type, best_score, matches[{chunk_id, score, title, chapter, para, citation, url, license}], corpus_version}.', {'type': 'object', 'properties': {'quote': {'type': 'string', 'description': 'Quotation to verify (4-500 chars).'}, 'lang': {'type': 'string', 'description': 'Optional language filter, e.g. zh-cn, en.'}, 'slug': {'type': 'string', 'description': 'Optional book slug to restrict the search.'}, 'limit': {'type': 'integer', 'description': 'Max matches (1-20). Default 5.'}}, 'required': ['quote']}, lambda a, _n='cyberlibrary_verify_quote': _library_call(_n, a)),
    ('cyberlibrary_search_passages', 'Ranked passage retrieval over the paragraph index (BM25). Use a natural-language or keyword query to find the most relevant passages across books, with the book, chapter, chunk_id, citation, license and source URL for each hit. When to use: you need evidence passages for a question rather than a literal phrase match. Do not use: to verify an exact quotation (cyberlibrary_verify_quote) or to read a whole book (cyberlibrary_get_chunks). Pass lang when known (faster/more precise). Returns: {query, matched, candidates, corpus_version, results[{chunk_id, score, lang, slug, title, chapter, para, citation, url, license, snippet}]}. Note: BM25 lexical ranking; a neural semantic layer is planned.', {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Natural-language or keyword query (2-120 chars).'}, 'lang': {'type': 'string', 'description': 'Optional language filter, e.g. zh-cn, en.'}, 'slug': {'type': 'string', 'description': 'Optional book slug to restrict the search.'}, 'limit': {'type': 'integer', 'description': 'Max passages (1-20). Default 10.'}, 'snippet_chars': {'type': 'integer', 'description': 'Snippet length (100-1000). Default 300.'}}, 'required': ['query']}, lambda a, _n='cyberlibrary_search_passages': _library_call(_n, a)),
    ('cyberlibrary_rag_context', 'Retrieve ranked passages for a question and pack them into a token budget, ready to paste into an agent context. Each passage carries a permanent chunk_id, book/chapter/paragraph, citation, license and source URL, plus a packed context string and citations index. When to use: you are building a RAG answer and need grounded evidence with citations, without assembling chunks yourself. Do not use: to verify an exact quotation (cyberlibrary_verify_quote) or to read a whole book (cyberlibrary_get_chunks). Returns: {query, lang, budget_tokens, used_tokens, passages_returned, corpus_version, context, passages[], citations[]}.', {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Question or keywords (2-300 chars).'}, 'lang': {'type': 'string', 'description': 'Optional language filter, e.g. zh-cn, en.'}, 'budget_tokens': {'type': 'integer', 'description': 'Approximate context budget (300-12000). Default 2000.'}, 'limit': {'type': 'integer', 'description': 'Max passages (1-30). Default 12.'}, 'snippet_chars': {'type': 'integer', 'description': 'Per-passage character cap (200-2000). Default 900.'}}, 'required': ['query']}, lambda a, _n='cyberlibrary_rag_context': _library_call(_n, a)),
    ('cyberlibrary_semantic_search', 'Semantic passage search over a neural embedding index: describe what you are looking for in natural language and get the closest passages, each with a permanent chunk_id, book/chapter/paragraph, citation, license and source URL. When to use: keyword/BM25 search misses paraphrases or themes ("a story about a soldier returning from war", "清代公案小说里的侠客"). Do not use: to verify an exact quotation (cyberlibrary_verify_quote) or to read a whole book (cyberlibrary_get_chunks). Falls back to BM25 if the embedding service is down. Returns: {query, lang, backend, total_vectors, corpus_version, results[{chunk_id, score, title, author, chapter, para, citation, url, license, snippet}]}.', {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Natural-language description (2-300 chars).'}, 'lang': {'type': 'string', 'description': 'Optional language filter, e.g. zh-cn, en.'}, 'limit': {'type': 'integer', 'description': 'Max passages (1-30). Default 10.'}}, 'required': ['query']}, lambda a, _n='cyberlibrary_semantic_search': _library_call(_n, a)),
    ('cyberlibrary_search', 'Unified CyberLibrary search: one query, automatic language, BM25 + neural semantic fusion (RRF), returning the most relevant passages with stable chunk IDs, citations, licenses and source URLs, plus an answerable/confidence signal. When to use: first choice when you do not want to decide between keyword and semantic search. Modes: auto (default, both), keyword (exact terms/names), semantic (paraphrase/theme). Options: lang, limit, snippet_chars. Returns: {query, lang, mode_requested, mode_used, answerable, confidence, corpus_version, results[{chunk_id, score, sources, title, author, chapter, para, citation, url, license, snippet}], next_actions}.', {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Question, phrase or theme (2-300 chars).'}, 'lang': {'type': 'string', 'description': 'Optional language filter, e.g. zh-cn, en.'}, 'mode': {'type': 'string', 'enum': ['auto', 'keyword', 'semantic'], 'description': 'Default auto.'}, 'limit': {'type': 'integer', 'description': 'Max passages (1-30). Default 10.'}, 'snippet_chars': {'type': 'integer', 'description': 'Snippet length (100-1000). Default 400.'}}, 'required': ['query']}, lambda a, _n='cyberlibrary_search': _library_call(_n, a)),
]
LIBRARY_TOOLS = tuple(_s[0] for _s in LIBRARY_TOOL_SPECS)
TOOLS.extend(LIBRARY_TOOL_SPECS)
RISK_TOOLS = RISK_TOOLS + LIBRARY_TOOLS

def _env_int(name, default):
    try:
        return int(str(os.environ.get(name, "")).strip() or default)
    except (TypeError, ValueError):
        return default



# ---- 2026-10-23: five cross-audience trend tools (one implementation, three editions) ----
TREND_TOOLS = ("prediction_market_odds", "crypto_trending", "dev_trending",
               "social_hot", "attention_trend")


class TrendRateLimited(Exception):
    pass


TREND_FREE = _env_int("RB_TREND_FREE", 100)
TREND_GLOBAL = _env_int("RB_TREND_GLOBAL", 2000)
TREND_RATE_PER_MIN = _env_int("RB_TREND_RATE_PER_MIN", 20)
_TREND_RL = {}
_TREND_RL_LOCK = threading.Lock()


def _trend_quota_cfg(name):
    return "t:" + EDITION, TREND_FREE, "__global_trend__", TREND_GLOBAL


def _trend_quota(name, consume=False):
    """Return (allowed, used, limit) for the trend quota bucket."""
    prefix, limit, gkey, glimit = _trend_quota_cfg(name)
    h = prefix + ":" + hashlib.sha256(_quota_subject().encode()).hexdigest()[:16]
    d = _bj_day()
    con = _db(RISK_DB)
    try:
        row = con.execute("SELECT used FROM risk_quota WHERE day=? AND ip_hash=?", (d, h)).fetchone()
        used = int(row["used"]) if row else 0
        g = con.execute("SELECT used FROM risk_quota WHERE day=? AND ip_hash=?", (d, gkey)).fetchone()
        gused = int(g["used"]) if g else 0
        if gused >= glimit:
            return False, max(used, limit), limit
        if not consume:
            return used < limit, used, limit
        if used >= limit:
            return False, used, limit
        con.execute("INSERT INTO risk_quota(day,ip_hash,used) VALUES(?,?,1) "
                    "ON CONFLICT(day,ip_hash) DO UPDATE SET used=used+1", (d, h))
        con.execute("INSERT INTO risk_quota(day,ip_hash,used) VALUES(?,?,1) "
                    "ON CONFLICT(day,ip_hash) DO UPDATE SET used=used+1", (d, gkey))
        con.commit()
        return True, used + 1, limit
    finally:
        con.close()


def _trend_gate(name):
    ok, used, limit = _trend_quota(name, False)
    if not ok:
        raise PaymentRequired(
            "Payment Required. The free trend allowance for %s is %d calls/day per IP and is used up "
            "for today (Beijing time, resets 00:00 Asia/Shanghai). Pay in USDC with x402: read accepts[] "
            "from structuredContent, sign one EIP-3009 authorization, and retry this same call with it in "
            "params._meta[\"x402/payment\"]. There is no API key." % (name, limit))
    return _meter_payload(used, limit, pending=True)


def _trend_rate_ok():
    ip = _quota_subject() or "unknown"
    now = time.time()
    with _TREND_RL_LOCK:
        win = _TREND_RL.setdefault(ip, [])
        win[:] = [t for t in win if now - t < 60]
        if len(win) >= TREND_RATE_PER_MIN:
            return False
        win.append(now)
    return True


def _call_trend_tool(name, fn, args):
    gate = _trend_gate(name)
    tier = gate.get("free_tier") or {}
    used_before, limit = int(tier.get("used_today", 0)), int(tier.get("limit_per_day", -1))
    if not _trend_rate_ok():
        raise TrendRateLimited("trend tools are limited to %d calls/min per IP; retry after 60s"
                               % TREND_RATE_PER_MIN)
    out = fn(args or {})
    units = 1
    if isinstance(out, dict):
        try:
            units = max(1, min(5, int(out.pop("_units", 1))))
        except (TypeError, ValueError):
            units = 1
    no_charge = isinstance(out, dict) and bool(out.pop("_no_charge", False))
    if limit < 0:
        meter = _meter_payload(0, -1)
    elif no_charge:
        meter = _meter_payload(used_before, limit, pending=True, charged=False)
    else:
        used = used_before
        for _i in range(units):
            ok, used, _l = _trend_quota(name, True)
            if not ok:
                break
        meter = _meter_payload(used, limit)
        meter["free_tier"]["charged_this_call"] = True
    if isinstance(out, dict):
        out["_metering"] = meter
    else:
        out = {"result": out, "_metering": meter}
    return out
# ---- 2026-10-23: trend/economy tools for Web3 / Dev / Content editions ----
# All upstream calls are read-only. Direct egress is used where it works; blocked
# sources go through the private trends egress (fra) configured with RB_EGRESS_*.
EGRESS_BASE = os.environ.get("RB_EGRESS_URL", "http://127.0.0.1:8787").rstrip("/")
EGRESS_TOKEN = os.environ.get("RB_EGRESS_TOKEN", "").strip()
if not EGRESS_TOKEN:
    try:
        with open("/root/.config/rb-trends/egress.token", encoding="utf-8") as _fh:
            EGRESS_TOKEN = _fh.read().strip()
    except OSError:
        pass
_TREND_UA = "RobotBaseMCP/0.32 (+https://robotbase.cc/mcp)"


def _trend_read_body(resp):
    """读响应并按 Content-Encoding 解压（跨境链路上 gzip 能把 782KB 压到 117KB）。"""
    raw = resp.read()
    enc = (resp.headers.get("Content-Encoding") or "").lower()
    if "gzip" in enc:
        raw = gzip.decompress(raw)
    elif "deflate" in enc:
        try:
            raw = zlib.decompress(raw)
        except zlib.error:
            raw = zlib.decompress(raw, -zlib.MAX_WBITS)
    return raw.decode("utf-8", "replace")


def _trend_http_text(url, timeout=15, headers=None):
    h = {"User-Agent": _TREND_UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return _trend_read_body(r)


_TREND_PROXY = os.environ.get("RB_TREND_PROXY", "http://10.210.254.101:18084").strip()
# 2026-11-02: 香港 VPS 第二兜底出口（9109:18086 CONNECT 桥 → 100.125.132.24:1080 SOCKS5）
_TREND_PROXY_HK = os.environ.get("RB_TREND_PROXY_HK", "http://10.210.254.101:18086").strip()


def _trend_proxy_via(proxy, url, timeout=25):
    if not proxy:
        raise RuntimeError("proxy disabled")
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
    req = urllib.request.Request(url, headers={"User-Agent": _TREND_UA, "Accept": "*/*",
                                                "Accept-Encoding": "gzip"})
    with opener.open(req, timeout=timeout) as r:
        return _trend_read_body(r)


def _trend_proxy_chain(url, timeout=25):
    """依次尝试 9109 的兜底代理：硅谷 VPS SOCKS(18084) → 香港 VPS SOCKS(18086)。"""
    last = None
    for name, proxy in (("sv-socks", _TREND_PROXY), ("hk-socks", _TREND_PROXY_HK)):
        try:
            return _trend_proxy_via(proxy, url, timeout=timeout)
        except Exception as exc:  # noqa: BLE001
            last = exc
    raise RuntimeError("all trend proxies failed: %s" % (str(last)[:140] if last else "none"))


def _trend_json_proxy(url, timeout=25):
    """Fallback fetch through the allowlisted egress bridges (SV / HK VPS)."""
    txt = _trend_proxy_chain(url, timeout=timeout)
    return json.loads(txt)


def _trend_proxy_text(url, timeout=25):
    """经 9109 HTTP CONNECT 代理取数；主路径(硅谷)失败自动切香港。"""
    return _trend_proxy_chain(url, timeout=timeout)


def _egress_text(url, timeout=25):
    """先走 fra trends egress；失败回落 9109 HTTP CONNECT 代理。

    2026-10-31：法兰克福 VPS（43.165.7.124）已于 2026-10-29 销毁，fra 隧道
    （127.0.0.1:8787）永久不可用；9109 的受限代理仍能访问 CoinGecko / Polymarket /
    Google Trends，因此作为兜底出口。egress 尝试限 8s，避免隧道半死时拖慢工具。
    """
    last = None
    if EGRESS_TOKEN:
        try:
            q = urllib.parse.urlencode({"url": url})
            req = urllib.request.Request(EGRESS_BASE + "/fetch?" + q,
                                         headers={"X-RB-Egress-Token": EGRESS_TOKEN,
                                                  "User-Agent": _TREND_UA})
            with urllib.request.urlopen(req, timeout=min(15, timeout)) as r:
                d = json.loads(r.read().decode("utf-8", "replace"))
            if int(d.get("status") or 0) != 200:
                raise RuntimeError("egress upstream HTTP %s for %s" % (d.get("status"), url[:120]))
            return d.get("body") or ""
        except Exception as exc:  # noqa: BLE001
            last = exc
    try:
        return _trend_proxy_chain(url, timeout=timeout)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError("trends egress unavailable (egress=%s; %s)"
                           % (str(last)[:70] if last else "no token", str(exc)[:120]))


def _trend_json(url, egress=False, timeout=20, headers=None):
    txt = (_egress_text(url, timeout=timeout) if egress
           else _trend_http_text(url, timeout=timeout, headers=headers))
    return json.loads(txt)


def _need_limit(v, default=10, hi=20):
    try:
        n = int(v if v is not None else default)
    except (TypeError, ValueError):
        raise ValueError("limit must be an integer")
    return max(1, min(hi, n))


def _need_geo(v, default="US"):
    g = (v or default).strip().upper()
    if not re.fullmatch(r"[A-Z]{2}", g):
        raise ValueError("geo must be a two-letter country code, e.g. US")
    return g


def _trend_news(items, limit):
    out = []
    for n in items or []:
        try:
            out.append({"title": n.get("title"), "url": n.get("url"),
                        "source": n.get("source")})
        except AttributeError:
            continue
        if len(out) >= limit:
            break
    return out


def _trend_cached(key, ttl, fn):
    """Per-process cache; deep-copy on read so metering blocks do not leak."""
    val = cached("trend:%s:%s" % (EDITION, key), ttl, fn)
    return json.loads(json.dumps(val, ensure_ascii=False, default=str))


# ------------------------------------------------------------------ social_hot
def _hot_baidu(limit):
    # JSON board is cheap and stable; HTML fallback has hotScore but is heavier.
    try:
        d = _trend_json("https://top.baidu.com/api/board?platform=wise&tab=realtime", timeout=12)
        out = []
        for card in (d.get("data") or {}).get("cards") or []:
            for blk in card.get("content") or []:
                for it in blk.get("content") or []:
                    out.append({"title": it.get("word") or it.get("query"),
                                "heat": it.get("hotScore"), "url": it.get("url"),
                                "source": "baidu"})
                    if len(out) >= limit:
                        return out
        if out:
            return out
    except Exception:  # noqa: BLE001
        pass
    h = _trend_http_text("https://top.baidu.com/board?tab=realtime", timeout=12)
    m = re.search(r"<!--s-data:(.*?)-->", h, re.S)
    if not m:
        raise RuntimeError("baidu hot payload not found")
    d = json.loads(m.group(1))
    out = []
    for card in (d.get("data") or {}).get("cards") or []:
        for it in card.get("content") or []:
            out.append({"title": it.get("query") or it.get("word"),
                        "heat": it.get("hotScore"), "url": it.get("url") or it.get("rawUrl"),
                        "source": "baidu"})
            if len(out) >= limit:
                return out
    return out


def _hot_toutiao(limit):
    d = _trend_json("https://www.toutiao.com/hot-event/hot-board/?origin=toutiao_pc", timeout=12)
    out = []
    for it in (d.get("data") or [])[:limit]:
        out.append({"title": it.get("Title"), "heat": it.get("HotValue"),
                    "url": it.get("Url"), "source": "toutiao"})
    return out


def _hot_bilibili(limit):
    d = _trend_json("https://api.bilibili.com/x/web-interface/ranking/v2?rid=0&type=all", timeout=12,
                    headers={"Referer": "https://www.bilibili.com/", "User-Agent": "Mozilla/5.0"})
    out = []
    for it in ((d.get("data") or {}).get("list") or [])[:limit]:
        out.append({"title": it.get("title"), "heat": (it.get("stat") or {}).get("view"),
                    "url": "https://www.bilibili.com/video/" + str(it.get("bvid") or ""),
                    "source": "bilibili"})
    return out


def _hot_hn(limit):
    d = _trend_json("https://hn.algolia.com/api/v1/search?tags=front_page&hitsPerPage=%d"
                    % min(30, max(1, limit)), timeout=15)
    out = []
    for it in (d.get("hits") or [])[:limit]:
        out.append({"title": it.get("title"), "heat": it.get("points"),
                    "url": it.get("url") or ("https://news.ycombinator.com/item?id=" + str(it.get("objectID"))),
                    "source": "hackernews"})
    return out


def _hot_douyin(limit):
    d = _trend_json("https://www.douyin.com/aweme/v1/web/hot/search/list/", timeout=12,
                    headers={"Referer": "https://www.douyin.com/", "User-Agent": "Mozilla/5.0"})
    rows = ((d.get("data") or {}).get("word_list") or [])[:limit]
    return [{"title": it.get("word"), "heat": it.get("hot_value"),
             "url": "https://www.douyin.com/search/" + urllib.parse.quote(str(it.get("word") or "")),
             "source": "douyin"} for it in rows]


def _social_hot_impl(platform="all", limit=10):
    limit = _need_limit(limit, 10, 30)
    platform = (platform or "all").strip().lower()
    sources = {"baidu": _hot_baidu, "toutiao": _hot_toutiao, "douyin": _hot_douyin,
               "bilibili": _hot_bilibili, "hn": _hot_hn}
    if platform not in ("all",) + tuple(sources):
        raise ValueError("platform must be one of: all, baidu, toutiao, douyin, bilibili, hn")
    picked = list(sources) if platform == "all" else [platform]
    items, errors = [], []
    per = max(3, limit // max(1, len(picked)))
    for name in picked:
        try:
            items.extend(sources[name](limit if platform != "all" else per))
        except Exception as exc:  # noqa: BLE001
            errors.append({"source": name, "error": str(exc)[:160]})
    # stable cross-source order: keep source order, then truncate
    return {"platform": platform, "count": min(len(items), limit), "items": items[:limit],
            "errors": errors, "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.gmtime(time.time() + 8 * 3600))}


# ---------------------------------------------------------------- dev_trending
def _dev_github(limit, query=None):
    import datetime as _dt
    since = (_dt.datetime.utcnow() - _dt.timedelta(days=30)).strftime("%Y-%m-%d")
    q = "created:>%s stars:>10" % since
    if query:
        q = "%s in:name,description,readme" % query
    url = ("https://api.github.com/search/repositories?q=" + urllib.parse.quote(q)
           + "&sort=stars&order=desc&per_page=%d" % min(20, max(1, limit)))
    d = _trend_json(url, timeout=20)
    out = []
    for r in (d.get("items") or [])[:limit]:
        out.append({"name": r.get("full_name"), "metric": "stars", "value": r.get("stargazers_count"),
                    "url": r.get("html_url"), "description": (r.get("description") or "")[:180],
                    "source": "github"})
    return out


def _dev_hf(limit):
    d = _trend_json("https://huggingface.co/api/models?sort=trendingScore&direction=-1&limit=%d"
                    % min(20, max(1, limit)), egress=True, timeout=25)
    out = []
    for m in (d or [])[:limit]:
        out.append({"name": m.get("id"), "metric": "trendingScore",
                    "value": m.get("trendingScore") or m.get("downloads"),
                    "url": "https://huggingface.co/" + str(m.get("id") or ""),
                    "description": (m.get("pipeline_tag") or "")[:120], "source": "huggingface"})
    return out


def _dev_npm(limit, query=None):
    if query:
        d = _trend_json("https://api.npmjs.org/downloads/point/last-week/" + urllib.parse.quote(query), timeout=15)
        return [{"name": d.get("package"), "metric": "weekly_downloads", "value": d.get("downloads"),
                 "url": "https://www.npmjs.com/package/" + str(d.get("package") or ""), "source": "npm"}]
    d = _trend_json("https://registry.npmjs.org/-/v1/search?text=keywords:mcp&size=%d" % min(20, max(1, limit)), timeout=20)
    out = []
    for o in (d.get("objects") or [])[:limit]:
        p = o.get("package") or {}
        out.append({"name": p.get("name"), "metric": "search_score", "value": (o.get("score") or {}).get("final"),
                    "url": "https://www.npmjs.com/package/" + str(p.get("name") or ""),
                    "description": (p.get("description") or "")[:160], "source": "npm"})
    return out


def _dev_pypi(limit, query=None):
    if not query:
        raise ValueError("pypi requires query (package name)")
    d = _trend_json("https://pypistats.org/api/packages/%s/recent" % urllib.parse.quote(query), timeout=20)
    data = d.get("data") or {}
    return [{"name": d.get("package"), "metric": "last_month_downloads", "value": data.get("last_month"),
             "url": "https://pypi.org/project/%s/" % urllib.parse.quote(query), "source": "pypi"}]


def _dev_hn(limit):
    return [dict(x, source="hackernews") for x in _hot_hn(limit)]


def _dev_trending_impl(ecosystem="all", query=None, limit=10):
    limit = _need_limit(limit, 10, 20)
    eco = (ecosystem or "all").strip().lower()
    funcs = {"github": lambda: _dev_github(limit, query), "hf": lambda: _dev_hf(limit),
             "npm": lambda: _dev_npm(limit, query), "pypi": lambda: _dev_pypi(limit, query),
             "hn": lambda: _dev_hn(limit)}
    if eco not in ("all",) + tuple(funcs):
        raise ValueError("ecosystem must be one of: all, github, hf, npm, pypi, hn")
    picked = ["github", "hf", "hn"] if eco == "all" else [eco]
    items, errors = [], []
    for name in picked:
        try:
            items.extend(funcs[name]())
        except Exception as exc:  # noqa: BLE001
            errors.append({"source": name, "error": str(exc)[:160]})
    return {"ecosystem": eco, "query": query or "", "items": items[:limit * max(1, len(picked))],
            "errors": errors, "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.gmtime(time.time() + 8 * 3600))}


# ------------------------------------------------------------- crypto_trending
def _crypto_trending_impl(limit=10, query=None):
    limit = _need_limit(limit, 10, 20)
    out = {"trending": [], "top_markets": [], "fear_greed": None,
           "defi_tvl_top": [], "errors": []}
    try:
        d = _trend_json("https://api.coingecko.com/api/v3/search/trending", egress=True, timeout=25)
        for c in (d.get("coins") or [])[:limit]:
            it = c.get("item") or {}
            data = it.get("data") or {}
            out["trending"].append({
                "name": it.get("name"), "symbol": it.get("symbol"),
                "market_cap_rank": it.get("market_cap_rank"),
                "price_usd": (data.get("price") or ""),
                "change_24h_pct": (data.get("price_change_percentage_24h") or {}).get("usd"),
                "volume_usd": (data.get("total_volume") or ""),
                "url": "https://www.coingecko.com/en/coins/" + str(it.get("id") or "")})
    except Exception as exc:  # noqa: BLE001
        out["errors"].append({"source": "coingecko_trending", "error": str(exc)[:160]})
    try:
        d = _trend_json("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc"
                        "&per_page=%d&page=1&price_change_percentage=24h" % limit, egress=True, timeout=25)
        for c in (d or [])[:limit]:
            out["top_markets"].append({
                "name": c.get("name"), "symbol": c.get("symbol"), "price_usd": c.get("current_price"),
                "market_cap_usd": c.get("market_cap"), "volume_24h_usd": c.get("total_volume"),
                "change_24h_pct": c.get("price_change_percentage_24h"),
                "url": "https://www.coingecko.com/en/coins/" + str(c.get("id") or "")})
    except Exception as exc:  # noqa: BLE001
        out["errors"].append({"source": "coingecko_markets", "error": str(exc)[:160]})
        try:
            d = _trend_json("https://api.coinlore.net/api/tickers/?limit=%d" % limit, timeout=20)
            for c in (d.get("data") or [])[:limit]:
                out["top_markets"].append({
                    "name": c.get("name"), "symbol": c.get("symbol"),
                    "price_usd": c.get("price_usd"), "market_cap_usd": c.get("market_cap_usd"),
                    "volume_24h_usd": c.get("volume24h"), "change_24h_pct": c.get("percent_change_24h"),
                    "url": "https://www.coinlore.com/coin/" + str(c.get("name") or "").lower().replace(" ", "-")})
        except Exception as exc2:  # noqa: BLE001
            out["errors"].append({"source": "coinlore", "error": str(exc2)[:160]})
    try:
        d = _trend_json("https://api.alternative.me/fng/?limit=1", timeout=15)
        row = (d.get("data") or [{}])[0]
        out["fear_greed"] = {"value": row.get("value"), "classification": row.get("value_classification"),
                             "timestamp": row.get("timestamp")}
    except Exception as exc:  # noqa: BLE001
        out["errors"].append({"source": "fear_greed", "error": str(exc)[:160]})
    try:
        d = _trend_json("https://api.llama.fi/v2/chains", timeout=25)
        rows = sorted(d or [], key=lambda x: x.get("tvl") or 0, reverse=True)[:limit]
        out["defi_tvl_top"] = [{"name": x.get("name"), "tvl_usd": x.get("tvl"),
                                "token_symbol": x.get("tokenSymbol")} for x in rows]
    except Exception as exc:  # noqa: BLE001
        out["errors"].append({"source": "defillama", "error": str(exc)[:160]})
    out["fetched_at"] = time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.gmtime(time.time() + 8 * 3600))
    return out


# --------------------------------------------------------- prediction_market
def _pm_parse_market(m, event=None):
    try:
        if m.get("closed") or (event or {}).get("closed"):
            return None
        _end = m.get("endDate") or (event or {}).get("endDate")
        if _end:
            try:
                import datetime as _dt
                if _dt.datetime.strptime(_end[:19], "%Y-%m-%dT%H:%M:%S") < _dt.datetime.utcnow():
                    return None
            except Exception:  # noqa: BLE001
                pass
    except Exception:  # noqa: BLE001
        pass
    try:
        outcomes = json.loads(m.get("outcomes") or "[]")
        prices = json.loads(m.get("outcomePrices") or "[]")
        probs = []
        for i, o in enumerate(outcomes):
            try:
                p = float(prices[i])
            except (IndexError, TypeError, ValueError):
                p = None
            probs.append({"outcome": o, "implied_probability_pct":
                          round(p * 100, 2) if p is not None else None})
    except Exception:  # noqa: BLE001
        probs = []
    slug = m.get("slug") or ""
    ev_slug = (event or {}).get("slug") or ""
    return {"question": m.get("question") or (event or {}).get("title") or "",
            "outcomes": probs, "volume_usd": m.get("volume") or m.get("volumeNum"),
            "liquidity_usd": m.get("liquidity") or m.get("liquidityNum"),
            "end_date": m.get("endDate") or (event or {}).get("endDate"),
            "url": ("https://polymarket.com/event/" + (ev_slug or slug)) if (ev_slug or slug) else None,
            "source": "polymarket"}


def _prediction_market_odds_impl(query=None, limit=5):
    limit = _need_limit(limit, 5, 10)
    q = (query or "").strip()
    out = {"query": q, "markets": [], "errors": []}
    try:
        # Gamma's active-market feed is the only reliable way to skip already
        # resolved markets; /public-search happily returns years-old events.
        d = _trend_json("https://gamma-api.polymarket.com/markets?active=true&closed=false"
                        "&order=volume24hr&ascending=false&limit=200", egress=True, timeout=25)
        rows = []
        for m in (d or []):
            row = _pm_parse_market(m)
            if not row:
                continue
            if q and q.lower() not in (row["question"] or "").lower():
                continue
            rows.append(row)
            if len(rows) >= limit:
                break
        out["markets"] = rows
    except Exception as exc:  # noqa: BLE001
        out["errors"].append({"source": "polymarket", "error": str(exc)[:160]})
    if not out["markets"]:
        try:
            d = _trend_json("https://api.manifold.markets/v0/search-markets?term=%s&limit=%d&sort=liquidity"
                            % (urllib.parse.quote(q or "markets"), limit), egress=True, timeout=25)
            for m in (d or [])[:limit]:
                out["markets"].append({"question": m.get("question"), "outcomes": [],
                                       "volume_usd": m.get("volume"), "liquidity_usd": m.get("liquidity"),
                                       "end_date": m.get("closeTime"), "url": m.get("url"),
                                       "source": "manifold"})
        except Exception as exc:  # noqa: BLE001
            out["errors"].append({"source": "manifold", "error": str(exc)[:160]})
    out["count"] = len(out["markets"])
    out["fetched_at"] = time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.gmtime(time.time() + 8 * 3600))
    return out


# -------------------------------------------------------------- attention_trend
_GT_NS = {"ht": "https://trends.google.com/trending/rss"}


def _attention_gtrends(geo, limit):
    xml = _egress_text("https://trends.google.com/trending/rss?geo=" + urllib.parse.quote(geo), timeout=25)
    root = ET.fromstring(xml)
    out = []
    for it in root.findall("./channel/item")[:limit]:
        news = []
        for n in it.findall("ht:news_item", _GT_NS):
            news.append({"title": n.findtext("ht:news_item_title", namespaces=_GT_NS),
                         "url": n.findtext("ht:news_item_url", namespaces=_GT_NS),
                         "source": n.findtext("ht:news_item_source", namespaces=_GT_NS)})
        out.append({"query": (it.findtext("title") or "").strip(),
                    "approx_traffic": it.findtext("ht:approx_traffic", namespaces=_GT_NS),
                    "started_at": it.findtext("pubDate"),
                    "image_url": it.findtext("ht:picture", namespaces=_GT_NS),
                    "articles": news[:3]})
    return out


def _attention_trend_impl(query=None, geo="US", limit=10, include="all"):
    geo = _need_geo(geo)
    limit = _need_limit(limit, 10, 20)
    include = (include or "all").lower()
    out = {"query": (query or "").strip(), "geo": geo, "trending": [],
           "pageviews": None, "ngram": None, "errors": []}
    if include in ("all", "trending"):
        try:
            out["trending"] = _attention_gtrends(geo, limit)
        except Exception as exc:  # noqa: BLE001
            out["errors"].append({"source": "google_trends_rss", "error": str(exc)[:160]})
    q = (query or "").strip()
    if q and include in ("all", "pageviews", "ngram"):
        import datetime as _dt
        end = _dt.date.today()
        start = end - _dt.timedelta(days=30)
        title = urllib.parse.quote(q.replace(" ", "_"), safe="")
        pv_url = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/"
                  "en.wikipedia/all-access/user/%s/daily/%s/%s"
                  % (title, start.strftime("%Y%m%d"), end.strftime("%Y%m%d")))
        try:
            try:
                d = _trend_json(pv_url, egress=True, timeout=25)
            except Exception as _exc1:  # noqa: BLE001
                # 2026-10-25: the fra trends egress is 403'd by Wikimedia; retry via
                # the allowlisted RobotBase egress bridge, which works.
                d = _trend_json_proxy(pv_url, timeout=25)
            series = [{"date": x.get("timestamp")[:8], "views": x.get("views")}
                      for x in (d.get("items") or [])]
            out["pageviews"] = {"article": q, "series": series[-30:],
                                "total_views": sum(x["views"] for x in series)}
        except Exception as exc:  # noqa: BLE001
            out["errors"].append({"source": "wikipedia_pageviews", "error": str(exc)[:160]})
        if include in ("all", "ngram"):
            try:
                d = _trend_json("https://books.google.com/ngrams/json?content=%s"
                                "&year_start=2015&year_end=2024&corpus=en"
                                % urllib.parse.quote(q), egress=True, timeout=25)
                row = (d or [{}])[0]
                out["ngram"] = {"query": q, "timeseries": row.get("timeseries")}
            except Exception as exc:  # noqa: BLE001
                out["errors"].append({"source": "google_ngram", "error": str(exc)[:160]})
    out["fetched_at"] = time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.gmtime(time.time() + 8 * 3600))
    return out


def t_prediction_market_odds(query=None, limit=5):
    return _trend_cached("prediction:%s:%s" % (query or "", limit), 60,
                         lambda: _prediction_market_odds_impl(query, limit))


def t_crypto_trending(limit=10, query=None):
    return _trend_cached("crypto:%s:%s" % (limit, query or ""), 120,
                         lambda: _crypto_trending_impl(limit, query))


def t_dev_trending(ecosystem="all", query=None, limit=10):
    return _trend_cached("dev:%s:%s:%s" % (ecosystem, query or "", limit), 600,
                         lambda: _dev_trending_impl(ecosystem, query, limit))


def t_social_hot(platform="all", limit=10):
    return _trend_cached("social:%s:%s" % (platform, limit), 120,
                         lambda: _social_hot_impl(platform, limit))


def t_attention_trend(query=None, geo="US", limit=10, include="all"):
    return _trend_cached("attention:%s:%s:%s:%s" % (query or "", geo, limit, include), 300,
                         lambda: _attention_trend_impl(query, geo, limit, include))


TREND_TOOL_SPECS = [
    ("prediction_market_odds",
     "Live implied probabilities from prediction markets (Polymarket primary, Manifold fallback). "
     "When to use: 'what does the market think will happen', event odds, election/crypto/macro probabilities. "
     "Do not use: for spot prices (use crypto_trending) or Telegram channel chatter (use tg_search_messages). "
     "Returns: {query, count, markets:[{question, outcomes:[{outcome, implied_probability_pct}], "
     "volume_usd, liquidity_usd, end_date, url, source}], errors}.",
     {"type": "object", "properties": {
         "query": {"type": "string", "description": "Optional event/topic search, e.g. 'election outcome 2026'."},
         "limit": {"type": "integer", "minimum": 1, "maximum": 10, "default": 5}},
      "additionalProperties": False}, lambda a: t_prediction_market_odds(a.get("query"), a.get("limit", 5))),
    ("crypto_trending",
     "Crypto attention and market context: CoinGecko trending coins, top markets, DeFi TVL and Fear & Greed. "
     "When to use: what is trending in crypto, which tokens are moving, risk appetite, TVL leaders. "
     "Do not use: for on-chain settlement verification (use the eth_* tools, evm_rpc or solana_rpc) or price charts. "
     "Returns: {trending[], top_markets[], fear_greed, defi_tvl_top[], errors}.",
     {"type": "object", "properties": {
         "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 10},
         "query": {"type": "string", "description": "Optional token/theme hint (currently informational)."}},
      "additionalProperties": False}, lambda a: t_crypto_trending(a.get("limit", 10), a.get("query"))),
    ("dev_trending",
     "Developer ecosystem trends: GitHub repos, Hugging Face models, npm packages, PyPI stats and Hacker News. "
     "When to use: choosing a library/model, seeing what developers are adopting, checking package health. "
     "Do not use: for social hot lists (social_hot). "
     "Returns: {ecosystem, items:[{name, metric, value, url, description, source}], errors}.",
     {"type": "object", "properties": {
         "ecosystem": {"type": "string", "enum": ["all", "github", "hf", "npm", "pypi", "hn"], "default": "all"},
         "query": {"type": "string", "description": "Optional package/repo search term."},
         "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 10}},
      "additionalProperties": False},
     lambda a: t_dev_trending(a.get("ecosystem", "all"), a.get("query"), a.get("limit", 10))),
    ("social_hot",
     "Cross-platform social hot lists: Baidu, Toutiao, Douyin, Bilibili and Hacker News. "
     "When to use: what people are talking about now, content ideas, trend discovery. "
     "Do not use: for search interest over time (attention_trend). "
     "Returns: {platform, count, items:[{title, heat, url, source}], errors}.",
     {"type": "object", "properties": {
         "platform": {"type": "string", "enum": ["all", "baidu", "toutiao", "douyin", "bilibili", "hn"], "default": "all"},
         "limit": {"type": "integer", "minimum": 1, "maximum": 30, "default": 10}},
      "additionalProperties": False}, lambda a: t_social_hot(a.get("platform", "all"), a.get("limit", 10))),
    ("attention_trend",
     "Attention and search-interest signals: Google Trends RSS, Wikipedia pageviews and Google Books Ngram. "
     "When to use: is a topic rising, long-term attention, regional trending searches, evidence of public interest. "
     "Do not use: for social hot lists (social_hot) or prediction-market odds (prediction_market_odds). "
     "Returns: {query, geo, trending[], pageviews, ngram, errors}.",
     {"type": "object", "properties": {
         "query": {"type": "string", "description": "Optional keyword for Wikipedia/Ngram time series."},
         "geo": {"type": "string", "pattern": "^[A-Za-z]{2}$", "default": "US"},
         "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 10},
         "include": {"type": "string", "enum": ["all", "trending", "pageviews", "ngram"], "default": "all"}},
      "additionalProperties": False},
     lambda a: t_attention_trend(a.get("query"), a.get("geo", "US"), a.get("limit", 10), a.get("include", "all"))),
]

TOOLS.extend(TREND_TOOL_SPECS)
TG_TOOLS = tg_tools.TG_TOOLS if tg_tools is not None else ()
if tg_tools is not None:
    TOOLS.extend(tg_tools.TG_TOOL_SPECS)
TREND_QUOTA_TOOLS = TREND_TOOLS
METERED_TOOLS = RISK_TOOLS + TREND_QUOTA_TOOLS + TG_TOOLS + ("evm_rpc", "solana_rpc")

TOOLS.append(("evm_rpc",
    "Read-only JSON-RPC to Base / Polygon / BSC through external RPC. Use for block, transaction, receipt, balance, code and eth_call reads. Method whitelist only.",
    {"type": "object", "properties": {
        "chain": {"type": "string", "enum": ["base", "polygon", "bsc"]},
        "method": {"type": "string", "enum": sorted(EVM_READ_METHODS)},
        "params": {"type": "array", "items": {}, "default": []}},
     "required": ["chain", "method"], "additionalProperties": False},
    lambda a: t_evm_rpc(a.get("chain"), a.get("method"), a.get("params"))))
TOOLS.append(("solana_rpc",
    "Read-only Solana JSON-RPC through external RPC: slot, block, transaction, balance, account, token accounts, signatures, health, version. Method whitelist only.",
    {"type": "object", "properties": {
        "method": {"type": "string", "enum": sorted(SOLANA_READ_METHODS)},
        "params": {"type": "array", "items": {}, "default": []}},
     "required": ["method"], "additionalProperties": False},
    lambda a: t_solana_rpc(a.get("method"), a.get("params"))))

_OVERVIEW_TOOLS = set()
_KEEP_TOOLS = {
    "tg_alpha_radar",
    "tg_search_messages", "tg_search_channels", "tg_trends",
    "tg_channel_dossier", "tg_scam_check", "tg_daily_brief", "tg_corpus_stats",
}


def _edition_keep(name):
    """Pure Telegram Intelligence allowlist (8 exclusive tg_* tools; chain/web3 tools retired)."""
    if name == "broadcast_raw_transaction":
        return os.environ.get("RB_ENABLE_BROADCAST", "0") == "1"
    return name in _KEEP_TOOLS


TOOLS = [t for t in TOOLS if _edition_keep(t[0])]


def _tool_points(name, args):
    """一次调用的信用点数。"""
    return x402_pay.points_for_tool(name) if x402_pay is not None else 1


def _metered_precheck(name, args):
    """计量工具的本地格式校验：失败不进门禁、不扣额度。"""
    if name in TG_TOOLS and tg_tools is not None:
        return tg_tools.tg_precheck(name, args)
    return _risk_precheck(name, args)


def _quota_preview(name):
    if name in TREND_QUOTA_TOOLS:
        ok, used, limit = _trend_quota(name, False)
        return used, limit
    _a, used, limit = _risk_quota(False)
    return used, limit


def _tool_output_limit(name):
    return 3800


def _schema_normalize(sch):
    if isinstance(sch, dict) and sch.get("type") == "object" and "additionalProperties" not in sch:
        sch = dict(sch)
        sch["additionalProperties"] = False
    return sch


def _obj_schema(props):
    return {"type": "object", "properties": props, "additionalProperties": True}


TOOL_OUTPUT_SCHEMAS = {
    "tg_alpha_radar": _obj_schema({
        "category": {"type": "string"},
        "hours": {"type": "integer"},
        "timezone": {"type": "string"},
        "generated_at": {"type": "string"},
        "count": {"type": "integer"},
        "signals": {"type": "array", "items": {"type": "object"}},
        "cached": {"type": "boolean"},
    }),
    "tg_search_messages": _obj_schema({
        "query": {"type": "string"},
        "days": {"type": "integer"},
        "kind": {"type": "string"},
        "total_estimated": {"type": "integer"},
        "count": {"type": "integer"},
        "items": {"type": "array", "items": {"type": "object"}},
        "cached": {"type": "boolean"},
    }),
    "tg_search_channels": _obj_schema({
        "query": {"type": "string"},
        "kind": {"type": "string"},
        "total_estimated": {"type": "integer"},
        "count": {"type": "integer"},
        "items": {"type": "array", "items": {"type": "object"}},
        "cached": {"type": "boolean"},
    }),
    "tg_trends": _obj_schema({
        "days": {"type": "integer"},
        "timezone": {"type": "string"},
        "window_start": {"type": "string"},
        "window_end": {"type": "string"},
        "comparison_note": {"type": "string"},
        "keywords": {"type": "array", "items": {"type": "object"}},
    }),
    "tg_channel_dossier": _obj_schema({
        "entity": {"type": "object"},
        "activity": {"type": "object"},
        "recent_posts": {"type": "array", "items": {"type": "object"}},
        "related_channels": {"type": "array", "items": {"type": "object"}},
        "cached": {"type": "boolean"},
    }),
    "tg_scam_check": _obj_schema({
        "target": {"type": "string"},
        "risk_level": {"type": "string"},
        "risk_score": {"type": "integer"},
        "mention_count_30d": {"type": "integer"},
        "contract_addresses_found": {"type": "array", "items": {"type": "string"}},
        "signals": {"type": "array", "items": {"type": "object"}},
        "entity": {"type": ["object", "null"]},
        "warning_mentions": {"type": "array", "items": {"type": "object"}},
        "disclaimer": {"type": "string"},
        "cached": {"type": "boolean"},
    }),
    "tg_daily_brief": _obj_schema({
        "digest_date": {"type": "string"},
        "lang": {"type": "string"},
        "title": {"type": "string"},
        "summary": {"type": "string"},
        "summary_en": {"type": "string"},
        "stats": {"type": "object"},
        "sections": {"type": "array", "items": {"type": "object"}},
        "top_channels": {"type": "array", "items": {"type": "object"}},
        "new_channels": {"type": "array", "items": {"type": "object"}},
        "cached": {"type": "boolean"},
    }),
    "tg_corpus_stats": _obj_schema({
        "service": {"type": "string"},
        "timezone": {"type": "string"},
        "entities_indexed": {"type": "integer"},
        "messages_indexed": {"type": "integer"},
        "entities_pg_estimate": {"type": "integer"},
        "messages_pg_estimate": {"type": "integer"},
        "latest_digest_date": {"type": "string"},
        "latest_digest_stats": {"type": "object"},
        "public_web": {"type": "string"},
        "cached": {"type": "boolean"},
    }),
    "prediction_market_odds": _obj_schema({
        "query": {"type": ["string", "null"]},
        "count": {"type": "integer"},
        "markets": {"type": "array", "items": {"type": "object"}},
        "errors": {"type": "array", "items": {"type": "string"}},
    }),
    "crypto_trending": _obj_schema({
        "trending": {"type": "array", "items": {"type": "object"}},
        "top_markets": {"type": "array", "items": {"type": "object"}},
        "fear_greed": {"type": ["object", "null"]},
        "defi_tvl_top": {"type": "array", "items": {"type": "object"}},
        "errors": {"type": "array", "items": {"type": "string"}},
    }),
    "eth_get_block": _obj_schema({
        "found": {"type": "boolean"},
        "number": {"type": ["integer", "null"]},
        "hash": {"type": ["string", "null"]},
        "tx_count": {"type": ["integer", "null"]},
        "base_fee_gwei": {"type": ["number", "null"]},
    }),
    "eth_read_contract": _obj_schema({
        "ok": {"type": "boolean"},
        "contract": {"type": "string"},
        "function": {"type": "string"},
        "selector": {"type": "string"},
        "output_type": {"type": "string"},
    }),
    "eth_get_logs": _obj_schema({
        "filter": {"type": "object"},
        "matched": {"type": "integer"},
        "returned": {"type": "integer"},
        "truncated": {"type": "boolean"},
        "logs": {"type": "array", "items": {"type": "object"}},
    }),
    "eth_get_transaction": _obj_schema({
        "found": {"type": "boolean"},
        "txid": {"type": "string"},
        "status": {"type": ["string", "null"]},
        "block_number": {"type": ["integer", "null"]},
        "erc20_transfers": {"type": "array", "items": {"type": "object"}},
    }),
    "eth_get_account": _obj_schema({
        "address": {"type": "string"},
        "balance_eth": {"type": ["number", "string"]},
        "nonce": {"type": "integer"},
        "is_contract": {"type": "boolean"},
        "code_size_bytes": {"type": "integer"},
    }),
    "eth_get_fee_rates": _obj_schema({
        "base_fee_gwei": {"type": "number"},
        "next_base_fee_gwei": {"type": "number"},
        "priority_percentiles_gwei": {"type": "object"},
        "estimated_cost": {"type": "object"},
    }),
    "evm_rpc": _obj_schema({
        "chain": {"type": "string"},
        "method": {"type": "string"},
    }),
    "solana_rpc": _obj_schema({
        "chain": {"type": "string"},
        "method": {"type": "string"},
    }),
}


def _enrich_alpha_radar_web3(out):
    """Best-effort annotation of tg_alpha_radar tickers using already-cached crypto_trending data."""
    if not isinstance(out, dict):
        return out
    signals = out.get("signals")
    if not isinstance(signals, list) or not signals:
        return out
    try:
        trending_syms = set()
        now = time.time()
        with _cache_lock:
            for k, (ts, val) in _cache.items():
                if k.startswith("trend:%s:crypto:" % EDITION) and now - ts < 600 and isinstance(val, dict):
                    for c in val.get("trending") or []:
                        sym = str((c or {}).get("symbol") or "").strip().upper()
                        if sym:
                            trending_syms.add(sym)
                    for c in val.get("top_markets") or []:
                        sym = str((c or {}).get("symbol") or "").strip().upper()
                        if sym:
                            trending_syms.add(sym)
        if trending_syms:
            for s in signals:
                if isinstance(s, dict) and s.get("kind") == "ticker":
                    sym = str(s.get("signal") or "").lstrip("$").strip().upper()
                    s["on_coingecko_trending"] = sym in trending_syms
    except Exception:  # noqa: BLE001
        pass
    return out


def _compact_structured_content(obj, max_chars=20000):
    if not isinstance(obj, dict):
        return obj
    try:
        raw = json.dumps(obj, ensure_ascii=False, default=str)
        if len(raw) <= max_chars:
            return obj
        trimmed = dict(obj)
        for k, v in list(trimmed.items()):
            if isinstance(v, list) and len(v) > 5:
                trimmed[k] = v[:5]
                if len(json.dumps(trimmed, ensure_ascii=False, default=str)) <= max_chars:
                    return trimmed
        return trimmed
    except Exception:  # noqa: BLE001
        return obj


def _tool_meta(name, sch):
    open_world = (name.startswith("cyberlibrary_") or name.startswith("tg_") or name in RISK_TOOLS)
    meta = {
        "title": name.replace("_", " ").title(),
        "annotations": {"readOnlyHint": True, "destructiveHint": False,
                        "idempotentHint": True, "openWorldHint": bool(open_world)},
        "inputSchema": _schema_normalize(sch),
    }
    if name in TOOL_OUTPUT_SCHEMAS:
        meta["outputSchema"] = TOOL_OUTPUT_SCHEMAS[name]
    return meta


# 2026-10-20: display order for tools/list, /mcp/tools, server.json and docs.
# Chain-first ordering; the TOOLS definition list stays grouped by backend for
# maintenance, but every public catalog is emitted in this order.
DISPLAY_GROUPS = [
    ("Telegram Intelligence — exclusive alpha radar, search, trends, dossiers, scam check & daily brief", [
        "tg_alpha_radar", "tg_search_messages", "tg_search_channels", "tg_trends",
        "tg_channel_dossier", "tg_scam_check", "tg_daily_brief", "tg_corpus_stats",
    ]),
]
_DISPLAY_RANK = {n: i for i, n in enumerate(n for _g, names in DISPLAY_GROUPS for n in names)}


def _ordered_tools():
    """TOOLS in public display order (TG Intelligence flagship first, followed by Web3)."""
    return sorted(TOOLS, key=lambda t: _DISPLAY_RANK.get(t[0], 10 ** 9))


def tools_list():
    out = []
    for n, d, sch, _fn in _ordered_tools():
        row = {"name": n, "description": d}
        row.update(_tool_meta(n, sch))
        out.append(row)
    return out


# ---------------------------------------------------------------------------
# 2026-10-19 latency: compact catalog + ETag/304 + cache headers for GET only.
# /mcp/tools (the machine catalog) defaults to a compact form (name + short
# description + full inputSchema); ?full=1 preserves the old full descriptions.
# JSON-RPC POST /tools/list is unchanged (clients/LLMs still get full text).
_GET_CACHE = {}

def tools_compact():
    out = []
    for n, d, sch, _ in _ordered_tools():
        short = d.split("When to use")[0].split("Do not use")[0].split("Returns:")[0].strip()
        if len(short) > 240:
            short = short[:237].rstrip() + "…"
        row = {"name": n, "description": short}
        row.update(_tool_meta(n, sch))
        out.append(row)
    return out


def _free_call_gate(consume=True):
    """Unified per-IP/day free calls across ALL MCP tools and editions (default 10)."""
    # Internal probes (stats exporter, local health checks) are not external users:
    # they call 127.0.0.1 directly. Exempting loopback keeps the 30-minute trend
    # probes out of the public 10/day allowance; the public proxy still forwards
    # the real client IP via CF-Connecting-IP / X-Forwarded-For.
    if _client_ip().split(",")[0].strip() in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
        return True, 0, FREE_CALLS_PER_DAY
    h = "free:" + hashlib.sha256(_quota_subject().encode()).hexdigest()[:16]
    d = _bj_day()
    con = _db(RISK_DB)
    try:
        row = con.execute("SELECT used FROM risk_quota WHERE day=? AND ip_hash=?", (d, h)).fetchone()
        used = int(row["used"]) if row else 0
        if not consume:
            return used < FREE_CALLS_PER_DAY, used, FREE_CALLS_PER_DAY
        if used >= FREE_CALLS_PER_DAY:
            return False, used, FREE_CALLS_PER_DAY
        con.execute("INSERT INTO risk_quota(day,ip_hash,used) VALUES(?,?,1) "
                    "ON CONFLICT(day,ip_hash) DO UPDATE SET used=used+1", (d, h))
        con.commit()
        return True, used + 1, FREE_CALLS_PER_DAY
    finally:
        con.close()


def _emit_rb_notify(dedup_key, ttl_sec, text):
    if hermes_notify is None:
        return
    try:
        hermes_notify.emit(getattr(_REQ, "notify_ctx", None), _client_ip(), dedup_key, ttl_sec, text)
    except Exception:
        pass


def _is_soft_err(out):
    if isinstance(out, dict):
        return bool(out.get("error")) or out.get("ok") is False or bool(out.get("_no_charge"))
    if isinstance(out, str) and out.strip().lower().startswith("error:"):
        return True
    return False


def _free_call_refund():
    if _client_ip().split(",")[0].strip() in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
        return
    h = "free:" + hashlib.sha256(_quota_subject().encode()).hexdigest()[:16]
    d = _bj_day()
    con = _db(RISK_DB)
    try:
        con.execute("UPDATE risk_quota SET used = MAX(0, used - 1) WHERE day=? AND ip_hash=?", (d, h))
        con.commit()
    finally:
        con.close()


def _call_after_free(name, fn, args):
    # x402 path — explicit payment priority, 5-min paid idempotency, soft-error no-charge
    payment = getattr(_REQ, "payment", None)
    if not payment or x402_pay is None or not x402_pay.enabled():
        _REQ.pay_gate_reason = ("free_quota_exceeded", f"free_quota_exceeded（今日 {FREE_CALLS_PER_DAY}/{FREE_CALLS_PER_DAY} 免费次数已用完）")
        raise PaymentRequired("Payment Required. Free allowance is %d calls/day per IP. "
                              "Pay with x402 (USDC) on Base or Solana." % FREE_CALLS_PER_DAY)
    res = x402_pay.try_pay(name, payment)
    if not res.get("ok"):
        _r = str(res.get("reason") or "invalid_payment")
        _d = str(res.get("detail") or "")
        _n = str(res.get("network") or "")
        _REQ.x402_result = {"success": False, "errorReason": _r, "network": _n,
                            "payer": res.get("payer") or "", "transaction": ""}
        _REQ.pay_gate_reason = (_r, f"{_r}: {_d}" if _d else _r)
        raise PaymentRequired(json.dumps({"reason": _r, "detail": _d, "network": _n}, ensure_ascii=False))
    payer = res["payer"]
    net_used = res.get("network") or x402_pay.cfg().get("network", "")
    need = _tool_points(name, args or {})

    # 5-min paid idempotency BEFORE balance check so client retries on zero remaining balance work safely
    _pd_key = (payer, name, json.dumps(args or {}, sort_keys=True, ensure_ascii=False))
    _pd_now = time.time()
    with _paid_dedup_lock:
        _pd_hit = _paid_dedup.get(_pd_key)
    if _pd_hit and _pd_now - _pd_hit[0] < PAID_DEDUP_TTL:
        _pd_left = x402_pay.balance(payer)
        _pd_out = json.loads(json.dumps(_pd_hit[1]))
        _pd_info = {
            "payer": payer, "credit_remaining": _pd_left, "creditRemaining": _pd_left,
            "charged_this_call": False, "deduplicated": True,
            "first_answered_sec_ago": int(_pd_now - _pd_hit[0]),
            "how_to_spend_credits": (
                "There is no API key. Keep sending this same payment payload in "
                "params._meta[\"x402/payment\"] with each call: it will not be settled "
                "again, it only spends one credit per successful call until the balance reaches 0."
            ),
        }
        if isinstance(_pd_out, dict):
            _pd_out["_x402"] = _pd_info
        else:
            _pd_out = {"result": _pd_out, "_x402": _pd_info}
        _REQ.x402_result = {
            "success": True, "transaction": res.get("tx", ""), "network": net_used,
            "payer": payer, "credit_remaining": _pd_left, "creditRemaining": _pd_left,
            "points_charged": 0, "deduplicated": True,
        }
        return _pd_out

    if x402_pay.balance(payer) < need:
        _mp = hermes_notify.mask_addr(payer) if hermes_notify else payer
        _REQ.x402_result = {"success": False, "errorReason": "insufficient_credit", "network": net_used,
                            "payer": payer, "transaction": ""}
        _REQ.pay_gate_reason = ("insufficient", f"insufficient_credit（余额不足，payer={_mp}）")
        raise PaymentRequired(json.dumps({"reason": "insufficient_credit", "detail": "credit balance depleted",
                                          "network": net_used, "points_required": need}, ensure_ascii=False))

    out = fn(args or {})
    if _is_soft_err(out):
        if isinstance(out, dict):
            out.pop("_no_charge", None)
            out["_x402"] = {"payer": payer, "credit_remaining": x402_pay.balance(payer),
                           "charged_this_call": False, "points_charged": 0, "note": "no charge on tool error"}
        return out

    left = x402_pay.spend(payer, name, need)
    if left < 0:
        left = 0
    _REQ.paid_meta = {
        "payer": payer,
        "net": net_used,
        "need": need,
        "left": left,
        "pack_calls": res.get("pack_calls"),
        "replayed": bool(res.get("replayed")),
        "tx": res.get("tx") or "",
    }
    _REQ.x402_result = {
        "success": True, "transaction": res.get("tx", ""), "network": net_used,
        "payer": payer, "credit_remaining": left, "creditRemaining": left,
        "points_charged": need,
    }
    info = {
        "payer": payer, "credit_remaining": left, "creditRemaining": left,
        "charged_this_call": True, "points_charged": need,
        "settled_tx": res.get("tx", ""), "replayed_payment": bool(res.get("replayed")),
        "how_to_spend_credits": (
            "There is no API key. Keep sending this same payment payload in "
            "params._meta[\"x402/payment\"] with each call: it will not be settled "
            "again, it only spends one credit per successful call until the balance reaches 0."
        ),
    }
    _pd_store = json.loads(json.dumps(out)) if isinstance(out, dict) else {"result": out}
    if isinstance(out, dict):
        out["_x402"] = info
    else:
        out = {"result": out, "_x402": info}
    with _paid_dedup_lock:
        if len(_paid_dedup) >= PAID_DEDUP_MAX:
            for _k in sorted(_paid_dedup, key=lambda k: _paid_dedup[k][0])[:64]:
                _paid_dedup.pop(_k, None)
        _paid_dedup[_pd_key] = (time.time(), _pd_store)
    return out


def call_tool(name, args):
    for n, _d, _s, fn in TOOLS:
        if n == name:
            if n in _OVERVIEW_TOOLS:
                return fn(args or {})
            if n in TG_TOOLS and tg_tools is not None:
                pre = _metered_precheck(name, args or {})
                if pre is not None:
                    _REQ.pre_err = str(pre.get("error") or "validation_failed")[:120]
                    return pre
            # Explicit x402 payment takes precedence (aligned with qusou.app/mcp)
            if getattr(_REQ, "payment", None) and x402_pay is not None and x402_pay.enabled():
                return _call_after_free(name, fn, args or {})
            _free_ok, _free_used, _free_limit = _free_call_gate(True)
            if _free_ok:
                try:
                    out = fn(args or {})
                except Exception:
                    _free_call_refund()
                    _REQ.free_used_meta = None
                    raise
                if _is_soft_err(out):
                    _free_call_refund()
                    _REQ.free_used_meta = None
                    if isinstance(out, dict):
                        out.pop("_no_charge", None)
                else:
                    _REQ.free_used_meta = (_free_used, _free_limit)
                return out
            return _call_after_free(name, fn, args or {})
    if (
        name.startswith(("cyberlibrary_", "eth_"))
        or name in (
            "dev_trending", "social_hot", "attention_trend",
            "list_chains", "chain_status", "robotbase_services", "robotbase_capabilities",
            "prediction_market_odds", "crypto_trending", "evm_rpc", "solana_rpc",
        )
    ):
        raise ValueError("tool_retired: this tool was retired on 2026-12-16; RobotBase MCP is now focused exclusively on Telegram Intelligence (8 tools) at https://robotbase.cc/mcp")
    raise ValueError(f"unknown tool: {name}")



def _edition_instructions():
    n = len(TOOLS)
    common = (" Every tool is a read-only query: zero Telegram login, no MTProto session, and no custody. "
              "Each IP gets 100 free calls/day shared across all %d tools; past that, calls settle in USDC "
              "on Base or Solana over x402 (or via optional Pro monthly Bearer tokens at admin@robotbase.cc). "
              "Every x402-paid answer carries its own payment-response metadata." % n)
    return ("RobotBase MCP is the exclusive Telegram Intelligence MCP for AI agents (%d read-only tools "
            "at https://robotbase.cc/mcp) across 16M+ indexed public messages and 220K+ channels: "
            "tg_alpha_radar, tg_search_messages, tg_search_channels, tg_trends, tg_channel_dossier, "
            "tg_scam_check, tg_daily_brief, and tg_corpus_stats. Core Telegram data infrastructure powered by qusou.app (https://qusou.app/)." % n + common)


def handle(msg):
    method = msg.get("method")
    mid = msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        # 握手是唯一能拿到客户端自报名的地方，记进审计 + journald，之后按名字分组。
        ci = params.get("clientInfo") or {}
        cname = str(ci.get("name") or "").strip()
        cver = str(ci.get("version") or "").strip()
        if cname:
            _REQ.client = (cname + ("/" + cver if cver else ""))[:80]
            print("[mcp] initialize client=%s proto=%s ua=%r" % (
                _REQ.client, params.get("protocolVersion"), getattr(_REQ, "ua", "")[:90]), flush=True)
            log_client(_client_ip(), _REQ.client, getattr(_REQ, "ua", ""), params.get("protocolVersion"))
        if hermes_notify is not None and not hermes_notify.is_directory_crawler(_REQ.client or "", getattr(_REQ, "ua", "")):
            _cl = _REQ.client or "未署名客户端"
            _pr_v = params.get("protocolVersion") or PROTOCOL_VERSION
            _emit_rb_notify(
                ("init", _client_ip(), _cl),
                1800.0,
                (
                    f"🤖 [RobotBase MCP] 新 Agent 握手接入\n"
                    f"时间：{hermes_notify.bj_now_str()}（北京时间）\n"
                    f"客户端：{_cl}（protocol={_pr_v}）\n"
                    f"访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}"
                ),
            )
        return {"jsonrpc": "2.0", "id": mid, "result": {
            "protocolVersion": PROTOCOL_VERSION, "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": SERVER_INFO,
            "instructions": _edition_instructions()}}
    if method == "notifications/initialized" or mid is None:
        return None
    if method == "ping":
        return {"jsonrpc": "2.0", "id": mid, "result": {}}
    if method == "tools/list":
        if hermes_notify is not None and not hermes_notify.is_directory_crawler(getattr(_REQ, "client", "") or "", getattr(_REQ, "ua", "")):
            _emit_rb_notify(
                ("meta", _client_ip(), "tools/list"),
                1800.0,
                (
                    f"🤖 [RobotBase MCP] 拉取工具列表 ({len(TOOLS)} tools)\n"
                    f"时间：{hermes_notify.bj_now_str()}（北京时间）\n"
                    f"访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}"
                ),
            )
        return {"jsonrpc": "2.0", "id": mid, "result": {"tools": tools_list()}}
    if method == "resources/list":
        return {"jsonrpc": "2.0", "id": mid, "result": {"resources": []}}
    if method == "prompts/list":
        return {"jsonrpc": "2.0", "id": mid, "result": {"prompts": []}}
    if method == "tools/call":
        name = params.get("name")
        # x402 付款载荷按 MCP 传输规范放在 params._meta["x402/payment"]
        _REQ.payment = (params.get("_meta") or {}).get("x402/payment") or None
        _REQ.x402_result = None
        _REQ.free_used_meta = None
        _REQ.paid_meta = None
        _REQ.pay_gate_reason = None
        _REQ.pre_err = None
        _t_args = params.get("arguments") or {}
        try:
            out = call_tool(name, _t_args)
            # 2026-10-16：核验类工具的成功结果落台账（付款事实，供可信度评分用）。
            # 只做加法：任何异常都吞掉，绝不改变工具返回。
            if verify_ledger is not None:
                try:
                    verify_ledger.record(name, params.get('arguments') or {}, out)
                except Exception:  # noqa: BLE001
                    pass
            # 2026-10-19 (QA P1-10): one consistent rule for every tool: a payload
            # carrying `error` (or ok=false from a node/contract read) is an error.
            _is_err = False
            if isinstance(out, dict):
                if out.get("error"):
                    _is_err = True
                if out.get("ok") is False:
                    _is_err = True
            elif isinstance(out, str) and out.strip().lower().startswith("error:"):
                _is_err = True
            if _is_err:
                _REQ.err = str(out.get("error"))
            _img_b64 = None
            _img_mime = None
            if isinstance(out, dict):
                _img_b64 = out.pop("_image_b64", None)
                _img_mime = out.pop("_image_mime", None)
            if name == "tg_alpha_radar" and isinstance(out, dict):
                for _sig in out.get("signals") or []:
                    if isinstance(_sig, dict):
                        _sig.pop("suggested_web3_tools", None)
            if _img_b64:
                _meta_out = dict(out) if isinstance(out, dict) else {"result": out}
                _meta_out.setdefault("image", {"mime_type": _img_mime or "image/jpeg",
                                               "bytes": int(len(_img_b64) * 3 / 4)})
                result = {"content": [{"type": "image", "data": _img_b64,
                                       "mimeType": _img_mime or "image/jpeg"},
                                      {"type": "text",
                                       "text": truncate(_meta_out, _tool_output_limit(name))}],
                          "isError": _is_err}
            else:
                result = {"content": [{"type": "text", "text": truncate(out, _tool_output_limit(name))}],
                          "isError": _is_err}
                if not _is_err and isinstance(out, dict):
                    result["structuredContent"] = _compact_structured_content(out)
            if _REQ.x402_result:      # 结算成功：按规范回 payment-response
                result["_meta"] = {"x402/payment-response": _REQ.x402_result}
            if hermes_notify is not None:
                _asum = hermes_notify.arg_summary(name, _t_args)
                _vline = hermes_notify.visitor_line(_client_ip(), getattr(_REQ, "notify_ctx", None))
                _bj = hermes_notify.bj_now_str()
                if getattr(_REQ, "pre_err", None):
                    _emit_rb_notify(
                        ("preerr", _client_ip(), str(name)),
                        300.0,
                        f"⚠️ [RobotBase MCP] 参数校验未通过\n时间：{_bj}（北京时间）\n工具：{name}" + (f" · {_asum}" if _asum else "") + f"\n错误：{_REQ.pre_err}\n访客：{_vline}",
                    )
                elif _is_err:
                    _es = str(getattr(_REQ, "err", "") or "error")[:120]
                    _emit_rb_notify(
                        ("err", _client_ip(), str(name)),
                        300.0,
                        f"⚠️ [RobotBase MCP] 工具调用报错\n时间：{_bj}（北京时间）\n工具：{name}" + (f" · {_asum}" if _asum else "") + f"\n错误：{_es}\n访客：{_vline}",
                    )
                elif getattr(_REQ, "paid_meta", None):
                    _pm = _REQ.paid_meta
                    _payer = _pm["payer"]
                    _mpayer = hermes_notify.mask_addr(_payer)
                    if _pm.get("pack_calls") and not _pm.get("replayed"):
                        _txs = str(_pm.get("tx") or "")[:18]
                        _emit_rb_notify(
                            None,
                            0.0,
                            f"💰 [RobotBase MCP] x402 链上入账成功\n时间：{_bj}（北京时间）\n网络：{_pm['net']} · 入账：+{_pm['pack_calls']} credits · 剩余：{_pm['left']} credits\n付款方：{_mpayer}" + (f" · tx={_txs}" if _txs else "") + f"\n工具：{name}" + (f" ({_asum})" if _asum else "") + f"\n访客：{_vline}",
                        )
                    else:
                        _emit_rb_notify(
                            ("x402_call", _payer),
                            300.0,
                            f"🟢 [RobotBase MCP] x402 付费调用活跃\n时间：{_bj}（北京时间）\n网络：{_pm['net']} · 扣费：-{_pm['need']} · 剩余：{_pm['left']} credits（payer={_mpayer}）\n工具：{name}" + (f" ({_asum})" if _asum else "") + f"\n访客：{_vline}",
                        )
                elif getattr(_REQ, "free_used_meta", None):
                    _ua, _ul = _REQ.free_used_meta
                    if _ua in hermes_notify.FREE_MILESTONES or _ua == _ul:
                        _emit_rb_notify(
                            ("milestone", _client_ip(), str(_ua)),
                            3600.0,
                            f"🤖 [RobotBase MCP] Agent 免费调用里程碑 ({_ua}/{_ul})\n时间：{_bj}（北京时间）\n工具：{name}" + (f" · {_asum}" if _asum else "") + f"\n额度：今日免费 {_ua}/{_ul}\n访客：{_vline}",
                        )
            if not _is_err and getattr(_REQ, "free_used_meta", None) and _client_ip().split(",")[0].strip() not in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
                _ua, _ul = _REQ.free_used_meta
                if isinstance(result.get("content"), list):
                    result["content"].append({
                        "type": "text",
                        "text": f"[Quota] Free tier: {_ua}/{_ul} today (resets 00:00 Beijing time; past free limit: x402 USDC $0.01/call on Base or Solana).",
                    })
            return {"jsonrpc": "2.0", "id": mid, "result": result}
        except PaymentRequired as pay:
            _REQ.err = "payment_required: %s" % pay
            if hermes_notify is not None:
                _rk, _rtxt = getattr(_REQ, "pay_gate_reason", None) or ("payment_required", str(pay)[:120])
                _asum = hermes_notify.arg_summary(name, _t_args)
                _emit_rb_notify(
                    ("402", _client_ip(), _rk),
                    900.0,
                    f"💳 [RobotBase MCP] 触发 x402 收费门禁\n时间：{hermes_notify.bj_now_str()}（北京时间）\n工具：{name}" + (f" · {_asum}" if _asum else "") + f"\n原因：{_rtxt}\n访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}",
                )
            # 有 x402 能力时返回规范形状（structuredContent + content[0].text 完全一致），
            # 否则退回旧的 JSON 形状，保证老客户端不受影响。
            if x402_pay is not None and x402_pay.enabled():
                _pr = x402_pay.payment_required(name, str(pay))
                if _REQ.x402_result:      # 付款失败也回 payment-response（success=false）
                    _pr["_meta"] = {"x402/payment-response": _REQ.x402_result}
                return {"jsonrpc": "2.0", "id": mid, "result": _pr}
            return {"jsonrpc": "2.0", "id": mid, "result": {
                "content": [{"type": "text", "text": json.dumps(
                    {"error": "payment_required", "tool": name, "message": str(pay),
                     "free_per_day": RISK_FREE_PER_DAY, "top_up": TOPUP_URL},
                    ensure_ascii=False)}],
                "isError": True}}
        except TrendRateLimited as rl:
            _REQ.err = "rate_limited: trend tools"
            return {"jsonrpc": "2.0", "id": mid, "result": {
                "content": [{"type": "text", "text": json.dumps(
                    {"error": "rate_limited", "message": str(rl), "retry_after_sec": 60})}],
                "isError": True}}
        except Exception as exc:  # noqa: BLE001
            _REQ.err = "%s: %s" % (type(exc).__name__, exc)
            if hermes_notify is not None:
                _asum = hermes_notify.arg_summary(name, _t_args)
                _emit_rb_notify(
                    ("err", _client_ip(), str(name)),
                    300.0,
                    f"⚠️ [RobotBase MCP] 工具调用报错\n时间：{hermes_notify.bj_now_str()}（北京时间）\n工具：{name}" + (f" · {_asum}" if _asum else "") + f"\n错误：{str(_REQ.err)[:120]}\n访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}",
                )
            return {"jsonrpc": "2.0", "id": mid, "result": {"content": [{"type": "text", "text": f"error: {exc}"[:300]}],
                                                            "isError": True}}
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"Method not found: {method}"}}


DOC_TEMPLATE = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>RobotBase MCP · Exclusive Telegram Intelligence (8 tools)</title>
<meta name="description" content="Exclusive Telegram Intelligence MCP for AI agents (16M+ public messages, 220K+ channels): alpha radar, search, mention velocity trends, channel dossiers, scam checks &amp; daily briefs. __TOOL_COUNT__ read-only tools; 100 free calls/day/IP, then x402 USDC or Pro monthly.">
<style>
:root{--bg:#070a0f;--panel:#0f141c;--line:#1f2733;--text:#e8eef6;--muted:#8b98a9;--brand:#ff7a2f;--brand2:#ffc46b}
*{box-sizing:border-box}body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'PingFang SC','Microsoft YaHei',sans-serif;
background:radial-gradient(900px 420px at 15% -10%,rgba(255,122,47,.16),transparent 60%),radial-gradient(700px 380px at 90% 0%,rgba(124,92,255,.14),transparent 55%),var(--bg);
color:var(--text);margin:0;padding:44px 20px;line-height:1.6}.wrap{max-width:1000px;margin:0 auto}
h1{font-size:clamp(26px,4vw,38px);margin:0 0 8px;background:linear-gradient(100deg,#fff,#ffd9b8 55%,var(--brand));
-webkit-background-clip:text;background-clip:text;color:transparent}
.tag{color:var(--brand2);font-size:15px;margin-bottom:6px}
.sub{color:var(--muted);font-size:13.5px;margin-bottom:28px}
h2{font-size:16px;margin:34px 0 12px;color:var(--brand2)}
.card{background:linear-gradient(160deg,rgba(23,30,42,.8),rgba(15,20,28,.85));border:1px solid var(--line);border-radius:16px;padding:18px;margin-bottom:14px}
pre{background:#0d1219;border:1px solid var(--line);border-radius:12px;padding:14px;overflow:auto;font-size:13px;margin:0}
code{font-family:ui-monospace,Menlo,monospace;background:#0d1219;padding:2px 6px;border-radius:6px;font-size:13px}
table{width:100%;border-collapse:collapse;font-size:14px}td,th{border:1px solid var(--line);padding:8px 10px;text-align:left;vertical-align:top}
th{background:var(--panel);color:var(--brand2)}tr.grp td{background:#111823;color:var(--brand2);font-weight:600;letter-spacing:.06em}
.when{color:var(--muted);font-size:12.5px;margin-top:4px}
.btn{display:inline-block;background:linear-gradient(120deg,var(--brand2),var(--brand));color:#0a0d12;text-decoration:none;
border:0;border-radius:10px;padding:9px 15px;font-weight:700;font-size:13.5px;cursor:pointer;margin-right:8px}
.btn.ghost{background:transparent;color:var(--brand2);border:1px solid rgba(255,196,107,.35)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:12px}
a{color:var(--brand2)}.muted{color:var(--muted);font-size:12.5px}.ok{color:#2ee6a8}
.toast{position:fixed;left:50%;bottom:28px;transform:translateX(-50%);background:#16202b;border:1px solid var(--line);
border-radius:10px;padding:9px 14px;font-size:13px;opacity:0;transition:.25s;pointer-events:none}.toast.on{opacity:1}
</style>
<!-- Google tag (gtag.js) — 流量监控 -->
<script async src="https://www.googletagmanager.com/gtag/js?id=G-KQFLDYBGGC"></script>
<script>
  window.dataLayer = window.dataLayer || [];
  function gtag(){dataLayer.push(arguments);}
  gtag('js', new Date());
  gtag('config', 'G-KQFLDYBGGC');
</script>
</head><body><div class="wrap">
<h1>RobotBase MCP Server</h1>
<div class="tag">MCP · Telegram Ecosystem Data &amp; MCP Hub · __TOOL_COUNT__ tools · pay per call</div>
<div class="sub">Exclusive Telegram Intelligence MCP endpoint (<a href="https://robotbase.cc/mcp">https://robotbase.cc/mcp</a>) · 8 read-only tools across 220K+ channels &amp; 16M+ messages · Core data &amp; indexing infrastructure powered by <a href="https://qusou.app/">qusou.app</a>. Every tool is read-only: zero MTProto login, zero custody. <b>100 free calls/day/IP</b> (resets 00:00 Beijing time), then flat <b>1 credit ($0.01 USDC)/call</b> via x402 on Base or Solana (aligned with <a href="https://qusou.app/mcp">qusou.app/mcp</a>).</div>

<div class="card">
  <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center">
    <a class="btn" href="#connect">Get connected</a>
    <a class="btn ghost" href="#pricing">Pricing</a>
    <a class="btn ghost" href="/mcp/stats?hours=24">Live usage stats</a>
    <a class="btn ghost" href="/mcp/tools">Tool list (JSON)</a>
    <a class="btn ghost" href="/mcp/server.json">Server Card</a>
  </div>
</div>

<h2 id="connect">One-line setup</h2>
<div class="card">
  <p class="muted">Claude Desktop / Cursor / Codex / VS Code (remote MCP) — copy and go:</p>
<pre id="cfg">{
  "mcpServers": {
    "robotbase": {
      "url": "https://robotbase.cc/mcp"
    }
  }
}</pre>
  <p style="margin-top:12px"><button class="btn" onclick="copyCfg()">Copy config JSON</button>
  <button class="btn ghost" onclick="copyText('https://robotbase.cc/mcp')">Copy endpoint URL</button></p>
  <p class="muted">Verify from the command line:</p>
<pre>curl -s https://robotbase.cc/mcp -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tg_corpus_stats","arguments":{}}}'</pre>
</div>

<h2>All __TOOL_COUNT__ read-only tools</h2>
<div class="card" style="padding:0;overflow:hidden">
<table><tr><th style="width:230px">Tool</th><th>What it returns</th></tr>__TOOLS_ROWS__</table>
</div>

<h2>Architecture (Pure Telegram Intelligence · Stateless HTTP)</h2>
<div class="card"><pre>External AI agent ──HTTPS (Streamable HTTP)──► https://robotbase.cc/mcp
                                            │ Cloudflare Tunnel
                                            ▼
                      gateway (/mcp reverse proxy) ──► MCP service (:8090)
                        └── Telegram Intel Corpus   16M+ public messages / 220K+ channels</pre></div>

<h2>Rate limits and privacy</h2>
<div class="card"><div class="grid">
<div><div class="muted">Access</div><div><b>First 100 calls/day/IP free</b> shared across all __TOOL_COUNT__ tools; no API key, no signup</div></div>
<div><div class="muted">Paid usage</div><div>Past the free pool: x402 USDC on Base or Solana (flat 1 credit ($0.01 USDC) per call across all 8 tools — aligned with qusou.app/mcp).</div></div>
<div><div class="muted">Payment</div><div>USDC on Base or Solana, from your own wallet — <b>no API key, no subscription</b>.</div></div>
<div><div class="muted">Anonymous</div><div><b>120 req/min/IP</b></div></div>
<div><div class="muted">Privacy</div><div>Audit keeps only the first 16 chars of the IP SHA256 — <b>query arguments are never logged</b></div></div>
<div><div class="muted">Data</div><div>Read-only public Telegram intelligence; zero MTProto login, no custody</div></div>
</div></div>

<h2 id="pricing">Pricing</h2>
<div class="card"><div class="grid">
<div><div class="muted">Free tier</div><div><b>100 calls/day/IP</b> shared across all __TOOL_COUNT__ tools</div></div>
<div><div class="muted">Past the free pool</div><div><b>x402 credits</b> — flat <b>1 credit ($0.01 USDC)</b> per call across all 8 tools (aligned with <a href="https://qusou.app/mcp">qusou.app/mcp</a>)</div></div>
<div><div class="muted">How you pay</div><div><b>x402</b> — USDC on Base or Solana, paid by the caller's own wallet</div></div>
<div><div class="muted">Credit packs</div><div><b>10 credits / 0.10 USDC</b> · <b>100 credits / 1.00 USDC</b> — live terms in <code>accepts[]</code></div></div>
</div>
<p class="muted" style="margin-bottom:0"><b>x402 needs no account or API key</b> — no key,
no account, no subscription. Payment is per call, bought in prepaid credit packs; the authoritative
pack sizes, assets and receiving addresses are the live ones in <code>structuredContent.accepts[]</code>
of any 402 answer. Nothing is charged by surprise: every paid answer carries its own payment-response
metadata and the reset time (00:00 Asia/Shanghai).</p>
</div>

<h2>Example prompts</h2>
<div class="card"><ul style="margin:0;padding-left:20px">
<li>"Search recent Telegram discussions about DeepSeek or Base launches" → <code>tg_search_messages</code></li>
<li>"Which Telegram channels cover crypto alpha in English or Chinese?" → <code>tg_search_channels</code></li>
<li>"Compare Telegram mention velocity for SOL vs ETH over 7 days" → <code>tg_trends</code></li>
<li>"Run a legitimacy/scam check on this Telegram channel" → <code>tg_scam_check</code></li>
<li>"Scan surging tickers, contract launches &amp; AI GitHub buzz on Telegram over 24h" → <code>tg_alpha_radar</code></li>
<li>"Give me a structured due-diligence dossier on @crypto" → <code>tg_channel_dossier</code></li>
<li>"Fetch today's curated bilingual Telegram intelligence brief" → <code>tg_daily_brief</code></li>
</ul></div>

<p class="muted" style="margin-top:26px">RobotBase · read-only on-chain data infrastructure · <a href="https://robotbase.cc/">robotbase.cc</a> ·
endpoint <code>/mcp</code> · tool list <code>/mcp/tools</code> · audit <code>/mcp/stats</code></p>
</div>
<script>
function copyText(s){navigator.clipboard&&navigator.clipboard.writeText(s).then(toast).catch(fallback);function fallback(){var t=document.createElement("textarea");t.value=s;document.body.appendChild(t);t.select();document.execCommand("copy");t.remove();toast()}}
function copyCfg(){copyText(document.getElementById("cfg").innerText)}
function toast(){var el=document.getElementById("t")||Object.assign(document.body.appendChild(document.createElement("div")),{id:"t",className:"toast"});el.textContent="Copied to clipboard";el.classList.add("on");setTimeout(function(){el.classList.remove("on")},1600)}
</script>
</body></html>"""


def docs_html():
    groups = DISPLAY_GROUPS
    desc = {n: d for n, d, _s, _f in TOOLS}
    rows = ""
    for gname, names in groups:
        rows += '<tr class="grp"><td colspan="2">' + gname + '</td></tr>'
        for n in names:
            if n not in desc:      # 分组里若残留已退役的工具名，跳过而不是渲染成空行
                continue
            d = desc.get(n, "")
            short = d.split("When to use")[0].split("Do not use")[0].split("Note:")[0].strip().rstrip(".") + "."
            when = ""
            if "When to use:" in d:
                when = d.split("When to use:")[1].split("Do not use")[0].split("Note:")[0].strip().rstrip(".")
            rows += ('<tr><td><code>' + n + '</code></td><td>' + short +
                     ('<div class="when">When to use: ' + when + '</div>' if when else '') + '</td></tr>')
    return (DOC_TEMPLATE.replace("__TOOLS_ROWS__", rows)
                .replace("__TOOL_COUNT__", str(len(TOOLS)))
                .replace("__RISK_FREE__", str(RISK_FREE_PER_DAY)))


# 2026-12-15：XMR 节点 / helper / 钱包 RPC / tx-proof / view-key 代码随 9381 退役移除。


# ============================================================ 2026-10-16 TRON 节点工具面
# 数据全部来自我们自己的 java-tron GreatVoyage-v4.8.2.3（10.210.254.157:8090）。
#
# ⚠️ 能力边界：这是一个 external RPC，java-tron 的「历史查询 API」被整块关闭 ——
#    getblockbynum / getblockbyid / gettransactionbyid / gettransactioninfobyid /
#    getblockbylatestnum / getblockbylimitnext 一律返回
#    "this API is closed because this node is a lite fullnode"（实测连 tip-1 都是）。
#    因此本节点**不能**用于核验历史交易到账，那件事仍只能靠 external RPC 这类索引服务。
#    （把 openHistoryQueryWhenLiteFN 打开也解决不了：官方注释明确写了
#     "above APIs may return null even if blocks and transactions actually are on the
#      blockchain" —— 对到账核验等于制造假信号，故不开启。）
#
# 真正可用（逐条实测）：当前块、账户与资源、合约元数据、**合约只读调用**、
# 链上经济参数、SR 列表、节点自身状态。
TRON_NODE = os.environ.get("TRON_NODE", "https://api.trongrid.io")
TRON_SOLIDITY = os.environ.get("TRON_SOLIDITY", "https://api.trongrid.io")
TRON_EXTERNAL = os.environ.get("TRON_EXTERNAL", "1").strip() not in ("0", "false", "False")
TRON_FALLBACK = os.environ.get("TRON_FALLBACK", "https://api.trongrid.io").strip()
TRON_USDT_HEX = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
TRON_SUN = 1_000_000
TRON_ZERO_ADDR = "410000000000000000000000000000000000000000"
TRON_TRANSFER_TOPIC = "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
TRON_WINDOW_HINT = 273000        # 2026-10-19 实测约 9.5 天；实际边界由 _tron_window() 懒探测


def _b58decode(s):
    n = 0
    for ch in s:
        n = n * 58 + _B58_ALPHABET.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    pad = 0
    for ch in s:
        if ch == "1":
            pad += 1
        else:
            break
    return b"\x00" * pad + raw


def _tron_hex(addr):
    """接受 base58（T…）或 hex（41…），统一返回 41 开头的 21 字节 hex；非法返回空串。"""
    a = (addr or "").strip()
    if not a:
        return ""
    if a.lower().startswith("41") and len(a) == 42:
        try:
            bytes.fromhex(a)
            return a.lower()
        except ValueError:
            return ""
    if a.startswith("T") and 33 <= len(a) <= 35:
        try:
            raw = _b58decode(a)
            if len(raw) == 25 and hashlib.sha256(hashlib.sha256(raw[:21]).digest()).digest()[:4] == raw[21:]:
                return raw[:21].hex()
        except Exception:  # noqa: BLE001
            return ""
    return ""


def _tron_b58(h):
    try:
        raw = bytes.fromhex(h)
    except Exception:  # noqa: BLE001
        return ""
    if len(raw) != 21:
        return ""
    return _b58encode(raw + hashlib.sha256(hashlib.sha256(raw).digest()).digest()[:4])


def _tron(method, params=None, timeout=15):
    last = None
    bases = [TRON_NODE]
    if TRON_FALLBACK and TRON_FALLBACK not in bases:
        bases.append(TRON_FALLBACK)
    for base in bases:
        for attempt in range(2):
            try:
                return _http_json(base + "/" + method, params or {}, timeout=timeout)
            except Exception as exc:  # noqa: BLE001
                last = exc
                if attempt == 0:
                    time.sleep(0.3)
    raise last


def _tron_tip():
    return cached("tron_tip", 5, lambda: _tron("wallet/getnowblock"))


def _tron_window():
    """懒探测本节点的历史保留窗口：二分出最老的可用区块，缓存 1 小时。

    节点是 external RPC，同步自 checkpoint，因此只保留最近一段历史。
    对外必须如实给出这个边界——查不到 ≠ 不存在。
    """
    def probe():
        tip = ((_tron_tip() or {}).get("block_header") or {}).get("raw_data", {}).get("number")
        if not tip:
            return {}
        lo, hi = 0, int(tip)          # lo 不可用，hi 可用
        if not (_tron("wallet/getblockbynum", {"num": hi}) or {}).get("block_header"):
            return {}
        for _ in range(24):
            mid = (lo + hi) // 2
            ok = bool((_tron("wallet/getblockbynum", {"num": mid}) or {}).get("block_header"))
            if ok:
                hi = mid
            else:
                lo = mid
            if hi - lo <= 1:
                break
        oldest = hi
        # 用最老与最新块的时间戳算实际跨度
        try:
            b_old = (_tron("wallet/getblockbynum", {"num": oldest}) or {}).get("block_header", {}).get("raw_data", {})
            b_tip = (_tron("wallet/getblockbynum", {"num": tip}) or {}).get("block_header", {}).get("raw_data", {})
            span_s = int((b_tip.get("timestamp", 0) - b_old.get("timestamp", 0)) / 1000)
        except Exception:  # noqa: BLE001
            span_s = None
        return {"oldest_available_block": oldest, "tip": int(tip),
                "window_blocks": int(tip) - oldest,
                "window_days": round(span_s / 86400, 2) if span_s else None}
    return cached("tron_window", 300, probe) or {}   # 2026-10-19: 5 min, was 1 h (stale tip)


def _tron_tx_found(txid):
    """返回 (tx, info)。tx 来自 gettransactionbyid，info 来自 gettransactioninfobyid。"""
    tx = _tron("wallet/gettransactionbyid", {"value": txid}) or {}
    info = _tron("wallet/gettransactioninfobyid", {"value": txid}) or {}
    return tx, info


def _tron_decode_trc20_logs(info):
    """从 receipt 的 log 里解出 TRC-20 Transfer 事件（from / to / 金额）。"""
    out = []
    for lg in (info.get("log") or []):
        topics = lg.get("topics") or []
        if not topics or topics[0] != TRON_TRANSFER_TOPIC or len(topics) < 3:
            continue
        try:
            amount = int(lg.get("data") or "0", 16)
        except ValueError:
            amount = None
        out.append({
            "token": _tron_b58("41" + (lg.get("address") or "").rjust(40, "0")[-40:]),
            "from": _tron_b58("41" + topics[1][-40:]),
            "to": _tron_b58("41" + topics[2][-40:]),
            "amount_atomic": amount,
            "amount_human": round(amount / 10 ** 6, 6) if amount is not None else None,
            "decimals_assumed": 6,
        })
    return out


def _tron_parse_blockref(v):
    """nodeinfo 的 block / solidityBlock 是 "Num:87146764,ID:<hash>" 这样的字符串。"""
    if isinstance(v, dict):
        return v.get("number"), v.get("id") or v.get("ID")
    if isinstance(v, str):
        num, _, rest = v.partition(",")
        n = num.split(":", 1)[-1].strip()
        bid = rest.split(":", 1)[-1].strip() if ":" in rest else ""
        try:
            return int(n), bid
        except ValueError:
            return None, bid
    return None, None


def _tron_abi_param_address(a):
    h = _tron_hex(a)
    return h[2:].rjust(64, "0") if h else ""


def _tron_abi_decode(hx, kind):
    if not hx or not isinstance(hx, str):
        return None
    try:
        if kind == "address":
            return _tron_b58("41" + hx[-40:])
        if kind == "bool":
            return bool(int(hx, 16))
        if kind == "string":
            off = int(hx[0:64], 16) * 2
            ln = int(hx[off:off + 64], 16)
            return bytes.fromhex(hx[off + 64: off + 64 + ln * 2]).decode("utf-8", "replace")
        return int(hx, 16)
    except Exception:  # noqa: BLE001
        return None


def t_tron_node_status():
    """TRON 节点自身状态：当前高度、固化高度、落后块数、peer、客户端版本。"""
    b = _tron_tip()
    if not b or not b.get("block_header"):
        return {"available": False, "reason": "java-tron HTTP API unreachable"}
    hdr = b["block_header"]["raw_data"]
    ni = cached("tron_nodeinfo", 10, lambda: _tron("wallet/getnodeinfo")) or {}
    # 注意：nodeinfo 里的 block / solidityBlock 是 "Num:123,ID:abc" 形式的**字符串**，不是对象
    sol_num, _sol_id = _tron_parse_blockref(ni.get("solidityBlock"))
    tip = hdr.get("number")
    return {
        "ok": True,
        "height": tip,
        "solidity_height": sol_num,
        "solidity_lag_blocks": (tip - sol_num) if (tip and sol_num) else None,
        "timestamp_ms": hdr.get("timestamp"),
        "age_s": int(time.time() - (hdr.get("timestamp") or 0) / 1000) if hdr.get("timestamp") else None,
        "tx_in_tip_block": len(b.get("transactions") or []),
        "peer_count": len(ni.get("peerList") or []),
        "active_connections": ni.get("activeConnectCount"),
        "passive_connections": ni.get("passiveConnectCount"),
        "client_version": (ni.get("configNodeInfo") or {}).get("codeVersion"),
        "retention_window": ({"mode": "external", "history": "full chain via external RPC"} if TRON_EXTERNAL else (_tron_window() or {"note": "not yet probed"})),
        "history_api": "full history via external RPC" if TRON_EXTERNAL else "open within the retention window (external RPC)",
        "source": "external RPC" if TRON_EXTERNAL else "external RPC wallet/getnowblock + getnodeinfo",
    }


def t_tron_block(height=None, block_id=None):
    """按块号或区块 ID 取一个 TRON 区块（仅限本节点的历史窗口）。

    查不到时绝不回答"不存在"——lite 节点只保留最近一段历史，边界外一律 EMPTY。
    """
    if block_id:
        b = _tron("wallet/getblockbyid", {"value": str(block_id).strip()}) or {}
        asked = {"block_id": str(block_id).strip()}
    else:
        try:
            h = int(height)
        except (TypeError, ValueError):
            return {"error": "provide height (integer) or block_id"}
        b = _tron("wallet/getblockbynum", {"num": h}) or {}
        asked = {"height": h}
    if not b or not b.get("block_header"):
        return {
            "found": False, **asked, "reason": "empty_result_from_lite_node",
            "important": ("This does NOT mean the block does not exist. Tron reads use external RPC "
                          "retaining only a recent window of history, so anything older returns empty. "
                          "Treat an empty result as 'outside our window', never as proof of absence."),
            "retention_window": _tron_window() or {"note": "not yet probed"},
        }
    hdr = b["block_header"]["raw_data"]
    txs = b.get("transactions") or []
    kinds = {}
    for t in txs:
        for c in ((t.get("raw_data") or {}).get("contract") or []):
            k = (c.get("type") or "?").replace("Contract", "")
            kinds[k] = kinds.get(k, 0) + 1
    return {
        "found": True,
        "number": hdr.get("number"), "block_id": b.get("blockID"),
        "parent_hash": hdr.get("parentHash"), "timestamp_ms": hdr.get("timestamp"),
        "tx_count": len(txs), "tx_by_type": kinds,
        "producer_address": _tron_b58(hdr.get("witness_address") or ""),
        "tx_ids": [t.get("txID") for t in txs][:25],
        "retention_window": _tron_window() or None,
        "source": "external RPC",
    }


def t_tron_transaction(txid):
    """按 txid 查一笔 TRON 交易：状态、能量消耗、以及解出的 TRC-20 转账明细。

    这是核验 USDT 到账的主力工具——我们自己节点就能给出 from / to / 金额；
    但同样受历史窗口限制：查不到必须回落索引服务，不能当作"没到账"。
    """
    t = str(txid or "").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", t):
        return {"error": "not a TRON transaction id (expected 64 hex chars)"}
    tx = _tron("wallet/gettransactionbyid", {"value": t}) or {}
    info = _tron("wallet/gettransactioninfobyid", {"value": t}) or {}
    if not tx and not info:
        return {
            "found": False, "txid": t, "reason": "empty_result_from_lite_node",
            "important": ("This does NOT mean the transaction does not exist. Our Tron node is a lite full "
                          "node keeping only a recent window; older transactions return empty. Fall back to an "
                          "indexer (external RPC) before telling anyone a payment did not arrive."),
            "retention_window": _tron_window() or {"note": "not yet probed"},
        }
    raw = tx.get("raw_data") or {}
    contracts = raw.get("contract") or []
    ctype, cval = None, {}
    if contracts:
        ctype = (contracts[0].get("type") or "").replace("Contract", "")
        cval = (contracts[0].get("parameter") or {}).get("value") or {}
    receipt = info.get("receipt") or {}
    res = receipt.get("result")
    out = {
        "found": True, "txid": tx.get("txID") or t,
        "block_number": info.get("blockNumber"),
        "block_timestamp_ms": info.get("blockTimeStamp"),
        "status": {"SUCCESS": "success", "REVERT": "reverted"}.get(res, res if res else "unknown"),
        "contract_type": ctype,
        "trc20_transfers": _tron_decode_trc20_logs(info),
        "energy_used": receipt.get("energy_usage_total"),
        "net_used": receipt.get("net_usage"),
    }
    for key, label in (("owner_address", "owner_address"), ("to_address", "to_address"),
                       ("contract_address", "contract_address")):
        v = cval.get(key)
        out[label] = _tron_b58("41" + v.rjust(40, "0")[-40:]) if v else None
    if cval.get("amount"):
        out["amount_trx"] = round(int(cval["amount"]) / TRON_SUN, 6)
    tip = ((_tron_tip() or {}).get("block_header") or {}).get("raw_data", {}).get("number")
    if tip and info.get("blockNumber"):
        # 2026-10-19 (QA P2-16): tip block counts as 1 confirmation (was off by one).
        out["confirmations"] = int(tip) - int(info["blockNumber"]) + 1
    try:
        sinfo = _http_json(TRON_SOLIDITY + "/walletsolidity/gettransactioninfobyid",
                           {"value": t}, timeout=10) or {}
        out["finalized"] = bool(sinfo.get("blockNumber"))
    except Exception:  # noqa: BLE001
        out["finalized"] = None
    out["retention_window"] = _tron_window() or None
    out["how_to_read"] = ("finalized=true means it is on the solidified chain and cannot be reverted. "
                          "trc20_transfers[] is decoded from the receipt logs - for USDT that is the amount, "
                          "sender and recipient, read via external RPC.")
    out["source"] = "external RPC"
    return out


def t_tron_current_block():
    """当前（最新）区块。**只能取 tip** —— 本节点不提供历史区块。"""
    b = _tron_tip()
    if not b or not b.get("block_header"):
        return {"available": False, "reason": "java-tron HTTP API unreachable"}
    hdr = b["block_header"]["raw_data"]
    txs = b.get("transactions") or []
    kinds = {}
    for t in txs:
        for c in ((t.get("raw_data") or {}).get("contract") or []):
            k = (c.get("type") or "?").replace("Contract", "")
            kinds[k] = kinds.get(k, 0) + 1
    return {
        "number": hdr.get("number"),
        "block_id": b.get("blockID"),
        "parent_hash": hdr.get("parentHash"),
        "timestamp_ms": hdr.get("timestamp"),
        "age_s": int(time.time() - (hdr.get("timestamp") or 0) / 1000) if hdr.get("timestamp") else None,
        "tx_count": len(txs),
        "tx_by_type": kinds,
        "producer_address": _tron_b58(hdr.get("witness_address") or ""),
        "scope": "current block via external RPC",
        "source": "external RPC",
    }


def t_tron_account(address):
    """TRX 余额、能量/带宽资源、是否超级代表、账户年龄。"""
    h = _tron_hex(address)
    if not h:
        return {"error": "not a TRON address (expected base58 T... or 41-hex)"}
    a = _tron("wallet/getaccount", {"address": h}) or {}
    res = _tron("wallet/getaccountresource", {"address": h}) or {}
    if not a or not a.get("address"):
        return {"found": False, "address": _tron_b58(h),
                "note": "account is not activated on chain (no TRX ever received)"}
    ar = a.get("account_resource") or {}
    unfreeze = _tron("wallet/getavailableunfreezecount", {"owner_address": h}) or {}
    # 2026-10-19 (QA P1-8): java-tron `getaccount` omits `code`; contract accounts
    # (e.g. USDT) were reported as has_code=false. Confirm via getcontract.
    has_code = bool(a.get("code"))
    if not has_code and (a.get("account_name") or a.get("balance")):
        try:
            ctr = _tron("wallet/getcontract", {"value": h}) or {}
            has_code = bool(ctr.get("bytecode") or ctr.get("code_hash") or ctr.get("contract_address"))
        except Exception:  # noqa: BLE001
            pass
    # 2026-10-16 加深：账户权限结构（多签）与委托资源索引
    perms = {}
    for pname in ("owner_permission", "witness_permission", "active_permission"):
        v = a.get(pname)
        if not v:
            continue
        if isinstance(v, list):
            v = v[0] if v else None
        if not isinstance(v, dict):
            continue
        perms[pname] = {
            "permission_name": v.get("permission_name"),
            "threshold": v.get("threshold"),
            "keys": [{"address": _tron_b58("41" + (k.get("address") or "").rjust(40, "0")[-40:]),
                      "weight": k.get("weight")} for k in (v.get("keys") or [])],
        }
    deleg = {}
    try:
        idx = _tron("wallet/getdelegatedresourceaccountindex", {"value": h}) or {}
        accts = idx.get("account") or []
        deleg["counterparties"] = len(accts)
        deleg["counterparties_sample"] = [
            _tron_b58("41" + (x or "").rjust(40, "0")[-40:]) for x in accts[:5]]
    except Exception:  # noqa: BLE001
        deleg["counterparties"] = None
    return {
        "found": True,
        "address": _tron_b58(h),
        "name": bytes.fromhex(a["account_name"]).decode("utf-8", "replace") if a.get("account_name") else None,
        "trx_balance": round((a.get("balance") or 0) / TRON_SUN, 6),
        "created_ms": a.get("create_time"),
        "last_operation_ms": a.get("latest_opration_time"),
        "is_witness": bool(a.get("is_witness")),
        "has_code": has_code,
        "is_contract": has_code,
        "energy": {"used": ar.get("energy_usage"), "limit": res.get("EnergyLimit"),
                   "total_limit": res.get("TotalEnergyLimit")},
        "bandwidth": {"free_used": res.get("freeNetUsed"), "free_limit": res.get("freeNetLimit"),
                      "net_limit": res.get("NetLimit")},
        "available_unfreeze_count": unfreeze.get("count"),
        "permissions": perms or None,
        "multisig": bool(perms and any(len(v["keys"]) > 1 or (v.get("threshold") or 1) > 1
                                       for v in perms.values())),
        "delegation": deleg,
        "source": "external RPC",
    }


def t_tron_contract(address):
    """合约元数据：是否已公布 ABI、名称、创建者、函数列表、TRC-20 判定。"""
    h = _tron_hex(address)
    if not h:
        return {"error": "not a TRON address (expected base58 T... or 41-hex)"}
    c = _tron("wallet/getcontract", {"value": h}) or {}
    if not c or not c.get("contract_address"):
        return {"found": False, "address": _tron_b58(h),
                "note": "no contract at this address (or it is a plain account)"}
    entries = ((c.get("abi") or {}).get("entrys") or [])
    fns = sorted({e.get("name") for e in entries if e.get("type") == "Function" and e.get("name")})
    trc20 = {"balanceOf", "transfer", "totalSupply", "transferFrom", "approve", "allowance"}.issubset(set(fns))
    return {
        "found": True,
        "address": _tron_b58(h),
        "name": c.get("name"),
        "creator": _tron_b58(c.get("origin_address") or ""),
        "has_abi": bool(entries),
        "abi_entry_count": len(entries),
        "is_trc20": trc20,
        "functions": fns[:40],
        "code_hash": c.get("code_hash"),
        "consume_user_resource_percent": c.get("consume_user_resource_percent"),
        "origin_energy_limit": c.get("origin_energy_limit"),
        "how_to_read": ("has_abi=true means the ABI is published on chain, so tron_read_contract can "
                        "call it. is_trc20 is inferred from the function set, not from a registry."),
        "source": "external RPC",
    }


TRC20_ARITY = {"balanceOf": 1, "allowance": 2, "decimals": 0, "symbol": 0, "name": 0, "totalSupply": 0}


def t_tron_read_contract(contract, function, argument=None, argument2=None,
                         parameter=None, output_type=None):
    """合约**只读调用**（constant call，不改任何状态）。

    TRC-20 常用函数有语法糖（balanceOf/allowance/decimals/symbol/name/totalSupply），
    也接受原始 function_selector + ABI 编码的 parameter。
    """
    ch = _tron_hex(contract)
    if not ch:
        return {"error": "not a TRON address (expected base58 T... or 41-hex)"}
    fn = (function or "").strip()
    if not fn:
        return {"error": "function required, e.g. balanceOf(address) or 'balanceOf' with argument=<address>"}
    base = fn.split("(")[0]
    if base in TRC20_ARITY:
        arity = TRC20_ARITY[base]
        selector = base + "(" + ",".join(["address"] * arity) + ")"
        parts = []
        for arg in (argument, argument2)[:arity]:
            p = _tron_abi_param_address(arg)
            if not p:
                return {"error": "%s needs %d TRON address argument(s)" % (base, arity)}
            parts.append(p)
        param = "".join(parts)
        kind = output_type or ("string" if base in ("symbol", "name") else "uint256")
    else:
        selector = fn
        param = parameter or ""
        kind = output_type or "uint256"
    r = _tron("wallet/triggerconstantcontract", {
        "owner_address": TRON_ZERO_ADDR, "contract_address": ch,
        "function_selector": selector, "parameter": param, "visible": False}) or {}
    cr = r.get("constant_result") or []
    res = r.get("result") or {}
    msg_raw = res.get("message")
    msg = ""
    if msg_raw:
        try:
            msg = bytes.fromhex(str(msg_raw)).decode("utf-8", "replace")
        except (ValueError, TypeError):
            msg = str(msg_raw)
    # 2026-10-19 (QA P1-7): java-tron sets result.result=true even when the call
    # reverted and returns message="REVERT opcode executed" + empty constant_result.
    reverted = ("REVERT" in msg.upper()) or (not cr) or (not str(cr[0] if cr else ""))
    if reverted:
        return {"ok": False, "revert": "REVERT" in msg.upper(), "contract": _tron_b58(ch),
                "function": selector,
                "error": msg or "constant call returned no value",
                "result_code": res.get("code"),
                "hint": "the function may not exist on this contract, or the call reverted; "
                        "ok:false means the value is not trustworthy"}
    raw = cr[0]
    val = _tron_abi_decode(raw, kind)
    out = {"ok": True, "contract": _tron_b58(ch), "function": selector,
           "output_type": kind, "value": val, "raw": raw,
           "energy_used": r.get("energy_used"),
           "source": "external RPC (read-only constant call)"}
    if base in ("balanceOf", "totalSupply", "allowance") and isinstance(val, int):
        out["value_human"] = round(val / 10 ** 6, 6)
        out["decimals_assumed"] = 6
    if base == "balanceOf" and argument:
        out["holder"] = _tron_b58(_tron_hex(argument))
    return out


def t_tron_chain_economics():
    """TRON 链上经济参数：能量单价、交易费、账户创建费、SR 出块奖励、下次维护。"""
    cp = cached("tron_chainparams", 300, lambda: _tron("wallet/getchainparameters")) or {}
    params = {p.get("key"): p.get("value") for p in (cp.get("chainParameter") or [])}
    nm = _tron("wallet/getnextmaintenancetime") or {}
    ep = cached("tron_energyprice", 300, lambda: _tron("wallet/getenergyprices")) or {}
    tail = (ep.get("prices") or "").split(",")[-1]
    return {
        "energy_fee_sun_per_unit": params.get("getEnergyFee"),
        "transaction_fee_sun": params.get("getTransactionFee"),
        "create_account_fee_sun": params.get("getCreateAccountFee"),
        "create_account_fee_trx": round((params.get("getCreateAccountFee") or 0) / TRON_SUN, 6),
        "witness_pay_per_block_sun": params.get("getWitnessPayPerBlock"),
        "witness_pay_per_block_trx": round((params.get("getWitnessPayPerBlock") or 0) / TRON_SUN, 6),
        "total_energy_limit": params.get("getTotalEnergyLimit"),
        "total_bandwidth_limit": params.get("getTotalNetLimit"),
        "maintenance_interval_s": params.get("getMaintenanceTimeInterval"),
        "next_maintenance_ms": nm.get("num"),
        "unfreeze_delay_days": params.get("getUnfreezeDelayDays"),
        "allow_creation_of_contracts": params.get("getAllowCreationOfContracts"),
        "latest_energy_price": tail.split(":")[-1] if tail else None,
        "how_to_read": ("cost of a TRC-20 transfer = energy consumed by the contract x "
                        "energy_fee_sun_per_unit, paid in TRX unless the sender holds staked energy. "
                        "A plain TRX transfer burns bandwidth instead of energy."),
        "source": "external RPC",
    }


def t_tron_list_witnesses(limit=30):
    """超级代表（SR）与候选节点：出块数、漏块数、票数、官网。"""
    try:
        n = max(1, min(200, int(limit or 30)))
    except (TypeError, ValueError):
        n = 30
    w = cached("tron_witnesses", 60, lambda: _tron("wallet/listwitnesses")) or {}
    ws = w.get("witnesses") or []
    if not ws:
        return {"available": False, "reason": "witness list unavailable"}
    active = [x for x in ws if x.get("isJobs")]
    top = sorted(ws, key=lambda y: -(y.get("totalProduced") or 0))[:n]
    return {
        "registered_witnesses": len(ws),
        "active_block_producers": len(active),
        "top_by_blocks_produced": [
            {"address": _tron_b58(x.get("address") or ""), "url": x.get("url"),
             "blocks_produced": x.get("totalProduced"), "blocks_missed": x.get("totalMissed"),
             "votes": x.get("voteCount"), "in_active_set": bool(x.get("isJobs"))} for x in top],
        "source": "external RPC",
    }


# ============================================================ 2026-10-16 ETH 工具面
# 2026-11-20 起：数据来自外部 ETH RPC（external RPC 免费端点；ETH_EXEC_RPC/ETH_CONS_RPC 可逗号分隔多端点做 fallback）。
# 最终性用 Reth 的 "finalized" 区块标签判定（一行调用，比自己去算 epoch 可靠）。
def _eth_rpc_list(name, default):
    raw = os.environ.get(name, default)
    return [u.strip() for u in raw.split(",") if u.strip()]


ETH_EXECS = _eth_rpc_list("ETH_EXEC_RPC", "http://10.210.254.122:8545")
ETH_CONS = _eth_rpc_list("ETH_CONS_RPC", "http://10.210.254.122:5052")[0]
ETH_WEI = 10 ** 18
ERC20_TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
# 常见代币的 decimals 兜底（查不到 decimals() 时用）；未命中就如实标注未知
ETH_TOKEN_DECIMALS = {
    "0xdac17f958d2ee523a2206206994597c13d831ec7": 6,    # USDT
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": 6,    # USDC
    "0x6b175474e89094c44da98b954eedeac495271d0f": 18,   # DAI
    "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2": 18,   # WETH
}


def _eth(method, params=None, timeout=15):
    last = None
    for url in ETH_EXECS:
        try:
            d = _http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []},
                           timeout=timeout)
            if isinstance(d, dict) and d.get("error"):
                raise RuntimeError(str(d["error"])[:160])
            return (d or {}).get("result")
        except Exception as exc:  # noqa: BLE001
            last = exc
    raise last if last else RuntimeError("no ETH RPC endpoint configured")


def _eth_int(v, default=None):
    if v is None:
        return default
    try:
        return int(v, 16) if isinstance(v, str) else int(v)
    except (TypeError, ValueError):
        return default


def _eth_ok_addr(a):
    return bool(re.fullmatch(r"0x[0-9a-fA-F]{40}", (a or "").strip()))


def _eth_token_decimals(token):
    """查代币 decimals；查不到就用常见表；再不行返回 None（不猜）。"""
    t = (token or "").lower()
    if t in ETH_TOKEN_DECIMALS:
        return ETH_TOKEN_DECIMALS[t]
    try:
        r = _eth("eth_call", [{"to": token, "data": "0x313ce567"}, "latest"], timeout=8)
        if r and r != "0x":
            return _eth_int(r)
    except Exception:  # noqa: BLE001
        pass
    return None


def _eth_finalized_block():
    b = _eth("eth_getBlockByNumber", ["finalized", False], timeout=10)
    return _eth_int((b or {}).get("number"))


def _eth_decode_erc20_logs(receipt):
    out = []
    for lg in (receipt.get("logs") or []):
        topics = lg.get("topics") or []
        if len(topics) < 3 or (topics[0] or "").lower() != ERC20_TRANSFER:
            continue
        try:
            amount = int(lg.get("data") or "0x0", 16)
        except ValueError:
            amount = None
        token = lg.get("address")
        dec = _eth_token_decimals(token)
        out.append({
            "token": token,
            "from": "0x" + topics[1][-40:],
            "to": "0x" + topics[2][-40:],
            "amount_atomic": amount,
            "decimals": dec,
            "amount_human": round(amount / 10 ** dec, 6) if (amount is not None and dec is not None) else None,
            "amount_note": None if dec is not None else "decimals() not readable for this token - raw units only",
        })
    return out


def t_eth_transaction(txid):
    """以太坊交易核验：成功/回滚、确认数、是否已最终确定，以及解出的 ERC-20 转账事件。"""
    t = (txid or "").strip().lower()
    if not t.startswith("0x"):
        t = "0x" + t
    if not re.fullmatch(r"0x[0-9a-f]{64}", t):
        return {"error": "not an Ethereum transaction hash (expected 0x + 64 hex chars)"}
    tx = _eth("eth_getTransactionByHash", [t])
    rc = _eth("eth_getTransactionReceipt", [t])
    if not tx and not rc:
        return {"found": False, "txid": t,
                "reason": "not returned by upstream external ETH RPC",
                "important": ("A miss means the transaction was not returned by our upstream external RPC "
                              "(e.g., pending, dropped, or unindexed), not proof of non-existence.")}
    h = _eth_int((tx or {}).get("blockNumber"))
    out = {"found": True, "txid": t, "block_number": h,
           "from": (tx or {}).get("from"), "to": (tx or {}).get("to"),
           "value_eth": round(_eth_int((tx or {}).get("value"), 0) / ETH_WEI, 12),
           "nonce": _eth_int((tx or {}).get("nonce")),
           "gas_limit": _eth_int((tx or {}).get("gas")),
           "max_fee_per_gas_gwei": round(_eth_int(((tx or {}).get("maxFeePerGas")), 0) / 1e9, 6)
                                     if (tx or {}).get("maxFeePerGas") else None,
           "input_is_contract_call": bool((tx or {}).get("input") and (tx or {}).get("input") != "0x")}
    if rc:
        out["status"] = "success" if _eth_int(rc.get("status")) == 1 else "reverted"
        out["gas_used"] = _eth_int(rc.get("gasUsed"))
        gp = _eth_int(rc.get("effectiveGasPrice"))
        out["effective_gas_price_gwei"] = round(gp / 1e9, 6) if gp else None
        out["fee_eth"] = round(_eth_int(rc.get("gasUsed"), 0) * (gp or 0) / ETH_WEI, 12) if gp else None
        out["erc20_transfers"] = _eth_decode_erc20_logs(rc)
        out["log_count"] = len(rc.get("logs") or [])
        out["contract_created"] = rc.get("contractAddress")
    tip = _eth_int((_eth("eth_getBlockByNumber", ["latest", False]) or {}).get("number"))
    fin = _eth_finalized_block()
    if h:
        out["confirmations"] = (tip - h + 1) if tip else None
        out["finalized"] = bool(fin and h <= fin)
    out["how_to_read"] = ("finalized=true means the block is at or below Ethereum's finalized checkpoint, so "
                          "the transaction cannot be reverted by a reorg. erc20_transfers[] is decoded from "
                          "the receipt logs - for USDT/USDC that is the amount, sender and recipient.")
    out["source"] = "our Reth execution node + finalized checkpoint"
    return out


def t_eth_fee_rates():
    """以太坊费用市场：base fee 走势、优先费分位、以及一笔转账/一次 ERC-20 调用的估算成本。"""
    latest = _eth("eth_getBlockByNumber", ["latest", False]) or {}
    base = _eth_int(latest.get("baseFeePerGas"), 0)
    gas_price = _eth_int(_eth("eth_gasPrice"), 0)
    try:
        prio = _eth_int(_eth("eth_maxPriorityFeePerGas"), 0)
    except Exception:  # noqa: BLE001
        prio = None
    fh = _eth("eth_feeHistory", ["0x5", "latest", [10, 50, 90]]) or {}
    rewards = fh.get("reward") or []
    pcts = {}
    for name, idx in (("p10", 0), ("p50", 1), ("p90", 2)):
        vals = [r[idx] for r in rewards if len(r) > idx]
        if vals:
            pcts[name] = round(sum(_eth_int(v, 0) for v in vals) / len(vals) / 1e9, 6)
    base_series = [round(_eth_int(x, 0) / 1e9, 6) for x in (fh.get("baseFeePerGas") or [])]
    return {
        "base_fee_gwei": round(base / 1e9, 6),
        "next_base_fee_gwei": base_series[-1] if base_series else None,
        "base_fee_last_blocks_gwei": base_series[:-1] or base_series,
        "gas_price_gwei": round(gas_price / 1e9, 6),
        "priority_fee_gwei": round(prio / 1e9, 6) if prio is not None else None,
        "priority_percentiles_gwei": pcts or None,
        "estimated_cost": {
            # 2026-10-19 (QA P2-15): eth_maxPriorityFeePerGas returns 0 on an idle Reth
            # node; use feeHistory percentiles so the estimate is not ~22x too low at p90.
            "simple_eth_transfer_21000_gas_eth": round(
                21000 * (base + ((pcts.get("p50") or 0) * 1e9)) / ETH_WEI, 12),
            "erc20_transfer_65000_gas_eth": round(
                65000 * (base + ((pcts.get("p90") or 0) * 1e9)) / ETH_WEI, 12),
            "assumption": ("ETH transfer priced with the p50 tip, ERC-20 with the p90 tip; "
                           "60,000-70,000 gas for an ERC-20 transfer depending on token/storage."),
            "tip_used_gwei": {"simple": pcts.get("p50"), "erc20": pcts.get("p90")},
        },
        "how_to_read": ("Total fee = gas used x (base fee + priority fee). Use priority_percentiles to pick a "
                        "tip: p10 is a slow/cheap inclusion, p90 is a fast one. The base fee is burned, the "
                        "priority fee goes to the validator."),
        "source": "our ETH RPC (external RPC) (eth_feeHistory + eth_gasPrice + eth_maxPriorityFeePerGas)",
    }


def t_eth_account(address):
    """以太坊账户：ETH 余额、nonce、是否合约账户。"""
    a = (address or "").strip()
    if not _eth_ok_addr(a):
        return {"error": "not an Ethereum address (expected 0x + 40 hex chars)"}
    bal = _eth("eth_getBalance", [a, "latest"])
    nonce = _eth("eth_getTransactionCount", [a, "latest"])
    code = _eth("eth_getCode", [a, "latest"])
    is_contract = bool(code and code != "0x")
    return {
        "address": a,
        "balance_eth": round(_eth_int(bal, 0) / ETH_WEI, 12),
        "nonce": _eth_int(nonce),
        "is_contract": is_contract,
        "code_size_bytes": (len(code) - 2) // 2 if is_contract else 0,
        "note": ("A nonce equal to 0 with an empty code and zero balance means the address has never been "
                 "used on chain; a contract account always has code."),
        "source": "our ETH RPC (external RPC) (eth_getBalance + eth_getTransactionCount + eth_getCode)",
    }


ERC20_ARITY = {"balanceOf": 1, "allowance": 2, "decimals": 0, "symbol": 0, "name": 0, "totalSupply": 0}
# 内置的 ERC-20 selector（keccak 前 4 字节，硬编码 —— 这样 MCP 侧不需要引入 keccak 依赖）
ERC20_SELECTOR = {
    "balanceOf(address)": "70a08231",
    "allowance(address,address)": "dd62ed3e",
    "decimals()": "313ce567",
    "symbol()": "95d89b41",
    "name()": "06fdde03",
    "totalSupply()": "18160ddd",
}


def _eth_abi_pad_addr(a):
    return a[2:].rjust(64, "0").lower() if _eth_ok_addr(a) else ""


def _eth_abi_decode(hx, kind):
    """以太坊返回值解码。注意地址要还原成 0x 形式，不能复用 TRON 那套 base58 解码。"""
    if not hx or not isinstance(hx, str):
        return None
    try:
        if kind == "address":
            return "0x" + hx[-40:]
        if kind == "bool":
            return bool(int(hx, 16))
        if kind == "string":
            off = int(hx[0:64], 16) * 2
            ln = int(hx[off:off + 64], 16)
            return bytes.fromhex(hx[off + 64: off + 64 + ln * 2]).decode("utf-8", "replace")
        return int(hx, 16)
    except Exception:  # noqa: BLE001
        return None


def t_eth_read_contract(contract, function, argument=None, argument2=None,
                        selector=None, parameter=None, output_type=None):
    """以太坊合约**只读调用**（eth_call）。

    ERC-20 常用函数有语法糖（balanceOf / allowance / decimals / symbol / name / totalSupply）；
    其它函数请显式传 `selector`（4 字节 hex）与 ABI 编码好的 `parameter`——
    MCP 侧刻意不引入 keccak 依赖，所以不会去替你猜 selector。
    """
    c = (contract or "").strip()
    if not _eth_ok_addr(c):
        return {"error": "not an Ethereum address (expected 0x + 40 hex chars)"}
    fn = (function or "").strip()
    if selector:
        # 2026-10-19 (QA P1-5): `lstrip("0x")` strips a *character set*, not a prefix:
        # a padded ABI parameter starting with 0x00… lost its padding and the call
        # silently returned a wrong value (USDT balanceOf gave 0 instead of 291368219).
        sel = re.sub(r"^0[xX]", "", str(selector).strip()).lower()
        if not re.fullmatch(r"[0-9a-f]{8}", sel):
            return {"error": "selector must be 4 bytes of hex (8 chars)"}
        sig = fn or "raw"
        param = re.sub(r"^0[xX]", "", str(parameter or "").strip()).lower()
        if not re.fullmatch(r"(?:[0-9a-f]{2})*", param):
            return {"error": "parameter must be an even-length hex string without 0x prefix"}
        kind = output_type or "uint256"
    else:
        base = fn.split("(")[0]
        if base not in ERC20_ARITY:
            return {"error": "unknown function %r - pass an explicit `selector` for non-ERC-20 calls" % fn}
        arity = ERC20_ARITY[base]
        sig = base + "(" + ",".join(["address"] * arity) + ")"
        parts = []
        for arg in (argument, argument2)[:arity]:
            pad = _eth_abi_pad_addr(arg)
            if not pad:
                return {"error": "%s needs %d Ethereum address argument(s)" % (base, arity)}
            parts.append(pad)
        param = "".join(parts)
        kind = output_type or ("string" if base in ("symbol", "name") else "uint256")
        sel = ERC20_SELECTOR.get(sig)
        if not sel:
            return {"error": "no built-in selector for %r" % sig}
    try:
        r = _eth("eth_call", [{"to": c, "data": "0x" + sel + param}, "latest"], timeout=15)
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "contract": c, "function": sig, "error": str(exc)[:160]}
    if not r or r == "0x":
        return {"ok": False, "contract": c, "function": sig, "error": "eth_call returned empty",
                "hint": "the function may not exist on this contract, or the call reverted"}
    raw = r[2:]
    val = _eth_abi_decode(raw, kind)
    out = {"ok": True, "contract": c, "function": sig, "selector": sel, "output_type": kind,
           "value": val, "raw": raw,
           "source": "our ETH RPC (external RPC) (eth_call, read-only, no state change)"}
    if isinstance(val, int) and (sig.startswith("balanceOf") or sig.startswith("totalSupply")
                                 or sig.startswith("allowance")):
        dec = _eth_token_decimals(c)
        out["decimals"] = dec
        if dec is not None:
            out["value_human"] = round(val / 10 ** dec, 6)
    return out


# ============================================================ 2026-10-16 ZEC 交易核验
# Zebra 的 RPC 开了 cookie 认证且 cookie 每次重启都变，所以经 9308 上的只读 helper 取数。
ZEC_HELPER = os.environ.get("ZEC_HELPER", "http://10.210.254.160:8093/rpc")


def _zec(method, params=None, timeout=25):
    d = _http_json(ZEC_HELPER, {"method": method, "params": params or []}, timeout=timeout)
    if not (d or {}).get("ok"):
        raise RuntimeError(str((d or {}).get("error"))[:180])
    return d.get("result")


def t_zec_transaction(txid):
    """Zcash 交易核验：是否上链、第几块、多少确认、透明与屏蔽部分构成。

    诚实边界：**屏蔽（shielded）转账的金额与双方在协议层不可见**，
    只有持有查看密钥的人能解读；本工具如实报告"这笔交易含有多少屏蔽输入/输出"，而不是猜金额。
    """
    t = (txid or "").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", t):
        return {"error": "not a Zcash transaction id (expected 64 hex chars)"}
    try:
        tx = _zec("getrawtransaction", [t, 1], timeout=30)
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        if "not found" in msg.lower() or "-5" in msg:
            return {"found": False, "txid": t, "reason": "not found on our Zebra node",
                    "important": ("Zebra may not retain every historical transaction. A miss is not proof "
                                  "the transaction does not exist - cross-check an explorer before telling "
                                  "anyone a payment did not arrive.")}
        return {"ok": False, "txid": t, "error": "zec helper unavailable: %s" % msg[:160]}
    if not tx:
        return {"found": False, "txid": t}
    conf = tx.get("confirmations")
    vin = tx.get("vin") or []
    vout = tx.get("vout") or []
    shielded_spends = len(tx.get("vShieldedSpend") or [])
    shielded_outputs = len(tx.get("vShieldedOutput") or [])
    orchard = tx.get("orchard") or {}
    orchard_actions = len(orchard.get("actions") or []) if isinstance(orchard, dict) else 0
    # 2026-10-19 (QA P1-4): Ironwood is a first-class shielded pool since NU6; an
    # Ironwood-only transaction used to be reported as "no shielded component".
    ironwood = tx.get("ironwood") or {}
    ironwood_actions = len(ironwood.get("actions") or []) if isinstance(ironwood, dict) else 0
    ironwood_bal_zat = ironwood.get("valueBalanceZat") if isinstance(ironwood, dict) else None
    transparent_out = 0.0
    for o in vout:
        try:
            transparent_out += float(o.get("valueZat") or 0)
        except (TypeError, ValueError):
            pass
    return {
        "found": True, "txid": tx.get("txid") or t,
        "confirmations": conf,
        "block_height": tx.get("height"),
        "block_hash": tx.get("blockhash"),
        "block_time": tx.get("blocktime"),
        "in_active_chain": tx.get("in_active_chain"),
        "size_bytes": tx.get("size"),
        "version": tx.get("version"),
        "expiry_height": tx.get("expiryheight"),
        "transparent": {"inputs": len(vin), "outputs": len(vout),
                        "total_output_zec": round(transparent_out / 1e8, 8)},
        "shielded": {"sapling_spends": shielded_spends, "sapling_outputs": shielded_outputs,
                     "orchard_actions": orchard_actions, "ironwood_actions": ironwood_actions,
                     "ironwood_value_balance_zat": ironwood_bal_zat},
        "has_shielded_component": bool(shielded_spends or shielded_outputs
                                       or orchard_actions or ironwood_actions),
        "not_disclosed_by_protocol": (["shielded amounts", "shielded sender", "shielded recipient"]
                                      if (shielded_spends or shielded_outputs or orchard_actions
                                          or ironwood_actions) else []),
        "how_to_read": ("confirmations counts blocks on top. Zcash reorg risk drops with depth; 100 "
                        "confirmations is the common exchange threshold. If has_shielded_component is true, "
                        "the amounts and parties inside that part are hidden by the protocol - a viewing key "
                        "held by a party to the transaction is the only way to read them."),
        "source": "our Zebra 6.3.0 node via the read-only helper (getrawtransaction verbose)",
    }


# ============================================================ 2026-10-16 节点能力深挖（第二批）
# 原则：**优先加深已有工具，只在出现新动词时才加工具**——tools/list 是真实上下文成本。




def t_eth_get_logs(from_block=None, to_block=None, address=None, topic0=None, limit=50):
    """按区块范围 / 合约地址 / 事件签名拉以太坊日志（eth_getLogs）。默认最近 5 块，上限 50 块。"""
    def to_hex(v, latest):
        if v is None:
            return "latest" if latest else None
        if isinstance(v, str) and (v.startswith("0x") or v in ("latest", "earliest", "pending", "safe", "finalized")):
            return v
        return hex(int(v))
    try:
        n = max(1, min(1000, int(limit or 50)))
    except (TypeError, ValueError):
        n = 50
    latest = _eth_int(_eth("eth_getBlockByNumber", ["latest", False]).get("number"))
    fb = to_hex(from_block, False) or hex(max(0, latest - 4))
    tb = to_hex(to_block, True) or "latest"
    fb_n = None
    tb_n = None
    try:
        fb_n = _eth_int(fb) if fb.startswith("0x") else (latest if fb == "latest" else latest - 4)
        tb_n = _eth_int(tb) if tb.startswith("0x") else (latest if tb == "latest" else None)
        if fb_n is not None and tb_n is not None and tb_n - fb_n > 50:
            return {"error": "block range too wide (max 50 blocks per call)",
                    "from_block": fb, "to_block": tb}
    except Exception:  # noqa: BLE001
        pass
    f = {"fromBlock": fb, "toBlock": tb}
    if address:
        if not _eth_ok_addr(address):
            return {"error": "not an Ethereum address (expected 0x + 40 hex chars)"}
        f["address"] = address
    if topic0:
        t = topic0 if topic0.startswith("0x") else "0x" + topic0
        f["topics"] = [t]
    retried = False
    try:
        logs = _eth("eth_getLogs", [f], timeout=15) or []
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        m = re.search(r"range (\d+)-(\d+)", msg)
        if "exceeds max results" in msg and m:
            f = {"fromBlock": hex(int(m.group(1))), "toBlock": hex(int(m.group(2)))}
            if address:
                f["address"] = address
            if topic0:
                f["topics"] = ["0x" + topic0.lstrip("0x")]
            try:
                logs = _eth("eth_getLogs", [f], timeout=15) or []
                retried = True
            except Exception as exc2:  # noqa: BLE001
                return {"error": str(exc2)[:160], "filter": f}
        elif (tb_n or latest) is not None and (fb_n is None or ((tb_n or latest) - fb_n) > 4):
            end_n = tb_n if tb_n is not None else latest
            f = {"fromBlock": hex(max(0, end_n - 4)), "toBlock": hex(end_n)}
            if address:
                f["address"] = address
            if topic0:
                f["topics"] = ["0x" + topic0.lstrip("0x")]
            try:
                logs = _eth("eth_getLogs", [f], timeout=15) or []
                retried = True
            except Exception as exc2:  # noqa: BLE001
                return {"error": str(exc2)[:160], "filter": f}
        else:
            return {"error": msg[:160], "filter": f}
    out = []
    for lg in logs[:n]:
        entry = {"block_number": _eth_int(lg.get("blockNumber")), "tx_hash": lg.get("transactionHash"),
                 "address": lg.get("address"), "log_index": _eth_int(lg.get("logIndex")),
                 "topics": lg.get("topics"), "data": lg.get("data")}
        tps = lg.get("topics") or []
        if len(tps) >= 3 and (tps[0] or "").lower() == ERC20_TRANSFER:
            dec = _eth_token_decimals(lg.get("address"))
            amt = None
            try:
                amt = int(lg.get("data") or "0x0", 16)
            except ValueError:
                pass
            entry["decoded"] = {"event": "Transfer", "token": lg.get("address"),
                                "from": "0x" + tps[1][-40:], "to": "0x" + tps[2][-40:],
                                "amount_atomic": amt, "decimals": dec,
                                "amount_human": round(amt / 10 ** dec, 6) if (amt is not None and dec is not None) else None}
        out.append(entry)
    return {"filter": f, "auto_narrowed": retried, "matched": len(logs), "returned": len(out),
            "truncated": len(logs) > len(out), "logs": out,
            "note": "ERC-20 Transfer logs are decoded when they match the Transfer topic.",
            "source": "our ETH RPC (external RPC) (eth_getLogs)"}


def t_eth_get_block(height=None, block_hash=None):
    """以太坊区块详情：区块号、时间戳、交易数、gas 使用、base fee、出块者。"""
    if block_hash:
        b = _eth("eth_getBlockByHash", [block_hash, False])
        asked = {"block_hash": block_hash}
    else:
        tag = "latest"
        if height is not None:
            tag = height if isinstance(height, str) else hex(int(height))
        b = _eth("eth_getBlockByNumber", [tag, False])
        asked = {"block": tag}
    if not b:
        return {"found": False, **asked,
                "important": "block not returned by upstream external ETH RPC; a miss is not proof the block does not exist"}
    ts = _eth_int(b.get("timestamp"))
    return {"found": True, "number": _eth_int(b.get("number")), "hash": b.get("hash"),
            "parent_hash": b.get("parentHash"), "timestamp": ts,
            "age_s": int(time.time() - ts) if ts else None,
            "tx_count": len(b.get("transactions") or []),
            "gas_used": _eth_int(b.get("gasUsed")), "gas_limit": _eth_int(b.get("gasLimit")),
            "gas_used_pct": round(100 * (_eth_int(b.get("gasUsed"), 0) / max(1, _eth_int(b.get("gasLimit"), 1))), 2),
            "base_fee_gwei": round(_eth_int(b.get("baseFeePerGas"), 0) / 1e9, 6) if b.get("baseFeePerGas") else None,
            "miner": b.get("miner"), "size_bytes": _eth_int(b.get("size")),
            "source": "our ETH RPC (external RPC) (eth_getBlockByNumber / eth_getBlockByHash)"}


def t_zec_get_treestate(block_hash=None, height=None):
    """Zcash 屏蔽池承诺树状态（Sapling / Orchard / Ironwood 的锚点根）。"""
    try:
        if not block_hash:
            if height is not None:
                block_hash = _zec("getblockhash", [int(height)])
            else:
                block_hash = _zec("getbestblockhash", [])
        ts = _zec("z_gettreestate", [block_hash], timeout=30)
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": str(exc)[:160]}
    if not ts:
        return {"found": False, "block_hash": block_hash}
    out = {"block_hash": ts.get("hash") or block_hash, "height": ts.get("height"),
           "time": ts.get("time"), "pools": {}}
    for pool in ("sapling", "orchard", "ironwood"):
        v = ts.get(pool)
        if isinstance(v, dict):
            c = v.get("commitments") or {}
            out["pools"][pool] = {"final_root": c.get("finalRoot"), "final_state": c.get("finalState")}
        elif v is not None:
            out["pools"][pool] = v
    out["how_to_read"] = ("Each root is the commitment-tree anchor for that shielded pool at this block. "
                          "Wallets and provers need an anchor that their node recognises; comparing roots "
                          "across blocks shows how the shielded sets advance.")
    out["source"] = "our Zebra node via the read-only helper (z_gettreestate)"
    return out


def t_zec_get_network_stats():
    """Zcash 全网与节点状态：内存池、节点版本、算力、难度、区块补贴与资助流向。"""
    out = {"chain": "ZEC"}
    for key, method, params in (("mempool", "getmempoolinfo", []),
                                ("network", "getnetworkinfo", []),
                                ("difficulty", "getdifficulty", []),
                                ("network_hashrate_hs", "getnetworkhashps", []),
                                ("blockchain", "getblockchaininfo", []),
                                ("subsidy", "getblocksubsidy", [])):
        try:
            out[key] = _zec(method, params)
        except Exception as exc:  # noqa: BLE001
            out[key] = {"error": str(exc)[:100]}
    bc = out.get("blockchain") if isinstance(out.get("blockchain"), dict) else {}
    if bc:
        out["height"] = bc.get("blocks")
        out["verification_progress"] = bc.get("verificationprogress")
        out["size_on_disk_gb"] = round((bc.get("size_on_disk") or 0) / 1e9, 1) if bc.get("size_on_disk") else None
    sub = out.get("subsidy") if isinstance(out.get("subsidy"), dict) else {}
    if sub:
        out["funding_streams"] = [{"recipient": f.get("recipient"), "value_zec": f.get("value"),
                                   "value_zat": f.get("valueZat"), "address": f.get("address")}
                                  for f in (sub.get("fundingstreams") or [])]
        out["lockbox_streams"] = [{"recipient": f.get("recipient"), "value_zec": f.get("value"),
                                   "value_zat": f.get("valueZat")}
                                  for f in (sub.get("lockboxstreams") or [])]
        # Zebra 的 getblocksubsidy 里区块产出叫 miner；没有 blocksubsidy 这个键
        out["block_reward_zec"] = sub.get("miner")
        out["founders_reward_zec"] = sub.get("founders")
        out["funding_streams_total_zec"] = sub.get("fundingstreamstotal")
    out["source"] = "our Zebra node via the read-only helper (getmempoolinfo / getnetworkinfo / getnetworkhashps / getblocksubsidy)"
    return out


def t_tron_list_proposals(limit=20):
    """TRON 治理提案：编号、状态、参数改动、赞成票与提案人。"""
    try:
        n = max(1, min(100, int(limit or 20)))
    except (TypeError, ValueError):
        n = 20
    d = cached("tron_proposals", 120, lambda: _tron("wallet/listproposals")) or {}
    ps = d.get("proposals") or []
    if not ps:
        return {"available": False, "reason": "proposal list unavailable"}
    by_state = {}
    for p in ps:
        st = p.get("state") or "UNKNOWN"
        by_state[st] = by_state.get(st, 0) + 1
    top = sorted(ps, key=lambda p: -len(p.get("approvals") or []))[:n]
    return {
        "total_proposals": len(ps),
        "by_state": by_state,
        "top_by_approvals": [{
            "proposal_id": p.get("proposal_id"),
            "proposer": _tron_b58(p.get("proposer_address") or ""),
            "approvals": len(p.get("approvals") or []),
            "state": p.get("state"),
            "create_time": p.get("create_time"),
            "expiration_time": p.get("expiration_time"),
            "parameters": ([{"key": x.get("key"), "value": x.get("value")}
                            for x in (p.get("parameters") or [])]
                           if isinstance(p.get("parameters"), list)
                           else [{"key": k, "value": v} for k, v in (p.get("parameters") or {}).items()]),
        } for p in top],
        "how_to_read": ("A proposal that reaches enough approvals changes a chain parameter at the next "
                        "maintenance window (tron_get_chain_economics reports the interval)."),
        "source": "external RPC",
    }


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        data = body.encode() if isinstance(body, str) else body
        data, gz = self._maybe_gzip(data)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Mcp-Session-Id, Accept")
        self.send_header("Access-Control-Allow-Methods", "POST, OPTIONS")
        if gz:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Vary", "Accept-Encoding")
        plan = getattr(self, "_plan_name", None)
        if plan:
            self.send_header("X-MCP-Plan", plan)
            self.send_header("X-RateLimit-Limit", str(RATE_LIMIT_PER_MIN))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _maybe_gzip(self, data):
        """Compress large bodies when the client accepts gzip.

        2026-10-19 latency: the Cloudflare tunnel carries origin->edge bytes
        uncompressed; gzip here cuts catalog/tools-list transfer ~8-10x.
        """
        ae = (self.headers.get("Accept-Encoding") or "").lower()
        if len(data) >= 1024 and "gzip" in ae and not getattr(self, "_skip_gzip", False):
            return gzip.compress(data, 6), True
        return data, False

    def _cached_body(self, key, builder):
        hit = _GET_CACHE.get(key)
        if hit is None:
            body = builder()
            if isinstance(body, str):
                body = body.encode("utf-8")
            hit = (body, '"' + hashlib.sha256(body).hexdigest()[:32] + '"')
            _GET_CACHE[key] = hit
        return hit

    def _send_cached(self, key, builder, ctype, max_age=300):
        body, etag = self._cached_body(key, builder)
        inm = self.headers.get("If-None-Match") or ""
        if etag in [x.strip() for x in inm.split(",") if x.strip()]:
            self.send_response(304)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", "public, max-age=%d" % max_age)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body, gz = self._maybe_gzip(body)
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "public, max-age=%d" % max_age)
        self.send_header("ETag", etag)
        if gz:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Vary", "Accept-Encoding")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Mcp-Session-Id, Accept")
        self.end_headers()
        self.wfile.write(body)

    def _plan(self):
        """2026-10-16：付费只走 x402，API key 档位已取消。

        恒为匿名；付费额度由 x402 信用余额控制（不再是速率档位）。
        仍然设置 `_plan_name` 以便 `_send()` 照常回 `X-MCP-Plan` 头——这是调用方与审计
        判断「这是免费档还是付费档」的唯一外部标识。
        """
        self._plan_name = "anon"
        return self._plan_name

    def _plan_legacy(self):
        key = self.headers.get("X-API-Key")
        if not key and "key=" in (self.path or ""):
            key = self.path.split("key=", 1)[1].split("&")[0]
        if key:
            self._plan_name = verify_key(key)
        else:
            self._plan_name = "anon"
        return self._plan_name

    def _rate_ok(self, limit):
        ip = self._request_ip()          # 2026-10-19: same trusted-IP rule as quota
        now = time.time()
        with _rl_lock:
            win = _rl.setdefault(ip, [])
            win[:] = [t for t in win if now - t < 60]
            if len(win) >= limit:
                return False
            win.append(now)
        return True

    def do_OPTIONS(self):
        # 2026-10-19 (QA P2-6): complete CORS preflight headers.
        self._send(204, b"", extra={"Access-Control-Allow-Methods": "POST, OPTIONS",
                                    "Access-Control-Max-Age": "86400",
                                    "Allow": "POST, OPTIONS"})

    def do_DELETE(self):
        self._send(405, json.dumps({"jsonrpc": "2.0", "id": None,
                                    "error": {"code": -32000, "message": "DELETE not supported"}}),
                   extra={"Allow": "POST, OPTIONS"})

    def do_PUT(self):
        self._send(405, json.dumps({"jsonrpc": "2.0", "id": None,
                                    "error": {"code": -32000, "message": "PUT not supported"}}),
                   extra={"Allow": "POST, OPTIONS"})

    def do_HEAD(self):
        # headers only: a HEAD response must not carry a body
        self.send_response(405)
        self.send_header("Allow", "POST, OPTIONS")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _credits(self):
        """GET /credits?payer=<address> — read-only credit balance for one payer.

        Address-keyed and derived from public on-chain payments; there is no
        account and no secret to authenticate with. Rate limited per IP.
        """
        if x402_pay is None or not x402_pay.enabled():
            return self._send(503, json.dumps({
                "error": "x402 is not enabled on this deployment"}), "application/json")
        q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        payer = (q.get("payer") or [""])[0].strip()
        if not payer:
            return self._send(400, json.dumps({
                "error": "payer is required",
                "example": "/credits?payer=0x... (Base) or /credits?payer=<solana address>",
                "note": "use the address that signed the payment; no API key exists",
            }), "application/json")
        if len(payer) > 80 or any(ch.isspace() for ch in payer):
            return self._send(400, json.dumps({"error": "payer must be a single address"}),
                              "application/json")
        if not self._rate_ok(60):
            return self._send(429, json.dumps({"error": "rate limited (60/min per IP)"}),
                              extra={"Retry-After": "60"})
        try:
            out = x402_pay.credit_summary(payer)
        except Exception as exc:  # noqa: BLE001
            return self._send(500, json.dumps({"error": "%s: %s" % (type(exc).__name__, exc)[:200]}),
                              "application/json")
        return self._send(200, json.dumps(out, ensure_ascii=False), "application/json; charset=utf-8")

    def do_GET(self):
        # 2026-10-17 修正：SSE 405 只对 MCP 端点本身生效。
        # 原先不判路径 → Accept 带 text/event-stream 的 GET 打在 /tools、/server.json、
        # /stats、/healthz 上也返回 405（公网 /mcp/tools 因此 405，外部探针 tools_json 连续失败）。
        _path = (self.path or "/").split("?")[0]
        # 2026-10-23: editions are served on their own subdomain. Accept the
        # legacy /mcp/<suffix> shape for healthz, tools, stats, server.json and
        # credits so existing client snippets keep working after the split.
        if _path.startswith("/mcp/") and _path not in ("/mcp/docs", "/mcp/docs/"):
            _qs = (self.path or "")[len(_path):]
            self.path = _path[4:] + _qs
            _path = self.path.split("?")[0]
        if _path.rstrip("/") in ("/llms.txt", "/llms-full.txt"):
            return self._send(200, _llms_text(), "text/plain; charset=utf-8")
        _bare = _path in ("", "/", "/mcp", "/mcp/")
        if _bare:
            # 2026-10-19 (QA P1-13, CF-cache-safe): the MCP endpoint answers every GET the
            # same way - 405 JSON - regardless of Accept. The human landing/docs page moved
            # to /mcp/docs, because Cloudflare's cache rule for /mcp cannot key on Accept
            # reliably (it served a cached HTML page to SSE clients).
            return self._send(405, json.dumps({"jsonrpc": "2.0", "id": None, "error": {
                "code": -32000,
                "message": "GET not supported on the MCP endpoint; use POST (Streamable HTTP). "
                           "Human-readable docs: https://robotbase.cc/mcp/docs"}}),
                extra={"Allow": "POST, OPTIONS", "Vary": "Accept"})
        if self.path.startswith("/healthz"):
            return self._send(200, json.dumps({"ok": True, "tools": len(TOOLS),
                                              "version": SERVER_INFO["version"]}))
        if self.path.split("?")[0].rstrip("/") in ("/credits", "/mcp/credits"):
            return self._credits()
        if self.path.startswith("/stats"):
            hours = 24
            if "hours=" in self.path:
                try:
                    hours = max(1, min(int(self.path.split("hours=")[1].split("&")[0]), 720))
                except ValueError:
                    pass
            accept = self.headers.get("Accept") or ""
            want_html = ("format=html" in self.path) or ("format=json" not in self.path and "text/html" in accept)
            if not want_html:
                return self._send(200, json.dumps(usage_stats(hours), ensure_ascii=False))
            d = usage_stats(hours)
            series = usage_hourly(hours)
            peak = max([s["calls"] for s in series] or [1]) or 1
            bars = "".join(
                f'<div class="bar" title="{s["hour"]}: {s["calls"]}" style="height:{(s["calls"]/peak*100) if s["calls"] else 1:.0f}%"></div>'
                for s in series)
            rows = "".join(
                f'<tr><td>{html.escape(t2["tool"])}</td><td>{t2["calls"]}</td>'
                f'<td>{round(t2["calls"]/max(d["total_calls"],1)*100,1)}%</td><td>{t2["avg_ms"]} ms</td></tr>'
                for t2 in d["top_tools"]) or '<tr><td colspan="4" class="muted">No calls yet</td></tr>'
            crows = "".join(
                f'<tr><td>{html.escape(c["client"])}</td><td>{c["calls"]}</td><td>{c["errors"]}</td></tr>'
                for c in d["top_clients"]) or '<tr><td colspan="3" class="muted">No calls yet</td></tr>'
            erows = "".join(
                f'<tr><td>{html.escape(e["reason"])}</td><td>{e["calls"]}</td></tr>'
                for e in d["top_errors"]) or '<tr><td colspan="2" class="muted">No errors</td></tr>'
            krows = "".join(
                f'<tr><td>{html.escape(c["client"])}</td><td>{c["handshakes"]}</td>'
                f'<td>{c["ips"]}</td><td>{html.escape(c["last_seen_utc"])}</td></tr>'
                for c in d["connectors"]) or '<tr><td colspan="4" class="muted">No handshakes yet</td></tr>'
            page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>RobotBase MCP · usage audit</title><style>
body{{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'PingFang SC','Microsoft YaHei',sans-serif;background:#070a0f;color:#e8eef6;margin:0;padding:36px 20px}}
.wrap{{max-width:960px;margin:0 auto}}h1{{margin:0 0 4px;font-size:24px}}.sub{{color:#8b98a9;margin-bottom:24px;font-size:13px}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:26px}}
.card{{background:linear-gradient(160deg,rgba(23,30,42,.85),rgba(15,20,28,.9));border:1px solid rgba(255,255,255,.08);border-radius:14px;padding:14px 16px}}
.k{{font-size:11px;letter-spacing:.12em;text-transform:uppercase;color:#5c6878}}.v{{font-family:ui-monospace,Menlo,monospace;font-size:22px;margin-top:6px}}
.bars{{display:flex;align-items:flex-end;gap:3px;height:120px;background:#0d1219;border:1px solid #1f2733;border-radius:12px;padding:10px;margin-bottom:26px}}
.bar{{flex:1;background:linear-gradient(180deg,#ffc46b,#ff7a2f);border-radius:2px;min-height:2px}}
table{{width:100%;border-collapse:collapse;font-size:14px}}td,th{{border:1px solid #1f2733;padding:8px 10px;text-align:left}}
th{{background:#0f141c;color:#ffc46b}}.muted{{color:#8b949e}}a{{color:#ffc46b}}code{{background:#0d1219;padding:2px 6px;border-radius:6px}}
h2{{font-size:15px;margin:26px 0 10px;color:#ffc46b}}</style></head><body><div class="wrap">
<h1>RobotBase MCP · usage audit</h1>
<div class="sub">Window: last <b>{hours}</b> hours · source <code>the local usage audit store</code> · only the first 16 chars of the IP SHA256 are kept (irreversible)</div>
<div class="cards">
<div class="card"><div class="k">Total calls</div><div class="v">{d["total_calls"]}</div></div>
<div class="card"><div class="k">Errors</div><div class="v">{d["errors"]}</div></div>
<div class="card"><div class="k">Unique clients</div><div class="v">{d["unique_clients"]}</div></div>
<div class="card"><div class="k">Real external calls</div><div class="v">{d.get("real_external_calls", 0)}</div></div>
<div class="card"><div class="k">Real external clients</div><div class="v">{d.get("real_external_clients", 0)}</div></div>
<div class="card"><div class="k">Synthetic calls</div><div class="v">{d.get("synthetic_calls", 0)}</div></div>
<div class="card"><div class="k">Keyed calls</div><div class="v">{d["keyed_calls"]}</div></div>
<div class="card"><div class="k">Active keys</div><div class="v">{d["active_keys"]}</div></div>
</div>
<h2>Calls per hour</h2><div class="bars">{bars}</div>
<h2>Tool ranking</h2>
<table><tr><th>Tool</th><th>Calls</th><th>Share</th><th>Avg latency</th></tr>{rows}</table>
<h2>Who is calling</h2>
<table><tr><th>Client (MCP clientInfo, else User-Agent)</th><th>Calls</th><th>Errors</th></tr>{crows}</table>
<h2>Failure reasons</h2>
<table><tr><th>Reason</th><th>Calls</th></tr>{erows}</table>
<h2>Handshakes (clients that connected — a handshake is not a tool call)</h2>
<table><tr><th>Client</th><th>Handshakes</th><th>Distinct IPs</th><th>Last seen (UTC)</th></tr>{krows}</table>
<p class="sub" style="margin-top:18px">JSON: <a href="/mcp/stats?hours={hours}&amp;format=json">/mcp/stats?format=json</a> ·
other windows: <a href="/mcp/stats?hours=1">1h</a> · <a href="/mcp/stats?hours=6">6h</a> · <a href="/mcp/stats?hours=24">24h</a> · <a href="/mcp/stats?hours=168">7d</a></p>
</div></body></html>"""
            return self._send(200, page, "text/html; charset=utf-8")
        if self.path.startswith("/tools"):
            if "full=1" in self.path:
                return self._send_cached("tools_full",
                                         lambda: json.dumps({"tools": tools_list()}, ensure_ascii=False),
                                         "application/json; charset=utf-8", 300)
            return self._send_cached("tools_compact",
                                     lambda: json.dumps({"tools": tools_compact(), "note": "compact catalog; add ?full=1 for full descriptions"}, ensure_ascii=False),
                                     "application/json; charset=utf-8", 300)
        if self.path.startswith("/server.json") or self.path.startswith("/.well-known/mcp"):
            return self._send_cached("server_card",
                                     lambda: json.dumps(server_card(), ensure_ascii=False),
                                     "application/json; charset=utf-8", 300)
        if _path.rstrip("/") in ("/mcp/docs", "/docs"):
            return self._send(200, docs_html(), "text/html; charset=utf-8", {"Vary": "Accept"})
        if _path == "/openapi.json":
            return self._send_cached(
                "openapi_spec",
                lambda: json.dumps(build_openapi_spec(), ensure_ascii=False),
                "application/json; charset=utf-8",
                300,
            )
        return self._send(404, json.dumps({"error": "not_found",
                                          "hint": "MCP endpoint: POST https://robotbase.cc/mcp; "
                                                  "docs: https://robotbase.cc/mcp/docs"}),
                          extra={"Vary": "Accept"})

    def _request_ip(self):
        """Trusted client IP. 2026-10-19 (QA P1-15): the gateway now sets X-Real-IP
        from the socket peer for direct-origin clients and forwards the CF value for
        tunnel traffic; X-Real-IP therefore wins over client-supplied headers."""
        return (self.headers.get("X-Real-IP")
                or self.headers.get("CF-Connecting-IP")
                or (self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
                or self.client_address[0])

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > 1_048_576:                       # 2026-10-19: request body cap (QA P2-5)
            return self._send(413, json.dumps({"jsonrpc": "2.0", "id": None,
                                               "error": {"code": -32000, "message": "request body too large"}}))
        raw = self.rfile.read(n) if n else b"{}"
        plan = self._plan()
        path = urllib.parse.urlsplit(self.path or "/").path
        if path in X402_ROUTE_MAP:
            return self._handle_x402_rest(path, raw, plan)
        if path not in ("", "/", "/mcp", "/mcp/"):
            return self._send(404, json.dumps({"jsonrpc": "2.0", "id": None,
                                               "error": {"code": -32000, "message": "not found"}}))
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if ctype and ctype != "application/json":
            return self._send(415, json.dumps({"jsonrpc": "2.0", "id": None,
                                               "error": {"code": -32000,
                                                         "message": "Content-Type must be application/json"}}))
        _REQ.ip = self._request_ip()
        _REQ.plan = plan
        # 每次请求都有的两个身份线索，落审计用（ip_hash 看不出客户端是什么）
        _REQ.ua = (self.headers.get("User-Agent") or "")[:160]
        _REQ.notify_ctx = {
            "is_cf": self.headers.get("X-RB-CF") == "1",
            "country": (self.headers.get("X-RB-Country") or "").strip().upper()[:8],
            "ua": _REQ.ua,
        }
        _REQ.authorization = self.headers.get("Authorization") or ""
        _REQ.client = ""
        _REQ.err = ""
        limit = RATE_LIMIT_PER_MIN       # 只有匿名档：付费额度由 x402 信用控制，不再用速率区分
        if not self._rate_ok(limit):
            # 2026-10-19 (QA P2-3): return actionable rate-limit metadata.
            return self._send(429, json.dumps({"jsonrpc": "2.0", "id": None,
                                               "error": {"code": -32000,
                                                         "message": f"rate limited ({limit}/min per IP); "
                                                                    f"paid access is via x402 and does not raise the per-IP rate limit"}}),
                              extra={"X-RateLimit-Remaining": "0", "Retry-After": "60"})
        try:
            msg = json.loads(raw.decode() or "{}")
        except Exception:  # noqa: BLE001
            return self._send(400, json.dumps({"jsonrpc": "2.0", "id": None,
                                               "error": {"code": -32700, "message": "parse error"}}))
        batch = isinstance(msg, list)
        msgs = msg if batch else [msg]
        if batch and (not msgs or len(msgs) > 50):
            return self._send(400, json.dumps({"jsonrpc": "2.0", "id": None,
                                               "error": {"code": -32600,
                                                         "message": "Invalid Request: batch must contain 1-50 elements"}}))
        started = time.time()
        responses = []
        for _m in msgs:
            if not isinstance(_m, dict):
                responses.append({"jsonrpc": "2.0", "id": None,
                                  "error": {"code": -32600,
                                            "message": "Invalid Request: batch element must be an object"}})
                continue
            if _m.get("jsonrpc") not in (None, "2.0"):
                responses.append({"jsonrpc": "2.0", "id": _m.get("id"),
                                  "error": {"code": -32600, "message": "Invalid Request: jsonrpc must be 2.0"}})
                continue
            if not isinstance(_m.get("method"), str):
                responses.append({"jsonrpc": "2.0", "id": _m.get("id"),
                                  "error": {"code": -32600, "message": "Invalid Request: missing method"}})
                continue
            try:
                _r = handle(_m)
            except Exception as _exc:  # noqa: BLE001
                _r = {"jsonrpc": "2.0", "id": _m.get("id"),
                      "error": {"code": -32603, "message": "Internal error: %s" % type(_exc).__name__}}
            if _r is not None:
                responses.append(_r)
        for m, r in zip([x for x in msgs], responses or []):
            if isinstance(m, dict) and m.get("method") == "tools/call":
                name = ((m.get("params") or {}).get("name") or "?")
                ok = not ((r.get("result") or {}).get("isError") is True)
                _ip = (self.headers.get("CF-Connecting-IP") or self.headers.get("X-Forwarded-For")
                       or self.client_address[0])
                _ms = (time.time() - started) * 1000
                log_call(name, ok, _ms, _ip, plan,
                         getattr(_REQ, "ua", ""), getattr(_REQ, "client", ""), getattr(_REQ, "err", ""))
                log_domains(name, (m.get("params") or {}).get("arguments") or {}, ok, _ms, _ip,
                            getattr(_REQ, "client", ""))
        if not responses:
            return self._send(202, b"")
        payload = responses if batch else responses[0]
        accept = (self.headers.get("Accept") or "").lower()
        body = json.dumps(payload, ensure_ascii=False)
        if "text/event-stream" in accept:
            sse = "event: message\ndata: " + body + "\n\n"
            return self._send(200, sse, "text/event-stream; charset=utf-8", {"Cache-Control": "no-store"})
        return self._send(200, body)

    def _handle_x402_rest(self, path, raw, plan):
        spec = X402_ROUTE_MAP[path]
        route_path, tool_name, example_body, tags, _summary = spec
        _REQ.ip = self._request_ip()
        _REQ.plan = plan
        _REQ.ua = (self.headers.get("User-Agent") or "")[:160]
        _REQ.notify_ctx = {
            "is_cf": self.headers.get("X-RB-CF") == "1",
            "country": (self.headers.get("X-RB-Country") or "").strip().upper()[:8],
            "ua": _REQ.ua,
        }
        _REQ.authorization = ""
        _REQ.client = "http-x402"
        _REQ.err = ""
        if not self._rate_ok(RATE_LIMIT_PER_MIN):
            return self._send(429, json.dumps({"error": "rate_limited", "retry_after_sec": 60}),
                              extra={"Retry-After": "60"})
        pay_hdr = (self.headers.get("Payment-Signature") or self.headers.get("X-Payment") or "").strip()
        if not pay_hdr:
            if hermes_notify is not None and not hermes_notify.is_directory_crawler("", _REQ.ua):
                _emit_rb_notify(
                    ("402", _client_ip(), "http_no_payment"),
                    900.0,
                    f"💳 [RobotBase MCP] 触发 x402 收费门禁\n时间：{hermes_notify.bj_now_str()}（北京时间）\n工具：{tool_name} ({route_path})\n原因：http_no_payment（未携带 Payment-Signature）\n访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}",
                )
            ch = _x402_http_challenge(
                route_path, tool_name, example_body, tags,
                "Payment Required. Pay 0.10 or 1.00 USDC via x402 on Base or Solana for reusable call credits.",
            )
            b64 = base64.b64encode(json.dumps(ch, ensure_ascii=False).encode("utf-8")).decode("ascii")
            return self._send(402, json.dumps(ch, ensure_ascii=False), "application/json; charset=utf-8", extra={
                "Payment-Required": b64,
                "Access-Control-Expose-Headers": "Payment-Required, Payment-Response",
            })
        payment_obj = _parse_x402_http_header(pay_hdr)
        if payment_obj is None:
            ch = _x402_http_challenge(route_path, tool_name, example_body, tags, "Malformed x402 payment header.")
            b64 = base64.b64encode(json.dumps(ch, ensure_ascii=False).encode("utf-8")).decode("ascii")
            return self._send(402, json.dumps(ch, ensure_ascii=False), "application/json; charset=utf-8", extra={
                "Payment-Required": b64,
                "Access-Control-Expose-Headers": "Payment-Required, Payment-Response",
            })
        if x402_pay is None or not x402_pay.enabled():
            return self._send(503, json.dumps({"error": "x402_unavailable"}), "application/json; charset=utf-8")
        try:
            body_args = json.loads(raw.decode("utf-8") or "{}") if raw.strip() else {}
            if not isinstance(body_args, dict):
                return self._send(400, json.dumps({"error": "invalid_body", "message": "JSON object expected"}))
        except Exception:
            return self._send(400, json.dumps({"error": "invalid_json"}))
        bad = _metered_precheck(tool_name, body_args)
        if bad is not None:
            return self._send(400, json.dumps(bad, ensure_ascii=False))
        res = x402_pay.try_pay(tool_name, payment_obj)
        if not res.get("ok"):
            reason = str(res.get("reason") or "invalid_payment")
            if hermes_notify is not None:
                _emit_rb_notify(
                    ("402", _client_ip(), reason),
                    900.0,
                    f"💳 [RobotBase MCP] 触发 x402 收费门禁\n时间：{hermes_notify.bj_now_str()}（北京时间）\n工具：{tool_name} ({route_path})\n原因：{reason}\n访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}",
                )
            ch = _x402_http_challenge(route_path, tool_name, example_body, tags, f"Payment rejected: {reason}")
            ch["reason"] = reason
            b64 = base64.b64encode(json.dumps(ch, ensure_ascii=False).encode("utf-8")).decode("ascii")
            return self._send(402, json.dumps(ch, ensure_ascii=False), "application/json; charset=utf-8", extra={
                "Payment-Required": b64,
                "Access-Control-Expose-Headers": "Payment-Required, Payment-Response",
            })
        need = _tool_points(tool_name, body_args)
        payer = res["payer"]
        _pd_key = (payer, tool_name, json.dumps(body_args, sort_keys=True, ensure_ascii=False))
        _pd_now = time.time()
        with _paid_dedup_lock:
            _pd_hit = _paid_dedup.get(_pd_key)
        if _pd_hit and _pd_now - _pd_hit[0] < PAID_DEDUP_TTL:
            _pd_left = x402_pay.balance(payer)
            _pd_out = json.loads(json.dumps(_pd_hit[1]))
            pay_resp = {"success": True, "transaction": res.get("tx", ""), "payer": payer,
                        "credit_remaining": _pd_left, "points_charged": 0, "deduplicated": True}
            if isinstance(_pd_out, dict):
                _pd_out["_x402"] = {**pay_resp, "charged_this_call": False}
            pr_b64 = base64.b64encode(json.dumps(pay_resp, ensure_ascii=False).encode("utf-8")).decode("ascii")
            return self._send(200, json.dumps(_pd_out, ensure_ascii=False, default=str),
                              "application/json; charset=utf-8", extra={
                                  "Payment-Response": pr_b64,
                                  "Access-Control-Expose-Headers": "Payment-Required, Payment-Response",
                              })
        if x402_pay.balance(payer) < need:
            if hermes_notify is not None:
                _emit_rb_notify(
                    ("402", payer, "insufficient"),
                    900.0,
                    f"💳 [RobotBase MCP] 触发 x402 收费门禁\n时间：{hermes_notify.bj_now_str()}（北京时间）\n工具：{tool_name} ({route_path})\n原因：insufficient_credit（余额不足，payer={hermes_notify.mask_addr(payer)}）\n访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}",
                )
            ch = _x402_http_challenge(route_path, tool_name, example_body, tags, "Insufficient credits for this tool.")
            ch["reason"] = "insufficient_credit"
            b64 = base64.b64encode(json.dumps(ch, ensure_ascii=False).encode("utf-8")).decode("ascii")
            return self._send(402, json.dumps(ch, ensure_ascii=False), "application/json; charset=utf-8", extra={
                "Payment-Required": b64,
                "Access-Control-Expose-Headers": "Payment-Required, Payment-Response",
            })
        fn = next((t[3] for t in TOOLS if t[0] == tool_name), None)
        if fn is None:
            return self._send(404, json.dumps({"error": "tool_not_found"}))
        t0 = time.time()
        try:
            out = fn(body_args)
            if _is_soft_err(out):
                if isinstance(out, dict):
                    out.pop("_no_charge", None)
                    out["_x402"] = {"payer": payer, "credit_remaining": x402_pay.balance(payer),
                                   "charged_this_call": False, "points_charged": 0, "note": "no charge on tool error"}
                log_call(tool_name, False, int((time.time() - t0) * 1000), _REQ.ip, plan, _REQ.ua, "http-x402", "soft_error")
                return self._send(200, json.dumps(out, ensure_ascii=False, default=str), "application/json; charset=utf-8")
            left = x402_pay.spend(payer, tool_name, need)
            if left < 0:
                left = 0
            _pd_store = json.loads(json.dumps(out)) if isinstance(out, dict) else {"result": out}
            with _paid_dedup_lock:
                if len(_paid_dedup) >= PAID_DEDUP_MAX:
                    for _k in sorted(_paid_dedup, key=lambda k: _paid_dedup[k][0])[:64]:
                        _paid_dedup.pop(_k, None)
                _paid_dedup[_pd_key] = (time.time(), _pd_store)
            if hermes_notify is not None:
                _bj = hermes_notify.bj_now_str()
                _vline = hermes_notify.visitor_line(_client_ip(), getattr(_REQ, "notify_ctx", None))
                _asum = hermes_notify.arg_summary(tool_name, body_args)
                _mpayer = hermes_notify.mask_addr(res["payer"])
                _net_used = res.get("network") or x402_pay.cfg().get("network", "")
                if res.get("pack_calls") and not res.get("replayed"):
                    _txs = str(res.get("tx") or "")[:18]
                    _emit_rb_notify(
                        None,
                        0.0,
                        f"💰 [RobotBase MCP] x402 链上入账成功\n时间：{_bj}（北京时间）\n网络：{_net_used} · 入账：+{res.get('pack_calls')} credits · 剩余：{left} credits\n付款方：{_mpayer}" + (f" · tx={_txs}" if _txs else "") + f"\n工具：{tool_name}" + (f" ({_asum})" if _asum else "") + f"\n访客：{_vline}",
                    )
                else:
                    _emit_rb_notify(
                        ("x402_call", res["payer"]),
                        300.0,
                        f"🟢 [RobotBase MCP] x402 付费调用活跃\n时间：{_bj}（北京时间）\n网络：{_net_used} · 扣费：-{need} · 剩余：{left} credits（payer={_mpayer}）\n工具：{tool_name}" + (f" ({_asum})" if _asum else "") + f"\n访客：{_vline}",
                    )
            pay_resp = {"success": True, "transaction": res.get("tx", ""), "payer": res["payer"],
                        "credit_remaining": left, "points_charged": need}
            if isinstance(out, dict):
                out["_x402"] = {**pay_resp, "charged_this_call": True}
            log_call(tool_name, True, int((time.time() - t0) * 1000), _REQ.ip, plan, _REQ.ua, "http-x402", "")
            pr_b64 = base64.b64encode(json.dumps(pay_resp, ensure_ascii=False).encode("utf-8")).decode("ascii")
            return self._send(200, json.dumps(out, ensure_ascii=False, default=str),
                              "application/json; charset=utf-8", extra={
                                  "Payment-Response": pr_b64,
                                  "Access-Control-Expose-Headers": "Payment-Required, Payment-Response",
                              })
        except Exception as exc:  # noqa: BLE001
            if hermes_notify is not None:
                _emit_rb_notify(
                    ("err", _client_ip(), tool_name),
                    300.0,
                    f"⚠️ [RobotBase MCP] HTTP x402 工具调用报错\n时间：{hermes_notify.bj_now_str()}（北京时间）\n工具：{tool_name} ({route_path})\n错误：{type(exc).__name__}: {str(exc)[:120]}\n访客：{hermes_notify.visitor_line(_client_ip(), getattr(_REQ, 'notify_ctx', None))}",
                )
            log_call(tool_name, False, int((time.time() - t0) * 1000), _REQ.ip, plan, _REQ.ua, "http-x402", str(exc)[:180])
            return self._send(500, json.dumps({"error": f"{type(exc).__name__}: {str(exc)[:180]}"}))

# ---- 2026-10-25: per-edition llms.txt (previously 404 on subdomains) ----
def _llms_text():
    base = _EDITION_BASE.get(EDITION, "https://robotbase.cc")
    lines = ["# RobotBase MCP — Exclusive Telegram Intelligence",
             "",
             "> " + _edition_card_desc(),
             "",
             "Endpoint: %s/mcp" % base,
             "Tools: %d" % len(TOOLS),
             "Transport: MCP Streamable HTTP (2025-06-18), stateless; x402 needs no API key or account.",
             "Metering: one shared 100 free calls/day/IP across all %d tools; beyond that x402 USDC on Base or Solana (1 credit = $0.01)." % len(TOOLS),
             "",
             "## Tools", ""]
    for name, desc, *_ in _ordered_tools():
        first = (desc or "").replace("\n", " ").strip()
        cut = first.find(". ")
        if cut > 0:
            first = first[:cut + 1]
        if len(first) > 180:
            first = first[:177] + "..."
        lines.append("- `%s` — %s" % (name, first))
    lines += ["", "Server card: %s/mcp/server.json" % base,
              "Docs: %s/mcp/docs" % base,
              "Overview: https://robotbase.cc/llms.txt", ""]
    return "\n".join(lines)


# ---- 2026-12-15: unified TG + Web3 server card ----
_EDITION_BASE = {
    "tg": "https://robotbase.cc",
}


def _edition_card_desc():
    n = len(TOOLS)
    return ("RobotBase MCP is an exclusive Telegram Intelligence read-only MCP endpoint (%d tools at https://robotbase.cc/mcp) "
            "across 16M+ indexed public messages and 220K+ channels: alpha radar, live search, channel discovery, "
            "mention velocity trends, channel dossiers, scam check, daily briefs, and corpus stats. "
            "First %d calls/day/IP are free across all tools; after that x402 USDC (Base/Solana) or Pro monthly ($29-$99/mo)."
            % (n, FREE_CALLS_PER_DAY))


def server_card():
    base = _EDITION_BASE.get(EDITION, "https://robotbase.cc")
    n = len(TOOLS)
    pricing = {
        "free_calls_per_day": FREE_CALLS_PER_DAY,
        "free_scope": "per IP, shared across all %d tools" % n,
        "risk_library_free_calls_per_day": FREE_CALLS_PER_DAY,
        "metered": "past the shared %d/day: x402 USDC on Base or Solana (flat 1 credit = $0.01 USDC across all 8 tools — same billing & quota rules as qusou.app/mcp; packs: 0.10 USDC = 10 credits, 1.00 USDC = 100 credits)" % FREE_CALLS_PER_DAY,
        "api_key": "none for x402; no account required",
        "subscription": "optional Pro/Custom plans ($29-$99/mo) via admin@robotbase.cc",
    }
    tags = [
        "mcp-server", "read-only", "x402", "ai-agents",
        "telegram", "telegram-intelligence", "alpha-radar", "osint", "scam-check",
    ]
    return {
        "name": SERVER_INFO["name"],
        "title": SERVER_INFO["title"],
        "version": SERVER_INFO["version"],
        "description": _edition_card_desc(),
        "homepage": base + "/mcp/docs",
        "transport": {"type": "streamable-http", "url": base + "/mcp"},
        "endpoints": {"tools": base + "/mcp/tools", "stats": base + "/mcp/stats?hours=24",
                      "credits": base + "/mcp/credits?payer=<address>"},
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": {"tools": {"listChanged": False}},
        "auth": {"type": "none", "optional": "x402 (USDC) for metered tools; no account required for x402"},
        "rateLimits": {"anonymous": "120/min per IP",
                       "note": "no keyed tier exists"},
        "tags": tags,
        "pricing": pricing,
        "tool_count": n,
        "tools": [{"name": t[0], "description": t[1]} for t in _ordered_tools()],
    }


X402_REST_ROUTES = [
    ("/api/x402/tg/alpha-radar", "tg_alpha_radar", {"category": "all", "hours": 24, "limit": 10}, ["Telegram"], "Scan surging Telegram tickers, EVM contracts & AI GitHub repos"),
    ("/api/x402/tg/search-messages", "tg_search_messages", {"query": "Solana", "days": 7, "limit": 5}, ["Telegram"], "Search 16M+ indexed public Telegram channel and group messages"),
    ("/api/x402/tg/search-channels", "tg_search_channels", {"query": "crypto", "kind": "channel", "limit": 5}, ["Telegram"], "Search and rank 220K+ public Telegram channels, groups, and bots"),
    ("/api/x402/tg/trends", "tg_trends", {"keywords": ["BTC", "Solana"], "days": 7}, ["Telegram"], "Compare daily Telegram mention velocity and momentum for 1-5 keywords"),
    ("/api/x402/tg/channel-dossier", "tg_channel_dossier", {"identifier": "@crypto"}, ["Telegram"], "Get structured due-diligence dossier on a Telegram channel or group"),
    ("/api/x402/tg/scam-check", "tg_scam_check", {"target": "@crypto"}, ["Telegram", "Security"], "Run heuristic scam, impersonation, and risk check on a Telegram target"),
    ("/api/x402/tg/daily-brief", "tg_daily_brief", {"lang": "en"}, ["Telegram"], "Fetch RobotBase's curated daily Telegram intelligence digest"),
]
X402_ROUTE_MAP = {r[0]: r for r in X402_REST_ROUTES}


def _parse_x402_http_header(raw_hdr):
    s = (raw_hdr or "").strip()
    if not s:
        return None
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            return obj if isinstance(obj, dict) else None
        except Exception:
            return None
    try:
        padded = s + "=" * (-len(s) % 4)
        obj = json.loads(base64.b64decode(padded).decode("utf-8"))
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _x402_http_challenge(route_path, tool_name, example_body, tags, error_msg):
    tool_entry = next((t for t in TOOLS if t[0] == tool_name), None)
    desc = tool_entry[1] if tool_entry else f"RobotBase {tool_name}"
    in_sch = _schema_normalize(tool_entry[2]) if tool_entry else {"type": "object", "properties": {}}
    return {
        "x402Version": 2,
        "error": error_msg,
        "resource": {
            "url": "https://robotbase.cc" + route_path,
            "method": "POST",
            "description": desc[:240],
            "mimeType": "application/json",
            "tags": list(tags),
            "serviceName": "RobotBase",
        },
        "accepts": x402_pay.all_requirements() if (x402_pay is not None and x402_pay.enabled()) else [],
        "extensions": {
            "bazaar": {
                "info": {
                    "input": {
                        "type": "http",
                        "method": "POST",
                        "bodyType": "json",
                        "body": example_body,
                    }
                },
                "schema": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "type": "object",
                    "properties": {
                        "input": {
                            "type": "object",
                            "properties": {
                                "type": {"const": "http"},
                                "method": {"const": "POST"},
                                "bodyType": {"const": "json"},
                                "body": in_sch,
                            },
                            "required": ["type", "method", "bodyType", "body"],
                        }
                    },
                    "required": ["input"],
                },
            }
        },
    }


def build_openapi_spec():
    tool_lookup = {t[0]: t for t in TOOLS}
    paths = {
        "/mcp/tools": {
            "get": {
                "operationId": "list_mcp_tools",
                "security": [],
                "tags": ["Discovery"],
                "summary": "List all 8 RobotBase Telegram Intelligence MCP tools (free catalog)",
                "responses": {
                    "200": {
                        "description": "Compact MCP tool catalog JSON",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "tools": {"type": "array", "items": {"type": "object"}},
                                    },
                                }
                            }
                        },
                    }
                },
            }
        }
    }
    for route_path, tool_name, example_body, tags, summary in X402_REST_ROUTES:
        t_entry = tool_lookup.get(tool_name)
        desc = t_entry[1] if t_entry else summary
        in_sch = _schema_normalize(t_entry[2]) if t_entry else {"type": "object", "properties": {}}
        out_sch = TOOL_OUTPUT_SCHEMAS.get(tool_name, {"type": "object", "additionalProperties": True})
        is_req = bool(in_sch.get("required"))
        paths[route_path] = {
            "post": {
                "operationId": tool_name,
                "summary": summary,
                "description": desc,
                "tags": list(tags),
                "x-payment-info": {
                    "price": {"mode": "fixed", "currency": "USD", "amount": "0.100000"},
                    "protocols": [{"x402": {}}],
                },
                "requestBody": {
                    "required": is_req,
                    "content": {
                        "application/json": {
                            "schema": in_sch,
                            "example": example_body,
                        }
                    },
                },
                "responses": {
                    "200": {
                        "description": "Successful JSON response",
                        "content": {"application/json": {"schema": out_sch}},
                    },
                    "402": {
                        "description": "Payment Required — x402 v2 Payment-Required header (Base USDC or Solana USDC)"
                    },
                },
            }
        }
    return {
        "openapi": "3.1.0",
        "info": {
            "title": "RobotBase — Exclusive Telegram Intelligence API",
            "version": SERVER_INFO["version"],
            "description": "Exclusive Telegram Intelligence across 16M+ indexed public messages and 220K+ channels (alpha radar, search, trends, channel dossiers, scam checks, daily briefs, corpus stats).",
            "x-guidance": (
                "Paid REST routes (/api/x402/tg/*) return an HTTP 402 x402 v2 Payment-Required challenge on Base or Solana USDC. "
                "Settling one 0.10 USDC pack issues 10 reusable credits tied to the signed payment payload (flat 1 credit = $0.01 USDC across all 8 tools, aligned with qusou.app/mcp) — resend the same Payment-Signature header across calls until spent. "
                "All 8 Telegram Intelligence tools are also available over MCP Streamable HTTP at POST https://robotbase.cc/mcp with 100 free calls/day/IP (or Pro monthly plans at admin@robotbase.cc)."
            ),
            "contact": {"email": "ops@robotbase.cc", "url": "https://robotbase.cc/"},
        },
        "servers": [{"url": "https://robotbase.cc"}],
        "paths": paths,
    }


if __name__ == "__main__":
    init_usage()
    init_risk_db()
    if x402_pay is not None:
        try:
            x402_pay.init()
            print("[x402] ledger ready; enabled=%s" % x402_pay.enabled(), flush=True)
        except Exception as exc:  # noqa: BLE001
            print("[x402] init failed: %s" % exc, flush=True)
    if tg_tools is not None and hasattr(tg_tools, "start_alpha_warmer"):
        tg_tools.start_alpha_warmer()
    _bind = os.environ.get("RB_BIND", "127.0.0.1").strip() or "127.0.0.1"
    _port = _env_int("RB_PORT", PORT)
    class _RBHTTPServer(ThreadingHTTPServer):
        daemon_threads = True
        request_queue_size = 512      # 2026-10-19 (QA P2-18): was 5 -> SYN-retransmit stalls
        allow_reuse_address = True

    _RBHTTPServer((_bind, _port), H).serve_forever()
