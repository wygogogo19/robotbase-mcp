# RobotBase MCP — Exclusive Telegram Intelligence + Web3 (18 Tools)

> **Status 2026-12-15 — v0.42.0.**
> **Consolidated into one high-signal `TG + Web3` surface at [`https://robotbase.cc/mcp`](https://robotbase.cc/mcp):** **8 exclusive Telegram Intelligence tools** across **9.6M+ indexed public messages & 160K+ channels** fused directly with **10 Web3 market and 5-chain verification tools** (Ethereum, Base, Polygon, BSC, Solana via managed external RPC; **0 self-hosted nodes**).
> Generic tools (CyberLibrary, Dev trends, social/attention hotlists, redundant status/meta wrappers) and scattered edition subdomains have been retired.
> **v0.42.0 note:** added proactive **`tg_alpha_radar`** (surging tickers, EVM contracts & AI GitHub repos with CoinGecko cross-tagging), MCP `2025-06-18` `outputSchema` + `structuredContent` on all 18 tools, completed-day trend calculations, stronger scam recall, bilingual daily briefs, and self-service `/try` inputs.

---

## Why RobotBase? (What Other MCP Providers Don't Have)

- **Exclusive 9.6M+ Message / 160K+ Channel Telegram Corpus** — Real-time public Telegram narratives, crypto alpha, AI chatter and community signals hours or days before search engines index them.
- **Zero Telegram Login / No MTProto Session Needed** — Stateless Streamable HTTP (`2025-06-18`) backed by our curated index ([qusou.app](https://qusou.app/)), with strict NSFW/grey-market safety filtering.
- **TG Alpha + On-Chain Proof in One Session** — Compare 3–30 day Telegram mention velocity (`tg_trends`), inspect channel dossiers (`tg_channel_dossier`), score scam/impersonation risk (`tg_scam_check`), price prediction markets (`prediction_market_odds`), and verify settlement directly on ETH, Base, Polygon, BSC, or Solana.
- **Zero API Keys, Shared Free Tier, Keyless x402** — **10 free calls/day/IP** shared across all 18 tools; beyond that settle per call in USDC on Base or Solana over x402 ($0.01–$0.03).

---

## 30-Second Quick Start

**Claude Code:**

```bash
claude mcp add --transport http robotbase https://robotbase.cc/mcp
```

**Cursor / Claude Desktop / Codex / Cline / VS Code:**

```json
{
  "mcpServers": {
    "robotbase": {
      "type": "http",
      "url": "https://robotbase.cc/mcp"
    }
  }
}
```

**Try live calls immediately (`curl`):**

```bash
# 1) Search 9.6M+ indexed public Telegram posts
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tg_search_messages","arguments":{"query":"deepseek","limit":5}}}'

# 2) Compare daily Telegram mention velocity over 7 days
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"tg_trends","arguments":{"keywords":["deepseek","claude"],"days":7}}}'

# 3) Run heuristic scam & impersonation check on a @username or project
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tg_scam_check","arguments":{"target":"QuSouMovie"}}}'

# 4) Verify Ethereum fee market in the same MCP endpoint
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"eth_get_fee_rates","arguments":{}}}'
```

Live interactive demo (no signup): <https://robotbase.cc/try> · TG Guide: <https://robotbase.cc/guides/telegram-intelligence-mcp>

---

## Complete Tool Surface (18 Unified Tools)

### 1. Telegram Intelligence — 8 Exclusive Tools

| Tool | Description | Cost after free pool |
|---|---|---:|
| `tg_alpha_radar` | Proactive 6h/24h scanner across 160K+ channels for surging `$tickers`, `0x` contracts & AI GitHub repos | 3 credits ($0.03) |
| `tg_search_messages` | Full-text search across 9.6M+ deduplicated public Telegram posts with views/forwards & attribution | 1 credit ($0.01) |
| `tg_search_channels` | Discover and rank 160K+ public channels, groups & bots by keyword, language, category & members | 1 credit ($0.01) |
| `tg_trends` | Compare 3–30 day daily mention velocity, momentum & top discussing channels for 1–5 keywords | 2 credits ($0.02) |
| `tg_channel_dossier` | Structured channel due diligence: 7d post velocity, avg views/forwards, originality & related channels | 2 credits ($0.02) |
| `tg_scam_check` | Heuristic scam, impersonation & rug-risk assessment (0–100 score) for `@username`, `t.me` link or keyword | 2 credits ($0.02) |
| `tg_daily_brief` | Curated daily Telegram intelligence digest (<3.1 KB compact payload) | 1 credit ($0.01) |
| `tg_corpus_stats` | Live corpus scale, indexed entity/message counts & category breakdown | 1 credit ($0.01) |

### 2. Web3 Markets & 5-Chain External RPC — 10 Tools

| Category | Tools | Scope & Cost |
|---|---|---|
| **Web3 Market Intelligence (2)** | `prediction_market_odds`, `crypto_trending` | Live Polymarket/Manifold odds + CoinGecko/DEXScreener/DefiLlama momentum · 1 credit ($0.01) |
| **Ethereum External RPC (6)** | `eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`, `eth_get_account`, `eth_get_fee_rates` | Full read-only ETH verification · 1 credit ($0.01) |
| **EVM Multi-Chain RPC (1)** | `evm_rpc` | Read-only Base, Polygon & BSC via managed external RPC · 1 credit ($0.01) |
| **Solana External RPC (1)** | `solana_rpc` | Read-only Solana slots, blocks, balances & token accounts · 1 credit ($0.01) |

---

## Pricing & x402 Billing

- **Free Tier:** **10 calls/day/IP** shared across all 18 tools (resets 00:00 `Asia/Shanghai`, no API key, no signup).
- **Rate Limit:** 120 req/min per IP.
- **Pay-Per-Call (x402):** When the daily free room is spent, calls return `HTTP 402` with `accepts[]` payment terms (USDC on **Base** or **Solana**):
  - **10 credits = 0.10 USDC** ($0.01/credit)
  - **100 credits = 1.00 USDC** ($0.01/credit)
- **Non-custodial & Read-only:** RobotBase never holds private keys, signs transactions, or exposes public RPC endpoints.

---

## Machine-Readable Discovery & Monitoring

- Server Card: <https://robotbase.cc/.well-known/mcp/server-card.json>
- Compact Catalog: <https://robotbase.cc/tools.json> · Full Schemas: <https://robotbase.cc/tools.full.json>
- x402 Resources: <https://robotbase.cc/x402-resources.json>
- LLM Install Guide: <https://robotbase.cc/llms.txt> · <https://robotbase.cc/llms-install.md>
- 24h Usage Audit: <https://robotbase.cc/mcp/stats?hours=24>

---

## Self-Hosting

The repository ships a minimal zero-dependency Python 3.12 server (`server_editions.py` + `server.py` + `tg_tools.py` + `x402_pay.py`) and `Dockerfile`:

```bash
cp examples/env.example .env
# configure RB_TG_API_URL / RB_TG_API_TOKEN and external RPC endpoints
RB_EDITION=tg-web3 RB_PORT=8090 python3 server_editions.py
```

See [examples/env.example](examples/env.example), [examples/x402.env.example](examples/x402.env.example), and [examples/curl.md](examples/curl.md).
