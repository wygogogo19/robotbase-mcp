# RobotBase MCP — Exclusive Telegram Intelligence (8 Tools)

> **Status 2026-12-17 — v0.43.2 (Telegram Ecosystem Data, Hosted MCP & Directory Hub · Data infrastructure powered by [qusou.app](https://qusou.app/)).**
> **Old note:** (Restored Hosted MCP + [RobotBase Observatory](https://robotbase.cc/)).**
> **Focused exclusively on Telegram Intelligence at [`https://robotbase.cc/mcp`](https://robotbase.cc/mcp):** **8 read-only tools** across **13.6M+ indexed public messages & 209K+ channels/groups** — proactive alpha radar, full-text search, channel discovery, mention velocity trends, due-diligence dossiers, heuristic scam checks, bilingual daily briefs, and live corpus stats.
> On-chain RPC and Web3 market tools have been retired so every call goes straight to low-latency Telegram intelligence.

---

## Why RobotBase?

- **Exclusive 13.6M+ Message / 209K+ Channel Corpus** — Spot surging tickers, EVM contract launches, AI open-source chatter, and community risk warnings hours or days before search engines index them.
- **Zero Telegram Login / No MTProto Session Needed** — Stateless Streamable HTTP (`2025-06-18`) with `outputSchema` & `structuredContent`, OpenAPI 3.1 x402 REST routes, and strict NSFW/grey-market safe filtering.
- **Flexible Billing (Free + x402 USDC + Pro Monthly)** — **1,000 free calls/day/IP** shared across all 8 tools; pay per call via x402 USDC (Base/Solana), or grab a **Pro / Custom Monitor ($29–$99/mo)** Bearer token via [`admin@robotbase.cc`](mailto:admin@robotbase.cc).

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
# 1) Proactive 24h alpha radar across 209K+ public channels
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tg_alpha_radar","arguments":{"category":"all","hours":24,"limit":5}}}'

# 2) Search 13.6M+ indexed public Telegram posts
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"tg_search_messages","arguments":{"query":"deepseek","limit":5}}}'

# 3) Run heuristic scam & impersonation check on a @username or keyword
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tg_scam_check","arguments":{"target":"crypto"}}}'
```

Live interactive sandbox (no signup): <https://robotbase.cc/try> · Guide: <https://robotbase.cc/channels/>

---

## Complete Tool Surface (8 Exclusive Tools)

| Tool | Description | Cost after free pool |
|---|---|---:|
| `tg_alpha_radar` | Proactive 6h/24h scanner for surging `$tickers`, `0x` contracts & trending AI GitHub repos | 1 credit ($0.01) |
| `tg_search_messages` | Full-text search across 13.6M+ deduplicated public Telegram posts with views/forwards & `t.me` links | 1 credit ($0.01) |
| `tg_search_channels` | Discover and rank 209K+ public channels, groups & bots by keyword, language & members | 1 credit ($0.01) |
| `tg_trends` | Compare 3–30 day daily mention velocity, momentum & top discussing channels for 1–5 keywords | 1 credit ($0.01) |
| `tg_channel_dossier` | Structured channel due diligence: 7d post cadence, avg views/forwards, originality & related peers | 1 credit ($0.01) |
| `tg_scam_check` | Heuristic scam, impersonation & rug-risk score (0–100), 30d mentions, `0x` addresses & warnings | 1 credit ($0.01) |
| `tg_daily_brief` | Curated bilingual daily Telegram intelligence digest (`en` / `bilingual` / `zh`) | 1 credit ($0.01) |
| `tg_corpus_stats` | Live corpus scale, indexed entity/message counts & latest digest coverage | 1 credit ($0.01) |

---

## Pricing: Free + x402 + Pro ($29–$99/mo)

- **Free Tier:** **10 calls/day/IP** shared across all 8 tools (resets 00:00 `Asia/Shanghai`, 120 req/min burst).
- **Self-Serve Pay-Per-Call (x402):** Past the daily free pool, calls return `HTTP 402` with `accepts[]` payment terms (USDC on **Base** or **Solana**: `10 credits = 0.10 USDC`, `100 credits = 1.00 USDC`).
- **Pro / Custom Monitor ($29–$99/mo):**
  - **Pro Bulk API (`$29/mo`):** dedicated Bearer token (MCP + `/api/x402/tg/*` REST), 10,000 calls/month, no wallet required.
  - **Custom Monitor (`$99/mo`):** real-time custom keyword/cashtag/contract/channel alerts pushed to your Webhook or Telegram Bot + 50,000+ calls/month.
  - Email [`admin@robotbase.cc`](mailto:admin@robotbase.cc) for same-day founding-customer onboarding.

---

## Machine-Readable Discovery & Monitoring

- Server Card: <https://robotbase.cc/.well-known/mcp/server-card.json>
- OpenAPI 3.1 (`x402` REST): <https://robotbase.cc/openapi.json>
- Compact Catalog: <https://robotbase.cc/tools.json> · Full Schemas: <https://robotbase.cc/tools.full.json>
- x402 Resources: <https://robotbase.cc/.well-known/x402-resources.json>
- LLM Install Guide: <https://robotbase.cc/llms.txt> · <https://robotbase.cc/llms-install.md>
- 24h Usage Audit: <https://robotbase.cc/mcp/stats?hours=24>

---

## Self-Hosting

```bash
cp examples/env.example .env
# configure RB_TG_API_URL / RB_TG_API_TOKEN
RB_EDITION=tg RB_PORT=8090 python3 server_editions.py
```

See [examples/env.example](examples/env.example), [examples/x402.env.example](examples/x402.env.example), and [examples/curl.md](examples/curl.md).

## Data Infrastructure & Billing Alignment

- **Core Telegram Data Engine:** Powered by [QuSou (qusou.app)](https://qusou.app/) across 209K+ public channels and 13.6M+ messages.
- **Unified x402 & Free Quota:** `1,000` free calls/day/IP (resets `00:00` Beijing time), then flat `1 credit ($0.01 USDC)` per call across all 8 tools via Base/Solana x402 packs (`0.10 USDC = 10 credits`, `1.00 USDC = 100 credits`), aligned identically with `qusou.app/mcp`.
- **Telegram Directory & Navigation:** Browse curated channels at <https://robotbase.cc/channels/>, category verticals at <https://robotbase.cc/categories/>, topic signals at <https://robotbase.cc/signals/>, and open CSV datasets at <https://robotbase.cc/datasets/>.
