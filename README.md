# RobotBase MCP — Exclusive Telegram Intelligence + Web3, Content & Dev

> **Status 2026-12-15 — v0.40.1.**
> **Most MCP servers only wrap web search or generic RPCs — RobotBase gives your AI agent real-time Telegram intelligence nobody else has:** **9.6M+ indexed public Telegram posts & 160K+ channels/groups/bots** via [`https://tg.robotbase.cc/mcp`](https://tg.robotbase.cc/mcp), paired with **Web3** (14 tools, 5 live chains via external RPC, 0 self-hosted), **Content** (18 tools, 80,354 public-domain books) and **Dev** (1 tool).

---

## Why RobotBase? (What Other MCP Providers Don't Have)

- **Exclusive 9.6M+ Message / 160K+ Channel Telegram Corpus** — Real-time public Telegram narratives, crypto alpha, AI releases and community signals hours or days before search engines pick them up.
- **No Telegram Account or MTProto Session Required** — Stateless Streamable HTTP (`2025-06-18`) backed by our clean indexed corpus ([qusou.app](https://qusou.app/)), with strict NSFW/grey-market safety filtering.
- **Built for Agent Workflows** — Not just raw search: compare 3–30 day mention velocity (`tg_trends`), pull structured channel due-diligence dossiers (`tg_channel_dossier`), run heuristic scam/impersonation scoring (`tg_scam_check`), and fetch compact daily digests (`tg_daily_brief`).
- **Zero API Keys, Shared Free Tier, Keyless x402** — **10 free calls/day/IP** shared across all tools and editions; beyond that pay per call ($0.01–$0.02 for TG) in USDC on Base or Solana over x402.

---

## 30-Second Quick Start (Telegram Intelligence Flagship)

**Claude Code:**

```bash
claude mcp add --transport http robotbase-tg https://tg.robotbase.cc/mcp
```

**Cursor / Claude Desktop / Codex / Cline:**

```json
{
  "mcpServers": {
    "robotbase-tg": {
      "type": "http",
      "url": "https://tg.robotbase.cc/mcp"
    }
  }
}
```

**Try live calls immediately (`curl`):**

```bash
# 1) Search 9.6M+ indexed public Telegram posts
curl -s https://tg.robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tg_search_messages","arguments":{"query":"deepseek","limit":5}}}'

# 2) Compare daily Telegram mention velocity over 7 days
curl -s https://tg.robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"tg_trends","arguments":{"keywords":["deepseek","claude"],"days":7}}}'

# 3) Run heuristic scam & impersonation check on a @username or project
curl -s https://tg.robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tg_scam_check","arguments":{"target":"QuSouMovie"}}}'
```

Live interactive demo (no signup): <https://robotbase.cc/try> · Deep-dive guide: <https://robotbase.cc/guides/telegram-intelligence-mcp>

---

## Endpoints

| Edition | Endpoint | Tools | Audience |
|---|---|---:|---|
| **TG (Flagship · Exclusive)** | `https://tg.robotbase.cc/mcp` | **7** | **Exclusive Telegram intelligence**: 9.6M+ posts, 160K+ channels, trends, dossiers, scam check |
| **Web3** | `https://web3.robotbase.cc/mcp` | **14** | Ethereum / Base / Polygon / BSC / Solana verification, prediction markets, crypto trends |
| **Content** | `https://content.robotbase.cc/mcp` | **18** | social hot lists, attention trends, 16 CyberLibrary book tools (80,354 public-domain books) |
| **Dev** | `https://dev.robotbase.cc/mcp` | **1** | developer ecosystem trends (`dev_trending`: GitHub / HF / npm / PyPI / HN) |
| Web3 compatibility alias | `https://robotbase.cc/mcp` | **14** | alias of the Web3 edition |

Each edition exposes only its own tools; the **10-call/day/IP free pool** and **x402 credit balance** are shared across all four.

---

## Telegram Intelligence Tool Surface (7 Exclusive Tools)

| Tool | Description | Cost after free pool |
|---|---|---:|
| `tg_search_messages` | Full-text search across 9.6M+ deduplicated public Telegram posts with views/forwards & attribution | 1 credit ($0.01) |
| `tg_search_channels` | Discover and rank 160K+ public channels, groups & bots by keyword, language, category & members | 1 credit ($0.01) |
| `tg_trends` | Compare 3–30 day daily mention velocity, momentum & top discussing channels for 1–5 keywords | 2 credits ($0.02) |
| `tg_channel_dossier` | Structured channel due diligence: 7d post velocity, avg views/forwards, originality & related channels | 2 credits ($0.02) |
| `tg_scam_check` | Heuristic scam, impersonation & rug-risk assessment (0–100 score) for `@username`, `t.me` link or keyword | 2 credits ($0.02) |
| `tg_daily_brief` | Curated daily Telegram intelligence digest (<3.1 KB compact payload) | 1 credit ($0.01) |
| `tg_corpus_stats` | Live corpus scale, indexed entity/message counts & latest digest metadata | 1 credit ($0.01) |

---

## Additional Editions (Web3 · Content · Dev)

- **Web3 (14 tools, 5 live chains via managed external RPC, 0 self-hosted):**
  - 4 status/overview tools (`list_chains`, `chain_status`, `robotbase_services`, `robotbase_capabilities`)
  - 6 Ethereum tools (`eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`, `eth_get_account`, `eth_get_fee_rates`)
  - `evm_rpc` for Base / Polygon / BSC allowlisted read-only JSON-RPC
  - `solana_rpc` for Solana allowlisted read-only JSON-RPC
  - 2 market tools (`prediction_market_odds`, `crypto_trending`)
- **Content (18 tools):** `social_hot`, `attention_trend` + 16 CyberLibrary book tools across 80,354 public-domain books in 23 languages.
- **Dev (1 tool):** `dev_trending` across GitHub, Hugging Face, npm, PyPI and Hacker News.

No raw RPC endpoint is published. Every read path is read-only MCP (`no signing, no trading, no custody`).

---

## Pricing

- **10 free calls/day/IP**, shared across all tools and editions; overview/catalog tools stay free.
- Past the free pool: **x402 USDC on Base or Solana** (1 credit = $0.01; packs: 10 credits / 0.10 USDC, 100 credits / 1.00 USDC).
- Zero accounts, zero API keys, zero subscriptions.

## Full Hosted Implementation

`server_editions.py` + `tg_tools.py` contain the full multi-edition server:

```bash
RB_EDITION=tg RB_PORT=8094 python3 server_editions.py
```

`server.py` is a **legacy** dependency-free reference subset (v0.32.0) retained for historical inspection only; it is not the hosted endpoint and must not be used in production.

## Docker

```bash
docker build -t robotbase-mcp .
docker run --rm -p 8094:8094 -e RB_EDITION=tg robotbase-mcp
```

## Configuration

All backends and secrets are environment-driven. No credentials are committed.

```text
RB_EDITION=tg              # tg | web3 | content | dev
RB_PORT=8094
RB_BIND=127.0.0.1

# Telegram Intelligence edition (RB_EDITION=tg)
RB_TG_API_URL, RB_TG_API_TOKEN
RB_PUBLIC_MCP_URL          # optional override for x402 resource.url (e.g. https://tg.robotbase.cc/mcp)

# external RPC endpoints (managed; no local nodes)
ETH_EXEC_RPC, ETH_CONS_RPC
BASE_RPC, POLYGON_RPC, BSC_RPC, SOLANA_RPC
ALCHEMY_KEY2
```

See `examples/env.example` for a local reference setup.

## MCP Registry

- `io.github.wygogogo19/robotbase-tg` — **Telegram Intelligence (Flagship · Exclusive)**
- `io.github.wygogogo19/robotbase-mcp` — Web3 alias
- `io.github.wygogogo19/robotbase-web3` — Web3
- `io.github.wygogogo19/robotbase-content` — Content
- `io.github.wygogogo19/robotbase-dev` — Dev

## Changelog
- **2026-12-15 — v0.40.1**: published the updated TG-first flagship descriptions across all 5 MCP Registry manifests and GitHub Release.
- **2026-12-15 — v0.40.0**: repositioned **Telegram Intelligence** (`https://tg.robotbase.cc/mcp`, 9.6M+ public messages / 160K+ channels) as RobotBase's flagship differentiator across the site, `/try` interactive runner, new `/guides/telegram-intelligence-mcp`, `README.md`, `smithery.yaml`, `llms.txt`, and all 5 MCP Registry manifests.
- **2026-12-15 — v0.39.1**: updated Telegram Intelligence corpus metrics to **9.6M+ indexed messages / 160K+ channels** (`tg_tools.py`, `server_editions.py`, docs), switched its public site links to `https://qusou.app`, restored the 7 `tg_*` entries in `x402-resources.json`, and synced all 5 MCP Registry manifests.
- **2026-12-15 — v0.39.0**: retired 17 auxiliary tools and their backend services. The surface is now focused on Telegram intelligence, chain reads, market data and the book corpus: **TG 7 / Web3 14 / Content 18 / Dev 1**.
- **2026-12-15 — v0.38.1**: added the Telegram Intelligence edition (`https://tg.robotbase.cc/mcp`) via `tg_tools.py`, added `RB_PUBLIC_MCP_URL` support to `x402_pay.py`, and added `io.github.wygogogo19/robotbase-tg` to the MCP Registry manifests.
- **2026-12-15 — v0.38.0**: retired the self-hosted BTC (9382) and XMR (9381) nodes together with robotbase.cc's BTC/XMR surface. Hosted Web3 moved to 5 chains via managed external RPC.

## License

MIT
