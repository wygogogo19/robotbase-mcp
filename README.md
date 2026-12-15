# RobotBase MCP Server

> **Status 2026-12-15 — v0.40.0.** Hosted Web3 serves **14 read-only tools across 5 live chains**
> (ETH / Base / Polygon / BSC / Solana via managed external RPC, **0 self-hosted**), alongside
> Dev (**1** tool), Content (**18** tools) and Telegram Intelligence (**7** tools).
> `server_editions.py` + `tg_tools.py` are the full hosted multi-edition implementation.
> `server.py` is a **legacy** dependency-free reference subset (v0.32.0); it is **not** the hosted
> endpoint, still contains retired chains and retired tool groups, and must not be used in production.

## Changelog
- **2026-12-15 — v0.40.0**: refined the Telegram Intelligence edition title (exclusive live search, 9.6M+ messages & 160K+ channels); no tool, count or pricing changes (Web3 14 / Dev 1 / Content 18 / TG 7).
- **2026-12-15 — v0.39.1**: updated Telegram Intelligence corpus metrics to **9.6M+ indexed messages / 160K+ channels** (`tg_tools.py`, `server_editions.py`, docs), switched its public site links to `https://qusou.app`, restored the 7 `tg_*` entries in `x402-resources.json`, and synced all 5 MCP Registry manifests.
- **2026-12-15 — v0.39.0**: retired 17 auxiliary tools and their backend services. The surface is now focused on chain reads, market data, Telegram intelligence and the book corpus: **Web3 14 / Dev 1 / Content 18 / TG 7**. The shared 10-call free pool and x402 settlement are unchanged.
- **2026-12-15 — v0.38.1**: added the fourth hosted MCP edition **Telegram Intelligence** (`https://tg.robotbase.cc/mcp`, 7 `tg_*` tools) via `tg_tools.py`, added `RB_PUBLIC_MCP_URL` support to `x402_pay.py`, and added `io.github.wygogogo19/robotbase-tg` to the MCP Registry manifests.
- **2026-12-15 — v0.38.0**: retired the self-hosted BTC (9382) and XMR (9381) nodes together with robotbase.cc's BTC/XMR surface. Hosted Web3 moved to 5 chains, all read through managed external RPC, and the optional XMR prepaid key was removed. x402 still settles in USDC on Base or Solana.
- **2026-12-09 — v0.37.0**: removed TRON from RobotBase (tools, docs, site and monitoring).

**One MCP endpoint for agents: on-chain reads, prediction markets, crypto trends and Telegram intelligence — pay per call.**

## Endpoints

| Edition | Endpoint | Tools | Audience |
|---|---|---:|---|
| **Web3** | `https://web3.robotbase.cc/mcp` | **14** | Ethereum / Base / Polygon / BSC / Solana reads, prediction markets, crypto trends |
| **Dev** | `https://dev.robotbase.cc/mcp` | **1** | developer ecosystem trends |
| **Content** | `https://content.robotbase.cc/mcp` | **18** | social hot lists, attention trends, CyberLibrary |
| **TG** | `https://tg.robotbase.cc/mcp` | **7** | Telegram intelligence: 9.6M+ messages, 160K+ channels, trends, dossiers, scam check |
| Compatibility alias | `https://robotbase.cc/mcp` | **14** | alias of the Web3 edition |

Each edition exposes only its own tools; the 10-call free pool and x402 settlement are shared.

## Live chains

| Chain | Data path |
|---|---|
| ETH / Base / Polygon / BSC / Solana | managed external RPC |

**0 self-hosted nodes.** BTC and XMR are retired: no nodes, no chain tools, no BTC/XMR data.
The x402 payment rail in USDC on Base or Solana is separate and unaffected.

No raw RPC endpoint is published. Every read path is the MCP surface.

## Web3 tool surface (14)

- **2 market tools** — `prediction_market_odds`, `crypto_trending`
- **4 status/overview tools** — `list_chains`, `chain_status`, `robotbase_services`, `robotbase_capabilities`
- **6 Ethereum tools** — `eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`, `eth_get_account`, `eth_get_fee_rates` (managed external RPC, no local node)
- **Base / Polygon / BSC** — `evm_rpc` for allowlisted read-only EVM JSON-RPC
- **Solana** — `solana_rpc` for allowlisted read-only Solana JSON-RPC

## Dev / Content / TG surfaces

- **Dev (1):** `dev_trending` — GitHub / Hugging Face / npm / PyPI / Hacker News trends.
- **Content (18):** `social_hot`, `attention_trend`, and the 16 CyberLibrary public-domain book tools (catalog, TOC, chapter, Markdown, citations, retrieval and search within the corpus).
- **TG (7):** `tg_search_messages`, `tg_search_channels`, `tg_trends`, `tg_channel_dossier`, `tg_scam_check`, `tg_daily_brief`, `tg_corpus_stats` across 9.6M+ indexed public messages and 160K+ channels/groups/bots.

Example calls:

```bash
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"chain_status","arguments":{"chain":"base"}}}'

curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]}}}'

curl -s https://tg.robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tg_corpus_stats","arguments":{}}}'
```

## Pricing

- **10 free calls/day/IP**, shared across all tools and editions; overview/catalog tools stay free
- Past the free pool: x402 USDC on Base or Solana (CyberLibrary calls cost 1-10 credits; most other tools cost 1 credit per call)
- x402 requires no account, no API key and no subscription
- Read-only by construction: no signing, no trading, no custody, no raw RPC

## Full hosted implementation

`server_editions.py` (with `tg_tools.py` for the TG edition) contains the full multi-edition server:

```bash
RB_EDITION=web3 RB_PORT=8090 python3 server_editions.py
```

It includes the 5-chain Web3 surface, the Dev / Content / TG editions, the status/overview tools,
the shared free-call gate and x402. Retired BTC/XMR node code and retired auxiliary tools are no
longer in the public catalog.

`server.py` is a **legacy** dependency-free reference implementation (v0.32.0) retained for local
experimentation only. It is not the hosted endpoint, still contains retired chains and retired tool
groups, and must not be used in production; the hosted endpoint is authoritative.

## Docker

```bash
docker build -t robotbase-mcp .
docker run --rm -p 8090:8090 -e RB_EDITION=web3 robotbase-mcp
```

## Configuration

All backends and secrets are environment-driven. No credentials are committed.

Key variables include:

```text
RB_EDITION=web3            # web3 | dev | content | tg
RB_PORT=8090
RB_BIND=127.0.0.1

# external RPC endpoints (managed; no local nodes)
ETH_EXEC_RPC, ETH_CONS_RPC
BASE_RPC, POLYGON_RPC, BSC_RPC, SOLANA_RPC
ALCHEMY_KEY2

# egress / trend proxy for market and trend tools
RB_EGRESS_URL, RB_EGRESS_TOKEN, RB_TREND_PROXY_HK

# Telegram Intelligence edition (RB_EDITION=tg)
RB_TG_API_URL, RB_TG_API_TOKEN
RB_PUBLIC_MCP_URL          # optional override for x402 resource.url (e.g. https://tg.robotbase.cc/mcp)

# CyberLibrary (Content edition)
RB_LIBRARY_INTERNAL
```

See `examples/env.example` for a local reference setup.

## MCP Registry

- `io.github.wygogogo19/robotbase-mcp` — Web3 alias
- `io.github.wygogogo19/robotbase-web3` — Web3
- `io.github.wygogogo19/robotbase-dev` — Dev
- `io.github.wygogogo19/robotbase-content` — Content
- `io.github.wygogogo19/robotbase-tg` — Telegram Intelligence

## License

MIT
