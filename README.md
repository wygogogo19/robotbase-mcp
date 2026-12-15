# RobotBase MCP Server

> **Status 2026-12-15 — v0.38.1.** Hosted Web3 serves **31 read-only tools across 5 live chains**
> (ETH / Base / Polygon / BSC / Solana via managed external RPC, **0 self-hosted**), alongside
> Dev (**18** tools), Content (**35** tools) and Telegram Intelligence (**24** tools).
> `server_editions.py` + `tg_tools.py` are the full hosted multi-edition implementation.
> `server.py` is a **legacy** dependency-free reference subset (v0.32.0); it is **not** the hosted
> endpoint, still contains retired chains, and must not be used in production.

## Changelog
- **2026-12-15 — v0.38.1**: added the fourth hosted MCP edition **Telegram Intelligence** (`https://tg.robotbase.cc/mcp`, **24 tools** = 7 `tg_*` + 17 web tools) via `tg_tools.py`, added `RB_PUBLIC_MCP_URL` support to `x402_pay.py`, added `io.github.wygogogo19/robotbase-tg` to the MCP Registry manifests, and unified the 4-edition / 5-endpoint surface across site, docs and registry.
- **2026-12-15 — v0.38.0**: retired the self-hosted BTC (9382) and XMR (9381) nodes together with robotbase.cc's BTC/XMR surface. Removed the 18 BTC/XMR tools (`btc_*` 6, `xmr_*` 12), all BTC/XMR node / helper / wallet RPC and tx-proof / view-key code, and the optional XMR prepaid key. Hosted Web3 is now **5 chains / 31 tools (17 free + 14 metered web tools)**, all read through managed external RPC. x402 still settles in USDC on Base or Solana.
- **2026-12-09 — v0.37.0**: removed TRON from RobotBase (tools, docs, site and monitoring); the hosted surface was **7 chains / 49 tools** (BTC/XMR self-hosted + ETH/Base/Polygon/BSC/Solana external RPC).
- **2026-12-08 — v0.36.0**: restored the BTC (9382) and XMR (9381) self-hosted nodes with uplink rate limits; RobotBase was back to **8 live chains / 61 Web3 tools**. LTC and ZEC were retired from the MCP surface earlier. (Historical: both nodes and all BTC/XMR tools were removed in 0.38.0.)
- **2026-11-26 — v0.35.1**: shared 10-call/day/IP free pool, registry metadata and 17 web tools.

**One MCP endpoint for agents: search the web, read public pages, verify on-chain truth, and pay per call.**

## Endpoints

| Edition | Endpoint | Tools | Audience |
|---|---|---:|---|
| **Web3** | `https://web3.robotbase.cc/mcp` | **31** | Ethereum / Base / Polygon / BSC / Solana reads, prediction markets, crypto trends |
| **Dev** | `https://dev.robotbase.cc/mcp` | **18** | GitHub / HF / npm / PyPI / HN trends + web |
| **Content** | `https://content.robotbase.cc/mcp` | **35** | social hot lists, attention trends, CyberLibrary + web |
| **TG** | `https://tg.robotbase.cc/mcp` | **24** | Telegram intelligence: 8.4M+ messages, 153K+ channels, trends, dossiers, scam check + web |
| Compatibility alias | `https://robotbase.cc/mcp` | **31** | alias of the Web3 edition |

All four editions include the same **17-tool web toolbox**.

## Live chains

| Chain | Data path |
|---|---|
| ETH / Base / Polygon / BSC / Solana | managed external RPC |

**0 self-hosted nodes.** BTC and XMR are retired as of 2026-12-15: no nodes, no chain tools, no
BTC/XMR data. The x402 payment rail in USDC on Base or Solana is separate and unaffected.

No raw RPC endpoint is published. Every read path is the MCP surface.

## Web3 tool surface (31)

- **17 web tools** — 14 metered plus 3 free (`web_crawl_job`, `web_monitor_list`, `web_monitor_delete`): search, fetch, screenshot, map, batch, feed, metadata, crawl, extract, act, schema extraction, diff, async crawl and scheduled page monitors
- **4 status/overview tools** — `list_chains`, `chain_status`, `robotbase_services`, `robotbase_capabilities`
- **6 Ethereum tools** — `eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`, `eth_get_account`, `eth_get_fee_rates` (managed external RPC, no local node)
- **Base / Polygon / BSC** — `evm_rpc` for allowlisted read-only EVM JSON-RPC
- **Solana** — `solana_rpc` for allowlisted read-only Solana JSON-RPC
- **2 market tools** — `prediction_market_odds`, `crypto_trending`

## Telegram Intelligence surface (24)

- **7 Telegram tools** — `tg_search_messages`, `tg_search_channels`, `tg_trends`, `tg_channel_dossier`, `tg_scam_check`, `tg_daily_brief`, `tg_corpus_stats` (live search, mention velocity, channel due-diligence dossiers, scam/impersonation checks, and daily digests across 8.4M+ indexed public messages and 153K+ channels/groups/bots)
- **17 web tools** — shared web search, fetch, screenshot, crawl, extract and page monitor layer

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
- Past the free pool:
  - x402 USDC on Base or Solana
- x402 requires no account, no API key and no subscription
- Read-only by construction: no signing, no trading, no custody, no raw RPC

## Full hosted implementation

`server_editions.py` (with `tg_tools.py` for the TG edition) contains the full multi-edition server:

```bash
RB_EDITION=web3 RB_PORT=8090 python3 server_editions.py
```

It includes all 17 web tools, the 6 Ethereum tools, generic EVM/Solana RPC tools, the 7 Telegram
Intelligence tools (`RB_EDITION=tg`), the shared free-call gate and x402. The retired BTC/XMR tools,
BTC/XMR node, helper and wallet RPC code and the optional XMR prepaid key are no longer part of the surface.

`server.py` is a **legacy** dependency-free reference implementation (v0.32.0) retained for local
experimentation only. It is not the hosted endpoint, still contains retired chains
(BTC/ETH/XMR/ZEC/TRON), and must not be used in production; the hosted endpoint is authoritative.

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

# web layer
RB_SEARXNG_URL, RB_SERPER_KEY, RB_TAVILY_KEY

# Telegram Intelligence edition (RB_EDITION=tg)
RB_TG_API_URL, RB_TG_API_TOKEN
RB_PUBLIC_MCP_URL          # optional override for x402 resource.url (e.g. https://tg.robotbase.cc/mcp)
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
