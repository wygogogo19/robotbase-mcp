# RobotBase MCP Server

> **Status 2026-12-09 — v0.37.0.** Hosted Web3 serves **49 read-only tools across 7 live chains**.
> `server_editions.py` is the full hosted multi-edition implementation.
> `server.py` remains the dependency-free reference subset for local self-hosting.

## Changelog
- **2026-12-09 — v0.37.0**: removed TRON from RobotBase (tools, docs, site and monitoring); hosted surface is now **7 chains / 49 tools** (BTC/XMR self-hosted + ETH/Base/Polygon/BSC/Solana external RPC).

- **2026-12-08 — v0.36.0**: restored the BTC (9382) and XMR (9381) self-hosted nodes with uplink rate limits; RobotBase is back to **8 live chains / 61 Web3 tools**. LTC and ZEC were retired from the MCP surface earlier (their containers no longer exist). Cloudflare Tunnel for `robotbase.cc` was recreated and DNS repointed.
- **2026-11-26 — v0.35.1**: shared 10-call/day/IP free pool, registry metadata and 17 web tools.

**One MCP endpoint for agents: search the web, read public pages, verify on-chain truth, and pay per call.**

## Endpoints

| Edition | Endpoint | Tools | Audience |
|---|---|---:|---|
| **Web3** | `https://web3.robotbase.cc/mcp` | **49** | chain verification, risk, prediction markets, crypto trends |
| **Dev** | `https://dev.robotbase.cc/mcp` | **18** | GitHub / HF / npm / PyPI / HN trends + web |
| **Content** | `https://content.robotbase.cc/mcp` | **35** | social hot lists, attention trends, CyberLibrary + web |
| Compatibility alias | `https://robotbase.cc/mcp` | **49** | alias of the Web3 edition |

All editions include the same **17-tool web toolbox**.

## Live chains

| Chain | Data path |
|---|---|
| BTC / XMR | self-hosted full nodes (BTC 9382 / XMR 9381, uplink-rate-limited) |
| ETH / Base / Polygon / BSC / Solana | managed external RPC |

No raw RPC endpoint is published. Every read path is the MCP surface.

## Web3 tool surface (49)

- **17 web tools** — search, fetch, screenshot, map, batch, feed, metadata, crawl, extract, act, schema extraction, diff, async crawl and scheduled page monitors
- **4 status/overview tools** — `list_chains`, `chain_status`, `robotbase_services`, `robotbase_capabilities`
- **BTC / XMR / ETH** — chain verification, block/transaction/account reads, fee and mempool state, TRC-20 decoding, risk and settlement checks
- **Base / Polygon / BSC** — `evm_rpc` for allowlisted read-only EVM JSON-RPC
- **Solana** — `solana_rpc` for allowlisted read-only Solana JSON-RPC
- **2 market tools** — `prediction_market_odds`, `crypto_trending`

Example calls:

```bash
curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"chain_status","arguments":{"chain":"base"}}}'

curl -s https://robotbase.cc/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]}}}'
```

## Pricing

- **10 free calls/day/IP**, shared across all tools and editions
- Past the free pool:
  - x402 USDC on Base or Solana
  - or an optional XMR prepaid key
- x402 requires no account; the credits dashboard supports Google/GitHub login
- Read-only by construction: no signing, no trading, no custody, no raw RPC

## Full hosted implementation

`server_editions.py` contains the full multi-edition server:

```bash
RB_EDITION=web3 RB_PORT=8090 python3 server_editions.py
```

It includes all 17 web tools, chain tools, generic EVM/Solana RPC tools, the shared free-call gate, x402 and the optional XMR prepaid key path.

`server.py` is the smaller dependency-free reference implementation retained for local experimentation; the hosted endpoint is authoritative.

## Docker

```bash
docker build -t robotbase-mcp .
docker run --rm -p 8090:8090 -e RB_EDITION=web3 robotbase-mcp
```

## Configuration

All backends and secrets are environment-driven. No credentials are committed.

Key variables include:

```text
RB_EDITION=web3            # web3 | dev | content
RB_PORT=8090
RB_BIND=127.0.0.1

# self-hosted chain endpoints
RB_BTC_RPC_URL, RB_BTC_RPC_USER, RB_BTC_RPC_PASS
RB_ELECTRS_HOST, RB_ELECTRS_PORT
XMR_HELPER

# external RPC endpoints (managed)
BASE_RPC, POLYGON_RPC, BSC_RPC, SOLANA_RPC
EXTERNAL_RPC_KEY2

# web layer
RB_SEARXNG_URL, RB_SERPER_KEY, RB_TAVILY_KEY
```

See `examples/env.example` for a local reference setup.

## MCP Registry

- `io.github.wygogogo19/robotbase-mcp` — Web3 alias
- `io.github.wygogogo19/robotbase-web3` — Web3
- `io.github.wygogogo19/robotbase-dev` — Dev
- `io.github.wygogogo19/robotbase-content` — Content

## License

MIT
