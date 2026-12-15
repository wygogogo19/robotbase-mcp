# Installing RobotBase MCP (for AI agents / Cline / Codex / Claude Code / Cursor)

RobotBase is one remote MCP endpoint: live web search + fetch, on-chain reads on 5 live chains
(ETH/Base/Polygon/BSC/Solana via managed external RPC; **0 self-hosted nodes**), and 80k+
public-domain books on the Content edition. No API key, no account, no local process or container
is required for the hosted endpoint. BTC and XMR are retired (no nodes, no tools, no data).

## Endpoint

- URL: `https://robotbase.cc/mcp`
- Transport: Streamable HTTP (MCP protocol `2025-06-18`)
- Auth: none for the free tier; x402 payment only after the shared free allowance is used
- Docs: <https://robotbase.cc/mcp/docs> · Tools JSON: <https://robotbase.cc/mcp/tools>
- Server card: <https://robotbase.cc/mcp/server.json> · llms.txt: <https://robotbase.cc/llms.txt>

## Install (one of these)

**Cline / VS Code**
1. Open Cline → MCP Servers → Remote (or "Add remote server").
2. Paste `https://robotbase.cc/mcp` and save/approve. No config, no keys.
3. Ask: "Search the latest Ethereum fee market news, then fetch the top result and summarize it."

**Claude Code**
```bash
claude mcp add --transport http robotbase https://robotbase.cc/mcp
```

**Cursor / Claude Desktop / Codex / other MCP clients**
```json
{
  "mcpServers": {
    "robotbase": { "type": "http", "url": "https://robotbase.cc/mcp" }
  }
}
```

## What you get

- **Hosted Web3 edition: 31 tools across 5 live chains (17 free + 14 metered web tools).**
  - 17 web tools: 14 metered plus 3 free (`web_crawl_job`, `web_monitor_list`, `web_monitor_delete`): `web_search`, `web_fetch`, `web_screenshot`, `web_map`, `web_fetch_batch`,
    `web_feed`, `web_metadata`, `web_crawl`, `web_extract`, `web_act`, `web_extract_schema`, `web_diff`, `web_crawl_async`, `web_crawl_job`, `web_monitor_set`, `web_monitor_list`, `web_monitor_delete`.
  - 6 Ethereum tools (`eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`,
    `eth_get_account`, `eth_get_fee_rates`), `evm_rpc` for Base/Polygon/BSC, `solana_rpc` for Solana
    (all through managed external RPC; no local nodes), 4 status/overview tools, and 2 market tools.
  - This repository ships the full hosted implementation (`server_editions.py`) plus a legacy
    dependency-free reference subset (`server.py`, v0.32.0, not hosted).
- 16 CyberLibrary book tools on the Content edition (catalog, TOC, chapter, Markdown, citations,
  title search, full-text search, RAG context). Dev edition has 18 tools; Content has 35.

## Free tier and limits (per IP, per day)

| Area | Free allowance | After |
|---|---|---|
| All tools (shared pool) | 10 calls/day | x402 credits per metered call |
| Overview/catalog tools | free, do not consume the pool | — |
| Web tools | use the same shared pool | 1–3 credits per call over x402 |
| CyberLibrary (Content) | use the same shared pool | 1–10 credits per call over x402 |

Credits are prepaid USDC packs, paid by the caller's own wallet over x402 (USDC on Base or
Solana), **not** an API key or subscription. Base and Solana are payment rails and also data
chains (`evm_rpc`, `solana_rpc`). Free tier needs no wallet.

## Test prompts

- "What changed in the Ethereum fee market today? Search, read the best result, then check ETH fee rates."
- "Read this URL and give me a clean Markdown summary."
- "Did this Ethereum transaction confirm, and how much did it cost?"
- "Find every mention of 'ledger' in Moby Dick, with citations."
- "What is the current Base block number?" (via `evm_rpc`)

## Troubleshooting

- **402 Payment Required** — the shared 10 calls/day/IP free pool is used. Wait for the daily
  reset (00:00 Asia/Shanghai) or pay a credit pack; the 402 body contains the machine-readable
  `accepts[]` terms.
- **Timeout / blocked site** — `web_fetch` tries direct fetch first, then a provider fallback;
  some sites are unreachable from our egress. The tool returns a readable error rather than
  empty content.
- **Tool not found** — refresh the client's tool list; the hosted Web3 surface currently has 31 tools.

## Self-hosting (optional)

The public repository contains the hosted implementation (`server_editions.py`) and a legacy
dependency-free reference subset (`server.py`, v0.32.0; not hosted, still contains retired chains):
<https://github.com/wygogogo19/robotbase-mcp>. See the repo README for `RB_*` environment variables.

## Safety

Read-only; no custody; no signing; no API keys are issued. Do not use it to attempt login or
paywall bypass; `web_fetch` respects `robots.txt`. Report issues to `ops@robotbase.cc`.
