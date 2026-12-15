# Installing RobotBase MCP (for AI agents / Cline / Codex / Claude Code / Cursor)

RobotBase provides four remote MCP editions: on-chain reads on 5 live chains
(ETH/Base/Polygon/BSC/Solana via managed external RPC; **0 self-hosted nodes**) plus prediction
markets and crypto trends on Web3, developer trends on Dev, 80k+ public-domain books and social
trends on Content, and Telegram intelligence (8.4M+ messages, 153K+ channels) on TG.
No API key, no account, no local process or container is required for the hosted endpoints.
BTC and XMR are retired (no nodes, no tools, no data).

## Endpoints

- Web3: `https://web3.robotbase.cc/mcp` (14 tools; compatibility alias `https://robotbase.cc/mcp`)
- Dev: `https://dev.robotbase.cc/mcp` (1 tool)
- Content: `https://content.robotbase.cc/mcp` (18 tools)
- TG: `https://tg.robotbase.cc/mcp` (7 tools)
- Transport: Streamable HTTP (MCP protocol `2025-06-18`)
- Auth: none for the free tier; x402 payment only after the shared free allowance is used
- Docs: <https://robotbase.cc/mcp/docs> · Tools JSON: <https://robotbase.cc/mcp/tools>
- Server card: <https://robotbase.cc/mcp/server.json> · llms.txt: <https://robotbase.cc/llms.txt>

## Install (one of these)

**Cline / VS Code**
1. Open Cline → MCP Servers → Remote (or "Add remote server").
2. Paste `https://web3.robotbase.cc/mcp` (or `dev`, `content`, `tg`, or `https://robotbase.cc/mcp`) and save/approve. No config, no keys.
3. Ask: "What is the Ethereum fee market right now? Check ETH fee rates."

**Claude Code**
```bash
claude mcp add --transport http robotbase-web3 https://web3.robotbase.cc/mcp
claude mcp add --transport http robotbase-dev https://dev.robotbase.cc/mcp
claude mcp add --transport http robotbase-content https://content.robotbase.cc/mcp
claude mcp add --transport http robotbase-tg https://tg.robotbase.cc/mcp
```

**Cursor / Claude Desktop / Codex / other MCP clients**
```json
{
  "mcpServers": {
    "robotbase-web3":   { "type": "http", "url": "https://web3.robotbase.cc/mcp" },
    "robotbase-dev":    { "type": "http", "url": "https://dev.robotbase.cc/mcp" },
    "robotbase-content":{ "type": "http", "url": "https://content.robotbase.cc/mcp" },
    "robotbase-tg":     { "type": "http", "url": "https://tg.robotbase.cc/mcp" }
  }
}
```

## What you get

- **Hosted Web3 edition (14 tools across 5 live chains, 0 self-hosted):**
  - 2 market tools: `prediction_market_odds`, `crypto_trending`.
  - 4 status/overview tools: `list_chains`, `chain_status`, `robotbase_services`, `robotbase_capabilities`.
  - 6 Ethereum tools (`eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`,
    `eth_get_account`, `eth_get_fee_rates`), `evm_rpc` for Base/Polygon/BSC and `solana_rpc`
    for Solana (all through managed external RPC; no local nodes).
- **Dev edition (1 tool):** `dev_trending` (GitHub/HF/npm/PyPI/HN).
- **Content edition (18 tools):** `social_hot`, `attention_trend`, and 16 CyberLibrary book tools (80k+ public-domain books).
- **TG edition (7 tools):** `tg_search_messages`, `tg_search_channels`, `tg_trends`, `tg_channel_dossier`, `tg_scam_check`, `tg_daily_brief`, `tg_corpus_stats`.
- This repository ships the full hosted implementation (`server_editions.py` + `tg_tools.py`) plus a legacy dependency-free reference subset (`server.py`, v0.32.0, not hosted).

## Free tier and limits (per IP, per day)

| Area | Free allowance | After |
|---|---|---|
| All tools (shared pool) | 10 calls/day | x402 credits per paid call |
| Overview/catalog tools | free, do not consume the pool | — |
| Web3 / Dev / TG tools | use the same shared pool | most tools 1 credit; some 2 credits over x402 |
| CyberLibrary (Content) | use the same shared pool | 1–10 credits per call over x402 |

Credits are prepaid USDC packs, paid by the caller's own wallet over x402 (USDC on Base or
Solana), **not** an API key or subscription. Base and Solana are payment rails and also data
chains (`evm_rpc`, `solana_rpc`). Free tier needs no wallet.

## Test prompts

- "What is the Ethereum fee market right now? Check ETH fee rates."
- "Did this Ethereum transaction confirm, and how much did it cost?"
- "What does the prediction market think about the next election?"
- "Find every mention of 'ledger' in Moby Dick, with citations."
- "Compare Telegram mention velocity for 'solana' and 'base' over the last 7 days."
- "What is the current Base block number?" (via `evm_rpc`)

## Troubleshooting

- **402 Payment Required** — the shared 10 calls/day/IP free pool is used. Wait for the daily
  reset (00:00 Asia/Shanghai) or pay a credit pack; the 402 body contains the machine-readable
  `accepts[]` terms.
- **Tool not found** — refresh the client's tool list; each edition has its own catalog (Web3 14, Dev 1, Content 18, TG 7).

## Self-hosting (optional)

The public repository contains the hosted implementation (`server_editions.py`, `tg_tools.py`) and a legacy
dependency-free reference subset (`server.py`, v0.32.0; not hosted, still contains retired chains and retired tool groups):
<https://github.com/wygogogo19/robotbase-mcp>. See the repo README for `RB_*` environment variables.

## Safety

Read-only; no custody; no signing; no API keys are issued. Report issues to `ops@robotbase.cc`.
