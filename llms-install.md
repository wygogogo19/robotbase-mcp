# Installing RobotBase MCP (Unified TG + Web3 — 17 Tools)

_Version: v0.41.1 (2026-12-15)_

RobotBase provides one remote Streamable HTTP endpoint combining **exclusive Telegram
Intelligence** across **9.6M+ indexed public messages & 160K+ channels** with **Web3 market
signals and 5-chain external-RPC verification**. No API key, no account, no local install required.

## Endpoint

- **URL:** `https://robotbase.cc/mcp` (17 tools total: 7 TG + 10 Web3)
- **Transport:** Streamable HTTP (MCP protocol `2025-06-18`)
- **Auth:** None for the free tier; x402 USDC credits after 10 shared calls/day/IP
- **Try live:** <https://robotbase.cc/try> · **TG Guide:** <https://robotbase.cc/guides/telegram-intelligence-mcp>

## Install (one command / paste)

**Claude Code**
```bash
claude mcp add --transport http robotbase https://robotbase.cc/mcp
```

**Cursor / Claude Desktop / Codex / Cline / VS Code**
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

## Tool surface (17 tools)

- **7 Telegram Intelligence (Exclusive):** `tg_search_messages`, `tg_search_channels`, `tg_trends`, `tg_channel_dossier`, `tg_scam_check`, `tg_daily_brief`, `tg_corpus_stats`
- **2 Web3 Market Intelligence:** `prediction_market_odds`, `crypto_trending`
- **6 Ethereum (external RPC):** `eth_get_block`, `eth_read_contract`, `eth_get_logs`, `eth_get_transaction`, `eth_get_account`, `eth_get_fee_rates`
- **2 Multi-chain RPC:** `evm_rpc` (Base / Polygon / BSC), `solana_rpc`

## Free tier & x402 pricing

- **10 free calls/day/IP** shared across all 17 tools.
- Past the daily free pool: **2 credits ($0.02 USDC)** for `tg_trends`, `tg_channel_dossier`, `tg_scam_check`; **1 credit ($0.01 USDC)** for all other 14 tools.
- Credits are prepaid USDC packs over x402 on Base or Solana (`10 credits / 0.10 USDC` or `100 credits / 1.00 USDC`), never an API key or subscription.

## Example prompts

- "Search Telegram for recent discussions of DeepSeek and compare 7-day mention velocity against Claude."
- "Run a channel due-diligence dossier and scam check on @QuSouMovie."
- "Get today's curated Telegram intelligence brief alongside prediction market odds for Bitcoin."
- "Did this Ethereum transaction confirm, and what is the next base fee?"

## Safety

Read-only; no custody; no signing; no API keys issued; no Telegram user login required. Report issues to `ops@robotbase.cc`.
