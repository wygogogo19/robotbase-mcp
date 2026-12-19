# Installing RobotBase MCP (English Telegram Intelligence — 8 Tools)

RobotBase provides one remote Streamable HTTP endpoint exposing **English Telegram Intelligence**
across **10.7K+ English channels/groups & 983K+ English messages** (2026-12-19 snapshot: 10,702 entities = 10,679 channels + 23 groups, 983,004 messages; live counts at <https://robotbase.cc/api/stats>). Zero Telegram credentials, no API key needed to start.

## Endpoint

- **URL:** `https://robotbase.cc/mcp` (8 tools)
- **Transport:** Streamable HTTP (MCP protocol `2025-06-18`)
- **Auth:** None for the 100/day free tier; x402 USDC credits or optional Pro monthly Bearer token (`admin@robotbase.cc`)
- **Try live:** <https://robotbase.cc/try> · **Site / Directory:** <https://robotbase.cc/> · <https://robotbase.cc/nav> · **Learn:** <https://robotbase.cc/learn>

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

## Tool surface (8 tools)

- `tg_alpha_radar`, `tg_search_messages`, `tg_search_channels`, `tg_trends`, `tg_channel_dossier`, `tg_scam_check`, `tg_daily_brief`, `tg_corpus_stats`

## Free tier, x402 & Pro

- **100 free calls/day/IP** shared across all 8 tools (resets 00:00 Asia/Shanghai).
- Past the free pool: **flat 1 credit ($0.01 USDC) per call** across all 8 tools over x402 (USDC on Base or Solana; packs `0.10 USDC = 10 credits`, `1.00 USDC = 100 credits`).
- For monthly quota or custom Telegram alerts (**Pro Bulk API `$29/mo`, 10k calls** / **Custom Monitor `$99/mo`, 50k+ calls**), email `admin@robotbase.cc`.

## Safety

Read-only; zero Telegram login required; NSFW/grey-market safe-filtered; no custody. Report issues to `ops@robotbase.cc`.
