# Installing RobotBase MCP (Exclusive Telegram Intelligence — 8 Tools)

RobotBase provides one remote Streamable HTTP endpoint exposing **exclusive Telegram Intelligence**
across **13.3M+ indexed public messages & 207K+ channels**. Zero Telegram credentials, no API key needed to start.

## Endpoint

- **URL:** `https://robotbase.cc/mcp` (8 tools)
- **Transport:** Streamable HTTP (MCP protocol `2025-06-18`)
- **Auth:** None for the 10/day free tier; x402 USDC credits or optional Pro monthly Bearer token (`admin@robotbase.cc`)
- **Try live:** <https://robotbase.cc/try> · **Guide:** <https://robotbase.cc/guides/telegram-intelligence-mcp>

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

- **10 free calls/day/IP** shared across all 8 tools.
- Past the free pool: **3 credits ($0.03 USDC)** for `tg_alpha_radar`; **2 credits ($0.02 USDC)** for `tg_trends`, `tg_channel_dossier`, `tg_scam_check`; **1 credit ($0.01 USDC)** for search/channels/brief/stats over x402 (USDC on Base or Solana).
- For monthly quota or custom Telegram alerts (**Pro `$29/mo`** / **Custom Monitor `$99/mo`**), email `admin@robotbase.cc`.

## Safety

Read-only; zero Telegram login required; NSFW/grey-market safe-filtered; no custody. Report issues to `ops@robotbase.cc`.
