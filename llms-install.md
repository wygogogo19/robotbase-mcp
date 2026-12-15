# Installing RobotBase MCP (Exclusive Telegram Intelligence + Web3 / Content / Dev)

RobotBase provides four remote MCP editions. Our flagship differentiator is **TG Intelligence**
(`https://tg.robotbase.cc/mcp`), exposing **9.6M+ indexed public Telegram posts & 160K+ channels**
(real-time search, mention velocity trends, channel dossiers, scam check & daily briefs — proprietary
data other MCP providers do not have). Paired with Web3 (14 tools, 5 live chains via external RPC),
Content (18 tools, 80,354 books) and Dev (1 tool). No API key, no account, no local install required.

## Endpoints (Flagship TG first)

- **TG (Flagship · Exclusive):** `https://tg.robotbase.cc/mcp` (7 tools)
- Web3: `https://web3.robotbase.cc/mcp` (14 tools; compatibility alias `https://robotbase.cc/mcp`)
- Content: `https://content.robotbase.cc/mcp` (18 tools)
- Dev: `https://dev.robotbase.cc/mcp` (1 tool)
- Transport: Streamable HTTP (MCP protocol `2025-06-18`)
- Auth: none for the free tier; x402 USDC payment only after the shared 10/day free allowance
- Try live: <https://robotbase.cc/try> · TG Guide: <https://robotbase.cc/guides/telegram-intelligence-mcp>

## Install (one of these)

**Claude Code (Flagship TG)**
```bash
claude mcp add --transport http robotbase-tg https://tg.robotbase.cc/mcp
```

All four editions:
```bash
claude mcp add --transport http robotbase-tg https://tg.robotbase.cc/mcp
claude mcp add --transport http robotbase-web3 https://web3.robotbase.cc/mcp
claude mcp add --transport http robotbase-content https://content.robotbase.cc/mcp
claude mcp add --transport http robotbase-dev https://dev.robotbase.cc/mcp
```

**Cursor / Claude Desktop / Codex / Cline / VS Code**
```json
{
  "mcpServers": {
    "robotbase-tg":      { "type": "http", "url": "https://tg.robotbase.cc/mcp" },
    "robotbase-web3":    { "type": "http", "url": "https://web3.robotbase.cc/mcp" },
    "robotbase-content": { "type": "http", "url": "https://content.robotbase.cc/mcp" },
    "robotbase-dev":     { "type": "http", "url": "https://dev.robotbase.cc/mcp" }
  }
}
```

## Free tier and payment

- **10 free calls/day/IP**, shared across every tool and edition (overview/catalog tools stay free).
- Past the free pool: **TG** 1–2 x402 credits ($0.01–$0.02); **CyberLibrary (Content)** 1–10 credits.
- Credits are prepaid USDC packs over x402 (Base or Solana), **not** an API key or subscription.

## Test prompts

- "Search Telegram for recent discussions of DeepSeek and compare 7-day mention velocity against Claude."
- "Run a channel due-diligence dossier and scam check on @QuSouMovie."
- "Get today's curated Telegram intelligence brief."
- "Did this Ethereum transaction confirm, and how much did it cost?"
- "Find every mention of 'ledger' in Moby Dick, with citations."

## Safety

Read-only; no custody; no signing; no API keys are issued; no Telegram user login required. Report issues to `ops@robotbase.cc`.
