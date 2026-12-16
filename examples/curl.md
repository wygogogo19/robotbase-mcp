# Calling RobotBase MCP with curl

Endpoint: `https://robotbase.cc/mcp` (Streamable HTTP, JSON-RPC 2.0)

RobotBase MCP exposes **8 exclusive Telegram Intelligence tools** across **9.6M+ indexed
public messages & 160K+ channels/groups**.

## 1. Handshake

```bash
curl -s https://robotbase.cc/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize",
       "params":{"protocolVersion":"2025-06-18","capabilities":{},
                 "clientInfo":{"name":"curl","version":"1"}}}'
```

## 2. List all 8 tools

```bash
curl -s https://robotbase.cc/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
```

## 3. Exclusive Telegram Intelligence calls

```bash
# Proactive 24h alpha radar across 160K+ channels
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call",
       "params":{"name":"tg_alpha_radar","arguments":{"category":"all","hours":24,"limit":5}}}'

# Search 9.6M+ indexed public Telegram posts
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call",
       "params":{"name":"tg_search_messages","arguments":{"query":"deepseek","limit":5}}}'

# Compare daily Telegram mention velocity over 7 days
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":5,"method":"tools/call",
       "params":{"name":"tg_trends","arguments":{"keywords":["solana","base"],"days":7}}}'

# Heuristic scam & impersonation check on a @username or project
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":6,"method":"tools/call",
       "params":{"name":"tg_scam_check","arguments":{"target":"crypto"}}}'

# Live Telegram corpus scale & coverage
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":7,"method":"tools/call",
       "params":{"name":"tg_corpus_stats","arguments":{}}}'
```

## 4. Pricing, x402 & Pro monthly

All 8 tools share **10 free calls/day/IP**. Past that:
- **Self-serve x402:** returns `HTTP 402 Payment Required` with `structuredContent.accepts[]` (USDC on Base or Solana: `10 credits / 0.10 USDC` or `100 credits / 1.00 USDC`; 1 credit for search/channels/brief/stats, 2 credits for trends/dossier/scam check, 3 credits for alpha radar).
- **Pro / Custom Monitor ($29–$99/mo):** email `admin@robotbase.cc` for a dedicated Bearer token (10k–50k+ calls/mo or custom TG alert webhooks).

## 5. Usage audit & OpenAPI

```bash
curl -s 'https://robotbase.cc/mcp/stats?hours=24'          # JSON
curl -s 'https://robotbase.cc/openapi.json'                # OpenAPI 3.1 + x402 REST routes
```
