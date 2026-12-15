# Calling RobotBase MCP with curl

Endpoint: `https://robotbase.cc/mcp` (Streamable HTTP, JSON-RPC 2.0)

RobotBase MCP exposes **17 unified TG + Web3 tools**: 7 exclusive Telegram Intelligence tools
(9.6M+ public messages & 160K+ channels), 2 Web3 market intelligence tools, and 8 read-only chain
tools across ETH, Base, Polygon, BSC, and Solana (managed external RPC, 0 self-hosted nodes).

## 1. Handshake

```bash
curl -s https://robotbase.cc/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize",
       "params":{"protocolVersion":"2025-06-18","capabilities":{},
                 "clientInfo":{"name":"curl","version":"1"}}}'
```

## 2. List all 17 tools

```bash
curl -s https://robotbase.cc/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
```

## 3. Exclusive Telegram Intelligence calls

```bash
# Search 9.6M+ indexed public Telegram posts
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call",
       "params":{"name":"tg_search_messages","arguments":{"query":"deepseek","limit":5}}}'

# Compare daily Telegram mention velocity over 7 days
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call",
       "params":{"name":"tg_trends","arguments":{"keywords":["solana","base"],"days":7}}}'

# Heuristic scam & impersonation check on a @username or project
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":5,"method":"tools/call",
       "params":{"name":"tg_scam_check","arguments":{"target":"QuSouMovie"}}}'

# Live Telegram corpus scale & coverage
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":6,"method":"tools/call",
       "params":{"name":"tg_corpus_stats","arguments":{}}}'
```

## 4. Web3 market & 5-chain verification calls

```bash
# Prediction market implied probabilities
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":7,"method":"tools/call",
       "params":{"name":"prediction_market_odds","arguments":{"query":"bitcoin","limit":3}}}'

# Trending tokens & DEX momentum
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":8,"method":"tools/call",
       "params":{"name":"crypto_trending","arguments":{}}}'

# Ethereum fee market right now
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":9,"method":"tools/call",
       "params":{"name":"eth_get_fee_rates","arguments":{}}}'

# Base block number through generic EVM RPC
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":10,"method":"tools/call",
       "params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]}}}'

# Solana slot through generic Solana RPC
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":11,"method":"tools/call",
       "params":{"name":"solana_rpc","arguments":{"method":"getSlot"}}}'
```

## 5. Pricing and x402

There is **no API key**: `X-API-Key` is not part of this service and sending it changes nothing.
All 17 tools share **10 free calls/day/IP**. Past that, the tool returns HTTP **402 Payment
Required** with machine-readable terms in `structuredContent.accepts[]` (USDC on Base or Solana:
10 credits / 0.10 USDC or 100 credits / 1.00 USDC; 1 credit for 14 tools, 2 credits for
`tg_trends`, `tg_channel_dossier`, and `tg_scam_check`):

```bash
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":12,"method":"tools/call",
       "params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]},
                 "_meta":{"x402/payment":{ ... settled payment payload ... }}}}'
```

Response headers `X-MCP-Plan` (`anon`) and `X-RateLimit-Limit` show the effective quota (120 req/min per IP).

## 6. Usage audit

```bash
curl -s 'https://robotbase.cc/mcp/stats?hours=24'          # JSON
open 'https://robotbase.cc/mcp/stats?hours=24'             # HTML dashboard
```
