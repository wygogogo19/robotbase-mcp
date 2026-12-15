# Calling RobotBase MCP with curl

Endpoint: `https://robotbase.cc/mcp` (Streamable HTTP, JSON-RPC 2.0)

Hosted Web3 is 5 live chains / 14 tools (ETH / Base / Polygon / BSC / Solana via managed external
RPC; 0 self-hosted). BTC and XMR are retired. Dev has 1 tool, Content 18, TG 7.

## 1. Handshake

```bash
curl -s https://robotbase.cc/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize",
       "params":{"protocolVersion":"2025-06-18","capabilities":{},
                 "clientInfo":{"name":"curl","version":"1"}}}'
```

## 2. List tools

```bash
curl -s https://robotbase.cc/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
```

## 3. Call a tool

```bash
# Live chain state
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call",
       "params":{"name":"chain_status","arguments":{"chain":"eth"}}}'

# Ethereum fee market right now
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call",
       "params":{"name":"eth_get_fee_rates","arguments":{}}}'

# Base block number through the generic EVM RPC
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":5,"method":"tools/call",
       "params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]}}}'

# Solana slot through the generic Solana RPC
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":6,"method":"tools/call",
       "params":{"name":"solana_rpc","arguments":{"method":"getSlot"}}}'

# Telegram corpus stats (TG edition)
curl -s https://tg.robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":7,"method":"tools/call",
       "params":{"name":"tg_corpus_stats","arguments":{}}}'
```

## 4. Market and Telegram tools

`prediction_market_odds` returns live implied probabilities from prediction markets, and
`crypto_trending` returns crypto attention and market context. On the TG edition, the seven
`tg_*` tools cover Telegram message/channel search, mention velocity, channel dossiers, scam
checks and daily briefs.

```bash
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":8,"method":"tools/call",
       "params":{"name":"prediction_market_odds","arguments":{"query":"election outcome 2026"}}}'

curl -s https://tg.robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":9,"method":"tools/call",
       "params":{"name":"tg_trends","arguments":{"keywords":["solana","base"],"days":7}}}'
```

## 5. Pricing and x402

There is **no API key**: `X-API-Key` is not part of this service and sending it changes nothing.
Every tool and edition shares the 10 free calls/day/IP pool; past that, the call returns
`Payment Required` with machine-readable terms in `structuredContent.accepts[]` (USDC on Base or
Solana, 10 calls / 0.10 USDC or 100 calls / 1.00 USDC; Base and Solana are also data chains via
`evm_rpc` and `solana_rpc`):

```bash
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":10,"method":"tools/call",
       "params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]}}}'
```

Settle one pack, then re-send **the same payment payload** on later calls — it is idempotent per
payment nonce, so it is charged once and each call spends one credit:

```bash
curl -s https://robotbase.cc/mcp -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":11,"method":"tools/call",
       "params":{"name":"evm_rpc","arguments":{"chain":"base","method":"eth_blockNumber","params":[]},
                 "_meta":{"x402/payment":{ ... settled payment payload ... }}}}'
```

Response headers `X-MCP-Plan` (`anon`) and `X-RateLimit-Limit` show the effective quota — 120 req/min
per IP, the only tier there is.

## 6. Usage audit

```bash
curl -s 'https://robotbase.cc/mcp/stats?hours=24'          # JSON
open 'https://robotbase.cc/mcp/stats?hours=24'             # HTML dashboard
```
