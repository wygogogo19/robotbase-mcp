# Unified TG + Web3 MCP server (17 tools: 7 Telegram Intelligence + 2 market + 8 5-chain external RPC).
# All chain and provider endpoints are environment-driven; no secrets are baked in.
FROM python:3.12-slim

WORKDIR /app
COPY server_editions.py server.py tg_tools.py x402_pay.py ./

ENV RB_BIND=0.0.0.0 \
    RB_EDITION=tg-web3 \
    RB_PORT=8090 \
    RB_PUBLIC_MCP_URL=https://robotbase.cc/mcp \
    PYTHONUNBUFFERED=1

EXPOSE 8090

CMD ["python3", "server_editions.py"]
