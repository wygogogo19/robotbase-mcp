# Pure Telegram Intelligence MCP server (8 tools across 13.3M+ public messages & 207K+ channels).
# All upstream endpoints are environment-driven; no secrets are baked in.
FROM python:3.12-slim

WORKDIR /app
COPY server_editions.py server.py tg_tools.py x402_pay.py ./

ENV RB_BIND=0.0.0.0 \
    RB_EDITION=tg \
    RB_PORT=8090 \
    RB_PUBLIC_MCP_URL=https://robotbase.cc/mcp \
    PYTHONUNBUFFERED=1

EXPOSE 8090

CMD ["python3", "server_editions.py"]
