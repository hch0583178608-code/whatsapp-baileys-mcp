# wa-personal-bridge

A separate, private WhatsApp link for one person's own number. Built to run as its own
service, on its own hosting account, with its own database — fully separate from any
business bridge.

What it deliberately does differently from a stock WhatsApp bridge:

1. **Private pairing.** The pairing QR is rendered on the server itself (`qrcode`), so the
   pairing code never leaves the service. The pairing page is protected: it answers only to
   the bridge token or to the short code in `PAIR_CODE`.
2. **No history, no contact book.** `syncFullHistory` is off and the history-sync event is
   ignored, so pairing does not pull the phone's chat history or contacts.
3. **Text only.** Media is never downloaded or stored, which keeps bandwidth and database
   transfer small.
4. **Persistent session.** The WhatsApp credentials live in Postgres (`pwa_auth`), so a
   restart or a spin-down does not need a new scan.

## Environment

| Variable | Required | Meaning |
| --- | --- | --- |
| `MCP_TOKEN` | yes | Bearer token for every route except `/healthz`. The service refuses to start without it. |
| `DATABASE_URL` | no | Postgres connection string for the session and messages. Without it the container filesystem is used and a restart needs a new scan. |
| `PAIR_CODE` | no | Short code that unlocks the pairing page at `/qr?code=…`. |
| `BRIDGE_LABEL` | no | Name shown in status and on the pairing page. |
| `KEEP_MESSAGES` | no | How many messages to keep in memory when there is no database (default 5000). |

## Endpoints

- `GET /healthz` — open, returns `{ok:true}`.
- `GET /qr?code=PAIR_CODE` — pairing page (or "connected").
- `GET /api/status` — connection state, whether pairing is pending, last error.
- `GET /api/messages?chat=&count=&search=` — stored messages.
- `POST /api/send` `{to, text}` — send a text message.
- `POST /mcp` — MCP server (`get_recent_messages`, `get_chat_history`, `list_active_chats`,
  `send_whatsapp_message`, `list_groups`).

All routes except `/healthz` require `Authorization: Bearer <MCP_TOKEN>` or `?token=`.

## Run locally

```
npm install
MCP_TOKEN=devtoken PORT=3000 node server.js
# then open http://localhost:3000/qr?token=devtoken
```
