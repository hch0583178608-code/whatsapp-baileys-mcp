// wa-personal-bridge
// A private, separate WhatsApp link for one person's own number.
// Design rules (deliberate, do not "improve" without asking):
//   1. The pairing QR is rendered locally on the server (npm "qrcode"). No external
//      QR/image service ever sees the pairing code.
//   2. Every route except /healthz requires the bearer token or ?token=.
//   3. No history sync and no contact book: syncFullHistory is off, the history
//      event is ignored, contacts are never stored.
//   4. Only text is stored. Media is not downloaded or kept (bandwidth).

import express from 'express';
import { randomUUID, timingSafeEqual } from 'node:crypto';
import fs from 'node:fs';
import QRCode from 'qrcode';
import makeWASocketImport, {
  DisconnectReason,
  useMultiFileAuthState,
  fetchLatestBaileysVersion,
  initAuthCreds,
  BufferJSON,
  proto,
} from '@whiskeysockets/baileys';
import pino from 'pino';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { SSEServerTransport } from '@modelcontextprotocol/sdk/server/sse.js';
import { isInitializeRequest, CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import pg from 'pg';

const makeWASocket = typeof makeWASocketImport === 'function'
  ? makeWASocketImport
  : (makeWASocketImport.default || makeWASocketImport);

process.on('uncaughtException', (err) => console.error('Caught exception:', err?.message || err));
process.on('unhandledRejection', (reason) => console.error('Unhandled rejection:', reason));

const PORT = process.env.PORT || 3000;
const MCP_TOKEN = String(process.env.MCP_TOKEN || '').trim();
const DATABASE_URL = String(process.env.DATABASE_URL || '').trim();
const BRIDGE_LABEL = String(process.env.BRIDGE_LABEL || 'personal').trim();
const KEEP_MESSAGES = Number(process.env.KEEP_MESSAGES || 5000);

if (!MCP_TOKEN) {
  console.error('MCP_TOKEN is required. Refusing to start an unprotected bridge.');
  process.exit(1);
}

const startedAt = Date.now();
const app = express();
app.use(express.json({ limit: '2mb' }));

// ---------------------------------------------------------------- auth
function tokenMatches(candidate) {
  const a = Buffer.from(String(candidate || ''));
  const b = Buffer.from(MCP_TOKEN);
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

function auth(req, res, next) {
  const header = String(req.headers.authorization || '');
  const bearer = header.startsWith('Bearer ') ? header.slice(7).trim() : '';
  const queryToken = String(req.query.token || '').trim();
  if (tokenMatches(bearer) || tokenMatches(queryToken)) return next();
  res.status(401).json({ error: 'unauthorized' });
}

// ---------------------------------------------------------------- state
let sock;
let qrCodeText = '';
let qrUpdatedAt = 0;
let isConnected = false;
let lastErrorMsg = '';
let lastConnectedAt = null;
let pool = null;
const memoryMessages = [];
// Recent messages kept only for decrypt-retry (getMessage). Bounded, never persisted.
const recentMessages = new Map();
const msgRetryCounterCache = new Map();
function rememberMessage(msg) {
  try {
    const key = msg && msg.key;
    if (!key || !key.id) return;
    const id = key.id;
    recentMessages.set(id, msg);
    if (recentMessages.size > 500) {
      const first = recentMessages.keys().next().value;
      recentMessages.delete(first);
    }
  } catch (e) { /* ignore */ }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function formatToJid(input) {
  const raw = String(input || '').trim();
  if (/@(g\.us|s\.whatsapp\.net|lid)$/.test(raw)) return raw;
  let digits = raw.replace(/[^0-9]/g, '');
  if (digits.startsWith('00')) digits = digits.slice(2);
  if (digits.startsWith('0')) digits = '972' + digits.slice(1);
  return `${digits}@s.whatsapp.net`;
}

function messageText(msg) {
  const m = msg?.message || {};
  if (m.conversation) return m.conversation;
  if (m.extendedTextMessage?.text) return m.extendedTextMessage.text;
  if (m.imageMessage) return m.imageMessage.caption ? `[תמונה] ${m.imageMessage.caption}` : '[תמונה]';
  if (m.videoMessage) return m.videoMessage.caption ? `[סרטון] ${m.videoMessage.caption}` : '[סרטון]';
  if (m.audioMessage) return m.audioMessage.ptt ? '[הודעה קולית]' : '[שמע]';
  if (m.documentMessage) return `[מסמך: ${m.documentMessage.fileName || 'קובץ'}]`;
  if (m.stickerMessage) return '[מדבקה]';
  if (m.contactMessage || m.contactsArrayMessage) return '[איש קשר]';
  if (m.locationMessage || m.liveLocationMessage) return '[מיקום]';
  if (m.reactionMessage) return `[תגובה ${m.reactionMessage.text || ''}]`.trim();
  if (m.protocolMessage) return '[הודעה נמחקה/מערכת]';
  return '';
}

// ---------------------------------------------------------------- storage
async function initDb() {
  if (!DATABASE_URL) {
    console.warn('No DATABASE_URL: using the container filesystem for the session. A restart will need a new scan.');
    return;
  }
  pool = new pg.Pool({ connectionString: DATABASE_URL, max: 4, ssl: { rejectUnauthorized: false } });
  await pool.query(`CREATE TABLE IF NOT EXISTS pwa_auth (key TEXT PRIMARY KEY, value TEXT NOT NULL)`);
  await pool.query(`CREATE TABLE IF NOT EXISTS pwa_messages (
    id TEXT PRIMARY KEY,
    chat TEXT NOT NULL,
    chat_name TEXT,
    sender TEXT,
    from_me BOOLEAN NOT NULL DEFAULT false,
    ts TIMESTAMPTZ NOT NULL,
    type TEXT,
    text TEXT
  )`);
  await pool.query(`CREATE INDEX IF NOT EXISTS pwa_messages_chat_ts ON pwa_messages (chat, ts DESC)`);
  console.log('Database ready.');
}

async function usePostgresAuthState() {
  const read = async (key) => {
    const r = await pool.query('SELECT value FROM pwa_auth WHERE key=$1', [key]);
    if (!r.rows.length) return null;
    return JSON.parse(r.rows[0].value, BufferJSON.reviver);
  };
  const write = (key, value) => pool.query(
    'INSERT INTO pwa_auth(key,value) VALUES($1,$2) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value',
    [key, JSON.stringify(value, BufferJSON.replacer)],
  );
  const del = (key) => pool.query('DELETE FROM pwa_auth WHERE key=$1', [key]);
  const creds = (await read('creds')) || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(ids.map(async (id) => {
            let value = await read(`${type}-${id}`);
            if (type === 'app-state-sync-key' && value) {
              value = proto.Message.AppStateSyncKeyData.fromObject(value);
            }
            data[id] = value;
          }));
          return data;
        },
        set: async (data) => {
          const tasks = [];
          for (const category of Object.keys(data)) {
            for (const id of Object.keys(data[category])) {
              const value = data[category][id];
              const key = `${category}-${id}`;
              tasks.push(value ? write(key, value) : del(key));
            }
          }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => write('creds', creds),
  };
}

async function storeMessage(row) {
  if (pool) {
    await pool.query(
      `INSERT INTO pwa_messages (id, chat, chat_name, sender, from_me, ts, type, text)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
       ON CONFLICT (id) DO NOTHING`,
      [row.id, row.chat, row.chatName || null, row.sender || null, row.fromMe, row.ts, row.type || null, row.text || ''],
    );
    return;
  }
  memoryMessages.push(row);
  while (memoryMessages.length > KEEP_MESSAGES) memoryMessages.shift();
}

async function listMessages({ chat, count = 20, search }) {
  const limit = Math.min(Math.max(Number(count) || 20, 1), 200);
  if (pool) {
    const args = [];
    const where = [];
    if (chat) {
      args.push(formatToJid(chat));
      where.push(`(chat = $${args.length} OR chat LIKE $${args.length})`);
    }
    if (search) {
      args.push(`%${String(search).toLowerCase()}%`);
      where.push(`(lower(coalesce(text,'')) LIKE $${args.length} OR lower(coalesce(chat_name,'')) LIKE $${args.length})`);
    }
    args.push(limit);
    const sql = `SELECT id, chat, chat_name, sender, from_me, ts, type, text
                 FROM pwa_messages ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
                 ORDER BY ts DESC LIMIT $${args.length}`;
    const r = await pool.query(sql, args);
    return r.rows;
  }
  let rows = memoryMessages.slice();
  if (chat) {
    const jid = formatToJid(chat);
    rows = rows.filter((m) => m.chat === jid || m.chat.includes(jid));
  }
  if (search) {
    const s = String(search).toLowerCase();
    rows = rows.filter((m) => (m.text || '').toLowerCase().includes(s) || (m.chatName || '').toLowerCase().includes(s));
  }
  return rows.slice(-limit).reverse();
}

// ---------------------------------------------------------------- whatsapp
async function connectToWhatsApp() {
  try {
    await initDb();
    const { state, saveCreds } = pool ? await usePostgresAuthState() : await useMultiFileAuthState('auth_info_baileys');
    let version;
    try {
      ({ version } = await fetchLatestBaileysVersion());
    } catch (e) {
      console.warn('Could not fetch the latest WhatsApp Web version, using the library default:', e?.message || e);
    }

    sock = makeWASocket({
      ...(version ? { version } : {}),
      logger: pino({ level: 'warn' }),
      printQRInTerminal: false,
      auth: state,
      syncFullHistory: false,        // no history pull (the history event is ignored below)
      markOnlineOnConnect: false,
      emitOwnEvents: false,
      // Decrypt-retry support: lets WhatsApp re-send a message we failed to open.
      msgRetryCounterCache: {
        get: (k) => msgRetryCounterCache.get(k),
        set: (k, v) => msgRetryCounterCache.set(k, v),
        del: (k) => msgRetryCounterCache.delete(k),
      },
      getMessage: async (key) => (key && key.id ? recentMessages.get(key.id) : undefined),
      shouldIgnoreJid: (jid) => typeof jid === 'string' && jid === 'status@broadcast',
    });

    sock.ev.on('connection.update', (update) => {
      const { connection, lastDisconnect, qr } = update;
      if (qr) {
        qrCodeText = qr;
        qrUpdatedAt = Date.now();
        lastErrorMsg = '';
        console.log('Pairing QR refreshed.');
      }
      if (connection === 'close') {
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        lastErrorMsg = `${lastDisconnect?.error?.message || 'Disconnected'} (code: ${statusCode || 'unknown'})`;
        console.error('WhatsApp close:', lastErrorMsg);
        isConnected = false;
        qrCodeText = '';
        if (statusCode === DisconnectReason.loggedOut) {
          // Do NOT wipe the stored session automatically: a transient 401 right after a
          // fresh pairing used to delete the brand-new credentials. If the device really
          // was removed, the reconnect will simply show a pairing QR again.
          console.error('Logged out (401). Keeping stored credentials; will retry.');
        }
        setTimeout(() => connectToWhatsApp(), 3000);
      } else if (connection === 'open') {
        Promise.resolve(saveCreds()).catch((e) => console.error('saveCreds on open failed:', e?.message || e));
        isConnected = true;
        lastConnectedAt = new Date().toISOString();
        qrCodeText = '';
        lastErrorMsg = '';
        console.log('WhatsApp connected.');
      }
    });

    sock.ev.on('creds.update', saveCreds);
    // Persist the session periodically so a restart or spin-down never loses the link.
    if (pool) {
      if (global.__credsTimer) clearInterval(global.__credsTimer);
      global.__credsTimer = setInterval(() => {
        // Only persist a session that actually registered. Saving unregistered creds
        // makes the next boot look "logged in" and every reconnect fails with 401.
        if (!isConnected) return;
        Promise.resolve(saveCreds()).catch((e) => console.error('saveCreds failed:', e?.message || e));
      }, 60000);
    }

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      for (const msg of messages || []) {
        try {
          rememberMessage(msg);
          const chat = msg.key.remoteJid;
          if (!chat) continue;
          await storeMessage({
            id: msg.key.id,
            chat,
            chatName: msg.pushName || null,
            sender: msg.key.participant || chat,
            fromMe: Boolean(msg.key.fromMe),
            ts: new Date(Number(msg.messageTimestamp || Date.now() / 1000) * 1000).toISOString(),
            type,
            text: messageText(msg).slice(0, 4000),
          });
        } catch (e) {
          console.error('store message:', e?.message || e);
        }
      }
    });

    // Deliberately ignored: history sync and contacts. Nothing is persisted from them.
    sock.ev.on('messaging-history.set', ({ messages }) => {
      console.log(`History sync ignored (${messages?.length || 0} messages).`);
    });
  } catch (err) {
    lastErrorMsg = err?.message || String(err);
    console.error('WhatsApp connect error:', err);
    setTimeout(() => connectToWhatsApp(), 5000);
  }
}

// ---------------------------------------------------------------- http
app.get('/healthz', (req, res) => res.json({ ok: true, label: BRIDGE_LABEL }));

app.get('/api/status', auth, (req, res) => {
  res.json({
    label: BRIDGE_LABEL,
    connected: isConnected,
    pairingPending: Boolean(qrCodeText),
    qrAgeSeconds: qrCodeText ? Math.round((Date.now() - qrUpdatedAt) / 1000) : null,
    lastError: lastErrorMsg || null,
    lastConnectedAt,
    persistentStore: Boolean(pool),
    uptimeSeconds: Math.round((Date.now() - startedAt) / 1000),
  });
});

app.get('/api/messages', auth, async (req, res) => {
  try {
    const rows = await listMessages({ chat: req.query.chat, count: req.query.count, search: req.query.search });
    res.json({ count: rows.length, messages: rows });
  } catch (e) {
    res.status(500).json({ error: e?.message || String(e) });
  }
});

app.post('/api/send', auth, async (req, res) => {
  try {
    if (!isConnected) return res.status(503).json({ error: 'WhatsApp is not connected' });
    const to = req.body?.to;
    const text = req.body?.text;
    if (!to || !text) return res.status(400).json({ error: 'to and text are required' });
    const jid = formatToJid(to);
    const sent = await sock.sendMessage(jid, { text: String(text) });
    res.json({ sent: true, to: jid, id: sent?.key?.id || null });
  } catch (e) {
    res.status(500).json({ error: e?.message || String(e) });
  }
});

// Pairing page. Token required: the QR is the key to the account.
app.get('/qr', auth, async (req, res) => {
  if (isConnected) {
    return res.send(`<!doctype html><html dir="rtl"><meta charset="utf-8"><title>${BRIDGE_LABEL}</title>
      <body style="font-family:system-ui;padding:40px;text-align:center">
      <h2>וואטסאפ מחובר</h2><p>החיבור פעיל מאז ${lastConnectedAt || '—'}.</p></body></html>`);
  }
  if (!qrCodeText) {
    return res.send(`<!doctype html><html dir="rtl"><meta charset="utf-8"><title>${BRIDGE_LABEL}</title>
      <meta http-equiv="refresh" content="3">
      <body style="font-family:system-ui;padding:40px;text-align:center">
      <h2>ממתין לקוד צימוד…</h2><p>הדף מתרענן לבד.</p>
      ${lastErrorMsg ? `<p style="color:#b00">${lastErrorMsg}</p>` : ''}</body></html>`);
  }
  let dataUrl;
  try {
    dataUrl = await QRCode.toDataURL(qrCodeText, { width: 360, margin: 1, errorCorrectionLevel: 'M' });
  } catch (e) {
    return res.status(500).send(`QR render failed: ${e?.message || e}`);
  }
  res.send(`<!doctype html><html dir="rtl"><meta charset="utf-8"><title>${BRIDGE_LABEL}</title>
    <meta http-equiv="refresh" content="15">
    <body style="font-family:system-ui;padding:24px;text-align:center">
    <h2>צימוד וואטסאפ</h2>
    <p>סרוק מהטלפון: וואטסאפ ← מכשירים מקושרים ← קישור מכשיר</p>
    <img alt="QR" width="360" height="360" src="${dataUrl}">
    <p style="color:#666">הקוד מתחדש כל ~15 שניות. הדף מתרענן לבד.</p></body></html>`);
});

// ---------------------------------------------------------------- MCP
function createMcpServer() {
  const server = new Server({ name: 'wa-personal-bridge', version: '1.0.0' }, { capabilities: { tools: {} } });

  server.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [
      {
        name: 'get_recent_messages',
        description: 'הודעות אחרונות שהתקבלו בוואטסאפ האישי (טקסט בלבד, ללא מדיה).',
        inputSchema: {
          type: 'object',
          properties: {
            count: { type: 'number', description: 'כמה הודעות (ברירת מחדל 15)' },
            search: { type: 'string', description: 'סינון לפי טקסט או שם שיחה' },
          },
        },
      },
      {
        name: 'get_chat_history',
        description: 'היסטוריית שיחה עם איש קשר או קבוצה. chat = מספר טלפון או מזהה (@s.whatsapp.net / @g.us).',
        inputSchema: {
          type: 'object',
          properties: {
            chat: { type: 'string' },
            count: { type: 'number', description: 'ברירת מחדל 50' },
          },
          required: ['chat'],
        },
      },
      {
        name: 'list_active_chats',
        description: 'רשימת השיחות הפעילות עם ההודעה האחרונה בכל אחת.',
        inputSchema: { type: 'object', properties: {} },
      },
      {
        name: 'send_whatsapp_message',
        description: 'שליחת הודעת טקסט למספר או לקבוצה.',
        inputSchema: {
          type: 'object',
          properties: {
            phone: { type: 'string', description: 'מספר טלפון או מזהה שיחה (@g.us)' },
            message: { type: 'string' },
          },
          required: ['phone', 'message'],
        },
      },
      {
        name: 'list_groups',
        description: 'רשימת קבוצות הוואטסאפ.',
        inputSchema: { type: 'object', properties: {} },
      },
    ],
  }));

  server.setRequestHandler(CallToolRequestSchema, async (req) => {
    const { name, arguments: args = {} } = req.params;
    const asText = (obj) => ({ content: [{ type: 'text', text: JSON.stringify(obj) }] });

    if (name === 'get_recent_messages') {
      return asText(await listMessages({ count: args.count || 15, search: args.search }));
    }
    if (name === 'get_chat_history') {
      return asText(await listMessages({ chat: args.chat, count: args.count || 50 }));
    }
    if (name === 'list_active_chats') {
      const rows = await listMessages({ count: 200 });
      const seen = new Map();
      for (const r of rows) if (!seen.has(r.chat)) seen.set(r.chat, r);
      return asText([...seen.values()]);
    }
    if (name === 'list_groups') {
      if (!isConnected) throw new Error('WhatsApp is not connected');
      const groups = await sock.groupFetchAllParticipating();
      return asText(Object.values(groups || {}).map((g) => ({ id: g.id, subject: g.subject })));
    }
    if (name === 'send_whatsapp_message') {
      if (!isConnected) throw new Error('WhatsApp is not connected');
      const jid = formatToJid(args.phone);
      const sent = await sock.sendMessage(jid, { text: String(args.message) });
      return asText({ sent: true, to: jid, id: sent?.key?.id || null });
    }
    throw new Error(`כלי לא מוכר: ${name}`);
  });

  return server;
}

const streamableTransports = {};
const sseTransports = {};

async function handleMcpPost(req, res) {
  const sessionId = req.headers['mcp-session-id'];
  let transport;
  if (sessionId && streamableTransports[sessionId]) {
    transport = streamableTransports[sessionId];
  } else if (!sessionId && isInitializeRequest(req.body)) {
    transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      onsessioninitialized: (sid) => { streamableTransports[sid] = transport; },
      enableDnsRebindingProtection: false,
    });
    transport.onclose = () => { if (transport.sessionId) delete streamableTransports[transport.sessionId]; };
    const server = createMcpServer();
    await server.connect(transport);
  } else {
    transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      enableDnsRebindingProtection: false,
    });
    const server = createMcpServer();
    await server.connect(transport);
  }
  await transport.handleRequest(req, res, req.body);
}

async function handleMcpGet(req, res) {
  const sessionId = req.headers['mcp-session-id'];
  if (sessionId && streamableTransports[sessionId]) {
    await streamableTransports[sessionId].handleRequest(req, res);
    return;
  }
  const endpointUrl = `${req.protocol}://${req.get('host')}/mcp/messages`;
  const sseTransport = new SSEServerTransport(endpointUrl, res);
  sseTransports[sseTransport.sessionId] = sseTransport;
  sseTransport.onclose = () => { delete sseTransports[sseTransport.sessionId]; };
  const server = createMcpServer();
  await server.connect(sseTransport);
}

app.post('/mcp', auth, handleMcpPost);
app.get('/mcp', auth, handleMcpGet);
app.post('/', auth, handleMcpPost);
app.get('/', auth, (req, res) => {
  if (req.headers.accept?.includes('text/event-stream')) return handleMcpGet(req, res);
  res.redirect(`/qr${req.query.token ? `?token=${encodeURIComponent(req.query.token)}` : ''}`);
});

app.post('/mcp/messages', auth, async (req, res) => {
  const transport = sseTransports[req.query.sessionId];
  if (!transport) return res.status(404).send('Session not found');
  await transport.handlePostMessage(req, res);
});

app.listen(PORT, () => {
  console.log(`wa-personal-bridge (${BRIDGE_LABEL}) listening on ${PORT}`);
  connectToWhatsApp();
});

// Phone-number pairing: WhatsApp -> Linked devices -> Link with phone number.
// Issued on demand so the code stays fresh; never logged.
app.get('/pair', async (req, res) => {
  const tok = String(req.query.token || '').trim();
  if (!tokenMatches(tok)) return res.status(403).send('forbidden');
  const number = String(process.env.PAIRING_NUMBER || '').replace(/[^0-9]/g, '');
  if (!number) return res.status(400).send('no PAIRING_NUMBER');
  if (!sock) return res.status(409).send('socket not ready');
  try {
    const pairing = await sock.requestPairingCode(number);
    res.type('text/plain').send(pairing);
  } catch (e) {
    res.status(500).send('pairing failed: ' + ((e && e.message) || e));
  }
});

// Send a file from this bridge (raw body). Token via ?token= or Authorization: Bearer.
// kind=audio sends it as a playable audio message; otherwise as a document.
app.post('/send-media', express.raw({ type: '*/*', limit: '25mb' }), async (req, res) => {
  const tok = String(req.query.token || '').trim();
  const auth = String(req.headers.authorization || '').replace(/^Bearer\s+/i, '').trim();
  if (!tokenMatches(tok) && !tokenMatches(auth)) return res.status(403).send('forbidden');
  const phone = String(req.query.phone || '').trim();
  const filename = decodeURIComponent(String(req.query.filename || 'file.bin'));
  const mimetype = String(req.query.mimetype || 'application/octet-stream');
  const asAudio = String(req.query.kind || '') === 'audio';
  if (!phone || !req.body || !req.body.length) return res.status(400).send('missing phone or body');
  if (!sock) return res.status(409).send('socket not ready');
  const jid = formatToJid(phone);
  try {
    const chk = await sock.onWhatsApp(jid);
    const hit = Array.isArray(chk) ? chk[0] : chk;
    if (!hit || !hit.exists) return res.status(404).send('number not on WhatsApp');
    const isImage = /^image\//i.test(mimetype);
    const payload = asAudio
      ? { audio: req.body, mimetype, ptt: false }
      : isImage
        ? { image: req.body, mimetype, fileName: filename }
        : { document: req.body, mimetype, fileName: filename };
    const sent = await sock.sendMessage(jid, payload);
    res.json({ ok: true, id: (sent && sent.key) ? sent.key.id : null, jid });
  } catch (e) {
    res.status(500).send('send failed: ' + ((e && e.message) || e));
  }
});
