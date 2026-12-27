import express from 'express';
import { randomUUID, timingSafeEqual } from 'node:crypto';
import fs from 'node:fs';
import { channel } from 'node:diagnostics_channel';
import makeWASocketImport, { DisconnectReason, useMultiFileAuthState, fetchLatestBaileysVersion, fetchLatestWaWebVersion, initAuthCreds, BufferJSON, proto, downloadMediaMessage } from '@whiskeysockets/baileys';
import pg from 'pg';
import { Boom } from '@hapi/boom';
import pino from 'pino';
import QRCode from 'qrcode';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { SSEServerTransport } from '@modelcontextprotocol/sdk/server/sse.js';
import { isInitializeRequest, CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

// הגנה מקריסות רקע של Baileys
process.on('uncaughtException', (err) => {
  console.error('Caught exception (ignoring sync errors):', err?.message || err);
});
process.on('unhandledRejection', (reason) => {
  console.error('Unhandled Rejection:', reason);
});

const makeWASocket = typeof makeWASocketImport === 'function' ? makeWASocketImport : (makeWASocketImport.default || makeWASocketImport);

const app = express();
const PORT = process.env.PORT || 3000;

// Optional egress diagnosis. No endpoints, requests, or payload logging.
function createBandwidthDiagnostics({ emit = line => console.log(line), clock = Date.now } = {}) {
  const buckets = ['database', 'whatsapp_transport', 'whatsapp_https', 'other_node_http'];
  const operations = ['media_saved_audio', 'media_saved_image', 'media_saved_video',
    'media_saved_document', 'media_saved_sticker', 'media_write_attempt', 'media_export',
    'wa_buffer_send_attempt', 'wa_url_send_attempt', 'wa_connection_open', 'wa_connection_close'];
  const tracked = new Map();
  const known = new WeakSet();
  const record = keys => Object.fromEntries(keys.map(k => [k, 0]));
  let wire = record(buckets), observed = record(buckets), count = record(operations), payload = record(operations);
  let skipped = 0, started = clock();
  function capture(socket, t) {
    const bytes = socket.bytesWritten;
    if (Number.isSafeInteger(bytes) && bytes >= t.last) {
      wire[t.bucket] += bytes - t.last;
      t.last = bytes;
    }
  }
  function track(socket, bucket) {
    if (!buckets.includes(bucket) || !socket || typeof socket.once !== 'function' || known.has(socket)) return;
    if (tracked.size >= 64) { skipped++; return; }
    if (!Number.isSafeInteger(socket.bytesWritten) || socket.bytesWritten < 0) { skipped++; return; }
    known.add(socket);
    const t = { bucket, last: 0 };
    tracked.set(socket, t);
    observed[bucket]++;
    // Account for traffic written before attachment, e.g. the DB handshake.
    capture(socket, t);
    socket.once('close', () => {
      try { capture(socket, t); } catch {}
      tracked.delete(socket);
    });
  }
  function request(req) {
    try {
      const host = String(req.host || '').toLowerCase();
      const whatsapp = host === 'whatsapp.net' || host.endsWith('.whatsapp.net') ||
        host === 'whatsapp.com' || host.endsWith('.whatsapp.com');
      const isWebSocket = req.getHeader('upgrade') === 'websocket';
      // Host is used only for local classification, never retained or emitted.
      const bucket = whatsapp ? (isWebSocket ? 'whatsapp_transport' : 'whatsapp_https') : 'other_node_http';
      if (req.socket) track(req.socket, bucket);
      else req.once('socket', socket => { try { track(socket, bucket); } catch {} });
    } catch {}
  }
  function note(operation, bytes = 0) {
    if (!Object.hasOwn(count, operation)) return;
    count[operation]++;
    if (Number.isSafeInteger(bytes) && bytes >= 0) payload[operation] += bytes;
  }
  function flush() {
    const end = clock();
    for (const [socket, t] of tracked) capture(socket, t);
    if (skipped || Object.values(wire).some(Boolean) || Object.values(count).some(Boolean)) {
      emit('bridge_egress_aggregate ' + JSON.stringify({
        version: 1, start: new Date(started).toISOString(), end: new Date(end).toISOString(),
        outboundSocketBytes: wire, socketsFirstObserved: observed, skippedSocketAttachments: skipped,
        operationCounts: count, operationPayloadBytes: payload,
      }));
    }
    wire = record(buckets); observed = record(buckets); count = record(operations); payload = record(operations);
    skipped = 0; started = end;
  }
  return { track, request, note, flush };
}
const bandwidth = process.env.BRIDGE_EGRESS_DIAGNOSTICS === '1' ? createBandwidthDiagnostics() : null;
if (bandwidth) {
  channel('http.client.request.start').subscribe(({ request }) => bandwidth.request(request));
  const report = () => {
    try { bandwidth.flush(); } catch {}
    const hour = 60 * 60 * 1000;
    setTimeout(report, hour - (Date.now() % hour)).unref();
  };
  const hour = 60 * 60 * 1000;
  setTimeout(report, hour - (Date.now() % hour)).unref();
}

// רשימת הקבוצות המאושרות לשמירה ולקריאה בלבד (השליחה פתוחה לכל הקבוצות):
const ALLOWED_GROUPS = [
  'תכנה הפעלה חיה',
  'תוכנה הפעלה חיה',
  'מערכי שיעור חוג חיות',
  'פורום לעסקי חיות חרדיים/ דתיים',
  'פורום לעסקי חיות',
];

app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS, DELETE, HEAD');
  res.setHeader('Access-Control-Allow-Headers', '*');
  res.setHeader('Access-Control-Expose-Headers', '*');

  if (req.method === 'OPTIONS') return res.sendStatus(200);
  if (req.method === 'HEAD') return res.status(200).end();
  next();
});

app.use(express.json({ limit: '25mb' }));

// אימות טוקן על כל נקודות ה-MCP. הטוקן מוגדר כמשתנה סביבה MCP_TOKEN ב-Render בלבד (לא בקוד).
const MCP_TOKEN = String(process.env.MCP_TOKEN || '').trim();
function tokenMatches(candidate) {
  const c = Buffer.from(String(candidate || ''));
  const t = Buffer.from(MCP_TOKEN);
  return t.length > 0 && c.length === t.length && timingSafeEqual(c, t);
}
function mcpAuth(req, res, next) {
  if (!MCP_TOKEN) {
    return res.status(503).json({ error: 'MCP_TOKEN is not configured on the server' });
  }
  const auth = String(req.headers['authorization'] || '');
  const bearer = auth.startsWith('Bearer ') ? auth.slice(7).trim() : '';
  const queryToken = String(req.query.token || '').trim();
  if (tokenMatches(bearer) || tokenMatches(queryToken)) return next();
  return res.status(401).json({ error: 'unauthorized' });
}


// ===== שכבת מסד נתונים (Postgres חיצוני): הודעות, אנשי קשר ומצב ההתחברות =====
const DATABASE_URL = String(process.env.DATABASE_URL || '').trim();
let pool = null;
if (DATABASE_URL) {
  pool = new pg.Pool({ connectionString: DATABASE_URL, max: 4, ssl: { rejectUnauthorized: false } });
  pool.on('error', (e) => console.error('PG pool error:', e?.message || e));
  if (bandwidth) pool.on('connect', client => { try { bandwidth.track(client.connection?.stream, 'database'); } catch {} });
}
async function dbInit() {
  if (!pool) return;
  await pool.query(`CREATE TABLE IF NOT EXISTS wa_auth (key TEXT PRIMARY KEY, value TEXT NOT NULL)`);
  await pool.query(`CREATE TABLE IF NOT EXISTS wa_messages (
    id TEXT NOT NULL, chat TEXT NOT NULL, from_me BOOLEAN NOT NULL DEFAULT false,
    sender TEXT, push_name TEXT, msg_type TEXT, body TEXT, ts TIMESTAMPTZ NOT NULL,
    alt_jid TEXT, group_name TEXT, PRIMARY KEY (id, chat))`);
  await pool.query(`CREATE INDEX IF NOT EXISTS wa_messages_chat_ts ON wa_messages (chat, ts DESC)`);
  await pool.query(`CREATE INDEX IF NOT EXISTS wa_messages_ts ON wa_messages (ts DESC)`);
  await pool.query(`CREATE TABLE IF NOT EXISTS wa_contacts (
    jid TEXT PRIMARY KEY, name TEXT, notify TEXT, phone TEXT, lid TEXT, updated_at TIMESTAMPTZ DEFAULT now())`);
  await pool.query(`CREATE TABLE IF NOT EXISTS wa_media (
    id TEXT NOT NULL, chat TEXT NOT NULL, media_kind TEXT, mimetype TEXT,
    seconds INT, file_size BIGINT, data BYTEA, ts TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (id, chat))`);
  // On-demand media (Dec 27 2026): keep the media message itself so a file can be
  // fetched later from WhatsApp without storing its bytes here.
  await pool.query(`ALTER TABLE wa_media ADD COLUMN IF NOT EXISTS message_json TEXT`);
}

// הורדת מדיה נכנסת (הודעה קולית, תמונה, סרטון, מסמך) ושמירתה במסד
async function dbSaveMedia(msg) {
  if (!pool) return;
  try {
    const m = unwrapMessage(msg.message);
    if (!m) return;
    let kind = null, meta = null;
    if (m.audioMessage) { kind = 'audio'; meta = m.audioMessage; }
    else if (m.imageMessage) { kind = 'image'; meta = m.imageMessage; }
    else if (m.videoMessage) { kind = 'video'; meta = m.videoMessage; }
    else if (m.documentMessage) { kind = 'document'; meta = m.documentMessage; }
    else if (m.stickerMessage) { kind = 'sticker'; meta = m.stickerMessage; }
    if (!kind || !meta) return;

    // Quota saver (Dec 27 2026): the bytes are not written to the database by default;
    // only the media message is kept, so get_message_media can fetch the file on demand.
    if (process.env.BRIDGE_STORE_MEDIA !== '1') {
      await pool.query(
        `INSERT INTO wa_media(id,chat,media_kind,mimetype,seconds,file_size,data,message_json,ts)
         VALUES($1,$2,$3,$4,$5,$6,NULL,$7,to_timestamp($8))
         ON CONFLICT (id,chat) DO UPDATE SET media_kind=EXCLUDED.media_kind,
           mimetype=EXCLUDED.mimetype, message_json=EXCLUDED.message_json`,
        [msg.key.id, msg.key.remoteJid, kind, meta.mimetype || null,
         meta.seconds || null, meta.fileLength ? Number(meta.fileLength?.low ?? meta.fileLength) : null,
         JSON.stringify(msg.message, BufferJSON.replacer),
         Number(msg.messageTimestamp?.low ?? msg.messageTimestamp ?? 0) || Math.floor(Date.now() / 1000)]);
      bandwidth?.note('media_indexed_' + kind);
      return;
    }
    const isIncomingGroupVideo = !msg.key.fromMe && msg.key.remoteJid.endsWith('@g.us') &&
      (kind === 'video' || (kind === 'document' && String(meta.mimetype || '').toLowerCase().startsWith('video/')));
    if (process.env.BRIDGE_SKIP_INBOUND_GROUP_VIDEO === '1' && isIncomingGroupVideo) {
      bandwidth?.note('media_skipped_group_video');
      return;
    }
    const buf = await downloadMediaMessage(msg, 'buffer', {});
    if (!buf || !buf.length) return;
    if (buf.length > 30 * 1024 * 1024) { console.log('media too large, skipped:', buf.length); return; }
    bandwidth?.note('media_write_attempt', buf.length);
    await pool.query(
      `INSERT INTO wa_media(id,chat,media_kind,mimetype,seconds,file_size,data,ts)
       VALUES($1,$2,$3,$4,$5,$6,$7,to_timestamp($8))
       ON CONFLICT (id,chat) DO UPDATE SET data=EXCLUDED.data, mimetype=EXCLUDED.mimetype`,
      [msg.key.id, msg.key.remoteJid, kind, meta.mimetype || null,
       meta.seconds || null, buf.length, buf,
       Number(msg.messageTimestamp?.low ?? msg.messageTimestamp ?? 0) || Math.floor(Date.now() / 1000)]);
    bandwidth?.note('media_saved_' + kind, buf.length);
    console.log(`media saved: ${kind} ${buf.length} bytes (${msg.key.id})`);
  } catch (e) { console.error('dbSaveMedia:', e?.message || e); }
}

// מצב התחברות ב-Postgres, כדי ששינוי/הפעלה מחדש של השרת לא ידרשו סריקת QR
async function usePostgresAuthState() {
  const read = async (key) => {
    const r = await pool.query('SELECT value FROM wa_auth WHERE key=$1', [key]);
    return r.rows[0] ? JSON.parse(r.rows[0].value, BufferJSON.reviver) : null;
  };
  const write = (key, data) => pool.query(
    'INSERT INTO wa_auth(key,value) VALUES($1,$2) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value',
    [key, JSON.stringify(data, BufferJSON.replacer)]);
  const del = (key) => pool.query('DELETE FROM wa_auth WHERE key=$1', [key]);
  const creds = (await read('creds')) || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(ids.map(async (id) => {
            let v = await read(`${type}-${id}`);
            if (type === 'app-state-sync-key' && v) v = proto.Message.AppStateSyncKeyData.fromObject(v);
            data[id] = v;
          }));
          return data;
        },
        set: async (data) => {
          const tasks = [];
          for (const category in data) {
            for (const id in data[category]) {
              const v = data[category][id];
              tasks.push(v ? write(`${category}-${id}`, v) : del(`${category}-${id}`));
            }
          }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => write('creds', creds),
  };
}

function jidToPhone(jid) {
  const j = String(jid || '');
  return j.endsWith('@s.whatsapp.net') ? j.split('@')[0].split(':')[0] : '';
}

async function dbSaveMessage(row) {
  if (!pool) return;
  try {
    await pool.query(
      `INSERT INTO wa_messages(id,chat,from_me,sender,push_name,msg_type,body,ts,alt_jid,group_name)
       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
       ON CONFLICT (id,chat) DO UPDATE SET body=CASE WHEN EXCLUDED.body <> '' THEN EXCLUDED.body ELSE wa_messages.body END,
         push_name=COALESCE(EXCLUDED.push_name, wa_messages.push_name), alt_jid=COALESCE(EXCLUDED.alt_jid, wa_messages.alt_jid)`,
      [row.id, row.chat, row.fromMe, row.sender || null, row.pushName || null, row.type || null, row.body || '', row.ts, row.altJid || null, row.groupName || null]);
  } catch (e) { console.error('dbSaveMessage:', e?.message || e); }
}

async function dbSaveContact(c) {
  if (!pool || !c?.id) return;
  const jid = c.id;
  const phone = jid.endsWith('@s.whatsapp.net') ? jidToPhone(jid) : (jidToPhone(c.phoneNumber) || null);
  const lid = jid.endsWith('@lid') ? jid : (c.lid || null);
  try {
    await pool.query(
      `INSERT INTO wa_contacts(jid,name,notify,phone,lid) VALUES($1,$2,$3,$4,$5)
       ON CONFLICT (jid) DO UPDATE SET name=COALESCE(EXCLUDED.name, wa_contacts.name),
         notify=COALESCE(EXCLUDED.notify, wa_contacts.notify), phone=COALESCE(EXCLUDED.phone, wa_contacts.phone),
         lid=COALESCE(EXCLUDED.lid, wa_contacts.lid), updated_at=now()`,
      [jid, c.name || null, c.notify || null, phone, lid]);
  } catch (e) { console.error('dbSaveContact:', e?.message || e); }
}

// שיוך lid <-> מספר טלפון
async function dbLinkLidPhone(lid, pn) {
  if (!pool || !lid || !pn) return;
  const phone = jidToPhone(pn);
  if (!phone) return;
  try {
    await pool.query(
      `INSERT INTO wa_contacts(jid,phone,lid) VALUES($1,$2,$1)
       ON CONFLICT (jid) DO UPDATE SET phone=EXCLUDED.phone, lid=EXCLUDED.lid, updated_at=now()`, [lid, phone]);
    await pool.query(
      `INSERT INTO wa_contacts(jid,phone,lid) VALUES($1,$2,$3)
       ON CONFLICT (jid) DO UPDATE SET lid=EXCLUDED.lid, updated_at=now()`, [pn, phone, lid]);
  } catch (e) { console.error('dbLinkLidPhone:', e?.message || e); }
}

function rowToApi(r) {
  return {
    id: r.id, from: r.chat, sender: r.sender, name: r.push_name || (r.from_me ? '[אני]' : 'לקוח'),
    isFromMe: r.from_me, type: r.msg_type, text: r.body, time: new Date(r.ts).toISOString(),
    ...(r.group_name ? { group: r.group_name } : {}),
    ...(r.phone ? { phone: r.phone } : {}), ...(r.contact_name ? { contactName: r.contact_name } : {}),
  };
}
const MSG_SELECT = `SELECT m.*, c.phone AS phone, COALESCE(c.name,c.notify) AS contact_name
  FROM wa_messages m LEFT JOIN wa_contacts c ON c.jid = m.chat`;

// שליחה + תיעוד ההודעה היוצאת במסד (כך שכל שליחה דרך ה-API תופיע בהיסטוריה)
async function sendAndLog(jid, payload) {
  if (bandwidth) {
    const media = payload.video ?? payload.image ?? payload.document ?? payload.audio;
    if (Buffer.isBuffer(media)) bandwidth.note('wa_buffer_send_attempt', media.length);
    else if (media?.url) bandwidth.note('wa_url_send_attempt');
  }
  const sent = await sock.sendMessage(jid, payload);
  try {
    if (sent?.key?.id) {
      const body = payload.text || (payload.video ? `[סרטון${payload.caption ? ': ' + payload.caption : ''}]` :
        payload.image ? `[תמונה${payload.caption ? ': ' + payload.caption : ''}]` :
        payload.document ? `[מסמך: ${payload.fileName || 'קובץ'}]` :
        payload.audio ? '[הודעה קולית]' : '[הודעה]');
      await dbSaveMessage({ id: sent.key.id, chat: jid, fromMe: true, sender: 'me', type: 'api-send', body,
        ts: new Date().toISOString() });
    }
  } catch (e) { console.error('sendAndLog:', e?.message || e); }
  return sent;
}

let sock;
let qrCodeText = '';
let isConnected = false;
let lastErrorMsg = '';
const messageHistory = []; // מאגר מוגדל של עד 200 הודעות
const groupNameCache = new Map();

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// המרת מספר טלפון ישראלי/בינלאומי ל-JID תקין של וואטסאפ (תומך גם במזהי קבוצה @g.us)
function formatToJid(phone) {
  const trimmed = String(phone || '').trim();
  if (trimmed.endsWith('@g.us') || trimmed.endsWith('@s.whatsapp.net') || trimmed.endsWith('@lid')) {
    return trimmed;
  }
  let clean = trimmed.replace(/[^0-9]/g, '');
  if (clean.startsWith('0')) {
    clean = '972' + clean.slice(1);
  }
  return `${clean}@s.whatsapp.net`;
}

// המרת קישורי שיתוף של Google Drive לקישור הורדה ישיר עבור מדיה
function normalizeMediaUrl(rawUrl) {
  const trimmed = String(rawUrl || '').trim();
  const fileMatch = trimmed.match(/drive\.google\.com\/file\/d\/([^/?#]+)/i);
  if (fileMatch) {
    return `https://drive.google.com/uc?export=download&id=${fileMatch[1]}`;
  }
  const openMatch = trimmed.match(/drive\.google\.com\/open\?id=([^&#]+)/i);
  if (openMatch) {
    return `https://drive.google.com/uc?export=download&id=${openMatch[1]}`;
  }
  return trimmed;
}

// בניית payload למדיה
function buildMediaPayload({ mediaType, url, base64, caption, mimetype, fileName }) {
  let mediaSource;
  if (url) {
    mediaSource = { url: normalizeMediaUrl(url) };
  } else {
    const cleanBase64 = String(base64).replace(/^data:[^;]+;base64,/, '').trim();
    mediaSource = Buffer.from(cleanBase64, 'base64');
  }

  if (mediaType === 'image') {
    return {
      image: mediaSource,
      ...(caption ? { caption } : {}),
      ...(mimetype ? { mimetype } : {}),
    };
  }
  if (mediaType === 'video') {
    return {
      video: mediaSource,
      ...(caption ? { caption } : {}),
      ...(mimetype ? { mimetype } : {}),
    };
  }
  if (mediaType === 'document') {
    return {
      document: mediaSource,
      fileName: fileName || 'file',
      mimetype: mimetype || 'application/octet-stream',
      ...(caption ? { caption } : {}),
    };
  }
  if (mediaType === 'audio') {
    return {
      audio: mediaSource,
      mimetype: mimetype || 'audio/ogg; codecs=opus',
      ptt: true,
    };
  }
  throw new Error(`סוג מדיה לא נתמך: ${mediaType}. יש לבחור image, video, document או audio.`);
}

// זיהוי יעד שליחה: מספר טלפון, מזהה JID, או שם קבוצה
async function resolveRecipient(recipient) {
  const query = String(recipient || '').trim();
  if (!query) {
    throw new Error('יש לציין נמען (מספר טלפון, שם קבוצה או מזהה קבוצה).');
  }

  if (query.endsWith('@g.us') || query.endsWith('@s.whatsapp.net') || query.endsWith('@lid')) {
    return { jid: query, label: query };
  }

  // אם הקלט נראה כמו מספר טלפון (ספרות, +, רווחים, מקפים או סוגריים)
  if (/^[\d+\s\-()]{7,}$/.test(query)) {
    return { jid: formatToJid(query), label: query };
  }

  // אחרת, חיפוש בקבוצות לפי שם
  const groups = await getAllGroups();
  const target = groups.find(g => g.name.toLowerCase().includes(query.toLowerCase()));
  if (!target) {
    throw new Error(`לא נמצאה קבוצה התואמת ל-"${query}".`);
  }
  return { jid: target.jid, label: `הקבוצה "${target.name}"` };
}

// בדיקת שם קבוצה
async function getGroupName(jid) {
  if (groupNameCache.has(jid)) return groupNameCache.get(jid);
  try {
    const meta = await sock.groupMetadata(jid);
    if (meta?.subject) {
      groupNameCache.set(jid, meta.subject);
      return meta.subject;
    }
  } catch (e) {}
  return '';
}

// שליפת כל הקבוצות (לשליחה ולחיפוש)
async function getAllGroups() {
  if (!sock || !isConnected) {
    throw new Error('וואטסאפ אינו מחובר כרגע. אנא ודא חיבור בשרת.');
  }
  const groupsMap = await sock.groupFetchAllParticipating();
  const result = [];
  for (const [jid, meta] of Object.entries(groupsMap || {})) {
    const subject = meta?.subject || '';
    if (subject) groupNameCache.set(jid, subject);
    result.push({
      jid,
      name: subject,
      participantsCount: Array.isArray(meta?.participants) ? meta.participants.length : undefined,
    });
  }
  return result;
}

// פותח עטיפות (הודעות זמניות, צפייה חד-פעמית, עריכה וכו') ומחזיר את ההודעה האמיתית
function unwrapMessage(message) {
  let m = message;
  for (let i = 0; i < 6 && m; i++) {
    const inner = m.ephemeralMessage?.message || m.viewOnceMessage?.message || m.viewOnceMessageV2?.message ||
      m.viewOnceMessageV2Extension?.message || m.documentWithCaptionMessage?.message ||
      m.editedMessage?.message || m.deviceSentMessage?.message || m.botInvokeMessage?.message;
    if (!inner) break;
    m = inner;
  }
  return m;
}

// חילוץ תוכן טקסטואלי או סוג מדיה
function extractMessageContent(rawMessage) {
  const message = unwrapMessage(rawMessage);
  if (!message) return '';
  if (message.conversation) return message.conversation;
  if (message.extendedTextMessage?.text) return message.extendedTextMessage.text;
  if (message.protocolMessage?.editedMessage) return extractMessageContent(message.protocolMessage.editedMessage);
  if (message.imageMessage) return `[תמונה${message.imageMessage.caption ? ': ' + message.imageMessage.caption : ''}]`;
  if (message.audioMessage) return '[הודעה קולית / הקלטה]';
  if (message.videoMessage) return `[סרטון${message.videoMessage.caption ? ': ' + message.videoMessage.caption : ''}]`;
  if (message.documentMessage) return `[מסמך: ${message.documentMessage.fileName || 'קובץ'}]`;
  if (message.locationMessage) return `[מיקום ששותף]`;
  if (message.contactMessage || message.contactsArrayMessage) return `[שיתוף איש קשר]`;
  if (message.stickerMessage) return `[מדבקה]`;
  if (message.buttonsResponseMessage) return message.buttonsResponseMessage.selectedDisplayText || '[תשובת כפתור]';
  if (message.listResponseMessage) return message.listResponseMessage.title || '[תשובת רשימה]';
  if (message.templateButtonReplyMessage) return message.templateButtonReplyMessage.selectedDisplayText || '[תשובת תבנית]';
  if (message.buttonsMessage) return message.buttonsMessage.contentText || '[הודעת כפתורים]';
  if (message.templateMessage) {
    const t = message.templateMessage.hydratedTemplate || message.templateMessage.hydratedFourRowTemplate || {};
    return t.hydratedContentText || '[תבנית]';
  }
  if (message.listMessage) return message.listMessage.description || message.listMessage.title || '[רשימה]';
  if (message.interactiveMessage?.body?.text) return message.interactiveMessage.body.text;
  if (message.reactionMessage) return `[תגובה ${message.reactionMessage.text || ''}]`;
  if (message.pollCreationMessage || message.pollCreationMessageV3) return '[סקר]';
  if (message.protocolMessage || message.senderKeyDistributionMessage) return '';
  const kinds = Object.keys(message).filter(k => k !== 'messageContextInfo');
  return kinds.length ? `[הודעה: ${kinds[0]}]` : '';
}

// עיבוד הודעה אחת ושמירה במסד
async function ingestMessage(msg, source) {
  try {
    if (!msg?.key?.remoteJid || !msg.message) return;
    const chat = msg.key.remoteJid;
    if (chat === 'status@broadcast' || chat.endsWith('@broadcast') || chat.endsWith('@newsletter')) return;
    const isGroup = chat.endsWith('@g.us');
    let groupName = '';
    if (isGroup) {
      groupName = await getGroupName(chat);
      const isAllowed = ALLOWED_GROUPS.some(allowed => groupName.includes(allowed));
      if (!isAllowed) return;
    }
    const content = extractMessageContent(msg.message);
    if (!content) return;
    const tsSec = Number(msg.messageTimestamp?.low ?? msg.messageTimestamp ?? 0) || Math.floor(Date.now() / 1000);
    const altJid = msg.key.remoteJidAlt || msg.key.participantAlt || null;
    if (!isGroup && altJid && chat.endsWith('@lid')) await dbLinkLidPhone(chat, altJid);
    if (!isGroup && altJid && chat.endsWith('@s.whatsapp.net')) await dbLinkLidPhone(altJid, chat);
    const row = {
      id: msg.key.id, chat, fromMe: !!msg.key.fromMe, sender: msg.key.participant || (msg.key.fromMe ? 'me' : chat),
      pushName: msg.key.fromMe ? null : (msg.pushName || null), type: source, body: content,
      ts: new Date(tsSec * 1000).toISOString(), altJid, groupName,
    };
    await dbSaveMessage(row);
    // Keep live capture unchanged. During catch-up only keep ordinary inbound PDFs from private chats.
    const envelope = msg.message;
    const wrappedDocument = envelope.documentWithCaptionMessage?.message;
    const ordinaryPdf = envelope.documentMessage ?? wrappedDocument?.documentMessage;
    const privateChat = chat.endsWith('@lid') || chat.endsWith('@s.whatsapp.net');
    if (source === 'notify' || (source === 'append' && !msg.key.fromMe && privateChat &&
        ordinaryPdf?.mimetype?.toLowerCase() === 'application/pdf')) {
      await dbSaveMedia(msg);
    }
    if (!msg.key.fromMe && msg.pushName && !isGroup) await dbSaveContact({ id: chat, notify: msg.pushName });
    // גיבוי בזיכרון (למקרה שאין מסד)
    memoryPush({
      from: chat, name: isGroup ? `[קבוצה: ${groupName}] ${msg.pushName || ''}` : (msg.key.fromMe ? '[אני]' : (msg.pushName || 'לקוח')),
      isFromMe: !!msg.key.fromMe, text: content, time: row.ts,
    });
  } catch (e) { console.error('ingestMessage:', e?.message || e); }
}
function memoryPush(m) {
  messageHistory.push(m);
  if (messageHistory.length > 200) messageHistory.shift();
}

async function connectToWhatsApp() {
  try {
    await dbInit();
    const { state, saveCreds } = pool ? await usePostgresAuthState() : await useMultiFileAuthState('auth_info_baileys');
    let version;
    for (const fetchIt of [fetchLatestWaWebVersion, fetchLatestBaileysVersion]) {
      const r = await fetchIt();
      if (r && r.isLatest) { version = r.version; break; }
    }
    console.log('WA version used:', version ? version.join('.') : 'bundled default');

    sock = makeWASocket({
      ...(version ? { version } : {}),
      logger: pino({ level: 'warn' }),
      printQRInTerminal: false,
      auth: state,
      syncFullHistory: false,
      markOnlineOnConnect: false,
    });

    sock.ev.on('connection.update', (update) => {
      const { connection, lastDisconnect, qr } = update;
      if (qr) {
        qrCodeText = qr;
        lastErrorMsg = '';
      }
      if (connection === 'close') {
        bandwidth?.note('wa_connection_close');
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        lastErrorMsg = `${lastDisconnect?.error?.message || "Disconnected"} (code: ${statusCode || "unknown"}, ${JSON.stringify(lastDisconnect?.error?.data || {})})`; console.error("WA close:", lastErrorMsg);
        isConnected = false;
        qrCodeText = '';
        if (statusCode === DisconnectReason.loggedOut) {
          if (pool) { pool.query('DELETE FROM wa_auth').catch(() => {}); }
          else fs.rmSync('auth_info_baileys', { recursive: true, force: true });
        }
        setTimeout(() => connectToWhatsApp(), 3000);
      } else if (connection === 'open') {
        bandwidth?.note('wa_connection_open');
        isConnected = true;
        qrCodeText = '';
        lastErrorMsg = '';
        console.log('WhatsApp Connected Successfully!');
      }
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('messages.upsert', async (m) => {
      for (const msg of m.messages || []) await ingestMessage(msg, m.type);
    });

    // היסטוריה שנשלחת מהטלפון בעת חיבור
    sock.ev.on('messaging-history.set', async ({ messages, contacts, lidPnMappings }) => {
      try {
        for (const c of contacts || []) await dbSaveContact(c);
        for (const mp of lidPnMappings || []) await dbLinkLidPhone(mp.lid, mp.pn);
        for (const msg of messages || []) await ingestMessage(msg, 'history');
        console.log(`history sync: ${messages?.length || 0} messages, ${contacts?.length || 0} contacts`);
      } catch (e) { console.error('history.set:', e?.message || e); }
    });
    sock.ev.on('contacts.upsert', async (cs) => { for (const c of cs || []) await dbSaveContact(c); });
    sock.ev.on('contacts.update', async (cs) => { for (const c of cs || []) await dbSaveContact(c); });
    sock.ev.on('lid-mapping.update', async ({ lid, pn }) => { await dbLinkLidPhone(lid, pn); });
  } catch (err) {
    lastErrorMsg = err?.message || String(err);
    console.error('WhatsApp connect error:', err);
    setTimeout(() => connectToWhatsApp(), 5000);
  }
}

connectToWhatsApp();

app.get('/qr', async (req, res) => {
  // Pairing page. The QR is the key to the account, so it is served only to a caller
  // that presents the bridge token or the short pairing code from PAIR_CODE.
  const code = String(req.query.code || '').trim();
  const header = String(req.headers.authorization || '');
  const bearer = header.startsWith('Bearer ') ? header.slice(7).trim() : '';
  const queryToken = String(req.query.token || '').trim();
  const pairCode = String(process.env.PAIR_CODE || '').trim();
  const allowed = tokenMatches(bearer) || tokenMatches(queryToken) || (pairCode && code === pairCode);
  if (!allowed) {
    // 200 on purpose: a keepalive ping may hit this path, and a gate page is not an
    // error. The QR itself is still never shown without the code.
    return res.status(200).send(`
      <html><head><meta charset="utf-8"></head>
      <body style="text-align:center;padding:40px;font-family:sans-serif;">
        <h2>נדרש קוד צימוד</h2>
        <p>פתח את הקישור עם הקוד שקיבלת.</p>
      </body></html>`);
  }
  if (isConnected) {
    res.send('<h1 style="color:green;text-align:center;font-family:sans-serif;">וואטסאפ מחובר בהצלחה! 🎉</h1>');
  } else if (qrCodeText) {
    let dataUrl;
    try {
      // Rendered on this server. The pairing code is never sent to an outside service.
      dataUrl = await QRCode.toDataURL(qrCodeText, { width: 350, margin: 1, errorCorrectionLevel: 'M' });
    } catch (e) {
      return res.status(500).send('QR render failed');
    }
    res.send(`
      <html><head><meta charset="utf-8"><meta http-equiv="refresh" content="15"></head>
      <body style="text-align:center;padding:30px;font-family:sans-serif;direction:rtl;">
        <h2>סרוק את הקוד עם וואטסאפ</h2>
        <p>וואטסאפ ← מכשירים מקושרים ← קישור מכשיר</p>
        <img src="${dataUrl}" style="border:4px solid #25D366;border-radius:10px;padding:10px;" />
      </body></html>
    `);
  } else {
    res.send(`
      <html><head><meta charset="utf-8"><meta http-equiv="refresh" content="3"></head>
      <body style="text-align:center;padding:30px;font-family:sans-serif;">
        <h2>טוען...</h2>
        ${lastErrorMsg ? `<p style="color:#b00;direction:ltr;">${lastErrorMsg}</p>` : ''}
      </body></html>
    `);
  }
});

// מחזיר את כל מזהי השיחה התואמים (lid + מספר) לשאילתה
async function resolveChatIds(q) {
  const query = String(q || '').trim();
  const out = new Set();
  if (/@(lid|s\.whatsapp\.net|g\.us)$/.test(query)) out.add(query);
  const digits = query.replace(/[^0-9]/g, '');
  const phoneLike = digits.length >= 7 ? (digits.startsWith('0') ? '972' + digits.slice(1) : digits) : null;
  const r = await pool.query(
    `SELECT jid,lid,phone FROM wa_contacts WHERE jid=$1 OR lid=$1 OR phone=$2 OR lower(coalesce(name,'')) LIKE $3 OR lower(coalesce(notify,'')) LIKE $3 LIMIT 20`,
    [query, phoneLike, `%${query.toLowerCase()}%`]);
  for (const x of r.rows) { out.add(x.jid); if (x.lid) out.add(x.lid); if (x.phone) out.add(`${x.phone}@s.whatsapp.net`); }
  if (phoneLike) out.add(`${phoneLike}@s.whatsapp.net`);
  const g = await pool.query(`SELECT DISTINCT chat FROM wa_messages WHERE group_name ILIKE $1 LIMIT 5`, [`%${query}%`]);
  for (const x of g.rows) out.add(x.chat);
  return [...out];
}

// שרת MCP מורחב עבור Gemini Spark
function createMcpServer() {
  const server = new Server(
    { name: 'whatsapp-mcp', version: '3.0.0' },
    { capabilities: { tools: {} } }
  );

  server.setRequestHandler(ListToolsRequestSchema, async () => ({
    tools: [
      {
        name: 'get_recent_messages',
        description: 'שליפת הודעות מלקוחות ומהקבוצות המורשות. ניתן לסנן לפי מילת חיפוש או שם לקוח.',
        inputSchema: {
          type: 'object',
          properties: {
            count: { type: 'number', description: 'כמות הודעות לשליפה (ברירת מחדל 15)' },
            search: { type: 'string', description: 'סינון לפי מילת מפתח, שם לקוח או מספר טלפון (אופציונלי)' },
          },
        },
      },
      {
        name: 'get_chat_history',
        description: 'היסטוריית שיחה מלאה עם איש קשר או קבוצה מהמסד הקבוע (לא מוגבלת ל-200). chat = מזהה (@lid / @s.whatsapp.net / @g.us) או מספר טלפון או שם.',
        inputSchema: {
          type: 'object',
          properties: {
            chat: { type: 'string', description: 'מזהה שיחה, מספר טלפון או שם איש קשר' },
            count: { type: 'number', description: 'כמות הודעות (ברירת מחדל 100, מקסימום 1000)' },
            before: { type: 'string', description: 'ISO time: רק הודעות לפני זמן זה (לדפדוף אחורה)' },
          },
          required: ['chat'],
        },
      },
      {
        name: 'resolve_contact',
        description: 'התאמת מזהה (@lid), מספר טלפון או שם לאיש קשר: מחזיר מספר טלפון, שם שמור באנשי הקשר, ושם הפרופיל.',
        inputSchema: { type: 'object', properties: { query: { type: 'string', description: 'מזהה lid, מספר או חלק משם' } }, required: ['query'] },
      },
      {
        name: 'get_message_media',
        description: 'שליפת מדיה שהתקבלה (הודעה קולית, תמונה, סרטון, מסמך) לפי מזהה ההודעה. מחזיר base64, סוג ו-mimetype. המדיה נשמרת רק להודעות שהתקבלו אחרי השדרוג.',
        inputSchema: {
          type: 'object',
          properties: {
            id: { type: 'string', description: 'מזהה ההודעה (id משורת ההודעה)' },
            chat: { type: 'string', description: 'מזהה השיחה (@lid / @g.us / @s.whatsapp.net) - אופציונלי, מזרז את החיפוש' },
          },
          required: ['id'],
        },
      },
      {
        name: 'send_whatsapp_message',
        description: 'שליחת הודעת וואטסאפ לכל מספר טלפון (חדש או קיים). מתאים גם למספרים שלא שמורים באנשי קשר.',
        inputSchema: {
          type: 'object',
          properties: {
            phone: { type: 'string', description: 'מספר טלפון של הנמען (למשל: 0501234567 או +972...)' },
            message: { type: 'string', description: 'תוכן ההודעה לשליחה' },
          },
          required: ['phone', 'message'],
        },
      },
      {
        name: 'list_active_chats',
        description: 'קבלת רשימה מרוכזת של כל הלקוחות והשיחות האחרונות שפנו אליך, כולל ההודעה האחרונה שלהם.',
        inputSchema: { type: 'object', properties: {} },
      },
      {
        name: 'list_groups',
        description: 'קבלת רשימת כל קבוצות הוואטסאפ, כולל שם הקבוצה והמזהה שלה.',
        inputSchema: { type: 'object', properties: {} },
      },
      {
        name: 'send_group_message',
        description: 'שליחת הודעת וואטסאפ לכל קבוצה (לפי שם קבוצה או מזהה קבוצה).',
        inputSchema: {
          type: 'object',
          properties: {
            group: { type: 'string', description: 'שם הקבוצה (או חלק ממנו) או מזהה הקבוצה (@g.us)' },
            message: { type: 'string', description: 'תוכן ההודעה לשליחה' },
          },
          required: ['group', 'message'],
        },
      },
      {
        name: 'send_whatsapp_media',
        description: 'שליחת תמונה, סרטון, מסמך או הודעה קולית (audio) בוואטסאפ לכל מספר טלפון או לכל קבוצה (לפי שם קבוצה או מזהה). תומך בקישור ישיר (URL, כולל Google Drive) או ב-Base64.',
        inputSchema: {
          type: 'object',
          properties: {
            recipient: { type: 'string', description: 'מספר טלפון (למשל 0501234567), שם קבוצה (או חלק ממנו), או מזהה קבוצה (@g.us)' },
            mediaType: { type: 'string', enum: ['image', 'video', 'document', 'audio'], description: 'סוג המדיה לשליחה: image, video, document או audio (הודעה קולית)' },
            url: { type: 'string', description: 'כתובת URL ציבורית לקובץ (אופציונלי אם מסופק base64)' },
            base64: { type: 'string', description: 'תוכן הקובץ מקודד ב-Base64 (אופציונלי אם מסופק url)' },
            caption: { type: 'string', description: 'כיתוב שיופיע מתחת למדיה (אופציונלי)' },
            mimetype: { type: 'string', description: 'סוג MIME של הקובץ, למשל image/jpeg, video/mp4, application/pdf (אופציונלי)' },
            fileName: { type: 'string', description: 'שם הקובץ לשליחה, רלוונטי בעיקר למסמכים (אופציונלי)' },
          },
          required: ['recipient', 'mediaType'],
        },
      },
      {
        name: 'send_bulk_whatsapp',
        description: 'שליחה מרוכזת באישור אחד לרשימת נמענים (הודעת טקסט ו/או תמונה/מדיה עם כיתוב אישי לכל נמען) כולל השהיה אוטומטית למניעת ספאם.',
        inputSchema: {
          type: 'object',
          properties: {
            items: {
              type: 'array',
              description: 'רשימת הנמענים והתוכן לשליחה',
              items: {
                type: 'object',
                properties: {
                  recipient: { type: 'string', description: 'מספר טלפון, שם קבוצה או JID' },
                  message: { type: 'string', description: 'הודעת טקסט ראשונה לשליחה לפני המדיה (אופציונלי)' },
                  mediaType: { type: 'string', enum: ['image', 'video', 'document', 'audio'], description: 'סוג המדיה (אופציונלי)' },
                  url: { type: 'string', description: 'קישור למדיה, כולל Google Drive (אופציונלי)' },
                  caption: { type: 'string', description: 'כיתוב מתחת למדיה, למשל קישור וואטסאפ אישי (אופציונלי)' },
                  mimetype: { type: 'string', description: 'סוג MIME (אופציונלי)' },
                  fileName: { type: 'string', description: 'שם קובץ למסמכים (אופציונלי)' },
                },
                required: ['recipient'],
              },
            },
            delayMs: { type: 'number', description: 'השהיה במילישניות בין נמען לנמען (ברירת מחדל 5000)' },
          },
          required: ['items'],
        },
      },
    ],
  }));

  server.setRequestHandler(CallToolRequestSchema, async (request) => {
    const { name, arguments: args } = request.params;

    // 0. שליפת מדיה נכנסת
    if (name === 'get_message_media') {
      if (!pool) throw new Error('אין מסד נתונים מוגדר.');
      const mid = String(args?.id || '').trim();
      if (!mid) throw new Error('יש לציין מזהה הודעה (id).');
      const chatArg = String(args?.chat || '').trim();
      let r;
      if (chatArg) {
        r = await pool.query('SELECT media_kind,mimetype,seconds,file_size,encode(data,\'base64\') AS b64,message_json,chat,ts FROM wa_media WHERE id=$1 AND chat=$2', [mid, chatArg]);
      } else {
        r = await pool.query('SELECT media_kind,mimetype,seconds,file_size,encode(data,\'base64\') AS b64,message_json,chat,ts FROM wa_media WHERE id=$1 ORDER BY ts DESC LIMIT 1', [mid]);
      }
      if (!r.rows.length) throw new Error('לא נמצאה מדיה להודעה זו (ייתכן שהתקבלה לפני השדרוג).');
      const row = r.rows[0];
      if (!row.b64 && row.message_json) {
        // On-demand fetch: nothing was stored, so ask WhatsApp for the file now.
        if (!isConnected) throw new Error('וואטסאפ לא מחובר כרגע, ולכן אי אפשר להוריד את הקובץ.');
        const rebuilt = { key: { id: mid, remoteJid: row.chat }, message: JSON.parse(row.message_json, BufferJSON.reviver) };
        const buf = await downloadMediaMessage(rebuilt, 'buffer', {}, { reuploadRequest: sock.updateMediaMessage });
        if (!buf || !buf.length) throw new Error('וואטסאפ לא החזיר את הקובץ (ייתכן שפג תוקף הקישור).');
        row.b64 = buf.toString('base64');
        row.file_size = buf.length;
        bandwidth?.note('media_export', buf.length);
      }
      bandwidth?.note('media_export', typeof row.b64 === 'string' ? row.b64.length : 0);
      return { content: [{ type: 'text', text: JSON.stringify({ kind: row.media_kind, mimetype: row.mimetype, seconds: row.seconds, size: row.file_size, ts: row.ts, base64: row.b64 }) }] };
    }

    // 1. שליפת הודעות אחרונות
    if (name === 'get_recent_messages') {
      const count = Math.min(Number(args?.count) || 15, 1000);
      const search = args?.search?.toLowerCase();
      if (pool) {
        const params = [];
        let where = '';
        if (search) {
          params.push(`%${search}%`);
          where = `WHERE lower(m.body) LIKE $1 OR lower(coalesce(m.push_name,'')) LIKE $1 OR m.chat LIKE $1 OR coalesce(c.phone,'') LIKE $1 OR lower(coalesce(c.name,c.notify,'')) LIKE $1`;
        }
        params.push(count);
        const r = await pool.query(`${MSG_SELECT} ${where} ORDER BY m.ts DESC LIMIT $${params.length}`, params);
        return { content: [{ type: 'text', text: JSON.stringify({ isConnected, messages: r.rows.reverse().map(rowToApi) }) }] };
      }
      let filtered = messageHistory;
      if (search) {
        filtered = filtered.filter(m =>
          m.text.toLowerCase().includes(search) || m.name.toLowerCase().includes(search) || m.from.includes(search));
      }
      return {
        content: [{ type: 'text', text: JSON.stringify({ isConnected, messages: filtered.slice(-count) }) }],
      };
    }

    // 1a. היסטוריית שיחה
    if (name === 'get_chat_history') {
      if (!pool) throw new Error('אין מסד נתונים מוגדר.');
      const count = Math.min(Number(args?.count) || 100, 1000);
      const chats = await resolveChatIds(args.chat);
      if (!chats.length) return { content: [{ type: 'text', text: JSON.stringify({ chats: [], messages: [] }) }] };
      const params = [chats];
      let where = 'WHERE m.chat = ANY($1)';
      if (args.before) { params.push(args.before); where += ` AND m.ts < $${params.length}`; }
      params.push(count);
      const r = await pool.query(`${MSG_SELECT} ${where} ORDER BY m.ts DESC LIMIT $${params.length}`, params);
      return { content: [{ type: 'text', text: JSON.stringify({ chats, messages: r.rows.reverse().map(rowToApi) }) }] };
    }

    // 1b. התאמת איש קשר
    if (name === 'resolve_contact') {
      if (!pool) throw new Error('אין מסד נתונים מוגדר.');
      const q = String(args.query || '').trim();
      const digits = q.replace(/[^0-9]/g, '');
      const phoneLike = digits.length >= 7 ? (digits.startsWith('0') ? '972' + digits.slice(1) : digits) : null;
      const r = await pool.query(
        `SELECT jid,name,notify,phone,lid FROM wa_contacts WHERE jid=$1 OR lid=$1 OR phone=$2 OR lower(coalesce(name,'')) LIKE $3 OR lower(coalesce(notify,'')) LIKE $3 LIMIT 20`,
        [q, phoneLike, `%${q.toLowerCase()}%`]);
      return { content: [{ type: 'text', text: JSON.stringify(r.rows) }] };
    }

    // 2. שליחת הודעה
    if (name === 'send_whatsapp_message') {
      if (!sock || !isConnected) {
        throw new Error('וואטסאפ אינו מחובר כרגע. אנא ודא חיבור בשרת.');
      }
      const targetJid = formatToJid(args.phone);
      await sendAndLog(targetJid, { text: args.message });
      return {
        content: [{ type: 'text', text: `ההודעה נשלחה בהצלחה אל ${args.phone}!` }],
      };
    }

    // 3. רשימת לקוחות ושיחות פעילות
    if (name === 'list_active_chats') {
      if (pool) {
        const r = await pool.query(`SELECT DISTINCT ON (m.chat) m.*, c.phone AS phone, COALESCE(c.name,c.notify) AS contact_name
          FROM wa_messages m LEFT JOIN wa_contacts c ON c.jid=m.chat ORDER BY m.chat, m.ts DESC`);
        const rows = r.rows.sort((a, b) => new Date(b.ts) - new Date(a.ts)).slice(0, 200).map(x => ({
          from: x.chat, name: x.contact_name || x.push_name || '', phone: x.phone || '', lastMessage: x.body,
          lastTime: new Date(x.ts).toISOString(), lastFromMe: x.from_me }));
        return { content: [{ type: 'text', text: JSON.stringify(rows) }] };
      }
      const chatsMap = new Map();
      for (const m of messageHistory) {
        chatsMap.set(m.from, { from: m.from, name: m.name, lastMessage: m.text, lastTime: m.time });
      }
      return { content: [{ type: 'text', text: JSON.stringify(Array.from(chatsMap.values())) }] };
    }

    // 4. רשימת כל הקבוצות
    if (name === 'list_groups') {
      const groups = await getAllGroups();
      return {
        content: [{ type: 'text', text: JSON.stringify({ isConnected, groups }) }],
      };
    }

    // 5. שליחת הודעה לכל קבוצה
    if (name === 'send_group_message') {
      const groups = await getAllGroups();
      const query = String(args.group || '').trim();
      const target = query.endsWith('@g.us')
        ? groups.find(g => g.jid === query)
        : groups.find(g => g.name.toLowerCase().includes(query.toLowerCase()));

      if (!target) {
        throw new Error(`לא נמצאה קבוצה התואמת ל-"${query}".`);
      }

      await sendAndLog(target.jid, { text: args.message });
      return {
        content: [{ type: 'text', text: `ההודעה נשלחה בהצלחה לקבוצה "${target.name}"!` }],
      };
    }

    // 6. שליחת תמונה, סרטון או מסמך למספר פרטי או לקבוצה
    if (name === 'send_whatsapp_media') {
      if (!sock || !isConnected) {
        throw new Error('וואטסאפ אינו מחובר כרגע. אנא ודא חיבור בשרת.');
      }

      const { recipient, mediaType, url, base64, caption, mimetype, fileName } = args || {};
      if (!url && !base64) {
        throw new Error('חובה לספק קישור (url) או תוכן מקודד (base64).');
      }

      const target = await resolveRecipient(recipient);
      const messagePayload = buildMediaPayload({ mediaType, url, base64, caption, mimetype, fileName });

      await sendAndLog(target.jid, messagePayload);
      return {
        content: [{ type: 'text', text: `הקובץ (${mediaType}) נשלח בהצלחה אל ${target.label}!` }],
      };
    }

    // 7. שליחה מרוכזת (Bulk) עם השהיות אוטומטיות
    if (name === 'send_bulk_whatsapp') {
      if (!sock || !isConnected) {
        throw new Error('וואטסאפ אינו מחובר כרגע. אנא ודא חיבור בשרת.');
      }

      const items = Array.isArray(args?.items) ? args.items : [];
      const delayMs = Number(args?.delayMs) > 0 ? Number(args.delayMs) : 5000;

      if (items.length === 0) {
        throw new Error('רשימת הנמענים ריקה.');
      }

      const runBulk = async () => {
        const results = [];
        for (let i = 0; i < items.length; i++) {
          const item = items[i];
          try {
            const target = await resolveRecipient(item.recipient);
            if (item.message) {
              await sendAndLog(target.jid, { text: item.message });
              if (item.mediaType && item.url) {
                await sleep(1500);
              }
            }
            if (item.mediaType && item.url) {
              const payload = buildMediaPayload(item);
              await sendAndLog(target.jid, payload);
            }
            results.push({ recipient: item.recipient, status: 'sent' });
            console.log(`[BULK ${i + 1}/${items.length}] Sent to ${item.recipient}`);
          } catch (err) {
            results.push({ recipient: item.recipient, status: 'error', error: err?.message || String(err) });
            console.error(`[BULK ${i + 1}/${items.length}] Error for ${item.recipient}:`, err?.message || err);
          }
          if (i < items.length - 1) {
            await sleep(delayMs);
          }
        }
        return results;
      };

      // ברשימות מעל 8 נמענים מריצים ברקע כדי למנוע Timeout של חיבור ה-HTTP
      if (items.length > 8) {
        runBulk().catch((err) => console.error('Bulk send background error:', err));
        return {
          content: [{
            type: 'text',
            text: `השליחה המרוכזת ל-${items.length} נמענים יצאה לדרך ברקע (השהיה של ${Math.round(delayMs / 1000)} שניות בין נמען לנמען).`,
          }],
        };
      }

      const results = await runBulk();
      return {
        content: [{ type: 'text', text: JSON.stringify(results) }],
      };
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
      onsessioninitialized: (sid) => {
        streamableTransports[sid] = transport;
      },
      enableDnsRebindingProtection: false,
    });
    transport.onclose = () => {
      if (transport.sessionId) delete streamableTransports[transport.sessionId];
    };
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

  const host = req.get('host');
  const protocol = req.protocol;
  const endpointUrl = `${protocol}://${host}/mcp/messages`;

  const sseTransport = new SSEServerTransport(endpointUrl, res);
  sseTransports[sseTransport.sessionId] = sseTransport;
  sseTransport.onclose = () => {
    delete sseTransports[sseTransport.sessionId];
  };
  const server = createMcpServer();
  await server.connect(sseTransport);
}

app.post('/mcp', mcpAuth, handleMcpPost);
app.get('/mcp', mcpAuth, handleMcpGet);
app.post('/', mcpAuth, handleMcpPost);
// Public liveness probe. The keepalive ping must not need a token, and it returns
// nothing but a fixed word, so it gives nothing away.
app.get('/healthz', (req, res) => {
  res.status(200).type('text/plain').send('ok');
});

app.get('/', (req, res) => {
  if (req.headers.accept?.includes('text/event-stream')) {
    return mcpAuth(req, res, () => handleMcpGet(req, res));
  }
  res.status(200).type('text/plain').send('ok');
});

app.post('/mcp/messages', mcpAuth, async (req, res) => {
  const sessionId = req.query.sessionId;
  const transport = sseTransports[sessionId];
  if (transport) {
    await transport.handlePostMessage(req, res);
  } else {
    res.status(404).send('Session not found');
  }
});

app.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});

