/*
 * Small WhatsApp bridge for Obrait phone login.
 * One Baileys session, state persisted outside the container, key-protected HTTP API.
 * Endpoints (all require the x-wa-key header except /health):
 *   GET  /health          -> { state, me, registered, hasQr, uptime }
 *   POST /pair            -> starts a socket and returns { qr, qrDataUrl } (also refreshes /qr)
 *   GET  /qr              -> current QR as PNG (image/png) or { qr, qrDataUrl }
 *   POST /send {to,text}  -> sends a text message
 */
const http = require("http");
const QRCode = require("qrcode");
const pino = require("pino");
const {
  default: makeWASocket,
  useMultiFileAuthState,
  fetchLatestBaileysVersion,
  DisconnectReason,
  Browsers,
  initAuthCreds,
  BufferJSON,
} = require("@whiskeysockets/baileys");

const KEY = process.env.WA_KEY || "";
const PORT = process.env.PORT || 10000;
const STORE = (process.env.STORE || "file").toLowerCase(); // file | turso
const log = pino({ level: "warn" });

let sock = null;
let currentQr = null;
let starting = null;
let startedAt = Date.now();

/* ---------- state store ---------- */
async function fileAuthState() {
  return useMultiFileAuthState(process.env.AUTH_DIR || "./auth");
}

async function tursoAuthState() {
  const { createClient } = require("@libsql/client");
  const db = createClient({ url: process.env.TURSO_URL, authToken: process.env.TURSO_TOKEN });
  const PREFIX = process.env.TURSO_PREFIX || "wabridge";
  await db.execute(
    `CREATE TABLE IF NOT EXISTS ${PREFIX}_kv (k TEXT PRIMARY KEY, v TEXT)`
  );
  const read = async (k) => {
    const r = await db.execute({ sql: `SELECT v FROM ${PREFIX}_kv WHERE k = ?`, args: [k] });
    if (!r.rows.length) return null;
    return JSON.parse(r.rows[0].v, BufferJSON.reviver);
  };
  const write = async (k, v) => {
    const payload = JSON.stringify(v, BufferJSON.replacer);
    await db.execute({
      sql: `INSERT INTO ${PREFIX}_kv (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`,
      args: [k, payload],
    });
  };
  const del = async (k) => db.execute({ sql: `DELETE FROM ${PREFIX}_kv WHERE k = ?`, args: [k] });

  const creds = (await read("creds")) || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(
            ids.map(async (id) => {
              let value = await read(`k:${type}:${id}`);
              if (type === "app-state-sync-key" && value) {
                value = require("@whiskeysockets/baileys").proto.Message.AppStateSyncKeyData.fromObject(value);
              }
              data[id] = value;
            })
          );
          return data;
        },
        set: async (data) => {
          const jobs = [];
          for (const type of Object.keys(data)) {
            for (const id of Object.keys(data[type])) {
              const value = data[type][id];
              jobs.push(value ? write(`k:${type}:${id}`, value) : del(`k:${type}:${id}`));
            }
          }
          await Promise.all(jobs);
        },
      },
    },
    saveCreds: () => write("creds", creds),
  };
}

async function authState() {
  return STORE === "turso" ? tursoAuthState() : fileAuthState();
}

/* ---------- inbox (persisted inbound messages) ---------- */
function tursoClient() {
  const { createClient } = require("@libsql/client");
  return createClient({ url: process.env.TURSO_URL, authToken: process.env.TURSO_TOKEN });
}
const INBOX_TABLE = (process.env.TURSO_PREFIX || "wabridge") + "_inbox";
let inboxReady = null;

async function inboxDb() {
  if (STORE !== "turso") return null;
  if (!inboxReady) {
    const db = tursoClient();
    inboxReady = db.execute(
      `CREATE TABLE IF NOT EXISTS ${INBOX_TABLE} (seq INTEGER PRIMARY KEY AUTOINCREMENT, msg_id TEXT UNIQUE, ts INTEGER, sender TEXT, text TEXT)`
    ).then(() => db).catch(() => null);
  }
  return inboxReady;
}

function messageText(m) {
  if (!m) return "";
  return (
    m.conversation ||
    (m.extendedTextMessage && m.extendedTextMessage.text) ||
    (m.imageMessage && m.imageMessage.caption) ||
    (m.videoMessage && m.videoMessage.caption) ||
    (m.audioMessage ? "[voice note]" : "") ||
    (m.documentMessage ? "[document]" : "") ||
    ""
  );
}

async function storeInbound(msgs) {
  const db = await inboxDb();
  if (!db) return;
  for (const m of msgs) {
    const key = m.key || {};
    if (key.fromMe) continue;
    const jid = key.remoteJid || "";
    if (!jid || jid === "status@broadcast") continue;
    const text = messageText(m.message);
    if (!text) continue;
    const ts = Number(m.messageTimestamp || 0) * 1000 || Date.now();
    const id = key.id || "";
    if (!id) continue;
    try {
      await db.execute({
        sql: `INSERT OR IGNORE INTO ${INBOX_TABLE} (msg_id, ts, sender, text) VALUES (?,?,?,?)`,
        args: [id, ts, jid, String(text).slice(0, 4000)],
      });
    } catch (e) {}
  }
}

/* ---------- socket ---------- */
let pendingPairing = false;
let sockGen = 0;
let connState = "closed";
let lastEnsureReset = 0;

/* Close the live socket (if any) and wait for it to be gone, then wipe credentials. */
async function resetSession() {
  const old = sock;
  sock = null;
  if (old) {
    try { old.end(undefined); } catch (e) {}
    await new Promise((r) => setTimeout(r, 800));
  }
  currentQr = null;
  if (STORE === "turso") {
    const { createClient } = require("@libsql/client");
    const db = createClient({ url: process.env.TURSO_URL, authToken: process.env.TURSO_TOKEN });
    const P = process.env.TURSO_PREFIX || "wabridge";
    await db.execute(`DELETE FROM ${P}_kv`);
  } else {
    const fs = require("fs");
    try { fs.rmSync(process.env.AUTH_DIR || "./auth", { recursive: true, force: true }); } catch (e) {}
  }
}

async function startSocket() {
  if (sock) return sock;
  if (starting) return starting;
  starting = (async () => {
    const { state, saveCreds } = await authState();
    const { version } = await fetchLatestBaileysVersion();
    const gen = ++sockGen;
    const s = makeWASocket({
      version,
      auth: state,
      logger: log,
      browser: Browsers.ubuntu("Chrome"),
      syncFullHistory: false,
    });
    s.ev.on("creds.update", saveCreds);
    s.ev.on("messages.upsert", (u) => {
      if (!u || !u.messages) return;
      storeInbound(u.messages).catch(() => {});
    });
    s.ev.on("connection.update", async (u) => {
      if (u.qr) {
        currentQr = u.qr;
        console.log("qr", gen);
      }
      if (u.connection === "open") {
        currentQr = null;
        connState = "open";
        console.log("open", gen, (s.user && s.user.id) || "");
      }
      if (u.connection === "close") {
        const code = u.lastDisconnect && u.lastDisconnect.error && u.lastDisconnect.error.output
          ? u.lastDisconnect.error.output.statusCode
          : null;
        const loggedOut = code === DisconnectReason.loggedOut;
        const wasRegistered = !!(s.authState && s.authState.creds && s.authState.creds.registered);
        console.log("close", JSON.stringify({ gen, code, loggedOut, wasRegistered, pendingPairing }));
        if (sock === s) connState = "closed";
        // only the live socket may clear or replace the global state
        if (sock !== s) return;
        sock = null;
        starting = null;
        if (!loggedOut && wasRegistered && !pendingPairing) {
          setTimeout(() => { if (!pendingPairing && !sock) startSocket().catch(() => {}); }, 3000);
        }
      }
      if (u.connection === "connecting") { connState = "connecting"; console.log("connecting", gen); }
    });
    sock = s;
    starting = null;
    return s;
  })();
  return starting;
}

function state() {
  const me = sock && sock.user ? sock.user.id.split(":")[0] : null;
  return {
    state: connState,
    me: me || "",
    registered: !!(sock && sock.authState && sock.authState.creds && sock.authState.creds.registered),
    hasQr: !!currentQr,
    sock: !!sock,
    gen: sockGen,
    pendingPairing,
    uptime: Math.round((Date.now() - startedAt) / 1000),
  };
}

/* ---------- http ---------- */
function json(res, code, body) {
  const s = JSON.stringify(body);
  res.writeHead(code, { "content-type": "application/json; charset=utf-8", "content-length": Buffer.byteLength(s) });
  res.end(s);
}

function readBody(req) {
  return new Promise((resolve) => {
    let data = "";
    req.on("data", (c) => { data += c; if (data.length > 1e6) req.destroy(); });
    req.on("end", () => {
      try { resolve(JSON.parse(data || "{}")); } catch (e) { resolve({}); }
    });
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, "http://localhost");
  const path = url.pathname.replace(/\/+$/, "") || "/";

  if (path === "/health") return json(res, 200, Object.assign({ ok: true }, state()));

  /* ---- public QR page, guarded by a random token in the path ---- */
  const qm = path.match(/^\/q\/([A-Za-z0-9_-]+)(\/.*)?$/);
  if (qm && process.env.QR_PAGE_TOKEN && qm[1] === process.env.QR_PAGE_TOKEN) {
    const sub = qm[2] || "";
    const base = "/q/" + qm[1];
    if (sub === "" || sub === "/") {
      const html = `<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>ربط واتساب - أوبرايت</title>
<style>body{margin:0;background:#101014;color:#e9e9ee;font-family:system-ui,Segoe UI,Tahoma,sans-serif;display:flex;flex-direction:column;align-items:center;justify-content:center;min-height:100vh;gap:16px}
img{width:min(78vw,420px);height:auto;background:#fff;border-radius:16px;padding:12px}
h1{font-size:20px;font-weight:600;margin:0}p{opacity:.7;margin:0;font-size:14px;text-align:center;max-width:420px;line-height:1.6}
#state{font-size:13px;opacity:.6}</style></head><body>
<h1>ربط واتساب</h1>
<img id="qr" alt="QR" src="${base}/qr.png">
<p>افتح واتساب على الموبايل ← الإعدادات ← الأجهزة المرتبطة ← ربط جهاز، وصوّر الكود ده. الكود بيتجدد لوحده، سيب الصفحة مفتوحة.</p>
<div id="state">…</div>
<script>
async function tick(){
  try{
    await fetch('${base}/ensure',{method:'POST'});
    const r = await fetch('${base}/qr.json',{cache:'no-store'});
    const j = await r.json();
    document.getElementById('state').textContent = j.state==='open' ? 'متصل ✓' : (j.hasQr ? 'الكود محدّث' : 'بيجهز…');
    if (j.hasQr) document.getElementById('qr').src = '${base}/qr.png?t=' + Date.now();
  }catch(e){ document.getElementById('state').textContent='تعذر التحديث'; }
}
tick(); setInterval(tick, 4000);
</script></body></html>`;
      res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
      return res.end(html);
    }
    if (sub === "/qr.png") {
      if (!currentQr) return json(res, 404, { error: "no qr", state: state() });
      const png = await QRCode.toBuffer(currentQr, { margin: 1, width: 512, type: "png" });
      res.writeHead(200, { "content-type": "image/png", "content-length": png.length, "cache-control": "no-store" });
      return res.end(png);
    }
    if (sub === "/qr.json") {
      return json(res, 200, { hasQr: !!currentQr, qr: currentQr || null, state: state().state, me: state().me, registered: state().registered });
    }
    if (sub === "/ensure") {
      try {
        const registered = !!(sock && sock.authState && sock.authState.creds && sock.authState.creds.registered);
        if (!sock && !registered) {
          const t = Date.now();
          if (!lastEnsureReset || t - lastEnsureReset > 45000) {
            lastEnsureReset = t;
            await resetSession();
          }
          await startSocket();
        }
      } catch (e) {}
      return json(res, 200, state());
    }
    return json(res, 404, { error: "not found" });
  }

  if (req.headers["x-wa-key"] !== KEY || !KEY) return json(res, 403, { error: "forbidden" });

  if (path === "/pair" && req.method === "POST") {
    try {
      await startSocket();
      const deadline = Date.now() + 25000;
      while (!currentQr && Date.now() < deadline) await new Promise((r) => setTimeout(r, 400));
      if (!currentQr) return json(res, 504, { error: "no qr yet", state: state() });
      const dataUrl = await QRCode.toDataURL(currentQr, { margin: 1, width: 512 });
      return json(res, 200, { qr: currentQr, qrDataUrl: dataUrl, state: state() });
    } catch (e) {
      return json(res, 500, { error: String((e && e.message) || e) });
    }
  }

  if (path === "/pair/code" && req.method === "POST") {
    const body = await readBody(req);
    const number = String(body.number || body.phone || "").replace(/\D/g, "");
    if (number.length < 8 || number.length > 15) return json(res, 400, { error: "valid number required" });
    if (pendingPairing) return json(res, 409, { error: "pairing already in progress", state: state() });
    try {
      pendingPairing = true;
      const alreadyRegistered = !!(sock && sock.authState && sock.authState.creds && sock.authState.creds.registered);
      if (!sock || alreadyRegistered) {
        await resetSession();
        await startSocket();
      }
      // wait until the socket has reached WhatsApp's pairing state (a QR is offered there)
      const deadline = Date.now() + 12000;
      while (!currentQr && Date.now() < deadline) await new Promise((r) => setTimeout(r, 250));
      if (!currentQr) {
        return json(res, 504, { error: "socket did not reach pairing state", state: state() });
      }
      const s2 = sock;
      const genAtPair = sockGen;
      // stability gate: the socket must still be alive ten seconds after reaching the pairing state
      await new Promise((r) => setTimeout(r, 10000));
      if (sock !== s2 || sockGen !== genAtPair || !currentQr) {
        console.log("pair aborted: socket not stable", JSON.stringify({ genAtPair, sockGen, hasQr: !!currentQr }));
        return json(res, 503, { error: "socket died before code request", state: state() });
      }
      const code = await s2.requestPairingCode(number);
      console.log("pair code issued", number.slice(0, 4) + "***", String(code).length, "gen", sockGen);
      return json(res, 200, { code, number, validForSeconds: 120, state: state() });
    } catch (e) {
      console.log("pair code error", String((e && e.message) || e).slice(0, 120));
      return json(res, 500, { error: String((e && e.message) || e), state: state() });
    } finally {
      pendingPairing = false;
    }
  }

  if (path === "/pair/qr" && req.method === "POST") {
    try {
      if (!(sock && sock.authState && sock.authState.creds && sock.authState.creds.registered)) await resetSession();
      await startSocket();
      const deadline = Date.now() + 25000;
      while (!currentQr && Date.now() < deadline) await new Promise((r) => setTimeout(r, 400));
      if (!currentQr) return json(res, 504, { error: "no qr yet", state: state() });
      const dataUrl = await QRCode.toDataURL(currentQr, { margin: 1, width: 512 });
      return json(res, 200, { qr: currentQr, qrDataUrl: dataUrl, validForSeconds: 60, state: state() });
    } catch (e) {
      return json(res, 500, { error: String((e && e.message) || e) });
    }
  }

  if (path === "/qr" && req.method === "GET") {
    if (!currentQr) return json(res, 404, { error: "no qr", state: state() });
    if (url.searchParams.get("format") === "json") {
      const dataUrl = await QRCode.toDataURL(currentQr, { margin: 1, width: 512 });
      return json(res, 200, { qr: currentQr, qrDataUrl: dataUrl });
    }
    const png = await QRCode.toBuffer(currentQr, { margin: 1, width: 512, type: "png" });
    res.writeHead(200, { "content-type": "image/png", "content-length": png.length });
    return res.end(png);
  }

  if (path === "/inbox" && req.method === "GET") {
    const since = Number(url.searchParams.get("since") || 0) || 0;
    const limit = Math.min(500, Math.max(1, Number(url.searchParams.get("limit") || 200) || 200));
    const db = await inboxDb();
    if (!db) return json(res, 200, { ok: true, messages: [], cursor: since, note: "inbox persistence disabled" });
    try {
      const r = await db.execute({
        sql: `SELECT seq, msg_id, ts, sender, text FROM ${INBOX_TABLE} WHERE seq > ? ORDER BY seq ASC LIMIT ?`,
        args: [since, limit],
      });
      const messages = r.rows.map((x) => ({ id: String(x.msg_id), ts: Number(x.ts), sender: String(x.sender), text: String(x.text) }));
      const cursor = messages.length ? Number(r.rows[r.rows.length - 1].seq) : since;
      return json(res, 200, { ok: true, messages, cursor });
    } catch (e) {
      return json(res, 500, { error: String((e && e.message) || e) });
    }
  }

  if (path === "/send" && req.method === "POST") {
    const body = await readBody(req);
    const to = String(body.to || "").replace(/\D/g, "");
    const text = String(body.text || "");
    if (!to || !text) return json(res, 400, { error: "to and text required" });
    try {
      if (!sock) await startSocket();
      const deadline = Date.now() + 15000;
      while (connState !== "open" && Date.now() < deadline) await new Promise((r) => setTimeout(r, 400));
      if (connState !== "open" || !sock) return json(res, 503, { error: "session not open", state: state() });
      let jid = to + "@s.whatsapp.net";
      let wa = null;
      let waErr = null;
      try {
        const hit = await sock.onWhatsApp(to);
        wa = hit && hit[0] ? { jid: hit[0].jid, exists: hit[0].exists } : hit;
        if (hit && hit[0] && hit[0].jid) jid = hit[0].jid;
      } catch (e) { waErr = String((e && e.message) || e).slice(0, 100); }
      console.log("resolve", JSON.stringify({ jid, wa, waErr }));
      try {
        await sock.sendMessage(jid, { text });
        console.log("sent", jid);
        return json(res, 200, { ok: true, jid, wa, waErr });
      } catch (e1) {
        console.log("send1 error", String((e1 && e1.message) || e1).slice(0, 120));
        if (jid !== to + "@s.whatsapp.net") {
          await sock.sendMessage(to + "@s.whatsapp.net", { text });
          console.log("sent fallback", to);
          return json(res, 200, { ok: true, jid: to + "@s.whatsapp.net", fallback: true, wa, waErr });
        }
        throw e1;
      }
    } catch (e) {
      console.log("send error", String((e && e.message) || e).slice(0, 140));
      return json(res, 500, { error: String((e && e.message) || e) });
    }
  }

  return json(res, 404, { error: "not found" });
});

server.listen(PORT, () => {
  startedAt = Date.now();
  // resume only a paired session; an unpaired one waits for /pair/code or /pair/qr
  (async () => {
    try {
      const { state: st } = await authState();
      if (st.creds && st.creds.registered) await startSocket();
      else console.log("no creds, waiting for pair");
    } catch (e) {
      console.log("boot auth error", String((e && e.message) || e));
    }
  })();
});
