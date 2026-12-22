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

/* ---------- socket ---------- */
let pendingPairing = false;
let sockGen = 0;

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
      printQRInTerminal: false,
      browser: Browsers.ubuntu("Chrome"),
      syncFullHistory: false,
    });
    s.ev.on("creds.update", saveCreds);
    s.ev.on("connection.update", async (u) => {
      if (u.qr) {
        currentQr = u.qr;
        console.log("qr", gen);
      }
      if (u.connection === "open") {
        currentQr = null;
        console.log("open", gen, (s.user && s.user.id) || "");
      }
      if (u.connection === "close") {
        const code = u.lastDisconnect && u.lastDisconnect.error && u.lastDisconnect.error.output
          ? u.lastDisconnect.error.output.statusCode
          : null;
        const loggedOut = code === DisconnectReason.loggedOut;
        const wasRegistered = !!(s.authState && s.authState.creds && s.authState.creds.registered);
        console.log("close", JSON.stringify({ gen, code, loggedOut, wasRegistered, pendingPairing }));
        // only the live socket may clear or replace the global state
        if (sock !== s) return;
        sock = null;
        starting = null;
        if (!loggedOut && wasRegistered && !pendingPairing) {
          setTimeout(() => { if (!pendingPairing && !sock) startSocket().catch(() => {}); }, 3000);
        }
      }
      if (u.connection === "connecting") console.log("connecting", gen);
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
    state: sock && sock.ws && sock.ws.readyState === 1 ? "open" : "closed",
    me: me || "",
    registered: !!(sock && sock.authState && sock.authState.creds && sock.authState.creds.registered),
    hasQr: !!currentQr,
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
      await resetSession();
      const s = await startSocket();
      const code = await s.requestPairingCode(number);
      console.log("pair code issued", number.slice(0, 4) + "***", String(code).length);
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

  if (path === "/send" && req.method === "POST") {
    const body = await readBody(req);
    const to = String(body.to || "").replace(/\D/g, "");
    const text = String(body.text || "");
    if (!to || !text) return json(res, 400, { error: "to and text required" });
    if (!sock) return json(res, 500, { error: "session not open" });
    try {
      await sock.sendMessage(to + "@s.whatsapp.net", { text });
      return json(res, 200, { ok: true });
    } catch (e) {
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
