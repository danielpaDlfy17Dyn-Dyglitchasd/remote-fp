const http = require("http");
const fs = require("fs");
const path = require("path");
const os = require("os");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const PUBLIC_DIR = path.join(__dirname, "public");

const MIME = {
  ".html": "text/html",
  ".js": "text/javascript",
  ".css": "text/css",
};

const PUBLIC_ROOT = path.resolve(PUBLIC_DIR);
const ROOT_DIR = path.resolve(__dirname);
// Ha a public mappa nincs feltöltve (pl. a GitHub repóban a gyökérben vannak
// a HTML-ek), ezeket a gyökérből is kiszolgáljuk.
const ROOT_FILES = new Set(["pc.html", "phone.html"]);

function sendFile(res, filePath, data) {
  const ext = path.extname(filePath).toLowerCase();
  const type = MIME[ext] || "application/octet-stream";
  res.writeHead(200, {
    "Content-Type": type + (type.startsWith("text/") ? "; charset=utf-8" : ""),
    "Cache-Control": ext === ".html" ? "no-store" : "public, max-age=300",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(data);
}

const server = http.createServer((req, res) => {
  let urlPath;
  try {
    urlPath = decodeURIComponent((req.url || "/").split("?")[0]);
  } catch (e) {
    res.writeHead(400, { "Content-Type": "text/plain; charset=utf-8" });
    return res.end("Bad request");
  }
  if (urlPath === "/" || urlPath === "") urlPath = "/pc.html";

  const rel = urlPath.replace(/^\/+/, "");
  const full = path.resolve(PUBLIC_ROOT, rel);
  // Biztonság: csak a public mappán belüli fájlok szolgálhatók ki
  if (full !== PUBLIC_ROOT && !full.startsWith(PUBLIC_ROOT + path.sep)) {
    res.writeHead(403, { "Content-Type": "text/plain; charset=utf-8" });
    return res.end("Forbidden");
  }

  fs.readFile(full, (err, data) => {
    if (!err) return sendFile(res, full, data);
    // Tartalék: a gyökérben lévő pc.html / phone.html kiszolgálása
    if (ROOT_FILES.has(rel)) {
      return fs.readFile(path.join(ROOT_DIR, rel), (err2, data2) => {
        if (err2) {
          res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
          return res.end("Not found: " + rel);
        }
        sendFile(res, rel, data2);
      });
    }
    res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Not found: " + rel);
  });
});

// maxPayload: a szoba-kép (base64) is beleférjen, de ne lehessen végtelen üzenetet küldeni
const wss = new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 });

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

// ================= ADATBÁZIS (Upstash Redis - opcionális) =================
const REDIS_URL = process.env.UPSTASH_URL || process.env.UPSTASH_REDIS_REST_URL || "";
const REDIS_TOKEN = process.env.UPSTASH_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || "";
const useRedis = !!(REDIS_URL && REDIS_TOKEN);

async function rdb(command) {
  if (!useRedis) return null;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 6000);
  try {
    const res = await fetch(REDIS_URL, {
      method: "POST",
      headers: { Authorization: "Bearer " + REDIS_TOKEN, "Content-Type": "application/json" },
      body: JSON.stringify(command),
      signal: ctrl.signal,
    });
    const data = await res.json();
    return data.result;
  } finally {
    clearTimeout(timer);
  }
}

// ================= JELSZÓ-HASH =================
// Régi (sima szöveges) jelszavakat is elfogadunk, és az első belépésnél titkosítjuk.
function hashPass(pass, salt) {
  return crypto.createHash("sha256").update(salt + ":" + pass).digest("hex");
}
function makeStoredPass(pass) {
  const salt = crypto.randomBytes(16).toString("hex");
  return "h:" + salt + ":" + hashPass(pass, salt);
}
function isHashedPass(stored) {
  return typeof stored === "string" && stored.startsWith("h:");
}
function verifyPass(stored, pass) {
  if (typeof stored !== "string" || !stored) return false;
  if (isHashedPass(stored)) {
    const parts = stored.split(":");
    if (parts.length !== 3) return false;
    return hashPass(pass, parts[1]) === parts[2];
  }
  return stored === pass; // régi, titkosítatlan formátum
}

// ================= FIÓKOK =================
const accounts = new Map();
const tokens = new Map();
const sockets = new Set(); // minden nyitott WebSocket kapcsolat

// ================= SZOBÁK =================
const MAX_ROOMS_PER_OWNER = 3;
// code -> { code, pass, type, locked, owner, adminWs, members: Map(name -> {ws, device, category}), inGame }
const rooms = new Map();

// Offline játékosnak küldött meghívások. Amikor a telefon újra bejelentkezik
// (pl. Render alvás / hálózatváltás után), azonnal megkapja.
const pendingInvites = new Map(); // name -> { roomCode, from, type, ts }
const INVITE_TTL = 5 * 60 * 1000;

function normName(v) {
  return String(v || "")
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9_]/g, "");
}

// Régi (ékezet-lecsupaszító) viselkedés a korábban létrehozott fiókokhoz
function normNameLegacy(v) {
  return String(v || "").trim().toUpperCase().replace(/[^A-Z0-9_]/g, "");
}

// Szobakód egységes tisztítása (mindenhol ugyanazt kapjuk)
function normCode(v) {
  return String(v || "").trim().toUpperCase().replace(/[^A-Z]/g, "").slice(0, 16);
}

// Csak data:image/... base64 kép mehet be (XSS / hibás adat ellen)
function isValidImage(s) {
  return typeof s === "string" &&
    /^data:image\/(jpeg|jpg|png|webp);base64,[A-Za-z0-9+/=]+$/.test(s) &&
    s.length <= 800000;
}

// Az adott kapcsolat az aktív (kamerát adó) játékos-e?
function isActiveMember(room, ws) {
  if (!room || !ws || !ws.user) return false;
  const m = room.members.get(ws.user.name);
  return !!(m && m.ws === ws && m.device === "phone" && m.category === "Játékosok");
}

// Játék leállítása + mindenki értesítése
function stopGame(room, reason) {
  if (!room || !room.inGame) return;
  room.inGame = false;
  broadcastRoom(room, "game-stopped", { reason: reason || "stopped" });
}

function clientIp(req) {
  const xf = req.headers && req.headers["x-forwarded-for"];
  if (xf) return String(xf).split(",")[0].trim();
  return (req.socket && req.socket.remoteAddress) || "";
}

function isOnline(m) {
  return !!(m.ws && m.ws.readyState === 1);
}

// Egy adott fiókhoz tartozó összes nyitott kapcsolat (PC + telefon is lehet)
function socketsOf(name) {
  const out = [];
  for (const s of sockets) {
    if (s.readyState === 1 && s.user && s.user.name === name) out.push(s);
  }
  return out;
}

function activePlayer(room) {
  for (const [name, m] of room.members) {
    if (m.device === "phone" && m.category === "Játékosok" && isOnline(m)) return name;
  }
  return null;
}

function roomState(room) {
  const members = [];
  for (const [name, m] of room.members) {
    members.push({ name, device: m.device, category: m.category, online: isOnline(m) });
  }
  return {
    code: room.code, type: room.type, locked: room.locked, inGame: room.inGame,
    autoSwitch: room.autoSwitch !== false,
    image: room.image || null,
    members, activePlayer: activePlayer(room),
  };
}

function broadcastRoom(room, type, payload) {
  for (const [, m] of room.members) {
    if (isOnline(m)) send(m.ws, { type, payload });
  }
}

// Dashboard lista küldése a tulajnak
function pushRoomList(ws) {
  if (!ws || !ws.user) return;
  const list = [];
  for (const [, r] of rooms) {
    if (r.owner === ws.user.name) {
      list.push({ code: r.code, type: r.type, locked: r.locked, members: r.members.size, pass: r.pass, image: r.image || null, autoSwitch: r.autoSwitch !== false });
    }
  }
  send(ws, { type: "my-rooms", payload: { rooms: list } });
}

function pushRoomListToOwner(room) {
  for (const ows of socketsOf(room.owner)) pushRoomList(ows);
}

// Telefon automatikus visszatétele a szobájába (örökös tagság)
function autoRejoin(ws) {
  const name = ws.user.name;
  for (const [code, r] of rooms) {
    const m = r.members.get(name);
    if (m) {
      m.ws = ws;
      ws.roomCode = code;
      send(ws, { type: "room-ok", payload: { code, type: r.type, autoSwitch: r.autoSwitch !== false } });
      broadcastRoom(r, "room-state", roomState(r));
      return true;
    }
  }
  return false;
}

// Várakozó meghívás kézbesítése bejelentkezés után
function deliverPendingInvites(ws) {
  if (!ws || !ws.user) return;
  const name = ws.user.name;
  const inv = pendingInvites.get(name);
  if (!inv) return;
  pendingInvites.delete(name);
  if (Date.now() - inv.ts > INVITE_TTL) return;
  const room = rooms.get(inv.roomCode);
  if (!room || room.locked) return;
  if (room.members.has(name)) return;
  send(ws, { type: "invite", payload: { roomCode: room.code, from: inv.from, type: room.type } });
}

// Szoba elhagyása adott connection-ből (member ws nullázás, adminWs leválasztás)
function detachFromRoom(room, ws) {
  if (room.adminWs === ws) room.adminWs = null;
  const m = room.members.get(ws.user ? ws.user.name : "");
  if (m && m.ws === ws) m.ws = null;
}

function lanAddresses() {
  const out = [];
  const ifaces = os.networkInterfaces();
  for (const name of Object.keys(ifaces)) {
    for (const iface of ifaces[name]) {
      if (iface.family === "IPv4" && !iface.internal) out.push(iface.address);
    }
  }
  return out;
}

// ================= SZOBA-MEGŐRZÉS (Upstash) =================
function roomToJSON(room) {
  const members = [];
  for (const [name, m] of room.members) {
    members.push({ name, device: m.device, category: m.category });
  }
  return JSON.stringify({
    code: room.code, pass: room.pass, type: room.type,
    autoSwitch: room.autoSwitch !== false,
    locked: room.locked, owner: room.owner, adminIp: room.adminIp || "",
    image: room.image || null,
    members,
  });
}

function persistRoom(room) {
  if (!useRedis) return;
  rdb(["SET", "room:" + room.code, roomToJSON(room)]).catch(() => {});
}

function unpersistRoom(code) {
  if (!useRedis) return;
  rdb(["DEL", "room:" + code]).catch(() => {});
}

async function loadRooms() {
  if (!useRedis) return;
  try {
    const keys = await rdb(["KEYS", "room:*"]);
    if (!Array.isArray(keys)) return;
    for (const key of keys) {
      const raw = await rdb(["GET", key]);
      if (!raw) continue;
      try {
        const r = JSON.parse(raw);
        const room = {
          code: r.code, pass: r.pass, type: r.type,
          autoSwitch: r.autoSwitch !== false,
          locked: !!r.locked, owner: r.owner,
          adminWs: null, adminIp: r.adminIp || "",
          members: new Map(),
          inGame: false,
        };
        for (const m of (r.members || [])) {
          room.members.set(m.name, { ws: null, device: m.device, category: m.category });
        }
        room.image = r.image || null;
        rooms.set(room.code, room);
      } catch (e) {}
    }
    console.log("Redis: " + rooms.size + " szoba betoltve");
  } catch (e) {}
}

wss.on("connection", (ws, req) => {
  ws.ip = clientIp(req);
  ws.user = null;
  ws.roomCode = null;
  sockets.add(ws);

  ws.on("message", async (raw) => {
    // Üzenetek sorban dolgozódnak fel: az auth (Redis) ne előzhesse meg a join-roomot.
    const prev = ws._chain || Promise.resolve();
    let release;
    ws._chain = new Promise((r) => (release = r));
    try { await prev; } catch (e) {}
    try {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }

    switch (data.type) {
      // ---------- DIAGNOSZTIKA ----------
      case "redis-status": {
        let status = { configured: useRedis, ok: false, error: "" };
        if (useRedis) {
          try {
            const res = await rdb(["PING"]);
            status.ok = res === "PONG";
            if (!status.ok) status.error = "Valasz: " + JSON.stringify(res).slice(0, 100);
          } catch (e) {
            status.error = e.message;
          }
        } else {
          status.error = "Nincs beallitva UPSTASH_URL / UPSTASH_TOKEN";
        }
        send(ws, { type: "redis-status", payload: status });
        break;
      }

      // ---------- FIÓK ----------
      case "register": {
        const name = normName(data.payload && data.payload.name);
        const pass = String((data.payload && data.payload.pass) || "");
        if (name.length < 3 || name.length > 15) {
          return send(ws, { type: "register-error", payload: "A név 3–15 karakter legyen (betű, szám, _)." });
        }
        if (pass.length < 3 || pass.length > 64) {
          return send(ws, { type: "register-error", payload: "A jelszó 3–64 karakter legyen." });
        }
        if (accounts.has(name)) {
          return send(ws, { type: "register-error", payload: "Ez a név már foglalt." });
        }
        const storedPass = makeStoredPass(pass);
        if (useRedis) {
          try {
            const existing = await rdb(["GET", "account:" + name]);
            if (existing !== null && existing !== undefined) {
              return send(ws, { type: "register-error", payload: "Ez a név már foglalt." });
            }
            await rdb(["SET", "account:" + name, storedPass]);
          } catch (e) {}
        }
        accounts.set(name, storedPass);
        const token = crypto.randomUUID();
        tokens.set(token, name);
        if (useRedis) { try { await rdb(["SET", "token:" + token, name]); } catch (e) {} }

        ws.user = { name, device: (data.payload && data.payload.device) || "pc" };
        send(ws, { type: "register-ok", payload: { name, token } });
        if (ws.user.device === "phone") autoRejoin(ws);
        else pushRoomList(ws);
        deliverPendingInvites(ws);
        break;
      }

      case "login": {
        let name = normName(data.payload && data.payload.name);
        const pass = String((data.payload && data.payload.pass) || "");
        let stored = accounts.get(name);
        if (stored === undefined && useRedis) {
          try {
            stored = await rdb(["GET", "account:" + name]);
            if (stored) accounts.set(name, stored);
          } catch (e) {}
        }
        // Régi fiók ékezet-lecsupaszított névvel (pl. BÉLA -> BLA)
        if (!stored) {
          const legacy = normNameLegacy(data.payload && data.payload.name);
          if (legacy && legacy !== name) {
            let legacyStored = accounts.get(legacy);
            if (legacyStored === undefined && useRedis) {
              try {
                legacyStored = await rdb(["GET", "account:" + legacy]);
                if (legacyStored) accounts.set(legacy, legacyStored);
              } catch (e) {}
            }
            if (legacyStored) { name = legacy; stored = legacyStored; }
          }
        }
        if (!verifyPass(stored, pass)) {
          return send(ws, { type: "login-error", payload: "Hibás név vagy jelszó." });
        }
        // Régi, titkosítatlan jelszó -> áttitkosítás
        if (stored && !isHashedPass(stored)) {
          const upgraded = makeStoredPass(pass);
          accounts.set(name, upgraded);
          if (useRedis) { try { await rdb(["SET", "account:" + name, upgraded]); } catch (e) {} }
        }
        const token = crypto.randomUUID();
        tokens.set(token, name);
        if (useRedis) { try { await rdb(["SET", "token:" + token, name]); } catch (e) {} }

        ws.user = { name, device: (data.payload && data.payload.device) || "pc" };
        send(ws, { type: "login-ok", payload: { name, token } });
        if (ws.user.device === "phone") autoRejoin(ws);
        else pushRoomList(ws);
        deliverPendingInvites(ws);
        break;
      }

      case "auth-token": {
        const token = String((data.payload && data.payload.token) || "");
        let name = tokens.get(token);
        if (!name && useRedis) {
          try {
            name = await rdb(["GET", "token:" + token]);
            if (name) tokens.set(token, name);
          } catch (e) {}
        }
        if (!name) {
          return send(ws, { type: "auth-error" });
        }

        ws.user = { name, device: (data.payload && data.payload.device) || "pc" };
        send(ws, { type: "auth-ok", payload: { name } });
        if (ws.user.device === "phone") autoRejoin(ws);
        else pushRoomList(ws);
        deliverPendingInvites(ws);
        break;
      }

      // ---------- SZOBÁK ----------
      case "create-room": {
        if (!ws.user) return send(ws, { type: "room-error", payload: "Előbb jelentkezz be." });
        const code = normCode(data.payload && data.payload.code);
        const pass = String((data.payload && data.payload.pass) || "");
        const typeRaw = data.payload && data.payload.type;
        const type = typeRaw === "lan" || typeRaw === "net" ? typeRaw : "auto";
        const autoSwitch = data.payload && data.payload.autoSwitch === false ? false : true;
        if (code.length < 5) {
          return send(ws, { type: "room-error", payload: "A kód min. 5 betű legyen (angol abc)." });
        }
        if (code.length > 16) {
          return send(ws, { type: "room-error", payload: "A kód legfeljebb 16 betű lehet." });
        }
        if (!/^[0-9]{3,}$/.test(pass)) {
          return send(ws, { type: "room-error", payload: "A jelszó min. 3 szám legyen, csak számok." });
        }
        if (pass.length > 32) {
          return send(ws, { type: "room-error", payload: "A jelszó legfeljebb 32 szám lehet." });
        }
        if (rooms.has(code)) {
          return send(ws, { type: "room-error", payload: "Ez a kód már foglalt, válassz másikat." });
        }
        let count = 0;
        for (const [, r] of rooms) if (r.owner === ws.user.name) count++;
        if (count >= MAX_ROOMS_PER_OWNER) {
          return send(ws, { type: "room-error", payload: "Max " + MAX_ROOMS_PER_OWNER + " szoba lehet egyszerre. Törölj egyet." });
        }
        const room = {
          code, pass, type,
          autoSwitch,
          locked: false,
          owner: ws.user.name,
          adminWs: ws,
          adminIp: ws.ip,
          members: new Map(),
          inGame: false,
        };
        room.members.set(ws.user.name, { ws, device: ws.user.device, category: "Játékosok" });
        rooms.set(code, room);
        persistRoom(room);
        ws.roomCode = code;
        send(ws, { type: "room-created", payload: { code, type, autoSwitch } });
        broadcastRoom(room, "room-state", roomState(room));
        pushRoomList(ws);
        break;
      }

      // Tulaj belép a saját szobájába (dashboardról)
      case "enter-room": {
        if (!ws.user) return;
        const code = normCode(data.payload && data.payload.code);
        const room = rooms.get(code);
        if (!room || room.owner !== ws.user.name) {
          return send(ws, { type: "room-error", payload: "Ez nem a te szobád." });
        }
        // ha eddig máshol voltunk, leválunk
        if (ws.roomCode && ws.roomCode !== code) {
          const old = rooms.get(ws.roomCode);
          if (old) {
            if (old.inGame && (old.adminWs === ws || isActiveMember(old, ws))) stopGame(old, "left");
            detachFromRoom(old, ws);
            broadcastRoom(old, "room-state", roomState(old));
          }
        }
        room.adminWs = ws;
        const m = room.members.get(ws.user.name);
        if (m) m.ws = ws;
        else room.members.set(ws.user.name, { ws, device: ws.user.device, category: "Játékosok" });
        ws.roomCode = code;
        send(ws, { type: "room-ok", payload: { code, type: room.type, autoSwitch: room.autoSwitch !== false } });
        broadcastRoom(room, "room-state", roomState(room));
        break;
      }

      // Vissza a dashboardra (szoba megmarad); a nem-tulaj tag ténylegesen kilép
      case "leave-room": {
        if (!ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (room) {
          const wasActive = isActiveMember(room, ws);
          const wasAdmin = room.adminWs === ws;
          if (room.inGame && (wasActive || wasAdmin)) stopGame(room, "left");
          if (room.owner === ws.user.name) {
            // tulaj: csak leválik, a szoba megmarad a dashboardon
            detachFromRoom(room, ws);
          } else {
            // tag: tényleges kilépés (tagság megszűnik)
            room.members.delete(ws.user.name);
            persistRoom(room);
            broadcastRoom(room, "room-state", roomState(room));
            pushRoomListToOwner(room);
          }
        }
        ws.roomCode = null;
        if (ws.user.device === "pc") pushRoomList(ws);
        break;
      }

      // Szoba zárolása (csak tulaj)
      case "lock-room": {
        if (!ws.user) return;
        const code = normCode(data.payload && data.payload.code);
        const room = rooms.get(code);
        if (!room || room.owner !== ws.user.name) return;
        room.locked = !!(data.payload && data.payload.locked);
        persistRoom(room);
        broadcastRoom(room, "room-state", roomState(room));
        pushRoomListToOwner(room);
        break;
      }

      // Automatikus hálózatváltás ki/be (csak tulaj)
      case "set-auto-switch": {
        if (!ws.user) return;
        const code = ws.roomCode || normCode(data.payload && data.payload.code);
        const room = rooms.get(code);
        if (!room || room.owner !== ws.user.name) return;
        room.autoSwitch = !!(data.payload && data.payload.enabled);
        persistRoom(room);
        broadcastRoom(room, "room-state", roomState(room));
        pushRoomListToOwner(room);
        break;
      }

      // Szoba kép feltöltése (csak tulaj)
      case "set-room-image": {
        if (!ws.user) return;
        const code = normCode(data.payload && data.payload.code);
        const room = rooms.get(code);
        if (!room || room.owner !== ws.user.name) {
          return send(ws, { type: "edit-error", payload: "Ez nem a te szobád." });
        }
        const image = data.payload && data.payload.image;
        if (image === null || image === undefined || image === "") {
          room.image = null;
        } else if (!isValidImage(image)) {
          return send(ws, { type: "edit-error", payload: "Érvénytelen kép." });
        } else {
          room.image = image;
        }
        persistRoom(room);
        broadcastRoom(room, "room-state", roomState(room));
        pushRoomListToOwner(room);
        break;
      }

      // Szoba szerkesztése: átnevezés + jelszó csere (csak tulaj)
      case "edit-room": {
        if (!ws.user) return;
        const code = normCode(data.payload && data.payload.code);
        const room = rooms.get(code);
        if (!room || room.owner !== ws.user.name) {
          return send(ws, { type: "edit-error", payload: "Ez nem a te szobád." });
        }
        const newCode = normCode(data.payload && data.payload.newCode);
        const newPass = String((data.payload && data.payload.newPass) || "");
        if (newCode.length < 5) {
          return send(ws, { type: "edit-error", payload: "A kód min. 5 betű legyen (angol abc)." });
        }
        if (newCode.length > 16) {
          return send(ws, { type: "edit-error", payload: "A kód legfeljebb 16 betű lehet." });
        }
        if (!/^[0-9]{3,}$/.test(newPass)) {
          return send(ws, { type: "edit-error", payload: "A jelszó min. 3 szám legyen, csak számok." });
        }
        if (newPass.length > 32) {
          return send(ws, { type: "edit-error", payload: "A jelszó legfeljebb 32 szám lehet." });
        }
        if (newCode !== code) {
          if (rooms.has(newCode)) {
            return send(ws, { type: "edit-error", payload: "Ez a kód már foglalt, válassz másikat." });
          }
          rooms.delete(code);
          room.code = newCode;
          rooms.set(newCode, room);
          for (const [, inv] of pendingInvites) {
            if (inv.roomCode === code) inv.roomCode = newCode;
          }
          for (const [, m] of room.members) {
            if (m.ws && m.ws.roomCode === code) m.ws.roomCode = newCode;
          }
          broadcastRoom(room, "room-renamed", { oldCode: code, newCode });
          unpersistRoom(code);
        }
        room.pass = newPass;
        persistRoom(room);
        send(ws, { type: "room-edited", payload: { code: room.code } });
        pushRoomListToOwner(room);
        break;
      }

      // Szoba törlése (csak tulaj)
      case "delete-room": {
        if (!ws.user) return;
        const code = normCode(data.payload && data.payload.code);
        const room = rooms.get(code);
        if (!room || room.owner !== ws.user.name) return;
        for (const [, m] of room.members) {
          if (m.ws) {
            if (m.ws !== ws) send(m.ws, { type: "room-deleted" });
            m.ws.roomCode = null;
          }
        }
        room.inGame = false;
        if (ws.roomCode === code) ws.roomCode = null;
        rooms.delete(code);
        unpersistRoom(code);
        for (const [n, inv] of pendingInvites) {
          if (inv.roomCode === code) pendingInvites.delete(n);
        }
        pushRoomList(ws);
        break;
      }

      case "join-room": {
        if (!ws.user) return send(ws, { type: "room-error", payload: "Előbb jelentkezz be." });
        const code = normCode(data.payload && data.payload.code);
        const pass = String((data.payload && data.payload.pass) || "");
        const room = rooms.get(code);
        if (!room) return send(ws, { type: "room-error", payload: "Nincs ilyen szoba." });
        if (room.locked) return send(ws, { type: "room-error", payload: "A szoba zárva van." });
        if (room.pass && room.pass !== pass) return send(ws, { type: "room-error", payload: "Hibás jelszó." });

        // ha máshol voltunk, átmozgatunk (és ha ott épp játék ment, leállítjuk)
        if (ws.roomCode && ws.roomCode !== code) {
          const old = rooms.get(ws.roomCode);
          if (old) {
            if (old.inGame && isActiveMember(old, ws)) stopGame(old, "left");
            old.members.delete(ws.user.name);
            persistRoom(old);
            broadcastRoom(old, "room-state", roomState(old));
            pushRoomListToOwner(old);
          }
        }

        const existing = room.members.get(ws.user.name);
        let category = "Nézők";
        if (ws.user.device === "phone") {
          const active = activePlayer(room);
          if (!active || active === ws.user.name) category = "Játékosok";
        } else if (existing) {
          category = existing.category;
        }
        room.members.set(ws.user.name, { ws, device: ws.user.device, category });
        persistRoom(room);
        ws.roomCode = code;
        send(ws, { type: "room-ok", payload: { code, type: room.type, autoSwitch: room.autoSwitch !== false } });
        broadcastRoom(room, "room-state", roomState(room));
        if (room.inGame) send(ws, { type: "game-started", payload: { activePlayer: activePlayer(room), autoSwitch: room.autoSwitch !== false } });
        pushRoomListToOwner(room);
        break;
      }

      // Meghívás (csak admin)
      case "invite": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room || room.adminWs !== ws) return send(ws, { type: "invite-error", payload: "Csak a szoba adminja hívhat meg." });
        if (room.locked) return send(ws, { type: "invite-error", payload: "A szoba zárva van." });
        const targetName = normName(data.payload && data.payload.name);
        if (!targetName) return send(ws, { type: "invite-error", payload: "Adj meg nevet." });
        if (room.members.has(targetName)) {
          return send(ws, { type: "invite-error", payload: "Ez a játékos már a szobában van." });
        }
        const targets = socketsOf(targetName);
        if (!targets.length) {
          // A játékos most nincs online (pl. a telefon kapcsolata épp újraindul).
          // Eltesszük, és amint bejelentkezik, megkapja.
          pendingInvites.set(targetName, {
            roomCode: room.code, from: ws.user.name, type: room.type, ts: Date.now(),
          });
          return send(ws, { type: "invite-sent", payload: { name: targetName, queued: true } });
        }
        for (const tw of targets) {
          send(tw, { type: "invite", payload: { roomCode: room.code, from: ws.user.name, type: room.type } });
        }
        send(ws, { type: "invite-sent", payload: { name: targetName } });
        break;
      }

      // Meghívás elfogadása
      case "invite-accept": {
        if (!ws.user) return;
        const code = normCode(data.payload && data.payload.roomCode);
        const room = rooms.get(code);
        if (!room) return send(ws, { type: "room-error", payload: "A szoba már nem létezik." });
        if (room.locked) return send(ws, { type: "room-error", payload: "A szoba zárva van." });

        // Ha egy másik szobában voltunk, onnan kilépünk
        if (ws.roomCode && ws.roomCode !== code) {
          const old = rooms.get(ws.roomCode);
          if (old) {
            if (old.inGame && isActiveMember(old, ws)) stopGame(old, "left");
            old.members.delete(ws.user.name);
            persistRoom(old);
            broadcastRoom(old, "room-state", roomState(old));
            pushRoomListToOwner(old);
          }
        }

        const existing = room.members.get(ws.user.name);
        if (existing) {
          existing.ws = ws;
          ws.roomCode = code;
          send(ws, { type: "room-ok", payload: { code, type: room.type, autoSwitch: room.autoSwitch !== false } });
          broadcastRoom(room, "room-state", roomState(room));
          if (room.inGame) send(ws, { type: "game-started", payload: { activePlayer: activePlayer(room), autoSwitch: room.autoSwitch !== false } });
          return;
        }
        let category = "Nézők";
        if (ws.user.device === "phone" && !activePlayer(room)) category = "Játékosok";
        room.members.set(ws.user.name, { ws, device: ws.user.device, category });
        persistRoom(room);
        ws.roomCode = code;
        send(ws, { type: "room-ok", payload: { code, type: room.type, autoSwitch: room.autoSwitch !== false } });
        broadcastRoom(room, "room-state", roomState(room));
        if (room.inGame) send(ws, { type: "game-started", payload: { activePlayer: activePlayer(room), autoSwitch: room.autoSwitch !== false } });
        pushRoomListToOwner(room);
        break;
      }

      // Kategória váltás (csak admin)
      case "move-member": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room || room.adminWs !== ws) return;
        const name = normName(data.payload && data.payload.name);
        const category = (data.payload && data.payload.category) === "Nézők" ? "Nézők" : "Játékosok";
        const m = room.members.get(name);
        if (!m) return;
        const wasActive = m.device === "phone" && m.category === "Játékosok";
        m.category = category;
        if (room.inGame && wasActive && category !== "Játékosok") stopGame(room, "moved");
        persistRoom(room);
        broadcastRoom(room, "room-state", roomState(room));
        break;
      }

      // Kick (csak admin)
      case "kick": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room || room.adminWs !== ws) return send(ws, { type: "invite-error", payload: "Csak a szoba adminja rúghat ki." });
        const name = normName(data.payload && data.payload.name);
        const m = room.members.get(name);
        if (!m) return send(ws, { type: "invite-error", payload: "Nincs ilyen tag a szobában." });
        if (name === ws.user.name) return send(ws, { type: "invite-error", payload: "Magadat nem rúghatod ki." });
        const wasActive = m.device === "phone" && m.category === "Játékosok";
        if (m.ws) {
          send(m.ws, { type: "kicked" });
          m.ws.roomCode = null;
        }
        room.members.delete(name);
        if (room.inGame && wasActive) stopGame(room, "kicked");
        persistRoom(room);
        broadcastRoom(room, "room-state", roomState(room));
        pushRoomListToOwner(room);
        break;
      }

      // Játék indítás (csak admin)
      case "start-game": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room || room.adminWs !== ws) return;
        const active = activePlayer(room);
        if (!active) return send(ws, { type: "room-error", payload: "Nincs elérhető játékos a szobában." });
        room.inGame = true;
        broadcastRoom(room, "game-started", { activePlayer: active, autoSwitch: room.autoSwitch !== false });
        break;
      }

      // Játék leállítása (az admin vagy az aktív játékos kérheti)
      case "stop-game": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room) return;
        if (room.adminWs !== ws && !isActiveMember(room, ws)) return;
        stopGame(room, "stopped");
        break;
      }

      // ---------- WEBRTC JELZÉS ----------
      case "signal": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room) return;
        const active = activePlayer(room);
        let target = null;
        if (room.adminWs === ws) {
          target = active ? room.members.get(active) : null;
          if (target) target = target.ws;
        } else if (active && ws.user.name === active) {
          target = room.adminWs;
        }
        if (target && target !== ws) send(target, { type: "signal", payload: data.payload });
        break;
      }

      // Parancs: admin -> aktív telefon
      case "command": {
        if (!ws.user || !ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room || room.adminWs !== ws) return;
        const active = activePlayer(room);
        if (active) {
          const m = room.members.get(active);
          send(m.ws, { type: "command", payload: data.payload });
        }
        break;
      }
    }
    } finally { release(); }
  });

  ws.on("close", () => {
    sockets.delete(ws);
    // Leválás minden szobáról (a szobák megmaradnak!)
    for (const [, room] of rooms) {
      let touched = false;
      const wasAdmin = room.adminWs === ws;
      const member = ws.user ? room.members.get(ws.user.name) : null;
      const wasActive = !!(member && member.ws === ws && member.device === "phone" && member.category === "Játékosok");

      if (wasAdmin) {
        room.adminWs = null;
        touched = true;
      }
      if (member && member.ws === ws) {
        member.ws = null;
        touched = true;
      }
      if (room.inGame && (wasAdmin || wasActive)) {
        stopGame(room, wasAdmin ? "admin-left" : "player-left");
      }
      if (touched) {
        broadcastRoom(room, "room-state", roomState(room));
        pushRoomListToOwner(room);
      }
    }
    ws.roomCode = null;
  });
});

loadRooms();

server.listen(PORT, () => {
  console.log("==========================================");
  console.log("  Interaktív App - szerver fut");
  console.log("==========================================");
  console.log("");
  console.log("  A GEPro megnyitasa:  http://localhost:" + PORT);
  console.log("");
  console.log("  A TELEFONon (ugyanaz a wifi):");
  for (const ip of lanAddresses()) {
    console.log("    http://" + ip + ":" + PORT + "/phone.html");
  }
  console.log("==========================================");
});
