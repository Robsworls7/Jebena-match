// Hello Stranger: tiny matchmaking + signaling server.
// It never touches video. It only pairs people and passes connection info between them.

const express = require("express");
const http = require("http");
const fs = require("fs");
const path = require("path");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const REPORTS_TO_BLOCK = 3; // a person reported this many times gets blocked until the server restarts

app.use(express.static(path.join(__dirname, "public")));

// ---- TURN relay (helps people on strict networks connect) -------------------
// Set TURN_USERNAME and TURN_PASSWORD in your host's environment settings
// (copy them from your Metered dashboard). TURN_HOST is optional.
// If they are missing, the app still works with free STUN servers only.
const TURN_USERNAME = process.env.TURN_USERNAME;
const TURN_PASSWORD = process.env.TURN_PASSWORD;
const TURN_HOST = process.env.TURN_HOST || "global.relay.metered.ca";
// Optional alternative: a web address that returns a ready-made list of servers.
const TURN_CREDENTIALS_URL = process.env.TURN_CREDENTIALS_URL;

const STUN_ONLY = [
  { urls: "stun:stun.l.google.com:19302" },
  { urls: "stun:stun1.l.google.com:19302" },
];
let iceCache = { at: 0, servers: STUN_ONLY };

function fixedTurnServers() {
  const auth = { username: TURN_USERNAME, credential: TURN_PASSWORD };
  return [
    { urls: `turn:${TURN_HOST}:80`, ...auth },
    { urls: `turn:${TURN_HOST}:80?transport=tcp`, ...auth },
    { urls: `turn:${TURN_HOST}:443`, ...auth },
    { urls: `turns:${TURN_HOST}:443?transport=tcp`, ...auth },
  ];
}

app.get("/ice", async (req, res) => {
  res.set("Cache-Control", "no-store");
  if (TURN_USERNAME && TURN_PASSWORD) return res.json([...STUN_ONLY, ...fixedTurnServers()]);
  if (!TURN_CREDENTIALS_URL) return res.json(STUN_ONLY);
  if (Date.now() - iceCache.at < 10 * 60 * 1000) return res.json(iceCache.servers);
  try {
    const r = await fetch(TURN_CREDENTIALS_URL);
    if (!r.ok) throw new Error("status " + r.status);
    const turn = await r.json();
    iceCache = { at: Date.now(), servers: [...STUN_ONLY, ...turn] };
    res.json(iceCache.servers);
  } catch (e) {
    console.error("Could not fetch TURN credentials:", e.message);
    res.json(STUN_ONLY);
  }
});
// -----------------------------------------------------------------------------

const waiting = [];             // socket ids waiting for a partner
const partners = new Map();     // socket id -> partner socket id
const lastPartner = new Map();  // socket id -> who they were paired with last
const reportCounts = new Map(); // ip address -> number of reports

function ipOf(socket) {
  const h = socket.handshake.headers;
  return (
    h["cf-connecting-ip"] ||
    (h["x-forwarded-for"] || "").split(",")[0].trim() ||
    socket.handshake.address
  );
}

function isBlocked(socket) {
  return (reportCounts.get(ipOf(socket)) || 0) >= REPORTS_TO_BLOCK;
}

function removeFromQueue(id) {
  const i = waiting.indexOf(id);
  if (i !== -1) waiting.splice(i, 1);
}

// Pick someone new if possible. Only re-pair with the previous partner when
// nobody else is waiting.
function findMatch(socket) {
  const last = lastPartner.get(socket.id);
  let fallbackIndex = -1;
  for (let i = 0; i < waiting.length; i++) {
    const other = io.sockets.sockets.get(waiting[i]);
    if (!other || other.id === socket.id) continue;
    if (other.id === last) {
      if (fallbackIndex === -1) fallbackIndex = i;
      continue;
    }
    waiting.splice(i, 1);
    return other;
  }
  if (fallbackIndex !== -1) {
    const [id] = waiting.splice(fallbackIndex, 1);
    return io.sockets.sockets.get(id) || null;
  }
  return null;
}

function unpair(socket) {
  const pid = partners.get(socket.id);
  if (!pid) return;
  partners.delete(socket.id);
  partners.delete(pid);
  const partner = io.sockets.sockets.get(pid);
  if (partner) partner.emit("partner-left");
}

function broadcastCount() {
  io.emit("online", io.engine.clientsCount);
}

io.on("connection", (socket) => {
  broadcastCount();

  socket.on("ready", () => {
    if (isBlocked(socket)) return socket.emit("blocked");
    unpair(socket);
    removeFromQueue(socket.id);

    const other = findMatch(socket);
    if (other) {
      partners.set(socket.id, other.id);
      partners.set(other.id, socket.id);
      lastPartner.set(socket.id, other.id);
      lastPartner.set(other.id, socket.id);
      other.emit("matched", { initiator: false });
      socket.emit("matched", { initiator: true });
    } else {
      waiting.push(socket.id);
      socket.emit("waiting");
    }
  });

  // Pass connection details (offer, answer, ICE candidates) to the partner.
  socket.on("signal", (data) => {
    const pid = partners.get(socket.id);
    if (pid) io.to(pid).emit("signal", data);
  });

  socket.on("chat", (text) => {
    const pid = partners.get(socket.id);
    if (!pid || typeof text !== "string") return;
    const clean = text.trim().slice(0, 500);
    if (clean) io.to(pid).emit("chat", clean);
  });

  socket.on("report", () => {
    const pid = partners.get(socket.id);
    const partner = pid && io.sockets.sockets.get(pid);
    if (!partner) return;
    const ip = ipOf(partner);
    reportCounts.set(ip, (reportCounts.get(ip) || 0) + 1);
    fs.appendFile(
      path.join(__dirname, "reports.log"),
      `${new Date().toISOString()} reported ${ip} (total ${reportCounts.get(ip)})\n`,
      () => {}
    );
  });

  socket.on("leave", () => {
    unpair(socket);
    removeFromQueue(socket.id);
  });

  socket.on("disconnect", () => {
    unpair(socket);
    removeFromQueue(socket.id);
    lastPartner.delete(socket.id);
    broadcastCount();
  });
});

server.listen(PORT, () => {
  console.log(`Hello Stranger is running at http://localhost:${PORT}`);
});
