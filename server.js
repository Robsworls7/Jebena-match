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

const waiting = [];             // socket ids waiting for a partner
const partners = new Map();     // socket id -> partner socket id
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

function findMatch(socket) {
  while (waiting.length) {
    const id = waiting.shift();
    const other = io.sockets.sockets.get(id);
    if (other && other.id !== socket.id) return other;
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
    broadcastCount();
  });
});

server.listen(PORT, () => {
  console.log(`Hello Stranger is running at http://localhost:${PORT}`);
});
