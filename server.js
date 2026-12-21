const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 1e4 });

app.use(express.static("public"));

let waiting = null;
const partner = new Map();
const lastMsg = new Map();

function pair(a) {
  if (waiting && waiting !== a.id && io.sockets.sockets.get(waiting)) {
    const b = io.sockets.sockets.get(waiting);
    waiting = null;
    partner.set(a.id, b.id);
    partner.set(b.id, a.id);
    a.emit("matched");
    b.emit("matched");
  } else {
    waiting = a.id;
    a.emit("waiting");
  }
}

function leave(s) {
  if (waiting === s.id) waiting = null;
  const pid = partner.get(s.id);
  if (pid) {
    partner.delete(s.id);
    partner.delete(pid);
    const p = io.sockets.sockets.get(pid);
    if (p) p.emit("partner_left");
  }
}

io.on("connection", (socket) => {
  io.emit("online", io.engine.clientsCount);
  pair(socket);

  socket.on("message", (text) => {
    const pid = partner.get(socket.id);
    if (!pid || typeof text !== "string") return;
    const now = Date.now();
    if (now - (lastMsg.get(socket.id) || 0) < 500) return;
    lastMsg.set(socket.id, now);
    const clean = text.trim().slice(0, 500);
    if (clean) io.to(pid).emit("message", clean);
  });

  socket.on("typing", () => {
    const pid = partner.get(socket.id);
    if (pid) io.to(pid).emit("typing");
  });

  socket.on("next", () => { leave(socket); pair(socket); });

  socket.on("report", () => {
    const pid = partner.get(socket.id);
    if (pid) console.log("REPORT:", pid, "by", socket.id);
    leave(socket); pair(socket);
  });

  socket.on("disconnect", () => {
    leave(socket);
    lastMsg.delete(socket.id);
    io.emit("online", io.engine.clientsCount);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("http://localhost:" + PORT));
