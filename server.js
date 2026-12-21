const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 1e4 });

const STATS_KEY = process.env.STATS_KEY || "change-me-912061"; // replace with your own secret word
app.use(express.static("public"));

const time = (d) => d.toLocaleString("en-GB", { timeZone: "Asia/Dhaka" });
const stats = { visits: 0, chats: 0, messages: 0, bans: 0, since: new Date() };
const reports = [];
const bans = new Map();
const strikes = new Map();
const users = new Map();
let queue = [];

const ok = (a, b) =>
  (a.want === "any" || a.want === b.gender) && (b.want === "any" || b.want === a.gender);

function pair(s) {
  const u = users.get(s.id);
  if (!u) return;
  queue = queue.filter((id) => id !== s.id && users.has(id));
  const i = queue.findIndex((id) => ok(u, users.get(id)));
  if (i >= 0) {
    const id = queue.splice(i, 1)[0];
    const w = users.get(id);
    const room = { buf: [] };
    u.partner = id; w.partner = s.id; u.room = w.room = room;
    stats.chats++;
    s.emit("matched", { name: w.name, gender: w.gender });
    io.to(id).emit("matched", { name: u.name, gender: u.gender });
  } else {
    queue.push(s.id);
    s.emit("waiting");
  }
}

function leave(s) {
  queue = queue.filter((id) => id !== s.id);
  const u = users.get(s.id);
  if (!u || !u.partner) return;
  const p = users.get(u.partner);
  if (p) { p.partner = null; io.to(u.partner).emit("partner_left"); }
  u.partner = null;
}

io.on("connection", (s) => {
  const ip = String(s.handshake.headers["x-forwarded-for"] || s.handshake.address).split(",")[0].trim();
  const until = bans.get(ip) || 0;
  if (until > Date.now()) {
    s.emit("banned", Math.ceil((until - Date.now()) / 60000));
    return s.disconnect(true);
  }
  users.set(s.id, { name: "", gender: "other", want: "any", started: false, ip, partner: null, last: 0, room: null });
  stats.visits++;
  io.emit("online", users.size);

  s.on("start", (p) => {
    const u = users.get(s.id);
    if (!u || u.partner) return;
    p = p || {};
    u.name = String(p.name || "").trim().slice(0, 20) || "Stranger";
    u.gender = ["male", "female", "other"].includes(p.gender) ? p.gender : "other";
    u.want = ["any", "male", "female"].includes(p.want) ? p.want : "any";
    u.started = true;
    pair(s);
  });

  s.on("message", (t) => {
    const u = users.get(s.id);
    if (!u || !u.partner || typeof t !== "string") return;
    const n = Date.now();
    if (n - u.last < 500) return;
    u.last = n;
    const c = t.trim().slice(0, 500);
    if (!c) return;
    stats.messages++;
    u.room.buf.push(u.name + ": " + c);
    if (u.room.buf.length > 10) u.room.buf.shift();
    io.to(u.partner).emit("message", c);
  });

  s.on("typing", () => {
    const u = users.get(s.id);
    if (u && u.partner) io.to(u.partner).emit("typing");
  });

  s.on("next", () => {
    const u = users.get(s.id);
    if (!u || !u.started) return;
    leave(s); pair(s);
  });

  s.on("report", () => {
    const u = users.get(s.id);
    if (!u || !u.partner) return;
    const pid = u.partner;
    const p = users.get(pid);
    reports.unshift({ time: time(new Date()), msgs: [...u.room.buf] });
    if (reports.length > 50) reports.pop();
    leave(s);
    if (p) {
      const k = (strikes.get(p.ip) || 0) + 1;
      strikes.set(p.ip, k);
      if (k >= 3) {
        bans.set(p.ip, Date.now() + 36e5);
        strikes.set(p.ip, 0);
        stats.bans++;
        const ps = io.sockets.sockets.get(pid);
        if (ps) { ps.emit("banned", 60); ps.disconnect(true); }
      }
    }
    pair(s);
  });

  s.on("disconnect", () => {
    leave(s);
    users.delete(s.id);
    io.emit("online", users.size);
  });
});

app.get("/stats", (req, res) => {
  if (req.query.key !== STATS_KEY) return res.status(403).send("Not allowed");
  const esc = (x) => String(x).replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]));
  const list = reports.map((x) =>
    `<div style="border:1px solid #888;padding:8px;margin:8px 0"><b>${x.time}</b><br>${x.msgs.map(esc).join("<br>") || "-"}</div>`
  ).join("") || "None";
  res.send(`<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<body style="font-family:sans-serif;padding:16px;line-height:1.6"><h2>Stats</h2>
<p>Online now: ${users.size}<br>Total visits: ${stats.visits}<br>Chats started: ${stats.chats}<br>Messages sent: ${stats.messages}<br>Bans: ${stats.bans}<br>Counting since: ${time(stats.since)}</p>
<h3>Reports (last 50)</h3>${list}</body>`);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("http://localhost:" + PORT));
