const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 1e4 });

const STATS_KEY = process.env.STATS_KEY || "change-me-123"; // বদলে নিজের গোপন শব্দ দিন
app.use(express.static("public"));

const ADJ = ["নীল","হাসিখুশি","চুপচাপ","দুষ্টু","রহস্যময়","মিষ্টি","সাহসী","ঘুমন্ত"];
const ANI = [["🦊","শিয়াল"],["🐼","পান্ডা"],["🐯","বাঘ"],["🦉","পেঁচা"],["🐬","ডলফিন"],["🐧","পেঙ্গুইন"],["🦋","প্রজাপতি"],["🐰","খরগোশ"]];
const rnd = (a) => a[Math.floor(Math.random() * a.length)];
const nick = () => { const [e, n] = rnd(ANI); return `${e} ${rnd(ADJ)} ${n} ${10 + Math.floor(Math.random() * 90)}`; };
const bn = (d) => d.toLocaleString("bn-BD", { timeZone: "Asia/Dhaka" });

const stats = { visits: 0, chats: 0, messages: 0, bans: 0, since: new Date() };
const reports = [];
const bans = new Map();
const strikes = new Map();
const users = new Map();
let waiting = null;

function pair(s) {
  const u = users.get(s.id);
  if (!u) return;
  const w = waiting && waiting !== s.id && users.get(waiting);
  if (w) {
    const b = io.sockets.sockets.get(waiting);
    waiting = null;
    const room = { buf: [] };
    u.partner = b.id; w.partner = s.id; u.room = w.room = room;
    stats.chats++;
    s.emit("matched", w.name);
    b.emit("matched", u.name);
  } else {
    waiting = s.id;
    s.emit("waiting");
  }
}

function leave(s) {
  const u = users.get(s.id);
  if (!u) return;
  if (waiting === s.id) waiting = null;
  if (u.partner) {
    const p = users.get(u.partner);
    if (p) { p.partner = null; io.to(u.partner).emit("partner_left"); }
    u.partner = null;
  }
}

io.on("connection", (s) => {
  const ip = String(s.handshake.headers["x-forwarded-for"] || s.handshake.address).split(",")[0].trim();
  const until = bans.get(ip) || 0;
  if (until > Date.now()) {
    s.emit("banned", Math.ceil((until - Date.now()) / 60000));
    return s.disconnect(true);
  }
  users.set(s.id, { name: nick(), ip, partner: null, last: 0, room: null });
  stats.visits++;
  io.emit("online", users.size);

  s.on("start", () => { if (!users.get(s.id).partner) pair(s); });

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

  s.on("next", () => { leave(s); pair(s); });

  s.on("report", () => {
    const u = users.get(s.id);
    if (!u || !u.partner) return;
    const pid = u.partner;
    const p = users.get(pid);
    reports.unshift({ time: bn(new Date()), msgs: [...u.room.buf] });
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
  if (req.query.key !== STATS_KEY) return res.status(403).send("অনুমতি নেই");
  const esc = (x) => String(x).replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]));
  const list = reports.map((x) =>
    `<div style="border:1px solid #888;padding:8px;margin:8px 0"><b>${x.time}</b><br>${x.msgs.map(esc).join("<br>") || "—"}</div>`
  ).join("") || "নেই";
  res.send(`<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<body style="font-family:sans-serif;padding:16px;line-height:1.6"><h2>পরিসংখ্যান</h2>
<p>এখন অনলাইন: ${users.size}<br>মোট ভিজিট: ${stats.visits}<br>মোট চ্যাট শুরু: ${stats.chats}<br>মোট মেসেজ: ${stats.messages}<br>মোট ব্যান: ${stats.bans}<br>গণনা শুরু: ${bn(stats.since)}</p>
<h3>রিপোর্ট (সর্বশেষ ৫০)</h3>${list}</body>`);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("http://localhost:" + PORT));
