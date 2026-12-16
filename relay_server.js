// Platformer relay server.
// The host and every player connect OUT to this server, which just passes their packets along.
// Run:  npm install   then   node relay_server.js      (listens on TCP port 7778, or $PORT)

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "7778", 10);
const MAX_ROOMS = 200;
const HEADER = 6;                       // 4 bytes target/sender id, 1 byte mode, 1 byte channel
const LETTERS = "ABCDEFGHJKLMNPQRSTUVWXYZ";   // no I or O, so codes are easy to read out

const rooms = new Map();                // code -> { host, clients: Map(id -> ws), max }

// A plain web page too, so hosts like Render can check the server is alive (and you can wake it from a browser)
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end(`Platformer relay is running. Open rooms: ${rooms.size}\n`);
});
const wss = new WebSocketServer({ server, maxPayload: 8 * 1024 * 1024, perMessageDeflate: false });
server.listen(PORT, () => console.log(`Relay listening on port ${PORT}`));

function newCode() {
  for (let tries = 0; tries < 50; tries++) {
    let code = "";
    for (let i = 0; i < 4; i++) code += LETTERS[Math.floor(Math.random() * LETTERS.length)];
    if (!rooms.has(code)) return code;
  }
  return null;
}

function sendJson(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function everyone(room) {
  return [room.host, ...room.clients.values()];
}

function lookup(room, id) {
  return id === 1 ? room.host : room.clients.get(id);
}

wss.on("connection", (ws, req) => {
  req.socket.setNoDelay(true);
  ws.alive = true;
  ws.room = null;
  ws.id = 0;
  ws.on("pong", () => { ws.alive = true; });
  const hello = setTimeout(() => { if (!ws.room) ws.close(); }, 10000);

  ws.on("message", (data, isBinary) => {
    // ----- before the hello: the first message says host or join -----
    if (!ws.room) {
      if (isBinary) return;
      let msg;
      try { msg = JSON.parse(data.toString()); } catch (e) { return ws.close(); }

      if (msg.t === "host") {
        if (rooms.size >= MAX_ROOMS) { sendJson(ws, { t: "error", message: "The relay is full. Try again later." }); return ws.close(); }
        const code = newCode();
        if (!code) { sendJson(ws, { t: "error", message: "Couldn't make a room." }); return ws.close(); }
        const max = Math.min(Math.max(parseInt(msg.max) || 8, 2), 16);
        ws.room = { code, host: ws, clients: new Map(), max };
        ws.id = 1;
        rooms.set(code, ws.room);
        sendJson(ws, { t: "hosting", code });
        console.log(`room ${code} opened`);
      } else if (msg.t === "join") {
        const room = rooms.get(String(msg.code || "").toUpperCase().trim());
        if (!room) { sendJson(ws, { t: "error", message: "No room with that code." }); return ws.close(); }
        const id = parseInt(msg.id);
        if (room.clients.size + 1 >= room.max) { sendJson(ws, { t: "error", message: "That room is full." }); return ws.close(); }
        if (!(id >= 2 && id <= 2147483647) || room.clients.has(id)) { sendJson(ws, { t: "error", message: "Please try joining again." }); return ws.close(); }
        const peers = [1, ...room.clients.keys()];
        ws.room = room;
        ws.id = id;
        sendJson(ws, { t: "joined", id, peers });
        for (const other of everyone(room)) sendJson(other, { t: "peer", id });
        room.clients.set(id, ws);
      } else {
        ws.close();
      }
      clearTimeout(hello);
      return;
    }

    // ----- text after that: only the host can kick someone -----
    if (!isBinary) {
      let msg;
      try { msg = JSON.parse(data.toString()); } catch (e) { return; }
      if (msg.t === "kick" && ws.id === 1) {
        const target = ws.room.clients.get(parseInt(msg.id));
        if (target) target.close();
      }
      return;
    }

    // ----- game packets: [target s32][mode][channel][payload] -----
    if (data.length < HEADER) return;
    const target = data.readInt32LE(0);
    const mode = data[4];
    const out = Buffer.from(data);
    out.writeInt32LE(ws.id, 0);          // from now on the first 4 bytes say who sent it
    const room = ws.room;

    const deliver = (dest) => {
      if (!dest || dest === ws || dest.readyState !== 1) return;
      if (mode === 0 && dest.bufferedAmount > 256 * 1024) return;   // drop stale unreliable packets
      dest.send(out, { binary: true });
    };

    if (target > 0) deliver(lookup(room, target));
    else if (target === 0) everyone(room).forEach(deliver);
    else everyone(room).forEach((dest) => { if (dest.id !== -target) deliver(dest); });
  });

  ws.on("close", () => {
    clearTimeout(hello);
    const room = ws.room;
    if (!room) return;
    if (ws.id === 1) {                   // host left: the room is over
      rooms.delete(room.code);
      for (const client of room.clients.values()) client.close();
      console.log(`room ${room.code} closed`);
    } else if (room.clients.get(ws.id) === ws) {
      room.clients.delete(ws.id);
      for (const other of everyone(room)) sendJson(other, { t: "gone", id: ws.id });
    }
  });

  ws.on("error", () => {});
});

// Drop connections that went silent
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 25000);
