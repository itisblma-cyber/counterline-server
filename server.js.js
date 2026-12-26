const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8787;
const MAX_PLAYERS = 4;
const rooms = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("OK");
});

const wss = new WebSocketServer({ server });

function broadcast(code, payload, excludeWs = null) {
  const room = rooms.get(code);
  if (!room) return;
  const raw = JSON.stringify(payload);
  for (const client of room) {
    if (client !== excludeWs && client.readyState === 1) {
      client.send(raw);
    }
  }
}

wss.on("connection", (ws) => {
  let currentCode = null;

  ws.on("message", (buf) => {
    let msg;
    try {
      msg = JSON.parse(buf.toString());
    } catch {
      return;
    }

    if (msg.type === "join" && typeof msg.code === "string") {
      const code = msg.code.trim().toUpperCase();
      if (!rooms.has(code)) rooms.set(code, new Set());
      const room = rooms.get(code);

      if (room.size >= MAX_PLAYERS && !room.has(ws)) {
        ws.send(JSON.stringify({ type: "error", reason: "ROOM_FULL" }));
        return;
      }

      currentCode = code;
      ws.playerMeta = { id: msg.clientId, name: msg.name || "PLAYER", ready: false };
      room.add(ws);

      const roster = [...room].map((c) => c.playerMeta).filter(Boolean);
      for (const c of room) {
        if (c.readyState === 1) {
          c.send(JSON.stringify({ type: "roster", code, roster }));
        }
      }
      return;
    }

    if (currentCode && msg.type === "relay") {
      broadcast(currentCode, { type: "relay", from: ws.playerMeta?.id, data: msg.data }, ws);
    }
  });

  ws.on("close", () => {
    if (!currentCode) return;
    const room = rooms.get(currentCode);
    if (!room) return;
    room.delete(ws);
    if (room.size === 0) {
      rooms.delete(currentCode);
      return;
    }
    const roster = [...room].map((c) => c.playerMeta).filter(Boolean);
    for (const c of room) {
      if (c.readyState === 1) {
        c.send(JSON.stringify({ type: "roster", code: currentCode, roster }));
      }
    }
  });
});

server.listen(PORT, () => {
  console.log(`Server listening on :${PORT}`);
});