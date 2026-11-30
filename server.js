const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT, perMessageDeflate: false });

let nextPeerId = 2; // 1 is reserved conceptually if needed, unique IDs start at 2
const clients = new Map(); // ws -> { id, name, lobbyId }
const lobbies = new Map(); // lobbyId -> { id, name, password, hostId, max: 16, members: Map<peerId, {ws, name}> }
let nextLobbyId = 1;

function send(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

function getPublicLobbies() {
  const arr = [];
  for (const l of lobbies.values()) {
    arr.push({
      id: l.id,
      name: l.name,
      has_pass: l.password !== "",
      players: l.members.size,
      max: l.max,
    });
  }
  return arr;
}

function broadcastLobbyList() {
  const msg = { type: "lobby_list", lobbies: getPublicLobbies() };
  for (const ws of clients.keys()) {
    send(ws, msg);
  }
}

function broadcastPlayers(lobby) {
  const pDict = {};
  for (const [pid, m] of lobby.members.entries()) {
    pDict[String(pid)] = { name: m.name, char_id: "default", outfit_id: "none" };
  }
  const msg = { type: "players", host_id: lobby.hostId, players: pDict };
  for (const m of lobby.members.values()) {
    send(m.ws, msg);
  }
}

function removeFromLobby(ws, reason = "") {
  const c = clients.get(ws);
  if (!c || !c.lobbyId) return;
  const lobby = lobbies.get(c.lobbyId);
  c.lobbyId = null;
  if (!lobby) return;

  lobby.members.delete(c.id);
  if (lobby.hostId === c.id || lobby.members.size === 0) {
    // Host left -> close lobby for everyone
    for (const m of lobby.members.values()) {
      const mc = clients.get(m.ws);
      if (mc) mc.lobbyId = null;
      send(m.ws, { type: "kicked", reason: reason || "Lobi kurucusu ayrıldı." });
    }
    lobbies.delete(lobby.id);
  } else {
    broadcastPlayers(lobby);
  }
  broadcastLobbyList();
}

wss.on("connection", (ws) => {
  const pid = nextPeerId++;
  clients.set(ws, { id: pid, name: "Oyuncu", lobbyId: null });
  send(ws, { type: "welcome", peer_id: pid, lobbies: getPublicLobbies() });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    const c = clients.get(ws);
    if (!c) return;

    if (msg.type === "create_lobby") {
      removeFromLobby(ws);
      const lid = String(nextLobbyId++);
      c.name = String(msg.player_name || "Host").trim() || "Host";
      const lobby = {
        id: lid,
        name: String(msg.lobby_name || "Oyun Lobisi").trim() || "Oyun Lobisi",
        password: String(msg.password || ""),
        hostId: c.id,
        max: 16,
        members: new Map([[c.id, { ws, name: c.name }]]),
      };
      lobbies.set(lid, lobby);
      c.lobbyId = lid;
      send(ws, { type: "joined", is_host: true, lobby_id: lid, lobby_name: lobby.name, peer_id: c.id });
      broadcastPlayers(lobby);
      broadcastLobbyList();
    } else if (msg.type === "join_lobby") {
      const lid = String(msg.lobby_id || "");
      const lobby = lobbies.get(lid);
      if (!lobby) {
        send(ws, { type: "error", reason: "Lobi bulunamadı veya kapandı." });
        return;
      }
      if (lobby.members.size >= lobby.max) {
        send(ws, { type: "error", reason: "Lobi dolu." });
        return;
      }
      if (lobby.password !== "" && String(msg.password || "") !== lobby.password) {
        send(ws, { type: "error", reason: "Hatalı lobi şifresi!" });
        return;
      }
      removeFromLobby(ws);
      c.name = String(msg.player_name || "Oyuncu").trim() || "Oyuncu";
      c.lobbyId = lid;
      lobby.members.set(c.id, { ws, name: c.name });
      send(ws, { type: "joined", is_host: false, lobby_id: lid, lobby_name: lobby.name, peer_id: c.id });
      broadcastPlayers(lobby);
      broadcastLobbyList();
    } else if (msg.type === "leave_lobby") {
      removeFromLobby(ws);
    } else if (msg.type === "kick") {
      const lobby = c.lobbyId ? lobbies.get(c.lobbyId) : null;
      if (!lobby || lobby.hostId !== c.id) return;
      const targetId = Number(msg.target_id);
      if (targetId === c.id || !lobby.members.has(targetId)) return;
      const target = lobby.members.get(targetId);
      const tc = clients.get(target.ws);
      if (tc) tc.lobbyId = null;
      lobby.members.delete(targetId);
      send(target.ws, { type: "kicked", reason: "Lobi kurucusu tarafından atıldınız." });
      broadcastPlayers(lobby);
      broadcastLobbyList();
    } else if (msg.type === "state") {
      const lobby = c.lobbyId ? lobbies.get(c.lobbyId) : null;
      if (!lobby) return;
      const out = JSON.stringify({ type: "state", peer_id: c.id, state: msg.state });
      for (const [mid, m] of lobby.members.entries()) {
        if (mid !== c.id && m.ws.readyState === 1) {
          m.ws.send(out);
        }
      }
    }
  });

  ws.on("close", () => {
    removeFromLobby(ws);
    clients.delete(ws);
  });
});

console.log(`OnlyUp Relay Server listening on port ${PORT}`);
