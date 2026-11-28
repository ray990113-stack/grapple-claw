const http = require('http');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
// 房間人數不設上限（maxPlayers 以 null 表示無限制）
const MAX_MSGS_PER_SEC = 80;               // 單一連線每秒訊息上限（玩家狀態約 20Hz）
const VALID_CLASSES = new Set(['guard', 'vanguard', 'support', 'shooter', 'lancer']);
const VALID_LANES = new Set(['fuel', 'trade', 'village', 'scavenge']);
const VALID_GUNS = new Set(['pistol', 'smg', 'rifle']);

const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const cleanName = (v, fallback) => String(v || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 14) || fallback;

const app = express();
app.use(express.static(__dirname));

app.get('/health', (_req, res) => {
  res.json({ ok: true, rooms: rooms.size, uptime: Math.floor(process.uptime()) });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

let nextClientId = 1;
/** @type {Map<string, any>} */
const rooms = new Map();
/** @type {Map<any, any>} */
const clients = new Map();

function makeRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 6; i++) code += chars[Math.floor(Math.random() * chars.length)];
  return rooms.has(code) ? makeRoomCode() : code;
}

function safeSend(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

function broadcastRoom(room, obj, excludeWs = null) {
  const payload = JSON.stringify(obj);
  for (const member of room.members.values()) {
    if (member.ws !== excludeWs && member.ws.readyState === 1) {
      member.ws.send(payload);
    }
  }
}

function getRoomSnapshot(room) {
  return {
    code: room.code,
    name: room.name,
    isPublic: room.isPublic,
    hostId: room.hostId,
    started: room.started,
    maxPlayers: null,
    members: Array.from(room.members.values()).map(m => ({
      id: m.id,
      name: m.name,
      clsId: m.clsId,
      ready: m.ready
    }))
  };
}

function getPublicRoomList() {
  const list = [];
  for (const room of rooms.values()) {
    if (!room.isPublic) continue;
    list.push({
      code: room.code,
      name: room.name,
      count: room.members.size,
      maxPlayers: null,
      started: room.started
    });
  }
  return list;
}

function leaveCurrentRoom(ws) {
  const client = clients.get(ws);
  if (!client || !client.roomCode) return;
  const room = rooms.get(client.roomCode);
  client.roomCode = null;
  if (!room) return;

  room.members.delete(client.id);
  if (room.driverId === client.id) room.driverId = null;

  if (room.members.size === 0) {
    rooms.delete(room.code);
    return;
  }

  if (room.hostId === client.id) {
    const nextHost = room.members.values().next().value;
    room.hostId = nextHost.id;
  }

  broadcastRoom(room, {
    type: 'room_update',
    room: getRoomSnapshot(room),
    notice: `${client.name} 離開了房間`
  });
  broadcastRoom(room, { type: 'player_left', id: client.id });
}

// 回傳「已進入遊戲但還沒上車」的隊友名單（不含 exceptId 本人）
function getPlayersOutside(room, exceptId) {
  const names = [];
  for (const m of room.members.values()) {
    if (m.id !== exceptId && m.aboard === false) names.push(m.name);
  }
  return names;
}

function sanitizePlayerState(st) {
  st = st && typeof st === 'object' ? st : {};
  return {
    x: num(st.x), y: num(st.y), angle: num(st.angle),
    hp: Math.max(0, num(st.hp, 100)), maxHp: Math.max(1, num(st.maxHp, 100)),
    clsId: VALID_CLASSES.has(st.clsId) ? st.clsId : 'shooter',
    eqId: String(st.eqId || 'pistol').slice(0, 16),
    inVehicle: st.inVehicle === 'driver' || st.inVehicle === 'rear' ? st.inVehicle : null,
    walkPhase: num(st.walkPhase)
  };
}

function sanitizeEvent(ev) {
  if (!ev || typeof ev !== 'object' || ev.kind !== 'shot') return null;
  return {
    kind: 'shot',
    x: num(ev.x), y: num(ev.y), vx: num(ev.vx), vy: num(ev.vy),
    gun: VALID_GUNS.has(ev.gun) ? ev.gun : 'pistol',
    dmg: Math.min(60, Math.max(0, num(ev.dmg, 18)))
  };
}

wss.on('connection', (ws) => {
  const clientId = `P${nextClientId++}`;
  const client = {
    id: clientId,
    ws,
    name: `倖存者-${clientId.slice(1)}`,
    clsId: 'shooter',
    ready: false,
    roomCode: null,
    isAlive: true,
    aboard: null,            // null = 尚未進入遊戲（狀態未知）；true/false = 是否在車上
    msgWindowStart: Date.now(),
    msgCount: 0
  };
  clients.set(ws, client);

  safeSend(ws, { type: 'welcome', id: clientId, rooms: getPublicRoomList() });

  ws.on('pong', () => { client.isAlive = true; });

  ws.on('error', () => {});

  ws.on('message', (raw) => {
    // 簡易流量限制，避免單一連線灌爆房間
    const now = Date.now();
    if (now - client.msgWindowStart >= 1000) { client.msgWindowStart = now; client.msgCount = 0; }
    if (++client.msgCount > MAX_MSGS_PER_SEC) return;

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') return;

    if (msg.type === 'list_public_rooms') {
      safeSend(ws, { type: 'public_rooms', rooms: getPublicRoomList() });
      return;
    }

    if (msg.type === 'create_room') {
      leaveCurrentRoom(ws);
      const isPublic = Boolean(msg.isPublic);
      const code = makeRoomCode();
      client.name = cleanName(msg.playerName, client.name);
      client.clsId = VALID_CLASSES.has(msg.clsId) ? msg.clsId : 'shooter';
      client.ready = true;
      client.roomCode = code;

      const room = {
        code,
        name: String(msg.roomName || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 20) || `${client.name}的車隊`,
        isPublic,
        hostId: client.id,
        driverId: null,
        started: false,
        members: new Map([[client.id, client]])
      };
      rooms.set(code, room);
      safeSend(ws, { type: 'room_joined', room: getRoomSnapshot(room) });
      return;
    }

    if (msg.type === 'join_room') {
      const code = String(msg.code || '').trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        safeSend(ws, { type: 'error', message: `找不到房號「${code}」` });
        return;
      }
      if (client.roomCode === code) {
        safeSend(ws, { type: 'room_joined', room: getRoomSnapshot(room) });
        return;
      }
      leaveCurrentRoom(ws);
      client.name = cleanName(msg.playerName, client.name);
      client.clsId = VALID_CLASSES.has(msg.clsId) ? msg.clsId : 'shooter';
      client.ready = true;
      client.roomCode = code;
      room.members.set(client.id, client);

      safeSend(ws, { type: 'room_joined', room: getRoomSnapshot(room) });
      broadcastRoom(room, {
        type: 'room_update',
        room: getRoomSnapshot(room),
        notice: `${client.name} 加入了車隊！`
      }, ws);
      return;
    }

    if (msg.type === 'leave_room') {
      leaveCurrentRoom(ws);
      safeSend(ws, { type: 'left_room', rooms: getPublicRoomList() });
      return;
    }

    const room = client.roomCode ? rooms.get(client.roomCode) : null;
    if (!room) return;

    if (msg.type === 'chat') {
      const text = String(msg.text || '').trim().slice(0, 120);
      if (!text) return;
      broadcastRoom(room, { type: 'chat', from: client.name, id: client.id, text });
      return;
    }

    if (msg.type === 'start_match') {
      if (room.hostId !== client.id) return;
      room.started = true;
      broadcastRoom(room, {
        type: 'match_started',
        room: getRoomSnapshot(room),
        seed: Math.floor(Math.random() * 1e9)
      });
      return;
    }

    if (msg.type === 'claim_driver') {
      if (msg.claiming) {
        // 規定：所有隊友都在車上，才能坐上駕駛座
        const outside = getPlayersOutside(room, client.id);
        if (outside.length > 0) {
          safeSend(ws, { type: 'driver_denied', reason: 'outside', outside });
          return;
        }
        if (room.driverId && room.driverId !== client.id) {
          const cur = room.members.get(room.driverId);
          safeSend(ws, { type: 'driver_denied', driverName: cur ? cur.name : '隊友' });
          return;
        }
        room.driverId = client.id;
      } else if (room.driverId === client.id) {
        room.driverId = null;
      }
      broadcastRoom(room, { type: 'driver_changed', driverId: room.driverId });
      return;
    }

    if (msg.type === 'player_state') {
      const st = sanitizePlayerState(msg.state);
      client.aboard = st.inVehicle !== null;
      broadcastRoom(room, {
        type: 'player_state',
        id: client.id,
        name: client.name,
        state: st
      }, ws);
      return;
    }

    if (msg.type === 'vehicle_sync') {
      // 由目前駕駛或房主廣播載具狀態
      if (room.driverId === client.id || (!room.driverId && room.hostId === client.id)) {
        const v = msg.vehicle || {};
        broadcastRoom(room, {
          type: 'vehicle_sync',
          from: client.id,
          vehicle: {
            x: num(v.x), y: num(v.y), vx: num(v.vx),
            fuel: Math.max(0, num(v.fuel)), maxFuel: Math.max(1, num(v.maxFuel, 100))
          }
        }, ws);
      }
      return;
    }

    if (msg.type === 'action_event') {
      broadcastRoom(room, {
        type: 'action_event',
        id: client.id,
        name: client.name,
        event: sanitizeEvent(msg.event)
      }, ws);
      return;
    }

    if (msg.type === 'travel_sync') {
      // 只有目前駕駛（或無駕駛時的房主）能帶全隊轉場，且區域需在白名單內
      const canTravel = room.driverId === client.id || (!room.driverId && room.hostId === client.id);
      if (!canTravel || !VALID_LANES.has(msg.laneId)) return;
      if (getPlayersOutside(room, client.id).length > 0) return;
      broadcastRoom(room, {
        type: 'travel_sync',
        from: client.id,
        laneId: msg.laneId,
        laneName: String(msg.laneName || '').slice(0, 16),
        round: Math.max(1, Math.floor(num(msg.round, 1)))
      }, ws);
    }
  });

  ws.on('close', () => {
    leaveCurrentRoom(ws);
    clients.delete(ws);
  });
});

// 心跳清理斷線客戶端
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    const c = clients.get(ws);
    if (!c) continue;
    if (!c.isAlive) {
      leaveCurrentRoom(ws);
      ws.terminate();
      continue;
    }
    c.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`[Wasteland Convoy Server] listening on http://localhost:${PORT}`);
});