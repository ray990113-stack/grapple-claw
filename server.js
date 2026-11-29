const http = require('http');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
// 房間人數不設上限（maxPlayers 以 null 表示無限制）
const MAX_MSGS_PER_SEC = 220;              // 單一連線每秒訊息上限（玩家狀態 20Hz + 載具 20Hz + 房主敵人快照 ~12Hz + 事件）
const VALID_CLASSES = new Set(['guard', 'vanguard', 'support', 'shooter', 'lancer']);
const VALID_LANES = new Set(['fuel', 'trade', 'village', 'scavenge']);
const VALID_GUNS = new Set(['pistol', 'smg', 'rifle', 'shotgun', 'sniper', 'minigun', 'rocket']);

const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const cleanName = (v, fallback) => String(v || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 14) || fallback;

const app = express();
app.use(express.static(__dirname));

app.get('/health', (_req, res) => {
  res.json({ ok: true, rooms: rooms.size, uptime: Math.floor(process.uptime()) });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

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
    ox: num(st.ox), oy: num(st.oy),
    hp: Math.max(0, num(st.hp, 100)), maxHp: Math.max(1, num(st.maxHp, 100)),
    clsId: VALID_CLASSES.has(st.clsId) ? st.clsId : 'shooter',
    eqId: String(st.eqId || 'pistol').slice(0, 16),
    inVehicle: (st.inVehicle === 'driver' || st.inVehicle === 'codriver' || st.inVehicle === 'rear') ? st.inVehicle : null,
    walkPhase: num(st.walkPhase),
    // 外觀同步：自訂顏色、搬運屍體、換彈與動作狀態，讓所有人看到的角色一致
    color: /^#[0-9a-fA-F]{6}$/.test(st.color || '') ? st.color : '#eab308',
    cr: st.cr ? String(st.cr).slice(0, 24) : null,
    rl: Math.max(0, Math.min(5, num(st.rl))),
    bs: Math.max(0, Math.min(200, num(st.bs))),
    bd: st.bd ? 1 : 0,
    dn: st.dn ? 1 : 0,
    rd: Math.max(1, Math.floor(num(st.rd, 1))),
    ln: String(st.ln || 'init').slice(0, 12),
    mf: st.mf ? 1 : 0,
    rc: Math.min(12, Math.max(0, num(st.rc))),
    sw: Array.isArray(st.sw) && st.sw.length === 4
      ? [String(st.sw[0] || '').slice(0, 16), Math.min(2, Math.max(0, num(st.sw[1]))), Math.min(2, Math.max(0.05, num(st.sw[2], 0.2))), num(st.sw[3]) < 0 ? -1 : 1]
      : null,
    sd: num(st.sd) < 0 ? -1 : 1,
    bt: st.bt ? 1 : 0, bl: st.bl ? 1 : 0, ut: st.ut ? 1 : 0, dsh: st.dsh ? 1 : 0,
    hd: Array.isArray(st.hd) && st.hd.length >= 3 ? [num(st.hd[0]), num(st.hd[1]), String(st.hd[2] || '').slice(0, 24)] : null,
    sl: Array.isArray(st.sl) ? st.sl.slice(0, 24).map(a => Array.isArray(a) && a.length >= 14 ? [
      Math.floor(num(a[0])),
      String(a[1] || '奴隸').replace(/[\u0000-\u001f<>]/g, '').slice(0, 16),
      num(a[2]), num(a[3]), num(a[4]),
      Math.max(0, num(a[5])), Math.max(1, num(a[6], 100)),
      String(a[7] || 'guard').slice(0, 10),
      String(a[8] || '').slice(0, 24),
      String(a[9] || '').slice(0, 16),
      /^#[0-9a-fA-F]{6}$/.test(a[10] || '') ? a[10] : '#94a3b8',
      a[11] ? 1 : 0,
      num(a[12]), num(a[13])
    ] : null).filter(Boolean) : []
  };
}

function sanitizeEvent(ev) {
  if (!ev || typeof ev !== 'object' || typeof ev.kind !== 'string') return null;
  if (ev.kind === 'shot') {
    return {
      kind: 'shot',
      x: num(ev.x), y: num(ev.y), vx: num(ev.vx), vy: num(ev.vy),
      gun: VALID_GUNS.has(ev.gun) ? ev.gun : 'pistol',
      dmg: Math.min(500, Math.max(0, num(ev.dmg, 18)))
    };
  }
  if (ev.kind === 'throw') {
    return {
      kind: 'throw',
      tKind: String(ev.tKind || 'grenade').slice(0, 16),
      sx: num(ev.sx), sy: num(ev.sy), tx: num(ev.tx), ty: num(ev.ty),
      dur: Math.min(2, Math.max(0.08, num(ev.dur, 0.35))),
      spin: num(ev.spin), hmax: Math.min(100, Math.max(0, num(ev.hmax)))
    };
  }
  if (ev.kind === 'swing') {
    return {
      kind: 'swing',
      eqId: String(ev.eqId || 'dagger').slice(0, 16),
      dir: num(ev.dir) < 0 ? -1 : 1,
      dur: Math.min(1.5, Math.max(0.05, num(ev.dur, 0.25))),
      x: num(ev.x), y: num(ev.y), ang: num(ev.ang),
      rng: Math.min(3, Math.max(0.5, num(ev.rng, 1)))
    };
  }
  if (ev.kind === 'bash' || ev.kind === 'medkit' || ev.kind === 'bug_skill' || ev.kind === 'dash' || ev.kind === 'radar') {
    return {
      kind: ev.kind,
      x: num(ev.x), y: num(ev.y), ang: num(ev.ang),
      heavy: ev.heavy ? 1 : 0,
      rng: Math.min(3, Math.max(0.5, num(ev.rng, 1))),
      heal: ev.kind === 'medkit' ? Math.min(200, Math.max(0, num(ev.heal, 25))) : undefined,
      r: ev.kind === 'medkit' ? Math.min(320, Math.max(40, num(ev.r, 135))) : undefined,
      skill: ev.skill ? String(ev.skill).slice(0, 16) : undefined
    };
  }
  return null;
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
        commission: 40,
        members: new Map([[client.id, client]])
      };
      room.claimedCorpses = new Set();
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
      if (room.started) {
        safeSend(ws, {
          type: 'match_started',
          room: getRoomSnapshot(room),
          seed: room.seed || 0,
          driverId: room.driverId || null,
          commission: room.commission,
          lateJoin: true
        });
      }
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
      room.commission = 40;
      room.seed = Math.floor(Math.random() * 1e9);
      broadcastRoom(room, {
        type: 'match_started',
        room: getRoomSnapshot(room),
        seed: room.seed,
        commission: room.commission
      });
      return;
    }

    if (msg.type === 'request_world_sync') {
      if (room.hostId === client.id) return;
      const host = room.members.get(room.hostId);
      if (host) safeSend(host.ws, { type: 'world_sync_request', from: client.id });
      return;
    }

    if (msg.type === 'world_snapshot') {
      if (room.hostId !== client.id) return;
      if (!msg.snapshot || typeof msg.snapshot !== 'object') return;
      if (msg.to === '*') {
        broadcastRoom(room, { type: 'world_snapshot', snapshot: msg.snapshot }, ws);
      } else {
        const target = room.members.get(String(msg.to || ''));
        if (target) safeSend(target.ws, { type: 'world_snapshot', snapshot: msg.snapshot });
      }
      return;
    }

    if (msg.type === 'claim_driver') {
      if (msg.claiming) {
        // 允許隊友在車外時照常坐上駕駛座開車（僅於開到底換地圖時檢查全員上車）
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
            fuel: Math.max(0, num(v.fuel)), maxFuel: Math.max(1, num(v.maxFuel, 100)),
            refining: Math.max(0, num(v.refining)),
            refineTotal: Math.max(0.1, num(v.refineTotal, 3)),
            refineFuel: Math.max(0, num(v.refineFuel, 18)),
            fuelReserve: v.fuelReserve !== undefined ? Math.max(0, num(v.fuelReserve)) : undefined
          }
        }, ws);
      }
      return;
    }

    if (msg.type === 'vehicle_full_sync') {
      if (msg.data && typeof msg.data === 'object') {
        broadcastRoom(room, { type: 'vehicle_full_sync', from: client.id, data: msg.data }, ws);
      }
      return;
    }

    if (msg.type === 'world_op') {
      if (msg.op && typeof msg.op === 'object') {
        if (!room.claimedCorpses) room.claimedCorpses = new Set();
        const op = msg.op;
        if (op.kind === 'corpse_remove' && op.kid) {
          const kid = String(op.kid).slice(0, 64);
          if (room.claimedCorpses.has(kid)) {
            // 該具屍體已被其他玩家／奴隸／無人機搶先領取，駁回重複拾取並通知還原
            safeSend(ws, { type: 'corpse_claim_denied', kid });
            return;
          }
          room.claimedCorpses.add(kid);
          if (room.claimedCorpses.size > 2000) {
            const first = room.claimedCorpses.values().next().value;
            room.claimedCorpses.delete(first);
          }
        } else if (op.kind === 'corpse_add' && op.corpse && op.corpse.id) {
          room.claimedCorpses.delete(String(op.corpse.id).slice(0, 64));
        }
        broadcastRoom(room, { type: 'world_op', from: client.id, op: msg.op }, ws);
      }
      return;
    }

    if (msg.type === 'commission_delta') {
      const delta = Math.round(num(msg.delta, 0));
      if (delta !== 0 && Math.abs(delta) <= 50000) {
        room.commission = Math.max(0, (room.commission || 0) + delta);
        broadcastRoom(room, { type: 'commission_sync', commission: room.commission });
      }
      return;
    }

    if (msg.type === 'player_dead') {
      client.aboard = null;
      broadcastRoom(room, { type: 'player_dead', id: client.id }, ws);
      return;
    }

    if (msg.type === 'revive_player') {
      const target = room.members.get(String(msg.targetId || ''));
      if (target && target.id !== client.id) {
        safeSend(target.ws, { type: 'revive_player', byId: client.id, byName: client.name });
      }
      return;
    }

    // ===== 房主權威同步：敵人快照、傷害回報、死亡事件、毒酸彈、玩家受傷 =====
    if (msg.type === 'enemy_sync') {
      if (room.hostId !== client.id) return;
      const e = Array.isArray(msg.e)
        ? msg.e.slice(0, 200).map(a => (Array.isArray(a) ? a.slice(0, 18).map(n => num(n)) : null)).filter(Boolean)
        : [];
      const cars = Array.isArray(msg.cars)
        ? msg.cars.slice(0, 32).map(c => [num(c && c[0]), num(c && c[1])])
        : [];
      const n = Array.isArray(msg.n)
        ? msg.n.slice(0, 16).map(a => Array.isArray(a) && a.length >= 7 ? [
            Math.floor(num(a[0])), String(a[1] || 'humanoid').slice(0, 12),
            num(a[2]), num(a[3]), num(a[4]), num(a[5]), Math.floor(num(a[6]))
          ] : null).filter(Boolean)
        : [];
      broadcastRoom(room, {
        type: 'enemy_sync',
        rd: Math.floor(num(msg.rd, 1)),
        ln: String(msg.ln || '').slice(0, 12),
        gt: num(msg.gt), re: num(msg.re),
        al: Math.floor(num(msg.al, 0)),
        e, cars, n
      }, ws);
      return;
    }

    if (msg.type === 'enemy_hit' || msg.type === 'enemy_fx') {
      // 客戶端 → 房主：回報對敵人造成的傷害／暈眩／擊退，由房主統一結算
      if (room.hostId === client.id) return;
      const host = room.members.get(room.hostId);
      if (!host) return;
      const out = { type: msg.type, from: client.id, eid: Math.floor(num(msg.eid, -1)) };
      if (msg.type === 'enemy_hit') {
        out.amount = Math.min(600, Math.max(0, num(msg.amount)));
      } else {
        out.stun = Math.min(3, Math.max(0, num(msg.stun)));
        out.dx = Math.min(90, Math.max(-90, num(msg.dx)));
        out.dy = Math.min(90, Math.max(-90, num(msg.dy)));
      }
      safeSend(host.ws, out);
      return;
    }

    if (msg.type === 'enemy_dead') {
      if (room.hostId !== client.id) return;
      const eid = Math.floor(num(msg.eid, -1));
      const kid = String(msg.kid || `k_e_${eid}`).slice(0, 64);
      if (room.claimedCorpses) room.claimedCorpses.delete(kid);
      broadcastRoom(room, {
        type: 'enemy_dead',
        eid,
        kid,
        x: num(msg.x), y: num(msg.y),
        key: String(msg.key || 'humanoid').slice(0, 24),
        rot: num(msg.rot), semi: msg.semi ? 1 : 0,
        reward: Math.min(10000, Math.max(0, num(msg.reward))),
        killer: String(msg.killer || '').slice(0, 8)
      }, ws);
      return;
    }

    if (msg.type === 'ebullet') {
      if (room.hostId !== client.id) return;
      const b = msg.b || {};
      broadcastRoom(room, {
        type: 'ebullet',
        b: {
          sx: num(b.sx), sy: num(b.sy), tx: num(b.tx), ty: num(b.ty),
          dur: Math.min(2, Math.max(0.2, num(b.dur, 0.6))),
          hmax: Math.min(120, Math.max(0, num(b.hmax))),
          r: Math.min(60, Math.max(4, num(b.r, 28))),
          dmg: Math.min(60, Math.max(0, num(b.dmg)))
        }
      }, ws);
      return;
    }

    if (msg.type === 'player_hit') {
      if (room.hostId !== client.id) return;
      const target = room.members.get(String(msg.to || ''));
      if (!target || target.id === client.id) return;
      safeSend(target.ws, {
        type: 'player_hit',
        amount: Math.min(80, Math.max(0, num(msg.amount))),
        fx: num(msg.fx), fy: num(msg.fy)
      });
      return;
    }

    if (msg.type === 'action_event') {
      const cleanEv = sanitizeEvent(msg.event);
      if (cleanEv) {
        broadcastRoom(room, {
          type: 'action_event',
          id: client.id,
          name: client.name,
          event: cleanEv
        }, ws);
      }
      return;
    }

    if (msg.type === 'travel_sync') {
      if (room.claimedCorpses) room.claimedCorpses.clear();
      // 由伺服器統一裁決換地圖，並廣播給包含駕駛者在內的「全體成員」，徹底杜絕區段不同步
      const canTravel = room.driverId === client.id || (!room.driverId && room.hostId === client.id);
      if (!canTravel || !VALID_LANES.has(msg.laneId)) {
        safeSend(ws, { type: 'travel_denied', reason: 'not_driver' });
        return;
      }
      const outside = getPlayersOutside(room, client.id);
      if (outside.length > 0) {
        safeSend(ws, { type: 'travel_denied', reason: 'outside', outside });
        return;
      }
      const nowMs = Date.now();
      if (room.lastTravelAt && nowMs - room.lastTravelAt < 1800) return;
      room.lastTravelAt = nowMs;
      room.round = Math.max((room.round || 1) + 1, Math.floor(num(msg.round, 2)));
      broadcastRoom(room, {
        type: 'travel_sync',
        from: client.id,
        laneId: msg.laneId,
        laneName: String(msg.laneName || '').slice(0, 16),
        round: room.round
      });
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