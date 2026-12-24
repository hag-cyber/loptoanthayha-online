const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const PUBLIC_DIR = path.join(__dirname, 'public');

// Optional TURN server config via environment variables for strict 4G/NAT networks
function getIceServers() {
  const servers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' }
  ];
  if (process.env.TURN_URL) {
    const turn = { urls: process.env.TURN_URL };
    if (process.env.TURN_USER) turn.username = process.env.TURN_USER;
    if (process.env.TURN_PASS) turn.credential = process.env.TURN_PASS;
    servers.push(turn);
  }
  return servers;
}

// --- Minimal Zero-Dependency RFC 6455 WebSocket Server ---
class WsClient {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.fragBuffers = [];
    this.closed = false;
    this.id = crypto.randomBytes(6).toString('hex');
    this.role = null; // 'teacher' | 'student'
    this.roomId = null;
    this.name = '';
    this.micOn = false;
    this.camOn = false;
    this.handRaised = false;
    this.lastSeen = Date.now();

    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('close', () => this._onClose());
    socket.on('error', () => this._onClose());
  }

  send(obj) {
    if (this.closed || this.socket.destroyed) return;
    const payload = Buffer.from(JSON.stringify(obj), 'utf8');
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.alloc(2);
      header[0] = 0x81; // FIN + text frame
      header[1] = len;
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x81;
      header[1] = 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x81;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    try {
      this.socket.write(Buffer.concat([header, payload]));
    } catch (_) {
      this._onClose();
    }
  }

  ping() {
    if (this.closed || this.socket.destroyed) return;
    try {
      this.socket.write(Buffer.from([0x89, 0x00]));
    } catch (_) {}
  }

  close(code = 1000, reason = '') {
    if (this.closed) return;
    this.closed = true;
    try {
      const rBuf = Buffer.from(reason, 'utf8');
      const frame = Buffer.alloc(4 + rBuf.length);
      frame[0] = 0x88;
      frame[1] = 2 + rBuf.length;
      frame.writeUInt16BE(code, 2);
      rBuf.copy(frame, 4);
      this.socket.end(frame);
    } catch (_) {
      this.socket.destroy();
    }
    if (this.onDisconnect) this.onDisconnect(this);
  }

  _onClose() {
    if (this.closed) return;
    this.closed = true;
    if (this.onDisconnect) this.onDisconnect(this);
  }

  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.buffer.length >= 2) {
      const b0 = this.buffer[0];
      const b1 = this.buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (this.buffer.length < 4) return;
        payloadLen = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (this.buffer.length < 10) return;
        payloadLen = Number(this.buffer.readBigUInt64BE(2));
        offset = 10;
      }

      if (payloadLen > 1024 * 1024) {
        this.close(1009, 'Message too large');
        return;
      }

      const maskLen = masked ? 4 : 0;
      if (this.buffer.length < offset + maskLen + payloadLen) return;

      const maskKey = masked ? this.buffer.subarray(offset, offset + 4) : null;
      const data = Buffer.from(this.buffer.subarray(offset + maskLen, offset + maskLen + payloadLen));
      this.buffer = this.buffer.subarray(offset + maskLen + payloadLen);

      if (masked && maskKey) {
        for (let i = 0; i < data.length; i++) {
          data[i] ^= maskKey[i % 4];
        }
      }

      if (opcode === 0x8) {
        this._onClose();
        return;
      } else if (opcode === 0x9) {
        // Ping -> Pong
        const pong = Buffer.alloc(2 + data.length);
        pong[0] = 0x8a;
        pong[1] = data.length;
        data.copy(pong, 2);
        if (!this.socket.destroyed) this.socket.write(pong);
      } else if (opcode === 0x1 || opcode === 0x0) {
        this.fragBuffers.push(data);
        if (fin) {
          const full = this.fragBuffers.length === 1 ? this.fragBuffers[0] : Buffer.concat(this.fragBuffers);
          this.fragBuffers = [];
          try {
            const msg = JSON.parse(full.toString('utf8'));
            if (this.onMessage) this.onMessage(this, msg);
          } catch (_) {}
        }
      }
    }
  }
}

// --- Room State ---
// roomId -> { id, password, maxStudents, locked, teacher: WsClient, students: Map<peerId, WsClient> }
const rooms = new Map();

function sanitizeRoomId(raw) {
  return String(raw || '').trim().toUpperCase().replace(/[^A-Z0-9_-]/g, '').slice(0, 20);
}

function getRoomRoster(room) {
  return Array.from(room.students.values()).map((s) => ({
    id: s.id,
    name: s.name,
    micOn: s.micOn,
    camOn: s.camOn,
    handRaised: s.handRaised,
    device: s.device || ''
  }));
}

function broadcastRoom(room, obj, excludeId = null) {
  if (room.teacher && room.teacher.id !== excludeId) room.teacher.send(obj);
  for (const s of room.students.values()) {
    if (s.id !== excludeId) s.send(obj);
  }
}

function scheduleRoomExpiry(room) {
  if (room.expiryTimer) {
    clearTimeout(room.expiryTimer);
    room.expiryTimer = null;
  }
  const remaining = room.expiresAt - Date.now();
  if (remaining <= 0) {
    for (const s of room.students.values()) {
      s.send({ type: 'room_closed', message: 'Buổi học đã hết thời gian.' });
      s.roomId = null;
      setTimeout(() => s.close(1000, 'Room expired'), 300);
    }
    if (room.teacher) {
      room.teacher.send({ type: 'room_closed', message: 'Buổi học đã hết thời gian.' });
      room.teacher.roomId = null;
    }
    room.students.clear();
    rooms.delete(room.id);
    return;
  }
  // Cap setTimeout delay at 24h safe int32 max
  const delay = Math.min(remaining, 2147483647);
  room.expiryTimer = setTimeout(() => {
    const cur = rooms.get(room.id);
    if (cur === room) {
      if (Date.now() < room.expiresAt) {
        scheduleRoomExpiry(room);
      } else {
        for (const s of cur.students.values()) {
          s.send({ type: 'room_closed', message: 'Buổi học đã hết thời gian.' });
          s.roomId = null;
          setTimeout(() => s.close(1000, 'Room expired'), 300);
        }
        if (cur.teacher) {
          cur.teacher.send({ type: 'room_closed', message: 'Buổi học đã hết thời gian.' });
          cur.teacher.roomId = null;
        }
        cur.students.clear();
        rooms.delete(cur.id);
      }
    }
  }, delay);
}

function handleMessage(client, msg) {
  if (!msg || typeof msg.type !== 'string') return;
  client.lastSeen = Date.now();

  if (msg.type === 'hb') {
    client.send({ type: 'hb_ack' });
    return;
  }

  if (msg.type === 'leave_room') {
    handleDisconnect(client);
    client.roomId = null;
    return;
  }

  switch (msg.type) {
    case 'create_room': {
      // Single unified room 'MAIN' so Teacher and Student are always synchronized by Password only
      const roomId = 'MAIN';
      const password = String(msg.password || '').trim().slice(0, 32);
      const maxStudents = Math.min(5, Math.max(1, parseInt(msg.maxStudents || '3', 10)));
      const durationMinutes = Math.min(360, Math.max(15, parseInt(msg.durationMinutes || '120', 10) || 120));

      // If an active unexpired room with the same password exists, reclaim it instead of kicking students!
      if (rooms.has(roomId) && !msg.forceNew) {
        const existing = rooms.get(roomId);
        if (Date.now() < existing.expiresAt && existing.password === password) {
          client.role = 'teacher';
          client.roomId = roomId;
          client.name = String(msg.name || 'Thầy Hà').trim().slice(0, 40);
          existing.teacher = client;
          if (typeof msg.boardSharing === 'boolean') existing.boardSharing = msg.boardSharing;
          if (typeof msg.camOn === 'boolean') existing.teacherCamOn = msg.camOn;
          if (typeof msg.boardTrackId === 'string') existing.boardTrackId = msg.boardTrackId;
          if (typeof msg.camTrackId === 'string') existing.camTrackId = msg.camTrackId;
          client.send({
            type: 'room_reclaimed',
            roomId,
            password: existing.password,
            expiresAt: existing.expiresAt,
            durationMinutes: existing.durationMinutes,
            locked: existing.locked,
            peerId: client.id,
            roster: getRoomRoster(existing),
            iceServers: getIceServers()
          });
          for (const s of existing.students.values()) {
            s.send({ type: 'teacher_reconnected', teacherId: client.id, expiresAt: existing.expiresAt });
          }
          return;
        }
        if (existing.expiryTimer) { clearTimeout(existing.expiryTimer); existing.expiryTimer = null; }
        for (const s of existing.students.values()) {
          s.send({ type: 'room_closed', message: 'Giáo viên đã mở lại phòng học.' });
          s.roomId = null;
        }
        rooms.delete(roomId);
      }

      client.role = 'teacher';
      client.roomId = roomId;
      client.name = String(msg.name || 'Thầy Hà').trim().slice(0, 40);

      const savedExp = (msg.expiresAt && Number(msg.expiresAt) > Date.now())
        ? Number(msg.expiresAt)
        : (Date.now() + durationMinutes * 60 * 1000);

      const room = {
        id: roomId,
        password,
        maxStudents,
        durationMinutes,
        expiresAt: savedExp,
        expiryTimer: null,
        locked: false,
        teacher: client,
        kickedIds: new Set(),
        teacherCamOn: Boolean(msg.camOn),
        boardSharing: Boolean(msg.boardSharing),
        boardTrackId: msg.boardTrackId || '',
        camTrackId: msg.camTrackId || '',
        students: new Map()
      };
      rooms.set(roomId, room);
      scheduleRoomExpiry(room);
      client.send({
        type: 'room_created',
        roomId,
        password,
        maxStudents,
        durationMinutes: room.durationMinutes,
        expiresAt: room.expiresAt,
        peerId: client.id,
        iceServers: getIceServers()
      });
      break;
    }

    case 'reclaim_room': {
      const room = rooms.get('MAIN');
      if (!room || Date.now() >= room.expiresAt) {
        // Recreate room seamlessly with saved expiresAt if server restarted
        if (msg.expiresAt && Number(msg.expiresAt) > Date.now()) {
          handleMessage(client, { ...msg, type: 'create_room' });
        } else {
          client.send({ type: 'room_not_found' });
        }
        return;
      }
      client.role = 'teacher';
      client.roomId = 'MAIN';
      client.name = String(msg.name || 'Thầy Hà').trim().slice(0, 40);
      room.teacher = client;
      if (typeof msg.boardSharing === 'boolean') room.boardSharing = msg.boardSharing;
      if (typeof msg.camOn === 'boolean') room.teacherCamOn = msg.camOn;
      if (typeof msg.boardTrackId === 'string') room.boardTrackId = msg.boardTrackId;
      if (typeof msg.camTrackId === 'string') room.camTrackId = msg.camTrackId;
      client.send({
        type: 'room_reclaimed',
        roomId: room.id,
        password: room.password,
        expiresAt: room.expiresAt,
        durationMinutes: room.durationMinutes,
        locked: room.locked,
        peerId: client.id,
        roster: getRoomRoster(room),
        iceServers: getIceServers()
      });
      // Notify existing students of teacher's new WS peerId
      for (const s of room.students.values()) {
        s.send({ type: 'teacher_reconnected', teacherId: client.id, expiresAt: room.expiresAt });
      }
      break;
    }

    case 'extend_room': {
      const room = rooms.get(client.roomId) || rooms.get('MAIN');
      if (!room || client.role !== 'teacher') return;
      const addMin = Math.min(180, Math.max(5, parseInt(msg.addMinutes || '30', 10) || 30));
      room.expiresAt = Math.max(room.expiresAt, Date.now()) + addMin * 60 * 1000;
      room.durationMinutes = (room.durationMinutes || 120) + addMin;
      scheduleRoomExpiry(room);
      broadcastRoom(room, {
        type: 'room_extended',
        expiresAt: room.expiresAt,
        durationMinutes: room.durationMinutes
      });
      break;
    }

    case 'rejoin_signal': {
      const room = rooms.get('MAIN');
      if (!room || Date.now() >= room.expiresAt) {
        client.send({ type: 'room_closed', message: 'Buổi học đã kết thúc hoặc chưa mở.' });
        return;
      }
      if (msg.peerId && room.kickedIds && room.kickedIds.has(msg.peerId)) {
        client.send({ type: 'kicked', message: 'Giáo viên đã mời bạn ra khỏi phòng.' });
        return;
      }
      client.role = 'student';
      client.roomId = 'MAIN';
      if (msg.peerId && typeof msg.peerId === 'string') {
        client.id = msg.peerId.slice(0, 32);
      }
      client.name = String(msg.name || 'Học sinh').trim().slice(0, 40) || 'Học sinh';
      client.micOn = Boolean(msg.micOn);
      client.camOn = Boolean(msg.camOn);
      client.handRaised = Boolean(msg.handRaised);
      if (msg.device) client.device = String(msg.device).trim().slice(0, 48);
      room.students.set(client.id, client);
      client.send({
        type: 'signal_rejoined',
        teacherId: room.teacher ? room.teacher.id : null,
        teacherName: room.teacher ? room.teacher.name : 'Thầy Hà',
        expiresAt: room.expiresAt,
        boardSharing: room.boardSharing,
        teacherCamOn: room.teacherCamOn,
        iceServers: getIceServers()
      });
      if (room.teacher) {
        room.teacher.send({
          type: 'student_reconnected',
          student: {
            id: client.id,
            name: client.name,
            micOn: client.micOn,
            camOn: client.camOn,
            handRaised: client.handRaised,
            device: client.device || ''
          },
          roster: getRoomRoster(room)
        });
      }
      break;
    }

    case 'end_room': {
      const room = rooms.get(client.roomId) || rooms.get('MAIN');
      if (!room || client.role !== 'teacher') return;
      if (room.expiryTimer) { clearTimeout(room.expiryTimer); room.expiryTimer = null; }
      for (const s of room.students.values()) {
        s.send({ type: 'room_closed', message: 'Thầy Hà đã kết thúc buổi học.' });
        s.roomId = null;
        setTimeout(() => s.close(1000, 'Room closed'), 300);
      }
      room.students.clear();
      rooms.delete(room.id);
      client.roomId = null;
      break;
    }

    case 'join_room': {
      const roomId = 'MAIN';
      const room = rooms.get(roomId);
      if (!room) {
        client.send({ type: 'error', message: 'Chưa mở lớp học. Vui lòng chờ giáo viên mở phòng.' });
        return;
      }
      if (room.locked) {
        client.send({ type: 'error', message: 'Phòng học đã bị khóa bởi giáo viên.' });
        return;
      }
      if (room.password && String(msg.password || '').trim() !== room.password) {
        client.send({ type: 'error', message: 'Mật khẩu phòng học chưa đúng.' });
        return;
      }
      if (room.students.size >= room.maxStudents) {
        client.send({ type: 'error', message: `Phòng đã đủ tối đa ${room.maxStudents} học sinh.` });
        return;
      }

      client.role = 'student';
      client.roomId = roomId;
      client.name = String(msg.name || 'Học sinh').trim().slice(0, 40) || 'Học sinh';
      client.micOn = Boolean(msg.micOn);
      client.camOn = false; // Optional camera defaults OFF
      client.handRaised = false;
      client.device = String(msg.device || '').trim().slice(0, 48);
      room.students.set(client.id, client);

      client.send({
        type: 'joined_room',
        roomId,
        peerId: client.id,
        teacherId: room.teacher ? room.teacher.id : null,
        teacherName: room.teacher ? room.teacher.name : 'Thầy Hà',
        expiresAt: room.expiresAt,
        teacherCamOn: room.teacherCamOn,
        boardSharing: room.boardSharing,
        boardTrackId: room.boardTrackId,
        camTrackId: room.camTrackId,
        iceServers: getIceServers()
      });

      if (room.teacher) {
        room.teacher.send({
          type: 'student_joined',
          student: {
            id: client.id,
            name: client.name,
            micOn: client.micOn,
            camOn: client.camOn,
            handRaised: client.handRaised,
            device: client.device
          },
          roster: getRoomRoster(room)
        });
      }
      break;
    }

    case 'offer':
    case 'answer':
    case 'ice': {
      const room = rooms.get(client.roomId);
      if (!room || !msg.to) return;
      const target = (room.teacher && room.teacher.id === msg.to)
        ? room.teacher
        : room.students.get(msg.to);
      if (target) {
        target.send({
          type: msg.type,
          from: client.id,
          sdp: msg.sdp,
          candidate: msg.candidate
        });
      }
      break;
    }

    case 'board_state': {
      const room = rooms.get(client.roomId);
      if (!room || client.role !== 'teacher') return;
      room.boardSharing = Boolean(msg.sharing);
      broadcastRoom(room, {
        type: 'board_state',
        sharing: room.boardSharing
      }, client.id);
      break;
    }

    case 'teacher_cam_state': {
      const room = rooms.get(client.roomId);
      if (!room || client.role !== 'teacher') return;
      if (typeof msg.camOn === 'boolean') room.teacherCamOn = msg.camOn;
      if (typeof msg.boardTrackId === 'string') room.boardTrackId = msg.boardTrackId;
      if (typeof msg.camTrackId === 'string') room.camTrackId = msg.camTrackId;
      broadcastRoom(room, {
        type: 'teacher_cam_state',
        camOn: room.teacherCamOn,
        boardTrackId: room.boardTrackId,
        camTrackId: room.camTrackId
      }, client.id);
      break;
    }

    case 'media_state': {
      const room = rooms.get(client.roomId);
      if (!room) return;
      if (typeof msg.micOn === 'boolean') client.micOn = msg.micOn;
      if (typeof msg.camOn === 'boolean') client.camOn = msg.camOn;
      broadcastRoom(room, {
        type: 'roster_update',
        roster: getRoomRoster(room)
      });
      break;
    }

    case 'raise_hand': {
      const room = rooms.get(client.roomId);
      if (!room || client.role !== 'student') return;
      client.handRaised = Boolean(msg.raised);
      broadcastRoom(room, {
        type: 'hand_changed',
        studentId: client.id,
        studentName: client.name,
        raised: client.handRaised,
        roster: getRoomRoster(room)
      });
      break;
    }

    case 'chat': {
      const room = rooms.get(client.roomId);
      if (!room) return;
      const text = String(msg.text || '').trim().slice(0, 500);
      if (!text) return;
      broadcastRoom(room, {
        type: 'chat',
        fromId: client.id,
        fromName: client.name,
        role: client.role,
        text,
        ts: Date.now()
      });
      break;
    }

    case 'teacher_action': {
      const room = rooms.get(client.roomId);
      if (!room || client.role !== 'teacher') return;
      if (msg.action === 'lock_room') {
        room.locked = Boolean(msg.locked);
        client.send({ type: 'room_locked', locked: room.locked });
      } else if (msg.action === 'mute_all') {
        for (const s of room.students.values()) {
          s.micOn = false;
          s.send({ type: 'force_mute' });
        }
        client.send({ type: 'roster_update', roster: getRoomRoster(room) });
      } else if (msg.action === 'mute_student' && msg.targetId) {
        const s = room.students.get(msg.targetId);
        if (s) {
          s.micOn = false;
          s.send({ type: 'force_mute' });
          client.send({ type: 'roster_update', roster: getRoomRoster(room) });
        }
      } else if (msg.action === 'unmute_student' && msg.targetId) {
        const s = room.students.get(msg.targetId);
        if (s) {
          s.send({ type: 'request_unmute' });
        }
      } else if (msg.action === 'cam_on_student' && msg.targetId) {
        const s = room.students.get(msg.targetId);
        if (s) {
          s.send({ type: 'request_cam_on' });
        }
      } else if (msg.action === 'cam_off_student' && msg.targetId) {
        const s = room.students.get(msg.targetId);
        if (s) {
          s.camOn = false;
          s.send({ type: 'force_cam_off' });
          client.send({ type: 'roster_update', roster: getRoomRoster(room) });
        }
      } else if (msg.action === 'kick_student' && msg.targetId) {
        const s = room.students.get(msg.targetId);
        if (room.kickedIds) room.kickedIds.add(msg.targetId);
        if (s) {
          s.send({ type: 'kicked', message: 'Giáo viên đã mời bạn ra khỏi phòng.' });
          room.students.delete(s.id);
          s.roomId = null;
          // Give proxy 300ms to flush the 'kicked' message before closing socket
          setTimeout(() => s.close(1000, 'Kicked'), 300);
        }
        client.send({
          type: 'student_left',
          studentId: msg.targetId,
          roster: getRoomRoster(room)
        });
      }
      break;
    }
  }
}

function handleDisconnect(client) {
  if (!client.roomId) return;
  const room = rooms.get(client.roomId);
  if (!room) return;

  if (client.role === 'teacher') {
    if (room.teacher !== client) return; // Already reclaimed by new WS
    room.teacher = null;
    // Keep room alive until expiresAt! Never kick students when teacher drops network.
    for (const s of room.students.values()) {
      s.send({ type: 'teacher_offline', expiresAt: room.expiresAt });
    }
  } else if (client.role === 'student') {
    const cur = room.students.get(client.id);
    if (cur === client) {
      room.students.delete(client.id);
      if (room.teacher) {
        room.teacher.send({
          type: 'student_left',
          studentId: client.id,
          roster: getRoomRoster(room)
        });
      }
    }
  }
}

// --- HTTP Server ---
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml'
};

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  let fileName = 'index.html';
  if (urlPath === '/teacher' || urlPath === '/teacher.html') {
    fileName = 'teacher.html';
  } else if (urlPath !== '/' && urlPath !== '/index.html') {
    const clean = path.normalize(urlPath).replace(/^(\.\.[\/\\])+/, '');
    const candidate = path.join(PUBLIC_DIR, clean);
    if (fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
      const ext = path.extname(candidate);
      res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
      fs.createReadStream(candidate).pipe(res);
      return;
    }
  }

  const filePath = path.join(PUBLIC_DIR, fileName);
  if (!fs.existsSync(filePath)) {
    res.writeHead(404);
    res.end('Not Found');
    return;
  }
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store, no-cache, must-revalidate'
  });
  fs.createReadStream(filePath).pipe(res);
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }
  const accept = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );

  const client = new WsClient(socket);
  client.onMessage = handleMessage;
  client.onDisconnect = handleDisconnect;
  const pingTimer = setInterval(() => {
    if (client.closed) {
      clearInterval(pingTimer);
    } else if (Date.now() - client.lastSeen > 40000) {
      // Stale/zombie socket (tab closed without TCP FIN) -> clean up immediately
      clearInterval(pingTimer);
      client.close(1001, 'Timeout');
    } else {
      client.ping();
    }
  }, 15000);
});

server.listen(PORT, () => {
  console.log(`[LopToanThayHa-Online] Running at http://localhost:${PORT}`);
  console.log(`  - Student link: http://localhost:${PORT}/`);
  console.log(`  - Teacher test: http://localhost:${PORT}/teacher`);
});
