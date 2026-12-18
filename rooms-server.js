/* باتل - سيرفر الغرف: WebSocket relay بسيط، من غير أي مكتبات */
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // بدون 0/O/1/I
const CODE_LEN = 5;
const MAX_HUMANS = 5;

const rooms = new Map(); // code -> {code, host, members:[], started, createdAt}

function newCode() {
  let c;
  do {
    c = '';
    for (let i = 0; i < CODE_LEN; i++) c += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
  } while (rooms.has(c));
  return c;
}

/* ---------- إطار WebSocket يدوي ---------- */
function wsFrame(str) {
  const payload = Buffer.from(str, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeUInt32BE(0, 2);
    header.writeUInt32BE(len, 6);
  }
  header[0] = 0x81; // FIN + text
  return Buffer.concat([header, payload]);
}

function send(ws, obj) {
  if (!ws || ws.destroyed) return;
  try { ws.write(wsFrame(JSON.stringify(obj))); } catch (e) { }
}

function parseFrames(state, buf, onMessage, onClose) {
  state.buf = Buffer.concat([state.buf, buf]);
  for (;;) {
    const b = state.buf;
    if (b.length < 2) return;
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) {
      if (b.length < 4) return;
      len = b.readUInt16BE(2); off = 4;
    } else if (len === 127) {
      if (b.length < 10) return;
      const hi = b.readUInt32BE(2), lo = b.readUInt32BE(6);
      len = hi * 4294967296 + lo; off = 10;
    }
    const maskLen = masked ? 4 : 0;
    if (b.length < off + maskLen + len) return;
    const mask = masked ? b.slice(off, off + 4) : null;
    off += maskLen;
    const payload = Buffer.from(b.slice(off, off + len));
    if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    state.buf = b.slice(off + len);
    if (opcode === 0x8) { onClose(); return; }
    if (opcode === 0x9) { /* ping */ continue; }
    if (opcode === 0x1) {
      try { onMessage(payload.toString('utf8')); } catch (e) { }
    }
  }
}

/* ---------- المنطق ---------- */
function roomState(room) {
  return {
    code: room.code,
    started: !!room.started,
    host: room.host && room.host.slot,
    players: room.members.map(function (m) { return { slot: m.slot, name: m.name, bot: false }; })
  };
}

function broadcast(room, obj, except) {
  room.members.forEach(function (m) { if (m.ws !== except) send(m.ws, obj); });
}

function leave(ws) {
  const room = ws.room;
  if (!room) return;
  room.members = room.members.filter(function (m) { return m.ws !== ws; });
  if (room.members.length === 0) { rooms.delete(room.code); return; }
  if (room.host === ws) {
    /* الهوست خرج: الغرفة تتقفل */
    broadcast(room, { t: 'closed', msg: 'الهوست خرج' });
    room.members.forEach(function (m) { m.ws.room = null; });
    rooms.delete(room.code);
    return;
  }
  broadcast(room, { t: 'lobby', state: roomState(room) });
}

function handle(ws, raw) {
  let m;
  try { m = JSON.parse(raw); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;

  if (m.t === 'ping') { send(ws, { t: 'pong', ts: m.ts || 0 }); return; }

  if (m.t === 'create') {
    if (ws.room) leave(ws);
    const code = newCode();
    const room = { code: code, host: ws, members: [], started: false, createdAt: Date.now() };
    rooms.set(code, room);
    ws.room = room;
    const slot = 0;
    ws.slot = slot;
    room.members.push({ ws: ws, slot: slot, name: String(m.name || 'لاعب').slice(0, 14) });
    send(ws, { t: 'created', code: code, slot: slot, state: roomState(room) });
    return;
  }

  if (m.t === 'join') {
    const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, CODE_LEN);
    const room = rooms.get(code);
    if (!room) { send(ws, { t: 'err', msg: 'الكود غلط' }); return; }
    if (room.started) { send(ws, { t: 'err', msg: 'الجولة بدأت خلاص' }); return; }
    if (room.members.length >= MAX_HUMANS) { send(ws, { t: 'err', msg: 'الغرفة مليانة' }); return; }
    if (ws.room) leave(ws);
    let slot = 0;
    const used = room.members.map(function (x) { return x.slot; });
    while (used.indexOf(slot) >= 0) slot++;
    ws.room = room;
    ws.slot = slot;
    room.members.push({ ws: ws, slot: slot, name: String(m.name || 'لاعب').slice(0, 14) });
    send(ws, { t: 'joined', code: code, slot: slot, state: roomState(room) });
    broadcast(room, { t: 'lobby', state: roomState(room) });
    return;
  }

  const room = ws.room;
  if (!room) return;

  if (m.t === 'start') {
    if (room.host !== ws) return;
    room.started = true;
    broadcast(room, { t: 'start', state: roomState(room), seed: m.seed | 0, humans: room.members.length });
    return;
  }
  if (m.t === 'input') { /* من الضيف للهوست */
    if (room.host !== ws) send(room.host, { t: 'input', slot: ws.slot, x: +m.x || 0, y: +m.y || 0, f: m.f ? 1 : 0, a: +m.a || 0 });
    return;
  }
  if (m.t === 'snap' || m.t === 'end' || m.t === 'lobby') {
    if (room.host !== ws) return;
    broadcast(room, m, ws);
    if (m.t === 'end') { room.started = false; }
    return;
  }
  if (m.t === 'leave') { leave(ws); return; }
}

const server = http.createServer(function (req, res) {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, uptime: Math.round(process.uptime()) }));
    return;
  }
  res.writeHead(404); res.end('not found');
});

server.on('upgrade', function (req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  socket.setNoDelay(true);
  const state = { buf: Buffer.alloc(0) };
  socket.on('data', function (d) { parseFrames(state, d, function (msg) { handle(socket, msg); }, function () { socket.destroy(); }); });
  socket.on('close', function () { leave(socket); });
  socket.on('error', function () { leave(socket); });
  socket.room = null;
  socket.slot = -1;
  send(socket, { t: 'hello', v: 1 });
});

server.listen(PORT, function () {
  console.log('batl rooms server on ' + PORT);
});
