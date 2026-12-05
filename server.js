// Сервер комнат для онлайн-батла. Без внешних зависимостей (только стандартный Node.js).
// Говорит тем же протоколом, что ntfy, поэтому клиент игры менять не нужно:
//   POST /<топик>             — отправить сообщение (тело = текст, до 8 КБ)
//   GET  /<топик>/ws?since=…  — подписка по WebSocket; сообщения приходят как
//                               {"event":"message","message":"…","time":unix}
//   since: unix-секунды, "30s" или "5m" — переслать сообщения за этот период
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const MAX_BODY = 8192;     // клиент режет сообщения до 3,5 КБ
const KEEP_SEC = 120;      // сколько секунд хранить историю для since=
const topics = new Map();  // имя -> { subs: Set<Sock>, hist: [] }
let seq = 0;

function topic(name) {
  let t = topics.get(name);
  if (!t) { t = { subs: new Set(), hist: [] }; topics.set(name, t); }
  return t;
}
const nowSec = () => Math.floor(Date.now() / 1000);

// ---- минимальный WebSocket (текстовые кадры сервер -> клиент, ping/pong, close) ----
function frame(payload) {
  const data = Buffer.from(payload, 'utf8');
  let head;
  if (data.length < 126) head = Buffer.from([0x81, data.length]);
  else if (data.length < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(data.length, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(data.length), 2); }
  return Buffer.concat([head, data]);
}
class Sock {
  constructor(socket) { this.socket = socket; this.open = true; }
  get readyState() { return this.open ? 1 : 3; }
  send(text) { if (this.open) this.socket.write(frame(text)); }
  close() { if (!this.open) return; this.open = false; try { this.socket.end(Buffer.from([0x88, 0])); } catch (e) {} }
}

function publish(name, body) {
  const t = topic(name);
  const time = nowSec();
  const msg = { id: (++seq).toString(36) + Math.random().toString(36).slice(2, 6), time, event: 'message', topic: name, message: body };
  t.hist.push(msg);
  while (t.hist.length && t.hist[0].time < time - KEEP_SEC) t.hist.shift();
  const text = JSON.stringify(msg);
  for (const s of t.subs) s.send(text);
}

function sinceToSec(v) {
  if (!v) return null;
  const m = /^(\d+)([sm])$/.exec(v);
  if (m) return nowSec() - Number(m[1]) * (m[2] === 'm' ? 60 : 1);
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function subscribe(name, sock, since) {
  const t = topic(name);
  t.subs.add(sock);
  const from = sinceToSec(since);
  if (from !== null) for (const m of t.hist) if (m.time >= from) sock.send(JSON.stringify(m));
  const ping = setInterval(() => { if (sock.open) sock.socket.write(Buffer.from([0x89, 0])); }, 25000);
  const drop = () => {
    clearInterval(ping);
    sock.open = false;
    t.subs.delete(sock);
    if (!t.subs.size && !t.hist.length) topics.delete(name);
  };
  sock.socket.on('close', drop);
  sock.socket.on('error', drop);
  sock.socket.on('data', buf => {
    // клиенту нужны только закрытие и ping; остальные кадры игнорируем
    const op = buf[0] & 0x0f;
    if (op === 0x8) { sock.close(); drop(); }
    else if (op === 0x9) sock.socket.write(Buffer.from([0x8a, 0]));
  });
}

const cors = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
  'Access-Control-Allow-Headers': '*',
};

const server = http.createServer((req, res) => {
  for (const [k, v] of Object.entries(cors)) res.setHeader(k, v);
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const parts = new URL(req.url, 'http://x').pathname.split('/').filter(Boolean);
  if (req.method === 'GET' && parts.length === 0) { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (req.method === 'POST' && parts.length === 1) {
    let size = 0; const chunks = [];
    req.on('data', c => {
      size += c.length;
      if (size > MAX_BODY) { res.writeHead(413); res.end(); req.destroy(); }
      else chunks.push(c);
    });
    req.on('end', () => {
      if (size > MAX_BODY) return;
      publish(parts[0], Buffer.concat(chunks).toString('utf8'));
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
    });
    return;
  }
  res.writeHead(404); res.end();
});

server.on('upgrade', (req, socket) => {
  const u = new URL(req.url, 'http://x');
  const parts = u.pathname.split('/').filter(Boolean);
  const key = req.headers['sec-websocket-key'];
  if (parts.length !== 2 || parts[1] !== 'ws' || !key) { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  subscribe(parts[0], new Sock(socket), u.searchParams.get('since'));
});

server.listen(PORT, () => console.log('battle relay on port ' + PORT));
