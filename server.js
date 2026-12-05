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

// ===== 1. Вставить ПЕРЕД строкой: const server = http.createServer((req, res) => {

// ---- проверка подписки на канал: сайт присылает initData из Telegram Mini App ----
const BOT_TOKEN = process.env.BOT_TOKEN || '';
const SUB_CHANNEL = '@Me3fyBattle';

// проверяем подпись Telegram (алгоритм из документации Telegram Web Apps)
function checkInitData(initData) {
  const p = new URLSearchParams(initData);
  const hash = p.get('hash');
  if (!hash || !BOT_TOKEN) return null;
  p.delete('hash');
  const check = [...p.entries()].map(([k, v]) => k + '=' + v).sort().join('\n');
  const secret = crypto.createHmac('sha256', 'WebAppData').update(BOT_TOKEN).digest();
  const calc = crypto.createHmac('sha256', secret).update(check).digest('hex');
  if (calc !== hash) return null;
  if (Date.now() / 1000 - Number(p.get('auth_date') || 0) > 86400) return null; // старше суток
  try { return JSON.parse(p.get('user')).id; } catch (e) { return null; }
}

async function subApi(req, res) {
  if (req.method !== 'POST') { res.writeHead(404); return res.end(); }
  readJson(req, async (body) => {
    const uid = body && checkInitData(String(body.initData || ''));
    if (!uid) return json(res, 403, { ok: false, error: 'bad_signature' });
    try {
      const r = await fetch('https://api.telegram.org/bot' + BOT_TOKEN +
        '/getChatMember?chat_id=' + encodeURIComponent(SUB_CHANNEL) + '&user_id=' + uid);
      const d = await r.json();
      const st = d.ok && d.result ? d.result.status : '';
      json(res, 200, { ok: true, subscribed: ['member', 'administrator', 'creator'].includes(st) });
    } catch (e) {
      json(res, 502, { ok: false, error: 'telegram_unavailable' });
    }
  });
}



const server = http.createServer((req, res) => {
  for (const [k, v] of Object.entries(cors)) res.setHeader(k, v);
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const parts = new URL(req.url, 'http://x').pathname.split('/').filter(Boolean);
  if (parts[0] === 'sub') return subApi(req, res);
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
  if (parts[0] === 'api') return promoApi(req, res, parts.slice(1));
  res.writeHead(404); res.end();
});

// ---- промокоды: хранятся в памяти сервера ----
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const codes = new Map(); // code -> { coins, max, used, disabled, players: Set }

function json(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(obj));
}
function readJson(req, cb) {
  let size = 0; const chunks = [];
  req.on('data', c => { size += c.length; if (size <= 4096) chunks.push(c); });
  req.on('end', () => {
    if (size > 4096) return cb(null);
    try { cb(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')); } catch (e) { cb(null); }
  });
}
const ADMIN_TG_IDS = (process.env.ADMIN_TG_IDS || '').split(',').map(s => s.trim()).filter(Boolean);

function isAdmin(req) {
  const uid = checkInitData(String(req.headers['x-init-data'] || ''));
  return !!uid && ADMIN_TG_IDS.includes(String(uid));
}
function promoApi(req, res, p) {
  if (p[0] === 'admin') {
    if (!isAdmin(req)) return json(res, 403, { ok: false, error: 'forbidden' });
    if (req.method === 'GET' && p[1] === 'codes') {
      const list = [...codes.entries()].map(([code, c]) => ({ code, coins: c.coins, max: c.max, used: c.used, disabled: c.disabled }));
      return json(res, 200, { ok: true, codes: list });
    }
    if (req.method === 'POST' && p[1] === 'codes') {
      return readJson(req, b => {
        if (!b) return json(res, 400, { ok: false, error: 'bad json' });
        const code = String(b.code || '').trim().toUpperCase();
        const coins = Math.floor(Number(b.coins));
        const max = Math.floor(Number(b.max));
        if (!/^[A-Z0-9_-]{3,32}$/.test(code)) return json(res, 400, { ok: false, error: 'код: 3–32 символа A-Z, 0-9, _ -' });
        if (!(coins > 0 && coins <= 1e9)) return json(res, 400, { ok: false, error: 'монеты: число больше 0' });
        if (!(max > 0 && max <= 1e6)) return json(res, 400, { ok: false, error: 'лимит активаций: число больше 0' });
        if (codes.has(code)) return json(res, 409, { ok: false, error: 'такой код уже есть' });
        codes.set(code, { coins, max, used: 0, disabled: false, players: new Set() });
        return json(res, 200, { ok: true });
      });
    }
    if (req.method === 'POST' && p[1] === 'disable') {
      return readJson(req, b => {
        const c = b && codes.get(String(b.code || '').toUpperCase());
        if (!c) return json(res, 404, { ok: false, error: 'нет такого кода' });
        c.disabled = true;
        return json(res, 200, { ok: true });
      });
    }
    return json(res, 404, { ok: false });
  }
  if (req.method === 'POST' && p[0] === 'redeem') {
    return readJson(req, b => {
      if (!b || typeof b.player !== 'string' || b.player.length < 4 || b.player.length > 80) {
        return json(res, 400, { ok: false, error: 'нет игрока' });
      }
      const c = codes.get(String(b.code || '').trim().toUpperCase());
      if (!c || c.disabled) return json(res, 200, { ok: false, error: 'Неверный промокод' });
      if (c.players.has(b.player)) return json(res, 200, { ok: false, error: 'Этот промокод уже активирован' });
      if (c.used >= c.max) return json(res, 200, { ok: false, error: 'Лимит активаций исчерпан' });
      c.used++; c.players.add(b.player);
      return json(res, 200, { ok: true, coins: c.coins });
    });
  }
  return json(res, 404, { ok: false });
}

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
