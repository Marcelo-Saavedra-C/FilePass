const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const fs = require('fs');
const os = require('os');
const { pipeline } = require('stream');
const { WebSocketServer } = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

// Solo se publican los archivos de la web
const PUBLIC = ['app.js', 'styles.css', 'manifest.json', 'sw.js', 'icon-192.png', 'icon-512.png'];
PUBLIC.forEach((f) => app.get('/' + f, (req, res) => res.sendFile(path.join(__dirname, f))));
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));

const online = new Map(); // código -> conexión
const known = new Map();  // código -> id, para avisar a quien no está conectado
const missed = new Map(); // código -> { id, list } de envíos que no llegaron

function miss(code, from) {
  const id = known.get(code);
  if (!id || id === from.uid) return false;
  const old = missed.get(code);
  const list = (old?.id === id ? old.list : []).filter((n) => n.id !== from.uid);
  list.push({ id: from.uid, code: from.code, name: from.name, count: from.files.length, at: Date.now() });
  missed.set(code, { id, list: list.slice(-20) });
  const target = online.get(code);
  if (target?.uid === id) { send(target, { type: 'MISSED', list: missed.get(code).list }); missed.delete(code); }
  return true;
}

const hits = new Map();   // IP -> envíos recientes

// Carpetas compartidas: temporales, se borran a las 24 h o al reiniciarse el servidor
const boxes = new Map(); // id del dueño -> { code, salt, hash, files }
const DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'filepass-'));
const MB = 1024 * 1024;
const sha = (s) => crypto.createHash('sha256').update(String(s)).digest('hex');
const scrypt = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const used = (list) => list.reduce((n, f) => n + f.size, 0);
const allFiles = () => [...boxes.values()].flatMap((b) => b.files);
const drop = (f) => fs.rm(path.join(DIR, f.id), { force: true }, () => {});
const ipOf = (req) => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0];

app.post('/box/file', (req, res) => {
  const uid = sha(req.get('x-secret'));
  const code = req.get('x-code');
  if (online.get(code)?.uid !== uid) return res.status(403).send('Sesión no válida, recarga la página');
  const id = crypto.randomBytes(16).toString('hex');
  const out = fs.createWriteStream(path.join(DIR, id));
  const mine = boxes.get(uid)?.files || [];
  let size = 0;
  pipeline(req, async function* (src) {
    for await (const chunk of src) {
      size += chunk.length;
      if (size > 50 * MB || used(mine) + size > 200 * MB || used(allFiles()) + size > 500 * MB) throw new Error('lleno');
      yield chunk;
    }
  }, out, (err) => {
    if (err) { drop({ id }); return res.headersSent || res.status(413).send('Límite: 50 MB por archivo y 200 MB por carpeta'); }
    const box = boxes.get(uid) || { files: [] };
    const pass = decodeURIComponent(req.get('x-pass') || '');
    box.code = code;
    box.salt = crypto.randomBytes(8).toString('hex');
    box.hash = pass ? scrypt(pass, box.salt) : null;
    box.files.push({ id, size, name: String(req.query.name).slice(0, 200), at: Date.now() });
    boxes.set(uid, box);
    res.sendStatus(201);
  });
});

app.post('/box/open', express.json(), (req, res) => {
  if (tooMany('box' + ipOf(req))) return res.status(429).send('Demasiados intentos, espera un minuto');
  const box = [...boxes.values()].find((b) => b.code === req.body?.code && b.files.length);
  if (!box) return res.status(404).send('Ese código no tiene archivos compartidos');
  if (box.hash && scrypt(String(req.body.pass || ''), box.salt) !== box.hash) return res.status(401).send('Esta carpeta es privada: contraseña incorrecta o vacía');
  res.json(box.files.map(({ id, name, size }) => ({ id, name, size })));
});

// El id es aleatorio y solo se entrega a quien pudo abrir la carpeta
app.get('/box/file/:id', (req, res) => {
  const f = allFiles().find((x) => x.id === req.params.id);
  if (!f) return res.sendStatus(404);
  res.download(path.join(DIR, f.id), f.name);
});

app.post('/box/mine', (req, res) => {
  const box = boxes.get(sha(req.get('x-secret')));
  res.json((box?.files || []).map(({ id, name, size }) => ({ id, name, size })));
});

app.delete('/box/file/:id', (req, res) => {
  const uid = sha(req.get('x-secret'));
  const box = boxes.get(uid);
  const f = box?.files.find((x) => x.id === req.params.id);
  if (!f) return res.sendStatus(404);
  drop(f);
  box.files = box.files.filter((x) => x !== f);
  if (!box.files.length) boxes.delete(uid);
  res.sendStatus(204);
});

app.delete('/box', (req, res) => {
  const uid = sha(req.get('x-secret'));
  boxes.get(uid)?.files.forEach(drop);
  boxes.delete(uid);
  res.sendStatus(204);
});

setInterval(() => boxes.forEach((b, uid) => {
  b.files = b.files.filter((f) => Date.now() - f.at < 86400000 || drop(f));
  if (!b.files.length) boxes.delete(uid);
}), 600000);

const send = (ws, msg) => ws && ws.readyState === 1 && ws.send(JSON.stringify(msg));

async function iceServers() {
  const stun = [{ urls: 'stun:stun.cloudflare.com:3478' }];
  const { TURN_KEY_ID: id, TURN_API_TOKEN: token } = process.env;
  if (!id || !token) return stun;
  try {
    const r = await fetch(`https://rtc.live.cloudflare.com/v1/turn/keys/${id}/credentials/generate-ice-servers`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ ttl: 14400 }),
      signal: AbortSignal.timeout(8000),
    });
    if (!r.ok) throw new Error('Cloudflare respondió ' + r.status);
    const servers = [].concat((await r.json()).iceServers);
    // Los navegadores bloquean el puerto 53
    return servers.map((s) => ({ ...s, urls: [].concat(s.urls).filter((u) => !/:53(\?|$)/.test(u)) }));
  } catch (e) {
    console.error('TURN:', e.message);
    return stun;
  }
}

function unlink(ws, reason) {
  const other = ws.peer;
  clearTimeout(ws.timer);
  if (!other) return;
  clearTimeout(other.timer);
  ws.peer = other.peer = null;
  ws.accepted = other.accepted = false;
  send(other, { type: 'ENDED', reason });
}

function tooMany(ip) {
  const now = Date.now();
  const list = (hits.get(ip) || []).filter((t) => now - t < 60000);
  list.push(now);
  hits.set(ip, list);
  return list.length > 8;
}

wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0];
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));
  ws.on('error', () => {});

  ws.on('message', async (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;

    if (m.type === 'HELLO') {
      if (ws.code || typeof m.secret !== 'string' || m.secret.length < 20) return;
      // La identidad sale de un secreto: nadie puede hacerse pasar por un contacto
      ws.uid = crypto.createHash('sha256').update(m.secret).digest('hex');
      let code = String(m.code);
      const old = online.get(code);
      if (old && old.uid === ws.uid) { unlink(old, 'Se abrió en otra pestaña'); old.close(4000); }
      else if (old || [...boxes].some(([uid, b]) => b.code === code && uid !== ws.uid) || !/^\d{9}$/.test(code)) {
        do code = String(crypto.randomInt(100000000, 1000000000)); while (online.has(code) || [...boxes.values()].some((b) => b.code === code));
      }
      ws.code = code;
      ws.name = String(m.name || 'Equipo').slice(0, 30);
      online.set(code, ws);
      known.set(code, ws.uid);
      send(ws, { type: 'WELCOME', code });
      const notes = missed.get(code);
      if (notes?.id === ws.uid) { send(ws, { type: 'MISSED', list: notes.list }); missed.delete(code); }
      return;
    }
    if (!ws.code) return;

    if (m.type === 'REQUEST') {
      const target = online.get(String(m.to));
      const fail = (reason) => send(ws, { type: 'ENDED', reason });
      if (tooMany(ip)) return fail('Demasiados intentos, espera un minuto');
      if (target === ws || ws.peer) return fail('No puedes enviar ahora a ese código');
      ws.files = [].concat(m.files || []).slice(0, 50).map((f) => ({ name: String(f.name).slice(0, 200), size: Number(f.size) || 0 }));
      if (!target) return fail(miss(String(m.to), ws) ? 'No está conectado. Le dejamos un aviso' : 'Ese código no está conectado');
      if (target.peer) { miss(target.code, ws); return fail('Está ocupado. Le dejamos un aviso'); }
      ws.peer = target;
      target.peer = ws;
      ws.sender = true;
      target.sender = false;
      send(target, { type: 'INCOMING', from: { id: ws.uid, code: ws.code, name: ws.name }, files: ws.files });
      ws.timer = setTimeout(() => { unlink(ws, 'Sin respuesta'); miss(target.code, ws); send(ws, { type: 'ENDED', reason: 'Sin respuesta' }); }, 60000);
    } else if (m.type === 'NUDGE') {
      const target = online.get(String(m.to));
      const ok = target && !tooMany(ip);
      if (ok) send(target, { type: 'NUDGE', from: { id: ws.uid, code: ws.code, name: ws.name } });
      send(ws, { type: 'INFO', text: ok ? 'Le pedimos que lo reenvíe' : 'No está conectado ahora, intenta más tarde' });
    } else if (m.type === 'ACCEPT') {
      const from = ws.peer;
      if (!from || ws.sender || ws.accepted) return;
      ws.accepted = from.accepted = true;
      clearTimeout(from.timer);
      const ice = await iceServers(); // credenciales solo si el receptor aceptó
      if (ws.peer !== from) return;
      send(ws, { type: 'START', initiator: false, iceServers: ice });
      send(from, { type: 'START', initiator: true, iceServers: ice });
    } else if (m.type === 'SIGNAL' && ws.accepted) {
      send(ws.peer, { type: 'SIGNAL', data: m.data });
    } else if (m.type === 'END') {
      unlink(ws, ws.sender ? 'El emisor canceló' : 'El receptor no aceptó o canceló');
    }
  });

  ws.on('close', () => {
    unlink(ws, 'El otro equipo se desconectó');
    if (online.get(ws.code) === ws) online.delete(ws.code);
  });
});

// Mantiene vivas las conexiones y limpia las muertas
setInterval(() => wss.clients.forEach((ws) => {
  if (!ws.isAlive) return ws.terminate();
  ws.isAlive = false;
  ws.ping();
}), 30000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`FilePass en http://localhost:${PORT}`));
