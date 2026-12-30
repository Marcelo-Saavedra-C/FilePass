const $ = (id) => document.getElementById(id);
const CHUNK = 64 * 1024, MAX_BUFFER = 4 * 1024 * 1024;

const load = (k, d) => { try { return JSON.parse(localStorage.getItem(k)) ?? d; } catch { return d; } };
const save = (k, v) => localStorage.setItem(k, JSON.stringify(v));

const me = load('me', null) || {
  secret: Array.from(crypto.getRandomValues(new Uint8Array(24)), (b) => b.toString(16)).join(''),
  name: /Android/i.test(navigator.userAgent) ? 'Celular Android' : 'PC',
};
const contacts = load('contacts', {}); // id -> nombre
const blocked = load('blocked', {});

let ws, pc, channel, files = [], incoming, gotAll = false, busy = false, queue = Promise.resolve();

const tx = (msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const status = (t) => ($('statusText').textContent = t);
const mb = (n) => (n / 1048576).toFixed(1) + ' MB';
const total = (list) => list.reduce((n, f) => n + f.size, 0);
const pretty = (c) => String(c || '').replace(/(\d{3})(?=\d)/g, '$1 ');
const digits = (id) => $(id).value.replace(/\D/g, '');
const el = (tag, props, ...kids) => { const n = Object.assign(document.createElement(tag), props); n.append(...kids); return n; };
for (const [id, v] of Object.entries(contacts)) if (typeof v === 'string') contacts[id] = { name: v };

function connect() {
  ws = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}`);
  ws.onopen = () => tx({ type: 'HELLO', secret: me.secret, code: me.code, name: me.name });
  ws.onmessage = (e) => { const m = JSON.parse(e.data); queue = queue.then(() => handle(m)).catch(fail); };
  ws.onclose = (e) => {
    $('statusIndicator').classList.remove('connected');
    if (e.code === 4000) return status('FilePass está abierto en otra pestaña');
    reset('Reconectando…');
    setTimeout(connect, 3000);
  };
}

async function handle(m) {
  if (m.type === 'WELCOME') {
    me.code = m.code; save('me', me);
    $('myCode').textContent = pretty(m.code);
    $('statusIndicator').classList.add('connected');
    status('Listo');
  } else if (m.type === 'MISSED') {
    for (const n of m.list.filter((n) => allowed(n.id))) notes[n.id] = n;
    save('notes', notes);
    drawNotes();
    notify('Intentaron enviarte archivos');
  } else if (m.type === 'NUDGE') {
    if (!allowed(m.from.id)) return;
    $('to').value = pretty(m.from.code);
    tab('send');
    status(`${contacts[m.from.id]?.name || m.from.name} pide tus archivos: elígelos y pulsa Enviar`);
    notify('Te piden reenviar archivos');
  } else if (m.type === 'INFO') {
    status(m.text);
  } else if (m.type === 'INCOMING') {
    const { id } = m.from;
    // Bloqueados y desconocidos (en modo "solo contactos") se rechazan en silencio
    if (blocked[id] || ($('onlyContacts').checked && !contacts[id])) return tx({ type: 'END' });
    delete notes[id]; save('notes', notes); drawNotes();
    incoming = m; busy = true;
    if (contacts[id]) { contacts[id].code = m.from.code; save('contacts', contacts); drawList(); }
    $('askText').textContent = `${contacts[id]?.name || m.from.name} (${pretty(m.from.code)}) quiere enviarte ${m.files.length} archivo(s), ${mb(total(m.files))}: ${m.files.map((f) => f.name).join(', ')}`;
    $('trust').classList.toggle('hidden', !!contacts[id]); // ya es contacto
    $('ask').classList.remove('hidden');
    notify($('askText').textContent);
  } else if (m.type === 'START') {
    await start(m);
  } else if (m.type === 'SIGNAL' && pc) {
    if (m.data.sdp) {
      await pc.setRemoteDescription(m.data.sdp);
      if (m.data.sdp.type === 'offer') {
        await pc.setLocalDescription();
        tx({ type: 'SIGNAL', data: { sdp: pc.localDescription } });
      }
    } else await pc.addIceCandidate(m.data.candidate);
  } else if (m.type === 'ENDED') {
    reset(m.reason);
  }
}

async function start({ initiator, iceServers }) {
  pc = new RTCPeerConnection({ iceServers });
  pc.onicecandidate = (e) => e.candidate && tx({ type: 'SIGNAL', data: { candidate: e.candidate } });
  pc.onconnectionstatechange = () => pc && pc.connectionState === 'failed' && fail();
  status('Conectando los equipos…');
  if (!initiator) return (pc.ondatachannel = (e) => receive(e.channel));
  channel = pc.createDataChannel('file');
  channel.binaryType = 'arraybuffer';
  channel.onopen = () => sendFile().catch(fail);
  channel.onmessage = (e) => {
    if (e.data !== 'OK') return;
    finish('Envío completado. Puedes elegir otros archivos');
    picked.file = picked.file.filter((f) => !files.includes(f));
    preview('file');
  };
  await pc.setLocalDescription();
  tx({ type: 'SIGNAL', data: { sdp: pc.localDescription } });
}

async function sendFile() {
  const ch = channel, list = files, all = total(list) || 1;
  let sent = 0;
  status('Enviando…');
  ch.bufferedAmountLowThreshold = MAX_BUFFER / 2;
  for (const f of list) {
    for (let off = 0; off < f.size; off += CHUNK) {
      const data = await f.slice(off, off + CHUNK).arrayBuffer();
      if (ch.readyState !== 'open') return;
      if (ch.bufferedAmount > MAX_BUFFER) await new Promise((ok) => (ch.onbufferedamountlow = ok));
      ch.send(data);
      sent += data.byteLength;
      $('bar').value = sent / all;
    }
  }
}

function receive(ch) {
  channel = ch;
  ch.binaryType = 'arraybuffer';
  const list = incoming.files, all = total(list) || 1;
  let i = 0, got = 0, sum = 0, parts = [];
  // Cierra cada archivo completo (también los vacíos) y pasa al siguiente
  const flush = () => {
    while (i < list.length && got >= list[i].size) {
      received.push({ name: list[i].name, size: list[i].size, url: URL.createObjectURL(new Blob(parts)) });
      showReceived();
      parts = []; got = 0; i++;
    }
    if (i === list.length && !gotAll) {
      gotAll = true;
      ch.send('OK');
      notify('Archivos recibidos: ' + list.length);
      status('Archivos recibidos');
    }
  };
  ch.onopen = () => { status('Recibiendo…'); flush(); };
  ch.onmessage = (e) => {
    parts.push(e.data);
    got += e.data.byteLength;
    sum += e.data.byteLength;
    $('bar').value = sum / all;
    flush();
  };
}

function finish(text) { tx({ type: 'END' }); reset(text); }
function fail(e) { console.error(e); finish('No se pudo conectar. Intenta de nuevo'); }

function reset(text) {
  const old = pc;
  pc = channel = incoming = null;
  busy = false;
  if (old) setTimeout(() => old.close(), 1000);
  $('ask').classList.add('hidden');
  $('cancel').classList.add('hidden');
  $('sendBtn').disabled = false;
  $('bar').value = 0;
  status(gotAll ? 'Archivos recibidos' : text);
}

async function notify(body) {
  if (!document.hidden || window.Notification?.permission !== 'granted') return;
  const reg = await navigator.serviceWorker.ready;
  reg.showNotification('FilePass', { body, icon: 'icon-192.png', tag: 'filepass' });
}

const notes = load('notes', {}); // envíos que no llegaron
const allowed = (id) => !blocked[id] && (!$('onlyContacts').checked || contacts[id]);

function drawNotes() {
  const list = Object.values(notes).sort((a, b) => b.at - a.at);
  $('missed').classList.toggle('hidden', !list.length);
  $('notes').replaceChildren(...list.map((n) => {
    const remove = () => { delete notes[n.id]; save('notes', notes); drawNotes(); };
    const when = new Date(n.at).toLocaleString('es-CL', { dateStyle: 'short', timeStyle: 'short' });
    return el('li', {},
      el('div', {}, el('strong', {}, contacts[n.id]?.name || n.name), el('small', {}, `${pretty(n.code)} · ${n.count} archivo(s) · ${when}`)),
      el('button', { className: 'mini', onclick: () => { tx({ type: 'NUDGE', to: n.code }); } }, 'Pedir reenvío'),
      el('button', { className: 'mini', onclick: remove }, 'Descartar'));
  }));
}

let received = [];

// Misma vista para recibidos y descargas: se marcan archivos y se bajan juntos
function gallery(box, items) {
  const chosen = new Set();
  const get = el('button', { className: 'btn btn-success', disabled: true }, 'Descargar seleccionados');
  const all = el('button', { className: 'mini' }, 'Seleccionar todo');
  const paint = () => {
    get.disabled = !chosen.size;
    get.textContent = chosen.size ? `Descargar seleccionados (${chosen.size})` : 'Descargar seleccionados';
    all.textContent = chosen.size === items.length ? 'Quitar selección' : 'Seleccionar todo';
  };
  const rows = items.map((f) => {
    const check = el('input', { type: 'checkbox', ariaLabel: 'Seleccionar ' + f.name });
    const item = tile(f.name, f.size, check);
    check.onchange = () => { check.checked ? chosen.add(f) : chosen.delete(f); paint(); };
    item.onclick = (e) => { if (e.target !== check) check.click(); };
    item.draggable = true;
    item.ondragstart = (e) => e.dataTransfer.setData('DownloadURL', `application/octet-stream:${f.name.replaceAll(':', '-')}:${f.url}`);
    return item;
  });
  all.onclick = () => {
    const mark = chosen.size !== items.length;
    for (const row of rows) { const c = row.querySelector('input'); if (c.checked !== mark) c.click(); }
  };
  get.onclick = async () => {
    for (const f of [...chosen]) {
      el('a', { href: f.url, download: f.name }).click();
      await new Promise((ok) => setTimeout(ok, 700));
    }
  };
  const view = el('button', { className: 'mini viewbtn' });
  box.replaceChildren(el('div', { className: 'toolbar' }, all, view), el('ul', { className: 'picked' }, ...rows), get);
  setView(load('view', 'grid'));
}

function showReceived() {
  gallery($('downloads'), received);
  $('downloads').prepend(el('h2', {}, `Recibidos (${received.length})`));
  $('downloads').append(el('button', { className: 'btn ghost', onclick: () => { received = []; $('downloads').replaceChildren(); } }, 'Limpiar recibidos'));
}

function setView(view) {
  document.body.classList.toggle('list', view === 'list');
  for (const b of document.querySelectorAll('.viewbtn')) b.textContent = view === 'list' ? '▦ Ver como cuadros' : '☰ Ver como lista';
  save('view', view);
}

function drawList() {
  const button = (text, onclick) => el('button', { className: 'mini', onclick }, text);
  const row = (name, code, ...actions) => el('li', {}, el('div', {}, el('strong', {}, name), code ? el('button', { className: 'copy', onclick: (e) => copy(code, e.target) }, pretty(code) + ' 📋') : el('small', {}, 'Código aún desconocido')), ...actions);
  const store = () => { save('contacts', contacts); save('blocked', blocked); drawList(); };
  $('people').replaceChildren(
    ...Object.entries(contacts).map(([id, c]) => row(c.name, c.code,
      button('Enviar', () => { $('to').value = pretty(c.code); tab('send'); }),
      button('Renombrar', () => {
        const input = el('input', { value: c.name, maxLength: 30 });
        input.onchange = () => { c.name = input.value.trim() || c.name; store(); };
        input.onblur = drawList;
        $('people').querySelector(`[data-id="${id}"] strong`).replaceChildren(input);
        input.focus();
      }),
      Object.assign(button('Quitar', () => { delete contacts[id]; store(); }), { className: 'mini danger' }))),
    ...Object.entries(blocked).map(([id, name]) => row(name + ' (bloqueado)', '', button('Desbloquear', () => { delete blocked[id]; store(); }))));
  Object.keys(contacts).forEach((id, n) => ($('people').children[n].dataset.id = id));
}

const picked = { file: [], boxFiles: [] };

function tile(name, size, ...actions) {
  const ext = name.includes('.') ? name.split('.').pop().toLowerCase() : '';
  const icon = /^(jpe?g|png|gif|webp|heic)$/.test(ext) ? '🖼️' : /^(mp4|mov|mkv|avi)$/.test(ext) ? '🎬' : /^(mp3|wav|ogg|m4a)$/.test(ext) ? '🎵' : /^(zip|rar|7z)$/.test(ext) ? '🗜️' : '📄';
  return el('li', { className: 'tile', title: name }, el('span', { className: 'icon' }, icon), el('span', { className: 'fname' }, name), el('small', {}, size < 1048576 ? Math.ceil(size / 1024) + ' KB' : mb(size)), ...actions);
}

function preview(id) {
  $(id + 'List').replaceChildren(...picked[id].map((f) => tile(f.name, f.size,
    el('button', { className: 'x', title: 'Quitar', ariaLabel: 'Quitar ' + f.name, onclick: () => { picked[id] = picked[id].filter((x) => x !== f); preview(id); } }, '✕'))));
}

// Suma a lo ya elegido, sin repetir
function add(id) {
  const key = (f) => f.name + f.size + f.lastModified;
  const have = new Set(picked[id].map(key));
  picked[id].push(...[...$(id).files].filter((f) => !have.has(key(f))));
  $(id).value = '';
  preview(id);
}

async function loadMine() {
  try {
    const list = await (await api('/box/mine', { method: 'POST', headers: { 'x-secret': me.secret } })).json();
    $('mineList').replaceChildren(...list.map((f) => tile(f.name, f.size,
      el('button', { className: 'x', title: 'Eliminar', ariaLabel: 'Eliminar ' + f.name, onclick: async () => {
        try { await api('/box/file/' + f.id, { method: 'DELETE', headers: { 'x-secret': me.secret } }); } catch (e) { $('boxMsg').textContent = e.message; }
        loadMine();
      } }, '✕'))));
    $('mineTitle').textContent = list.length ? 'En mi carpeta (' + list.length + ')' : 'Mi carpeta está vacía';
  } catch (e) { $('boxMsg').textContent = e.message; }
}

async function copy(code, target) {
  try { await navigator.clipboard.writeText(code); }
  catch {
    const box = el('textarea', { value: code });
    document.body.append(box);
    box.select();
    const ok = document.execCommand('copy');
    box.remove();
    if (!ok) return;
  }
  const before = target.textContent;
  if (before === '¡Copiado!') return;
  target.textContent = '¡Copiado!';
  setTimeout(() => (target.textContent = before), 1500);
}

function tab(name) {
  if (name === 'box') loadMine();
  for (const t of ['send', 'box', 'get']) {
    $(t + 'Panel').classList.toggle('hidden', t !== name);
    $(t + 'Tab').classList.toggle('active', t === name);
  }
}

async function api(url, options) {
  let r;
  try { r = await fetch(url, options); }
  catch {
    // Un corte momentáneo: espera y reintenta una vez (no al subir, para no duplicar archivos)
    const retry = !url.startsWith('/box/file');
    if (retry) await new Promise((ok) => setTimeout(ok, 3000));
    try { if (retry) r = await fetch(url, options); } catch {}
    if (!r) throw new Error('No se pudo contactar al servidor. Revisa tu conexión, espera un minuto e inténtalo de nuevo');
  }
  if (!r.ok) throw new Error(await r.text());
  return r;
}

async function upload() {
  const list = [...picked.boxFiles];
  const pass = $('private').checked ? $('boxPass').value : '';
  if (!list.length) return ($('boxMsg').textContent = 'Elige al menos un archivo');
  if ($('private').checked && !pass) return ($('boxMsg').textContent = 'Escribe una contraseña');
  try {
    for (const f of list) {
      $('boxMsg').textContent = 'Subiendo ' + f.name + '…';
      await api('/box/file?name=' + encodeURIComponent(f.name), { method: 'POST', body: f, headers: { 'x-secret': me.secret, 'x-code': me.code, 'x-pass': encodeURIComponent(pass), 'content-type': 'application/octet-stream' } });
      picked.boxFiles = picked.boxFiles.filter((x) => x !== f);
      preview('boxFiles');
      await loadMine();
    }
    $('boxMsg').textContent = 'Listo. Comparte tu código ' + pretty(me.code) + (pass ? ' y la contraseña' : '');
  } catch (e) { $('boxMsg').textContent = e.message; }
}

async function openBox() {
  $('remote').textContent = 'Buscando…';
  try {
    const r = await api('/box/open', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ code: digits('from'), pass: $('fromPass').value }) });
    const list = await r.json();
    gallery($('remote'), list.map((f) => ({ name: f.name, size: f.size, url: location.origin + '/box/file/' + f.id })));
  } catch (e) { $('remote').textContent = e.message; }
}

function answer(kind) {
  if (!incoming) return;
  const { id, name } = incoming.from;
  if (kind === 'trust') { contacts[id] = { name, code: incoming.from.code }; save('contacts', contacts); }
  if (kind === 'block') { blocked[id] = name; save('blocked', blocked); delete contacts[id]; save('contacts', contacts); }
  drawList();
  $('ask').classList.add('hidden');
  if (kind === 'no' || kind === 'block') return finish('Rechazado');
  received = [];
  $('downloads').replaceChildren();
  gotAll = false;
  $('bar').value = 0;
  $('cancel').classList.remove('hidden');
  $('to').value = pretty(incoming.from.code); // para responder sin reescribir el código
  tx({ type: 'ACCEPT' });
}

function askPermission() {
  if (window.Notification?.permission === 'default') Notification.requestPermission();
}

$('file').onchange = () => add('file');
$('boxFiles').onchange = () => add('boxFiles');
$('myCode').onclick = () => me.code && copy(me.code, $('copyHint'));
for (const zone of document.querySelectorAll('.drop')) {
  zone.ondragover = (e) => { e.preventDefault(); zone.classList.add('over'); };
  zone.ondragleave = () => zone.classList.remove('over');
  zone.ondrop = (e) => {
    e.preventDefault();
    zone.classList.remove('over');
    const input = $(zone.dataset.input);
    if (!e.dataTransfer.files.length) return;
    input.files = e.dataTransfer.files;
    input.onchange({ target: input });
  };
}
// Soltar fuera de la zona no debe abrir el archivo y salir de la página
for (const type of ['dragover', 'drop']) window.addEventListener(type, (e) => e.preventDefault());
$('sendBtn').onclick = () => {
  const to = digits('to');
  if (!busy) files = [...picked.file];
  if (busy) return status('Termina la transferencia actual');
  if (to.length !== 9 || !files.length) return status('Escribe el código de 9 dígitos y elige archivos');
  if (files.length > 50) return status('Máximo 50 archivos por envío');
  if (ws.readyState !== 1) return status('Sin conexión, espera un momento');
  busy = true;
  gotAll = false;
  $('bar').value = 0;
  $('sendBtn').disabled = true;
  $('cancel').classList.remove('hidden');
  status('Esperando que acepte…');
  tx({ type: 'REQUEST', to, files: files.map((f) => ({ name: f.name, size: f.size })) });
};
$('sendTab').onclick = () => tab('send');
$('boxTab').onclick = () => tab('box');
$('getTab').onclick = () => tab('get');
$('upload').onclick = upload;
$('open').onclick = openBox;
$('clear').onclick = async () => { await api('/box', { method: 'DELETE', headers: { 'x-secret': me.secret } }); $('boxMsg').textContent = 'Carpeta vaciada'; loadMine(); };
$('cancel').onclick = () => finish('Cancelado');
['yes', 'trust', 'no', 'block'].forEach((k) => ($(k).onclick = () => answer(k)));
$('name').value = me.name;
$('name').onchange = (e) => { me.name = e.target.value.trim() || me.name; save('me', me); ws.close(); };
$('onlyContacts').checked = load('onlyContacts', false);
$('onlyContacts').onchange = (e) => save('onlyContacts', e.target.checked);
document.addEventListener('click', askPermission, { once: true });

navigator.serviceWorker?.register('sw.js');
drawList();
drawNotes();
document.addEventListener('click', (e) => e.target.closest('.viewbtn') && setView(document.body.classList.contains('list') ? 'grid' : 'list'));
setView(load('view', 'grid'));
connect();
