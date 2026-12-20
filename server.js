// YakuzaClient · relay de chat de voz por proximidad.
// Reenvía tramas de voz μ-law solo entre jugadores del mismo servidor de Minecraft, misma dimensión y a ≤ 50 bloques.
'use strict';
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 24455;
const RANGE = Number(process.env.VOICE_RANGE) || 50;
const MAX_FRAME = 1024;      // bytes por trama de audio
const MAX_RATE = 80;         // tramas/s por cliente (50 = voz continua)
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const clients = new Set();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`YakuzaClient voice relay · ${clients.size} conectados\n`);
});
const wss = new WebSocketServer({ server, maxPayload: 4096, perMessageDeflate: false });

const near = (a, b) => a.server && a.server === b.server && a.dim === b.dim &&
  (a.x - b.x) ** 2 + (a.y - b.y) ** 2 + (a.z - b.z) ** 2 <= RANGE * RANGE;

wss.on('connection', (ws) => {
  const c = { ws, uuid: null, uuidBytes: null, name: '', v: 1, music: '', server: null, dim: '', x: 0, y: 0, z: 0, alive: true, count: 0, window: Date.now() };
  clients.add(c);
  ws.on('pong', () => { c.alive = true; });

  ws.on('message', (data, isBinary) => {
    if (!isBinary) {
      let m;
      try { m = JSON.parse(data.toString()); } catch { return; }
      if (m.t === 'hello' && typeof m.uuid === 'string' && UUID_RE.test(m.uuid) && !c.uuid) {
        c.uuid = m.uuid.toLowerCase();
        c.uuidBytes = Buffer.from(c.uuid.replace(/-/g, ''), 'hex');
        c.name = String(m.name || '').slice(0, 16);
        c.v = Number(m.v) || 1;
        for (const o of clients) if (o !== c && o.uuid === c.uuid) o.ws.terminate(); // sesión duplicada
      } else if (m.t === 'music' && c.uuid) { // canción compartida ("" = nada)
        c.music = typeof m.s === 'string' ? m.s.replace(/[\u0000-\u001f]/g, ' ').slice(0, 96) : '';
      } else if (m.t === 'pos' && c.uuid) {
        c.server = typeof m.s === 'string' ? m.s.slice(0, 128) : null;
        c.dim = typeof m.d === 'string' ? m.d.slice(0, 64) : '';
        c.x = Number(m.x) || 0; c.y = Number(m.y) || 0; c.z = Number(m.z) || 0;
      }
      return;
    }
    // Audio: [0x01][μ-law] → [0x01][uuid 16 B][μ-law] a los cercanos
    if (!c.uuid || !c.server || data.length < 2 || data.length > MAX_FRAME || data[0] !== 1) return;
    const now = Date.now();
    if (now - c.window >= 1000) { c.window = now; c.count = 0; }
    if (++c.count > MAX_RATE) return;
    let out = null;
    for (const o of clients) {
      if (o === c || !o.uuid || o.ws.readyState !== 1 || !near(c, o)) continue;
      if (o.ws.bufferedAmount > 64 * 1024) continue; // cliente lento: se descarta en vez de acumular latencia
      out ??= Buffer.concat([Buffer.from([1]), c.uuidBytes, data.subarray(1)]);
      o.ws.send(out, { binary: true });
    }
  });

  ws.on('close', () => clients.delete(c));
  ws.on('error', () => clients.delete(c));
});

// Lista de jugadores cercanos con voz (1 vez/s) y limpieza de conexiones muertas (cada 30 s)
setInterval(() => {
  for (const c of clients) {
    if (!c.uuid || c.ws.readyState !== 1) continue;
    const ids = [], music = {};
    for (const o of clients) if (o !== c && o.uuid && near(c, o)) { ids.push(o.uuid); if (o.music) music[o.uuid] = o.music; }
    c.ws.send(JSON.stringify({ t: 'peers', ids }));
    if (c.v >= 2) c.ws.send(JSON.stringify({ t: 'music', m: music })); // solo clientes nuevos: los v1 no lo entienden
  }
}, 1000);

setInterval(() => {
  for (const c of clients) {
    if (!c.alive) { c.ws.terminate(); clients.delete(c); continue; }
    c.alive = false;
    c.ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log(`YakuzaClient voice relay escuchando en :${PORT} (rango ${RANGE} bloques)`));
