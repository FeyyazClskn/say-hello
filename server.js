// Anonymous random chat server. Nothing is written to disk or saved.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const page = fs.readFileSync(path.join(__dirname, 'index.html'));

const ANIMALS = [
  '🦊 Fox', '🐼 Panda', '🦁 Lion', '🐯 Tiger', '🐨 Koala', '🐸 Frog',
  '🐧 Penguin', '🦉 Owl', '🐙 Octopus', '🐢 Turtle', '🦋 Butterfly',
  '🐬 Dolphin', '🐺 Wolf', '🐰 Rabbit', '🐻 Bear', '🦔 Hedgehog', '🦦 Otter',
  '🐘 Elephant', '🦒 Giraffe', '🦘 Kangaroo', '🦚 Peacock', '🐝 Bee'
];
const AVOID_MS = 20000; // Avoid matching with a skipped partner for 20 seconds.
const rand = n => Math.floor(Math.random() * n);

// English word dictionary: Free Dictionary API + Wiktionary translations.
// Requests are proxied through this server; the user's IP is not sent to those services.
const cache = new Map();
const rate = new Map(); // In-memory per-IP rate limit, cleared every minute.
setInterval(() => rate.clear(), 60000);

async function getJSON(url) {
  const r = await fetch(url, { signal: AbortSignal.timeout(6000) });
  if (!r.ok) throw new Error('upstream ' + r.status);
  return r.json();
}

async function lookup(q) {
  const key = q.toLowerCase();
  if (cache.has(key)) return cache.get(key);
  const word = encodeURIComponent(q.toLowerCase());
  const [dict, wikt] = await Promise.all([
    getJSON('https://api.dictionaryapi.dev/api/v2/entries/en/' + word).catch(() => null),
    getJSON('https://api.wiktapi.dev/v1/en/word/' + word + '/translations?lang=en').catch(() => null)
  ]);
  const e = Array.isArray(dict) && dict[0];
  const equivalents = [];
  for (const group of (wikt && wikt.translations) || []) {
    for (const item of group.translations || []) {
      if ((item.code === 'tr' || item.lang_code === 'tr') && item.word) {
        const value = String(item.word).trim();
        if (!equivalents.some(x => x.word.toLocaleLowerCase('tr') === value.toLocaleLowerCase('tr')))
          equivalents.push({ word: value, sense: item.sense || '' });
      }
    }
  }
  const out = {
    word: e && e.word || q,
    phonetic: e && (e.phonetic || ((e.phonetics || []).find(p => p.text) || {}).text) || '',
    equivalents: equivalents.slice(0, 12),
    entries: e ? (e.meanings || []).slice(0, 4).map(m => ({
      pos: m.partOfSpeech,
      defs: m.definitions.slice(0, 3).map(d => ({ d: d.definition, ex: d.example || '' }))
    })) : []
  };
  if (!out.entries.length && !out.equivalents.length)
    out.error = 'No dictionary entry found. Check the spelling or try another English word.';
  if (cache.size > 500) cache.delete(cache.keys().next().value);
  cache.set(key, out);
  return out;
}

function handleDictionary(req, res) {
  const url = new URL(req.url, 'http://localhost');
  const q = (url.searchParams.get('q') || '').trim();
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0].trim();
  const n = (rate.get(ip) || 0) + 1;
  rate.set(ip, n);
  const reply = (code, o) => {
    res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(o));
  };
  if (!q) return reply(400, { error: 'Enter an English word.' });
  if (q.length > 80 || !/^[a-z]+(?:['-][a-z]+)*$/i.test(q))
    return reply(400, { error: 'Look up one English word at a time.' });
  if (n > 30) return reply(429, { error: 'Too many requests. Please wait a minute.' });
  lookup(q).then(
    o => reply(200, o),
    () => reply(502, { error: 'The dictionary service is unavailable. Please try again shortly.' })
  );
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') return res.end('ok');
  if (req.url.startsWith('/api/dictionary')) return handleDictionary(req, res);
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer'
  });
  res.end(page);
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });
let waiting = [];

const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const broadcastOnline = () => {
  const n = wss.clients.size;
  wss.clients.forEach(c => send(c, { t: 'online', n }));
};
const blocked = (a, b) => {
  const now = Date.now();
  return (a.avoid === b && now < a.until) || (b.avoid === a && now < b.until);
};

function enqueue(ws) {
  if (ws.peer || waiting.includes(ws)) return;
  const cands = waiting.filter(p => !blocked(ws, p));
  if (!cands.length) {
    waiting.push(ws);
    return send(ws, { t: 'waiting' });
  }
  const other = cands[rand(cands.length)];
  waiting = waiting.filter(w => w !== other);
  const i = rand(ANIMALS.length);
  let j = rand(ANIMALS.length - 1);
  if (j >= i) j++;
  ws.peer = other;
  other.peer = ws;
  send(ws, { t: 'matched', me: ANIMALS[i], peer: ANIMALS[j] });
  send(other, { t: 'matched', me: ANIMALS[j], peer: ANIMALS[i] });
}

function leave(ws) {
  waiting = waiting.filter(w => w !== ws);
  const p = ws.peer;
  if (p) {
    p.peer = null;
    ws.peer = null;
    send(p, { t: 'left' });
  }
  return p;
}

wss.on('connection', ws => {
  ws.peer = null;
  ws.hits = [];
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  broadcastOnline();

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.t === 'find') enqueue(ws);

    else if (m.t === 'cancel') {
      const wasWaiting = waiting.includes(ws);
      waiting = waiting.filter(client => client !== ws);
      if (wasWaiting) send(ws, { t: 'cancelled' });
    }

    else if (m.t === 'skip' && ws.peer) {
      const p = leave(ws);
      ws.avoid = p; ws.until = Date.now() + AVOID_MS;
      p.avoid = ws; p.until = Date.now() + AVOID_MS;
      enqueue(ws);
    }

    else if (m.t === 'msg' && ws.peer && typeof m.text === 'string') {
      const text = m.text.trim().slice(0, 500);
      const now = Date.now();
      ws.hits = ws.hits.filter(h => now - h < 4000);
      if (!text || ws.hits.length >= 5) return; // Flood protection.
      ws.hits.push(now);
      send(ws.peer, { t: 'msg', text });
    }
  });

  ws.on('close', () => { leave(ws); broadcastOnline(); });
});

// Clean up disconnected clients.
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.alive) return ws.terminate();
    ws.alive = false;
    ws.ping();
  });
}, 30000);

server.listen(PORT, () => console.log('English practice dictionary server running at http://localhost:' + PORT));
