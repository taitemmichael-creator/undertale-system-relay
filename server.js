'use strict';
/*
 * Relay for the Undertale System online mode.
 * The game does all the logic itself; this server only forwards each JSON message
 * to every OTHER connected player (the same thing the BroadcastChannel does between tabs).
 *
 * Environment variables (all optional):
 *   PORT             port to listen on (hosts like Render/Fly/Railway set this for you). Default 8080
 *   ALLOWED_ORIGINS  comma-separated list of pages allowed to connect,
 *                    e.g. "https://yourname.github.io". Empty = allow any page.
 *   MAX_CLIENTS      maximum simultaneous connections. Default 200
 */
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const MAX_CLIENTS = Number(process.env.MAX_CLIENTS) || 200;
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);

// The only message types the game sends (see olRecv / the co-op layer in the game).
const TYPES = new Set(['hi', 'bye', 'join', 'leave', 'start', 'pos', 'bst', 'bend', 'dmg']);
const MAX_BYTES = 4096;       // no legitimate game message is anywhere near this
const RATE_PER_SEC = 60;      // normal play is ~25 messages/sec per player
const BURST = 120;
const MAX_IDS_PER_SOCKET = 8; // a tab uses one id; a few spare for reconnects

// Plain HTTP endpoint: hosts use it as a health check, and you can open it in a browser to see it's alive.
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Undertale System relay is running.\nPlayers connected: ' + wss.clients.size + '\n');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_BYTES });

function forward(from, text) {
  for (const c of wss.clients) {
    if (c !== from && c.readyState === WebSocket.OPEN) c.send(text);
  }
}

wss.on('connection', (ws, req) => {
  if (ORIGINS.length && !ORIGINS.includes(req.headers.origin)) { ws.close(1008, 'Origin not allowed'); return; }
  if (wss.clients.size > MAX_CLIENTS) { ws.close(1013, 'Server full'); return; }

  ws.alive = true;
  ws.ids = new Set();   // player ids seen on this socket, so we can announce them leaving
  ws.tokens = BURST;
  ws.last = Date.now();

  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    const now = Date.now();
    ws.tokens = Math.min(BURST, ws.tokens + (now - ws.last) * (RATE_PER_SEC / 1000));
    ws.last = now;
    if (ws.tokens < 1) return;   // too fast: drop it
    ws.tokens -= 1;

    const text = data.toString();
    let m;
    try { m = JSON.parse(text); } catch (e) { return; }
    if (!m || typeof m.t !== 'string' || !TYPES.has(m.t)) return;
    if (typeof m.id !== 'string' || m.id.length === 0 || m.id.length > 32) return;
    if (!ws.ids.has(m.id)) {
      if (ws.ids.size >= MAX_IDS_PER_SOCKET) return;
      ws.ids.add(m.id);
    }
    forward(ws, text);
  });

  // If a player's connection drops without saying goodbye, tell everyone so their sprite disappears.
  ws.on('close', () => {
    for (const id of ws.ids) forward(ws, JSON.stringify({ t: 'bye', id }));
  });
  ws.on('error', () => {});
});

// Heartbeat: drop dead connections, and keep idle ones alive through proxies.
const beat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);
wss.on('close', () => clearInterval(beat));

server.listen(PORT, () => console.log('Relay listening on port ' + PORT));

function shutdown() {
  console.log('Shutting down...');
  for (const ws of wss.clients) ws.close(1001, 'Server restarting');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
