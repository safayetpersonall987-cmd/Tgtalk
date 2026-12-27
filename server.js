const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const app = express();
app.use(express.static('public'));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
let waiting = [];
function count() {
  const msg = JSON.stringify({ type: 'online', n: wss.clients.size });
  wss.clients.forEach(c => c.send(msg));
}
function ok(a, b) {
  return a.tag === b.tag && (a.want === 'any' || a.want === b.me) && (b.want === 'any' || b.want === a.me);
}
wss.on('connection', ws => {
  count();
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'start') {
      ws.me = m.me; ws.want = m.want; ws.tag = m.tag;
      waiting = waiting.filter(w => w !== ws);
      const i = waiting.findIndex(w => ok(ws, w));
      if (i >= 0) {
        const p = waiting.splice(i, 1)[0];
        ws.peer = p; p.peer = ws;
        ws.send(JSON.stringify({ type: 'matched', tag: p.tag }));
        p.send(JSON.stringify({ type: 'matched', tag: ws.tag }));
      } else waiting.push(ws);
    } else if (m.type === 'text' && ws.peer) {
      ws.peer.send(JSON.stringify({ type: 'text', text: String(m.text).slice(0, 500) }));
    } else if (m.type === 'report' && ws.peer) {
      console.log('REPORT', new Date().toISOString(), ws.peer.tag);
    } else if (m.type === 'leave') {
      if (ws.peer) { ws.peer.send(JSON.stringify({ type: 'left' })); ws.peer.peer = null; ws.peer = null; }
      waiting = waiting.filter(w => w !== ws);
    }
  });
  ws.on('close', () => {
    waiting = waiting.filter(w => w !== ws);
    if (ws.peer) { ws.peer.send(JSON.stringify({ type: 'left' })); ws.peer.peer = null; }
    count();
  });
});
server.listen(3000);
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const ALLOWED_TOPICS = new Set(['Study', 'English', 'Game', 'Movie']);
const waitingQueue = []; // { ws, topic, tag }
const blockedPairs = new Map(); // id -> Set(blockedIds)

function broadcastOnline() {
  const n = wss.clients.size;
  const payload = JSON.stringify({ type: 'online', n });
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function removeFromQueue(ws) {
  const idx = waitingQueue.findIndex((item) => item.ws === ws);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function isBlocked(a, b) {
  return Boolean(blockedPairs.get(a)?.has(b) || blockedPairs.get(b)?.has(a));
}

function addBlock(a, b) {
  if (!a || !b) return;
  if (!blockedPairs.has(a)) blockedPairs.set(a, new Set());
  if (!blockedPairs.has(b)) blockedPairs.set(b, new Set());
  blockedPairs.get(a).add(b);
  blockedPairs.get(b).add(a);
}

function pairUsers(ws, topic, tag) {
  removeFromQueue(ws);

  const sameTopicIdx = waitingQueue.findIndex(
    (item) => item.ws !== ws && item.ws.readyState === WebSocket.OPEN && !item.ws.partner && item.topic === topic && !isBlocked(ws.id, item.ws.id)
  );

  const idx = sameTopicIdx !== -1
    ? sameTopicIdx
    : waitingQueue.findIndex(
        (item) => item.ws !== ws && item.ws.readyState === WebSocket.OPEN && !item.ws.partner && !isBlocked(ws.id, item.ws.id)
      );

  if (idx === -1) {
    waitingQueue.push({ ws, topic, tag });
    return;
  }

  const [partnerEntry] = waitingQueue.splice(idx, 1);
  const partner = partnerEntry.ws;

  ws.partner = partner;
  partner.partner = ws;

  ws.send(JSON.stringify({ type: 'matched', partnerId: partner.id, topic }));
  partner.send(JSON.stringify({ type: 'matched', partnerId: ws.id, topic }));
}

function unpair(ws, notifyPartner = true) {
  removeFromQueue(ws);
  const partner = ws.partner;
  ws.partner = null;

  if (partner) {
    partner.partner = null;
    if (notifyPartner && partner.readyState === WebSocket.OPEN) {
      partner.send(JSON.stringify({ type: 'left' }));
    }
  }
}

wss.on('connection', (ws) => {
  ws.id = crypto.randomBytes(6).toString('hex');
  ws.partner = null;
  broadcastOnline();

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === 'start') {
      const topic = ALLOWED_TOPICS.has(msg.topic) ? msg.topic : 'Study';
      ws.topic = topic;
      ws.tag = msg.tag || 'OTHER';
      unpair(ws, true);
      pairUsers(ws, topic, ws.tag);
      return;
    }

    if (msg.type === 'text') {
      if (typeof msg.text !== 'string') return;
      const text = msg.text.trim().slice(0, 1000);
      if (!text || !ws.partner || ws.partner.readyState !== WebSocket.OPEN) return;
      ws.partner.send(JSON.stringify({ type: 'text', text, msgId: msg.msgId }));
      return;
    }

    if (['typing', 'seen', 'react', 'friend_request', 'friend_accept', 'friend_decline'].includes(msg.type)) {
      if (ws.partner && ws.partner.readyState === WebSocket.OPEN) {
        ws.partner.send(JSON.stringify({
          type: msg.type,
          msgId: msg.msgId,
          emoji: msg.emoji,
          fromId: ws.id
        }));
      }
      return;
    }

    if (msg.type === 'report') {
      console.log('[REPORT]', { from: ws.id, partnerId: ws.partner?.id || msg.partnerId || null, at: new Date().toISOString() });
      return;
    }

    if (msg.type === 'block') {
      const targetId = ws.partner?.id || msg.partnerId;
      addBlock(ws.id, targetId);
      unpair(ws, true);
      return;
    }

    if (msg.type === 'leave') {
      unpair(ws, true);
    }
  });

  ws.on('close', () => {
    unpair(ws, true);
    broadcastOnline();
  });
});

server.listen(PORT, () => {
  console.log(`TgTalk server running on port ${PORT}`);
});
