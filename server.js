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
     
