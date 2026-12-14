// Ranati relay: a tiny, stateless pipe between one phone and its viewers.
//
// The phone opens one long-lived connection to  wss://<host>/__phone__/<deviceId>
// A PC browser opens                              wss://<host>/<deviceId>
// This server does not understand the PIN protocol at all -- it only tags each
// viewer connection with an id so the phone can target auth replies and video
// frames to the right viewer, and otherwise forwards bytes untouched.
//
// Envelope used ONLY on the phone<->relay link (never seen by the browser):
//   byte 0  : opcode -- 0 viewer data (relay->phone), 1 phone data (phone->relay),
//             2 viewer joined (relay->phone), 3 viewer left (relay->phone)
//   byte 1  : 1 if payload is binary, 0 if text (ignored for opcodes 2/3)
//   bytes 2-3: viewer id length, big-endian
//   next N  : viewer id (ascii)
//   rest    : payload (only for opcode 0/1)

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const VIEWER_HTML = fs.readFileSync(path.join(__dirname, 'viewer.html'));

const phones = new Map();   // deviceId -> ws
const viewers = new Map();  // deviceId -> Map<viewerId, ws>
let nextViewerId = 1;

function encode(opcode, binary, viewerId, payload) {
  const idBuf = Buffer.from(viewerId, 'ascii');
  const head = Buffer.alloc(4);
  head.writeUInt8(opcode, 0);
  head.writeUInt8(binary ? 1 : 0, 1);
  head.writeUInt16BE(idBuf.length, 2);
  return Buffer.concat([head, idBuf, payload || Buffer.alloc(0)]);
}

function decode(buf) {
  if (buf.length < 4) return null;
  const opcode = buf.readUInt8(0);
  const binary = buf.readUInt8(1) === 1;
  const idLen = buf.readUInt16BE(2);
  if (buf.length < 4 + idLen) return null;
  const viewerId = buf.toString('ascii', 4, 4 + idLen);
  const payload = buf.slice(4 + idLen);
  return { opcode, binary, viewerId, payload };
}

const server = http.createServer((req, res) => {
  const p = (req.url || '/').split('?')[0];
  if (p === '/ping' || p === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(VIEWER_HTML);
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const p = decodeURIComponent((req.url || '/').split('?')[0]);
  const isPhone = p.startsWith('/__phone__/');
  const deviceId = isPhone ? p.slice('/__phone__/'.length) : p.slice(1);
  if (!deviceId || !/^[A-Za-z0-9_-]{4,64}$/.test(deviceId)) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    if (isPhone) attachPhone(ws, deviceId);
    else attachViewer(ws, deviceId);
  });
});

function attachPhone(ws, deviceId) {
  const old = phones.get(deviceId);
  if (old) try { old.close(); } catch (e) {}
  phones.set(deviceId, ws);

  // Tell the phone about anyone who connected while it was offline/reconnecting.
  const vs = viewers.get(deviceId);
  if (vs) for (const id of vs.keys()) ws.send(encode(2, false, id, null));

  ws.on('message', (data, isBinary) => {
    const msg = decode(Buffer.isBuffer(data) ? data : Buffer.from(data));
    if (!msg || msg.opcode !== 1) return;
    const vs = viewers.get(deviceId);
    const v = vs && vs.get(msg.viewerId);
    if (v && v.readyState === 1) v.send(msg.payload, { binary: msg.binary });
  });
  ws.on('close', () => { if (phones.get(deviceId) === ws) phones.delete(deviceId); });
  ws.on('error', () => {});
}

function attachViewer(ws, deviceId) {
  const id = 'v' + (nextViewerId++);
  if (!viewers.has(deviceId)) viewers.set(deviceId, new Map());
  viewers.get(deviceId).set(id, ws);

  const p = phones.get(deviceId);
  if (p && p.readyState === 1) p.send(encode(2, false, id, null));

  ws.on('message', (data, isBinary) => {
    const p = phones.get(deviceId);
    if (p && p.readyState === 1) {
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      p.send(encode(0, isBinary, id, buf));
    }
  });
  ws.on('close', () => {
    const vs = viewers.get(deviceId);
    if (vs) vs.delete(id);
    const p = phones.get(deviceId);
    if (p && p.readyState === 1) p.send(encode(3, false, id, null));
  });
  ws.on('error', () => {});
}

server.listen(PORT, () => console.log('ranati relay listening on ' + PORT));
