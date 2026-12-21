const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || 'dcc37354-200f-41d4-83bb-f9c45f5a1ff0').replace(/-/g, '');

function nodeLink(domain, remark) {
  const uuid = process.env.UUID || 'dcc37354-200f-41d4-83bb-f9c45f5a1ff0';
  return `vless://${uuid}@${domain}:443?encryption=none&security=tls&sni=${domain}&type=ws&host=${domain}&path=%2Fws#${encodeURIComponent(remark)}`;
}

const server = http.createServer((req, res) => {
  if (req.url === '/') { res.writeHead(200, {'Content-Type':'text/plain'}); res.end('ok'); return; }
  if (req.url === '/sub') {
    // SUB_NODES format: domain|remark,domain|remark
    const spec = process.env.SUB_NODES || '';
    const links = spec.split(',').filter(Boolean).map(s => {
      const [domain, remark] = s.split('|');
      return nodeLink(domain.trim(), (remark || domain).trim());
    });
    res.writeHead(200, {'Content-Type':'text/plain'});
    res.end(Buffer.from(links.join('\n')).toString('base64'));
    return;
  }
  res.writeHead(404); res.end('not found');
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.once('message', (msg) => {
    try {
      const buf = Buffer.from(msg);
      // VLESS header: version(1) uuid(16) addonLen(1) addons cmd(1) port(2) addrType(1) addr
      if (buf.length < 24) return ws.close();
      const uuid = buf.subarray(1, 17).toString('hex');
      if (uuid !== UUID) return ws.close();
      let off = 17;
      const addonLen = buf[off]; off += 1 + addonLen;
      const cmd = buf[off]; off += 1;
      if (cmd !== 1) return ws.close(); // TCP only
      const port = buf.readUInt16BE(off); off += 2;
      const addrType = buf[off]; off += 1;
      let host;
      if (addrType === 1) { host = [...buf.subarray(off, off + 4)].join('.'); off += 4; }
      else if (addrType === 2) { const len = buf[off]; off += 1; host = buf.subarray(off, off + len).toString(); off += len; }
      else if (addrType === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i * 2).toString(16));
        host = parts.join(':'); off += 16;
      } else return ws.close();
      const payload = buf.subarray(off);

      // Buffer anything the client sends before the target TCP connection is up.
      // Clash Meta sends the VLESS header alone, then the TLS ClientHello as the
      // next WebSocket message immediately after; registering the message
      // handler only inside the connect callback silently dropped that data.
      const pending = [];
      let tcpReady = false;
      const tcp = net.connect(port, host);
      ws.on('message', (m) => { if (tcpReady) tcp.write(m); else pending.push(m); });
      tcp.on('connect', () => {
        ws.send(Buffer.from([buf[0], 0])); // VLESS response header
        if (payload.length) tcp.write(payload);
        for (const m of pending) tcp.write(m);
        pending.length = 0;
        tcpReady = true;
        tcp.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
      });
      tcp.on('error', () => ws.close());
      tcp.on('close', () => ws.close());
      ws.on('close', () => tcp.destroy());
      ws.on('error', () => tcp.destroy());
    } catch (e) { ws.close(); }
  });
});

server.listen(PORT, () => console.log('listening on', PORT));
