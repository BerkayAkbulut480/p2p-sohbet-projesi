const net = require('net');
const os = require('os');
const path = require('path');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');

// Varsayılan portlar: Arayüz 3000, P2P TCP Haberleşme 5000
// (Aynı PC'de 2 pencere test etmek istersen: node peer.js 3001 5001)
const UI_PORT = parseInt(process.argv[2], 10) || 3000;
const P2P_PORT = parseInt(process.argv[3], 10) || 5000;

const app = express();
const httpServer = http.createServer(app);
const io = new Server(httpServer, { maxHttpBufferSize: 1e7 });

app.use(express.static(path.join(__dirname, 'public')));

let myUsername = 'Kullanıcı';
const peers = new Map(); // peerKey -> { socket, ip, name }
const seenIds = new Set(); // Grup sohbetinde (mesh) aynı mesajın tekrarını engeller

function getLocalIP() {
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name]) {
      if (iface.family === 'IPv4' && !iface.internal) {
        return iface.address;
      }
    }
  }
  return '127.0.0.1';
}

const MY_IP = getLocalIP();

function getCurrentTime() {
  return new Date().toLocaleTimeString('tr-TR', {
    hour: '2-digit',
    minute: '2-digit',
  });
}

function getPeerList() {
  return Array.from(peers.entries()).map(([key, p]) => ({
    key,
    ip: p.ip,
    name: p.name || p.ip,
  }));
}

function notifyUI(event, data) {
  io.emit(event, data);
}

function sendPacket(socket, obj) {
  if (socket && !socket.destroyed) {
    socket.write(JSON.stringify(obj) + '\n');
  }
}

function broadcastToPeers(obj, excludeKey = null) {
  for (const [key, peer] of peers.entries()) {
    if (key !== excludeKey) {
      sendPacket(peer.socket, obj);
    }
  }
}

// Gelen veya giden her P2P TCP bağlantısını yönetir
function setupPeerSocket(socket, peerKey, displayIp) {
  if (peers.has(peerKey)) {
    socket.destroy();
    return;
  }

  peers.set(peerKey, { socket, ip: displayIp, name: displayIp });
  notifyUI('peer-list', getPeerList());

  // Bağlanır bağlanmaz kendi adımızı karşı tarafa bildir
  sendPacket(socket, { type: 'hello', username: myUsername, ip: MY_IP });

  let buffer = '';

  socket.on('data', (chunk) => {
    buffer += chunk.toString('utf8');
    let newlineIndex;
    while ((newlineIndex = buffer.indexOf('\n')) !== -1) {
      const raw = buffer.slice(0, newlineIndex).trim();
      buffer = buffer.slice(newlineIndex + 1);
      if (!raw) continue;

      try {
        const msg = JSON.parse(raw);
        handlePeerPacket(peerKey, msg);
      } catch (err) {
        // Bozuk paket yoksayılır
      }
    }
  });

  socket.on('close', () => {
    const peer = peers.get(peerKey);
    if (peer) {
      const leftName = peer.name || peer.ip;
      peers.delete(peerKey);
      notifyUI('peer-list', getPeerList());
      notifyUI('system-message', `${leftName} (${peer.ip}) bağlantısı kesildi.`);
    }
  });

  socket.on('error', (err) => {
    notifyUI('system-message', `Bağlantı hatası (${displayIp}): ${err.code || err.message}`);
  });
}

function handlePeerPacket(fromKey, msg) {
  const peer = peers.get(fromKey);
  if (!peer) return;

  if (msg.type === 'hello') {
    peer.name = msg.username || peer.ip;
    notifyUI('peer-list', getPeerList());
    notifyUI('system-message', `${peer.name} (${peer.ip}) P2P ağına bağlandı.`);
    return;
  }

  if (msg.type === 'typing') {
    notifyUI('typing', { username: msg.username, isTyping: msg.isTyping });
    return;
  }

  // Mesaj veya dosya ise tekrar kontrolü yap (Mesh grup sohbeti için)
  if (msg.id) {
    if (seenIds.has(msg.id)) return;
    seenIds.add(msg.id);
    if (seenIds.size > 500) {
      const first = seenIds.values().next().value;
      seenIds.delete(first);
    }
  }

  if (msg.type === 'chat-message') {
    notifyUI('chat-message', { ...msg, isMe: false });
    // Bağlı diğer eşlere de aktar (Sunucusuz grup sohbeti)
    broadcastToPeers(msg, fromKey);
  } else if (msg.type === 'chat-file') {
    notifyUI('chat-file', { ...msg, isMe: false });
    broadcastToPeers(msg, fromKey);
  }
}

// 1) P2P TCP Dinleyici (Diğer bilgisayarların doğrudan bağlanacağı kapı)
const p2pServer = net.createServer((socket) => {
  const remoteIp = (socket.remoteAddress || '').replace('::ffff:', '') || 'Bilinmeyen';
  const peerKey = `${remoteIp}:${socket.remotePort}`;
  setupPeerSocket(socket, peerKey, remoteIp);
});

p2pServer.listen(P2P_PORT, '0.0.0.0', () => {
  console.log(`\n[P2P Düğümü Hazır]`);
  console.log(`- Senin P2P Adresin : ${MY_IP}:${P2P_PORT}`);
  console.log(`- Sohbet Penceren   : http://localhost:${UI_PORT}\n`);
});

// 2) Yerel Arayüz Köprüsü (Sadece bu bilgisayarın kendi tarayıcısı için)
io.on('connection', (uiSocket) => {
  uiSocket.emit('node-info', { ip: MY_IP, port: P2P_PORT });
  uiSocket.emit('peer-list', getPeerList());

  uiSocket.on('set-username', (name) => {
    myUsername = (name || 'Kullanıcı').trim().slice(0, 24) || 'Kullanıcı';
    broadcastToPeers({ type: 'hello', username: myUsername, ip: MY_IP });
  });

  // Başka bir bilgisayarın IP'sine doğrudan P2P bağlanma
  uiSocket.on('connect-peer', (target) => {
    const clean = (target || '').trim();
    if (!clean) return;

    const parts = clean.split(':');
    const host = parts[0];
    const port = parseInt(parts[1], 10) || 5000;
    const peerKey = `${host}:${port}`;

    if (peers.has(peerKey)) {
      uiSocket.emit('system-message', `${peerKey} zaten bağlı.`);
      return;
    }

    const client = net.createConnection({ host, port }, () => {
      setupPeerSocket(client, peerKey, host);
    });

    client.on('error', (err) => {
      uiSocket.emit('system-message', `${host}:${port} adresine bağlanılamadı (${err.code || err.message}).`);
    });
  });

  uiSocket.on('disconnect-peer', (peerKey) => {
    const peer = peers.get(peerKey);
    if (peer) peer.socket.destroy();
  });

  uiSocket.on('chat-message', (text) => {
    if (!text || !text.trim()) return;
    const packet = {
      type: 'chat-message',
      id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
      sender: myUsername,
      senderIp: MY_IP,
      text: text.trim(),
      time: getCurrentTime(),
    };
    seenIds.add(packet.id);
    notifyUI('chat-message', { ...packet, isMe: true });
    broadcastToPeers(packet);
  });

  uiSocket.on('chat-file', ({ fileName, fileType, fileSize, dataUrl }) => {
    if (!dataUrl || !fileName) return;
    const packet = {
      type: 'chat-file',
      id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
      sender: myUsername,
      senderIp: MY_IP,
      fileName,
      fileType: fileType || 'application/octet-stream',
      fileSize: fileSize || 0,
      dataUrl,
      time: getCurrentTime(),
    };
    seenIds.add(packet.id);
    notifyUI('chat-file', { ...packet, isMe: true });
    broadcastToPeers(packet);
  });

  uiSocket.on('typing', (isTyping) => {
    broadcastToPeers({ type: 'typing', username: myUsername, isTyping });
  });
});

httpServer.listen(UI_PORT, '127.0.0.1');
