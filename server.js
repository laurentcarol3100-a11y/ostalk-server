const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const units = {};
const guestCodes = {};

function broadcast(unitCode, channel, data, excludeId) {
  const unit = units[unitCode];
  if (!unit) return;
  const msg = JSON.stringify(data);
  unit.members
    .filter(m => m.id !== excludeId && m.channel === channel && m.ws.readyState === WebSocket.OPEN)
    .forEach(m => m.ws.send(msg));
}

function broadcastAll(unitCode, data, excludeId) {
  const unit = units[unitCode];
  if (!unit) return;
  const msg = JSON.stringify(data);
  unit.members
    .filter(m => m.ws.readyState === WebSocket.OPEN && m.id !== excludeId)
    .forEach(m => m.ws.send(msg));
}

function broadcastEveryone(unitCode, data) {
  const unit = units[unitCode];
  if (!unit) return;
  const msg = JSON.stringify(data);
  unit.members
    .filter(m => m.ws.readyState === WebSocket.OPEN)
    .forEach(m => m.ws.send(msg));
}

function sendTeamUpdate(unitCode) {
  const unit = units[unitCode];
  if (!unit) return;
  const members = unit.members.map(m => ({ id: m.id, name: m.name, guest: m.guest, channel: m.channel }));
  broadcastEveryone(unitCode, { type: 'team-update', members });
}

app.get('/', (req, res) => {
  res.json({ status: 'OS-TALK actif', units: Object.keys(units).length });
});

app.post('/guest-code', (req, res) => {
  const { unitCode } = req.body;
  const unit = units[unitCode];
  if (!unit) return res.json({ success: false, error: 'Unité introuvable' });
  const token = 'TEMP' + Math.floor(1000 + Math.random() * 9000);
  guestCodes[token] = { unitCode, used: false };
  res.json({ success: true, token });
});

let clientId = 0;

wss.on('connection', (ws) => {
  const id = 'c' + (++clientId);
  ws.clientId = id;
  ws.unitCode = null;
  ws.userName = null;
  ws.channel = 'enq';
  ws.guest = false;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join-unit') {
      const { unitName, unitCode, userName } = msg;
      if (!units[unitCode]) units[unitCode] = { name: unitName, code: unitCode, members: [], priorityId: null };
      ws.unitCode = unitCode;
      ws.userName = userName;
      units[unitCode].members.push({ id, name: userName, ws, guest: false, channel: 'enq' });
      ws.send(JSON.stringify({ type: 'joined', success: true, unitName, id }));
      sendTeamUpdate(unitCode);
    }

    else if (msg.type === 'join-guest') {
      const { token, userName } = msg;
      const guest = guestCodes[token];
      if (!guest || guest.used) {
        ws.send(JSON.stringify({ type: 'joined', success: false, error: 'Code invalide ou déjà utilisé' }));
        return;
      }
      guest.used = true;
      const unitCode = guest.unitCode;
      const unit = units[unitCode];
      if (!unit) { ws.send(JSON.stringify({ type: 'joined', success: false, error: 'Unité introuvable' })); return; }
      ws.unitCode = unitCode;
      ws.userName = userName;
      ws.guest = true;
      unit.members.push({ id, name: userName, ws, guest: true, channel: 'enq' });
      ws.send(JSON.stringify({ type: 'joined', success: true, unitName: unit.name, id, isGuest: true }));
      sendTeamUpdate(unitCode);
    }

    else if (msg.type === 'switch-channel') {
      if (!ws.unitCode) return;
      ws.channel = msg.channel;
      const unit = units[ws.unitCode];
      if (unit) {
        const m = unit.members.find(m => m.id === id);
        if (m) m.channel = msg.channel;
      }
      sendTeamUpdate(ws.unitCode);
    }

    else if (msg.type === 'voice-start') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, ws.channel, { type: 'member-talking', id, name: ws.userName, talking: true }, id);
    }

    else if (msg.type === 'voice-stop') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, ws.channel, { type: 'member-talking', id, name: ws.userName, talking: false }, id);
    }

    else if (msg.type === 'audio-chunk') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, msg.channel || ws.channel, {
        type: 'audio-chunk',
        data: msg.data,
        fromId: id,
        fromName: ws.userName
      }, id);
    }

    else if (msg.type === 'priority-start') {
      if (!ws.unitCode) return;
      const unit = units[ws.unitCode];
      if (!unit) return;
      unit.priorityId = id;
      // Prévenir tout le monde que la priorité est activée
      broadcastAll(ws.unitCode, { type: 'priority-start', id, name: ws.userName }, id);
      console.log(`PRIORITÉ activée par ${ws.userName}`);
    }

    else if (msg.type === 'priority-stop') {
      if (!ws.unitCode) return;
      const unit = units[ws.unitCode];
      if (!unit) return;
      unit.priorityId = null;
      // Prévenir tout le monde que la priorité est terminée
      broadcastAll(ws.unitCode, { type: 'priority-stop', id, name: ws.userName }, id);
      console.log(`PRIORITÉ terminée par ${ws.userName}`);
    }

    else if (msg.type === 'webrtc-offer') {
      const unit = units[ws.unitCode];
      if (!unit) return;
      const target = unit.members.find(m => m.id === msg.targetId);
      if (target && target.ws.readyState === WebSocket.OPEN) {
        target.ws.send(JSON.stringify({ type: 'webrtc-offer', offer: msg.offer, fromId: id, fromName: ws.userName }));
      }
    }

    else if (msg.type === 'webrtc-answer') {
      const unit = units[ws.unitCode];
      if (!unit) return;
      const target = unit.members.find(m => m.id === msg.targetId);
      if (target && target.ws.readyState === WebSocket.OPEN) {
        target.ws.send(JSON.stringify({ type: 'webrtc-answer', answer: msg.answer, fromId: id }));
      }
    }

    else if (msg.type === 'webrtc-ice') {
      const unit = units[ws.unitCode];
      if (!unit) return;
      const target = unit.members.find(m => m.id === msg.targetId);
      if (target && target.ws.readyState === WebSocket.OPEN) {
        target.ws.send(JSON.stringify({ type: 'webrtc-ice', candidate: msg.candidate, fromId: id }));
      }
    }

    else if (msg.type === 'location') {
      if (!ws.unitCode) return;
      broadcastAll(ws.unitCode, { type: 'location-update', id, name: ws.userName, lat: msg.lat, lng: msg.lng }, id);
    }

    else if (msg.type === 'kick') {
      if (!ws.unitCode) return;
      const unit = units[ws.unitCode];
      if (!unit) return;
      const target = unit.members.find(m => m.id === msg.targetId);
      if (target && target.ws) {
        target.ws.send(JSON.stringify({ type: 'kicked' }));
        target.ws.close();
      }
      unit.members = unit.members.filter(m => m.id !== msg.targetId);
      sendTeamUpdate(ws.unitCode);
    }
  });

  ws.on('close', () => {
    if (!ws.unitCode) return;
    const unit = units[ws.unitCode];
    if (!unit) return;
    if (unit.priorityId === id) {
      unit.priorityId = null;
      broadcastAll(ws.unitCode, { type: 'priority-stop', id, name: ws.userName }, id);
    }
    unit.members = unit.members.filter(m => m.id !== id);
    if (unit.members.length === 0) delete units[ws.unitCode];
    else sendTeamUpdate(ws.unitCode);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`OS-TALK Server actif sur port ${PORT}`);
});
