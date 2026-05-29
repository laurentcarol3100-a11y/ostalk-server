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

function broadcast(unitCode, data, excludeId) {
  const unit = units[unitCode];
  if (!unit) return;
  const msg = JSON.stringify(data);
  unit.members.forEach(m => {
    if (m.id !== excludeId && m.ws && m.ws.readyState === WebSocket.OPEN) {
      m.ws.send(msg);
    }
  });
}

function broadcastAll(unitCode, data) {
  const unit = units[unitCode];
  if (!unit) return;
  const msg = JSON.stringify(data);
  unit.members.forEach(m => {
    if (m.ws && m.ws.readyState === WebSocket.OPEN) {
      m.ws.send(msg);
    }
  });
}

function sendTeamUpdate(unitCode) {
  const unit = units[unitCode];
  if (!unit) return;
  const members = unit.members.map(m => ({ id: m.id, name: m.name, guest: m.guest, channel: m.channel }));
  broadcastAll(unitCode, { type: 'team-update', members });
}

app.get('/', (req, res) => {
  res.json({ status: 'TacLink actif', units: Object.keys(units).length });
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
  const id = 'client_' + (++clientId);
  ws.clientId = id;
  ws.unitCode = null;
  ws.userName = null;
  ws.channel = 'enq';
  ws.guest = false;

  console.log('Nouvelle connexion :', id);

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join-unit') {
      const { unitName, unitCode, userName, channel } = msg;
      if (!units[unitCode]) units[unitCode] = { name: unitName, code: unitCode, members: [] };
      ws.unitCode = unitCode;
      ws.userName = userName;
      ws.channel = channel || 'enq';
      units[unitCode].members.push({ id, name: userName, ws, guest: false, channel: ws.channel });
      console.log(`${userName} rejoint ${unitName}`);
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
      if (!unit) {
        ws.send(JSON.stringify({ type: 'joined', success: false, error: 'Unité introuvable' }));
        return;
      }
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
      broadcast(ws.unitCode, { type: 'member-talking', id, name: ws.userName, talking: true }, id);
    }

    else if (msg.type === 'voice-stop') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, { type: 'member-talking', id, name: ws.userName, talking: false }, id);
    }

    else if (msg.type === 'audio-chunk') {
      if (!ws.unitCode || !msg.data || !msg.channel) return;
      const unit = units[ws.unitCode];
      if (!unit) return;
      const msgStr = JSON.stringify({ type: 'audio-chunk', data: msg.data, from: id });
      // Envoie uniquement aux membres du même canal (sauf l'émetteur)
      unit.members.forEach(m => {
        if (m.id !== id && m.channel === msg.channel && m.ws && m.ws.readyState === WebSocket.OPEN) {
          m.ws.send(msgStr);
        }
      });
    }

    else if (msg.type === 'priority-start') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, { type: 'priority-start', id, name: ws.userName }, id);
    }

    else if (msg.type === 'priority-stop') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, { type: 'priority-stop', id }, id);
    }

    else if (msg.type === 'location') {
      if (!ws.unitCode) return;
      broadcast(ws.unitCode, { type: 'location-update', id, name: ws.userName, lat: msg.lat, lng: msg.lng }, id);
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
    unit.members = unit.members.filter(m => m.id !== id);
    if (unit.members.length === 0) delete units[ws.unitCode];
    else sendTeamUpdate(ws.unitCode);
    console.log(`${ws.userName} déconnecté`);
  });
});

const PORT = 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`TacLink Server actif → http://192.168.1.86:${PORT}`);
});