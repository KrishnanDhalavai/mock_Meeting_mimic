// tts_ws_server.js
// npm: ws
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const OUT_DIR = path.join(__dirname, 'tts_received');
if (!fs.existsSync(OUT_DIR)) fs.mkdirSync(OUT_DIR, { recursive: true });

const wss = new WebSocket.Server({ port: 4000 }, () => {
  console.log('Mock TTS WebSocket server running on ws://localhost:4000');
});

wss.on('connection', (ws, req) => {
  console.log('Client connected', req.socket.remoteAddress);

  ws.on('message', (msg) => {
    console.log('Received message:', msg.toString().slice(0, 500));
    try {
      const obj = JSON.parse(msg.toString());
      if (obj.type === 'speak' && obj.text) {
        const id = Date.now();
        const fname = path.join(OUT_DIR, `tts_${id}.txt`);
        fs.writeFileSync(fname, obj.text, 'utf8');
        console.log('Wrote TTS text to', fname);

        // Optionally send a fake audio-ready event
        ws.send(JSON.stringify({ type: 'audio_ready', file: fname }));
      } else {
        ws.send(JSON.stringify({ status: 'ok', info: 'received' }));
      }
    } catch (e) {
      console.error('Invalid message JSON', e);
      ws.send(JSON.stringify({ error: 'invalid json' }));
    }
  });

  ws.on('close', () => {
    console.log('Client disconnected');
  });
});
