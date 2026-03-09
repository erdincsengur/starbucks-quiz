const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = 3000;

// ── In-memory state ──────────────────────────────────────────
let state = {
  phase: 'lobby',      // lobby | question | reveal | scoreboard | final
  qi: -1,
  question: null,
  timeLeft: 20,
  players: {},         // name -> { score, answer, answered }
  questions: [],
};

let timer = null;
const clients = new Set();   // all WebSocket connections
let hostWs = null;           // the host connection

// ── HTTP server ──────────────────────────────────────────────
const server = http.createServer((req, res) => {
  let file = req.url === '/' ? '/index.html' : req.url;
  const filePath = path.join(__dirname, file);

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    const ext = path.extname(filePath);
    const mime = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css' };
    res.writeHead(200, { 'Content-Type': mime[ext] || 'text/plain' });
    res.end(data);
  });
});

// ── WebSocket server ─────────────────────────────────────────
const wss = new WebSocketServer({ server });

function broadcast(msg, excludeWs) {
  const data = JSON.stringify(msg);
  clients.forEach(ws => {
    if (ws !== excludeWs && ws.readyState === 1) ws.send(data);
  });
}

function sendTo(ws, msg) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function startTimer() {
  clearInterval(timer);
  state.timeLeft = 20;
  timer = setInterval(() => {
    state.timeLeft--;
    broadcast({ type: 'TICK', t: state.timeLeft });
    if (state.timeLeft <= 0) {
      clearInterval(timer);
      doReveal();
    }
  }, 1000);
}

function doReveal() {
  clearInterval(timer);
  state.phase = 'reveal';
  const q = state.questions[state.qi];
  // Score players
  Object.values(state.players).forEach(p => {
    if (p.answer === q.ans) p.score += 100 + state.timeLeft * 5;
  });
  broadcast({ type: 'REVEAL', ans: q.ans });
  // Send updated scores to host
  sendTo(hostWs, { type: 'SCORES', players: state.players });
}

wss.on('connection', ws => {
  clients.add(ws);

  // Send current state so late joiners / refreshers catch up
  sendTo(ws, { type: 'STATE', state: publicState() });

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {

      // ── Host messages ──────────────────────────────────────
      case 'HOST_INIT':
        hostWs = ws;
        ws.isHost = true;
        if (msg.questions) state.questions = msg.questions;
        sendTo(ws, { type: 'HOST_OK', playerCount: Object.keys(state.players).length });
        break;

      case 'HOST_QUESTIONS':
        state.questions = msg.questions;
        sendTo(ws, { type: 'HOST_OK' });
        break;

      case 'START_GAME':
        state.phase = 'question';
        state.qi = 0;
        Object.keys(state.players).forEach(n => { state.players[n].score = 0; state.players[n].answer = -1; state.players[n].answered = false; });
        broadcastQuestion();
        break;

      case 'NEXT_Q':
        state.qi++;
        if (state.qi >= state.questions.length) {
          state.phase = 'final';
          broadcast({ type: 'FINAL', scores: sortedScores() });
        } else {
          resetPlayerAnswers();
          broadcastQuestion();
        }
        break;

      case 'HOST_REVEAL':
        doReveal();
        break;

      // ── Player messages ────────────────────────────────────
      case 'JOIN':
        if (!msg.name) break;
        if (!state.players[msg.name]) {
          state.players[msg.name] = { score: 0, answer: -1, answered: false };
        }
        ws.playerName = msg.name;
        sendTo(ws, { type: 'JOINED', name: msg.name, phase: state.phase, qi: state.qi,
          question: state.phase === 'question' ? state.questions[state.qi] : null,
          timeLeft: state.timeLeft });
        // Notify host of new player
        sendTo(hostWs, { type: 'PLAYER_JOINED', name: msg.name, count: Object.keys(state.players).length });
        break;

      case 'ANSWER':
        if (!ws.playerName) break;
        const p = state.players[ws.playerName];
        if (!p || p.answered || state.phase !== 'question') break;
        p.answered = true;
        p.answer = msg.ans;
        // Notify host
        const answeredCount = Object.values(state.players).filter(x => x.answered).length;
        sendTo(hostWs, { type: 'ANSWER_IN', name: ws.playerName, count: answeredCount, total: Object.keys(state.players).length });
        break;
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    if (ws === hostWs) hostWs = null;
  });
});

function broadcastQuestion() {
  const q = state.questions[state.qi];
  state.phase = 'question';
  resetPlayerAnswers();
  broadcast({ type: 'QUESTION', i: state.qi, q: q.q, opts: q.opts, tot: state.questions.length });
  startTimer();
}

function resetPlayerAnswers() {
  Object.values(state.players).forEach(p => { p.answer = -1; p.answered = false; });
}

function sortedScores() {
  return Object.entries(state.players)
    .sort((a, b) => b[1].score - a[1].score)
    .map(([name, d]) => ({ name, score: d.score }));
}

function publicState() {
  return { phase: state.phase, qi: state.qi, timeLeft: state.timeLeft,
    question: state.questions[state.qi] || null, scores: sortedScores() };
}

// ── Start ────────────────────────────────────────────────────
server.listen(PORT, '0.0.0.0', () => {
  const { networkInterfaces } = require('os');
  const nets = networkInterfaces();
  let localIP = 'localhost';
  for (const iface of Object.values(nets)) {
    for (const net of iface) {
      if (net.family === 'IPv4' && !net.internal) { localIP = net.address; break; }
    }
  }
  console.log('\n☕  Starbucks Quiz Night Sunucusu çalışıyor!\n');
  console.log(`   Host ekranı  →  http://localhost:${PORT}/host.html`);
  console.log(`   Oyuncu linki →  http://${localIP}:${PORT}/player.html`);
  console.log(`\n   QR kodu bu linke yönlendir: http://${localIP}:${PORT}/player.html`);
  console.log('\n   (Ctrl+C ile durdurabilirsin)\n');
});
