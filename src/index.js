#!/usr/bin/env node
const net = require('net');
const https = require('https');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const chalk = require('chalk');

// ---------- config ----------
function parseArgs() {
  const args = process.argv.slice(2);
  const out = {};
  for (let i = 0; i < args.length; i++) {
    if (args[i].startsWith('--')) {
      const key = args[i].slice(2);
      if (key === 'help') out.help = true;
      else if (args[i + 1] && !args[i + 1].startsWith('--')) { out[key] = args[++i]; }
      else out[key] = true;
    }
  }
  return out;
}

function loadConfig() {
  const args = parseArgs();
  if (args.help) {
    console.log(`Zenthar Miner (ZTH)\nUsage: zenthar-miner [--config file] [--url https://host] [--pool host:port] [--wallet ADDRESS] [--worker NAME] [--threads N]\n`);
    process.exit(0);
  }
  let cfg = {};
  const cfgPath = args.config || path.join(process.cwd(), 'config.json');
  if (fs.existsSync(cfgPath)) {
    try { cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8')); } catch (e) { console.error('bad config', e.message); }
  }
  return {
    url: args.url || cfg.url || '',
    pool: args.pool || cfg.pool || '127.0.0.1:3333',
    wallet: args.wallet || cfg.wallet || cfg.login || '',
    worker: args.worker || cfg.worker || cfg['worker-name'] || 'worker1',
    threads: parseInt(args.threads || cfg.threads || 2, 10),
    configPath: cfgPath
  };
}

const config = loadConfig();
if (!config.wallet) {
  console.error(chalk.red('Wallet address required. Use --wallet or config.json "wallet".'));
  console.error('Example config.json: { "pool": "127.0.0.1:3333", "wallet": "ZTH...", "worker": "rig1", "threads": 4 }');
  process.exit(1);
}

// ---------- state ----------
const state = {
  connected: false,
  url: config.url || '',
  pool: config.pool,
  wallet: config.wallet,
  worker: config.worker,
  threads: config.threads,
  jobId: null,
  blob: null,
  target: 1,
  blockTarget: 4,
  height: 0,
  hashes: 0,
  hashrate: 0,
  accepted: 0,
  rejected: 0,
  blocks: 0,
  startedAt: Date.now(),
  lastHashrateTime: Date.now(),
  lastHashes: 0,
  status: 'connecting'
};

let socket = null;
let buffer = '';

function connect() {
  const [host, port] = config.pool.split(':');
  socket = net.connect(parseInt(port, 10), host, () => {
    state.connected = true;
    state.status = 'logging in';
    const login = {
      id: 1,
      jsonrpc: '2.0',
      method: 'login',
      params: { login: config.wallet, pass: config.worker, agent: `zenthar-miner/1.0 (${process.platform})` }
    };
    socket.write(JSON.stringify(login) + '\n');
  });
  socket.setEncoding('utf8');
  socket.on('data', (d) => {
    buffer += d;
    let idx;
    while ((idx = buffer.indexOf('\n')) !== -1) {
      const line = buffer.slice(0, idx).trim();
      buffer = buffer.slice(idx + 1);
      if (!line) continue;
      try {
        const msg = JSON.parse(line);
        handleMessage(msg);
      } catch (e) {}
    }
  });
  socket.on('close', () => {
    state.connected = false;
    state.status = 'disconnected';
    setTimeout(connect, 5000);
  });
  socket.on('error', (e) => {
    state.status = 'error: ' + e.message;
  });
}

function handleMessage(msg) {
  if (msg.result && msg.result.job) {
    const j = msg.result.job;
    state.jobId = j.job_id;
    state.blob = j.blob;
    state.target = j.target;
    state.blockTarget = j.blockTarget || state.target;
    state.height = j.height || state.height;
    state.status = 'mining';
  }
  if (msg.method === 'job' && msg.params) {
    const j = msg.params;
    state.jobId = j.job_id;
    state.blob = j.blob;
    state.target = j.target;
    state.blockTarget = j.blockTarget || state.target;
    state.height = j.height || state.height;
    state.status = 'mining';
  }
  if (msg.result && msg.result.status === 'OK') {
    state.accepted++;
  }
  if (msg.error) {
    state.rejected++;
  }
}

function submitShare(nonce, hash) {
  if (httpMode && typeof global.__submitShare === 'function') { global.__submitShare(nonce, hash); return; }
  if (!socket || !state.connected) return;
  const req = {
    id: Math.floor(Math.random() * 1e9),
    jsonrpc: '2.0',
    method: 'submit',
    params: { id: state.jobId, job_id: state.jobId, nonce: String(nonce), result: hash }
  };
  socket.write(JSON.stringify(req) + '\n');
}

// ---------- mining loop ----------
function sha256(s) { return crypto.createHash('sha256').update(s, 'utf8').digest('hex'); }

function mineBatch() {
  if (!state.blob || state.status !== 'mining') return;
  const batch = 2000;
  const startNonce = Math.floor(Math.random() * 1e9);
  for (let i = 0; i < batch; i++) {
    const nonce = startNonce + i;
    state.hashes++;
    const hash = sha256(state.blob + '|' + nonce);
    if (hash.slice(0, state.target) === '0'.repeat(state.target)) {
      submitShare(nonce, hash);
      // block-level? pool determines; track if meets blockTarget
      if (hash.slice(0, state.blockTarget) === '0'.repeat(state.blockTarget)) {
        state.blocks++;
      }
    }
  }
}

// ---------- dashboard ----------
function renderDashboard() {
  const now = Date.now();
  const elapsed = (now - state.lastHashrateTime) / 1000;
  if (elapsed >= 1) {
    const h = state.hashes - state.lastHashes;
    state.hashrate = Math.round(h / elapsed);
    state.lastHashes = state.hashes;
    state.lastHashrateTime = now;
  }
  const uptime = Math.floor((now - state.startedAt) / 1000);
  const upStr = `${Math.floor(uptime/3600)}h ${Math.floor((uptime%3600)/60)}m ${uptime%60}s`;
  const hr = state.hashrate >= 1000 ? (state.hashrate/1000).toFixed(2) + ' KH/s' : state.hashrate + ' H/s';
  const lines = [
    chalk.cyan.bold('╔══════════════════════════════════════════════════════════╗'),
    chalk.cyan.bold('║') + chalk.white.bold('          ZENTHAR MINER  (ZTH)  —  XMRig Style            ') + chalk.cyan.bold('║'),
    chalk.cyan.bold('╠══════════════════════════════════════════════════════════╣'),
    chalk.cyan('║') + `  Pool:     ${chalk.white(state.pool)}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Wallet:   ${chalk.white(state.wallet.slice(0,28))}...`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Worker:   ${chalk.white(state.worker)}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Threads:  ${chalk.white(state.threads)}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Status:   ${state.connected ? chalk.green(state.status) : chalk.red(state.status)}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('╠══════════════════════════════════════════════════════════╣'),
    chalk.cyan('║') + `  Hashrate: ${chalk.green.bold(hr)}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Accepted: ${chalk.green(state.accepted)}   Rejected: ${chalk.red(state.rejected)}   Blocks: ${chalk.yellow(state.blocks)}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Shares:   target diff ${state.target}  block diff ${state.blockTarget}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Height:   ${chalk.white(state.height)}   Job: ${state.jobId ? state.jobId.slice(0,12) : 'none'}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan('║') + `  Uptime:   ${chalk.white(upStr)}   Hashes: ${state.hashes}`.padEnd(59) + chalk.cyan('║'),
    chalk.cyan.bold('╚══════════════════════════════════════════════════════════╝'),
    chalk.gray('Press Ctrl+C to exit.')
  ];
  process.stdout.write('\x1b[2J\x1b[H' + lines.join('\n') + '\n');
}

// ---------- HTTP helpers ----------
function httpRequest(urlStr, method, body) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const mod = u.protocol === 'https:' ? https : http;
    const opts = { hostname: u.hostname, port: u.port || (u.protocol==='https:'?443:80), path: u.pathname + u.search, method, headers: { 'Content-Type': 'application/json', 'User-Agent': 'zenthar-miner/1.0' } };
    const req = mod.request(opts, (res) => {
      let data = '';
      res.on('data', (c) => data += c);
      res.on('end', () => { try { resolve(JSON.parse(data)); } catch (e) { resolve({ raw: data }); } });
    });
    req.on('error', reject);
    if (body) req.write(JSON.stringify(body));
    req.end();
  });
}

async function fetchHttpWork() {
  if (!state.url) return;
  try {
    const w = await httpRequest(state.url.replace(/\/$/,'') + '/api/mine/work?wallet=' + encodeURIComponent(state.wallet), 'GET');
    if (w && w.jobId) {
      state.jobId = w.jobId;
      state.blob = `${w.index}|${w.previousHash}|${w.timestamp}|${w.merkleRoot}|${w.difficulty}`;
      state.target = w.difficulty;
      state.blockTarget = w.difficulty;
      state.height = w.index;
      state.status = 'mining';
      state.connected = true;
    }
  } catch (e) { state.status = 'error: ' + e.message; state.connected = false; }
}

async function submitHttpShare(nonce, hash) {
  if (!state.url) return;
  try {
    const r = await httpRequest(state.url.replace(/\/$/,'') + '/api/mine/submit', 'POST', { jobId: state.jobId, nonce: String(nonce), hash, wallet: state.wallet });
    if (r && r.ok) { state.accepted++; if (r.block) state.blocks++; }
    else state.rejected++;
  } catch (e) { state.rejected++; }
}

// ---------- main ----------
const httpMode = !!config.url;
if (httpMode) {
  state.pool = config.url;
  setInterval(renderDashboard, 1000);
  setInterval(fetchHttpWork, 5000);
  fetchHttpWork();
  // override submitShare
  global.__submitShare = submitHttpShare;
  function loop() { mineBatch(); setImmediate(loop); }
  setTimeout(() => { loop(); }, 1500);
} else {
  connect();
  setInterval(renderDashboard, 1000);
  function loop() { mineBatch(); setImmediate(loop); }
  setTimeout(() => { loop(); }, 1000);
}


function loop() {
  mineBatch();
  setImmediate(loop);
}
// start mining after connection
setTimeout(() => { loop(); }, 1000);

process.on('SIGINT', () => {
  console.log('\n' + chalk.yellow('Shutting down miner...'));
  if (socket) socket.end();
  process.exit(0);
});
