'use strict';
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.json({ limit: '600kb' }));
app.use(express.static(path.join(__dirname, 'public')));

const dataDir = path.join(__dirname, 'data');
const lbPath = path.join(dataDir, 'leaderboard.json');
const usersPath = path.join(dataDir, 'users.json');

let leaderboard = [];
let users = {};
let dirtyLB = false;
let dirtyUsers = false;
const sessions = new Map();

try {
  if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });
  if (fs.existsSync(lbPath)) leaderboard = JSON.parse(fs.readFileSync(lbPath, 'utf8'));
  if (fs.existsSync(usersPath)) users = JSON.parse(fs.readFileSync(usersPath, 'utf8'));
} catch (e) { leaderboard = []; users = {}; }

// Non-blocking periodic flush (safe for high player counts!)
setInterval(() => {
  if (dirtyLB) {
    dirtyLB = false;
    fs.writeFile(lbPath, JSON.stringify(leaderboard.slice(0, 50), null, 2), () => {});
  }
  if (dirtyUsers) {
    dirtyUsers = false;
    fs.writeFile(usersPath, JSON.stringify(users, null, 2), () => {});
  }
}, 15000);

function hashPassword(password, salt) {
  return crypto.scryptSync(String(password), String(salt), 64).toString('hex');
}
function verifyPassword(password, salt, expectedHex) {
  const actual = Buffer.from(hashPassword(password, salt), 'hex');
  const expected = Buffer.from(expectedHex, 'hex');
  if (actual.length !== expected.length) return false;
  return crypto.timingSafeEqual(actual, expected);
}
function createSession(userKey) {
  const token = crypto.randomBytes(24).toString('hex');
  sessions.set(token, userKey);
  return token;
}
function getAuthUser(req) {
  const auth = String(req.headers.authorization || '');
  if (!auth.startsWith('Bearer ')) return null;
  const userKey = sessions.get(auth.slice(7).trim());
  return userKey && users[userKey] ? { key: userKey, user: users[userKey] } : null;
}

const BAD_WORDS = ['dm','dmm','vl','vcl','cc','clm','ngu','cho'];
function cleanText(s, max = 80) {
  let out = String(s || '').replace(/[<>]/g, '').trim().slice(0, max);
  BAD_WORDS.forEach(w => {
    out = out.replace(new RegExp(`\\b${w}\\b`, 'gi'), '***');
  });
  return out;
}

const authLimit = new Map();
app.get('/api/health', (_req, res) => {
  const channels = {};
  for (const p of players.values()) channels[p.channel] = (channels[p.channel] || 0) + 1;
  res.json({ ok: true, online: players.size, accounts: Object.keys(users).length, channels, leaderboard: leaderboard.slice(0, 10) });
});

function normalizePlayerId(raw) {
  let s = String(raw || '').trim().toUpperCase();
  if (/^\d{6}$/.test(s)) s = 'DL-' + s;
  return s;
}
function isValidPlayerId(id) {
  return /^DL-\d{6}$/.test(id);
}
let lastPlayerIdNum = 0;
function getMaxPlayerIdNum() {
  let maxNum = lastPlayerIdNum;
  for (const u of Object.values(users)) {
    const m = String(u.playerId || '').toUpperCase().match(/^DL-(\d{6})$/);
    if (m) maxNum = Math.max(maxNum, parseInt(m[1], 10));
  }
  return maxNum;
}
function peekNextPlayerId() {
  let next = getMaxPlayerIdNum() + 1;
  while (Object.values(users).some(u => String(u.playerId || '').toUpperCase() === 'DL-' + String(next).padStart(6, '0'))) {
    next++;
  }
  return 'DL-' + String(next).padStart(6, '0');
}
function genPlayerId() {
  const id = peekNextPlayerId();
  const m = id.match(/^DL-(\d{6})$/);
  if (m) lastPlayerIdNum = Math.max(lastPlayerIdNum, parseInt(m[1], 10));
  return id;
}

// Optional persistent PostgreSQL storage (enabled automatically when DATABASE_URL is set & `pg` is installed)
let pgPool = null;
async function initPostgres() {
  const dbUrl = process.env.DATABASE_URL;
  if (!dbUrl) return;
  try {
    const { Pool } = require('pg');
    pgPool = new Pool({ connectionString: dbUrl, ssl: { rejectUnauthorized: false } });
    await pgPool.query('CREATE TABLE IF NOT EXISTS dreamland_kv (k TEXT PRIMARY KEY, v JSONB NOT NULL, updated_at TIMESTAMPTZ DEFAULT NOW())');
    const r = await pgPool.query("SELECT k, v FROM dreamland_kv WHERE k IN ('users','meta','extra_questions','extra_quests')");
    for (const row of r.rows) {
      if (row.k === 'users' && row.v && typeof row.v === 'object') users = row.v;
      if (row.k === 'meta' && row.v && typeof row.v.lastPlayerIdNum === 'number') lastPlayerIdNum = row.v.lastPlayerIdNum;
      if (row.k === 'extra_questions' && Array.isArray(row.v)) extraQuestions = row.v;
      if (row.k === 'extra_quests' && Array.isArray(row.v)) extraQuests = row.v;
    }
    console.log(`[Dreamland DB] Loaded ${Object.keys(users).length} accounts from PostgreSQL.`);
    setInterval(async () => {
      if (!pgPool) return;
      try {
        await pgPool.query(
          "INSERT INTO dreamland_kv (k, v, updated_at) VALUES ('users', $1::jsonb, NOW()) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, updated_at = NOW()",
          [JSON.stringify(users)]
        );
        await pgPool.query(
          "INSERT INTO dreamland_kv (k, v, updated_at) VALUES ('meta', $1::jsonb, NOW()) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, updated_at = NOW()",
          [JSON.stringify({ lastPlayerIdNum })]
        );
      } catch (e) { console.error('[Dreamland DB] Sync error:', e.message); }
    }, 15000);
  } catch (e) {
    console.log('[Dreamland DB] PostgreSQL unavailable, using local JSON fallback:', e.message);
    pgPool = null;
  }
}
initPostgres();

app.get('/api/leaderboard', (_req, res) => {
  const rows = Object.values(users).map(u => {
    const sv = u.save || {};
    const crystals = sv.crystals ? Object.values(sv.crystals).filter(Boolean).length : 0;
    return {
      username: u.username,
      playerId: u.playerId || '',
      cls: sv.cls || '9A1',
      level: Number(sv.level || 1),
      crystals,
      coins: Number(sv.coins || 0),
      bossDefeated: !!sv.bossDefeated
    };
  }).sort((a, b) => (b.level - a.level) || (b.crystals - a.crystals) || (b.coins - a.coins));

  const classMap = {};
  for (const r of rows) {
    const c = r.cls || '9A1';
    if (!classMap[c]) classMap[c] = { cls: c, members: 0, totalLv: 0, totalCrystals: 0 };
    classMap[c].members++;
    classMap[c].totalLv += r.level;
    classMap[c].totalCrystals += r.crystals;
  }
  const classes = Object.values(classMap).sort((a, b) => (b.totalCrystals - a.totalCrystals) || (b.totalLv - a.totalLv));
  res.json({ ok: true, top: rows.slice(0, 30), classes, totalAccounts: rows.length });
});


// --- ADMIN PANEL & DYNAMIC QUESTION BANK (protected by ADMIN_KEY) ---
const extraQPath = path.join(dataDir, 'extra_questions.json');
let extraQuestions = [];
try {
  if (fs.existsSync(extraQPath)) extraQuestions = JSON.parse(fs.readFileSync(extraQPath, 'utf8'));
  if (!Array.isArray(extraQuestions)) extraQuestions = [];
} catch (e) { extraQuestions = []; }

function saveExtraQuestions() {
  fs.writeFile(extraQPath, JSON.stringify(extraQuestions, null, 2), () => {});
  if (pgPool) {
    pgPool.query(
      "INSERT INTO dreamland_kv (k, v, updated_at) VALUES ('extra_questions', $1::jsonb, NOW()) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, updated_at = NOW()",
      [JSON.stringify(extraQuestions)]
    ).catch(e => console.error('[Dreamland DB] extra_questions sync error:', e.message));
  }
}

function requireAdmin(req, res, next) {
  const expected = String(process.env.ADMIN_KEY || '').trim();
  if (!expected) {
    return res.status(503).json({ ok: false, error: 'Chưa cấu hình biến môi trường ADMIN_KEY trên server.' });
  }
  const got = String(req.headers['x-admin-key'] || '').trim();
  if (!got || got.length !== expected.length || !crypto.timingSafeEqual(Buffer.from(got), Buffer.from(expected))) {
    return res.status(403).json({ ok: false, error: 'Sai mã quản trị (ADMIN_KEY).' });
  }
  next();
}

app.get('/api/questions', (_req, res) => {
  res.json({ ok: true, questions: extraQuestions });
});

app.get('/api/admin/overview', requireAdmin, (_req, res) => {
  const channels = {};
  for (const p of players.values()) channels[p.channel] = (channels[p.channel] || 0) + 1;
  res.json({
    ok: true,
    dbMode: pgPool ? 'PostgreSQL' : 'JSON (tạm thời)',
    totalAccounts: Object.keys(users).length,
    online: players.size,
    channels,
    extraQuestions: extraQuestions.length,
    lastPlayerIdNum
  });
});

app.get('/api/admin/accounts', requireAdmin, (_req, res) => {
  const list = Object.entries(users).map(([key, u]) => {
    const sv = u.save || {};
    return {
      key,
      username: u.username,
      playerId: u.playerId || '',
      googleEmail: u.googleEmail || '',
      cls: sv.cls || '9A1',
      level: Number(sv.level || 1),
      crystals: sv.crystals ? Object.values(sv.crystals).filter(Boolean).length : 0,
      coins: Number(sv.coins || 0),
      bossDefeated: !!sv.bossDefeated,
      banned: !!u.banned,
      createdAt: u.createdAt || 0
    };
  }).sort((a, b) => (b.createdAt - a.createdAt));
  res.json({ ok: true, accounts: list });
});

app.delete('/api/admin/accounts/:key', requireAdmin, (req, res) => {
  const key = String(req.params.key || '').toLowerCase();
  if (!users[key]) return res.status(404).json({ ok: false, error: 'Không tìm thấy tài khoản.' });
  const removed = users[key].username;
  delete users[key];
  dirtyUsers = true;
  res.json({ ok: true, removed });
});

app.get('/api/admin/questions', requireAdmin, (_req, res) => {
  res.json({ ok: true, questions: extraQuestions });
});

app.post('/api/admin/questions', requireAdmin, (req, res) => {
  const allowedSubs = ['math','science','lit','history','geo','english','info','sky','market'];
  const allowedDiffs = ['Dễ','Trung bình','Khó'];
  const sub = String(req.body?.sub || '').trim();
  const diff = String(req.body?.diff || 'Trung bình').trim();
  const q = cleanText(req.body?.q, 320);
  const opts = Array.isArray(req.body?.opts) ? req.body.opts.map(o => cleanText(o, 120)).filter(Boolean) : [];
  const ans = Number(req.body?.ans);
  const exp = cleanText(req.body?.exp, 320);
  if (!allowedSubs.includes(sub)) return res.status(400).json({ ok: false, error: 'Môn học không hợp lệ.' });
  if (!allowedDiffs.includes(diff)) return res.status(400).json({ ok: false, error: 'Độ khó không hợp lệ.' });
  if (q.length < 8) return res.status(400).json({ ok: false, error: 'Câu hỏi quá ngắn.' });
  if (opts.length !== 4) return res.status(400).json({ ok: false, error: 'Cần đủ 4 đáp án A/B/C/D.' });
  if (!Number.isInteger(ans) || ans < 0 || ans > 3) return res.status(400).json({ ok: false, error: 'Đáp án đúng phải là 0..3.' });
  if (exp.length < 4) return res.status(400).json({ ok: false, error: 'Vui lòng thêm giải thích đáp án.' });
  const item = { id: 'adm_' + Date.now().toString(36), sub, diff, q, opts, ans, exp };
  extraQuestions.unshift(item);
  saveExtraQuestions();
  res.json({ ok: true, question: item });
});

app.delete('/api/admin/questions/:id', requireAdmin, (req, res) => {
  const id = String(req.params.id || '');
  const before = extraQuestions.length;
  extraQuestions = extraQuestions.filter(x => x.id !== id);
  if (extraQuestions.length === before) return res.status(404).json({ ok: false, error: 'Không tìm thấy câu hỏi.' });
  saveExtraQuestions();
  res.json({ ok: true });
});


const extraQuestsPath = path.join(dataDir, 'extra_quests.json');
let extraQuests = [];
try {
  if (fs.existsSync(extraQuestsPath)) extraQuests = JSON.parse(fs.readFileSync(extraQuestsPath, 'utf8'));
  if (!Array.isArray(extraQuests)) extraQuests = [];
} catch (e) { extraQuests = []; }

function saveExtraQuests() {
  fs.writeFile(extraQuestsPath, JSON.stringify(extraQuests, null, 2), () => {});
  if (pgPool) {
    pgPool.query(
      "INSERT INTO dreamland_kv (k, v, updated_at) VALUES ('extra_quests', $1::jsonb, NOW()) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, updated_at = NOW()",
      [JSON.stringify(extraQuests)]
    ).catch(e => console.error('[Dreamland DB] extra_quests sync error:', e.message));
  }
}

app.patch('/api/admin/accounts/:key', requireAdmin, (req, res) => {
  const key = String(req.params.key || '').toLowerCase();
  const u = users[key];
  if (!u) return res.status(404).json({ ok: false, error: 'Không tìm thấy tài khoản.' });
  if (!u.save || typeof u.save !== 'object') u.save = {};
  if (typeof req.body?.banned === 'boolean') u.banned = req.body.banned;
  if (typeof req.body?.cls === 'string' && ['9A1','9A2','9A3','9A4','9A5','9A6','Lớp khác'].includes(req.body.cls)) u.save.cls = req.body.cls;
  if (Number.isFinite(Number(req.body?.level))) u.save.level = Math.max(1, Math.min(99, Math.round(Number(req.body.level))));
  if (Number.isFinite(Number(req.body?.coins))) u.save.coins = Math.max(0, Math.round(Number(req.body.coins)));
  dirtyUsers = true;
  res.json({ ok: true, banned: !!u.banned, level: u.save.level || 1, coins: u.save.coins || 0, cls: u.save.cls || '9A1' });
});

app.get('/api/quests', (_req, res) => {
  res.json({ ok: true, quests: extraQuests });
});

app.get('/api/admin/quests', requireAdmin, (_req, res) => {
  res.json({ ok: true, quests: extraQuests });
});

app.post('/api/admin/quests', requireAdmin, (req, res) => {
  const title = cleanText(req.body?.title, 80);
  const obj = cleanText(req.body?.obj, 180);
  const sub = String(req.body?.sub || 'math').trim();
  const minLv = Math.max(1, Math.min(20, Math.round(Number(req.body?.minLv || 1))));
  const exp = Math.max(10, Math.min(500, Math.round(Number(req.body?.exp || 60))));
  const coins = Math.max(5, Math.min(500, Math.round(Number(req.body?.coins || 40))));
  if (title.length < 4 || obj.length < 6) return res.status(400).json({ ok: false, error: 'Tên và mục tiêu nhiệm vụ quá ngắn.' });
  const item = { id: 'AQ_' + Date.now().toString(36), title, obj, sub, minLv, exp, coins, cat: 'side' };
  extraQuests.unshift(item);
  saveExtraQuests();
  res.json({ ok: true, quest: item });
});

app.delete('/api/admin/quests/:id', requireAdmin, (req, res) => {
  const id = String(req.params.id || '');
  const before = extraQuests.length;
  extraQuests = extraQuests.filter(x => x.id !== id);
  if (extraQuests.length === before) return res.status(404).json({ ok: false, error: 'Không tìm thấy nhiệm vụ.' });
  saveExtraQuests();
  res.json({ ok: true });
});

app.get('/api/next-id', (_req, res) => {
  res.json({ ok: true, nextId: peekNextPlayerId() });
});
function findByGoogle(email) {
  const em = String(email || '').trim().toLowerCase();
  if (!em) return null;
  for (const [key, u] of Object.entries(users)) {
    if ((u.googleEmail || '').toLowerCase() === em) return { key, user: u };
  }
  return null;
}

app.post('/api/google-auth', (req, res) => {
  const email = String(req.body?.email || '').trim().toLowerCase().slice(0, 80);
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
    return res.status(400).json({ ok: false, error: 'Vui lòng nhập địa chỉ Gmail / email Google hợp lệ.' });
  }
  const found = findByGoogle(email);
  if (found) {
    if (found.user.banned) return res.status(403).json({ ok: false, error: 'Tài khoản này đã bị quản trị viên tạm khóa.' });
    if (!found.user.playerId) { found.user.playerId = genPlayerId(); dirtyUsers = true; }
    return res.json({
      ok: true, exists: true,
      token: createSession(found.key),
      username: found.user.username,
      playerId: found.user.playerId,
      googleEmail: email,
      save: found.user.save
    });
  }
  return res.json({ ok: true, exists: false, googleEmail: email });
});

app.post('/api/register', (req, res) => {
  const username = cleanText(req.body?.username, 18);
  const password = String(req.body?.password || '');
  const rawId = normalizePlayerId(req.body?.playerId);
  if (rawId && !isValidPlayerId(rawId)) return res.status(400).json({ ok: false, error: 'ID phải đúng quy luật DL- và 6 chữ số (vd: DL-000001).' });
  const googleEmail = String(req.body?.googleEmail || '').trim().toLowerCase().slice(0, 80);
  if (username.length < 3) return res.status(400).json({ ok: false, error: 'Tên tài khoản cần ít nhất 3 ký tự.' });
  if (password.length < 6) return res.status(400).json({ ok: false, error: 'Mật khẩu cần ít nhất 6 ký tự.' });
  const key = username.toLowerCase();
  if (users[key]) return res.status(409).json({ ok: false, error: 'Tên tài khoản đã tồn tại, hãy chọn tên khác.' });
  if (rawId && Object.values(users).some(u => (u.playerId || '').toUpperCase() === rawId)) {
    return res.status(409).json({ ok: false, error: `ID "${rawId}" đã được người khác sử dụng.` });
  }
  if (googleEmail && findByGoogle(googleEmail)) {
    return res.status(409).json({ ok: false, error: 'Tài khoản Google này đã đăng ký game rồi.' });
  }
  const playerId = rawId || genPlayerId();
  const _pm = playerId.match(/^DL-(\d{6})$/);
  if (_pm) lastPlayerIdNum = Math.max(lastPlayerIdNum, parseInt(_pm[1], 10));
  const salt = crypto.randomBytes(16).toString('hex');
  const saveObj = req.body?.save && typeof req.body.save === 'object' ? { ...req.body.save, username, playerId, googleEmail } : null;
  users[key] = { username, playerId, googleEmail: googleEmail || '', salt, hash: hashPassword(password, salt), createdAt: Date.now(), save: saveObj };
  dirtyUsers = true;
  res.json({ ok: true, token: createSession(key), username, playerId, googleEmail: googleEmail || '', save: users[key].save });
});

app.post('/api/login', (req, res) => {
  const ip = req.ip || 'ip';
  const now = Date.now();
  if (now - (authLimit.get(ip) || 0) < 500) return res.status(429).json({ ok: false, error: 'Thao tác quá nhanh.' });
  authLimit.set(ip, now);
  const username = cleanText(req.body?.username, 18);
  const record = users[username.toLowerCase()];
  if (!record || !verifyPassword(String(req.body?.password || ''), record.salt, record.hash)) {
    return res.status(401).json({ ok: false, error: 'Sai tên tài khoản hoặc mật khẩu.' });
  }
  if (record.banned) return res.status(403).json({ ok: false, error: 'Tài khoản này đã bị quản trị viên tạm khóa.' });
  if (!record.playerId) { record.playerId = genPlayerId(); dirtyUsers = true; }
  res.json({ ok: true, token: createSession(username.toLowerCase()), username: record.username, playerId: record.playerId, googleEmail: record.googleEmail || '', save: record.save });
});

app.post('/api/logout', (req, res) => {
  const auth = String(req.headers.authorization || '');
  if (auth.startsWith('Bearer ')) sessions.delete(auth.slice(7).trim());
  res.json({ ok: true });
});

app.post('/api/save', (req, res) => {
  const authed = getAuthUser(req);
  if (!authed) return res.status(401).json({ ok: false, error: 'Phiên đăng nhập hết hạn.' });
  if (req.body?.save && typeof req.body.save === 'object') {
    authed.user.save = req.body.save;
    dirtyUsers = true;
  }
  res.json({ ok: true });
});

app.get('/api/load', (req, res) => {
  const authed = getAuthUser(req);
  if (!authed) return res.status(401).json({ ok: false, error: 'Phiên đăng nhập hết hạn.' });
  res.json({ ok: true, username: authed.user.username, save: authed.user.save });
});

function updateLeaderboard(p) {
  const name = cleanText(p.name || 'Học giả', 18);
  const cls = cleanText(p.cls || '9A1', 8);
  const entry = { name, cls, level: Number(p.level) || 1, crystals: Number(p.crystals) || 0, title: cleanText(p.title || '', 22), updated: Date.now() };
  const idx = leaderboard.findIndex(r => r.name === name);
  if (idx >= 0) {
    if (entry.level >= leaderboard[idx].level || entry.crystals >= leaderboard[idx].crystals) leaderboard[idx] = entry;
  } else leaderboard.push(entry);
  leaderboard.sort((a, b) => (b.crystals - a.crystals) || (b.level - a.level));
  leaderboard = leaderboard.slice(0, 30);
  dirtyLB = true;
}

let nextId = 1;
const players = new Map();
const CHANNELS = ['Kenh-1', 'Kenh-2', 'Kenh-3'];

function publicPlayer(p) {
  return {
    id: p.id, name: p.name, cls: p.cls, title: p.title, channel: p.channel,
    region: p.region, x: p.x, y: p.y, dir: p.dir,
    look: p.look, trail: p.trail, pet: p.pet, level: p.level, crystals: p.crystals
  };
}

// Channel + Region sharded broadcast (scales smoothly to hundreds of students!)
function broadcastChannel(channel, obj, excludeId = null, onlyRegion = null) {
  const data = JSON.stringify(obj);
  for (const [id, p] of players.entries()) {
    if (id === excludeId || p.channel !== channel) continue;
    if (onlyRegion !== null && p.region !== onlyRegion) continue;
    if (p.ws.readyState === 1) {
      try { p.ws.send(data); } catch (e) {}
    }
  }
}

wss.on('connection', (ws) => {
  const id = String(nextId++);
  const player = {
    ws, id, name: 'Nhà Thám Hiểm', cls: '9A1', title: '', channel: 'Kenh-1',
    region: 0, x: 528, y: 464, dir: 'down', look: null, trail: 'none', pet: 'none',
    level: 1, crystals: 0, lastChat: 0
  };
  players.set(id, player);

  ws.send(JSON.stringify({
    type: 'welcome',
    id,
    channel: player.channel,
    players: Array.from(players.values()).filter(p => p.channel === player.channel).map(publicPlayer),
    leaderboard: leaderboard.slice(0, 10)
  }));

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    if (msg.type === 'join') {
      player.name = cleanText(msg.name || player.name, 18);
      player.cls = cleanText(msg.cls || '9A1', 8);
      player.title = cleanText(msg.title || '', 22);
      if (Array.isArray(msg.furniture)) player.furniture = msg.furniture.slice(0, 12);
      if (Array.isArray(msg.garden)) player.garden = msg.garden.slice(0, 8);
      player.channel = CHANNELS.includes(msg.channel) ? msg.channel : 'Kenh-1';
      player.region = Number(msg.region) || 0;
      player.x = Number(msg.x) || 528;
      player.y = Number(msg.y) || 464;
      player.dir = msg.dir || 'down';
      player.look = msg.look || null;
      player.trail = cleanText(msg.trail || 'none', 16);
      player.pet = cleanText(msg.pet || 'none', 16);
      player.level = Number(msg.level) || 1;
      player.crystals = Number(msg.crystals) || 0;
      updateLeaderboard(player);
      broadcastChannel(player.channel, { type: 'player_join', player: publicPlayer(player) }, id);
      broadcastChannel(player.channel, { type: 'leaderboard', leaderboard: leaderboard.slice(0, 10) });
    } else if (msg.type === 'move') {
      player.region = Number(msg.region) || 0;
      player.x = Number(msg.x) || player.x;
      player.y = Number(msg.y) || player.y;
      player.dir = msg.dir || player.dir;
      player.look = msg.look || player.look;
      player.trail = cleanText(msg.trail || 'none', 16);
      player.pet = cleanText(msg.pet || 'none', 16);
      if (msg.cls) player.cls = cleanText(msg.cls, 8);
      if (msg.title !== undefined) player.title = cleanText(msg.title, 22);
      if (Array.isArray(msg.furniture)) player.furniture = msg.furniture.slice(0, 12);
      if (Array.isArray(msg.garden)) player.garden = msg.garden.slice(0, 8);
      if (msg.level !== undefined) player.level = Number(msg.level) || 1;
      if (msg.crystals !== undefined) player.crystals = Number(msg.crystals) || 0;
      updateLeaderboard(player);
      // Only send position updates to players in the SAME channel AND SAME region!
      broadcastChannel(player.channel, { type: 'player_move', player: publicPlayer(player) }, id, player.region);
    } else if (msg.type === 'chat') {
      const now = Date.now();
      if (now - player.lastChat < 600) return;
      player.lastChat = now;
      const text = cleanText(msg.text || '', 80);
      if (text) broadcastChannel(player.channel, { type: 'chat', id, name: player.name, text });
    } else if (msg.type === 'emote') {
      const emo = cleanText(msg.emote || '', 6);
      if (emo) broadcastChannel(player.channel, { type: 'emote', id, emote: emo }, null, player.region);
    }
  });

  ws.on('close', () => {
    const ch = player.channel;
    players.delete(id);
    broadcastChannel(ch, { type: 'player_leave', id });
  });
});

// Server-wide Flash Quiz pulse every 15 minutes
setInterval(() => {
  if (players.size === 0) return;
  const payload = JSON.stringify({ type: 'chat', id: '0', name: 'HỆ THỐNG', text: '⚡ Sự kiện Câu Đố Tốc Độ đã bắt đầu! Bấm nút Đấu Tốc Độ để nhận thưởng x2!' });
  for (const p of players.values()) if (p.ws.readyState === 1) { try { p.ws.send(payload); } catch(e){} }
}, 15 * 60 * 1000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Dreamland v2.0 sharded server listening on http://localhost:${PORT}`);
});
