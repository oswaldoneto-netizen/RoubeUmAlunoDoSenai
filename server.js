const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
const srv = http.createServer(app);
const wss = new WebSocketServer({ server: srv });

// Banco de dados simples em arquivo JSON (persiste contas, dinheiro e alunos)
const DB_FILE = path.join(process.env.DATA_DIR || __dirname, 'accounts.json'); // no Render: DATA_DIR=/data (Disk)
let DB = {};
try {
  if (fs.existsSync(DB_FILE)) DB = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
} catch (e) {
  DB = {};
}
// PERSISTÊNCIA: no Render grátis o disco é apagado a cada deploy/reinício.
// Por isso, se existir a variável DATABASE_URL (Postgres grátis do Neon/Supabase), as contas
// são salvas lá e NUNCA somem. Sem ela, usa o arquivo (accounts.json).
let pool = null;
if (process.env.DATABASE_URL) {
  try {
    const { Pool } = require('pg');
    pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false }, max: 3 });
    pool.on('error', e => console.log('pg erro:', e.message));
  } catch (e) { console.log('Instale o pacote pg (npm i pg):', e.message); }
}
let dirty = false, pushing = false;
async function pushPg() {
  if (!pool || pushing || !dirty) return;
  pushing = true; dirty = false;
  try {
    await pool.query('INSERT INTO kv(k,v) VALUES($1,$2) ON CONFLICT(k) DO UPDATE SET v=$2', ['db', JSON.stringify(DB)]);
  } catch (e) { dirty = true; console.log('Falha ao salvar no Postgres:', e.message); }
  pushing = false;
}
async function loadPg() {
  if (!pool) return;
  try {
    await pool.query('CREATE TABLE IF NOT EXISTS kv(k text PRIMARY KEY, v text)');
    const r = await pool.query('SELECT v FROM kv WHERE k=$1', ['db']);
    if (r.rows[0]) DB = JSON.parse(r.rows[0].v);
    console.log('Contas carregadas do Postgres:', Object.keys(DB).length);
  } catch (e) { console.log('Falha ao carregar do Postgres:', e.message); }
}
const saveDB = () => {
  try { fs.writeFileSync(DB_FILE, JSON.stringify(DB, null, 2)); } catch (e) {}
  dirty = true;
};
setInterval(pushPg, 3000);
if (process.on) {
  const bye = async () => { dirty = true; pushing = false; await pushPg(); process.exit(0); };
  process.on('SIGTERM', bye); process.on('SIGINT', bye);
}
const sha = (p) => crypto.createHash('sha256').update(String(p)).digest('hex');
const hashPass = (p) => { const sl = crypto.randomBytes(8).toString('hex'); return sl + ':' + crypto.scryptSync(String(p), sl, 32).toString('hex'); };
const checkPass = (p, h) => { if (!h.includes(':')) return sha(p) === h; const [sl, x] = h.split(':'); return crypto.scryptSync(String(p), sl, 32).toString('hex') === x; };
const ensure = (a) => {
  a.up = a.up || { s: 0, l: 0, i: 0 }; a.reb = a.reb || 0;
  if (!Array.isArray(a.slots)) a.slots = [];
  while (a.slots.length < 12) a.slots.push(-1);
};

// Raridades: nome, preço compra, geração $/s, chance(%)
const R = [
  { n: 'Comum', p: 100, g: 2, w: 50 },
  { n: 'Raro', p: 500, g: 10, w: 28 },
  { n: 'Épico', p: 1000, g: 25, w: 13 },
  { n: 'Lendário', p: 5000, g: 110, w: 6 },
  { n: 'Mítico', p: 12500, g: 280, w: 2.5 },
  { n: 'ALUNO GOD', p: 30000, g: 750, w: 0.5 }
];

const S = [
  [0, 'Henrico'], [0, 'Nicolas'], [0, 'Tadala'], [0, 'Da Jega'],
  [1, 'Gesse'], [1, 'Murilo'], [1, 'Bagre'],
  [2, 'Felipin'], [2, 'Kenedy'], [2, 'Fefa'],
  [3, 'Vini'], [3, 'Bahia'],
  [4, 'Jadrian'], [4, 'Jão'],
  [5, 'Oswaldo AIN'], [5, 'Felipin Pai'], [5, 'Jadrian Macaco']
];

const MU = [1, 2, 3, 5];
const MN = ['', '🟡 Dourado ', '💎 Diamante ', '🌈 Arco-íris '];
const nm = k => MN[(k / 100) | 0] + S[k % 100][1];
const BX = [-30, -10, 10, 30];
const bp = s => ({ x: BX[s % 4], z: s < 4 ? -28 : 28, s: s < 4 ? -1 : 1 });
const sp = (s, i) => { const b = bp(s); return { x: b.x + ((i % 4) - 1.5) * 3.2, z: b.z + b.s * (3 - 4 * ((i / 4) | 0)) }; };
const pad = s => { const b = bp(s); return { x: b.x + 6.4, z: b.z - b.s * 3 }; };
const lockPad = s => { const b = bp(s); return { x: b.x - 6.2, z: b.z - b.s * 4.5 }; };
const inBase = (s, x, z) => { const b = bp(s); return Math.abs(x - b.x) < 8 && Math.abs(z - b.z) < 6.5; };

const WALK_DURATION = 9000;
const LOCK_DURATION = 30000;
const LOCK_COOLDOWN = 15000;

const nb = () => ({ o: null, sl: Array(12).fill(-1), pend: 0, lockUntil: 0, cdUntil: 0 });
const rooms = [1, 2, 3, 4, 5, 6].map(i => ({
  n: 'Servidor ' + i,
  P: new Map(),
  belt: [],
  id: 1,
  sp: 0,
  heat: [0, 0, 0, 0, 0, 0],
  luckUntil: 0, ev: null, evNext: Date.now() + 120000, tk: 0,
  B: Array.from({ length: 8 }, nb),
  W: []
}));

let nid = 1;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const msg = (ws, t) => send(ws, { t: 'msg', m: t });
const rl = () => rooms.map(r => [r.n, r.P.size]);
const free = b => b.sl.findIndex((v, i) => v === -1 && i < (b.cap || 8));
const price = (rm, k) => Math.round(R[S[k % 100][0]].p * MU[(k / 100) | 0] * (1 + rm.heat[S[k % 100][0]]));
const sellPrice = (k) => Math.round(R[S[k % 100][0]].p * 0.5 * MU[(k / 100) | 0]);
const rand = (rm) => {
  const now = Date.now();
  const roll = () => { let t = Math.random() * 100, r = 0; for (; r < 5 && t > R[r].w; r++) t -= R[r].w; return r; };
  let r = roll();
  if (now < rm.luckUntil) r = Math.max(r, roll(), roll());
  if (rm.ev && now < rm.ev.until && Math.random() < (rm.ev.abuse ? 1 : 0.5)) r = Math.max(r, rm.ev.minR);
  const c = S.map((s, i) => [s[0], i]).filter(a => a[0] === r);
  const q = Math.random() * 100; let mu = q < 1 ? 3 : q < 4 ? 2 : q < 14 ? 1 : 0;
  if (rm.ev && rm.ev.abuse && now < rm.ev.until && mu === 0) mu = 1 + (Math.random() * 3 | 0);
  return c[Math.random() * c.length | 0][1] + 100 * mu;
};
const byslot = (rm, s) => [...rm.P.values()].find(w => w.p.slot === s);

// Sincroniza progresso do jogador online na conta salva
function syncAccount(p) {
  if (!p || !p.userKey || !DB[p.userKey]) return;
  const b = p.rm.B[p.slot];
  // Converte slots em caminhada (-2) de volta para o aluno para não perder se desconectar
  const cleanSlots = b.sl.map((val, idx) => {
    if (val === -2) {
      const w = p.rm.W.find(x => x.s === p.slot && x.i === idx);
      return w ? w.k : -1;
    }
    return val;
  });
  DB[p.userKey].money = Math.floor(p.money + b.pend);
  DB[p.userKey].slots = cleanSlots;
}

// Gera Top 10 mais ricos (contas salvas + jogadores online)
function getLeaderboard() {
  for (const rm of rooms) {
    for (const ws of rm.P.values()) syncAccount(ws.p);
  }
  return Object.values(DB)
    .map(acc => ({ name: acc.name, reb: acc.reb || 0, money: Math.floor(acc.money || 0) }))
    .sort((a, b) => b.money - a.money)
    .slice(0, 10);
}

// ===== CHAT E ADMIN =====
// Defina no Render: ADMIN_NICKS=seunick  (vários separados por vírgula)
// OswaldinDEV é admin fixo. A senha dele fica SÓ aqui no servidor (no Render: variável ADMIN_PASS).
const ADMIN_PASS = process.env.ADMIN_PASS || '02072482';
const ADMINS = new Set(['oswaldindev', ...(process.env.ADMIN_NICKS || '').split(',').map(x => x.trim().toLowerCase()).filter(Boolean)]);
function ensureAdmins() {
  const k = 'oswaldindev';
  if (!DB[k]) DB[k] = { name: 'OswaldinDEV', pass: hashPass(ADMIN_PASS), money: 250, slots: Array(12).fill(-1) };
  else if (!checkPass(ADMIN_PASS, DB[k].pass)) DB[k].pass = hashPass(ADMIN_PASS);
  DB[k].name = 'OswaldinDEV';
}
const isAdmin = p => !!p && ADMINS.has(p.userKey);
const norm = x => String(x).toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/\s+/g, '');
const sys = (ws, t) => send(ws, { t: 'chat', n: 'SISTEMA', s: 0, a: 1, m: t });
const toRoom = (rm, o) => { const j = JSON.stringify(o); for (const w of rm.P.values()) if (w.readyState === 1) w.send(j); };
function chat(ws, text) {
  const p = ws.p; if (!p) return;
  text = String(text || '').trim().slice(0, 120); if (!text) return;
  const now = Date.now(); if (now - (p.chatAt || 0) < 700) return; p.chatAt = now;
  if (text[0] === '/') return admin(ws, text);
  toRoom(p.rm, { t: 'chat', n: p.name, s: p.slot, a: isAdmin(p) ? 1 : 0, m: text });
}
function admin(ws, text) {
  const p = ws.p, rm = p.rm, now = Date.now();
  if (!isAdmin(p)) return sys(ws, 'Você não tem permissão de admin!');
  const parts = text.slice(1).trim().split(/\s+/), c = norm(parts.shift() || ''), a = parts;
  const setEv = (n, minR, extra) => { rm.ev = Object.assign({ n, minR, until: now + 60000 }, extra || {}); for (const w of rm.P.values()) msg(w, n + '! 60s!'); };
  const who = q => [...rm.P.values()].map(w => w.p).find(x => norm(x.name) === norm(q));
  const stu = () => { // "nome [mutação 0-3] [qtd]"
    const t = [...a], nums = [];
    while (t.length > 1 && /^\d+$/.test(t[t.length - 1])) nums.unshift(+t.pop());
    const q = norm(t.join('')), i = S.findIndex(x => norm(x[1]) === q) >= 0 ? S.findIndex(x => norm(x[1]) === q) : S.findIndex(x => norm(x[1]).includes(q));
    return i < 0 ? null : { k: i + 100 * Math.min(3, nums[0] || 0), n: Math.min(20, nums[1] || 1) };
  };
  if (c === 'ajuda' || c === 'help') {
    sys(ws, '/fly (Shift sobe, C desce) • /evento chuva|oswaldo|epica|sorte • /abuse • /limpar • /anuncio texto');
    return sys(ws, '/dinheiro N [nick] • /spawn (ou /brainrot) nome [mut0-3] [qtd] (esteira) • /dar nome [mut] [qtd] (sua base) • /tp nick');
  }
  if (c === 'fly') { p.fly = !p.fly; if (!p.fly) p.y = 0; send(ws, { t: 'fly', on: p.fly }); return sys(ws, p.fly ? '🕊️ Voo ligado! Shift sobe, C desce.' : 'Voo desligado.'); }
  if (c === 'evento') {
    const e = { chuva: ['🌧️ CHUVA DE LENDÁRIOS', 3], oswaldo: ['👑 DIA DO OSWALDO', 5], epica: ['🔥 ESTEIRA ÉPICA', 2] }[norm(a[0] || '')];
    if (e) return setEv(e[0], e[1]);
    if (norm(a[0] || '') === 'sorte') { rm.luckUntil = now + 60000; return setEv('🍀 SORTE GERAL', 0); }
    return sys(ws, 'Use: /evento chuva | oswaldo | epica | sorte');
  }
  if (c === 'abuse' || c === 'abuso') { rm.luckUntil = now + 60000; return setEv('💥 ADMIN ABUSE', 3, { abuse: true }); }
  if (c === 'sorte') { rm.luckUntil = now + 300000; return sys(ws, '🍀 Sorte máxima por 5 minutos na sala!'); }
  if (c === 'limpar') { rm.belt = []; return sys(ws, 'Esteira limpa.'); }
  if (c === 'anuncio') {
    const t = a.join(' ').slice(0, 100); if (!t) return sys(ws, 'Use: /anuncio texto');
    for (const r of rooms) { toRoom(r, { t: 'chat', n: '📢 ANÚNCIO', s: 0, a: 1, m: t }); for (const w of r.P.values()) msg(w, '📢 ' + t); }
    return;
  }
  if (c === 'dinheiro') {
    const n = Math.floor(+a[0]); if (!isFinite(n)) return sys(ws, 'Use: /dinheiro N [nick]');
    const t = a[1] ? who(a[1]) : p; if (!t) return sys(ws, 'Jogador não encontrado nesta sala.');
    t.money = Math.max(0, Math.min(1e12, t.money + n)); syncAccount(t); return sys(ws, '💰 ' + t.name + ' agora tem $' + t.money);
  }
  if (c === 'spawn' || c === 'spawnar' || c === 'brainrot') {
    const r = stu(); if (!r) return sys(ws, 'Aluno não encontrado. Use: /spawn nome [mut0-3] [qtd]');
    for (let i = 0; i < r.n; i++) rm.belt.push({ id: rm.id++, k: r.k, x: Math.max(-40, Math.min(38, p.x)) + i * 1.5 });
    return sys(ws, '✨ ' + r.n + 'x ' + nm(r.k) + ' na esteira!');
  }
  if (c === 'dar') {
    const r = stu(), b = rm.B[p.slot]; if (!r) return sys(ws, 'Aluno não encontrado. Use: /dar nome [mut0-3] [qtd]');
    let n = 0; for (; n < r.n; n++) { const i = free(b); if (i < 0) break; b.sl[i] = r.k; }
    syncAccount(p); return sys(ws, '🎁 ' + n + 'x ' + nm(r.k) + ' na sua base' + (n < r.n ? ' (base cheia!)' : '!'));
  }
  if (c === 'tp') {
    const t = who(a[0] || ''); if (!t) return sys(ws, 'Jogador não encontrado nesta sala.');
    p.x = t.x + 2; p.z = t.z; send(ws, { t: 'tp', x: p.x, z: p.z }); return sys(ws, 'Teleportado para ' + t.name);
  }
  sys(ws, 'Comando desconhecido. Digite /ajuda');
}

// ===== UPGRADES DA BASE =====
const UP = { s: [1e4, 25e3, 6e4, 15e5 / 10], l: [3e3, 6e3, 12e3, 24e3, 48e3], i: [2e3, 5e3, 12e3, 3e4, 75e3, 15e4] };
const rebCost = a => 200000 * (a.reb + 1);
function applyUp(p, b) {
  const a = DB[p.userKey];
  b.cap = 8 + a.up.s; b.ld = a.up.l * 10000; b.mul = (1 + 0.25 * a.up.i) * (1 + 0.5 * a.reb);
}
function sendMe(ws) {
  const p = ws.p; if (!p) return;
  const a = DB[p.userKey], now = Date.now(), ev = p.rm.ev;
  send(ws, {
    t: 'me', adm: isAdmin(p), up: a.up, reb: a.reb,
    cost: { s: UP.s[a.up.s] ?? null, l: UP.l[a.up.l] ?? null, i: UP.i[a.up.i] ?? null, luck: 15000, boots: 4000, reb: rebCost(a) },
    boots: Math.max(0, p.bootsUntil - now), luck: Math.max(0, p.rm.luckUntil - now),
    ev: ev && now < ev.until ? [ev.n, Math.ceil((ev.until - now) / 1000)] : null
  });
}
function upgrade(ws, w) {
  const p = ws.p, a = DB[p.userKey], rm = p.rm, b = rm.B[p.slot], now = Date.now();
  if (p.stun > 0) return;
  const pay = c => { if (p.money < c) { msg(ws, 'Dinheiro insuficiente! Precisa de $' + c); return false; } p.money -= c; return true; };
  if (w === 's' || w === 'l' || w === 'i') {
    const c = UP[w][a.up[w]];
    if (c == null) return msg(ws, 'Esse upgrade já está no máximo!');
    if (!pay(c)) return;
    a.up[w]++; applyUp(p, b); msg(ws, '✅ Upgrade comprado!');
  } else if (w === 'luck') {
    if (!pay(15000)) return;
    rm.luckUntil = now + 60000;
    for (const c of rm.P.values()) msg(c, '🍀 ' + p.name + ' usou Poção de Sorte! 60s de sorte!');
  } else if (w === 'boots') {
    if (!pay(4000)) return;
    p.bootsUntil = now + 45000; msg(ws, '👟 Botas velozes por 45s!');
  } else if (w === 'reb') {
    if (p.money < rebCost(a)) return msg(ws, 'Precisa de $' + rebCost(a) + ' para renascer!');
    a.reb++; p.money = 250; b.sl = Array(12).fill(-1); b.pend = 0;
    rm.W = rm.W.filter(x => x.s !== p.slot); applyUp(p, b);
    msg(ws, '🔁 RENASCEU! Renda permanente x' + (1 + 0.5 * a.reb));
  } else return;
  syncAccount(p); saveDB(); sendMe(ws);
}

wss.on('connection', ws => {
  ws.p = null;
  ws.accKey = null;
  send(ws, { t: 'rooms', l: rl() });
  send(ws, { t: 'lb', top: getLeaderboard() });

  ws.on('message', d => {
    let m;
    try { m = JSON.parse(d); } catch { return; }
    const p = ws.p, now = Date.now();

    if (m.t === 'rooms') return send(ws, { t: 'rooms', l: rl() });

    // LOGIN E CADASTRO DE CONTA
    if (m.t === 'auth') {
      const rawName = String(m.name || '').trim().slice(0, 14);
      const pass = String(m.pass || '').trim();
      if (rawName.length < 3 || pass.length < 3) {
        return send(ws, { t: 'authErr', m: 'Nick e senha precisam ter pelo menos 3 caracteres!' });
      }
      const key = rawName.toLowerCase();
      if (m.mode === 'register') {
        if (DB[key]) return send(ws, { t: 'authErr', m: 'Esse nick já existe! Clique em Entrar.' });
        DB[key] = { name: rawName, pass: hashPass(pass), money: 250, slots: Array(12).fill(-1) };
        saveDB();
        ws.accKey = key;
        return send(ws, { t: 'authOk', name: rawName, money: DB[key].money });
      } else {
        const acc = DB[key];
        if (!acc || !checkPass(pass, acc.pass)) {
          return send(ws, { t: 'authErr', m: 'Nick ou senha incorretos!' });
        }
        // Evita login duplicado simultâneo
        for (const rm of rooms) {
          for (const client of rm.P.values()) {
            if (client.p.userKey === key) {
              return send(ws, { t: 'authErr', m: 'Essa conta já está jogando em um servidor!' });
            }
          }
        }
        if (!acc.pass.includes(':')) { acc.pass = hashPass(pass); saveDB(); }
        ws.accKey = key;
        return send(ws, { t: 'authOk', name: acc.name, money: acc.money });
      }
    }

    // ENTRAR EM UM SERVIDOR
    if (m.t === 'join' && !p) {
      if (!ws.accKey || !DB[ws.accKey]) return msg(ws, 'Faça login antes de entrar!');
      const rm = rooms[m.room];
      if (!rm) return;
      const sl = rm.B.findIndex(b => b.o == null);
      if (sl < 0) return msg(ws, 'Servidor cheio!');

      const acc = DB[ws.accKey]; ensure(acc);
      const b = bp(sl), id = nid++;
      ws.p = {
        id,
        userKey: ws.accKey,
        name: acc.name,
        rm,
        slot: sl,
        x: b.x,
        z: b.z - b.s * 4,
        r: 0,
        money: acc.money,
        carry: null,
        stun: 0,
        hit: 0,
        sw: 0,
        fm: 0,
        padCd: 0,
        bootsUntil: 0,
        y: 0, fly: false
      };
      rm.B[sl] = {
        o: id,
        sl: [...acc.slots],
        cap: 8 + acc.up.s,
        pend: 0,
        lockUntil: 0,
        cdUntil: 0
      };
      applyUp(ws.p, rm.B[sl]);
      rm.P.set(id, ws);
      send(ws, { t: 'joined', id, slot: sl, x: ws.p.x, z: ws.p.z });
      return sendMe(ws);
    }

    if (!p) return;
    const rm = p.rm;

    if (m.t === 'pos') {
      if (p.stun > 0) return;
      p.x = Math.max(-48, Math.min(48, +m.x || 0));
      p.z = Math.max(-42, Math.min(42, +m.z || 0));
      p.r = +m.r || 0;
      p.y = p.fly ? Math.max(0, Math.min(60, +m.y || 0)) : 0;
    } else if (m.t === 'chat') {
      chat(ws, m.m);
    } else if (m.t === 'up') {
      upgrade(ws, m.w);
    } else if (m.t === 'buy') {
      const it = rm.belt.find(b => b.id === m.id);
      if (!it || p.stun > 0) return;
      if (Math.abs(p.x - it.x) > 6 || Math.abs(p.z) > 8) return;
      const b = rm.B[p.slot], i = free(b);
      if (i < 0) return msg(ws, 'Sua base está cheia! Venda um aluno com Q.');
      const pr = price(rm, it.k);
      if (p.money < pr) return msg(ws, 'Dinheiro insuficiente! Precisa de $' + pr);
      p.money -= pr;
      rm.heat[S[it.k%100][0]] += 0.15;
      rm.belt = rm.belt.filter(x => x !== it);
      b.sl[i] = -2;
      rm.W.push({ k: it.k, s: p.slot, i, t0: now, fx: it.x });
      syncAccount(p);
      msg(ws, 'Comprou ' + nm(it.k) + ' por $' + pr);
    } else if (m.t === 'sell') {
      if (p.stun > 0) return;
      const b = rm.B[p.slot], idx = +m.idx;
      if (idx < 0 || idx > 11 || b.sl[idx] < 0) return;
      const a = sp(p.slot, idx);
      if (Math.hypot(p.x - a.x, p.z - a.z) > 4.2) return;
      const k = b.sl[idx], val = sellPrice(k);
      b.sl[idx] = -1;
      p.money += val;
      syncAccount(p);
      msg(ws, 'Vendeu ' + nm(k) + ' por +$' + val + '!');
    } else if (m.t === 'lock') {
      const b = rm.B[p.slot];
      if (now < b.lockUntil) return msg(ws, 'Base já está trancada!');
      if (now < b.cdUntil) return msg(ws, 'Aguarde ' + Math.ceil((b.cdUntil - now) / 1000) + 's para trancar!');
      b.lockUntil = now + LOCK_DURATION + (b.ld || 0);
      b.cdUntil = b.lockUntil + LOCK_COOLDOWN;
      msg(ws, '🔒 Base TRANCADA!');
    } else if (m.t === 'act') {
      if (p.carry || p.stun > 0) return;
      for (let s = 0; s < 8; s++) {
        const b = rm.B[s];
        const locked = now < b.lockUntil;
        if (s === p.slot || b.o == null || locked) continue;
        for (let i = 0; i < 12; i++) {
          if (b.sl[i] < 0) continue;
          const a = sp(s, i);
          if (Math.hypot(p.x - a.x, p.z - a.z) < 3.8) {
            p.carry = { k: b.sl[i], from: s };
            b.sl[i] = -1;
            const victim = byslot(rm, s);
            if (victim) {
              syncAccount(victim.p);
              msg(victim, '🚨 ' + p.name + ' roubou ' + nm(p.carry.k) + '! Bata nele!');
            }
            msg(ws, 'Você roubou ' + nm(p.carry.k) + '! Corra pra sua base!');
            return;
          }
        }
      }
      msg(ws, 'Nada para pegar aqui (base trancada ou longe)');
    } else if (m.t === 'hit') {
      if (now - p.hit < 800) return;
      p.hit = now;
      p.sw = 3;
      for (const w of rm.P.values()) {
        const q = w.p;
        if (q.carry && q.carry.from === p.slot && Math.hypot(p.x - q.x, p.z - q.z) < 5) {
          const b = rm.B[p.slot], i = free(b);
          if (i >= 0) b.sl[i] = q.carry.k;
          syncAccount(p);
          msg(ws, 'Você recuperou ' + nm(q.carry.k) + '!');
          msg(w, 'Levou uma bastonada! Aluno voltou.');
          q.carry = null;
          q.stun = 1.5;
          break;
        }
      }
    }
  });

  ws.on('close', () => {
    const p = ws.p;
    if (!p) return;
    const rm = p.rm;
    if (p.carry) {
      const o = byslot(rm, p.carry.from);
      if (o) {
        const i = free(rm.B[o.p.slot]);
        if (i >= 0) rm.B[o.p.slot].sl[i] = p.carry.k;
        syncAccount(o.p);
      }
    }
    syncAccount(p);
    saveDB();
    rm.B[p.slot] = nb();
    rm.W = rm.W.filter(w => w.s !== p.slot);
    rm.P.delete(p.id);
  });
});

// Loop principal da simulação (100ms)
setInterval(() => {
  const now = Date.now();
  for (const rm of rooms) {
    if (!rm.P.size) { rm.belt = []; continue; }
    if (now > rm.evNext) {
      const E = [['🌧️ CHUVA DE LENDÁRIOS', 3], ['👑 DIA DO OSWALDO', 5], ['🔥 ESTEIRA ÉPICA', 2]], e = E[Math.random() * 3 | 0];
      rm.ev = { n: e[0], minR: e[1], until: now + 60000 };
      rm.evNext = now + 180000 + Math.random() * 120000;
      for (const w of rm.P.values()) msg(w, e[0] + '! 60s de raridades altas!');
    }
    if (++rm.tk % 10 === 0) for (const w of rm.P.values()) sendMe(w);
    rm.sp -= 0.1;
    if (rm.sp <= 0) { rm.sp = (rm.ev && rm.ev.abuse && now < rm.ev.until) ? 1.2 : 5.5; rm.belt.push({ id: rm.id++, k: rand(rm), x: -42 }); }
    rm.belt.forEach(b => b.x += 0.15);
    rm.belt = rm.belt.filter(b => b.x < 42);
    rm.heat = rm.heat.map(h => h * 0.99);

    for (const b of rm.B) for (const k of b.sl) if (k >= 0) b.pend += R[S[k%100][0]].g * MU[(k / 100) | 0] * (b.mul || 1) * 0.1;
    rm.W = rm.W.filter(w => {
      if (now < w.t0 + WALK_DURATION) return true;
      rm.B[w.s].sl[w.i] = w.k;
      return false;
    });

    for (const ws of rm.P.values()) {
      const p = ws.p, b = rm.B[p.slot];
      if (p.stun > 0) p.stun -= 0.1;
      if (p.sw > 0) p.sw--;

      // Tapete verde: coleta dinheiro
      const d = pad(p.slot);
      if (Math.hypot(p.x - d.x, p.z - d.z) < 2.8 && b.pend >= 1) {
        const g = Math.floor(b.pend);
        p.money += g;
        b.pend -= g;
      }

      // Botão azul no chão da base: pisa para trancar
      const lp = lockPad(p.slot);
      if (Math.hypot(p.x - lp.x, p.z - lp.z) < 1.6 && now > p.padCd) {
        p.padCd = now + 1500;
        if (now >= b.lockUntil && now >= b.cdUntil) {
          b.lockUntil = now + LOCK_DURATION + (b.ld || 0);
          b.cdUntil = b.lockUntil + LOCK_COOLDOWN;
          msg(ws, '🔒 Base TRANCADA!');
        }
      }

      // Entrega aluno roubado na base
      if (p.carry && inBase(p.slot, p.x, p.z)) {
        const i = free(b);
        if (i >= 0) {
          b.sl[i] = p.carry.k;
          syncAccount(p);
          msg(ws, nm(p.carry.k) + ' chegou na sua base! 🎉');
          p.carry = null;
        } else if (now > p.fm) {
          p.fm = now + 2500;
          msg(ws, 'Base cheia!');
        }
      }
    }

    const st = JSON.stringify({
      t: 's',
      belt: rm.belt.map(b => [b.id, b.k, +b.x.toFixed(1), price(rm, b.k)]),
      P: [...rm.P.values()].map(w => {
        const p = w.p;
        return [p.id, p.name, p.slot, +p.x.toFixed(1), +p.z.toFixed(1), +p.r.toFixed(2), Math.floor(p.money), p.carry ? p.carry.k : -1, p.stun > 0 ? 1 : 0, p.sw > 0 ? 1 : 0, +(p.y || 0).toFixed(1)];
      }),
      B: rm.B.map((b, s) => {
        const locked = now < b.lockUntil;
        const rem = locked ? Math.ceil((b.lockUntil - now) / 1000) : (now < b.cdUntil ? Math.ceil((b.cdUntil - now) / 1000) : 0);
        return [b.o, b.sl, Math.floor(b.pend), locked ? 1 : 0, rem, now < b.cdUntil ? 1 : 0, +(b.mul || 1).toFixed(2), b.cap || 8];
      }),
      W: rm.W.map(w => {
        const a = sp(w.s, w.i), f = Math.min(1, (now - w.t0) / WALK_DURATION);
        return [w.k, w.fx + (a.x - w.fx) * f, a.z * f];
      })
    });
    for (const ws of rm.P.values()) if (ws.readyState === 1) ws.send(st);
  }
}, 100);

// Atualiza lista de servidores no lobby a cada 2s
setInterval(() => {
  const l = JSON.stringify({ t: 'rooms', l: rl() });
  wss.clients.forEach(c => { if (!c.p && c.readyState === 1) c.send(l); });
}, 2000);

// Atualiza Leaderboard (Top 10 Mais Ricos) a cada 5 segundos e salva no disco
setInterval(() => {
  const top = getLeaderboard();
  saveDB();
  const payload = JSON.stringify({ t: 'lb', top });
  wss.clients.forEach(c => { if (c.readyState === 1) c.send(payload); });
}, 5000);

(async () => {
  await loadPg();
  ensureAdmins(); saveDB();
  srv.listen(process.env.PORT || 3000, () => console.log('ROUBE UM ALUNO DO SENAI V2 online na porta ' + (process.env.PORT || 3000)));
})();