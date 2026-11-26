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
const DB_FILE = path.join(__dirname, 'accounts.json');
let DB = {};
try {
  if (fs.existsSync(DB_FILE)) DB = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
} catch (e) {
  DB = {};
}
const saveDB = () => {
  try { fs.writeFileSync(DB_FILE, JSON.stringify(DB, null, 2)); } catch (e) {}
};
const hashPass = (p) => crypto.createHash('sha256').update(String(p)).digest('hex');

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
  [5, 'Oswaldo AIN']
];

const BX = [-30, -10, 10, 30];
const bp = s => ({ x: BX[s % 4], z: s < 4 ? -28 : 28, s: s < 4 ? -1 : 1 });
const sp = (s, i) => { const b = bp(s); return { x: b.x + ((i % 4) - 1.5) * 3.2, z: b.z + b.s * (i < 4 ? 3 : -1) }; };
const pad = s => { const b = bp(s); return { x: b.x + 6.4, z: b.z - b.s * 3 }; };
const lockPad = s => { const b = bp(s); return { x: b.x - 6.2, z: b.z - b.s * 4.5 }; };
const inBase = (s, x, z) => { const b = bp(s); return Math.abs(x - b.x) < 8 && Math.abs(z - b.z) < 6.5; };

const WALK_DURATION = 9000;
const LOCK_DURATION = 30000;
const LOCK_COOLDOWN = 15000;

const nb = () => ({ o: null, sl: Array(8).fill(-1), pend: 0, lockUntil: 0, cdUntil: 0 });
const rooms = [1, 2, 3, 4, 5, 6].map(i => ({
  n: 'Servidor ' + i,
  P: new Map(),
  belt: [],
  id: 1,
  sp: 0,
  heat: [0, 0, 0, 0, 0, 0],
  B: Array.from({ length: 8 }, nb),
  W: []
}));

let nid = 1;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const msg = (ws, t) => send(ws, { t: 'msg', m: t });
const rl = () => rooms.map(r => [r.n, r.P.size]);
const free = b => b.sl.indexOf(-1);
const price = (rm, k) => Math.round(R[S[k][0]].p * (1 + rm.heat[S[k][0]]));
const sellPrice = (k) => Math.round(R[S[k][0]].p * 0.5);
const rand = () => {
  let t = Math.random() * 100, r = 0;
  for (; r < 5 && t > R[r].w; r++) t -= R[r].w;
  const c = S.map((s, i) => [s[0], i]).filter(a => a[0] === r);
  return c[Math.random() * c.length | 0][1];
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
    .map(acc => ({ name: acc.name, money: Math.floor(acc.money || 0) }))
    .sort((a, b) => b.money - a.money)
    .slice(0, 10);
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
        DB[key] = { name: rawName, pass: hashPass(pass), money: 250, slots: Array(8).fill(-1) };
        saveDB();
        ws.accKey = key;
        return send(ws, { t: 'authOk', name: rawName, money: DB[key].money });
      } else {
        const acc = DB[key];
        if (!acc || acc.pass !== hashPass(pass)) {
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

      const acc = DB[ws.accKey];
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
        padCd: 0
      };
      rm.B[sl] = {
        o: id,
        sl: Array.isArray(acc.slots) && acc.slots.length === 8 ? [...acc.slots] : Array(8).fill(-1),
        pend: 0,
        lockUntil: 0,
        cdUntil: 0
      };
      rm.P.set(id, ws);
      return send(ws, { t: 'joined', id, slot: sl, x: ws.p.x, z: ws.p.z });
    }

    if (!p) return;
    const rm = p.rm;

    if (m.t === 'pos') {
      if (p.stun > 0) return;
      p.x = Math.max(-48, Math.min(48, +m.x || 0));
      p.z = Math.max(-42, Math.min(42, +m.z || 0));
      p.r = +m.r || 0;
    } else if (m.t === 'buy') {
      const it = rm.belt.find(b => b.id === m.id);
      if (!it || p.stun > 0) return;
      if (Math.abs(p.x - it.x) > 6 || Math.abs(p.z) > 8) return;
      const b = rm.B[p.slot], i = free(b);
      if (i < 0) return msg(ws, 'Sua base está cheia! Venda um aluno com Q.');
      const pr = price(rm, it.k);
      if (p.money < pr) return msg(ws, 'Dinheiro insuficiente! Precisa de $' + pr);
      p.money -= pr;
      rm.heat[S[it.k][0]] += 0.15;
      rm.belt = rm.belt.filter(x => x !== it);
      b.sl[i] = -2;
      rm.W.push({ k: it.k, s: p.slot, i, t0: now, fx: it.x });
      syncAccount(p);
      msg(ws, 'Comprou ' + S[it.k][1] + ' por $' + pr);
    } else if (m.t === 'sell') {
      if (p.stun > 0) return;
      const b = rm.B[p.slot], idx = +m.idx;
      if (idx < 0 || idx > 7 || b.sl[idx] < 0) return;
      const a = sp(p.slot, idx);
      if (Math.hypot(p.x - a.x, p.z - a.z) > 4.2) return;
      const k = b.sl[idx], val = sellPrice(k);
      b.sl[idx] = -1;
      p.money += val;
      syncAccount(p);
      msg(ws, 'Vendeu ' + S[k][1] + ' por +$' + val + '!');
    } else if (m.t === 'lock') {
      const b = rm.B[p.slot];
      if (now < b.lockUntil) return msg(ws, 'Base já está trancada!');
      if (now < b.cdUntil) return msg(ws, 'Aguarde ' + Math.ceil((b.cdUntil - now) / 1000) + 's para trancar!');
      b.lockUntil = now + LOCK_DURATION;
      b.cdUntil = b.lockUntil + LOCK_COOLDOWN;
      msg(ws, '🔒 Base TRANCADA por 30 segundos!');
    } else if (m.t === 'act') {
      if (p.carry || p.stun > 0) return;
      for (let s = 0; s < 8; s++) {
        const b = rm.B[s];
        const locked = now < b.lockUntil;
        if (s === p.slot || b.o == null || locked) continue;
        for (let i = 0; i < 8; i++) {
          if (b.sl[i] < 0) continue;
          const a = sp(s, i);
          if (Math.hypot(p.x - a.x, p.z - a.z) < 3.8) {
            p.carry = { k: b.sl[i], from: s };
            b.sl[i] = -1;
            const victim = byslot(rm, s);
            if (victim) {
              syncAccount(victim.p);
              msg(victim, '🚨 ' + p.name + ' roubou ' + S[p.carry.k][1] + '! Bata nele!');
            }
            msg(ws, 'Você roubou ' + S[p.carry.k][1] + '! Corra pra sua base!');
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
          msg(ws, 'Você recuperou ' + S[q.carry.k][1] + '!');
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
    rm.sp -= 0.1;
    if (rm.sp <= 0) { rm.sp = 5.5; rm.belt.push({ id: rm.id++, k: rand(), x: -42 }); }
    rm.belt.forEach(b => b.x += 0.15);
    rm.belt = rm.belt.filter(b => b.x < 42);
    rm.heat = rm.heat.map(h => h * 0.99);

    for (const b of rm.B) for (const k of b.sl) if (k >= 0) b.pend += R[S[k][0]].g * 0.1;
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
          b.lockUntil = now + LOCK_DURATION;
          b.cdUntil = b.lockUntil + LOCK_COOLDOWN;
          msg(ws, '🔒 Base TRANCADA por 30 segundos!');
        }
      }

      // Entrega aluno roubado na base
      if (p.carry && inBase(p.slot, p.x, p.z)) {
        const i = free(b);
        if (i >= 0) {
          b.sl[i] = p.carry.k;
          syncAccount(p);
          msg(ws, S[p.carry.k][1] + ' chegou na sua base! 🎉');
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
        return [p.id, p.name, p.slot, +p.x.toFixed(1), +p.z.toFixed(1), +p.r.toFixed(2), Math.floor(p.money), p.carry ? p.carry.k : -1, p.stun > 0 ? 1 : 0, p.sw > 0 ? 1 : 0];
      }),
      B: rm.B.map((b, s) => {
        const locked = now < b.lockUntil;
        const rem = locked ? Math.ceil((b.lockUntil - now) / 1000) : (now < b.cdUntil ? Math.ceil((b.cdUntil - now) / 1000) : 0);
        return [b.o, b.sl, Math.floor(b.pend), locked ? 1 : 0, rem, now < b.cdUntil ? 1 : 0];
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

srv.listen(process.env.PORT || 3000, () => console.log('ROUBE UM ALUNO DO SENAI V2 online na porta ' + (process.env.PORT || 3000)));