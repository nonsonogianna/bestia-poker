/*
 * OmniRoute Cards - Server backend in tempo reale (Node.js + Express + Socket.io)
 * Gestisce stanze, giocatori, macchine a stati (Bestia / Texas Hold'em),
 * ledger contabile atomico e sincronizzazione WebSocket.
 */

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  allowEIO3: true,
});

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');

// ---------------------------------------------------------------------------
// Utilità
// ---------------------------------------------------------------------------

function uid() {
  return Math.random().toString(36).slice(2, 11) + Date.now().toString(36).slice(-4);
}

function roomCode(len = 5) {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s = '';
  for (let i = 0; i < len; i++) s += chars[Math.floor(Math.random() * chars.length)];
  return s;
}

function clone(o) { return JSON.parse(JSON.stringify(o)); }

// ---------------------------------------------------------------------------
// Default impostazioni stanza
// ---------------------------------------------------------------------------

function defaultSettings() {
  return {
    roomName: undefined,
    maxPlayers: 6,
    gameMode: 'bestia',        // 'bestia' | 'holdem'
    rotation: 'clockwise',     // 'clockwise' | 'counterclockwise'
    buyIn: 100,
    minBuyIn: null,
    maxBuyIn: null,
    rebuy: { enabled: true, amount: 100, when: 'betweenHands' }, // 'always' | 'betweenHands'
    unit: 'chips',             // 'chips' | 'conversion'
    conversionRate: 0.10,      // € per fish
    rounding: 'pot',           // 'pot' | 'floor'
    roomCode: roomCode(5),
    lockOnStart: false,
    publicLog: true,
    undoEnabled: true,
    smallBlind: 5,             // holdem
    bigBlind: 10,              // holdem
    ante: 3,                   // bestia: ante del mazziere (1 per sottopiatto * 3)
  };
}

function defaultPlayer(socketId, nickname, isHost) {
  return {
    id: socketId,
    nickname: nickname || 'Giocatore',
    seat: null,
    chips: 0,
    boughtIn: 0,
    isHost: !!isHost,
    isConnected: true,
    isActive: true,
    folded: false,
    allIn: false,
    currentBet: 0,
    lastAction: null,
    sharedGroup: null,
    ready: false,
  };
}

function defaultLedgerEntry(room, type, actorId, amount, desc, targetId = null, potId = null, reversible = true) {
  const actor = room.players.find(p => p.id === actorId);
  const balanceBefore = actor ? actor.chips : 0;
  const balanceAfter = balanceBefore + amount;
  return {
    id: uid(),
    ts: Date.now(),
    type,
    actor: actorId,
    target: targetId,
    amount,
    potId,
    description: desc,
    balanceBefore,
    balanceAfter,
    handNumber: room.handNumber || 1,
    reversible,
    undoneBy: null,
  };
}

function ledgerPush(room, entry) {
  if (!room.ledger) room.ledger = [];
  room.ledger.push(entry);
  // applica variazione al saldo dell'attore
  const actor = room.players.find(p => p.id === entry.actor);
  if (actor) actor.chips = entry.balanceAfter;
  if (entry.target) {
    const t = room.players.find(p => p.id === entry.target);
    if (t) t.chips = entry.balanceAfter; // semplificato: target riceve/cede stesso importo riflesso
  }
  return entry;
}

function undoLast(room, actorId) {
  if (!room.settings.undoEnabled) return null;
  if (!room.ledger || room.ledger.length === 0) return null;
  // trova l'ultima entry reversibile non ancora annullata
  for (let i = room.ledger.length - 1; i >= 0; i--) {
    const e = room.ledger[i];
    if (e.reversible && e.undoneBy === null) {
      e.undoneBy = actorId;
      e.ts = Date.now();
      e.description = '(ANNULLATO) ' + e.description;
      // ripristina saldo attore
      const actor = room.players.find(p => p.id === e.actor);
      if (actor) actor.chips = e.balanceBefore;
      // crea entry di annullamento nel ledger
      const undoEntry = defaultLedgerEntry(room, 'undo', actorId, -e.amount, 'Undo di: ' + e.description, e.target, e.potId, false);
      undoEntry.balanceBefore = e.balanceBefore;
      undoEntry.balanceAfter = e.balanceBefore;
      room.ledger.push(undoEntry);
      return e;
    }
  }
  return null;
}

// ---------------------------------------------------------------------------
// Stato stanze
// ---------------------------------------------------------------------------

const rooms = new Map(); // roomId -> room

function createRoom(socketId, nickname, settings) {
  const roomId = uid();
  const s = { ...defaultSettings(), ...settings };
  s.roomCode = s.roomCode || roomCode(5);
  const host = defaultPlayer(socketId, nickname, true);
  host.chips = s.buyIn;
  host.boughtIn = s.buyIn;
  host.seat = 1;
  host.isActive = true;
  const room = {
    id: roomId,
    settings: s,
    players: [host],
    hostId: socketId,
    phase: 'lobby', // lobby | playing | settled
    gameMode: s.gameMode,
    handNumber: 1,
    dealerSeat: 1,
    currentTurnSeat: null,
    pot: { total: 0, subs: [0, 0, 0] }, // bestia
    board: [], // holdem community cards (logico, non usato fisicamente)
    bestia: null,
    holdem: null,
    ledger: [],
    message: 'Stanza creata. In attesa di giocatori...',
    createdAt: Date.now(),
  };
  ledgerPush(room, {
    id: uid(), ts: Date.now(), type: 'buyIn', actor: socketId, target: null,
    amount: s.buyIn, potId: null, description: 'Buy-in iniziale host',
    balanceBefore: 0, balanceAfter: s.buyIn, handNumber: 1, reversible: true, undoneBy: null,
  });
  host.chips = s.buyIn;
  rooms.set(roomId, room);
  return room;
}

function getRoom(roomId) { return rooms.get(roomId); }
function getRoomByCode(code) { for (const r of rooms.values()) if (r.settings.roomCode === code) return r; return null; }
function getRoomBySocket(socketId) { for (const r of rooms.values()) if (r.players.some(p => p.id === socketId)) return r; return null; }

function assignSeats(room) {
  const players = room.players.filter(p => p.isConnected);
  const n = players.length;
  // posti casuali 1..N
  const seats = Array.from({ length: n }, (_, i) => i + 1);
  seats.sort(() => Math.random() - 0.5);
  players.forEach((p, i) => { p.seat = seats[i]; p.isActive = true; p.folded = false; p.allIn = false; p.currentBet = 0; p.lastAction = null; p.sharedGroup = null; });
  room.dealerSeat = players[0].seat; // dealer = giocatore 1 (seat 1 dopo rimescolamento? usiamo seat del primo)
  // Per semplicità: dealer è chi ha seat 1
  const p1 = players.find(p => p.seat === 1);
  if (p1) room.dealerSeat = 1;
  room.currentTurnSeat = null;
  room.message = 'Posti assegnati. Siete pronti al tavolo.';
}

function nextSeat(room, seat) {
  const players = room.players.filter(p => p.isConnected && p.isActive && !p.folded && !p.allIn);
  const n = players.length;
  if (n <= 1) return seat;
  const seats = players.map(p => p.seat).sort((a, b) => a - b);
  const idx = seats.indexOf(seat);
  if (room.settings.rotation === 'clockwise') {
    return seats[(idx + 1) % n];
  } else {
    return seats[(idx - 1 + n) % n];
  }
}

function activePlayers(room) {
  return room.players.filter(p => p.isConnected && p.isActive && !p.folded);
}

// ---------------------------------------------------------------------------
// Helper pubblici broadcast
// ---------------------------------------------------------------------------

function broadcast(roomId, event, data) {
  const room = getRoom(roomId);
  if (!room) return;
  const payload = { ...data, roomId, ts: Date.now() };
  room.players.forEach(p => {
    if (p.isConnected) io.to(p.id).emit(event, payload);
  });
}

function snapshot(room) {
  return {
    id: room.id,
    settings: room.settings,
    players: room.players.map(p => ({ id: p.id, nickname: p.nickname, seat: p.seat, chips: p.chips, boughtIn: p.boughtIn, isHost: p.isHost, isConnected: p.isConnected, isActive: p.isActive, folded: p.folded, allIn: p.allIn, currentBet: p.currentBet, lastAction: p.lastAction, sharedGroup: p.sharedGroup, ready: p.ready })),
    phase: room.phase,
    handNumber: room.handNumber,
    dealerSeat: room.dealerSeat,
    currentTurnSeat: room.currentTurnSeat,
    pot: room.pot,
    bestia: room.bestia,
    holdem: room.holdem,
    message: room.message,
    ledger: room.ledger ? room.ledger.slice().reverse() : [],
  };
}

// ===========================================================================
// MACCHINA A STATI — BESTIA PERSONALIZZATA
// ===========================================================================

function bestiaStartHand(room) {
  room.phase = 'playing';
  room.pot = { total: 0, subs: [0, 0, 0] };
  room.bestia = {
    phase: 'ante', // ante | decision | rescue | play | showdown | settled
    decisions: {}, // seat -> 'check' | 'leave'
    rescueOffered: false,
    rescuerSeat: null,
    leaveFinal: new Set(),
    shareGroups: [], // [{ id, seats[], accepted: boolean }]
    tirate: [null, null, null], // vincitori per tirata (seat o 'split')
    subPotsWinners: [null, null, null],
    bestiaPenalty: null, // { seats[], amountEach }
    initialPot: 0,
  };
  // azzeri scommesse mano
  room.players.forEach(p => { p.currentBet = 0; p.lastAction = null; p.sharedGroup = null; p.allIn = false; });
  // ante del mazziere: 3 fiches (1 per sottopiatto)
  const ante = room.settings.ante || 3;
  const dealer = room.players.find(p => p.seat === room.dealerSeat);
  if (dealer) {
    const before = dealer.chips;
    dealer.chips = Math.max(0, dealer.chips - ante);
    room.pot.subs = [ante, ante, ante]; // metto ante in ogni sottopiatto? No: il dealer versa 1 per sottopiatto -> totale 3 nel piatto mano
    room.pot.total = ante * 3;
    room.bestia.initialPot = ante * 3;
    ledgerPush(room, {
      id: uid(), ts: Date.now(), type: 'ante', actor: dealer.id, target: null,
      amount: -ante, potId: null, description: `Ante mazziere (${ante} fiches)`,
      balanceBefore: before, balanceAfter: dealer.chips, handNumber: room.handNumber, reversible: true, undoneBy: null,
    });
  }
  room.currentTurnSeat = room.dealerSeat;
  room.message = 'Fase: Decisione Iniziale (Check / Lascia)';
  broadcast(room.id, 'state', snapshot(room));
}

function bestiaHandleDecision(room, seat, decision) {
  const b = room.bestia;
  b.decisions[seat] = decision;
  const p = room.players.find(x => x.seat === seat);
  if (p) {
    p.lastAction = { type: decision, ts: Date.now() };
    if (decision === 'leave') p.folded = true;
  }
  const deciders = activePlayers(room).map(x => x.seat);
  const allDecided = deciders.every(s => b.decisions[s] !== undefined);
  if (allDecided) {
    const checks = deciders.filter(s => b.decisions[s] === 'check');
    const leaves = deciders.filter(s => b.decisions[s] === 'leave');
    if (checks.length === 1) {
      // solo check: schermo di chi ha lasciato offre Ripesca / Lascia definitivamente
      b.phase = 'rescue';
      b.rescueOffered = true;
      room.message = 'Un solo giocatore ha fatto Check. Chi ha lasciato può Ripescare o Lasciare definitivamente.';
    } else if (checks.length === 0) {
      // tutti lasciano -> Regola del Prete
      b.phase = 'priest';
      b.leaveFinal = new Set(leaves);
      room.message = 'REGOLA DEL PRETE: tutti hanno lasciato. Il mazziere deve ripescare.';
      // dealer obbligato a ripescare (seat dealer)
      const dealerSeat = room.dealerSeat;
      // segnalo che il dealer deve fare rescue
      broadcast(room.id, 'state', snapshot(room));
    } else {
      // >= 2 check: si gioca normalmente
      b.phase = 'play';
      b.tirate = [null, null, null];
      room.currentTurnSeat = null;
      room.message = 'Fase di gioco: 3 tirate.';
      broadcast(room.id, 'state', snapshot(room));
    }
  } else {
    // turno successivo nella decisione
    room.currentTurnSeat = nextSeat(room, seat);
    broadcast(room.id, 'state', snapshot(room));
  }
}

function bestiaRescue(room, seat, action, shareSeats = []) {
  const b = room.bestia;
  const p = room.players.find(x => x.seat === seat);
  if (action === 'leaveFinal') {
    p.folded = true;
    b.leaveFinal.add(seat);
    // controlla se resta qualcuno
    const remaining = activePlayers(room).filter(x => !b.leaveFinal.has(x.seat));
    if (remaining.length <= 1 && checksCount(b) === 1) {
      // il checkatore resta solo -> gioca da solo? semplificato: va in play
      b.phase = 'play';
      b.tirate = [null, null, null];
      room.message = 'Fase di gioco: 3 tirate.';
    } else if (remaining.length === 0) {
      b.phase = 'settled';
      room.phase = 'settled';
      room.message = 'Tutti hanno lasciato. Mano conclusa senza vincitori.';
    }
    broadcast(room.id, 'state', snapshot(room));
    return;
  }
  if (action === 'rescue') {
    b.rescuerSeat = seat;
    // condividi?
    if (shareSeats && shareSeats.length > 0) {
      const groupId = uid();
      b.shareGroups.push({ id: groupId, seats: [seat, ...shareSeats], accepted: false });
      // notifica i condivisi
      shareSeats.forEach(s => {
        const sp = room.players.find(x => x.seat === s);
        if (sp) sp.sharedGroup = groupId;
      });
      p.sharedGroup = groupId;
      room.message = 'Invio invito Condividi ai compagni selezionati.';
    } else {
      b.phase = 'play';
      b.tirate = [null, null, null];
      room.message = 'Ripescato. Fase di gioco: 3 tirate.';
    }
    broadcast(room.id, 'state', snapshot(room));
  }
}

function bestiaAcceptShare(room, groupId, seat, accepted) {
  const b = room.bestia;
  const g = b.shareGroups.find(x => x.id === groupId);
  if (!g) return;
  const p = room.players.find(x => x.seat === seat);
  if (p) p.sharedGroup = accepted ? groupId : null;
  const allResponded = g.seats.every(s => {
    const pp = room.players.find(x => x.seat === s);
    return pp && pp.sharedGroup !== null;
  });
  if (allResponded) {
    const anyAccepted = g.seats.some(s => {
      const pp = room.players.find(x => x.seat === s);
      return pp && pp.sharedGroup === groupId;
    });
    if (anyAccepted) {
      g.accepted = true;
      b.phase = 'play';
      b.tirate = [null, null, null];
      room.message = 'Gruppo Condividi formato. Fase di gioco: 3 tirate.';
    } else {
      // nessuno accetta -> il ripescatore gioca da solo
      b.phase = 'play';
      b.tirate = [null, null, null];
      room.message = 'Nessuno ha accettato la condivisione. Fase di gioco: 3 tirate.';
    }
  }
  broadcast(room.id, 'state', snapshot(room));
}

function bestiaAwardTirata(room, tirataIndex, winnerSeats) {
  const b = room.bestia;
  if (tirataIndex < 0 || tirataIndex > 2) return;
  b.tirate[tirataIndex] = winnerSeats; // array di seat (split) o singolo
  b.subPotsWinners[tirataIndex] = winnerSeats;
  // assegna sottopiatto: dividiamo il sottopiatto tra i vincitori
  const subPot = room.pot.subs[tirataIndex] || 0;
  if (subPot > 0 && winnerSeats && winnerSeats.length > 0) {
    const perWinner = Math.floor(subPot / winnerSeats.length);
    const resto = subPot - perWinner * winnerSeats.length;
    winnerSeats.forEach((seat, i) => {
      const p = room.players.find(x => x.seat === seat);
      if (!p) return;
      let add = perWinner + (i === 0 ? resto : 0); // resto al primo
      const before = p.chips;
      p.chips += add;
      // gruppo condividi: dividi le vincite tra membri
      if (p.sharedGroup) {
        const g = b.shareGroups.find(x => x.id === p.sharedGroup && x.accepted);
        if (g) {
          const share = Math.floor(add / g.seats.length);
          g.seats.forEach(s => {
            const sp = room.players.find(x => x.seat === s);
            if (sp) sp.chips += share;
          });
          p.chips = before + add - share * (g.seats.length - 1);
        }
      }
      ledgerPush(room, {
        id: uid(), ts: Date.now(), type: 'win', actor: p.id, target: null,
        amount: add, potId: tirataIndex + 1, description: `Vincita Tirata ${tirataIndex + 1} (sottopiatto)`,
        balanceBefore: before, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null,
      });
    });
    room.pot.subs[tirataIndex] = 0;
  }
  // controlla se tutte le tirate assegnate
  if (b.tirate.every(t => t !== null)) {
    bestiaSettle(room);
  } else {
    broadcast(room.id, 'state', snapshot(room));
  }
}

function checksCount(b) {
  return Object.values(b.decisions).filter(d => d === 'check').length;
}

function bestiaSettle(room) {
  const b = room.bestia;
  const deciders = activePlayers(room).map(x => x.seat);
  const winners = new Set();
  b.tirate.forEach(t => (t || []).forEach(s => winners.add(s)));
  const losers = deciders.filter(s => !winners.has(s));
  // penalità bestia = totale iniziale del piatto, divisa tra chi non ha vinto nulla
  const penaltyTotal = b.initialPot || 0;
  if (losers.length > 0 && penaltyTotal > 0) {
    const perLoser = Math.floor(penaltyTotal / losers.length);
    const resto = penaltyTotal - perLoser * losers.length;
    b.bestiaPenalty = { seats: losers, amountEach: perLoser, resto };
    losers.forEach((seat, i) => {
      const p = room.players.find(x => x.seat === seat);
      if (!p) return;
      let pay = perLoser + (i === 0 ? resto : 0);
      pay = Math.min(pay, p.chips);
      const before = p.chips;
      p.chips -= pay;
      // condivisione penalità
      if (p.sharedGroup) {
        const g = b.shareGroups.find(x => x.id === p.sharedGroup && x.accepted);
        if (g) {
          const share = Math.floor(pay / g.seats.length);
          g.seats.forEach(s => {
            const sp = room.players.find(x => x.seat === s);
            if (sp) sp.chips -= Math.min(share, sp.chips);
          });
          p.chips = before - pay + share * (g.seats.length - 1);
        }
      }
      ledgerPush(room, {
        id: uid(), ts: Date.now(), type: 'bestiaPenalty', actor: p.id, target: null,
        amount: -pay, potId: null, description: `Penalità Bestia (mano ${room.handNumber})`,
        balanceBefore: before, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null,
      });
    });
  }
  room.pot.total = room.pot.subs.reduce((a, b) => a + b, 0);
  room.bestia.phase = 'settled';
  room.phase = 'settled';
  room.message = 'Mano conclusa. Resoconto disponibile.';
  broadcast(room.id, 'state', snapshot(room));
}

function bestiaNextHand(room) {
  // sposta dealer nel senso di rotazione tra giocatori attivi
  const actives = activePlayers(room).map(p => p.seat).sort((a, b) => a - b);
  if (actives.length === 0) return;
  const idx = actives.indexOf(room.dealerSeat);
  let nextIdx;
  if (room.settings.rotation === 'clockwise') nextIdx = (idx + 1) % actives.length;
  else nextIdx = (idx - 1 + actives.length) % actives.length;
  room.dealerSeat = actives[nextIdx];
  room.handNumber += 1;
  bestiaStartHand(room);
}

// ===========================================================================
// MACCHINA A STATI — TEXAS HOLD'EM
// ===========================================================================

function holdemStartHand(room) {
  room.phase = 'playing';
  room.holdem = {
    phase: 'preflop', // preflop | flop | turn | river | showdown | settled
    street: 'preflop',
    currentBet: 0,
    lastRaiser: null,
    actingSeat: null,
    bets: {}, // seat -> importo puntata mano
    folded: new Set(),
    allIns: new Set(),
    pot: 0,
    sidePots: [],
    board: [],
  };
  room.pot = { total: 0, subs: [0, 0, 0] }; // riutilizzo pot.total per holdem
  room.players.forEach(p => { p.currentBet = 0; p.folded = false; p.allIn = false; p.lastAction = null; p.sharedGroup = null; });
  // bui automatici
  const actives = activePlayers(room).map(p => p.seat).sort((a, b) => a - b);
  if (actives.length < 2) {
    room.message = 'Servono almeno 2 giocatori per iniziare.';
    broadcast(room.id, 'state', snapshot(room));
    return;
  }
  const dealerIdx = actives.indexOf(room.dealerSeat);
  const sbIdx = (dealerIdx + 1) % actives.length;
  const bbIdx = (dealerIdx + 2) % actives.length;
  const sbSeat = actives[sbIdx];
  const bbSeat = actives[bbIdx];
  const sbAmt = room.settings.smallBlind || 5;
  const bbAmt = room.settings.bigBlind || 10;
  // SB
  const sbP = room.players.find(p => p.seat === sbSeat);
  const sbPay = Math.min(sbAmt, sbP.chips);
  if (sbP) { sbP.chips -= sbPay; sbP.currentBet = sbPay; if (sbP.chips === 0) sbP.allIn = true; }
  ledgerPush(room, { id: uid(), ts: Date.now(), type: 'blind', actor: sbP.id, target: null, amount: -sbPay, potId: null, description: `Small Blind`, balanceBefore: sbP.chips + sbPay, balanceAfter: sbP.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
  // BB
  const bbP = room.players.find(p => p.seat === bbSeat);
  const bbPay = Math.min(bbAmt, bbP.chips);
  if (bbP) { bbP.chips -= bbPay; bbP.currentBet = bbPay; if (bbP.chips === 0) bbP.allIn = true; }
  ledgerPush(room, { id: uid(), ts: Date.now(), type: 'blind', actor: bbP.id, target: null, amount: -bbPay, potId: null, description: `Big Blind`, balanceBefore: bbP.chips + bbPay, balanceAfter: bbP.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
  room.holdem.currentBet = bbAmt;
  room.holdem.bets[sbSeat] = sbPay;
  room.holdem.bets[bbSeat] = bbPay;
  room.pot.total = sbPay + bbPay;
  // primo a parlare = UTG (dopo BB)
  room.holdem.actingSeat = actives[(bbIdx + 1) % actives.length];
  room.currentTurnSeat = room.holdem.actingSeat;
  room.message = 'Pre-Flop: tocca a UTG.';
  broadcast(room.id, 'state', snapshot(room));
}

function holdemAct(room, seat, action, amount = 0) {
  const h = room.holdem;
  const p = room.players.find(x => x.seat === seat);
  if (!p || h.actingSeat !== seat) return;
  const callAmount = Math.max(0, h.currentBet - p.currentBet);
  let pay = 0;
  if (action === 'fold') {
    p.folded = true;
    h.folded.add(seat);
    p.lastAction = { type: 'fold', ts: Date.now() };
  } else if (action === 'check') {
    if (callAmount > 0) return; // non può bussare se c'è da chiamare
    p.lastAction = { type: 'check', ts: Date.now() };
  } else if (action === 'call') {
    pay = Math.min(callAmount, p.chips);
    p.chips -= pay; p.currentBet += pay;
    if (p.chips === 0) p.allIn = true;
    h.allIns.add(seat);
    p.lastAction = { type: 'call', amount: pay, ts: Date.now() };
    ledgerPush(room, { id: uid(), ts: Date.now(), type: 'bet', actor: p.id, target: null, amount: -pay, potId: null, description: 'Call', balanceBefore: p.chips + pay, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
  } else if (action === 'bet' || action === 'raise') {
    pay = Math.min(amount, p.chips);
    // call + extra
    const toCall = Math.max(0, h.currentBet - p.currentBet);
    const extra = pay - toCall;
    p.chips -= pay; p.currentBet += pay;
    if (p.chips === 0) p.allIn = true;
    h.allIns.add(seat);
    h.currentBet = p.currentBet;
    h.lastRaiser = seat;
    p.lastAction = { type: action, amount: pay, ts: Date.now() };
    ledgerPush(room, { id: uid(), ts: Date.now(), type: action, actor: p.id, target: null, amount: -pay, potId: null, description: action.charAt(0).toUpperCase() + action.slice(1), balanceBefore: p.chips + pay, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
  } else if (action === 'allin') {
    pay = p.chips;
    p.chips = 0; p.currentBet += pay; p.allIn = true;
    h.allIns.add(seat);
    if (p.currentBet > h.currentBet) { h.currentBet = p.currentBet; h.lastRaiser = seat; }
    p.lastAction = { type: 'allin', amount: pay, ts: Date.now() };
    ledgerPush(room, { id: uid(), ts: Date.now(), type: 'allin', actor: p.id, target: null, amount: -pay, potId: null, description: 'All-in', balanceBefore: pay, balanceAfter: 0, handNumber: room.handNumber, reversible: true, undoneBy: null });
  }
  room.pot.total = Object.values(h.bets).reduce((a, b) => a + b, 0) + (p.currentBet - (h.bets[seat] || 0));
  h.bets[seat] = p.currentBet;
  room.pot.total = Object.values(h.bets).reduce((a, b) => a + b, 0);
  // avanza turno
  holdemAdvance(room);
}

function holdemAdvance(room) {
  const h = room.holdem;
  const actives = activePlayers(room).map(p => p.seat).sort((a, b) => a - b);
  const nonFolded = actives.filter(s => !h.folded.has(s));
  if (nonFolded.length <= 1) {
    holdemShowdown(room);
    return;
  }
  // verifica se giro di puntata chiuso: tutti gli attivi non-allin hanno pariato currentBet, o solo un non-allin resta
  const nonAllIn = nonFolded.filter(s => {
    const pp = room.players.find(x => x.seat === s);
    return !pp.allIn;
  });
  let roundClosed = false;
  if (nonAllIn.length <= 1) roundClosed = true;
  else {
    roundClosed = nonAllIn.every(s => {
      const pp = room.players.find(x => x.seat === s);
      return pp.currentBet >= h.currentBet || pp.allIn;
    });
  }
  if (roundClosed) {
    // avanza street
    if (h.street === 'preflop') { h.street = 'flop'; h.phase = 'flop'; }
    else if (h.street === 'flop') { h.street = 'turn'; h.phase = 'turn'; }
    else if (h.street === 'turn') { h.street = 'river'; h.phase = 'river'; }
    else { holdemShowdown(room); return; }
    // reset currentBet per nuovo giro? No: in holdem le puntate restano, currentBet si azzera solo se nuovo giro con tutti allin... semplifico: azzero currentBet e bets per nuovo giro (non sidepot realistico)
    h.currentBet = 0;
    room.players.forEach(p => { p.currentBet = 0; });
    h.bets = {};
    // primo a parlare = primo attivo dopo dealer
    const dIdx = actives.indexOf(room.dealerSeat);
    let firstIdx = (dIdx + 1) % actives.length;
    while (h.folded.has(actives[firstIdx]) && firstIdx !== dIdx) firstIdx = (firstIdx + 1) % actives.length;
    h.actingSeat = actives[firstIdx];
    room.currentTurnSeat = h.actingSeat;
    room.message = `Nuovo giro: ${h.street}. Tocca al posto ${h.actingSeat}.`;
    broadcast(room.id, 'state', snapshot(room));
  } else {
    // prossimo giocatore attivo
    let curIdx = actives.indexOf(h.actingSeat);
    let nextIdx = (curIdx + 1) % actives.length;
    let guard = 0;
    while ((h.folded.has(actives[nextIdx]) || room.players.find(x => x.seat === actives[nextIdx]).allIn) && nextIdx !== curIdx && guard < actives.length) {
      nextIdx = (nextIdx + 1) % actives.length; guard++;
    }
    h.actingSeat = actives[nextIdx];
    room.currentTurnSeat = h.actingSeat;
    const pp = room.players.find(x => x.seat === h.actingSeat);
    const call = Math.max(0, h.currentBet - pp.currentBet);
    room.message = `Tocca al posto ${h.actingSeat} (call ${call}).`;
    broadcast(room.id, 'state', snapshot(room));
  }
}

function holdemShowdown(room) {
  const h = room.holdem;
  const nonFolded = activePlayers(room).filter(p => !h.folded.has(p.seat));
  // semplificato: il piatto va a tutti i non-folded in split equo (host assegna poi manualmente? specifica: assegnazione piatto gestita dall'Host)
  // Qui mettiamo in showdown e aspettiamo host
  h.phase = 'showdown';
  room.phase = 'settled';
  room.message = 'Showdown. Host assegna il piatto.';
  broadcast(room.id, 'state', snapshot(room));
}

function holdemAwardPot(room, winnerSeats, splitType = 'equal') {
  const h = room.holdem;
  const total = room.pot.total;
  if (!total || !winnerSeats || winnerSeats.length === 0) return;
  const perWinner = Math.floor(total / winnerSeats.length);
  const resto = total - perWinner * winnerSeats.length;
  winnerSeats.forEach((seat, i) => {
    const p = room.players.find(x => x.seat === seat);
    if (!p) return;
    let add = perWinner + (i === 0 ? resto : 0);
    const before = p.chips;
    p.chips += add;
    ledgerPush(room, { id: uid(), ts: Date.now(), type: 'win', actor: p.id, target: null, amount: add, potId: null, description: 'Vincita piatto Hold\'em', balanceBefore: before, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
  });
  room.pot.total = 0;
  h.phase = 'settled';
  room.phase = 'settled';
  room.message = 'Piatto assegnato. Mano conclusa.';
  broadcast(room.id, 'state', snapshot(room));
}

function holdemNextHand(room) {
  const actives = activePlayers(room).map(p => p.seat).sort((a, b) => a - b);
  if (actives.length === 0) return;
  const idx = actives.indexOf(room.dealerSeat);
  const nextIdx = (idx + 1) % actives.length;
  room.dealerSeat = actives[nextIdx];
  room.handNumber += 1;
  holdemStartHand(room);
}

// ===========================================================================
// Socket.io
// ===========================================================================

io.on('connection', (socket) => {
  console.log('Connessione:', socket.id);

  socket.on('createRoom', (data, cb) => {
    try {
      const { nickname, settings } = data || {};
      const room = createRoom(socket.id, nickname || 'Host', settings);
      socket.join(room.id);
      cb && cb({ ok: true, room: snapshot(room) });
    } catch (e) {
      cb && cb({ ok: false, error: e.message });
    }
  });

  socket.on('joinRoom', (data, cb) => {
    try {
      const { nickname, roomIdOrCode } = data || {};
      let room = null;
      if (roomIdOrCode && roomIdOrCode.length <= 6 && /^[A-Z0-9]+$/.test(roomIdOrCode)) {
        room = getRoomByCode(roomIdOrCode);
      } else {
        room = getRoom(roomIdOrCode);
      }
      if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
      if (room.phase !== 'lobby' && room.settings.lockOnStart) return cb && cb({ ok: false, error: 'Stanza bloccata' });
      if (room.players.length >= room.settings.maxPlayers) return cb && cb({ ok: false, error: 'Stanza piena' });
      const p = defaultPlayer(socket.id, nickname || 'Giocatore', false);
      p.chips = room.settings.buyIn;
      p.boughtIn = room.settings.buyIn;
      room.players.push(p);
      ledgerPush(room, { id: uid(), ts: Date.now(), type: 'buyIn', actor: socket.id, target: null, amount: room.settings.buyIn, potId: null, description: 'Buy-in giocatore', balanceBefore: 0, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
      socket.join(room.id);
      cb && cb({ ok: true, room: snapshot(room) });
      broadcast(room.id, 'state', snapshot(room));
      broadcast(room.id, 'chat', { system: true, text: `${p.nickname} è entrato in stanza.` });
    } catch (e) {
      cb && cb({ ok: false, error: e.message });
    }
  });

  socket.on('setSettings', (data, cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può modificare i settaggi' });
    if (room.phase !== 'lobby') return cb && cb({ ok: false, error: 'Settaggi modificabili solo in lobby' });
    room.settings = { ...room.settings, ...data.settings };
    cb && cb({ ok: true });
    broadcast(room.id, 'state', snapshot(room));
  });

  socket.on('resetSettings', (cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può resettare' });
    room.settings = defaultSettings();
    cb && cb({ ok: true, settings: room.settings });
    broadcast(room.id, 'state', snapshot(room));
  });

  socket.on('assignSeats', (cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può assegnare i posti' });
    assignSeats(room);
    cb && cb({ ok: true });
    broadcast(room.id, 'state', snapshot(room));
  });

  socket.on('startGame', (cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può avviare' });
    if (room.players.length < 2) return cb && cb({ ok: false, error: 'Servono almeno 2 giocatori' });
    room.players.forEach(p => p.isConnected = true);
    assignSeats(room);
    if (room.gameMode === 'bestia') bestiaStartHand(room);
    else holdemStartHand(room);
    cb && cb({ ok: true });
  });

  socket.on('playerAction', (data, cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    const p = room.players.find(x => x.id === socket.id);
    if (!p) return cb && cb({ ok: false, error: 'Giocatore non trovato' });
    const { action, seat, amount, shareSeats, groupId, accepted, tirataIndex, winnerSeats, splitType } = data || {};
    try {
      if (room.gameMode === 'bestia') {
        if (action === 'decide') {
          bestiaHandleDecision(room, seat, amount === 'check' ? 'check' : 'leave');
        } else if (action === 'rescue') {
          bestiaRescue(room, seat, amount, shareSeats || []);
        } else if (action === 'share') {
          bestiaAcceptShare(room, groupId, seat, accepted === true);
        } else if (action === 'awardTirata') {
          if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host assegna i sottopiatti' });
          bestiaAwardTirata(room, tirataIndex, winnerSeats || []);
        } else if (action === 'nextHand') {
          if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può passare alla mano successiva' });
          bestiaNextHand(room);
        }
      } else {
        if (action === 'fold' || action === 'check' || action === 'call' || action === 'bet' || action === 'raise' || action === 'allin') {
          holdemAct(room, seat, action, amount || 0);
        } else if (action === 'awardPot') {
          if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host assegna il piatto' });
          holdemAwardPot(room, winnerSeats || [], splitType || 'equal');
        } else if (action === 'nextHand') {
          if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può passare alla mano successiva' });
          holdemNextHand(room);
        }
      }
      cb && cb({ ok: true });
    } catch (e) {
      cb && cb({ ok: false, error: e.message });
    }
  });

  socket.on('hostUndo', (cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    if (room.hostId !== socket.id) return cb && cb({ ok: false, error: 'Solo l\'host può annullare' });
    const undone = undoLast(room, socket.id);
    cb && cb({ ok: !!undone, undone: undone ? undone.description : null });
    broadcast(room.id, 'state', snapshot(room));
  });

  socket.on('rebuy', (data, cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    const p = room.players.find(x => x.id === socket.id);
    if (!p) return cb && cb({ ok: false, error: 'Giocatore non trovato' });
    if (!room.settings.rebuy.enabled) return cb && cb({ ok: false, error: 'Reby disabilitato' });
    const amt = room.settings.rebuy.amount || room.settings.buyIn;
    const before = p.chips;
    p.chips += amt; p.boughtIn += amt;
    ledgerPush(room, { id: uid(), ts: Date.now(), type: 'rebuy', actor: socket.id, target: null, amount: amt, potId: null, description: 'Rebuy', balanceBefore: before, balanceAfter: p.chips, handNumber: room.handNumber, reversible: true, undoneBy: null });
    cb && cb({ ok: true, chips: p.chips });
    broadcast(room.id, 'state', snapshot(room));
  });

  socket.on('setReady', (data, cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    const p = room.players.find(x => x.id === socket.id);
    if (!p) return cb && cb({ ok: false, error: 'Giocatore non trovato' });
    p.ready = data.ready === true;
    cb && cb({ ok: true });
    broadcast(room.id, 'state', snapshot(room));
  });

  socket.on('disconnect', () => {
    const room = getRoomBySocket(socket.id);
    if (room) {
      const p = room.players.find(x => x.id === socket.id);
      if (p) { p.isConnected = false; p.isActive = false; }
      broadcast(room.id, 'state', snapshot(room));
      broadcast(room.id, 'chat', { system: true, text: p ? `${p.nickname} si è disconnesso.` : 'Un giocatore si è disconnesso.' });
    }
  });

  socket.on('getState', (cb) => {
    const room = getRoomBySocket(socket.id);
    if (!room) return cb && cb({ ok: false, error: 'Stanza non trovata' });
    cb && cb({ ok: true, room: snapshot(room) });
  });
});

server.listen(PORT, () => {
  console.log(`OmniRoute Cards server in ascolto sulla porta ${PORT}`);
});

app.use(express.static(PUBLIC_DIR));
app.get('/', (req, res) => res.sendFile(path.join(PUBLIC_DIR, 'index.html')));
