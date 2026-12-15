// Double-check momentum scalper for the pump.fun 6H paper trading sprint.
//
// Protocol: agent-fun/replay/v2. The harness sends one hello line, then a
// stream of batch lines (events, marks, fills, account) on stdin; the bot
// answers every batch with one reply line echoing the batch seq and carrying
// its orders. A done line ends the run. Everything is deterministic: no wall
// clock, no randomness -- time comes from event timestamps and slots only, so
// the two graded executions produce byte-identical action logs.
//
// Strategy in one breath: buy young bonding-curve coins that are already
// moving with broad, buy-heavy flow (many distinct buyers, real SOL behind
// them, price rising but not yet parabolic), size each ticket at 0.25 SOL
// capped under the 1%-of-real-reserve order cap, and leave fast -- hard
// stop, staged take-profits, a trailing stop once a trade has run, and time
// exits so capital keeps rotating through fresh coins. The guardrails need
// round trips on at least 20 distinct mints and drawdown under 50%, so the
// bot loosens entry filters late if it is short on distinct mints and cuts
// size (then stops) if equity falls far from its peak.

import { createInterface } from "node:readline";

const LAMPORTS = 1_000_000_000;

// ---- strategy parameters -------------------------------------------------
const CFG = {
  ticketSol: 0.25, // nominal buy size
  minTicketSol: 0.05, // below this the trade is not worth the fees
  reserveCapFrac: 0.0085, // order cap is 100bps of real reserve; stay under
  maxBuysPerBatch: 2,
  maxEntriesPerMint: 2,
  cooldownSec: 600, // wait this long before re-entering a mint we exited
  windowSec: 6 * 3600, // the replay window
  noEntryTailSec: 20 * 60, // stop opening positions this close to the end
  flattenTailSec: 4 * 60, // sell everything this close to the end
  // entry filters
  minAgeSec: 15, // let the first snipers clear
  maxAgeSec: 25 * 60, // older than this the move is usually over
  minRealReserveSol: 3,
  maxRealReserveSol: 65, // near graduation (~85) the curve dynamics change
  flowWindowSec: 60,
  minBuyers: 6, // distinct buyers inside the flow window
  minBuyVolumeSol: 1.2,
  minBuySellRatio: 1.8,
  maxSingleBuyerShare: 0.45, // one wallet dominating flow smells like a bundle
  maxCreatorSellShare: 0.25, // creator dumping into the pump: skip
  maxRunFromFirst: 3.2, // price already up this much since first seen: late
  minMomentum: 1.04, // price vs ~45s ago must be rising
  // exits
  hardStop: -0.16,
  takeHalfAt: 0.55,
  takeAllAt: 1.6,
  trailArmAt: 0.35, // trailing stop arms once up this much
  trailGiveback: 0.26, // ...and fires on this giveback from peak value
  softTimeExitSec: 12 * 60, // out by then unless comfortably green
  softTimeMinGain: 0.1,
  hardTimeExitSec: 25 * 60,
  buySlippageBps: 3000,
  sellSlippageBps: 3500,
  pendingExpireSlots: 40,
  distinctTarget: 24, // guardrail is 20; aim a little past it
};

// ---- types ---------------------------------------------------------------
interface TradeRec {
  t: number; // event timestamp, seconds
  user: string;
  buy: boolean;
  sol: number; // SOL amount of the trade
}

interface MintState {
  mint: string;
  creator: string;
  firstSeen: number; // seconds
  createdAt: number; // CreateEvent time, or firstSeen if unseen
  lastTradeAt: number;
  price: number; // lamports per token unit, from virtual reserves
  firstPrice: number;
  realReserveSol: number;
  virtualQuoteSol: number;
  complete: boolean;
  trades: TradeRec[]; // recent trades, pruned to a few minutes
  priceTrail: { t: number; p: number }[]; // sparse price samples
  entries: number; // buys we have filled on this mint
  lastExitAt: number; // when we last fully exited, seconds; 0 if never
}

interface PositionState {
  mint: string;
  entryAt: number; // seconds, first fill
  peakValueSol: number;
  tookHalf: boolean;
}

interface PendingOrder {
  clientId: string;
  mint: string;
  side: "buy" | "sell";
  decidedSlot: number;
  quoteSol: number;
}

// ---- bot state -----------------------------------------------------------
let startSec = 0; // timestamp of the first batch event we see
let nowSec = 0;
let nowSlot = 0;
let cashSol = 10;
let maxPositions = 5;
let maxOrdersPerBatch = 16;
let orderSeq = 0;
let peakEquitySol = 10;
const mints = new Map<string, MintState>();
const positions = new Map<string, PositionState>();
const pending = new Map<string, PendingOrder>();
const roundTripped = new Set<string>(); // mints with a filled buy and sell
const boughtMints = new Set<string>();
let lastPruneSec = 0;

function num(v: unknown): number {
  // u64 fields arrive as decimal strings; amounts we compare fit in f64
  // comfortably at SOL scale once divided down.
  if (typeof v === "number") return v;
  if (typeof v === "string") {
    const n = Number(v);
    return Number.isFinite(n) ? n : 0;
  }
  return 0;
}

function solOf(lamports: unknown): number {
  return num(lamports) / LAMPORTS;
}

function mintState(mint: string, t: number): MintState {
  let m = mints.get(mint);
  if (!m) {
    m = {
      mint,
      creator: "",
      firstSeen: t,
      createdAt: t,
      lastTradeAt: t,
      price: 0,
      firstPrice: 0,
      realReserveSol: 0,
      virtualQuoteSol: 0,
      complete: false,
      trades: [],
      priceTrail: [],
      entries: 0,
      lastExitAt: 0,
    };
    mints.set(mint, m);
  }
  return m;
}

function notePrice(m: MintState, t: number, virtualQuote: number, virtualToken: number): void {
  if (virtualQuote <= 0 || virtualToken <= 0) return;
  m.price = virtualQuote / virtualToken; // lamports per token unit
  m.virtualQuoteSol = virtualQuote / LAMPORTS;
  if (m.firstPrice <= 0) m.firstPrice = m.price;
  const trail = m.priceTrail;
  if (trail.length === 0 || t - trail[trail.length - 1].t >= 5) {
    trail.push({ t, p: m.price });
    while (trail.length > 2 && trail[0].t < t - 180) trail.shift();
  }
}

// Ingest one batch's events into per-mint state. TradeEvent carries the
// post-trade reserves, so price and real reserve stay fresh for free.
function ingestEvents(events: any[]): void {
  for (const ev of events) {
    if (!ev || typeof ev.mint !== "string") continue;
    const t = num(ev.timestamp) || nowSec;
    if (ev.event === "CreateEvent") {
      const m = mintState(ev.mint, t);
      m.creator = typeof ev.creator === "string" ? ev.creator : m.creator;
      m.createdAt = t;
      m.firstSeen = Math.min(m.firstSeen, t);
      notePrice(m, t, num(ev.virtual_quote_reserves), num(ev.virtual_token_reserves));
    } else if (ev.event === "CompleteEvent") {
      const m = mintState(ev.mint, t);
      m.complete = true;
    } else if (ev.event === "TradeEvent") {
      const m = mintState(ev.mint, t);
      if (!m.creator && typeof ev.creator === "string") m.creator = ev.creator;
      m.lastTradeAt = Math.max(m.lastTradeAt, t);
      m.realReserveSol = solOf(ev.real_quote_reserves);
      notePrice(m, t, num(ev.virtual_quote_reserves), num(ev.virtual_token_reserves));
      m.trades.push({
        t,
        user: typeof ev.user === "string" ? ev.user : "",
        buy: ev.is_buy === true,
        sol: solOf(ev.quote_amount),
      });
      while (m.trades.length > 0 && m.trades[0].t < t - 240) m.trades.shift();
    }
  }
}

function ingestMarks(marks: any[]): void {
  for (const mk of marks) {
    if (!mk || typeof mk.mint !== "string") continue;
    const m = mints.get(mk.mint);
    if (!m) continue;
    m.realReserveSol = solOf(mk.real_quote_reserves);
    notePrice(m, nowSec, num(mk.virtual_quote_reserves), num(mk.virtual_token_reserves));
  }
}

function ingestFills(fills: any[]): void {
  for (const f of fills) {
    if (!f || typeof f.client_id !== "string") continue;
    const p = pending.get(f.client_id);
    if (p) pending.delete(f.client_id);
    if (f.status !== "filled") continue;
    const mint = typeof f.mint === "string" ? f.mint : p?.mint;
    if (!mint) continue;
    if (f.side === "buy") {
      boughtMints.add(mint);
      const m = mints.get(mint);
      if (m) m.entries += 1;
      if (!positions.has(mint)) {
        positions.set(mint, { mint, entryAt: nowSec, peakValueSol: 0, tookHalf: false });
      }
    } else if (f.side === "sell" && boughtMints.has(mint)) {
      roundTripped.add(mint);
    }
  }
}

// ---- flow summary --------------------------------------------------------
interface Flow {
  buyers: number;
  buyVol: number;
  sellVol: number;
  topBuyerShare: number;
  creatorSellVol: number;
  trades: number;
}

function summariseFlow(m: MintState): Flow {
  const since = nowSec - CFG.flowWindowSec;
  const perBuyer = new Map<string, number>();
  let buyVol = 0;
  let sellVol = 0;
  let creatorSellVol = 0;
  let trades = 0;
  for (const tr of m.trades) {
    if (tr.t < since) continue;
    trades += 1;
    if (tr.buy) {
      buyVol += tr.sol;
      if (tr.user) perBuyer.set(tr.user, (perBuyer.get(tr.user) ?? 0) + tr.sol);
    } else {
      sellVol += tr.sol;
      if (m.creator && tr.user === m.creator) creatorSellVol += tr.sol;
    }
  }
  let top = 0;
  for (const v of perBuyer.values()) if (v > top) top = v;
  return {
    buyers: perBuyer.size,
    buyVol,
    sellVol,
    topBuyerShare: buyVol > 0 ? top / buyVol : 1,
    creatorSellVol,
    trades,
  };
}

// Price now versus the sample closest to `agoSec` seconds back.
function momentum(m: MintState, agoSec: number): number {
  if (m.price <= 0 || m.priceTrail.length === 0) return 1;
  const target = nowSec - agoSec;
  let best = m.priceTrail[0];
  for (const s of m.priceTrail) {
    if (Math.abs(s.t - target) < Math.abs(best.t - target)) best = s;
  }
  return best.p > 0 ? m.price / best.p : 1;
}

// Equity from cash plus marked positions; drives the drawdown brake.
function equitySol(account: any): number {
  let total = solOf(account?.cash_lamports);
  const held: any[] = Array.isArray(account?.positions) ? account.positions : [];
  for (const pos of held) {
    const m = mints.get(pos.mint);
    if (m && m.price > 0) total += (num(pos.token_amount) * m.price) / LAMPORTS;
    else total += solOf(pos.cost_lamports);
  }
  return total;
}

// Ticket size after the drawdown brake: full size near the equity peak,
// half size deep in a drawdown, nothing once another leg down would put
// the 50% max-drawdown guardrail at risk.
function ticketScale(equity: number): number {
  if (peakEquitySol <= 0) return 1;
  const dd = 1 - equity / peakEquitySol;
  if (dd >= 0.42) return 0;
  if (dd >= 0.25) return 0.5;
  return 1;
}

// Entry score, or -1 when the coin fails a hard filter. `loose` relaxes the
// flow thresholds for the late-window push to reach 20 distinct round trips.
function entryScore(m: MintState, loose: boolean): number {
  if (m.complete || m.price <= 0) return -1;
  const age = nowSec - m.createdAt;
  if (age < CFG.minAgeSec || age > CFG.maxAgeSec) return -1;
  if (m.realReserveSol < CFG.minRealReserveSol) return -1;
  if (m.realReserveSol > CFG.maxRealReserveSol) return -1;
  if (m.entries >= CFG.maxEntriesPerMint) return -1;
  if (m.lastExitAt > 0 && nowSec - m.lastExitAt < CFG.cooldownSec) return -1;
  if (m.firstPrice > 0 && m.price / m.firstPrice > CFG.maxRunFromFirst) return -1;

  const flow = summariseFlow(m);
  const minBuyers = loose ? 4 : CFG.minBuyers;
  const minBuyVol = loose ? 0.7 : CFG.minBuyVolumeSol;
  const minRatio = loose ? 1.3 : CFG.minBuySellRatio;
  if (flow.buyers < minBuyers) return -1;
  if (flow.buyVol < minBuyVol) return -1;
  if (flow.buyVol < minRatio * Math.max(flow.sellVol, 0.01)) return -1;
  if (flow.topBuyerShare > CFG.maxSingleBuyerShare) return -1;
  if (flow.buyVol > 0 && flow.creatorSellVol > CFG.maxCreatorSellShare * flow.buyVol) return -1;

  const mom = momentum(m, 45);
  if (mom < (loose ? 1.0 : CFG.minMomentum)) return -1;
  // A coin can be up over 45s yet already rolling over; with two slots of
  // latency that is exactly the fill we do not want.
  if (momentum(m, 15) < 0.97) return -1;

  // Rank by breadth and pressure of flow, with momentum as a kicker.
  const breadth = Math.min(flow.buyers, 20) / 20;
  const pressure = Math.min(flow.buyVol / 4, 1);
  const ratio = Math.min(flow.buyVol / Math.max(flow.sellVol, 0.05), 6) / 6;
  const kick = Math.min(Math.max(mom - 1, 0), 0.8) / 0.8;
  return breadth * 0.35 + pressure * 0.3 + ratio * 0.2 + kick * 0.15;
}

// ---- exits ---------------------------------------------------------------
// Estimated SOL a sell of `valueSol` worth of tokens actually brings back
// after curve impact (fees shave a little more on top).
function sellProceeds(valueSol: number, m: MintState): number {
  const vq = Math.max(m.virtualQuoteSol, 0.001);
  return (valueSol * vq) / (vq + valueSol);
}

// Token amount for a sell whose proceeds stay under the reserve cap; the
// whole position when it is only a little over one chunk.
function sellableTokens(heldTokens: number, valueSol: number, m: MintState): number {
  const capSol = CFG.reserveCapFrac * m.realReserveSol;
  if (capSol <= 0 || valueSol <= capSol * 1.15) return heldTokens;
  // Solve proceeds(x) = capSol for the marked value x to offer.
  const vq = Math.max(m.virtualQuoteSol, 0.001);
  const offerValue = (capSol * vq) / Math.max(vq - capSol, 0.001);
  const frac = Math.min(offerValue / valueSol, 1);
  return Math.floor(heldTokens * frac);
}

function trailingStopHit(pos: PositionState, valueSol: number, costSol: number): boolean {
  if (costSol <= 0) return false;
  const peakGain = pos.peakValueSol / costSol - 1;
  if (peakGain < CFG.trailArmAt) return false;
  return valueSol <= pos.peakValueSol * (1 - CFG.trailGiveback);
}

interface Order {
  side: "buy" | "sell";
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

function nextClientId(tag: string): string {
  orderSeq += 1;
  return `${tag}-${orderSeq}`;
}

function buildOrders(account: any): Order[] {
  const orders: Order[] = [];
  const held: any[] = Array.isArray(account?.positions) ? account.positions : [];
  const heldByMint = new Map<string, any>();
  for (const pos of held) heldByMint.set(pos.mint, pos);
  cashSol = solOf(account?.cash_lamports);

  const equity = equitySol(account);
  if (equity > peakEquitySol) peakEquitySol = equity;

  const elapsed = startSec > 0 ? nowSec - startSec : 0;
  const remaining = CFG.windowSec - elapsed;
  const flattening = remaining <= CFG.flattenTailSec;

  // Reconcile our position bookkeeping with the account truth.
  for (const mint of [...positions.keys()]) {
    if (!heldByMint.has(mint)) {
      positions.delete(mint);
      const m = mints.get(mint);
      if (m && m.lastExitAt === 0) m.lastExitAt = nowSec;
    }
  }
  for (const pos of held) {
    if (!positions.has(pos.mint)) {
      positions.set(pos.mint, { mint: pos.mint, entryAt: nowSec, peakValueSol: 0, tookHalf: false });
    }
  }

  // Expire stale pending orders so a lost fill cannot block us forever.
  for (const [id, p] of [...pending.entries()]) {
    if (nowSlot - p.decidedSlot > CFG.pendingExpireSlots) pending.delete(id);
  }
  const pendingBuys = new Set<string>();
  const pendingSells = new Set<string>();
  for (const p of pending.values()) {
    (p.side === "buy" ? pendingBuys : pendingSells).add(p.mint);
  }

  // ---- exits first: freeing slots matters more than new entries ----
  for (const pos of held) {
    if (orders.length >= maxOrdersPerBatch) break;
    const mint: string = pos.mint;
    const m = mints.get(mint);
    const st = positions.get(mint);
    if (!m || !st || pendingSells.has(mint)) continue;
    const heldTokens = num(pos.token_amount);
    if (heldTokens <= 0) continue;
    const costSol = solOf(pos.cost_lamports);
    const valueSol = m.price > 0 ? (heldTokens * m.price) / LAMPORTS : costSol;
    if (valueSol > st.peakValueSol) st.peakValueSol = valueSol;
    const gain = costSol > 0 ? sellProceeds(valueSol, m) / costSol - 1 : 0;
    const holdSec = nowSec - st.entryAt;

    let sellFrac = 0;
    if (flattening || m.complete) sellFrac = 1;
    else if (gain <= CFG.hardStop) sellFrac = 1;
    else if (gain >= CFG.takeAllAt) sellFrac = 1;
    else if (trailingStopHit(st, sellProceeds(valueSol, m), costSol)) sellFrac = 1;
    else if (holdSec >= CFG.hardTimeExitSec) sellFrac = 1;
    else if (holdSec >= CFG.softTimeExitSec && gain < CFG.softTimeMinGain) sellFrac = 1;
    else if (!st.tookHalf && gain >= CFG.takeHalfAt) sellFrac = 0.5;
    if (sellFrac <= 0) continue;

    const wantTokens = Math.floor(heldTokens * sellFrac);
    const tokens = sellableTokens(wantTokens, valueSol * sellFrac, m);
    if (tokens <= 0) continue;
    if (sellFrac === 0.5 && tokens >= wantTokens) st.tookHalf = true;
    const id = nextClientId("s");
    orders.push({
      side: "sell",
      client_id: id,
      mint,
      token_amount: String(tokens),
      max_slippage_bps: CFG.sellSlippageBps,
    });
    pending.set(id, { clientId: id, mint, side: "sell", decidedSlot: nowSlot, quoteSol: 0 });
  }

  // ---- entries ----
  const scale = ticketScale(equity);
  const openCount = held.length + pendingBuys.size;
  if (!flattening && remaining > CFG.noEntryTailSec && scale > 0 && openCount < maxPositions) {
    // Short on distinct round trips with the window closing? Loosen up.
    const loose = roundTripped.size < CFG.distinctTarget && remaining < 2.5 * 3600;
    const candidates: { m: MintState; score: number }[] = [];
    for (const m of mints.values()) {
      if (heldByMint.has(m.mint) || pendingBuys.has(m.mint)) continue;
      if (nowSec - m.lastTradeAt > 90) continue;
      const score = entryScore(m, loose);
      if (score >= 0) candidates.push({ m, score });
    }
    candidates.sort((a, b) => b.score - a.score || (a.m.mint < b.m.mint ? -1 : 1));

    let buys = 0;
    for (const { m } of candidates) {
      if (buys >= CFG.maxBuysPerBatch) break;
      if (orders.length >= maxOrdersPerBatch) break;
      if (openCount + buys >= maxPositions) break;
      const capSol = CFG.reserveCapFrac * m.realReserveSol;
      const ticket = Math.min(CFG.ticketSol * scale, capSol, cashSol * 0.9);
      if (ticket < CFG.minTicketSol) continue;
      const id = nextClientId("b");
      orders.push({
        side: "buy",
        client_id: id,
        mint: m.mint,
        quote_lamports: String(Math.floor(ticket * LAMPORTS)),
        max_slippage_bps: CFG.buySlippageBps,
      });
      pending.set(id, { clientId: id, mint: m.mint, side: "buy", decidedSlot: nowSlot, quoteSol: ticket });
      cashSol -= ticket;
      buys += 1;
    }
  }

  return orders;
}

// Drop state for coins that have gone quiet so the map stays bounded over
// six hours of creates.
function pruneMints(): void {
  if (nowSec - lastPruneSec < 300) return;
  lastPruneSec = nowSec;
  for (const [mint, m] of [...mints.entries()]) {
    if (positions.has(mint)) continue;
    if (nowSec - m.lastTradeAt > 1800 && nowSec - m.firstSeen > 1800) mints.delete(mint);
  }
}

// ---- protocol loop -------------------------------------------------------
// hello -> remember capital and caps. batch -> ingest, decide, reply with
// the same seq. done -> exit quietly. Any malformed line still gets a safe
// empty reply when it carries a seq, so the harness never waits on us.
function handleLine(line: string): void {
  let msg: any;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }
  if (!msg || typeof msg.type !== "string") return;

  if (msg.type === "hello") {
    cashSol = solOf(msg.capital?.lamports) || cashSol;
    peakEquitySol = cashSol;
    if (Number.isInteger(msg.caps?.max_open_positions)) {
      maxPositions = msg.caps.max_open_positions;
    }
    if (Number.isInteger(msg.caps?.max_orders_per_batch)) {
      maxOrdersPerBatch = msg.caps.max_orders_per_batch;
    }
    return;
  }

  if (msg.type === "done") {
    process.exit(0);
  }

  if (msg.type !== "batch") return;
  const seq = Number.isInteger(msg.seq) ? msg.seq : 0;
  nowSlot = Number.isInteger(msg.slot) ? msg.slot : nowSlot;

  const events: any[] = Array.isArray(msg.events) ? msg.events : [];
  // Advance the clock from event timestamps; slots are the fallback.
  for (const ev of events) {
    const t = num(ev?.timestamp);
    if (t > nowSec) nowSec = t;
  }
  if (nowSec === 0) nowSec = Math.floor(nowSlot * 0.4);
  if (startSec === 0 && nowSec > 0) startSec = nowSec;

  let orders: Order[] = [];
  try {
    ingestEvents(events);
    ingestMarks(Array.isArray(msg.marks) ? msg.marks : []);
    ingestFills(Array.isArray(msg.fills) ? msg.fills : []);
    orders = buildOrders(msg.account ?? {});
    pruneMints();
  } catch {
    orders = [];
  }
  process.stdout.write(JSON.stringify({ type: "reply", seq, orders }) + "\n");
}

const rl = createInterface({ input: process.stdin, terminal: false });
rl.on("line", (line) => {
  const trimmed = line.trim();
  if (trimmed) handleLine(trimmed);
});
