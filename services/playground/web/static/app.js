/* Flash sale playground: live map, missions and results.
   Talks to the playground service: POST /api/* to act, GET /api/stream (SSE)
   to hear about every request, replica, stock change and Kafka receipt. */
"use strict";

const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const SVGNS = "http://www.w3.org/2000/svg";
const reduced = matchMedia("(prefers-reduced-motion: reduce)").matches;
const fmt = (n) => Number(n).toLocaleString("en-US");

/* ------------------------------------------------------------------ state */

const S = {
  gateways: [],          // [{host, status}]
  replicas: [],          // [{host, status}]
  limits: { rps: 10, burst: 20, ceiling: 200, per_replica: 67 },
  stock: null,
  capacity: 100,
  counts: {},            // node key -> requests seen
  rejects: {},           // node key -> {stop: n}
  tally: {},             // stop -> n
  orders: new Map(),     // order id -> replica host (to start receipt slips)
  receipts: 0,
  crashed: null,         // {host, at, name}
  recent: [],            // [{t, ms}] answers in arrival order, for the speed strip
  perSec: new Array(60).fill(0), // answers in each of the last 60 seconds, oldest first
  secAt: 0,              // the second perSec[59] belongs to
};

let me = "fan-" + Math.random().toString(36).slice(2, 6);
try {
  const saved = localStorage.getItem("playground-user");
  if (saved) me = saved; else localStorage.setItem("playground-user", me);
} catch (_) { /* private window: a fresh name each visit is fine */ }
$("#me").textContent = me;

/* What each answer means, in plain words. Order = order in the tally. */
const OUTCOMES = {
  ok:        { what: "Got a ticket",        code: "202", why: "Held for 10 minutes while they pay.",            color: "#ffd23f" },
  soldout:   { what: "Sold out",            code: "410", why: "The board was at zero.",                        color: "#ff5c8a" },
  duplicate: { what: "Already holds one",   code: "409", why: "One ticket per person.",                        color: "#ff5c8a" },
  rate:      { what: "Slow down",           code: "429", why: "Gateway speed limit for one visitor.",          color: "#ff5c8a" },
  ceiling:   { what: "Doors full",          code: "429", why: "Load balancer: too many requests in progress.", color: "#ff5c8a" },
  busy:      { what: "Counter busy",        code: "503", why: "A counter was at its own limit. Retry in 1s.",  color: "#ff5c8a" },
  auth:      { what: "No pass",             code: "401", why: "Missing or invalid sign-in token.",             color: "#ff5c8a" },
  error:     { what: "No answer",           code: "",    why: "Network error, or a counter crashed mid-way.",  color: "#a9bdd1" },
};

/* Short words for the rejection notes under each station on the map. */
const SHORT = { soldout: "sold out", duplicate: "already held", rate: "slowed", ceiling: "doors full", busy: "busy", auth: "no pass", error: "no answer" };

const gwIndex = (h) => Math.max(0, S.gateways.findIndex((g) => g.host === h));
const repIndex = (h) => Math.max(0, S.replicas.findIndex((r) => r.host === h));
const gwName = (h) => "gateway " + (S.gateways.findIndex((g) => g.host === h) + 1 || "?");
const repName = (h) => "counter " + (S.replicas.findIndex((r) => r.host === h) + 1 || "?");

/* ----------------------------------------------------------------- layout */

/* Two arrangements of the same stations. Wide reads left to right; compact
   snakes: top row left to right, bottom row back from right to left. */
function layout(compact, nGw, nRep) {
  const spread = (c, n, gap) => Array.from({ length: n }, (_, i) => c + (i - (n - 1) / 2) * gap);
  if (!compact) {
    const repGap = Math.min(74, 400 / Math.max(nRep, 1));
    return {
      W: 1080, H: 560, speed: 760, compact,
      you:   { x: 85,  y: 165, w: 124, h: 60 },
      crowd: { x: 85,  y: 425, w: 124, h: 64 },
      door:  { x: 255, y: 165, w: 140, h: 60 },
      gw:    spread(165, nGw, 72).map((y) => ({ x: 435, y, w: 160, h: 54 })),
      lb:    { x: 615, y: 300, w: 150, h: 60 },
      inv:   spread(300, nRep, repGap).map((y) => ({ x: 795, y, w: 160, h: Math.min(54, repGap - 14) })),
      board: { x: 985, y: 185, w: 170, h: 150 },
      kafka: { x: 985, y: 425, w: 170, h: 110 },
      zones: [
        { x: 255, y: 92, text: "Traefik, public side" },
        { x: 435, y: 165 - (nGw - 1) * 36 - 44, text: "api-gateway" },
        { x: 615, y: 252, text: "Traefik, internal side" },
        { x: 795, y: 300 - (nRep - 1) * repGap / 2 - 44, text: "inventory-service" },
        { x: 85, y: 375, text: "Load test, side door" },
      ],
    };
  }
  // Compact: top to bottom, one tier per row, so wires never cross a station.
  const row = (y, n, h) => {
    const gap = Math.min(130, 372 / Math.max(n, 1));
    return spread(200, n, gap).map((x) => ({ x, y, w: Math.min(112, gap - 12), h }));
  };
  return {
    W: 400, H: 520, speed: 340, compact,
    you:   { x: 200, y: 34,  w: 112, h: 40 },
    door:  { x: 200, y: 108, w: 120, h: 40 },
    gw:    row(188, nGw, 40),
    crowd: { x: 58,  y: 272, w: 92,  h: 40 },
    lb:    { x: 214, y: 272, w: 124, h: 40 },
    inv:   row(356, nRep, 40),
    board: { x: 108, y: 462, w: 180, h: 96 },
    kafka: { x: 300, y: 462, w: 168, h: 96 },
    zones: [],
  };
}

/* Where the line from a station's centre toward point p leaves its box. */
function border(n, p) {
  const dx = p.x - n.x, dy = p.y - n.y;
  if (!dx && !dy) return { x: n.x, y: n.y };
  const sx = dx ? (n.w / 2) / Math.abs(dx) : Infinity;
  const sy = dy ? (n.h / 2) / Math.abs(dy) : Infinity;
  const s = Math.min(sx, sy);
  return { x: n.x + dx * s, y: n.y + dy * s };
}

/* ------------------------------------------------------------------- map */

const svg = $("#map");
const box = $("#mapbox");
const canvas = $("#dots");
const ctx = canvas.getContext("2d");
let L = null;            // current layout
let nodes = {};          // key -> {g, n}
let firstDraw = true;
let shape = "";          // compact|gws|reps: rebuild the map when it changes

function el(tag, attrs = {}, parent) {
  const e = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}

function station(key, n, title, sub, cls, delay) {
  const g = el("g", { class: "node " + cls, transform: `translate(${n.x - n.w / 2} ${n.y - n.h / 2})` });
  const inner = el("g", { class: "in", style: `--d:${delay}s` }, g);
  el("rect", { class: "box", width: n.w, height: n.h, rx: 10 }, inner);
  const pad = L.compact ? 9 : 14;
  const t = el("text", { class: "t", x: pad, y: L.compact ? n.h / 2 + 4.5 : (sub ? 25 : n.h / 2 + 5) }, inner);
  t.textContent = title;
  if (sub) el("text", { class: "sub", x: pad, y: 43 }, inner).textContent = sub;
  if (cls.includes("lampy")) el("circle", { class: "lamp", cx: n.w - (L.compact ? 9 : 14), cy: L.compact ? n.h / 2 : 16, r: L.compact ? 3.5 : 4.5 }, inner);
  const cnt = el("text", { class: "cnt", x: n.w - 14, y: n.h - 10, "text-anchor": "end" }, inner);
  const rej = el("text", { class: "rej", x: 0, y: n.h + 17 }, inner);
  svg.appendChild(g);
  nodes[key] = { g, n, cnt, rej, box: inner.firstChild };
  paintCounts(key);
  return inner;
}

function wire(a, b, delay, side) {
  const p = border(a, b), q = border(b, a);
  el("path", { class: "wire" + (side ? " side" : ""), d: `M${p.x} ${p.y}L${q.x} ${q.y}`, pathLength: 1, style: `--d:${delay}s` }, svg);
}

function buildMap() {
  const compact = box.clientWidth < 620;
  const nGw = Math.max(S.gateways.length, 1);
  const nRep = Math.max(S.replicas.length, 1);
  const sig = `${compact}|${nGw}|${nRep}`;
  if (sig === shape) return updateStatus();
  shape = sig;

  L = layout(compact, nGw, nRep);
  svg.setAttribute("viewBox", `0 0 ${L.W} ${L.H}`);
  svg.classList.toggle("compact", compact);
  box.style.aspectRatio = `${L.W} / ${L.H}`;
  svg.replaceChildren();
  nodes = {};
  if (firstDraw && !reduced) svg.classList.add("intro");

  // Wires first, so the stations sit on top of them.
  wire(L.you, L.door, 0.05);
  L.gw.forEach((g) => { wire(L.door, g, 0.25); wire(g, L.lb, 0.45); });
  wire(L.crowd, L.lb, 0.45, true);
  L.inv.forEach((r) => { wire(L.lb, r, 0.65); wire(r, L.board, 0.85); wire(r, L.kafka, 0.85); });

  for (const z of L.zones) el("text", { class: "zone-label", x: z.x, y: z.y, "text-anchor": "middle" }, svg).textContent = z.text;

  station("you", L.you, "You", L.compact ? "" : me, "you", 0);
  station("crowd", L.crowd, "Crowd", L.compact ? "" : "many buyers", "crowd", 0.35);
  station("door", L.door, "Front door", L.compact ? "" : "port 8000", "", 0.15);
  L.gw.forEach((g, i) => station("gw" + i, g, "Gateway " + (i + 1), L.compact ? "" : "checks passes", "lampy", 0.35 + i * 0.05));
  station("lb", L.lb, L.compact ? "Balancer" : "Load balancer", L.compact ? "" : "picks one", "", 0.55);
  L.inv.forEach((r, i) => station("inv" + i, r, "Counter " + (i + 1), L.compact || r.h < 48 ? "" : "sells tickets", "lampy", 0.75 + i * 0.05));

  // The ticket board (Redis): big yellow digits, like a box office sign.
  const b = station("board", L.board, "", "", "board", 0.95);
  const bw = L.board.w, bh = L.board.h;
  el("text", { class: "t", x: L.compact ? 12 : 14, y: L.compact ? 22 : 24 }, b).textContent = "Ticket board";
  if (!L.compact) el("text", { class: "sub", x: 14, y: 41 }, b).textContent = "Redis";
  nodes.board.digits = el("text", { class: "digits", x: L.compact ? 14 : bw / 2, y: L.compact ? 70 : 108, "text-anchor": L.compact ? "start" : "middle" }, b);
  nodes.board.of = el("text", { class: "of", x: L.compact ? bw - 12 : bw / 2, y: L.compact ? 70 : 128, "text-anchor": L.compact ? "end" : "middle" }, b);
  el("rect", { class: "track", x: 12, y: bh - 12, width: bw - 24, height: 4, rx: 2 }, b);
  nodes.board.fill = el("rect", { class: "fill", x: 12, y: bh - 12, width: 0, height: 4, rx: 2 }, b);

  // The receipts log (Kafka): slips stack up as they arrive.
  const k = station("kafka", L.kafka, "", "", "kafka", 1.05);
  el("text", { class: "t", x: L.compact ? 12 : 14, y: L.compact ? 22 : 24 }, k).textContent = "Receipts";
  if (!L.compact) el("text", { class: "sub", x: 14, y: 41 }, k).textContent = "Kafka log";
  nodes.kafka.slips = el("g", { transform: `translate(${L.compact ? 12 : 14} ${L.compact ? 36 : 56})` }, k);
  nodes.kafka.total = el("text", { class: "cnt", x: L.kafka.w - 14, y: 24, "text-anchor": "end" }, k);

  updateStatus();
  paintStock(false);
  paintSlips();
  sizeCanvas();
  if (firstDraw) {
    firstDraw = false;
    setTimeout(() => svg.classList.remove("intro"), 2200);
  }
}

function updateStatus() {
  const mark = (key, s) => {
    const n = nodes[key];
    if (!n) return;
    n.g.classList.toggle("down", s === "down");
    n.g.classList.toggle("unknown", !s);
  };
  S.gateways.forEach((g, i) => mark("gw" + i, g.status));
  S.replicas.forEach((r, i) => {
    mark("inv" + i, r.status);
    const t = nodes["inv" + i] && $(".t", nodes["inv" + i].g);
    if (t) t.textContent = "Counter " + (i + 1) + (r.status === "down" ? (L.compact ? "" : ", restarting") : "");
  });
  if (!S.replicas.length) mark("inv0", "");
  if (!S.gateways.length) mark("gw0", "");
}

function paintCounts(key) {
  const n = nodes[key];
  if (!n) return;
  const c = S.counts[key] || 0;
  if (n.cnt && !["board", "kafka", "you", "crowd"].includes(key)) n.cnt.textContent = c ? fmt(c) : "";
  const r = S.rejects[key];
  if (r && n.rej) n.rej.textContent = Object.entries(r).map(([k, v]) => `${fmt(v)} ${SHORT[k]}`).join(", ");
  else if (n.rej) n.rej.textContent = "";
}

let shownStock = null;
function paintStock(animate = true) {
  const b = nodes.board;
  if (!b || !b.digits) return;
  const target = S.stock;
  if (target == null) { b.digits.textContent = "–"; b.of.textContent = "waiting for Redis"; return; }
  b.of.textContent = `left of ${fmt(S.capacity)}`;
  const w = (L.board.w - 24) * Math.max(0, Math.min(1, target / Math.max(S.capacity, 1)));
  b.fill.setAttribute("width", w);
  if (!animate || reduced || shownStock == null) { shownStock = target; b.digits.textContent = fmt(target); return; }
  // Count down (or up) to the new value rather than jumping.
  const from = shownStock, t0 = performance.now(), dur = 380;
  shownStock = target;
  const step = (t) => {
    const k = Math.min(1, (t - t0) / dur);
    b.digits.textContent = fmt(Math.round(from + (target - from) * (1 - (1 - k) ** 3)));
    if (k < 1 && shownStock === target) requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
}

function paintSlips() {
  const k = nodes.kafka;
  if (!k || !k.slips) return;
  k.total.textContent = S.receipts ? fmt(S.receipts) : "";
  const shown = Math.min(S.receipts, 8);
  k.slips.replaceChildren();
  const w = L.compact ? 12 : 15, gap = L.compact ? 4 : 2;
  for (let i = 0; i < shown; i++) {
    el("rect", { class: "slip", x: i * (w + gap), y: 0, width: w, height: L.compact ? 40 : 34, rx: 2, opacity: 0.45 + 0.55 * ((i + 1) / shown) }, k.slips);
  }
}

function pulse(key, color) {
  const n = nodes[key];
  if (!n || reduced) return;
  const now = performance.now();
  if (n.lastPulse && now - n.lastPulse < 110) return;
  n.lastPulse = now;
  n.box.animate(
    [{ stroke: color, strokeWidth: 3.5 }, { stroke: getComputedStyle(n.box).stroke, strokeWidth: 1.5 }],
    { duration: 420, easing: "ease-out" },
  );
}

/* ------------------------------------------------------------------ dots */

let dpr = 1;
function sizeCanvas() {
  dpr = Math.min(window.devicePixelRatio || 1, 2);
  const r = box.getBoundingClientRect();
  canvas.width = Math.round(r.width * dpr);
  canvas.height = Math.round(r.height * dpr);
}

const dots = [];
const marks = [];        // brief pink crosses where a request was turned away
const MAX_DOTS = 260;

/* The stations a request visits, and where it stops for each outcome. */
function route(h) {
  const gi = gwIndex(h.gw), ri = repIndex(h.rep);
  const full = h.src === "crowd"
    ? [["crowd", L.crowd], ["lb", L.lb], ["inv" + ri, L.inv[ri] || L.inv[0]], ["board", L.board]]
    : [["you", L.you], ["door", L.door], ["gw" + gi, L.gw[gi] || L.gw[0]], ["lb", L.lb], ["inv" + ri, L.inv[ri] || L.inv[0]], ["board", L.board]];
  const stopAt = { auth: "gw", rate: "gw", ceiling: "lb", error: "lb", busy: "inv", ok: "board", soldout: "board", duplicate: "board" }[h.stop] || "board";
  const end = full.findIndex(([k]) => k.startsWith(stopAt));
  return full.slice(0, end + 1);
}

/* Build the straight-line legs between station borders. */
function legs(stations) {
  const out = [];
  for (let i = 0; i < stations.length - 1; i++) {
    const a = stations[i][1], b = stations[i + 1][1];
    const p = border(a, b), q = border(b, a);
    out.push({ p, q, len: Math.hypot(q.x - p.x, q.y - p.y), to: stations[i + 1][0], from: stations[i][0] });
  }
  return out;
}

function launch(h) {
  if (!L) return;
  const st = route(h);
  // Count every request at every station it reached, even when we draw only a sample.
  st.forEach(([k], i) => { if (i > 0) S.counts[k] = (S.counts[k] || 0) + 1; });
  const last = st[st.length - 1][0];
  if (h.stop !== "ok") {
    S.rejects[last] = S.rejects[last] || {};
    S.rejects[last][h.stop] = (S.rejects[last][h.stop] || 0) + 1;
  }
  st.forEach(([k]) => paintCounts(k));
  if (h.order) {
    S.orders.set(h.order, h.rep);
    if (S.orders.size > 5000) S.orders.delete(S.orders.keys().next().value);
  }

  if (reduced || dots.length >= MAX_DOTS) {
    pulse(last, h.stop === "ok" ? "#ffd23f" : "#ff5c8a");
    return;
  }
  const out = legs(st);
  const back = legs([...st].reverse());
  dots.push({ h, out, back, phase: "out", leg: 0, d: 0, small: h.src === "crowd", t: performance.now() });
}

/* A receipt slip flying from the counter that sold it to the Kafka log. */
function launchSlip(rc) {
  if (!L || reduced || dots.length >= MAX_DOTS) return;
  const host = S.orders.get(rc.order);
  const ri = host ? repIndex(host) : 0;
  const a = L.inv[ri] || L.inv[0];
  const p = border(a, L.kafka), q = border(L.kafka, a);
  dots.push({ slip: true, out: [{ p, q, len: Math.hypot(q.x - p.x, q.y - p.y), to: "kafka" }], back: [], phase: "out", leg: 0, d: 0 });
}

let lastT = performance.now();
function frame(t) {
  const dt = Math.min(0.05, (t - lastT) / 1000);
  lastT = t;
  if (L) {
    const sc = canvas.width / L.W;
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.setTransform(sc, 0, 0, sc, 0, 0);
    const speed = L.speed * (dots.length > 120 ? 1.35 : 1);

    for (let i = dots.length - 1; i >= 0; i--) {
      const o = dots[i];
      const path = o.phase === "out" ? o.out : o.back;
      if (!path.length) { finish(o); dots.splice(i, 1); continue; }
      const leg = path[o.leg];
      o.d += speed * dt * (o.slip ? 0.8 : 1);
      if (o.d >= leg.len) {
        o.d -= leg.len;
        o.leg++;
        if (o.phase === "out") pulse(leg.to, o.slip ? "#f3e9c6" : "#8fd3ff");
        if (o.leg >= path.length) {
          if (o.phase === "out" && !o.slip) {
            arrive(o);
            o.phase = "back"; o.leg = 0; o.d = 0;
            if (!o.back.length) { dots.splice(i, 1); }
            continue;
          }
          finish(o);
          dots.splice(i, 1);
          continue;
        }
      }
      const lg = path[Math.min(o.leg, path.length - 1)];
      const k = Math.min(1, o.d / lg.len);
      const x = lg.p.x + (lg.q.x - lg.p.x) * k, y = lg.p.y + (lg.q.y - lg.p.y) * k;
      drawDot(o, x, y);
    }

    for (let i = marks.length - 1; i >= 0; i--) {
      const m = marks[i];
      const age = (t - m.t) / 900;
      if (age >= 1) { marks.splice(i, 1); continue; }
      const s = (L.compact ? 6 : 9) * (1 + age * 0.4);
      ctx.globalAlpha = 1 - age;
      ctx.strokeStyle = "#ff5c8a";
      ctx.lineWidth = L.compact ? 2.4 : 3.2;
      ctx.lineCap = "round";
      ctx.beginPath();
      ctx.moveTo(m.x - s, m.y - s); ctx.lineTo(m.x + s, m.y + s);
      ctx.moveTo(m.x + s, m.y - s); ctx.lineTo(m.x - s, m.y + s);
      ctx.stroke();
      ctx.globalAlpha = 1;
    }
  }
  requestAnimationFrame(frame);
}

function drawDot(o, x, y) {
  const z = L.compact ? 0.7 : 1;
  if (o.slip) {
    ctx.fillStyle = "#f3e9c6";
    ctx.fillRect(x - 5 * z, y - 7 * z, 10 * z, 14 * z);
    return;
  }
  if (o.phase === "back" && o.h.stop === "ok") {
    // A ticket coming home.
    ctx.fillStyle = "#ffd23f";
    const w = 18 * z, hh = 11 * z;
    ctx.beginPath();
    ctx.roundRect(x - w / 2, y - hh / 2, w, hh, 2.5 * z);
    ctx.fill();
    ctx.fillStyle = "#0a2540";
    ctx.beginPath(); ctx.arc(x - w / 2, y, 2.4 * z, 0, Math.PI * 2); ctx.arc(x + w / 2, y, 2.4 * z, 0, Math.PI * 2); ctx.fill();
    return;
  }
  const r = (o.small ? 3.6 : 5.5) * z;
  const c = o.phase === "back" ? "#ff5c8a" : "#8fd3ff";
  ctx.fillStyle = c;
  ctx.globalAlpha = 0.22;
  ctx.beginPath(); ctx.arc(x, y, r * 2.2, 0, Math.PI * 2); ctx.fill();
  ctx.globalAlpha = o.phase === "back" ? 0.75 : 1;
  ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
  ctx.globalAlpha = 1;
}

function arrive(o) {
  const last = o.out[o.out.length - 1];
  if (o.h.stop !== "ok") marks.push({ x: last.q.x, y: last.q.y, t: performance.now() });
  pulse(last.to, o.h.stop === "ok" ? "#ffd23f" : "#ff5c8a");
}
function finish() { /* the dot is home; nothing else to do */ }

/* ---------------------------------------------------------------- tally */

const tallyEl = $("#tally");
function buildTally() {
  tallyEl.replaceChildren();
  for (const [k, o] of Object.entries(OUTCOMES)) {
    const li = document.createElement("li");
    li.dataset.k = k;
    li.innerHTML = `
      <svg width="16" height="16" aria-hidden="true">${k === "ok"
        ? '<rect x="1" y="4" width="14" height="9" rx="2" fill="#ffd23f"/>'
        : k === "error" ? '<circle cx="8" cy="8" r="5" fill="none" stroke="#a9bdd1" stroke-width="2"/>'
        : '<path d="M3 3l10 10M13 3L3 13" stroke="#ff5c8a" stroke-width="2.5" stroke-linecap="round"/>'}</svg>
      <span class="what"></span><span class="n">0</span>
      <span class="why"></span>
      <span class="bar"><i style="background:${o.color}"></i></span>`;
    $(".what", li).textContent = o.what;
    if (o.code) { const c = document.createElement("code"); c.textContent = o.code; $(".what", li).append(c); }
    $(".why", li).textContent = o.why;
    tallyEl.append(li);
  }
  paintTally();
}
function paintTally(bumped = new Set()) {
  const max = Math.max(1, ...Object.values(S.tally));
  for (const li of tallyEl.children) {
    const n = S.tally[li.dataset.k] || 0;
    $(".n", li).textContent = fmt(n);
    $(".bar i", li).style.width = (n / max) * 100 + "%";
    li.classList.toggle("zero", !n);
    if (bumped.has(li.dataset.k) && !reduced) { li.classList.remove("bump"); void li.offsetWidth; li.classList.add("bump"); }
  }
}
$("#clear").addEventListener("click", () => {
  S.tally = {}; S.counts = {}; S.rejects = {};
  paintTally();
  Object.keys(nodes).forEach(paintCounts);
});

/* ------------------------------------------------------------ log, receipts */

const logEl = $("#log"), recEl = $("#receipts");
function logHits(hs) {
  if (logEl.firstElementChild?.classList.contains("empty")) logEl.replaceChildren();
  const frag = document.createDocumentFragment();
  for (const h of hs.slice(-20)) {
    const li = document.createElement("li");
    const who = h.src === "crowd" ? "crowd" : (h.u === me ? "you" : h.u);
    const where = [h.gw && gwName(h.gw), h.rep && repName(h.rep)].filter(Boolean).join(" → ");
    li.textContent = `${h.s || "---"} ${(OUTCOMES[h.stop] || OUTCOMES.error).what.padEnd(17)} ${String(h.ms).padStart(4)}ms  ${who}${where ? "  " + where : ""}`;
    li.className = h.stop === "ok" ? "c202" : "cbad";
    frag.prepend(li);
  }
  logEl.prepend(frag);
  while (logEl.children.length > 80) logEl.lastElementChild.remove();
}

function addReceipts(rs) {
  if (recEl.firstElementChild?.classList.contains("empty")) recEl.replaceChildren();
  S.receipts += rs.length;
  paintSlips();
  const frag = document.createDocumentFragment();
  for (const r of rs.slice(-12)) {
    const li = document.createElement("li");
    li.className = "new";
    const who = r.user === me ? "you" : r.user;
    li.append(r.order, document.createElement("br"));
    const sp = document.createElement("span");
    sp.textContent = `for ${who}, partition ${r.partition}, offset ${fmt(r.offset)}`;
    li.append(sp);
    frag.prepend(li);
  }
  recEl.prepend(frag);
  while (recEl.children.length > 40) recEl.lastElementChild.remove();
  // Only fly a few slips at a time so a crowd doesn't fill the screen.
  rs.slice(0, 6).forEach(launchSlip);
}

/* ------------------------------------------------------------------- live */

function connect() {
  const live = $("#live");
  const say = (cls, text) => { live.className = "live " + cls; $("span", live).textContent = text; };
  const es = new EventSource("api/stream");
  es.onopen = () => say("on", "Live");
  es.onerror = () => say("off", "Reconnecting");

  es.addEventListener("state", (e) => {
    const d = JSON.parse(e.data);
    const before = S.replicas.map((r) => r.host + r.status).join();
    S.gateways = d.gateways; S.replicas = d.replicas; S.limits = d.limits || S.limits;
    $$("[data-lim]").forEach((x) => { x.textContent = fmt(S.limits[x.dataset.lim]); });
    buildMap();
    if (before !== S.replicas.map((r) => r.host + r.status).join()) watchCrash();
  });
  es.addEventListener("stock", (e) => {
    const d = JSON.parse(e.data);
    S.stock = d.stock; S.capacity = d.capacity || S.capacity;
    paintStock(true);
  });
  es.addEventListener("hits", (e) => {
    const hs = JSON.parse(e.data);
    const bumped = new Set();
    for (const h of hs) { S.tally[h.stop] = (S.tally[h.stop] || 0) + 1; bumped.add(h.stop); }
    paintTally(bumped);
    logHits(hs);
    noteSpeed(hs);
    // Animate everything from single visitors; sample big crowds.
    const crowd = hs.filter((h) => h.src === "crowd");
    const mine = hs.filter((h) => h.src !== "crowd");
    mine.forEach(launch);
    const every = Math.max(1, Math.ceil(crowd.length / 8));
    crowd.forEach((h, i) => {
      if (i % every === 0) launch(h);
      else countOnly(h);
    });
  });
  es.addEventListener("receipts", (e) => addReceipts(JSON.parse(e.data)));
  es.addEventListener("reset", () => { S.orders.clear(); });
}

/* Count a request on the map without drawing a dot for it. */
function countOnly(h) {
  const st = route(h);
  st.forEach(([k], i) => { if (i > 0) S.counts[k] = (S.counts[k] || 0) + 1; });
  const last = st[st.length - 1][0];
  if (h.stop !== "ok") {
    S.rejects[last] = S.rejects[last] || {};
    S.rejects[last][h.stop] = (S.rejects[last][h.stop] || 0) + 1;
  }
  if (h.order) S.orders.set(h.order, h.rep);
  st.forEach(([k]) => paintCounts(k));
}

/* ------------------------------------------------------------------ speed */

const nowSec = () => Math.floor(performance.now() / 1000);
function rollSeconds() {
  const s = nowSec();
  if (!S.secAt) S.secAt = s;
  const gap = Math.min(60, s - S.secAt);
  for (let i = 0; i < gap; i++) { S.perSec.shift(); S.perSec.push(0); }
  S.secAt = s;
}
function noteSpeed(hs) {
  rollSeconds();
  const t = performance.now();
  for (const h of hs) S.recent.push({ t, ms: h.ms });
  S.perSec[59] += hs.length;
  if (S.recent.length > 4000) S.recent.splice(0, S.recent.length - 4000);
}
function pct(sorted, q) { return sorted[Math.round(q * (sorted.length - 1))]; }
const msText = (n) => (n == null ? "–" : `${fmt(n)} ms`);

let spHover = -1;
function paintSpeed() {
  rollSeconds();
  const t = performance.now();
  // Live rate: answers that arrived in the last second.
  let n = 0;
  for (let i = S.recent.length - 1; i >= 0 && t - S.recent[i].t <= 1000; i--) n++;
  $("#sp-rps").textContent = fmt(n);
  // Answer times over the last 300 answers, so the figures stay readable after a run ends.
  const last = S.recent.slice(-300).map((r) => r.ms).sort((a, b) => a - b);
  $("#sp-p50").textContent = last.length ? msText(pct(last, 0.5)) : "–";
  $("#sp-p95").textContent = last.length ? msText(pct(last, 0.95)) : "–";

  const d = S.perSec, max = Math.max(...d), top = Math.max(10, max);
  const x = (i) => (i / 59) * 300, y = (v) => 58 - (v / top) * 52;
  const line = d.map((v, i) => `${i ? "L" : "M"}${x(i).toFixed(1)} ${y(v).toFixed(1)}`).join(" ");
  $("#sp-line .sp-path").setAttribute("d", line);
  $("#sp-line .sp-area").setAttribute("d", `${line} L300 59 L0 59 Z`);
  const cross = $("#sp-line .sp-cross");
  if (spHover >= 0) {
    cross.hidden = false;
    cross.setAttribute("x1", x(spHover)); cross.setAttribute("x2", x(spHover));
    const ago = 59 - spHover;
    $("#sp-cap").textContent = `${ago ? ago + (ago === 1 ? " second" : " seconds") + " ago" : "This second"}: ${fmt(d[spHover])} ${d[spHover] === 1 ? "answer" : "answers"}`;
  } else {
    cross.hidden = true;
    const cap = $("#sp-cap");
    if (!cap.querySelector("b")) cap.innerHTML = 'Answers each second over the last minute. Busiest second: <b id="sp-peak"></b>';
    $("#sp-peak").textContent = fmt(max);
  }
}
{
  const svg = $("#sp-line");
  const pick = (e) => {
    const r = svg.getBoundingClientRect();
    spHover = Math.max(0, Math.min(59, Math.round(((e.clientX - r.left) / r.width) * 59)));
    paintSpeed();
  };
  svg.addEventListener("pointermove", pick);
  svg.addEventListener("pointerdown", pick);
  svg.addEventListener("pointerleave", () => { spHover = -1; paintSpeed(); });
  setInterval(paintSpeed, 250);
}

/* In words: how fast a run was, from its summary. */
function speedPara(s) {
  const L = s.lat;
  if (!L || !L.n) return "";
  let t = s.total > 1 && s.rps ? `That's a pace of ${fmt(Math.round(s.rps))} requests a second. ` : "";
  t += `Half the answers came back within ${fmt(L.p50)} ms and 95 in 100 within ${fmt(L.p95)} ms. The slowest took ${fmt(L.max)} ms.`;
  return t;
}
function speedFigs(s) {
  if (!s.lat || !s.lat.n) return [];
  return [...(s.rps ? [[Math.round(s.rps), " per second pace"]] : []), [s.lat.p50, " ms typical"]];
}

/* --------------------------------------------------------------- missions */

const story = $("#story");
function tell(kind, title, paras, figs) {
  story.className = "story " + (kind || "");
  story.replaceChildren();
  const h = document.createElement("h3");
  h.textContent = title;
  story.append(h);
  for (const p of paras) {
    const e = document.createElement("p");
    e.textContent = p;
    story.append(e);
  }
  if (figs && figs.length) {
    const f = document.createElement("div");
    f.className = "fig";
    for (const [n, label] of figs) {
      const s = document.createElement("span");
      const b = document.createElement("b");
      b.textContent = fmt(n);
      s.append(b, label);
      f.append(s);
    }
    story.append(f);
  }
  if (!reduced) { void story.offsetWidth; story.classList.add("flash"); }
  // On a phone the map is above the missions; bring the result into view.
  if (innerWidth <= 820) {
    const r = box.getBoundingClientRect();
    if (r.bottom < 0 || r.top > innerHeight) box.scrollIntoView({ behavior: reduced ? "auto" : "smooth", block: "start" });
  }
}

function openMission(m) {
  for (const li of $$(".mission")) {
    const on = li.dataset.m === String(m);
    li.classList.toggle("open", on);
    $(".mhead", li).setAttribute("aria-expanded", on);
  }
}
function done(m) {
  $(`.mission[data-m="${m}"]`)?.classList.add("done");
  try {
    const d = new Set(JSON.parse(localStorage.getItem("playground-done") || "[]"));
    d.add(m); localStorage.setItem("playground-done", JSON.stringify([...d]));
  } catch (_) { /* fine without */ }
}
try { JSON.parse(localStorage.getItem("playground-done") || "[]").forEach((m) => $(`.mission[data-m="${m}"]`)?.classList.add("done")); } catch (_) {}

$$(".mhead").forEach((b) => b.addEventListener("click", () => {
  const li = b.closest(".mission");
  if (li.classList.contains("open")) { li.classList.remove("open"); b.setAttribute("aria-expanded", "false"); }
  else openMission(li.dataset.m);
}));

for (const [id, out] of [["crowd-n", "crowd-n-out"], ["crowd-c", "crowd-c-out"], ["over-c", "over-c-out"]]) {
  const i = $("#" + id), o = $("#" + out);
  const sync = () => { o.textContent = fmt(i.value); if (id === "crowd-n") $('[data-act="crowd"]').textContent = `Send ${fmt(i.value)} buyers`; };
  i.addEventListener("input", sync); sync();
}

async function post(path, body) {
  const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.error || `The playground answered ${r.status}.`);
  return data;
}

const plural = (n, one, many) => `${fmt(n)} ${n === 1 ? one : many}`;

function replicaSplit(s) {
  const parts = Object.entries(s.by_rep || {})
    .map(([h, n]) => [repName(h), n])
    .sort((a, b) => a[0].localeCompare(b[0]))
    .map(([name, n]) => `${name} ${fmt(n)}`);
  return parts.length ? `Who served them: ${parts.join(", ")}.` : "";
}

function explainOne(s, mission) {
  const h = s.first || {};
  const gw = h.gw ? gwName(h.gw) : "a gateway", rep = h.rep ? repName(h.rep) : "a counter";
  switch (h.stop) {
    case "ok":
      return tell("ok", "You got a ticket", [
        `The front door passed you to ${gw}, which checked your sign-in pass and your speed. The load balancer sent you to ${rep}, and Redis took one ticket off the board in a single step.`,
        `Order ${h.order} is held for you for 10 minutes, and a receipt went into the Kafka log on the right. The real trip took ${h.ms} ms.`,
      ]);
    case "auth":
      return tell("bad", `Turned away at ${gw}: no pass`, [
        "Without a sign-in token the gateway answers 401 straight away. Checking passes at the edge means the ticket counters never spend time on strangers.",
      ]);
    case "duplicate":
      return tell(mission === 2 ? "ok" : "bad", "Refused at the ticket board: you already hold one", [
        `${rep[0].toUpperCase() + rep.slice(1)} asked Redis for a ticket. Redis keeps a note of who holds one, and checks that note and the stock in the same atomic step. So even two clicks at the same instant can't both win.`,
        "Your hold lasts 10 minutes. Refill the board at the top to clear it.",
      ]);
    case "soldout":
      return tell("bad", "Sold out", ["The board is at zero, so the counter said 410 Gone. Refill it at the top of the page to keep playing."]);
    case "rate":
      return tell("bad", `Slowed down at ${gw}`, ["You used up your allowance of requests. Wait a second or two and try again."]);
    case "ceiling":
    case "busy":
      return tell("bad", "The system was busy", ["Someone is running a big crowd right now. Try again in a moment."]);
    default:
      return tell("bad", "No answer", ["The request didn't get a response. Is the stack still running? Check with: docker compose ps"]);
  }
}

const actions = {
  async buy() {
    explainOne(await post("api/buy", { user: me }), 1);
    done(1);
  },
  async notoken() {
    explainOne(await post("api/buy", { user: me, no_token: true }), 1);
  },
  async again() {
    const s = await post("api/buy", { user: me });
    explainOne(s, 2);
    if (s.first && s.first.stop === "duplicate") done(2);
    else if (s.first && s.first.stop === "ok") tell("ok", "That one worked, so press it once more", ["You didn't hold a ticket yet, so this request bought one. Press Buy again to see the second one refused."]);
  },
  async crowd(nOverride) {
    const n = nOverride || +$("#crowd-n").value, c = +$("#crowd-c").value;
    const before = S.stock;
    const s = await post("api/crowd", { buyers: n, concurrency: c });
    const b = s.by_stop;
    const ok = b.ok || 0, sold = b.soldout || 0;
    const extra = (b.busy || 0) + (b.ceiling || 0);
    const paras = [];
    if (ok && sold) paras.push(`${plural(ok, "buyer", "buyers")} got a ticket and ${fmt(sold)} were told sold out. The board started at ${fmt(before ?? ok)} and stopped at zero, never below, because every sale is one atomic step in Redis.`);
    else if (ok) paras.push(`All ${plural(ok, "buyer", "buyers")} got a ticket. There were enough on the board. Lower the stock at the top, or send more buyers, to see it sell out.`);
    else if (sold) paras.push("The board was already empty, so everyone was told sold out. Refill it at the top and send the crowd again.");
    const split = replicaSplit(s);
    if (split) paras.push(split + " The load balancer spreads buyers across counters, sending each one to the less busy of two it picks at random.");
    if (extra) paras.push(`${fmt(extra)} were turned away by a safety limit. Mission 6 explains those.`);
    paras.push(`The whole crowd took ${(s.millis / 1000).toFixed(2)} seconds, with ${fmt(c)} buyers arriving at the same moment. ${speedPara(s)}`);
    tell(ok ? "ok" : "bad", `${fmt(s.total)} buyers, ${fmt(ok)} tickets`, paras, [[ok, " got a ticket"], [sold, " sold out"], ...(extra ? [[extra, " turned away"]] : []), ...speedFigs(s)]);
    if (!nOverride) done(3);
  },
  async hammer() {
    const s = await post("api/hammer", { user: me, count: 40 });
    const b = s.by_stop;
    const slowed = b.rate || 0, through = s.total - slowed;
    tell("ok", `${fmt(slowed)} of ${fmt(s.total)} stopped at the gateway`, [
      `The gateway keeps a token bucket for each visitor: ${fmt(S.limits.burst)} tokens to start, refilled at ${fmt(S.limits.rps)} a second, and each request spends one. When the bucket is empty it answers 429 at once, without asking a counter.`,
      `${fmt(through)} got through: ${fmt(b.ok || 0)} bought a ticket, ${fmt(b.duplicate || 0)} were refused because you already hold one${b.soldout ? `, and ${fmt(b.soldout)} found the board empty` : ""}. The bucket lives in Redis, so all three gateways share it and you can't dodge it by landing on another one.`,
      `Being stopped is fast: the slowed-down requests were answered in ${fmt(s.lat_no.p50 || 0)} ms (typical), because the gateway never had to ask a counter.`,
    ], [[slowed, " slowed down"], [through, " let through"], ...speedFigs(s)]);
    done(4);
  },
  async crash() {
    const r = await post("api/crash", {});
    const name = repName(r.host);
    S.crashed = { host: r.host, at: performance.now(), name, back: false };
    tell("bad", `${name[0].toUpperCase() + name.slice(1)} crashed`, [
      `The process exited, like a real crash would. The load balancer noticed and stopped sending it buyers, while the other counters keep selling. Docker will start it again by itself.`,
      "Press Send 200 buyers now to see the crowd go around the gap.",
    ]);
    done(5);
  },
  async "crowd-small"() { await actions.crowd(200); },
  async overload() {
    const c = +$("#over-c").value;
    const s = await post("api/crowd", { buyers: 3000, concurrency: c, restock: 3000, kind: "overload" });
    const b = s.by_stop;
    const ceil = b.ceiling || 0, busy = b.busy || 0, ok = b.ok || 0;
    const paras = [];
    if (ceil || busy) {
      const why = [];
      if (ceil) why.push(`${fmt(ceil)} were turned away at the load balancer because ${fmt(S.limits.ceiling)} requests were already in progress`);
      if (busy) why.push(`${fmt(busy)} by a counter that already had ${fmt(S.limits.per_replica)} on the go`);
      paras.push(`${fmt(ok)} bought a ticket. ${why.join(", and ")}.`);
      paras.push("Each of them got an instant answer instead of waiting in a queue that could grow until everything slowed down. A real client waits a moment and tries again.");
    } else {
      paras.push(`Your computer served all ${fmt(s.total)} without reaching a limit: ${fmt(ok)} bought a ticket. Move the slider to the right to send more at the same moment and try again.`);
    }
    paras.push(`It took ${(s.millis / 1000).toFixed(2)} seconds. ${speedPara(s)} ${replicaSplit(s)}`);
    if ((ceil || busy) && s.lat_ok.n && s.lat_no.n) {
      const quicker = s.lat_no.p50 < s.lat_ok.p50;
      paras.push(`Sales took ${fmt(s.lat_ok.p50)} ms (typical) and refusals ${fmt(s.lat_no.p50)} ms${quicker ? ": saying no early is cheap, and it keeps the counters free so sales stay quick" : ""}. Without the limits, every request would queue and the typical answer time would keep growing.`);
    }
    tell(ceil || busy ? "ok" : "", `${fmt(s.total)} buyers, ${fmt(c)} at a time`, paras, [[ok, " got a ticket"], [ceil, " doors full"], [busy, " counter busy"], ...speedFigs(s)]);
    done(6);
  },
};

function watchCrash() {
  const c = S.crashed;
  if (!c || c.back) return;
  const r = S.replicas.find((x) => x.host === c.host);
  if (r && r.status === "up" && performance.now() - c.at > 1500) {
    c.back = true;
    const secs = ((performance.now() - c.at) / 1000).toFixed(1);
    tell("ok", `${c.name[0].toUpperCase() + c.name.slice(1)} is back`, [
      `It was out for about ${secs} seconds. Docker restarted the process, it passed its health check, and the load balancer started sending it buyers again. Nobody had to do anything.`,
    ]);
  }
}

$$("[data-act]").forEach((b) => b.addEventListener("click", async () => {
  const act = b.dataset.act;
  b.disabled = true;
  const label = b.textContent;
  b.textContent = "Sending…";
  try { await actions[act](); }
  catch (e) { tell("bad", "That didn't go through", [e.message, "If the services are stopped, start them with: cd build && docker compose up -d"]); }
  finally { b.disabled = false; b.textContent = label; }
}));

$("#refill").addEventListener("submit", async (e) => {
  e.preventDefault();
  const n = +$("#refill-n").value || 100;
  try {
    await post("api/restock", { stock: n });
    tell("", `The board has ${fmt(n)} tickets again`, ["Every hold was cleared too, so you can buy again from mission 1."]);
  } catch (err) { tell("bad", "Couldn't refill the board", [err.message]); }
});

/* ------------------------------------------------------------------ start */

buildTally();
buildMap();
new ResizeObserver(() => { const was = shape; buildMap(); if (was === shape) sizeCanvas(); }).observe(box);
requestAnimationFrame(frame);
connect();
