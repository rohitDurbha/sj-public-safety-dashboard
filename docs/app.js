/* City Safety. A hash routed static site with hand drawn SVG charts and no dependencies.
   Data comes from data/index.json and data/cities/<slug>.json, built weekly by
   scripts/build_data.py. */

"use strict";

const STREAMS = {
  fire: { short: "Fire and EMS", noun: "calls", what: "fire and medical calls" },
  police: { short: "Police calls", noun: "calls", what: "police calls for service" },
  crime: { short: "Reported crime", noun: "crimes", what: "reported crimes" },
  "311": { short: "311 requests", noun: "requests", what: "311 service requests" },
};
const ORDER = ["fire", "police", "crime", "311"];
const COLOR = { "san-jose": "--c1", "san-diego": "--c7", "santa-clara-county": "--c6", "san-francisco": "--c2", seattle: "--c3", chicago: "--c4", "new-york": "--c5" };
const DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const V = (() => { const d = new Date(); return `${d.getFullYear()}${d.getMonth()}${d.getDate()}`; })();

const state = { index: null, cities: {}, compare: "fire" };
const main = document.getElementById("main");

/* ---------- small helpers */

const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const fmt = (n) => (n == null ? "–" : Math.round(n).toLocaleString("en-US"));
const fmt1 = (n) => (n == null ? "–" : n.toLocaleString("en-US", { maximumFractionDigits: 1, minimumFractionDigits: 1 }));
function compact(n) {
  if (n == null) return "–";
  const a = Math.abs(n);
  if (a >= 1e6) return (n / 1e6).toFixed(a >= 1e7 ? 1 : 2).replace(/\.?0+$/, "") + "M";
  if (a >= 1e4) return Math.round(n / 1e3) + "K";
  if (a >= 1e3) return (n / 1e3).toFixed(1).replace(/\.0$/, "") + "K";
  return String(Math.round(n));
}
const cssVar = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const cityColor = (slug) => cssVar(COLOR[slug] || "--ink");
function longDate(iso) {
  if (!iso) return "";
  const [y, m, d] = iso.slice(0, 10).split("-").map(Number);
  return `${MONTHS[m - 1]} ${d}, ${y}`;
}
/* The axis top is four round steps, so every gridline lands on a readable number. */
function niceMax(v) {
  if (v <= 0) return 4;
  const raw = v / 4;
  const p = Math.pow(10, Math.floor(Math.log10(raw)));
  const n = raw / p;
  const step = (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p;
  return step * 4;
}

async function getJSON(path) {
  const r = await fetch(`${path}?v=${V}`);
  if (!r.ok) throw new Error(`${path} ${r.status}`);
  return r.json();
}
async function loadCity(slug) {
  if (!state.cities[slug]) state.cities[slug] = await getJSON(`data/cities/${slug}.json`);
  return state.cities[slug];
}

/* A year is partial when the stream's newest record falls before December 31 of that year. */
function isPartial(year, last) {
  if (!last) return false;
  return last < `${year}-12-31`;
}
function fullYears(stream) {
  return (stream.yearly || []).filter(([y]) => !isPartial(y, stream.last_date));
}
function latestFull(stream) {
  const f = fullYears(stream);
  return f.length ? f[f.length - 1] : null;
}
function yearValue(stream, y) {
  const r = (stream.yearly || []).find(([yy]) => yy === y);
  return r ? r[1] : null;
}
function change(a, b) {
  if (a == null || b == null || b === 0) return null;
  return (a - b) / b;
}
function deltaHTML(p, vs) {
  if (p == null || !isFinite(p)) return "";
  const pct = Math.round(p * 1000) / 10;
  const dir = Math.abs(pct) < 0.5 ? "flat" : pct > 0 ? "up" : "down";
  const arrow = dir === "flat" ? "" : `<svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true"><path d="${dir === "up" ? "M5 1.5 9 7.5H1Z" : "M5 8.5 1 2.5h8Z"}" fill="currentColor"/></svg>`;
  const word = dir === "flat" ? "about the same as" : dir === "up" ? "more than" : "fewer than";
  return `<span class="delta ${dir}" title="${Math.abs(pct)}% ${word} ${esc(vs)}">${arrow}${dir === "flat" ? "±0%" : Math.abs(pct).toFixed(1) + "%"}</span>`;
}

/* Year to date. Compares the same complete months of this year and last year. */
function ytd(stream) {
  const last = stream.last_date;
  if (!last || !stream.monthly?.length) return null;
  const [y, m, d] = last.split("-").map(Number);
  const dim = new Date(y, m, 0).getDate();
  const through = d >= dim - 1 ? m : m - 1;
  if (through < 1) return null;
  const mm = Object.fromEntries(stream.monthly);
  let cur = 0, prev = 0;
  for (let i = 1; i <= through; i++) {
    const k = String(i).padStart(2, "0");
    cur += mm[`${y}-${k}`] || 0;
    prev += mm[`${y - 1}-${k}`] || 0;
  }
  if (!cur || !prev) return null;
  return { year: y, through, cur, prev, p: change(cur, prev) };
}

/* ---------- skyline backgrounds ---- */

function _palm(x, h) {
  h = h || 25;
  const t = 192 - h;
  return '<line class="sky-s" x1="' + x + '" y1="192" x2="' + x + '" y2="' + t + '"/>' +
    '<path class="sky-s" d="M' + x + ' ' + t + ' Q' + (x - 14) + ' ' + (t - 11) + ' ' + (x - 19) + ' ' + (t - 8) +
    ' M' + x + ' ' + t + ' Q' + (x + 14) + ' ' + (t - 11) + ' ' + (x + 19) + ' ' + (t - 8) +
    ' M' + x + ' ' + t + ' Q' + (x - 10) + ' ' + (t - 14) + ' ' + (x - 14) + ' ' + (t - 11) +
    ' M' + x + ' ' + t + ' Q' + (x + 10) + ' ' + (t - 14) + ' ' + (x + 14) + ' ' + (t - 11) + '"/>';
}
function _pine(x, h) {
  h = h || 24;
  return '<polygon class="sky-f" points="' + x + ',' + (192 - h) + ' ' + (x - h * 0.38) + ',192 ' + (x + h * 0.38) + ',192"/>';
}
function _house(x) {
  return '<path class="sky-f" d="M' + x + ' 192 V180 L' + (x + 8) + ' 174 L' + (x + 16) + ' 180 V192Z"/>';
}
function _bird(x, y) {
  return '<path class="sky-s" d="M' + (x - 5) + ' ' + (y + 2) + ' Q' + (x - 2) + ' ' + (y - 2) + ' ' + x + ' ' + y +
    ' Q' + (x + 2) + ' ' + (y - 2) + ' ' + (x + 5) + ' ' + (y + 2) + '" stroke-width=".8"/>';
}

const SKYLINES = {
  "san-jose": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<path class="sky-f" d="M-20 200 Q200 125 400 160 Q550 100 700 148 Q850 88 1000 135 Q1150 102 1420 150 V200Z" style="opacity:.018"/>' +
    '<rect class="sky-f" x="200" y="140" width="48" height="52" rx="2"/>' +
    '<rect class="sky-f" x="258" y="148" width="38" height="44" rx="2"/>' +
    '<rect class="sky-f" x="306" y="143" width="34" height="49" rx="2"/>' +
    '<path class="sky-f" d="M460 192 V152 Q460 125 490 112 Q520 125 520 152 V192Z"/>' +
    '<rect class="sky-f" x="448" y="152" width="84" height="40"/>' +
    '<rect class="sky-f" x="590" y="148" width="40" height="44" rx="2"/>' +
    '<rect class="sky-f" x="640" y="155" width="32" height="37" rx="2"/>' +
    '<rect class="sky-f" x="790" y="146" width="38" height="46" rx="2"/>' +
    '<rect class="sky-f" x="838" y="155" width="45" height="37" rx="2"/>' +
    '<rect class="sky-f" x="1060" y="152" width="38" height="40" rx="2"/>' +
    _palm(130) + _palm(710) + _palm(960) + _palm(1160) +
    _bird(350, 90) + _bird(750, 85) +
    '</svg>',

  "san-diego": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<path class="sky-f" d="M-20 200 Q200 160 400 175 Q600 150 800 170 Q1000 155 1200 168 Q1350 160 1420 170 V200Z" style="opacity:.015"/>' +
    '<path class="sky-s" d="M80 192 Q80 142 180 130 Q280 120 380 130 Q480 142 480 192"/>' +
    '<rect class="sky-f" x="560" y="130" width="38" height="62" rx="2"/>' +
    '<rect class="sky-f" x="608" y="122" width="42" height="70" rx="2"/>' +
    '<rect class="sky-f" x="660" y="135" width="35" height="57" rx="2"/>' +
    '<rect class="sky-f" x="705" y="142" width="40" height="50" rx="2"/>' +
    '<rect class="sky-f" x="755" y="148" width="32" height="44" rx="2"/>' +
    '<rect class="sky-f" x="880" y="155" width="35" height="37" rx="2"/>' +
    '<rect class="sky-f" x="925" y="150" width="40" height="42" rx="2"/>' +
    _palm(50, 22) + _palm(430) + _palm(820, 20) + _palm(1100) + _palm(1250, 22) +
    '<path class="sky-s" d="M0 196 Q200 194 400 196 Q600 194 800 196 Q1000 194 1200 196 Q1400 194 1400 196" style="opacity:.03"/>' +
    _bird(300, 95) + _bird(1050, 88) +
    '</svg>',

  "santa-clara-county": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<path class="sky-f" d="M-20 200 Q150 155 350 172 Q550 140 750 165 Q950 135 1150 160 Q1300 150 1420 165 V200Z" style="opacity:.02"/>' +
    '<path class="sky-f" d="M-20 200 Q250 170 500 182 Q700 160 900 178 Q1100 162 1420 180 V200Z" style="opacity:.015"/>' +
    _house(180) + _house(380) + _house(560) + _house(780) + _house(1000) + _house(1180) +
    '<line class="sky-s" x1="280" y1="192" x2="280" y2="175"/><circle class="sky-f" cx="280" cy="171" r="7"/>' +
    '<line class="sky-s" x1="480" y1="192" x2="480" y2="173"/><circle class="sky-f" cx="480" cy="169" r="8"/>' +
    '<line class="sky-s" x1="680" y1="192" x2="680" y2="176"/><circle class="sky-f" cx="680" cy="172" r="7"/>' +
    '<line class="sky-s" x1="900" y1="192" x2="900" y2="174"/><circle class="sky-f" cx="900" cy="170" r="8"/>' +
    '<line class="sky-s" x1="1100" y1="192" x2="1100" y2="176"/><circle class="sky-f" cx="1100" cy="172" r="7"/>' +
    _bird(400, 120) + _bird(850, 115) +
    '</svg>',

  "san-francisco": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<rect class="sky-f" x="105" y="98" width="10" height="94"/>' +
    '<rect class="sky-f" x="255" y="98" width="10" height="94"/>' +
    '<path class="sky-s" d="M60 130 Q110 108 180 118 Q250 108 310 130"/>' +
    '<path class="sky-s" d="M108 130 V100 M113 130 V100 M258 130 V100 M263 130 V100" stroke-width=".8"/>' +
    '<path class="sky-f" d="M530 192 L530 155 L550 100 L570 155 V192Z"/>' +
    '<rect class="sky-f" x="680" y="148" width="18" height="44"/>' +
    '<path class="sky-f" d="M676 148 L689 138 L702 148Z"/>' +
    '<path class="sky-f" d="M800 192 L800 165 L812 158 L824 165 V160 L836 153 L848 160 V155 L860 148 L872 155 V150 L884 143 L896 150 V192Z"/>' +
    '<rect class="sky-f" x="420" y="138" width="35" height="54" rx="2"/>' +
    '<rect class="sky-f" x="465" y="130" width="40" height="62" rx="2"/>' +
    '<rect class="sky-f" x="600" y="142" width="30" height="50" rx="2"/>' +
    '<rect class="sky-f" x="640" y="148" width="28" height="44" rx="2"/>' +
    '<rect class="sky-f" x="980" y="150" width="35" height="42" rx="2"/>' +
    '<rect class="sky-f" x="1025" y="145" width="38" height="47" rx="2"/>' +
    _bird(350, 85) + _bird(750, 100) +
    '</svg>',

  "seattle": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<path class="sky-f" d="M900 192 L1000 85 Q1050 70 1100 85 L1200 192Z" style="opacity:.018"/>' +
    '<path class="sky-s" d="M980 110 Q1050 92 1120 110" style="opacity:.03"/>' +
    '<rect class="sky-f" x="348" y="135" width="4" height="57"/>' +
    '<ellipse class="sky-f" cx="350" cy="135" rx="20" ry="6"/>' +
    '<rect class="sky-f" x="344" y="125" width="12" height="12" rx="2"/>' +
    '<rect class="sky-f" x="450" y="118" width="40" height="74" rx="2"/>' +
    '<rect class="sky-f" x="500" y="125" width="38" height="67" rx="2"/>' +
    '<rect class="sky-f" x="548" y="130" width="35" height="62" rx="2"/>' +
    '<rect class="sky-f" x="593" y="138" width="42" height="54" rx="2"/>' +
    '<rect class="sky-f" x="645" y="145" width="30" height="47" rx="2"/>' +
    _pine(100) + _pine(170, 20) + _pine(220) + _pine(800, 22) + _pine(1300) + _pine(1340, 20) +
    _bird(280, 90) + _bird(750, 85) +
    '</svg>',

  "chicago": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<rect class="sky-f" x="540" y="90" width="45" height="102"/>' +
    '<line class="sky-s" x1="555" y1="90" x2="555" y2="72"/>' +
    '<line class="sky-s" x1="572" y1="90" x2="572" y2="78"/>' +
    '<path class="sky-f" d="M650 192 L655 102 H685 L690 192Z"/>' +
    '<rect class="sky-f" x="380" y="140" width="35" height="52" rx="2"/>' +
    '<rect class="sky-f" x="425" y="132" width="38" height="60" rx="2"/>' +
    '<rect class="sky-f" x="473" y="128" width="32" height="64" rx="2"/>' +
    '<rect class="sky-f" x="515" y="135" width="20" height="57" rx="2"/>' +
    '<rect class="sky-f" x="595" y="125" width="40" height="67" rx="2"/>' +
    '<rect class="sky-f" x="700" y="135" width="35" height="57" rx="2"/>' +
    '<rect class="sky-f" x="745" y="142" width="38" height="50" rx="2"/>' +
    '<rect class="sky-f" x="793" y="148" width="30" height="44" rx="2"/>' +
    '<rect class="sky-f" x="300" y="150" width="40" height="42" rx="2"/>' +
    '<rect class="sky-f" x="350" y="155" width="22" height="37" rx="2"/>' +
    '<rect class="sky-f" x="850" y="152" width="35" height="40" rx="2"/>' +
    '<line class="sky-s" x1="0" y1="192" x2="1400" y2="192" style="opacity:.03"/>' +
    '</svg>',

  "new-york": '<svg viewBox="0 0 1400 200" preserveAspectRatio="xMidYMax slice">' +
    '<path class="sky-s" d="M80 192 V120 M80 120 L40 155 M80 120 L120 155 M80 120 L55 140 M80 120 L105 140"/>' +
    '<path class="sky-s" d="M250 192 V120 M250 120 L210 155 M250 120 L290 155 M250 120 L225 140 M250 120 L275 140"/>' +
    '<path class="sky-s" d="M80 125 Q165 112 250 125"/>' +
    '<rect class="sky-f" x="510" y="100" width="40" height="92"/>' +
    '<rect class="sky-f" x="520" y="90" width="20" height="12"/>' +
    '<line class="sky-s" x1="530" y1="90" x2="530" y2="78"/>' +
    '<path class="sky-f" d="M670 192 L675 95 L685 90 L695 95 L700 192Z"/>' +
    '<rect class="sky-f" x="380" y="130" width="30" height="62" rx="2"/>' +
    '<rect class="sky-f" x="420" y="122" width="35" height="70" rx="2"/>' +
    '<rect class="sky-f" x="465" y="118" width="32" height="74" rx="2"/>' +
    '<rect class="sky-f" x="560" y="125" width="38" height="67" rx="2"/>' +
    '<rect class="sky-f" x="608" y="128" width="30" height="64" rx="2"/>' +
    '<rect class="sky-f" x="648" y="135" width="18" height="57" rx="2"/>' +
    '<rect class="sky-f" x="710" y="130" width="35" height="62" rx="2"/>' +
    '<rect class="sky-f" x="755" y="138" width="40" height="54" rx="2"/>' +
    '<rect class="sky-f" x="805" y="142" width="28" height="50" rx="2"/>' +
    '<rect class="sky-f" x="843" y="148" width="35" height="44" rx="2"/>' +
    '<rect class="sky-f" x="888" y="152" width="30" height="40" rx="2"/>' +
    '<rect class="sky-f" x="928" y="155" width="38" height="37" rx="2"/>' +
    _bird(600, 72) + _bird(850, 80) +
    '</svg>',
};

/* Skyline container management */
let _curSky = null;
function updateSkyline(slug) {
  let el = document.getElementById("skyline-bg");
  if (!el) {
    el = document.createElement("div");
    el.className = "skyline-bg";
    el.id = "skyline-bg";
    document.body.prepend(el);
  }
  if (slug === _curSky) return;
  _curSky = slug;
  el.querySelectorAll("svg.on").forEach(function (s) {
    s.classList.remove("on");
    setTimeout(function () { s.remove(); }, 1000);
  });
  if (!slug || !SKYLINES[slug]) return;
  el.insertAdjacentHTML("beforeend", SKYLINES[slug]);
  var svg = el.lastElementChild;
  requestAnimationFrame(function () { requestAnimationFrame(function () { svg.classList.add("on"); }); });
}

/* Scroll-reveal for chart sections */
function observeCharts() {
  if (typeof IntersectionObserver === "undefined") return;
  var vp = window.innerHeight;
  var obs = new IntersectionObserver(function (entries) {
    entries.forEach(function (e) { if (e.isIntersecting) { e.target.classList.add("vis"); obs.unobserve(e.target); } });
  }, { threshold: 0.08 });
  document.querySelectorAll("figure.chart").forEach(function (c) {
    if (c.getBoundingClientRect().top > vp) { c.classList.add("scroll-anim"); obs.observe(c); }
  });
}

/* Animate line draw via stroke-dashoffset */
function animateLineDraw(host) {
  host.querySelectorAll(".line").forEach(function (line) {
    try {
      var len = line.getTotalLength();
      line.style.strokeDasharray = len;
      line.style.strokeDashoffset = len;
      requestAnimationFrame(function () {
        line.style.transition = "stroke-dashoffset 1.2s cubic-bezier(.16,1,.3,1)";
        line.style.strokeDashoffset = "0";
      });
    } catch (e) { /* SVG not measurable */ }
  });
  host.querySelectorAll(".dot").forEach(function (dot, i) {
    dot.style.opacity = "0";
    setTimeout(function () { dot.style.transition = "opacity .3s ease"; dot.style.opacity = "1"; }, 1000 + i * 80);
  });
}

/* ---------- chart primitives */

function plotShell(host, height) {
  host.innerHTML = "";
  host.classList.add("plot");
  const tip = document.createElement("div");
  tip.className = "tip";
  host.appendChild(tip);
  const w = Math.max(260, host.clientWidth || 600);
  return { w, h: height, tip };
}
function showTip(host, tip, html, x, y) {
  tip.innerHTML = html;
  tip.classList.add("show");
  const tw = tip.offsetWidth, th = tip.offsetHeight, hw = host.clientWidth;
  let left = x + 14;
  if (left + tw > hw) left = x - tw - 14;
  tip.style.transform = `translate(${Math.max(0, left)}px, ${Math.max(-8, y - th - 10)}px)`;
}
const hideTip = (tip) => tip.classList.remove("show");
function onResize(host, draw) {
  draw();
  let last = host.clientWidth;
  const ro = new ResizeObserver(() => { if (Math.abs(host.clientWidth - last) > 4) { last = host.clientWidth; draw(); } });
  ro.observe(host);
}
function tableHTML(head, rows) {
  return `<details class="table"><summary>Show the numbers as a table</summary><div class="wrap"><table><thead><tr>${head.map((h) => `<th>${esc(h)}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((c) => `<td>${esc(c)}</td>`).join("")}</tr>`).join("")}</tbody></table></div></details>`;
}
function roundTop(x, y, w, h, r) {
  if (h <= 0) return "";
  r = Math.min(r, w / 2, h);
  return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
}

/* Vertical columns. points are {label, v, partial, hl, tip, yoy}. yoy is optional pct change. */
function columns(host, points, opt = {}) {
  const draw = () => {
    const hasYoY = opt.showYoY && points.some((p) => p.yoy != null);
    const topRoom = hasYoY ? 22 : 10;
    const { w, h, tip } = plotShell(host, opt.height || (hasYoY ? 242 : 220));
    const m = { l: 44, r: 6, t: topRoom, b: 24 };
    const iw = w - m.l - m.r, ih = h - m.t - m.b;
    const max = niceMax(Math.max(...points.map((p) => p.v), 0));
    const step = iw / points.length, gap = Math.max(2, Math.min(10, step * 0.25)), bw = step - gap;
    const yv = (v) => m.t + ih - (v / max) * ih;
    let s = `<svg width="${w}" height="${h}" role="img" aria-label="${esc(opt.label || "Column chart")}">`;
    for (let i = 0; i <= 4; i++) {
      const v = (max / 4) * i, y = yv(v);
      s += `<line class="${i ? "grid" : "base"}" x1="${m.l}" x2="${w - m.r}" y1="${y}" y2="${y}"/>`;
      s += `<text x="${m.l - 8}" y="${y + 4}" text-anchor="end">${(opt.yfmt || compact)(v)}</text>`;
    }
    const every = Math.ceil(points.length / Math.max(2, Math.floor(iw / (opt.labelWidth || 44))));
    points.forEach((p, i) => {
      const x = m.l + i * step + gap / 2, y = yv(p.v);
      s += `<path class="col${p.partial ? " partial" : ""}${p.hl ? " hl" : ""}" d="${roundTop(x, y, bw, m.t + ih - y, 4)}" style="animation:growCol .5s cubic-bezier(.16,1,.3,1) both;animation-delay:${i * 28}ms"/>`;
      if (hasYoY && p.yoy != null && isFinite(p.yoy)) {
        const pct = Math.round(p.yoy * 1000) / 10;
        const dir = Math.abs(pct) < 0.5 ? "flat" : pct > 0 ? "up" : "down";
        const cls = dir === "flat" ? "yoy flat" : dir === "up" ? "yoy up" : "yoy down";
        const txt = dir === "flat" ? "±0%" : (pct > 0 ? "+" : "") + pct.toFixed(0) + "%";
        s += `<text class="${cls}" x="${x + bw / 2}" y="${Math.max(m.t - 4, y - 6)}" text-anchor="middle">${txt}</text>`;
      }
      if (i % every === 0 || opt.allLabels) s += `<text x="${x + bw / 2}" y="${h - 6}" text-anchor="middle">${esc(p.label)}</text>`;
      s += `<rect class="hit" data-i="${i}" x="${m.l + i * step}" y="${m.t}" width="${step}" height="${ih}"/>`;
    });
    s += "</svg>";
    host.insertAdjacentHTML("beforeend", s);
    host.querySelectorAll(".hit").forEach((r) => {
      const p = points[+r.dataset.i];
      const col = r.previousElementSibling?.classList.contains("col") ? r.previousElementSibling : r.previousElementSibling?.previousElementSibling;
      r.addEventListener("mousemove", (e) => {
        const b = host.getBoundingClientRect();
        col?.classList.add("on");
        showTip(host, tip, p.tip, e.clientX - b.left, e.clientY - b.top);
      });
      r.addEventListener("mouseleave", () => { col?.classList.remove("on"); hideTip(tip); });
    });
  };
  onResize(host, draw);
}

/* Lines with a crosshair. series are {key, name, color, pts: [[xIndex, v]]}. xs is the label list. */
function lines(host, series, xs, opt = {}) {
  const draw = () => {
    const { w, h, tip } = plotShell(host, opt.height || 260);
    const labelRoom = opt.endLabels ? Math.min(120, w * 0.22) : 8;
    const m = { l: 44, r: labelRoom, t: 12, b: 24 };
    const iw = w - m.l - m.r, ih = h - m.t - m.b;
    const all = series.flatMap((s) => s.pts.map((p) => p[1]));
    const max = niceMax(Math.max(...all, 0));
    const min = opt.zero === false ? Math.min(...all) : 0;
    const lo = opt.zero === false ? Math.max(0, Math.floor(min * 0.9)) : 0;
    const xv = (i) => m.l + (xs.length === 1 ? iw / 2 : (i / (xs.length - 1)) * iw);
    const yv = (v) => m.t + ih - ((v - lo) / (max - lo)) * ih;
    let s = `<svg width="${w}" height="${h}" role="img" aria-label="${esc(opt.label || "Line chart")}">`;
    for (let i = 0; i <= 4; i++) {
      const v = lo + ((max - lo) / 4) * i, y = yv(v);
      s += `<line class="${i ? "grid" : "base"}" x1="${m.l}" x2="${m.l + iw}" y1="${y}" y2="${y}"/>`;
      s += `<text x="${m.l - 8}" y="${y + 4}" text-anchor="end">${(opt.yfmt || compact)(v)}</text>`;
    }
    const every = Math.ceil(xs.length / Math.max(2, Math.floor(iw / (opt.labelWidth || 52))));
    xs.forEach((x, i) => {
      if (opt.tickAt ? opt.tickAt(i) : i % every === 0) s += `<text x="${xv(i)}" y="${h - 6}" text-anchor="middle">${esc(opt.xfmt ? opt.xfmt(x) : x)}</text>`;
    });
    const ends = [];
    series.forEach((se) => {
      const d = se.pts.map(([i, v], k) => `${k ? "L" : "M"}${xv(i).toFixed(1)},${yv(v).toFixed(1)}`).join("");
      s += `<path class="line" d="${d}" stroke="${se.color}" ${se.dim ? 'stroke-opacity=".35"' : ""}/>`;
      const lastP = se.pts[se.pts.length - 1];
      if (lastP) {
        s += `<circle class="dot" cx="${xv(lastP[0])}" cy="${yv(lastP[1])}" r="4" fill="${se.color}"/>`;
        ends.push({ y: yv(lastP[1]), x: xv(lastP[0]), name: se.name, color: se.color });
      }
    });
    if (opt.endLabels) {
      ends.sort((a, b) => a.y - b.y);
      for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 15) ends[i].y = ends[i - 1].y + 15;
      ends.forEach((e) => { s += `<text class="lab" x="${e.x + 9}" y="${e.y + 4}">${esc(e.name)}</text>`; });
    }
    s += `<line class="cross" x1="0" x2="0" y1="${m.t}" y2="${m.t + ih}" visibility="hidden"/>`;
    s += `<rect class="hit" x="${m.l - 6}" y="${m.t}" width="${iw + 12}" height="${ih}"/></svg>`;
    host.insertAdjacentHTML("beforeend", s);
    animateLineDraw(host);
    const svg = host.querySelector("svg"), cross = svg.querySelector(".cross"), hit = svg.querySelector(".hit");
    hit.addEventListener("mousemove", (e) => {
      const b = host.getBoundingClientRect();
      const px = e.clientX - b.left;
      const i = Math.max(0, Math.min(xs.length - 1, Math.round(((px - m.l) / iw) * (xs.length - 1))));
      cross.setAttribute("x1", xv(i)); cross.setAttribute("x2", xv(i)); cross.setAttribute("visibility", "visible");
      const rows = series.map((se) => ({ se, v: se.pts.find((p) => p[0] === i)?.[1] })).filter((r) => r.v != null).sort((a, b) => b.v - a.v);
      const head = `<b>${esc(opt.xfmtLong ? opt.xfmtLong(xs[i]) : xs[i])}</b>`;
      const body = rows.map((r) => `<div>${series.length > 1 ? `<span class="sw" style="background:${r.se.color}"></span>${esc(r.se.name)} ` : ""}${(opt.tfmt || fmt)(r.v)}</div>`).join("");
      showTip(host, tip, head + body, xv(i), e.clientY - b.top);
    });
    hit.addEventListener("mouseleave", () => { cross.setAttribute("visibility", "hidden"); hideTip(tip); });
  };
  onResize(host, draw);
}

/* Weekday by hour grid, one hue from paper to signal. */
function heatmap(host, cells, noun) {
  const grid = Array.from({ length: 7 }, () => Array(24).fill(0));
  cells.forEach(([w, hr, n]) => { if (grid[w]) grid[w][hr] = n; });
  const max = Math.max(...grid.flat(), 1);
  const min = Math.min(...grid.flat());
  const tip = document.createElement("div");
  tip.className = "tip";
  let s = `<div class="heat" role="img" aria-label="Volume by weekday and hour">`;
  const order = [1, 2, 3, 4, 5, 6, 0];
  order.forEach((w) => {
    s += `<span class="rl">${DAYS[w]}</span>`;
    for (let hr = 0; hr < 24; hr++) {
      const t = (grid[w][hr] - min) / Math.max(1, max - min);
      const pct = Math.round(6 + t * 94);
      s += `<span class="cell" data-w="${w}" data-h="${hr}" style="background:color-mix(in srgb, var(--signal) ${pct}%, var(--sheet))"></span>`;
    }
  });
  s += `<span></span>`;
  for (let hr = 0; hr < 24; hr++) s += `<span class="cl">${hr % 6 === 0 ? (hr === 0 ? "12a" : hr === 12 ? "12p" : hr < 12 ? hr + "a" : hr - 12 + "p") : ""}</span>`;
  s += `</div><div class="ramp"><span>Fewer</span><i></i><span>More</span></div>`;
  host.innerHTML = s;
  host.classList.add("plot");
  host.appendChild(tip);
  host.querySelectorAll(".cell").forEach((c) => {
    c.addEventListener("mousemove", (e) => {
      const w = +c.dataset.w, hr = +c.dataset.h, b = host.getBoundingClientRect();
      const span = `${hr % 12 || 12}${hr < 12 ? "am" : "pm"} to ${(hr + 1) % 12 || 12}${hr + 1 < 12 || hr + 1 === 24 ? "am" : "pm"}`;
      showTip(host, tip, `<b>${DAYS[w]} ${span}</b><div>${fmt(grid[w][hr])} ${noun}</div>`, e.clientX - b.left, e.clientY - b.top);
    });
    c.addEventListener("mouseleave", () => hideTip(tip));
  });
  return grid;
}

/* Ranked horizontal bars. items are {label, v, text, hl, delta}. */
function hbars(items, max) {
  max = max || Math.max(...items.map((i) => i.v), 1);
  return `<div class="bars">${items.map((i) => `
    <div class="bar">
      <span class="bar-label" title="${esc(i.label)}">${esc(i.label)}</span>
      <span class="bar-value">${i.text}${i.delta || ""}</span>
      <span class="bar-track"><span class="fill${i.hl ? " hl" : ""}${i.dim ? " dim" : ""}" style="width:${Math.max(0.5, (i.v / max) * 100)}%${i.color ? `;background:${i.color}` : ""}"></span></span>
    </div>`).join("")}</div>`;
}

/* ---------- pages */

function setNav(route) {
  document.querySelectorAll("nav a").forEach((a) => {
    const h = a.getAttribute("href");
    const on = (route === "home" && h === "#/") || (route === "city" && h.startsWith("#/city")) || (route === "method" && h === "#/method");
    if (on) a.setAttribute("aria-current", "page"); else a.removeAttribute("aria-current");
  });
}

function perK(n, pop) { return n == null ? null : (n / pop) * 1000; }

function renderHome() {
  setNav("home");
  const idx = state.index;
  const cities = idx.cities;
  let records = 0, datasets = 0;
  cities.forEach((c) => Object.values(c.streams).forEach((s) => { records += s.yearly.reduce((a, [, n]) => a + n, 0); }));
  Object.values(state.cities).forEach((c) => Object.values(c.streams).forEach((s) => { datasets += (s.sources || []).length; }));
  document.title = "City Safety";

  main.innerHTML = `
    <section class="hero">
      <h1>${cities.length} cities, one honest look at public safety</h1>
      <p class="lede">Fire and medical calls, police dispatches, reported crimes and 311 requests from ${cities.length} open data portals. Every count is rebuilt each week from the public records.</p>
      <p class="status"><span class="live"></span>Updated ${longDate(idx.generated)} from <b class="num">${compact(records)}</b> records since 2016, with ${idx.lfy} as the latest full year.</p>
    </section>

    <h2>Per resident, side by side</h2>
    <p class="section-lede">Raw totals mostly measure city size, so these charts divide each count by the 2020 Census population and show the rate per 1,000 residents.</p>
    <div class="controls"><div class="segmented" role="group" aria-label="Choose a measure">${ORDER.map((k) => `<button type="button" data-k="${k}" aria-pressed="${k === state.compare}">${STREAMS[k].short}</button>`).join("")}</div></div>
    <div class="charts">
      <figure class="chart" id="rank"></figure>
      <figure class="chart" id="trend"></figure>
    </div>

    <h2>How fast help arrives</h2>
    <p class="section-lede">Median minutes from the call to the first unit on scene for fire and medical calls in ${idx.lfy}. Each city measures the clock a little differently, so read small gaps with care.</p>
    <div class="charts"><figure class="chart" id="resp"></figure><figure class="chart" id="resp-note"></figure></div>

    <h2>The cities</h2>
    <p class="section-lede">Rates per 1,000 residents for ${idx.lfy}. Open a city for monthly trends, the busiest hours and the most common call types.</p>
    <div class="rows-head"><span>City</span>${ORDER.map((k) => `<span>${STREAMS[k].short}</span>`).join("")}<span></span></div>
    <ol class="rows">${cities.map((c) => `
      <li><a class="row" href="#/city/${c.slug}">
        <span class="name">${esc(c.name)}<small>${c.state}, ${fmt(c.population)} residents</small></span>
        ${ORDER.map((k) => {
          const s = c.streams[k];
          if (!s) return `<span class="cell na">Not published<small>${STREAMS[k].short}</small></span>`;
          const lf = latestFull(s);
          return `<span class="cell">${lf ? fmt1(perK(lf[1], c.population)) : "–"}<small>${STREAMS[k].short}${lf && lf[0] !== idx.lfy ? ` in ${lf[0]}` : ""}</small></span>`;
        }).join("")}
        <span class="chev" aria-hidden="true"></span>
      </a></li>`).join("")}
    </ol>`;

  main.querySelectorAll(".segmented button").forEach((b) => b.addEventListener("click", () => {
    state.compare = b.dataset.k;
    main.querySelectorAll(".segmented button").forEach((x) => x.setAttribute("aria-pressed", x === b));
    drawCompare();
  }));
  drawCompare();
  drawResp();
}

function drawCompare() {
  const k = state.compare, idx = state.index;
  const have = idx.cities.filter((c) => c.streams[k]);
  const missing = idx.cities.filter((c) => !c.streams[k]).map((c) => c.name);
  const rows = have.map((c) => {
    const lf = latestFull(c.streams[k]);
    return { c, year: lf?.[0], v: lf ? perK(lf[1], c.population) : 0, n: lf?.[1] };
  }).sort((a, b) => b.v - a.v);

  const rank = document.getElementById("rank");
  rank.innerHTML = `<figcaption><h3>${STREAMS[k].short} per 1,000 residents</h3><p>Latest full year for each city${missing.length ? `. Not published by ${missing.join(" or ")}` : ""}.</p></figcaption>
    ${hbars(rows.map((r) => ({ label: r.c.name + (r.year !== idx.lfy ? ` (${r.year})` : ""), v: r.v, text: `${fmt1(r.v)} <span class="muted">· ${compact(r.n)}</span>`, color: cityColor(r.c.slug) })))}
    ${tableHTML(["City", "Year", "Total", "Per 1,000"], rows.map((r) => [r.c.name, r.year, fmt(r.n), fmt1(r.v)]))}`;

  const years = [...new Set(have.flatMap((c) => fullYears(c.streams[k]).map(([y]) => y)))].sort();
  const series = have.map((c) => ({
    key: c.slug, name: c.name, color: cityColor(c.slug),
    pts: fullYears(c.streams[k]).map(([y, n]) => [years.indexOf(y), perK(n, c.population)]),
  }));
  const trend = document.getElementById("trend");
  trend.innerHTML = `<figcaption><h3>Rate per 1,000 residents by year</h3><p>Full calendar years only, so the current partial year is left out.</p></figcaption>
    <div class="legend">${series.map((s) => `<span><i style="background:${s.color}"></i>${esc(s.name)}</span>`).join("")}</div><div class="p"></div>
    ${tableHTML(["Year", ...series.map((s) => s.name)], years.map((y, i) => [y, ...series.map((s) => fmt1(s.pts.find((p) => p[0] === i)?.[1]))]))}`;
  lines(trend.querySelector(".p"), series, years, { endLabels: true, yfmt: (v) => fmt(v), tfmt: (v) => `${fmt1(v)} per 1,000`, label: "Rate per 1,000 residents by year" });
}

function drawResp() {
  const idx = state.index;
  const rows = idx.cities.filter((c) => c.streams.fire?.resp_median).map((c) => ({ c, s: c.streams.fire })).sort((a, b) => a.s.resp_median - b.s.resp_median);
  const el = document.getElementById("resp");
  if (!rows.length) { el.innerHTML = `<p class="empty">Response times are not available yet.</p>`; return; }
  el.innerHTML = `<figcaption><h3>Median minutes to first unit on scene</h3><p>Fire and medical calls. Shorter is faster.</p></figcaption>
    ${hbars(rows.map((r) => ({ label: r.c.name, v: r.s.resp_median, text: `${fmt1(r.s.resp_median)} min <span class="muted">· 90% within ${fmt1(r.s.resp_p90)}</span>`, color: cityColor(r.c.slug) })))}
    ${tableHTML(["City", "Year", "Median minutes", "90th percentile"], rows.map((r) => [r.c.name, r.s.resp_year, fmt1(r.s.resp_median), fmt1(r.s.resp_p90)]))}`;
  const missing = idx.cities.filter((c) => !c.streams.fire?.resp_median).map((c) => c.name);
  document.getElementById("resp-note").innerHTML = `<figcaption><h3>How each city starts the clock</h3></figcaption>
    <ul class="plain small">${rows.map((r) => `<li><b>${esc(r.c.name)}</b> measures ${esc((r.s.resp_def || "").toLowerCase())}.</li>`).join("")}
    ${missing.length ? `<li>${missing.join(" and ")} ${missing.length > 1 ? "do" : "does"} not publish unit arrival times in a form this site can use.</li>` : ""}</ul>`;
}

function renderCity(city) {
  setNav("city");
  const idx = state.index;
  const keys = ORDER.filter((k) => city.streams[k]);
  const lastDates = keys.map((k) => city.streams[k].last_date).filter(Boolean).sort();
  const absent = ORDER.filter((k) => !city.streams[k]).map((k) => STREAMS[k].what);
  document.title = `${city.name} | City Safety`;

  const figs = keys.map((k) => {
    const s = city.streams[k];
    const lf = latestFull(s);
    const prev = lf ? yearValue(s, lf[0] - 1) : null;
    const y = ytd(s);
    return `<div class="figure">
      <div class="k">${STREAMS[k].short}${lf ? ` in ${lf[0]}` : ""}</div>
      <div class="v">${lf ? compact(lf[1]) : "–"}</div>
      <div class="s">${lf ? `${fmt1(perK(lf[1], city.population))} per 1,000 residents` : ""}${prev ? `<br>${deltaHTML(change(lf[1], prev), lf[0] - 1)} vs ${lf[0] - 1}` : ""}${y ? `<br>${deltaHTML(y.p, "last year")} so far in ${y.year}, through ${MONTHS[y.through - 1]}` : ""}</div>
    </div>`;
  }).join("");

  main.innerHTML = `
    <p class="eyebrow"><a href="#/">Compare</a> / ${esc(city.name)}</p>
    <nav class="cities" aria-label="Cities">${idx.cities.map((c) => `<a href="#/city/${c.slug}" ${c.slug === city.slug ? 'aria-current="page"' : ""}>${esc(c.name)}</a>`).join("")}</nav>
    <section class="hero">
      <h1>${esc(city.name)}</h1>
      <p class="lede">${fmt(city.population)} residents at the 2020 Census. This page follows ${keys.map((k) => STREAMS[k].what).join(", ").replace(/, ([^,]*)$/, " and $1")} from the city open data portal.${absent.length ? ` The city does not publish ${absent.join(" or ")} as open data.` : ""}</p>
      <p class="status"><span class="live"></span>Newest record ${longDate(lastDates[lastDates.length - 1])}, rebuilt ${longDate(city.generated)}.</p>
    </section>
    <div class="figures">${figs}</div>
    ${keys.map((k) => streamSection(city, k)).join("")}`;

  keys.forEach((k) => drawStream(city, k));
  window.scrollTo(0, 0);
}

function streamSection(city, k) {
  const s = city.streams[k];
  const src = (s.sources || []);
  const srcText = src.length > 3
    ? `<a href="${esc(city.portal)}">${src.length} files on the city portal</a>`
    : src.map((x) => `<a href="${esc(x.url)}"><code>${esc(x.name)}</code></a>`).join(", ");
  return `
    <section id="s-${k}">
      <div class="stream-head"><h2>${esc(s.label)}</h2><span class="src">Source ${srcText}</span></div>
      ${s.note ? `<div class="note"><p>${esc(s.note)}</p></div>` : ""}
      ${s.stale ? `<p class="stale">The latest refresh of this source failed, so these numbers come from the previous build.</p>` : ""}
      <div class="charts">
        <figure class="chart" data-c="years"></figure>
        <figure class="chart" data-c="months"></figure>
        ${s.heat ? `<figure class="chart" data-c="heat"></figure>` : ""}
        ${s.top ? `<figure class="chart" data-c="top"></figure>` : ""}
        ${s.breakdown ? `<figure class="chart wide" data-c="breakdown"></figure>` : ""}
        ${s.resp ? `<figure class="chart" data-c="resp"></figure><figure class="chart" data-c="respyears"></figure>` : ""}
      </div>
    </section>`;
}

function drawStream(city, k) {
  const s = city.streams[k], sec = document.getElementById(`s-${k}`), noun = STREAMS[k].noun;
  const q = (c) => sec.querySelector(`[data-c="${c}"]`);

  const yr = q("years");
  const pts = s.yearly.map(([y, n], i) => {
    const prev = i > 0 ? s.yearly[i - 1][1] : null;
    const yoy = change(n, prev);
    const yoyText = yoy != null && isFinite(yoy) ? ` (${Math.round(yoy * 1000) / 10 > 0 ? "+" : ""}${(Math.round(yoy * 1000) / 10).toFixed(1)}%)` : "";
    return { label: String(y), v: n, partial: isPartial(y, s.last_date), yoy: isPartial(y, s.last_date) ? null : yoy,
      tip: `<b>${y}${isPartial(y, s.last_date) ? " so far" : ""}</b><div>${fmt(n)} ${noun}${yoyText}</div><div>${fmt1(perK(n, city.population))} per 1,000 residents</div>` };
  });
  yr.innerHTML = `<figcaption><h3>Every year</h3><p>Total ${noun} per calendar year. The percentage above each column is the change from the year before. A lighter column marks a year that is still in progress.</p></figcaption><div class="p"></div>
    ${tableHTML(["Year", "Total", "Per 1,000", "Change"], s.yearly.map(([y, n], i) => {
      const prev = i > 0 ? s.yearly[i - 1][1] : null;
      const ch = change(n, prev);
      const chText = ch != null && isFinite(ch) ? (Math.round(ch * 1000) / 10 > 0 ? "+" : "") + (Math.round(ch * 1000) / 10).toFixed(1) + "%" : "–";
      return [y + (isPartial(y, s.last_date) ? " (partial)" : ""), fmt(n), fmt1(perK(n, city.population)), chText];
    }))}`;
  columns(yr.querySelector(".p"), pts, { label: `${s.label} per year`, showYoY: true });

  const mo = q("months");
  const months = s.monthly.map(([m]) => m);
  const lastFull = (() => { const l = s.last_date || ""; const [y, m, d] = l.split("-").map(Number); return d >= new Date(y, m, 0).getDate() - 1 ? l.slice(0, 7) : null; })();
  const mpts = s.monthly.filter(([m]) => m < (s.last_date || "").slice(0, 7) || m === lastFull).map(([m, n]) => [months.indexOf(m), n]);
  mo.innerHTML = `<figcaption><h3>Month by month</h3><p>Monthly totals since ${months[0]?.slice(0, 4) || ""}, leaving out the current partial month.</p></figcaption><div class="p"></div>
    ${tableHTML(["Month", "Total"], s.monthly.map(([m, n]) => [m, fmt(n)]))}`;
  lines(mo.querySelector(".p"), [{ key: k, name: s.label, color: cssVar("--ink"), pts: mpts }], months, {
    xfmt: (m) => m.slice(0, 4), tickAt: (i) => months[i].endsWith("-01") && (+months[i].slice(0, 4)) % (months.length > 60 ? 2 : 1) === 0,
    xfmtLong: (m) => `${MONTHS[+m.slice(5) - 1]} ${m.slice(0, 4)}`, tfmt: (v) => `${fmt(v)} ${noun}`, label: `${s.label} per month`,
  });

  if (s.heat) {
    const h = q("heat");
    h.innerHTML = `<figcaption><h3>When ${noun} come in</h3><p>Every hour of the week across ${s.heat.year}. The palest cell is the quietest hour and the darkest is the busiest.</p></figcaption><div class="p"></div><div class="t"></div>`;
    const grid = heatmap(h.querySelector(".p"), s.heat.cells, noun);
    let best = [0, 0, -1];
    grid.forEach((row, w) => row.forEach((n, hr) => { if (n > best[2]) best = [w, hr, n]; }));
    h.querySelector(".t").innerHTML = `<p class="small muted" style="margin:10px 0 0">The busiest hour was ${DAYS[best[0]]} from ${best[1] % 12 || 12}${best[1] < 12 ? "am" : "pm"}, with ${fmt(best[2])} ${noun} across the year.</p>` +
      tableHTML(["Day", ...Array.from({ length: 24 }, (_, i) => String(i))], [1, 2, 3, 4, 5, 6, 0].map((w) => [DAYS[w], ...grid[w].map(fmt)]));
  }

  if (s.top) {
    const t = q("top");
    const items = s.top.items.slice(0, 10);
    t.innerHTML = `<figcaption><h3>Most common types in ${s.top.year}</h3><p>The ten largest categories, with the change from ${s.top.year - 1}.</p></figcaption>
      ${hbars(items.map(([label, n, prev], i) => ({ label: title(label), v: n, text: fmt(n), hl: i === 0, delta: prev ? " " + deltaHTML(change(n, prev), s.top.year - 1) : "" })))}
      ${tableHTML(["Type", String(s.top.year), String(s.top.year - 1)], items.map(([l, n, p]) => [title(l), fmt(n), p == null ? "–" : fmt(p)]))}`;
  }

  if (s.resp) {
    const r = s.resp, rp = q("resp");
    const medBin = Math.floor(r.median / 0.5) * 0.5;
    const hist = r.hist.map(([b, n]) => ({ label: String(b), v: n, hl: b === medBin, tip: `<b>${fmt1(b)} to ${fmt1(b + 0.5)} min</b><div>${fmt(n)} calls</div>` }));
    rp.innerHTML = `<figcaption><h3>Minutes until help arrived in ${r.year}</h3><p>${esc(r.def)}. Half of all calls were reached within ${fmt1(r.median)} minutes and nine in ten within ${fmt1(r.p90)}.</p></figcaption><div class="p"></div>`;
    columns(rp.querySelector(".p"), hist.map((p) => ({ ...p, label: +p.label % 5 === 0 ? `${p.label}m` : "" })), { label: "Response time distribution", allLabels: true, height: 200 });
    const ry = q("respyears");
    const byYear = (r.by_year || []).filter(([y]) => !isPartial(y, s.last_date));
    if (byYear.length > 1) {
      r.by_year = byYear;
      const ys = r.by_year.map(([y]) => y);
      ry.innerHTML = `<figcaption><h3>Median response by year</h3><p>The middle response time in each full year, in minutes.</p></figcaption><div class="p"></div>
        ${tableHTML(["Year", "Median", "90th percentile"], r.by_year.map(([y, m, p]) => [y, fmt1(m), fmt1(p)]))}`;
      lines(ry.querySelector(".p"), [{ key: "m", name: "Median", color: cssVar("--signal"), pts: r.by_year.map(([, m], i) => [i, m]) }], ys,
        { zero: false, yfmt: (v) => v.toFixed(1), tfmt: (v) => `${fmt1(v)} min median`, height: 200 });
    } else {
      ry.remove();
    }
  }

  if (s.breakdown) {
    const bd = q("breakdown");
    const BCOLORS = ["--c1", "--c2", "--c3", "--c4", "--c5", "--c6", "--c7"];
    const years = s.yearly.map(([y]) => y);
    const fullYrs = years.filter((y) => !isPartial(y, s.last_date));
    const series = s.breakdown.map((b, i) => ({
      key: b.cat, name: title(b.cat), color: cssVar(BCOLORS[i % BCOLORS.length]),
      pts: b.yearly.filter(([y]) => !isPartial(y, s.last_date)).map(([y, n]) => [fullYrs.indexOf(y), n]).filter(([i]) => i >= 0),
    })).filter((se) => se.pts.length > 0);
    if (series.length > 0) {
      const lfy = fullYrs[fullYrs.length - 1];
      const pop = city.population;
      bd.innerHTML = `<figcaption><h3>Breakdown by type</h3><p>Yearly totals for the six largest categories in ${lfy}, across full calendar years.</p></figcaption>
        <div class="legend">${series.map((se) => `<span><i style="background:${se.color}"></i>${esc(se.name)}</span>`).join("")}</div><div class="p"></div>
        ${tableHTML(["Year", ...series.map((se) => se.name + " (per 1K)")], fullYrs.map((y, i) => [y, ...series.map((se) => { const v = se.pts.find((p) => p[0] === i)?.[1]; return v != null ? fmt(v) + " (" + fmt1(perK(v, pop)) + ")" : "–"; })]))}`;
      lines(bd.querySelector(".p"), series, fullYrs, { endLabels: series.length <= 6, yfmt: compact, tfmt: (v) => `${fmt(v)} ${noun} (${fmt1(perK(v, pop))} per 1K)`, label: `${s.label} breakdown by type`, height: 300 });
    } else {
      bd.remove();
    }
  }
}

function title(s) {
  const str = String(s);
  if (str !== str.toUpperCase()) return str;
  return str.toLowerCase().replace(/\b([a-z])/g, (c) => c.toUpperCase()).replace(/\b(Ems|Dui|Atv|Tdd|Nypd|Dot|Dep|Hpd|Dsny|Ii|Iii)\b/g, (w) => w.toUpperCase());
}

function renderMethod() {
  setNav("method");
  document.title = "How it works | City Safety";
  const cities = state.index.cities.map((c) => state.cities[c.slug]).filter(Boolean);
  const rows = [];
  cities.forEach((c) => ORDER.forEach((k) => {
    const s = c.streams[k];
    if (!s) return;
    const yrs = s.yearly.map(([y]) => y);
    const src = (s.sources || []);
    rows.push(`<tr><td>${esc(c.name)}</td><td>${STREAMS[k].short}</td><td class="num">${yrs[0]} to ${longDate(s.last_date)}</td><td>${src.length > 3 ? `<a href="${esc(c.portal)}">${src.length} yearly files</a>` : src.map((x) => `<a href="${esc(x.url)}"><code>${esc(x.name)}</code></a>`).join(" ")}</td></tr>`);
  }));
  main.innerHTML = `
    <section class="hero"><h1>How it works</h1>
    <p class="lede">A scheduled GitHub Action pulls every source once a week, counts records by year, month, hour and type, and commits a few small JSON files. The page you are reading draws its charts from those files in the browser.</p></section>

    <h2>Where the numbers come from</h2>
    <p class="section-lede">Every dataset below is public. San Francisco, Seattle, Chicago and New York run Socrata portals, so the counting happens on their servers. San José publishes yearly CSV files, which the pipeline finds through the CKAN catalog and counts one file at a time.</p>
    <div class="table-wrap"><table class="plain"><thead><tr><th>City</th><th>Measure</th><th>Coverage</th><th>Dataset</th></tr></thead><tbody>${rows.join("")}</tbody></table></div>

    <h2>Reading the comparisons with care</h2>
    <ul class="plain">
      <li>Each city defines a call, a crime and a request in its own way. A higher rate can reflect broader reporting as easily as more incidents, so the rates work best for trends within a city.</li>
      <li>Crime counts use offense records where a city publishes them. San Francisco and Seattle list each offense separately, so one incident can appear more than once.</li>
      <li>New York fire and EMS combines FDNY fire incidents with EMS incidents. Fire unit responses to medical calls are dropped because EMS already counts those incidents.</li>
      <li>Chicago 311 leaves out calls marked as information only, since those are questions rather than service requests.</li>
      <li>Response times start the clock at different moments. San José and San Francisco start when the call is received, and New York starts when the incident is created. San Francisco uses the first unit dispatched, which is usually but not always the first to arrive.</li>
      <li>Rates per resident use the 2020 Census population for every year, so cities that grew or shrank since then will drift slightly.</li>
      <li>The newest few weeks of any dataset can grow as late records arrive, so the current month is left out of the monthly charts.</li>
    </ul>

    <h2>Updates</h2>
    <p>The data refresh runs every Sunday morning, and the site redeploys as soon as new files land. If one source fails, the site keeps its last good numbers for that source and says so on the city page.</p>`;
  window.scrollTo(0, 0);
}

/* ---------- router and theme */

async function route() {
  const h = location.hash.replace(/^#\/?/, "");
  try {
    if (!state.index) state.index = await getJSON("data/index.json");
    document.getElementById("updated").textContent = `Data rebuilt on ${longDate(state.index.generated)}.`;
    if (h.startsWith("city/")) {
      const slug = h.split("/")[1];
      renderCity(await loadCity(slug));
      updateSkyline(slug);
    } else if (h === "method") {
      await Promise.all(state.index.cities.map((c) => loadCity(c.slug)));
      renderMethod();
      updateSkyline(null);
    } else {
      await Promise.all(state.index.cities.map((c) => loadCity(c.slug)));
      renderHome();
      updateSkyline(null);
    }
    observeCharts();
  } catch (e) {
    main.innerHTML = `<p class="empty">The data could not be loaded. Please try again in a minute.</p>`;
    console.error(e);
  }
}

document.getElementById("theme").addEventListener("click", () => {
  const root = document.documentElement;
  const dark = root.dataset.theme ? root.dataset.theme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  root.dataset.theme = dark ? "light" : "dark";
  try { localStorage.setItem("theme", root.dataset.theme); } catch {}
  route();
});
window.addEventListener("hashchange", route);
route();
