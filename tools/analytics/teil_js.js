
const X = JSON.parse(document.getElementById('daten').textContent);
const fmt = (v, d = 1) => v == null || isNaN(v) ? '–' : new Intl.NumberFormat('de-DE', {minimumFractionDigits: d, maximumFractionDigits: d}).format(Math.abs(v) < 0.5 * 10 ** -d ? 0 : v);
const NS = 'http://www.w3.org/2000/svg';
const el = (tag, attrs = {}, parent) => { const e = document.createElementNS(NS, tag); for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v); if (parent) parent.appendChild(e); return e; };
const $ = id => document.getElementById(id);
const tip = $('tip');
const zeig = (ev, html) => { tip.innerHTML = html; tip.style.display = 'block'; const w = tip.offsetWidth, h = tip.offsetHeight; tip.style.left = Math.min(ev.clientX + 14, innerWidth - w - 8) + 'px'; tip.style.top = Math.min(ev.clientY + 14, innerHeight - h - 8) + 'px'; };
const weg = () => { tip.style.display = 'none'; };
const hover = (node, f) => { node.addEventListener('mousemove', ev => zeig(ev, f(ev))); node.addEventListener('mouseleave', weg); };
const nice = (lo, hi, n = 5) => { const step0 = (hi - lo) / n || 1, p = 10 ** Math.floor(Math.log10(step0)), s = [1, 2, 2.5, 5, 10].map(f => f * p).find(f => f >= step0); const a = Math.floor(lo / s) * s, b = Math.ceil(hi / s) * s; const t = []; for (let v = a; v <= b + s / 2; v += s) t.push(+v.toFixed(6)); return t; };
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const hx = s => { s = s.trim(); if (s.startsWith('#')) return [1, 3, 5].map(i => parseInt(s.slice(i, i + 2), 16)); const m = s.match(/\d+/g); return m ? m.slice(0, 3).map(Number) : [128, 128, 128]; };
const mischen = (a, b, t) => { const A = hx(a), B = hx(b); return '#' + A.map((v, i) => Math.round(v + (B[i] - v) * Math.max(0, Math.min(1, t))).toString(16).padStart(2, '0')).join(''); };
const rampe = (stops, t) => { t = Math.max(0, Math.min(1, t)) * (stops.length - 1); const i = Math.min(stops.length - 2, Math.floor(t)); return mischen(stops[i], stops[i + 1], t - i); };
const SEQ = () => [1, 2, 3, 4, 5, 6, 7].map(i => css('--seq-' + i));
const preisFarbe = v => { if (v == null) return css('--grid'); const t = Math.min(1, Math.abs(v) / 220) ** .85; return mischen(css('--div-mid'), css(v < 0 ? '--div-pos' : '--div-neg'), v < 0 ? Math.min(1, Math.abs(v) / 40) ** .6 : t); };
const segment = (id, werte, an, cb) => { const s = $(id); s.innerHTML = werte.map(([k, l]) => `<button data-k="${k}" class="${k == an ? 'an' : ''}">${l}</button>`).join('');
  s.querySelectorAll('button').forEach(b => b.onclick = () => { s.querySelectorAll('button').forEach(x => x.classList.toggle('an', x === b)); cb(b.dataset.k); }); };
const segKnopf = (id, cb) => { const s = $(id); s.querySelectorAll('button').forEach(b => b.onclick = () => { s.querySelectorAll('button').forEach(x => x.classList.toggle('an', x === b)); cb(b); }); };
const MONATE = ['Jan', 'Feb', 'Mär', 'Apr', 'Mai', 'Jun', 'Jul', 'Aug', 'Sep', 'Okt', 'Nov', 'Dez'];
$('stand').textContent = new Date(X.stand).toLocaleDateString('de-DE');
const jahrFarbe0 = 1;

function achsen(svg, {xT, yT, xLbl, yLbl, xFmt = v => fmt(v, 0), yFmt = v => fmt(v, 0), m = {l: 46, r: 16, t: 30, b: 38}, xTicks}) {
  const W = svg.viewBox.baseVal.width, H = svg.viewBox.baseVal.height;
  const x = v => m.l + (v - xT[0]) / (xT.at(-1) - xT[0]) * (W - m.l - m.r), y = v => H - m.b - (v - yT[0]) / (yT.at(-1) - yT[0]) * (H - m.t - m.b);
  yT.forEach(v => { el('line', {x1: m.l, x2: W - m.r, y1: y(v), y2: y(v), stroke: v === 0 ? 'var(--axis)' : 'var(--grid)', 'stroke-width': 1}, svg); el('text', {x: m.l - 8, y: y(v) + 4, 'text-anchor': 'end'}, svg).textContent = yFmt(v); });
  (xTicks || xT).forEach(v => el('text', {x: x(v), y: H - m.b + 16, 'text-anchor': 'middle'}, svg).textContent = xFmt(v));
  el('line', {x1: m.l, x2: W - m.r, y1: H - m.b, y2: H - m.b, stroke: 'var(--axis)'}, svg);
  if (xLbl) el('text', {x: W - m.r, y: H - 4, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = xLbl;
  if (yLbl) el('text', {x: 4, y: 12, class: 'lbl'}, svg).textContent = yLbl;
  return {x, y, W, H, m};
}
const linie = (pts) => pts.map((p, i) => p[1] == null ? '' : `${i && pts[i - 1][1] != null ? 'L' : 'M'}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join('');
function leinwand(cv) { const dpr = devicePixelRatio || 1, w = cv.clientWidth, h = cv.dataset.frei ? +cv.getAttribute('height') : Math.round(Math.min(+cv.dataset.h || +cv.getAttribute('height'), Math.max(260, w * 1.15), Math.max(420, Math.min(innerHeight * .76, 760)))); cv.dataset.h ||= cv.getAttribute('height'); cv.width = w * dpr; cv.height = h * dpr; cv.style.height = h + 'px'; const c = cv.getContext('2d'); c.setTransform(dpr, 0, 0, dpr, 0, 0); return {c, w, h}; }
const neuZeichnen = []; let rt; addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => neuZeichnen.forEach(f => f()), 150); });
// Jahresfarben: alt hell → neu dunkel (sequentiell)
const jahrFarbe = (j, liste) => rampe(SEQ().slice(1), (liste.indexOf(j)) / Math.max(1, liste.length - 1));

// ───────────── 3D-Werkstatt ─────────────
function szene3d(cv, {elevId, autoId, boden, kloetze, tipText, theta = -0.45, mitte, groesse, hoehenMax}) {
  const S = {theta, elev: +$(elevId).value * Math.PI / 180, auto: false, polys: []};
  let P;
  const proj = (x, y, z) => { const dx = x - mitte[0], dy = y - mitte[1], c = Math.cos(S.theta), s = Math.sin(S.theta);
    const xr = dx * c - dy * s, yr = dx * s + dy * c; return [P.X0 + P.k * xr, P.Y0 + P.k * (yr * Math.sin(S.elev) - z * Math.cos(S.elev)), yr]; };
  const zeichne = () => {
    const {c, w, h} = leinwand(cv); c.clearRect(0, 0, w, h);
    const R = groesse / 2; const k = Math.min(w / (2 * R * 1.02), (h * 0.92) / (2 * R * Math.sin(S.elev) + hoehenMax * Math.cos(S.elev)));
    P = {k, X0: w / 2, Y0: h * 0.04 + k * (R * Math.sin(S.elev) + hoehenMax * Math.cos(S.elev))};
    if (P.Y0 + k * R * Math.sin(S.elev) > h) P.Y0 = h - k * R * Math.sin(S.elev) - 4;
    boden(c, proj);
    const K = kloetze().map(b => ({...b, tiefe: proj(b.x + b.w / 2, b.y + b.d / 2, 0)[2]})).sort((a, b) => a.tiefe - b.tiefe);
    S.polys = [];
    const ct = Math.cos(S.theta), st = Math.sin(S.theta), rand = css('--surface');
    for (const b of K) {
      const ecken = [[b.x, b.y], [b.x + b.w, b.y], [b.x + b.w, b.y + b.d], [b.x, b.y + b.d]], nrm = [[0, -1], [1, 0], [0, 1], [-1, 0]];
      const unten = ecken.map(([x, y]) => proj(x, y, 0)), oben = ecken.map(([x, y]) => proj(x, y, b.h));
      const flaechen = [];
      for (let i = 0; i < 4; i++) { const [nx, ny] = nrm[i]; const nyr = nx * st + ny * ct, nxr = nx * ct - ny * st; if (nyr <= 0) continue;
        const j = (i + 1) % 4; flaechen.push({p: [unten[i], unten[j], oben[j], oben[i]], f: mischen(b.farbe, '#000000', 0.22 - 0.12 * nxr)}); }
      flaechen.push({p: oben, f: b.farbe});
      for (const fl of flaechen) { c.beginPath(); fl.p.forEach(([x, y], i) => i ? c.lineTo(x, y) : c.moveTo(x, y)); c.closePath(); c.fillStyle = fl.f; c.fill(); c.strokeStyle = rand; c.globalAlpha = .35; c.lineWidth = .5; c.stroke(); c.globalAlpha = 1; }
      S.polys.push({b, fl: flaechen.map(f => f.p)});
    }
  };
  const innen = (pt, poly) => { let r = false; for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) { const [xi, yi] = poly[i], [xj, yj] = poly[j]; if ((yi > pt[1]) !== (yj > pt[1]) && pt[0] < (xj - xi) * (pt[1] - yi) / (yj - yi) + xi) r = !r; } return r; };
  let zug = null;
  cv.addEventListener('pointerdown', ev => { zug = {x: ev.clientX, t: S.theta}; S.auto = false; });
  addEventListener('pointerup', () => zug = null);
  cv.addEventListener('pointermove', ev => {
    if (zug) { S.theta = zug.t + (ev.clientX - zug.x) * 0.008; zeichne(); weg(); return; }
    const r = cv.getBoundingClientRect(), pt = [ev.clientX - r.left, ev.clientY - r.top];
    for (let i = S.polys.length - 1; i >= 0; i--) if (S.polys[i].fl.some(p => innen(pt, p))) { zeig(ev, tipText(S.polys[i].b)); return; }
    weg(); });
  cv.addEventListener('pointerleave', weg);
  $(elevId).addEventListener('input', e => { S.elev = e.target.value * Math.PI / 180; zeichne(); });
  const lauf = () => { if (!S.auto) return; S.theta += 0.006; zeichne(); requestAnimationFrame(lauf); };
  $(autoId).onclick = () => { S.auto = !S.auto; $(autoId).textContent = S.auto ? 'Anhalten' : 'Drehen'; lauf(); };
  neuZeichnen.push(() => { if (cv.offsetParent) zeichne(); });
  return {zeichne, S, proj: (...a) => proj(...a)};
}
const pfadRinge = d => (d.match(/M[^M]+/g) || []).map(r => r.replace(/[MZ]/g, '').split('L').filter(Boolean).map(p => p.split(',').map(Number)));
function poly3d(c, proj, ringe, fill, stroke, lw = .6) { c.beginPath(); for (const r of ringe) r.forEach(([x, y], i) => { const [sx, sy] = proj(x, y, 0); i ? c.lineTo(sx, sy) : c.moveTo(sx, sy); }); c.closePath();
  if (fill) { c.fillStyle = fill; c.fill('evenodd'); } if (stroke) { c.strokeStyle = stroke; c.lineWidth = lw; c.stroke(); } }

