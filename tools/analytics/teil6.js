
const KR = X.kreise, KN = Object.keys(KR), V = X.vars;
const vName = v => V[v][0], vEinh = v => V[v][1];
const dez = v => { const e = vEinh(v); return /je 1\.000|je 10\.000|MW|log/.test(e) ? 1 : e === '0/1' ? 0 : 1; };
const LNAME = {EU27_2020: 'EU', DE: 'Deutschland', FR: 'Frankreich', IT: 'Italien', ES: 'Spanien', NL: 'Niederlande', PL: 'Polen', BE: 'Belgien', AT: 'Österreich', CZ: 'Tschechien', DK: 'Dänemark', SE: 'Schweden', FI: 'Finnland', PT: 'Portugal', EL: 'Griechenland', IE: 'Irland', NO: 'Norwegen'};
// Kleinste Quadrate mit Achsenabschnitt; Spalten = Arrays gleicher Länge
function olsJS(y, cols) {
  const n = y.length, p = cols.length + 1, Xr = i => [1, ...cols.map(c => c[i])];
  const A = Array.from({length: p}, () => Array(p).fill(0)), b = Array(p).fill(0);
  for (let i = 0; i < n; i++) { const r = Xr(i); for (let a = 0; a < p; a++) { b[a] += r[a] * y[i]; for (let c = 0; c < p; c++) A[a][c] += r[a] * r[c]; } }
  const M = A.map((r, i) => [...r, ...Array.from({length: p}, (_, j) => +(i === j))]);
  for (let c = 0; c < p; c++) { let m = c; for (let r = c + 1; r < p; r++) if (Math.abs(M[r][c]) > Math.abs(M[m][c])) m = r; [M[c], M[m]] = [M[m], M[c]]; const d = M[c][c] || 1e-12;
    for (let k = 0; k < 2 * p; k++) M[c][k] /= d; for (let r = 0; r < p; r++) if (r !== c) { const f = M[r][c]; for (let k = 0; k < 2 * p; k++) M[r][k] -= f * M[c][k]; } }
  const inv = M.map(r => r.slice(p)), beta = inv.map(r => r.reduce((s, v, j) => s + v * b[j], 0));
  const fit = Array.from({length: n}, (_, i) => Xr(i).reduce((s, v, j) => s + v * beta[j], 0)), res = y.map((v, i) => v - fit[i]);
  const ym = y.reduce((a, c) => a + c, 0) / n, sse = res.reduce((a, c) => a + c * c, 0), sst = y.reduce((a, c) => a + (c - ym) ** 2, 0), s2 = sse / Math.max(1, n - p);
  return {b: beta, se: inv.map((r, i) => Math.sqrt(Math.max(0, r[i] * s2))), r2: 1 - sse / sst, res, fit, n};
}
const mittelw = a => a.reduce((x, y) => x + y, 0) / a.length, sdv = a => { const m = mittelw(a); return Math.sqrt(a.reduce((x, y) => x + (y - m) ** 2, 0) / a.length); };
const divFarbe = z => mischen(css('--div-mid'), css(z >= 0 ? '--div-pos' : '--div-neg'), Math.min(1, Math.abs(z) / 2));
const optionen = (sel, liste, wahl) => { const g = {}; liste.forEach(v => (g[V[v][2]] ||= []).push(v));
  $(sel).innerHTML = Object.entries(g).map(([gr, vs]) => `<optgroup label="${gr}">${vs.map(v => `<option value="${v}" ${v === wahl ? 'selected' : ''}>${vName(v)}</option>`).join('')}</optgroup>`).join(''); };

// ── 67) Regressions-Werkstatt ──
(() => {
  const ALLE = Object.keys(V).filter(v => v !== 'ost'), KONTR = ['ost', 'eink', 'alo', 'alter', 'dichte', 'abi', 'akad', 'etq', 'eigen', 'industrie', 'ue65', 'bevent', 'ausl'];
  const st = {y: 'bev', x: 'eink', kon: new Set(), farbe: 'ost', wahl: null};
  optionen('rw-y', ALLE, st.y); optionen('rw-x', ALLE, st.x);
  const chips = () => { $('rw-kon').innerHTML = KONTR.filter(v => v !== st.x && v !== st.y).map(v => `<button class="chipk ${st.kon.has(v) ? 'an' : ''}" data-v="${v}">${vName(v).replace(' (ja = 1)', '')}</button>`).join('');
    $('rw-kon').querySelectorAll('button').forEach(b => b.onclick = () => { st.kon.has(b.dataset.v) ? st.kon.delete(b.dataset.v) : st.kon.add(b.dataset.v); chips(); rechne(); }); };
  const G = X.geo, karte = $('rw-karte'); karte.setAttribute('viewBox', `0 0 ${G.w} ${G.h}`);
  const pfade = {}; Object.entries(G.d).forEach(([n, d]) => { const p = el('path', {d, 'data-n': n}, karte); pfade[n] = p; p.addEventListener('click', () => waehle(n)); hover(p, () => KR[n] ? `<b>${KR[n].n}</b>` : ''); });
  el('path', {d: G.laender, fill: 'none', stroke: 'var(--text3)', 'stroke-width': .8, 'pointer-events': 'none'}, karte);
  let M = null;
  const waehle = n => { st.wahl = n; Object.values(pfade).forEach(p => p.classList.toggle('wahl', p.dataset.n === n)); zeichne(); kreisInfo(); };
  const kreisInfo = () => { const n = st.wahl; if (!n || !M) { $('rw-kreis').innerHTML = '<span class="hinweis3d">Punkt oder Kreis anklicken für Details.</span>'; return; } const k = KR[n], i = M.rows.indexOf(n);
    $('rw-kreis').innerHTML = `<b>${k.n}</b> (${k.l})<br>${vName(st.y)}: <b>${fmt(k[st.y], dez(st.y))}</b> ${vEinh(st.y)}<br>${vName(st.x)}: ${fmt(k[st.x], dez(st.x))} ${vEinh(st.x)}` + (i >= 0 ? `<br>Modell erwartet ${fmt(M.voll.fit[i], dez(st.y))} – ${M.voll.res[i] >= 0 ? 'mehr' : 'weniger'} als erwartet (${M.voll.res[i] >= 0 ? '+' : ''}${fmt(M.voll.res[i], dez(st.y))})` : '<br>fehlende Werte'); };
  const rechne = () => { const kon = [...st.kon].filter(v => v !== st.x && v !== st.y), rows = KN.filter(n => [st.y, st.x, ...kon].every(v => KR[n][v] != null));
    const y = rows.map(n => KR[n][st.y]), x = rows.map(n => KR[n][st.x]), C = kon.map(v => rows.map(n => KR[n][v]));
    const voll = olsJS(y, [x, ...C]); let px = x, py = y;
    if (kon.length) { const ry = olsJS(y, C).res, rx = olsJS(x, C).res, my = mittelw(y), mx = mittelw(x); py = ry.map(v => v + my); px = rx.map(v => v + mx); }
    const roh = olsJS(y, [x]);
    M = {rows, voll, px, py, kon, roh, sx: sdv(x), sy: sdv(y)}; zeichne(); ergebnis(); kreisInfo(); };
  const zeichne = () => { const svg = $('rw'); svg.innerHTML = ''; if (!M) return; const {rows, px, py, voll} = M;
    const A = achsen(svg, {xT: nice(Math.min(...px), Math.max(...px)), yT: nice(Math.min(...py), Math.max(...py)), xLbl: `${vName(st.x)} (${vEinh(st.x)})${M.kon.length ? ', bereinigt' : ''}`, yLbl: `${vName(st.y)} (${vEinh(st.y)})${M.kon.length ? ', bereinigt' : ''}`, xFmt: v => fmt(v, Math.abs(v) < 10 && v % 1 ? 1 : 0), yFmt: v => fmt(v, Math.abs(v) < 10 && v % 1 ? 1 : 0), m: {l: 50, r: 16, t: 26, b: 40}});
    const b = voll.b[1], mx = mittelw(px), my = mittelw(py), x0 = A.x(Math.min(...px)), x1v = Math.max(...px), x0v = Math.min(...px);
    el('line', {x1: A.x(x0v), y1: A.y(my + b * (x0v - mx)), x2: A.x(x1v), y2: A.y(my + b * (x1v - mx)), stroke: 'var(--text)', 'stroke-width': 2, 'stroke-dasharray': '6 4'}, svg);
    const sres = sdv(voll.res), farbe = i => st.farbe === 'ost' ? (KR[rows[i]].ost ? 'var(--s2)' : 'var(--s1)') : st.farbe === 'stadt' ? (KR[rows[i]].stadt ? 'var(--s2)' : 'var(--s1)') : divFarbe(voll.res[i] / sres);
    $('rw-leg').innerHTML = st.farbe === 'ost' ? '<span><i style="background:var(--s1);border-radius:50%"></i>West</span><span><i style="background:var(--s2);border-radius:50%"></i>Ost</span>' : st.farbe === 'stadt' ? '<span><i style="background:var(--s1);border-radius:50%"></i>Landkreis</span><span><i style="background:var(--s2);border-radius:50%"></i>Kreisfreie Stadt</span>' : '<span><i style="background:var(--div-neg);border-radius:50%"></i>weniger als erwartet</span><span><i style="background:var(--div-pos);border-radius:50%"></i>mehr als erwartet</span>';
    $('rw-leg').innerHTML += '<span><i class="linie" style="background:var(--text)"></i>Regressionsgerade</span>';
    rows.forEach((n, i) => { const c = el('circle', {cx: A.x(px[i]), cy: A.y(py[i]), r: n === st.wahl ? 7 : 4.2, fill: farbe(i), 'fill-opacity': .75, stroke: n === st.wahl ? 'var(--text)' : 'var(--surface)', 'stroke-width': n === st.wahl ? 2.5 : 1, style: 'cursor:pointer'}, svg);
      hover(c, () => `<b>${KR[n].n}</b><br>${vName(st.y)}: ${fmt(KR[n][st.y], dez(st.y))}<br>${vName(st.x)}: ${fmt(KR[n][st.x], dez(st.x))}`); c.addEventListener('click', () => waehle(n)); });
    const ex = rows.map((n, i) => [n, voll.res[i]]).sort((a, b2) => b2[1] - a[1]);
    [...ex.slice(0, 2), ...ex.slice(-2)].forEach(([n]) => { const i = rows.indexOf(n), xx = A.x(px[i]), rechts = xx > A.W - 140; el('text', {x: xx + (rechts ? -8 : 8), y: A.y(py[i]) + 4, 'text-anchor': rechts ? 'end' : 'start', class: 'lbl'}, svg).textContent = KR[n].n; });
    // Karte
    const z = {}; rows.forEach((n, i) => z[n] = voll.res[i] / sres);
    Object.entries(pfade).forEach(([n, p]) => p.setAttribute('fill', z[n] == null ? css('--grid') : divFarbe(z[n]))); };
  const ergebnis = () => { const {voll, roh, kon, sx, sy, rows} = M, b = voll.b[1], se = voll.se[1], beta = b * sx / sy, sig = Math.abs(b / se) > 1.96, ein = Math.abs(sx) > 0 ? (sx > 5 ? (sx > 50 ? 100 : 10) : 1) : 1;
    const tStr = Math.abs(b / se) > 3.3 ? 'sehr deutlich' : sig ? 'deutlich' : 'nicht klar von null zu unterscheiden';
    const eX = vEinh(st.x).startsWith('%') ? (ein === 1 ? 'Prozentpunkt' : 'Prozentpunkte') : vEinh(st.x), eY = vEinh(st.y).startsWith('%') ? 'Prozentpunkte' : vEinh(st.y);
    $('rw-erg').innerHTML = `Je <b>${fmt(ein, 0)} ${eX}</b> mehr ${vName(st.x)}: <b>${b * ein >= 0 ? '+' : ''}${fmt(b * ein, 2)} ${eY}</b> ${vName(st.y)}${kon.length ? ' (bereinigt)' : ''}<br>
      95-%-Bereich: ${fmt((b - 1.96 * se) * ein, 2)} bis ${fmt((b + 1.96 * se) * ein, 2)} · ${tStr}<br>
      Standardisiert: ${fmt(beta, 2)} · Modell erklärt <b>${fmt(voll.r2 * 100, 0)} %</b> · ${rows.length} Kreise${kon.length ? `<br>Ohne Kontrollen wäre es ${roh.b[1] * ein >= 0 ? '+' : ''}${fmt(roh.b[1] * ein, 2)} gewesen – ${Math.sign(roh.b[1]) !== Math.sign(b) ? '<b>Vorzeichen dreht sich!</b>' : Math.abs(b) < Math.abs(roh.b[1]) * .5 ? 'der Zusammenhang schrumpft deutlich' : Math.abs(b) > Math.abs(roh.b[1]) * 1.5 ? 'der Zusammenhang wird stärker' : 'ähnlich'}.` : ''}`;
    $('rw-befund').innerHTML = `Wähle, was erklärt werden soll und wodurch – die Regression rechnet sofort. Beispiele: Wo das Einkommen höher ist, fahren mehr E-Autos – mit <b>Siedlungsdichte</b> und <b>Eigentümerquote</b> sieht man, wie viel davon an Stadt und Eigenheim liegt. Oder: Wahlergebnis 2025 gegen Windleistung, Heizkosten oder Wärmepumpen. Ein Klick auf einen Punkt oder Kreis zeigt die Werte.`; };
  $('rw-y').onchange = e => { st.y = e.target.value; chips(); rechne(); }; $('rw-x').onchange = e => { st.x = e.target.value; chips(); rechne(); }; $('rw-farbe').onchange = e => { st.farbe = e.target.value; zeichne(); };
  chips(); rechne(); kreisInfo();
})();

// ── 68) 3D-Zusammenhang ──
(() => {
  const ALLE = Object.keys(V).filter(v => v !== 'ost'), st = {y: 'wp', x1: 'eink', x2: 'eigen', theta: -0.75, elev: 25 * Math.PI / 180, auto: false, ebene: true, stiel: true};
  optionen('d3-y', ALLE, st.y); optionen('d3-x1', ALLE, st.x1); optionen('d3-x2', ALLE, st.x2);
  const cv = $('d3'); let P = null, D3 = null;
  const vorbereiten = () => { const rows = KN.filter(n => [st.y, st.x1, st.x2].every(v => KR[n][v] != null)), q = (v, a) => { const s = rows.map(n => KR[n][v]).sort((x, y) => x - y); return s[Math.floor(a * (s.length - 1))]; };
    const rng = v => [q(v, .01), q(v, .99)], R = {y: rng(st.y), x1: rng(st.x1), x2: rng(st.x2)};
    const nrm = (v, k) => Math.max(0, Math.min(1, (KR[k][v] - R[v === st.y ? 'y' : v === st.x1 ? 'x1' : 'x2'][0]) / ((R[v === st.y ? 'y' : v === st.x1 ? 'x1' : 'x2'][1] - R[v === st.y ? 'y' : v === st.x1 ? 'x1' : 'x2'][0]) || 1)));
    const y = rows.map(n => KR[n][st.y]), m = olsJS(y, [rows.map(n => KR[n][st.x1]), rows.map(n => KR[n][st.x2])]);
    D3 = {rows, R, m, pk: rows.map((n, i) => ({n, x: nrm(st.x1, n) * 10, z: nrm(st.x2, n) * 10, h: Math.max(0, Math.min(1, (KR[n][st.y] - R.y[0]) / (R.y[1] - R.y[0]))) * 6, f: m.fit[i], ost: KR[n].ost}))};
    const sd = v => sdv(rows.map(n => KR[n][v])), b1 = m.b[1] * sd(st.x1) / sdv(y), b2 = m.b[2] * sd(st.x2) / sdv(y);
    $('d3-befund').innerHTML = `${vName(st.y)} erklärt durch ${vName(st.x1)} und ${vName(st.x2)}: Das Modell erklärt <b>${fmt(m.r2 * 100, 0)} %</b> der Unterschiede. Stärker wirkt <b>${Math.abs(b1) > Math.abs(b2) ? vName(st.x1) : vName(st.x2)}</b> (standardisiert ${fmt(b1, 2)} gegen ${fmt(b2, 2)}). Die Ebene kippt in Richtung des stärkeren Einflusses – drehen, um es zu sehen.`; };
  const hY = (x1v, x2v) => { const {m, R} = D3, v1 = R.x1[0] + x1v / 10 * (R.x1[1] - R.x1[0]), v2 = R.x2[0] + x2v / 10 * (R.x2[1] - R.x2[0]), y = m.b[0] + m.b[1] * v1 + m.b[2] * v2; return Math.max(-.5, Math.min(6.5, (y - R.y[0]) / (R.y[1] - R.y[0]) * 6)); };
  const zeichne = () => { const {c, w, h} = leinwand(cv); c.clearRect(0, 0, w, h); const k = Math.min(w / 17, h / 15), X0 = w / 2, Y0 = h * .62;
    const proj = (x, z, y) => { const dx = x - 5, dz = z - 5, ct = Math.cos(st.theta), s = Math.sin(st.theta), xr = dx * ct - dz * s, zr = dx * s + dz * ct; return [X0 + k * xr, Y0 + k * (zr * Math.sin(st.elev) - y * Math.cos(st.elev)), zr]; };
    P = proj; const lin = (a, b, f, lw = 1) => { c.beginPath(); c.moveTo(...proj(...a).slice(0, 2)); c.lineTo(...proj(...b).slice(0, 2)); c.strokeStyle = f; c.lineWidth = lw; c.stroke(); };
    // Boden und Achsen
    for (let i = 0; i <= 10; i += 2.5) { lin([i, 0, 0], [i, 10, 0], css('--grid')); lin([0, i, 0], [10, i, 0], css('--grid')); }
    lin([0, 0, 0], [0, 0, 6], css('--axis')); for (let i = 0; i <= 6; i += 1.5) lin([0, 0, i], [.3, 0, i], css('--axis'));
    c.fillStyle = css('--text2'); c.font = '12px system-ui'; c.textAlign = 'center';
    const txt = (s, p) => { const [x, y] = proj(...p); c.fillText(s, x, y); };
    txt(`${vName(st.x1)} →`, [5, -1.4, 0]); txt(`${vName(st.x2)} →`, [-1.6, 5, 0]); txt(vName(st.y), [0, 0, 6.8]);
    c.fillStyle = css('--text3'); c.font = '10.5px system-ui';
    [[0, 'x1'], [10, 'x1']].forEach(([v]) => txt(fmt(D3.R.x1[v ? 1 : 0], 0), [v, -.6, 0])); [[0], [10]].forEach(([v]) => txt(fmt(D3.R.x2[v ? 1 : 0], 0), [-.7, v, 0])); [0, 6].forEach(v => txt(fmt(D3.R.y[v ? 1 : 0], 1), [-.5, -.5, v]));
    // Ebene als Gitter (hinten nach vorn)
    if (st.ebene) { const zellen = []; for (let i = 0; i < 10; i += 1.25) for (let j = 0; j < 10; j += 1.25) zellen.push([i, j, proj(i + .6, j + .6, 0)[2]]); zellen.sort((a, b) => a[2] - b[2]);
      zellen.forEach(([i, j]) => { const e = [[i, j], [i + 1.25, j], [i + 1.25, j + 1.25], [i, j + 1.25]].map(([a, b]) => proj(a, b, hY(a, b))); c.beginPath(); e.forEach(([x, y], q) => q ? c.lineTo(x, y) : c.moveTo(x, y)); c.closePath();
        c.fillStyle = css('--s3'); c.globalAlpha = .13; c.fill(); c.globalAlpha = .45; c.strokeStyle = css('--s3'); c.lineWidth = .8; c.stroke(); c.globalAlpha = 1; }); }
    // Punkte
    const pk = D3.pk.map(p => ({...p, s: proj(p.x, p.z, p.h)})).sort((a, b) => a.s[2] - b.s[2]); D3.proj = pk;
    pk.forEach(p => { if (st.stiel && st.ebene) { const e = proj(p.x, p.z, hY(p.x, p.z)); c.beginPath(); c.moveTo(p.s[0], p.s[1]); c.lineTo(e[0], e[1]); c.strokeStyle = p.h > hY(p.x, p.z) ? css('--div-pos') : css('--div-neg'); c.globalAlpha = .5; c.lineWidth = 1; c.stroke(); c.globalAlpha = 1; }
      c.beginPath(); c.arc(p.s[0], p.s[1], 4.2, 0, 6.3); c.fillStyle = p.ost ? css('--s2') : css('--s1'); c.fill(); c.strokeStyle = css('--surface'); c.lineWidth = 1; c.stroke(); }); };
  let zug = null;
  cv.addEventListener('pointerdown', ev => { zug = {x: ev.clientX, t: st.theta}; st.auto = false; $('d3-auto').textContent = 'Drehen'; });
  addEventListener('pointerup', () => zug = null);
  cv.addEventListener('pointermove', ev => { if (zug) { st.theta = zug.t + (ev.clientX - zug.x) * .008; zeichne(); weg(); return; }
    const r = cv.getBoundingClientRect(), mx = ev.clientX - r.left, my = ev.clientY - r.top; let best = null, bd = 9;
    (D3.proj || []).forEach(p => { const d = Math.hypot(p.s[0] - mx, p.s[1] - my); if (d < bd) { bd = d; best = p; } });
    if (best) { const k = KR[best.n]; zeig(ev, `<b>${k.n}</b><br>${vName(st.y)}: ${fmt(k[st.y], dez(st.y))}<br>${vName(st.x1)}: ${fmt(k[st.x1], dez(st.x1))}<br>${vName(st.x2)}: ${fmt(k[st.x2], dez(st.x2))}<br>Modell: ${fmt(best.f, dez(st.y))}`); } else weg(); });
  cv.addEventListener('pointerleave', weg);
  $('d3-elev').oninput = e => { st.elev = e.target.value * Math.PI / 180; zeichne(); };
  const lauf = () => { if (!st.auto) return; st.theta += .006; zeichne(); requestAnimationFrame(lauf); };
  $('d3-auto').onclick = () => { st.auto = !st.auto; $('d3-auto').textContent = st.auto ? 'Anhalten' : 'Drehen'; lauf(); };
  $('d3-ebene').onchange = e => { st.ebene = e.target.checked; zeichne(); }; $('d3-stiel').onchange = e => { st.stiel = e.target.checked; zeichne(); };
  ['y', 'x1', 'x2'].forEach(k => $('d3-' + k).onchange = e => { st[k] = e.target.value; vorbereiten(); zeichne(); });
  neuZeichnen.push(zeichne); vorbereiten(); zeichne();
})();

// ── 69) Spezifikationskurve ──
(() => {
  const S = X.spez, svg = $('sk'), KON = S.kontrollen;
  const zeichne = p => { svg.innerHTML = ''; const E = S.erg[p], n = E.length, ml = 120, W = 1180, top = 20, hoch = 230, x = i => ml + (i + .5) / n * (W - ml - 10);
    const lo = Math.min(...E.map(e => e.lo), -0.05), hi = Math.max(...E.map(e => e.hi), 0.05), yT = nice(lo, hi, 5), y = v => top + hoch - (v - yT[0]) / (yT.at(-1) - yT[0]) * hoch;
    yT.forEach(v => { el('line', {x1: ml, x2: W - 10, y1: y(v), y2: y(v), stroke: v === 0 ? 'var(--text3)' : 'var(--grid)', 'stroke-width': v === 0 ? 1.5 : 1}, svg); el('text', {x: ml - 8, y: y(v) + 4, 'text-anchor': 'end'}, svg).textContent = fmt(v, 2); });
    el('text', {x: 4, y: 12, class: 'lbl'}, svg).textContent = 'Effekt der Windleistung (standardisiert)';
    E.forEach((e, i) => { const sig = e.lo > 0 || e.hi < 0, f = sig ? (e.b > 0 ? 'var(--s1)' : 'var(--s2)') : 'var(--ref)';
      el('line', {x1: x(i), x2: x(i), y1: y(e.lo), y2: y(e.hi), stroke: f, 'stroke-width': 2, opacity: .55}, svg);
      const c = el('circle', {cx: x(i), cy: y(e.b), r: 3.4, fill: f}, svg);
      hover(c, () => `<b>Modell ${i + 1} von ${n}</b><br>Effekt ${fmt(e.b, 3)} (${fmt(e.lo, 3)} bis ${fmt(e.hi, 3)})<br>Kontrollen: ${e.k.length ? e.k.map(k => KON.find(q => q[0] === k)[1]).join(', ') : 'keine'}<br>R² ${fmt(e.r2, 2)}`);
      KON.forEach(([k], j) => { if (e.k.includes(k)) el('rect', {x: x(i) - 3.2, y: top + hoch + 34 + j * 18, width: 6.4, height: 12, rx: 1.5, fill: f}, svg); }); });
    KON.forEach(([k, l], j) => el('text', {x: ml - 8, y: top + hoch + 44 + j * 18, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = l);
    el('text', {x: ml - 8, y: top + hoch + 24, 'text-anchor': 'end', class: 'lbl-b'}, svg).textContent = 'Kontrolle drin:';
    const pos = E.filter(e => e.lo > 0).length, neg = E.filter(e => e.hi < 0).length, nix = n - pos - neg, partei = p === 'afd' ? 'AfD' : 'Grünen';
    $('sk-befund').innerHTML = `${ikonSvg('wind', 18, {marker: true})} Ob Kreise mit mehr Windleistung mehr ${partei} wählen, hängt an der Modellwahl: In <b>${pos}</b> von 128 Modellen ist der Zusammenhang klar positiv, in <b>${neg}</b> klar negativ, in <b>${nix}</b> nicht von null zu unterscheiden. Die Effekte reichen von ${fmt(E[0].b, 2)} bis ${fmt(E.at(-1).b, 2)} Standardabweichungen – ${Math.max(pos, neg) > 100 ? 'ziemlich robust.' : (pos === 0 || neg === 0) ? `Die Richtung ist eindeutig – in keinem Modell klar ${pos === 0 ? 'positiv' : 'negativ'} –, ob der Zusammenhang aber messbar ist, hängt an den Kontrollen. Wer nur ein Modell zeigt, kann sich die Botschaft aussuchen.` : 'also kein robuster Befund. Wer nur ein Modell zeigt, kann sich das Ergebnis aussuchen.'}`; };
  segKnopf('sk-partei', b => zeichne(b.dataset.p)); zeichne('afd');
})();

// ── 70) Gemeinden innerhalb des Kreises ──
(() => {
  const G = X.gemeinden, P = [['afd', 'AfD'], ['gruene', 'Grüne'], ['union', 'CDU/CSU'], ['bsw', 'BSW'], ['wbtlg', 'Wahlbeteiligung']];
  const zeichne = p => { const E = G.erg[p], S = E.stufen, name = P.find(q => q[0] === p)[1];
    for (const [id, k, lbl] of [['gv1', 'roh', `${name} in % (Mittel der Gemeinden)`], ['gv2', 'inner', 'Prozentpunkte über/unter dem Kreismittel']]) { const svg = $(id); svg.innerHTML = '';
      const vs = S.map(s => s[k]), yT = k === 'roh' ? nice(0, Math.max(...vs)) : nice(Math.min(0, ...vs, -1), Math.max(0, ...vs, 1));
      const A = achsen(svg, {xT: [-0.5, S.length - .5], xTicks: S.map((_, i) => i), xFmt: i => S[i].l, yT, yFmt: v => fmt(v, Math.abs(yT.at(-1) - yT[0]) < 5 ? 1 : 0), xLbl: 'Windleistung, MW je 10 km²', yLbl: lbl, m: {l: 44, r: 10, t: 26, b: 40}});
      const bw = (A.x(1) - A.x(0)) * .6;
      S.forEach((s, i) => { const v = s[k], r = el('rect', {x: A.x(i) - bw / 2, y: A.y(Math.max(0, v)), width: bw, height: Math.max(1, Math.abs(A.y(0) - A.y(v))), rx: 4, fill: k === 'roh' ? 'var(--s1)' : v >= 0 ? 'var(--div-pos)' : 'var(--div-neg)'}, svg);
        hover(r, () => `<b>${s.l} MW je 10 km²</b><br>${fmt(s.n, 0)} Gemeinden<br>${k === 'roh' ? `${name}: ${fmt(v, 1)} %` : `${v >= 0 ? '+' : ''}${fmt(v, 2)} Punkte zum Kreismittel`}`);
        el('text', {x: A.x(i), y: v >= 0 ? A.y(v) - 5 : A.y(v) + 14, 'text-anchor': 'middle', class: 'lbl'}, svg).textContent = `${k === 'inner' && v > 0 ? '+' : ''}${fmt(v, 1)}`;
        if (k === 'roh') { const g = el('g', {transform: `translate(${A.x(i) - 8},${A.y(v) - 34})`}, svg); g.innerHTML = i ? ikonSvg('wind', 16, {marker: true}) : ''; } }); }
    const sig = Math.abs(E.hat / E.hat_se) > 1.96;
    $('gv-befund').innerHTML = `${name}: Vergleicht man nur Gemeinden <b>im selben Kreis</b>, liegt das Ergebnis in Gemeinden mit Windrädern um <b>${E.hat >= 0 ? '+' : ''}${fmt(E.hat, 2)} Punkte</b> anders als in Gemeinden ohne (± ${fmt(1.96 * E.hat_se, 2)}) – ${sig ? 'ein kleiner, aber messbarer Unterschied' : 'nicht von null zu unterscheiden'}. Roh, ohne diesen Vergleich, wären es ${E.roh_hat >= 0 ? '+' : ''}${fmt(E.roh_hat, 1)} Punkte. Je 10 MW mehr auf 10 km²: ${E.je10 >= 0 ? '+' : ''}${fmt(E.je10, 2)} Punkte.`;
    $('gv-wie').textContent = `${fmt(G.n, 0)} Gemeinden, davon ${fmt(G.mit_wind, 0)} mit Windrädern. Zweitstimmen der Bundestagswahl 2025 aus den Wahlbezirksergebnissen der Bundeswahlleiterin, je Gemeinde zusammengezählt (Briefwahl von Verbands- und Samtgemeinden anteilig verteilt). Windleistung: Marktstammdatenregister. Bereinigt: Abweichung vom Mittel des eigenen Kreises, zusätzlich um Siedlungsdichte bereinigt – so vergleicht man Nachbarn mit Nachbarn statt Ostfriesland mit Oberbayern.`; };
  segment('gv-partei', P, 'afd', zeichne); zeichne('afd');
})();

// ── 71) Lorenz-Kurve ──
(() => {
  const L = X.lorenz, svg = $('lo');
  const A = achsen(svg, {xT: [0, 25, 50, 75, 100], yT: [0, 25, 50, 75, 100], xFmt: v => `${v} %`, yFmt: v => `${v} %`, xLbl: 'Anteil der Bevölkerung (Kreise mit wenig Wind zuerst)', yLbl: 'Anteil der Windleistung', m: {l: 44, r: 14, t: 24, b: 38}});
  el('line', {x1: A.x(0), y1: A.y(0), x2: A.x(100), y2: A.y(100), stroke: 'var(--ref)', 'stroke-dasharray': '5 4'}, svg);
  el('text', {x: A.x(52), y: A.y(56), class: 'lbl', transform: `rotate(-33 ${A.x(52)} ${A.y(56)})`}, svg).textContent = 'gleich verteilt';
  const pts = L.x.map((x, i) => [A.x(x), A.y(L.y[i])]);
  el('path', {d: `M${A.x(0)},${A.y(0)}` + pts.map(p => `L${p[0]},${p[1]}`).join('') + `L${A.x(100)},${A.y(0)}Z`, fill: 'var(--q-wind)', 'fill-opacity': .12}, svg);
  el('path', {d: linie([[A.x(0), A.y(0)], ...pts]), fill: 'none', stroke: 'var(--q-wind)', 'stroke-width': 2.5}, svg);
  const s2 = $('lo2'), Ld = L.laender, max = Math.max(...Ld.map(l => l[1])), ml = 150, zh = 19;
  s2.setAttribute('viewBox', `0 0 560 ${Ld.length * zh + 30}`);
  el('text', {x: 4, y: 12, class: 'lbl'}, s2).textContent = 'Windleistung je Einwohner, kW';
  Ld.forEach(([l, v], i) => { const y = 22 + i * zh; el('text', {x: ml - 8, y: y + 12, 'text-anchor': 'end', class: 'lbl'}, s2).textContent = l;
    const r = el('rect', {x: ml, y: y + 2, width: v / max * (560 - ml - 60), height: zh - 5, rx: 3, fill: 'var(--q-wind)'}, s2); hover(r, () => `<b>${l}</b><br>${fmt(v, 2)} kW Windleistung je Einwohner`);
    el('text', {x: ml + v / max * (560 - ml - 60) + 6, y: y + 13, class: 'lbl'}, s2).textContent = fmt(v, 2); });
  $('lo-befund').innerHTML = `${ikonSvg('wind', 18, {marker: true})} Ein Zehntel der Kreise mit nur <b>${fmt(L.top10_bev, 0)} %</b> der Einwohner trägt <b>${fmt(L.top10_wind, 0)} %</b> der Windleistung (Gini ${fmt(L.gini, 2)}). Spitzenreiter ist <b>${Ld[0][0]}</b> mit ${fmt(Ld[0][1], 1)} kW je Einwohner – in den Stadtstaaten und im Süden ist es ein Bruchteil. Politisch heißt das: Die Last der Anlagen und der Nutzen des Stroms liegen oft an verschiedenen Orten.`;
})();

// ── 72) Ost und West ──
(() => {
  const svg = $('ow'), L = ['afd', 'gruene', 'wbtlg', 'eink', 'alo', 'alter', 'bevent', 'etq', 'eigen', 'industrie', 'solar', 'wind', 'wp', 'fw', 'gas', 'bev', 'heizlast'];
  const ml = 210, W = 560, zh = 30, x = z => ml + (z + 2) / 4 * (W - ml - 20);
  svg.setAttribute('viewBox', `0 0 560 ${L.length * zh + 40}`);
  [-2, -1, 0, 1, 2].forEach(z => { el('line', {x1: x(z), x2: x(z), y1: 18, y2: L.length * zh + 18, stroke: z === 0 ? 'var(--axis)' : 'var(--grid)'}, svg); el('text', {x: x(z), y: L.length * zh + 34, 'text-anchor': 'middle'}, svg).textContent = z === 0 ? 'Mittel' : `${z > 0 ? '+' : ''}${z} SD`; });
  const groesste = [];
  L.forEach((v, i) => { const alle = KN.map(n => KR[n][v]).filter(q => q != null), m = mittelw(alle), s = sdv(alle);
    const w = mittelw(KN.filter(n => !KR[n].ost && KR[n][v] != null).map(n => KR[n][v])), o = mittelw(KN.filter(n => KR[n].ost && KR[n][v] != null).map(n => KR[n][v]));
    const zw = (w - m) / s, zo = (o - m) / s, y = 24 + i * zh; groesste.push([v, Math.abs(zo - zw), o, w]);
    el('text', {x: ml - 10, y: y + 4, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = vName(v).replace(' (Schätzung)', '');
    el('line', {x1: x(Math.max(-2, Math.min(2, zw))), x2: x(Math.max(-2, Math.min(2, zo))), y1: y, y2: y, stroke: 'var(--ref)', 'stroke-width': 3}, svg);
    for (const [z, f, n, val] of [[zw, '--s1', 'West', w], [zo, '--s2', 'Ost', o]]) { const c = el('circle', {cx: x(Math.max(-2, Math.min(2, z))), cy: y, r: 6.5, fill: `var(${f})`, stroke: 'var(--surface)', 'stroke-width': 2}, svg);
      hover(c, () => `<b>${vName(v)} – ${n}</b><br>${fmt(val, dez(v))} ${vEinh(v)} (Mittel der Kreise)<br>Ost ${fmt(o, dez(v))} · West ${fmt(w, dez(v))}`); } });
  groesste.sort((a, b) => b[1] - a[1]);
  $('ow-befund').innerHTML = `Die größten Unterschiede: <b>${groesste.slice(0, 3).map(g => vName(g[0])).join(', ')}</b>. Beim Heizen ist Fernwärme im Osten weit verbreitet. Ost-Kreise haben im Mittel ${fmt(groesste.find(g => g[0] === 'wind')[2], 0)} MW Windleistung je 100 km², West-Kreise ${fmt(groesste.find(g => g[0] === 'wind')[3], 0)}.`;
})();

// ── 73) Importe nach Freiheitsstatus ──
(() => {
  const F = X.frei, svg = $('fr'), ART = [['G3000', 'Erdgas'], ['O4100_TOT', 'Rohöl'], ['C0100', 'Steinkohle']], ST = [['F', '--s3'], ['PF', '--s4'], ['NF', '--s8'], ['?', '--ref'], ['ohne', '--grid']];
  const zeichne = a => { svg.innerHTML = ''; const d = F[a], J = d.jahre;
    const A = achsen(svg, {xT: [-0.5, J.length - .5], xTicks: J.map((_, i) => i).filter(i => (J.length - 1 - i) % 2 === 0), xFmt: i => J[i], yT: [0, 25, 50, 75, 100], yFmt: v => `${v} %`, m: {l: 40, r: 10, t: 14, b: 30}});
    const bw = (A.x(1) - A.x(0)) * .8;
    J.forEach((j, i) => { let s = 0; ST.forEach(([k, f]) => { const v = d[k][i] || 0; if (v <= 0) return; const r = el('rect', {x: A.x(i) - bw / 2, y: A.y(s + v), width: bw, height: A.y(s) - A.y(s + v), fill: `var(${f})`, stroke: 'var(--surface)', 'stroke-width': .6}, svg); s += v;
      hover(r, () => `<b>${ART.find(q => q[0] === a)[1]} ${j}</b><br>frei: ${fmt(d.F[i], 0)} %<br>teilweise frei: ${fmt(d.PF[i], 0)} %<br>nicht frei: ${fmt(d.NF[i], 0)} %<br>nicht ausgewiesen: ${fmt(d.ohne[i], 0)} %`); }); });
    const i0 = d.NF.indexOf(Math.max(...d.NF.filter(v => v != null))), l = J.length - 1, nm = ART.find(q => q[0] === a)[1];
    $('fr-befund').innerHTML = `${ikonSvg(a === 'G3000' ? 'gas' : a === 'C0100' ? 'stein' : 'oel', 18, {marker: true})} ${nm}: ${J[i0]} stammten <b>${fmt(d.NF[i0], 0)} %</b> der Importe aus nicht freien Staaten, ${J[l]} <b>${fmt(d.NF[l], 0)} %</b>.${a === 'O4100_TOT' ? ' Beim Öl bleibt die Abhängigkeit hoch – Kasachstan, Libyen und der Irak ersetzen Russland zum Teil.' : ''}`; };
  segment('fr-art', ART, 'O4100_TOT', zeichne); zeichne('O4100_TOT');
})();

// ── 74) Industrie und Gaspreis ──
(() => {
  const I = X.industrie, M = I.monate, R = [['C', 'Industrie insgesamt', '--text'], ['C20', 'Chemie', '--s1'], ['C24', 'Metall', '--s2'], ['C17', 'Papier', '--s3'], ['C23', 'Glas, Keramik, Zement', '--s7']];
  $('in-leg').innerHTML = R.map(([, n, f]) => `<span><i class="linie" style="background:var(${f})"></i>${n}</span>`).join('');
  const s1 = $('in1'), alle = R.flatMap(([k]) => I.reihen[k].filter(v => v != null));
  const xt = M.map((m, i) => m.endsWith('-01') && +m.slice(0, 4) % 2 === 0 ? i : null).filter(i => i != null);
  const A = achsen(s1, {xT: [0, M.length - 1], xTicks: xt, xFmt: i => M[i].slice(0, 4), yT: nice(Math.min(...alle), Math.max(...alle)), yLbl: 'Produktion, 2019 = 100', m: {l: 40, r: 70, t: 24, b: 26}});
  R.forEach(([k, n, f]) => { const r = I.reihen[k]; el('path', {d: linie(r.map((v, i) => [A.x(i), v == null ? null : A.y(v)])), fill: 'none', stroke: `var(${f})`, 'stroke-width': k === 'C' ? 2.6 : 1.6}, s1);
    const li = r.length - 1 - [...r].reverse().findIndex(v => v != null); el('text', {x: A.x(li) + 5, y: A.y(r[li]) + 4, class: k === 'C' ? 'lbl-b' : 'lbl'}, s1).textContent = fmt(r[li], 0); });
  const s2 = $('in2'), B = achsen(s2, {xT: [0, M.length - 1], xTicks: xt, xFmt: i => M[i].slice(0, 4), yT: nice(0, Math.max(...I.gas.filter(v => v != null))), yLbl: 'Gaspreis €/MWh', m: {l: 40, r: 70, t: 20, b: 24}});
  const g0 = I.gas.findIndex(v => v != null); el('path', {d: `M${B.x(g0)},${B.y(0)}` + I.gas.map((v, i) => i < g0 ? '' : `L${B.x(i)},${B.y(v || 0)}`).join('') + `L${B.x(M.length - 1)},${B.y(0)}Z`, fill: 'var(--q-gas)', 'fill-opacity': .35, stroke: 'var(--q-gas)', 'stroke-width': 1.5}, s2);
  for (const svg of [s1, s2]) { const AA = svg === s1 ? A : B, fl = el('line', {y1: AA.m.t, y2: AA.H - AA.m.b, stroke: 'var(--axis)', opacity: 0}, svg), r = el('rect', {x: AA.m.l, y: AA.m.t, width: AA.W - AA.m.l - AA.m.r, height: AA.H - AA.m.t - AA.m.b, fill: 'transparent'}, svg);
    r.addEventListener('mousemove', ev => { const b = svg.getBoundingClientRect(), i = Math.max(0, Math.min(M.length - 1, Math.round(((ev.clientX - b.left) / b.width * 560 - AA.m.l) / (560 - AA.m.l - AA.m.r) * (M.length - 1)))); fl.setAttribute('x1', AA.x(i)); fl.setAttribute('x2', AA.x(i)); fl.setAttribute('opacity', 1);
      zeig(ev, `<b>${MONATE[+M[i].slice(5) - 1]} ${M[i].slice(0, 4)}</b><br>` + R.map(([k, n]) => `${n}: ${fmt(I.reihen[k][i], 0)}`).join('<br>') + `<br>Gas: ${fmt(I.gas[i], 0)} €/MWh`); });
    r.addEventListener('mouseleave', () => { fl.setAttribute('opacity', 0); weg(); }); }
  const l = k => I.reihen[k].filter(v => v != null).at(-1), ei = ['C20', 'C24', 'C17', 'C23'].map(l), m = mittelw(ei);
  $('in-befund').innerHTML = `${ikonSvg('gas', 18, {marker: true})} Die energieintensiven Branchen produzieren heute rund <b>${fmt(100 - m, 0)} % weniger</b> als 2019, die Industrie insgesamt ${fmt(100 - l('C'), 0)} % weniger. Der Einbruch begann mit dem Gaspreisschock 2021/22 und hat sich seitdem kaum erholt – obwohl Gas wieder billiger wurde. Zusammenhang, nicht allein Ursache: Konjunktur, China-Konkurrenz und Auto-Krise wirken mit.`;
})();

// ── 75) Steuern und Abgaben ──
(() => {
  const S = X.steuern, s1 = $('st1'), L = Object.entries(S).filter(([g]) => g !== 'EU27_2020'); let wahl = 'DE';
  const A = achsen(s1, {xT: nice(Math.min(...L.map(([, v]) => v.steuer)) - 2, Math.max(...L.map(([, v]) => v.steuer))), yT: nice(0, Math.max(...L.map(([, v]) => v.preis))), xFmt: v => `${v} %`, xLbl: 'Anteil Steuern und Abgaben am Preis', yLbl: 'Haushaltsstrompreis, ct/kWh', m: {l: 44, r: 16, t: 24, b: 40}});
  const eu = S.EU27_2020; if (eu) { el('line', {x1: A.x(eu.steuer), x2: A.x(eu.steuer), y1: A.m.t, y2: A.H - A.m.b, stroke: 'var(--ref)', 'stroke-dasharray': '4 3'}, s1); el('text', {x: A.x(eu.steuer) + 4, y: A.m.t + 10, class: 'lbl'}, s1).textContent = 'EU-Mittel'; }
  const punkte = {};
  L.forEach(([g, v]) => { const c = el('circle', {cx: A.x(v.steuer), cy: A.y(v.preis), r: 7, fill: g === 'DE' ? 'var(--s2)' : 'var(--s1)', 'fill-opacity': .8, stroke: 'var(--surface)', 'stroke-width': 2, style: 'cursor:pointer'}, s1); punkte[g] = c;
    el('text', {x: A.x(v.steuer) + 10, y: A.y(v.preis) + 4, class: g === 'DE' ? 'lbl-b' : 'lbl'}, s1).textContent = g;
    hover(c, () => `<b>${LNAME[g] || g}</b> (${v.periode})<br>${fmt(v.preis, 1)} ct/kWh<br>davon Steuern und Abgaben ${fmt(v.steuer, 0)} %`); c.addEventListener('click', () => { wahl = g; verlauf(); }); });
  const verlauf = () => { Object.entries(punkte).forEach(([g, c]) => c.setAttribute('stroke', g === wahl ? 'var(--text)' : 'var(--surface)')); const s2 = $('st2'); s2.innerHTML = ''; const v = S[wahl].verlauf, e = S.EU27_2020?.verlauf || [];
    $('st-titel').textContent = `${LNAME[wahl] || wahl}: Anteil Steuern und Abgaben seit 2015`;
    const B = achsen(s2, {xT: [0, v.length - 1], xTicks: v.map((p, i) => p[0].endsWith('S1') && +p[0].slice(0, 4) % 2 === 1 ? i : null).filter(i => i != null), xFmt: i => v[i][0].slice(0, 4), yT: nice(Math.min(0, ...v.map(p => p[1]), ...e.map(p => p[1])), Math.max(...v.map(p => p[1]), ...e.map(p => p[1]))), yFmt: v2 => `${fmt(v2, 0)} %`, m: {l: 44, r: 50, t: 20, b: 30}});
    el('path', {d: linie(e.map((p, i) => [B.x(i), B.y(p[1])])), fill: 'none', stroke: 'var(--ref)', 'stroke-width': 1.8, 'stroke-dasharray': '5 4'}, s2);
    el('path', {d: linie(v.map((p, i) => [B.x(i), B.y(p[1])])), fill: 'none', stroke: wahl === 'DE' ? 'var(--s2)' : 'var(--s1)', 'stroke-width': 2.5}, s2);
    el('text', {x: B.x(v.length - 1) + 5, y: B.y(v.at(-1)[1]) + 4, class: 'lbl-b'}, s2).textContent = wahl; if (e.length) el('text', {x: B.x(e.length - 1) + 5, y: B.y(e.at(-1)[1]) + 4, class: 'lbl'}, s2).textContent = 'EU'; };
  verlauf();
  const de = S.DE, hoch = [...L].sort((a, b) => b[1].steuer - a[1].steuer)[0], tief = [...L].sort((a, b) => a[1].steuer - b[1].steuer)[0];
  $('st-befund').innerHTML = `In Deutschland gehen <b>${fmt(de.steuer, 0)} %</b> des Haushaltsstrompreises an Steuern, Abgaben und Umlagen (${de.periode}, Preis ${fmt(de.preis, 1)} ct/kWh). Am höchsten ist der Anteil in <b>${hoch[0] === 'NL' ? 'den Niederlanden' : LNAME[hoch[0]]}</b> (${fmt(hoch[1].steuer, 0)} %), am niedrigsten in ${tief[0] === 'NL' ? 'den Niederlanden' : LNAME[tief[0]]} (${fmt(tief[1].steuer, 0)} %). Politisch wichtig: Hier kann der Staat den Preis direkt senken – etwa über die Stromsteuer.`;
})();
</script>
</body>
</html>
