
const P = X.parteien, PI = Object.fromEntries(P.map((p, i) => [p, i]));
const PNAME = {afd: 'AfD', gruene: 'Grüne', union: 'CDU/CSU', spd: 'SPD', linke: 'Die Linke', bsw: 'BSW', fdp: 'FDP', fw: 'Freie Wähler', andere: 'Wählergruppen u. a.', wbtlg: 'Wahlbeteiligung'};
const PFARBE = {afd: '#009ee0', gruene: '#1aa037', union: '#4a4f57', spd: '#e3000f', linke: '#be3075', bsw: '#7d254f', fdp: '#e6b800', fw: '#f39200', andere: '#8c98a8', wbtlg: '#257de0'};
const WAHL = [['b', 'Bundestag 2025', 2]];
const GM = X.gem, GA = Object.keys(GM), GN = X.geo4.gem, LAND = X.laender;
const wert = (a, w, p) => { const z = GM[a][WAHL.find(x => x[0] === w)[2]]; const v = z ? z[PI[p]] : null; return v == null || v > 100 || v < 0 ? null : v; };
const ost = a => +a.slice(0, 2) >= 11;
const mittelw = a => a.reduce((x, y) => x + y, 0) / a.length, sdv = a => { const m = mittelw(a); return Math.sqrt(a.reduce((x, y) => x + (y - m) ** 2, 0) / a.length); };
const EUL = {AT: 'Österreich', BE: 'Belgien', BG: 'Bulgarien', CY: 'Zypern', CZ: 'Tschechien', DE: 'Deutschland', DK: 'Dänemark', EE: 'Estland', EL: 'Griechenland', ES: 'Spanien', FI: 'Finnland', FR: 'Frankreich', HR: 'Kroatien', HU: 'Ungarn', IE: 'Irland', IT: 'Italien', LT: 'Litauen', LU: 'Luxemburg', LV: 'Lettland', MT: 'Malta', NL: 'Niederlande', PL: 'Polen', PT: 'Portugal', RO: 'Rumänien', SE: 'Schweden', SI: 'Slowenien', SK: 'Slowakei', EU27_2020: 'EU'};
const L27 = Object.keys(EUL).filter(k => k !== 'EU27_2020');
const E = X.eu;
const IND = {ee_strom: ['Erneuerbare am Strom', '%', 1], ee_ges: ['Erneuerbare am Energieverbrauch', '%', 1], strom_hh: ['Strompreis Haushalte', 'ct/kWh', -1], strom_ind: ['Strompreis Industrie', 'ct/kWh', -1],
  gas_hh: ['Gaspreis Haushalte', 'ct/kWh', -1], abh: ['Importabhängigkeit Energie', '%', -1], kalt: ['Können Wohnung nicht warm halten', '% der Bevölkerung', -1], thg: ['Treibhausgase je Einwohner', 't', -1],
  bip: ['Wirtschaftsleistung je Einwohner', 'KKS', 1], steuer: ['Energiesteuern', '% des BIP', 0], prod: ['Energieproduktivität', '€ je kg Öläquivalent', 1], bev_neu: ['E-Autos an Neuzulassungen', '%', 1]};
const ew = (k, g, j) => E[k]?.[g]?.[String(j)];
const letztesJahr = k => { const z = {}; Object.values(E[k]).forEach(d => Object.keys(d).forEach(y => z[y] = (z[y] || 0) + 1)); return Math.max(...Object.entries(z).filter(([, n]) => n >= 20).map(([y]) => +y)); };
const letzt = (k, g) => { for (let j = letztesJahr(k); j >= 2010; j--) { const v = ew(k, g, j); if (v != null) return [v, j]; } return [null, null]; };
function olsJS(y, cols) { const n = y.length, p = cols.length + 1, Xr = i => [1, ...cols.map(c => c[i])], A = Array.from({length: p}, () => Array(p).fill(0)), b = Array(p).fill(0);
  for (let i = 0; i < n; i++) { const r = Xr(i); for (let a = 0; a < p; a++) { b[a] += r[a] * y[i]; for (let c = 0; c < p; c++) A[a][c] += r[a] * r[c]; } }
  const M = A.map((r, i) => [...r, ...Array.from({length: p}, (_, j) => +(i === j))]);
  for (let c = 0; c < p; c++) { let m = c; for (let r = c + 1; r < p; r++) if (Math.abs(M[r][c]) > Math.abs(M[m][c])) m = r; [M[c], M[m]] = [M[m], M[c]]; const d = M[c][c] || 1e-12; for (let k = 0; k < 2 * p; k++) M[c][k] /= d; for (let r = 0; r < p; r++) if (r !== c) { const f = M[r][c]; for (let k = 0; k < 2 * p; k++) M[r][k] -= f * M[c][k]; } }
  const inv = M.map(r => r.slice(p)), beta = inv.map(r => r.reduce((s, v, j) => s + v * b[j], 0)), fit = Array.from({length: n}, (_, i) => Xr(i).reduce((s, v, j) => s + v * beta[j], 0)), res = y.map((v, i) => v - fit[i]);
  const ym = mittelw(y), sse = res.reduce((a, c) => a + c * c, 0), sst = y.reduce((a, c) => a + (c - ym) ** 2, 0), s2 = sse / Math.max(1, n - p);
  return {b: beta, se: inv.map((r, i) => Math.sqrt(Math.max(0, r[i] * s2))), r2: 1 - sse / sst, res}; }
const parteiRampe = (p, t) => mischen(css('--grid'), PFARBE[p], .15 + .85 * t);
const namenListe = {}; GA.forEach(a => { if (GN[a]) namenListe[`${GN[a]} (${a.slice(0, 5)})`] = a; });
$('wk-dl').innerHTML = Object.keys(namenListe).sort((a, b) => a.localeCompare(b, 'de')).map(n => `<option value="${n}">`).join('');
const findeGem = v => { v = (v || '').trim(); const l = v.toLowerCase(); return namenListe[v] || GA.find(a => (GN[a] || '').toLowerCase() === l) || GA.find(a => (GN[a] || '').toLowerCase().startsWith(l)); };

// ── 76) Energie- und Wahlkarte ──
(() => {
  const G4 = X.geo4, GW = X.gw, WG = X8.wind_gem, cv = $('wk'), ids = Object.keys(G4.pfade), pfad = {}, bbox = {};
  ids.forEach(a => { pfad[a] = new Path2D(G4.pfade[a]); const z = G4.pfade[a].match(/-?\d+\.?\d*/g).map(Number); let x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9; for (let i = 0; i < z.length; i += 2) { x0 = Math.min(x0, z[i]); x1 = Math.max(x1, z[i]); y0 = Math.min(y0, z[i + 1]); y1 = Math.max(y1, z[i + 1]); } bbox[a] = [x0, y0, x1, y1]; });
  const raster = {}, ZE = 20; ids.forEach(a => { const [x0, y0, x1, y1] = bbox[a]; for (let i = Math.floor(x0 / ZE); i <= Math.floor(x1 / ZE); i++) for (let j = Math.floor(y0 / ZE); j <= Math.floor(y1 / ZE); j++) (raster[`${i},${j}`] ||= []).push(a); });
  const laender = new Path2D((G4.laender || '').replace(/-?\d+\.?\d*/g, v => (+v * G4.lfak).toFixed(1)));
  const NETZ = [['220', '--seq-4', .9], ['380', '--seq-7', 1.6], ['DC', '--s2', 1.4]].map(([k, f, b]) => [new Path2D((X.netz_de[k] || '').replace(/-?\d+\.?\d*/g, v => (+v * G4.lfak).toFixed(1))), f, b, k]);
  const EN = [['wind', 'Windleistung je Fläche', 'MW je 10 km²', a => GW[a] && GW[a][1] ? GW[a][2] / GW[a][1] * 10 : null, 1], ['kwew', 'Windleistung je Einwohner', 'kW je Einw.', a => WG[a] ? WG[a][4] : 0, 1],
    ['n', 'Anzahl Windräder', 'Stück', a => WG[a] ? WG[a][0] : 0, 0], ['alt20', 'Anteil 20 Jahre und älter', '% der Windräder', a => WG[a] ? WG[a][3] : null, 0], ['baujahr', 'Mittleres Baujahr der Windräder', '', a => WG[a] ? WG[a][2] : null, 0],
    ['lade', 'Ladepunkte je 1.000 Einw.', 'je 1.000 Einw.', a => GW[a] && GW[a][0] > 50 ? GW[a][3] / GW[a][0] * 1000 : null, 1], ['dichte', 'Einwohner je km²', '', a => GW[a] && GW[a][1] ? GW[a][0] / GW[a][1] : null, 0]];
  const PP = ['afd', 'gruene', 'union', 'spd', 'linke', 'bsw', 'wbtlg'];
  const st = {typ: 'e', k: 'wind', k2: 0, ox: 0, oy: 0, z: 1, wahl: null, wind: true}; let grenzen = [], W = 0, H = 0, basis = 1;
  const wertVon = a => st.typ === 'e' ? EN.find(e => e[0] === st.k)[3](a) : (GM[a] ? wert(a, 'b', st.k) : null);
  const name = () => st.typ === 'e' ? EN.find(e => e[0] === st.k)[1] : `${PNAME[st.k]}, Bundestagswahl 2025`;
  const einheit = () => st.typ === 'e' ? EN.find(e => e[0] === st.k)[2] : '%';
  const rampe_ = t => st.typ === 'e' ? rampe(SEQ().slice(1), t) : parteiRampe(st.k, t);
  const klassen = () => { const v = ids.map(wertVon).filter(x => x != null && x > 0).sort((a, b) => a - b); grenzen = [.2, .4, .6, .8].map(q => v[Math.floor(q * (v.length - 1))]); const d = st.typ === 'e' ? EN.find(e => e[0] === st.k)[4] : 0;
    $('wk-leg').innerHTML = `<span><i style="background:var(--grid)"></i>${st.typ === 'e' ? 'keine / 0' : 'keine Angabe'}</span>` + [0, 1, 2, 3, 4].map(i => `<span><i style="background:${rampe_(i / 4)}"></i>${i === 0 ? 'bis ' + fmt(grenzen[0], d) : i === 4 ? 'ab ' + fmt(grenzen[3], d) : fmt(grenzen[i - 1], d) + '–' + fmt(grenzen[i], d)}</span>`).join('') + `<span>${name()}${einheit() ? ' (' + einheit() + ')' : ''}</span>`; };
  const farbe = a => { const v = wertVon(a); return v == null || v <= 0 ? css('--grid') : rampe_(grenzen.filter(g => v > g).length / 4); };
  const zeichne = () => { const {c, w, h} = leinwand(cv); W = w; H = h; basis = Math.min(w / G4.w, h / G4.h); c.clearRect(0, 0, w, h); c.save(); c.translate(st.ox, st.oy); c.scale(basis * st.z, basis * st.z);
    ids.forEach(a => { c.fillStyle = farbe(a); c.fill(pfad[a]); }); const lw = 1 / (basis * st.z);
    if (st.z > 2.5) { c.strokeStyle = css('--surface'); c.lineWidth = .5 * lw; ids.forEach(a => c.stroke(pfad[a])); }
    if (st.z < 3) { c.strokeStyle = css('--text3'); c.lineWidth = 1.1 * lw; c.stroke(laender); }
    if (st.netz) { const zf = Math.min(2.2, 1 + st.z * .08); c.save(); c.clip(laender); NETZ.forEach(([p, f, b, k]) => { if (k === 'DC') return; c.strokeStyle = css('--surface'); c.lineWidth = (b + 1.6) * lw * zf; c.stroke(p); });
      NETZ.forEach(([p, f, b, k]) => { if (k === 'DC') return; c.strokeStyle = css(k === '380' ? '--text' : '--text2'); c.lineWidth = b * lw * zf; c.stroke(p); }); c.restore();
      const dc = NETZ.find(n => n[3] === 'DC'); c.strokeStyle = css('--s2'); c.lineWidth = 1.4 * lw * zf; c.setLineDash([5 * lw, 3 * lw]); c.stroke(dc[0]); c.setLineDash([]); }
    if (st.wahl) { c.strokeStyle = css('--text'); c.lineWidth = 2.4 * lw; c.stroke(pfad[st.wahl]); } c.restore();
    if (st.wind) { const P = (x, y) => [st.ox + x * basis * st.z, st.oy + y * basis * st.z]; c.fillStyle = css('--text'); c.globalAlpha = .5; const r = Math.min(3, .6 + st.z * .25);
      X.wind.forEach(([x, y]) => { const [sx, sy] = P(x, y); if (sx < 0 || sy < 0 || sx > w || sy > h) return; c.beginPath(); c.arc(sx, sy, r, 0, 6.3); c.fill(); }); c.globalAlpha = 1;
      if (st.z >= 3) X.wind.forEach(([x, y]) => { const [sx, sy] = P(x, y); if (sx > -10 && sy > -10 && sx < w + 10 && sy < h + 10) ikonCanvas(c, 'wind', sx, sy, Math.min(11, 4 + st.z * .6), css('--q-wind'), css('--surface')); }); } };
  const mitte = () => { st.ox = (W - G4.w * basis) / 2; st.oy = (H - G4.h * basis) / 2; };
  const welt = (mx, my) => [(mx - st.ox) / (basis * st.z), (my - st.oy) / (basis * st.z)];
  const ctxT = document.createElement('canvas').getContext('2d');
  const finde = (wx, wy) => (raster[`${Math.floor(wx / ZE)},${Math.floor(wy / ZE)}`] || []).find(a => { const b = bbox[a]; return wx >= b[0] && wx <= b[2] && wy >= b[1] && wy <= b[3] && ctxT.isPointInPath(pfad[a], wx, wy); });
  const info = a => { const g = GW[a] || [0, 0, 0, 0], w = WG[a];
    $('wk-info').innerHTML = `<h4 style="font-size:14px;color:var(--text)">${GN[a]}</h4><div class="hinweis3d">${LAND[a.slice(0, 2)]} · ${fmt(g[0], 0)} Einwohner · ${fmt(g[1], 1)} km²</div>
      <h4>${ikonSvg('wind', 16, {marker: true})} Energie</h4><ol style="list-style:none;padding:0"><li><span class="nm">Windräder</span><span>${w ? fmt(w[0], 0) : 0}</span></li><li><span class="nm">Windleistung</span><span>${fmt(w ? w[1] : 0, 1)} MW</span></li>
      <li><span class="nm">je Einwohner</span><span>${fmt(w ? w[4] : 0, 1)} kW</span></li><li><span class="nm">mittleres Baujahr</span><span>${w ? w[2] : '–'}</span></li><li><span class="nm">20 Jahre und älter</span><span>${w ? fmt(w[3], 0) + ' %' : '–'}</span></li>
      <li><span class="nm">Ladepunkte</span><span>${fmt(g[3], 0)}</span></li><li><span class="nm">große Kraftwerke ab 10 MW</span><span>${X.kwn[a] || 0}</span></li></ol>
      <h4>Bundestagswahl 2025</h4><ol style="list-style:none;padding:0">${PP.filter(p => wert(a, 'b', p) != null).map(p => `<li><span class="nm"><i style="display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:6px;background:${PFARBE[p]}"></i>${PNAME[p]}</span><span>${fmt(wert(a, 'b', p), 1)} %</span></li>`).join('')}</ol>`; };
  let zug = null, bewegt = false; const finger = new Map(); let pinch = null;
  const zoom = (f, mx = W / 2, my = H / 2) => { const k2 = Math.max(1, Math.min(60, st.z * f)), g = k2 / st.z; st.ox = mx - (mx - st.ox) * g; st.oy = my - (my - st.oy) * g; st.z = k2; if (st.z === 1) mitte(); zeichne(); };
  cv.addEventListener('pointerdown', ev => { finger.set(ev.pointerId, [ev.clientX, ev.clientY]); if (finger.size === 2) { const [a, b] = [...finger.values()]; pinch = {d: Math.hypot(a[0] - b[0], a[1] - b[1]), z: st.z}; zug = null; return; } zug = {x: ev.clientX, y: ev.clientY, ox: st.ox, oy: st.oy}; bewegt = false; cv.setPointerCapture(ev.pointerId); });
  const los = ev => { finger.delete(ev.pointerId); if (finger.size < 2) pinch = null; }; cv.addEventListener('pointercancel', los);
  cv.addEventListener('pointerup', ev => { los(ev); const war = zug; zug = null; if (war && !bewegt) { const r = cv.getBoundingClientRect(), a = finde(...welt(ev.clientX - r.left, ev.clientY - r.top)); if (a) { st.wahl = a; info(a); zeichne(); } } });
  cv.addEventListener('pointermove', ev => { const r = cv.getBoundingClientRect(); if (finger.has(ev.pointerId)) finger.set(ev.pointerId, [ev.clientX, ev.clientY]);
    if (pinch && finger.size === 2) { const [a, b] = [...finger.values()], d = Math.hypot(a[0] - b[0], a[1] - b[1]); zoom(pinch.z * d / pinch.d / st.z, (a[0] + b[0]) / 2 - r.left, (a[1] + b[1]) / 2 - r.top); bewegt = true; return; }
    if (zug) { if (Math.hypot(ev.clientX - zug.x, ev.clientY - zug.y) > 3) bewegt = true; st.ox = zug.ox + ev.clientX - zug.x; st.oy = zug.oy + ev.clientY - zug.y; requestAnimationFrame(zeichne); weg(); return; }
    const a = finde(...welt(ev.clientX - r.left, ev.clientY - r.top)); if (a && GN[a]) { const v = wertVon(a); zeig(ev, `<b>${GN[a]}</b><br>${name()}: ${v == null ? '–' : fmt(v, 1) + ' ' + einheit()}<br>Windräder: ${WG[a] ? WG[a][0] : 0}`); } else weg(); });
  cv.addEventListener('pointerleave', weg); cv.addEventListener('wheel', ev => { ev.preventDefault(); const r = cv.getBoundingClientRect(); zoom(ev.deltaY < 0 ? 1.25 : .8, ev.clientX - r.left, ev.clientY - r.top); }, {passive: false});
  $('wk-rein').onclick = () => zoom(1.6); $('wk-raus').onclick = () => zoom(1 / 1.6); $('wk-reset').onclick = () => { st.z = 1; mitte(); st.wahl = null; zeichne(); };
  $('wk-wind').onchange = e => { st.wind = e.target.checked; zeichne(); };
  $('wk-netz').onchange = e => { st.netz = e.target.checked; zeichne(); };
  $('wk-suche').addEventListener('change', e => { const a = findeGem(e.target.value); if (!a || !bbox[a]) return; const [x0, y0, x1, y1] = bbox[a]; st.z = Math.max(1, Math.min(30, .3 * Math.min(W / ((x1 - x0) * basis), H / ((y1 - y0) * basis)))); st.ox = W / 2 - (x0 + x1) / 2 * basis * st.z; st.oy = H / 2 - (y0 + y1) / 2 * basis * st.z; st.wahl = a; info(a); zeichne(); });
  const waehle = (typ, k) => { st.typ = typ; st.k = k; $('wk-energie').querySelectorAll('button').forEach(b => b.classList.toggle('an', typ === 'e' && b.dataset.k === k)); $('wk-partei').querySelectorAll('button').forEach(b => b.classList.toggle('an', typ === 'p' && b.dataset.k === k)); klassen(); zeichne(); befund(); };
  $('wk-energie').innerHTML = EN.map(e => `<button data-k="${e[0]}">${e[1]}</button>`).join(''); $('wk-partei').innerHTML = PP.map(p => `<button data-k="${p}">${PNAME[p]}</button>`).join('');
  $('wk-energie').querySelectorAll('button').forEach(b => b.onclick = () => waehle('e', b.dataset.k)); $('wk-partei').querySelectorAll('button').forEach(b => b.onclick = () => waehle('p', b.dataset.k));
  const befund = () => { const v = ids.map(a => [a, wertVon(a)]).filter(x => x[1] != null && GW[x[0]] && GW[x[0]][0] > 300).sort((a, b) => b[1] - a[1]);
    $('wk-befund').innerHTML = `${name()}: am höchsten in <b>${GN[v[0][0]]}</b> (${fmt(v[0][1], 1)} ${einheit()}), Gemeinden ab 300 Einwohnern. Oben eine Energie-Kennzahl wählen – oder ein Wahlergebnis 2025, dann liegen die Windräder als Punkte über der Wahlkarte. Gemeinde anklicken: rechts stehen Energie und Wahl nebeneinander.`; };
  neuZeichnen.push(zeichne); { const {w, h} = leinwand(cv); W = w; H = h; basis = Math.min(w / G4.w, h / G4.h); mitte(); } waehle('e', 'wind');
  const start = findeGem('Bad Wünnenberg'); if (start) { st.wahl = start; info(start); zeichne(); }
})();

// ── 77) Alter der Windräder ──
(() => {
  const D = X8.wind_jahre, svg = $('wa2'), J = D.jahre;
  const A = achsen(svg, {xT: [J[0] - .6, J.at(-1) + .6], xTicks: J.filter(j => j % 5 === 0), xFmt: v => v, yT: nice(0, Math.max(...D.n)), yLbl: 'Windräder (heute in Betrieb), nach Baujahr', m: {l: 44, r: 10, t: 24, b: 30}});
  const bw = (A.x(1) - A.x(0)) * .78;
  J.forEach((j, i) => { const n = D.n[i]; if (!n) return; const r = el('rect', {x: A.x(j) - bw / 2, y: A.y(n), width: bw, height: A.y(0) - A.y(n), rx: 1.5, fill: j <= D.grenze ? 'var(--s2)' : 'var(--q-wind)'}, svg);
    hover(r, () => `<b>Baujahr ${j}</b><br>${fmt(n, 0)} Windräder · ${fmt(D.mw[i], 0)} MW<br>im Schnitt ${fmt(D.avg[i], 2)} MW je Anlage`); });
  const g = el('g', {transform: `translate(${A.x(D.grenze) - 10},${A.m.t})`}, svg); g.innerHTML = ikonSvg('wind', 20, {marker: true, farbe: 'var(--s2)'});
  $('wa2-befund').innerHTML = `${ikonSvg('wind', 18, {marker: true})} Von ${fmt(D.gesamt, 0)} Windrädern sind <b>${fmt(D.alt20, 0)}</b> 20 Jahre oder älter (Baujahr bis ${D.grenze}) – zusammen ${fmt(D.alt20_mw / 1000, 1)} GW. Für sie ist die feste Förderung ausgelaufen. Jedes dritte Windrad steht damit vor der Frage: weiterlaufen, abbauen oder durch ein größeres ersetzen.`;
})();

// ── 78) Größere Windräder und Repowering-Rechner ──
(() => {
  const D = X8.wind_jahre, svg = $('rp'), J = D.jahre;
  const A = achsen(svg, {xT: [J[0], J.at(-1)], xTicks: J.filter(j => j % 5 === 0), xFmt: v => v, yT: nice(0, Math.max(...D.avg.filter(v => v != null))), yFmt: v => fmt(v, 0), yLbl: 'MW je neuem Windrad', m: {l: 40, r: 50, t: 24, b: 26}});
  el('path', {d: linie(J.map((j, i) => [A.x(j), D.avg[i] == null ? null : A.y(D.avg[i])])), fill: 'none', stroke: 'var(--q-wind)', 'stroke-width': 2.5}, svg);
  J.forEach((j, i) => { if (D.avg[i] == null) return; const c = el('circle', {cx: A.x(j), cy: A.y(D.avg[i]), r: 3.5, fill: 'var(--q-wind)'}, svg); hover(c, () => `<b>${j}</b><br>${fmt(D.avg[i], 2)} MW je neuem Windrad<br>${fmt(D.n[i], 0)} Anlagen`); });
  el('text', {x: A.x(J.at(-1)) + 5, y: A.y(D.avg.at(-1) ?? D.avg.at(-2)) + 4, class: 'lbl-b'}, svg).textContent = `${fmt(D.avg.at(-1) ?? D.avg.at(-2), 1)} MW`;
  $('rp-mw').value = D.avg_neu;
  const rechne = () => { const a = +$('rp-a').value / 100, v = +$('rp-v').value, mw = +$('rp-mw').value;
    $('rp-o-a').textContent = `${fmt(a * 100, 0)} %`; $('rp-o-v').textContent = fmt(v, 2); $('rp-o-mw').textContent = `${fmt(mw, 1)} MW`;
    const alt = D.alt20 * a, altMW = D.alt20_mw * a, neu = alt * v, neuMW = neu * mw, twhAlt = altMW * 1700 / 1e6, twhNeu = neuMW * 2600 / 1e6;
    $('rp-erg').innerHTML = `${fmt(alt, 0)} alte Windräder (${fmt(altMW / 1000, 1)} GW) werden durch <b>${fmt(neu, 0)} neue</b> ersetzt (${fmt(neuMW / 1000, 1)} GW).<br>Es stehen <b>${fmt(alt - neu, 0)} Windräder weniger</b> in der Landschaft, die Leistung steigt um <b>${fmt((neuMW - altMW) / 1000, 1)} GW</b>, der Windstrom um rund <b>${fmt(twhNeu - twhAlt, 0)} TWh</b> im Jahr – das wären ${fmt((twhNeu - twhAlt) / 131 * 100, 0)} % mehr als der gesamte Windstrom 2025 (131 TWh).`; };
  ['rp-a', 'rp-v', 'rp-mw'].forEach(i => $(i).addEventListener('input', rechne)); rechne();
  $('rp-befund').innerHTML = `${ikonSvg('wind', 18, {marker: true})} Ein neues Windrad an Land hat heute im Schnitt <b>${fmt(D.avg_neu, 1)} MW</b> – 2000 waren es ${fmt(D.avg[J.indexOf(2000)], 1)} MW. Der Rechner zeigt, was Repowering bringt: weniger, aber größere Anlagen und deutlich mehr Strom.`;
})();

// ── 79) Ein Befund, viele Wahlen ──
(() => {
  const Wd = X.wald, svg = $('wa');
  const zeichne = p => { svg.innerHTML = ''; const R = Wd.filter(w => w.p === p), ml = 300, Wv = 1180, zh = 24, lo = Math.min(-1.5, ...R.map(r => r.b - 2 * r.se)), hi = Math.max(1.5, ...R.map(r => r.b + 2 * r.se)), xT = nice(lo, hi, 6), x = v => ml + (v - xT[0]) / (xT.at(-1) - xT[0]) * (Wv - ml - 20);
    svg.setAttribute('viewBox', `0 0 1180 ${R.length * zh + 60}`);
    xT.forEach(v => { el('line', {x1: x(v), x2: x(v), y1: 20, y2: R.length * zh + 24, stroke: v === 0 ? 'var(--text3)' : 'var(--grid)', 'stroke-width': v === 0 ? 1.5 : 1}, svg); el('text', {x: x(v), y: R.length * zh + 40, 'text-anchor': 'middle'}, svg).textContent = `${v > 0 ? '+' : ''}${fmt(v, 1)}`; });
    el('text', {x: x(0), y: 12, 'text-anchor': 'middle', class: 'lbl'}, svg).textContent = `← weniger ${PNAME[p]} in Gemeinden mit Windrädern | mehr →`;
    let grp = '';
    R.forEach((r, i) => { const y = 30 + i * zh, sig = Math.abs(r.b / r.se) > 1.96, f = sig ? (r.b > 0 ? 'var(--s1)' : 'var(--s2)') : 'var(--ref)', g = r.wahl.split(' ')[0];
      if (g !== grp) { grp = g; el('line', {x1: 10, x2: Wv - 10, y1: y - zh / 2, y2: y - zh / 2, stroke: 'var(--border)'}, svg); }
      el('text', {x: ml - 10, y: y + 4, 'text-anchor': 'end', class: r.wahl.startsWith('Bundes') || r.wahl.startsWith('Europa') ? 'lbl-b' : 'lbl'}, svg).textContent = r.wahl;
      el('line', {x1: x(r.b - 1.96 * r.se), x2: x(r.b + 1.96 * r.se), y1: y, y2: y, stroke: f, 'stroke-width': 3, 'stroke-linecap': 'round'}, svg);
      const c = el('circle', {cx: x(r.b), cy: y, r: 5.5, fill: f, stroke: 'var(--surface)', 'stroke-width': 2}, svg); hover(c, () => `<b>${r.wahl}</b><br>${r.b >= 0 ? '+' : ''}${fmt(r.b, 2)} Prozentpunkte (± ${fmt(1.96 * r.se, 2)})<br>${fmt(r.n, 0)} Gemeinden`); });
    const pos = R.filter(r => r.b - 1.96 * r.se > 0).length, neg = R.filter(r => r.b + 1.96 * r.se < 0).length, wahlen = new Set(R.map(r => r.wahl)).size;
    svg.closest('.card').querySelector('h2').innerHTML = `<span class="nr">79</span>Ein Befund, ${wahlen} Wahlen: Windräder und Wahlverhalten`;
    $('wa-befund').innerHTML = `${PNAME[p]}: In <b>${pos}</b> von ${R.length} Wahlen schneidet die Partei in Gemeinden mit Windrädern messbar besser ab, in <b>${neg}</b> messbar schlechter, in ${R.length - pos - neg} gibt es keinen klaren Unterschied. Die Effekte liegen fast alle unter einem Prozentpunkt – ${p === 'afd' ? 'Windräder sind kein starker Treiber für AfD-Stimmen.' : 'für die Grünen ist der Zusammenhang eher leicht negativ.'}`; };
  segKnopf('wa-partei', b => zeichne(b.dataset.p)); zeichne('afd');
})();

// ── 80) Ladepunkte in Stadt und Land ──
(() => {
  const Ld = X8.lade, L = [...new Set(Ld.map(g => g.l))];
  for (const [id, k, fm, lbl] of [['ld1', 'lp', v => fmt(v, 1), 'Ladepunkte je 1.000 Einwohner'], ['ld2', 'ohne', v => `${fmt(v, 0)} %`, 'Gemeinden ohne öffentlichen Ladepunkt']]) { const svg = $(id), vs = Ld.filter(g => g[k] != null).map(g => g[k]);
    const A = achsen(svg, {xT: [-0.3, L.length - .7], xTicks: L.map((_, i) => i), xFmt: i => L[i], yT: nice(0, Math.max(...vs)), yFmt: fm, yLbl: lbl, m: {l: 44, r: 12, t: 24, b: 46}});
    svg.querySelectorAll('text').forEach(t => { if (L.includes(t.textContent)) { t.setAttribute('transform', `rotate(-25 ${t.getAttribute('x')} ${t.getAttribute('y')})`); t.setAttribute('text-anchor', 'end'); } });
    for (const [o, f] of [[0, '--s1'], [1, '--s2']]) { const R = L.map((l, i) => { const g = Ld.find(q => q.l === l && q.o === o); return [A.x(i), g && g[k] != null ? A.y(g[k]) : null, g]; });
      el('path', {d: linie(R), fill: 'none', stroke: `var(${f})`, 'stroke-width': 2.5}, svg);
      R.forEach(([x, y, g]) => { if (y == null) return; const c = el('circle', {cx: x, cy: y, r: 4.5, fill: `var(${f})`, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg); hover(c, () => `<b>${o ? 'Ost' : 'West'}, ${g.l} Einwohner</b><br>${fmt(g.lp, 2)} Ladepunkte je 1.000 Einw.<br>${fmt(g.ohne, 0)} % der Gemeinden ohne Ladepunkt<br>Ø ${fmt(g.kw, 0)} kW je Ladepunkt<br>${fmt(g.n, 0)} Gemeinden`); }); } }
  const w = l => Ld.find(g => g.o === 0 && g.l === l), o = l => Ld.find(g => g.o === 1 && g.l === l);
  $('ld-befund').innerHTML = `${ikonSvg('lade', 18, {marker: true})} In Dörfern unter 500 Einwohnern gibt es in <b>${fmt(w(L[0]).ohne, 0)} %</b> (West) bzw. <b>${fmt(o(L[0]).ohne, 0)} %</b> (Ost) der Gemeinden keinen öffentlichen Ladepunkt. In Städten über 100.000 Einwohner sind es ${fmt(w(L.at(-1)).lp, 1)} Ladepunkte je 1.000 Einwohner. Auf dem Land wird dafür öfter zu Hause geladen – die private Wallbox zählt hier nicht mit.`;
})();

// ── 81) Große Solarparks ──
(() => {
  const S = X8.solarparks, svg = $('sp'), J = S.jahre, top = S.laender.slice(0, 5), F = ['--s4', '--s2', '--s1', '--s3', '--s7'];
  const reihen = [...top.map((l, i) => [l, S.mw[l], `var(${F[i]})`]), ['übrige Länder', J.map((_, i) => S.laender.slice(5).reduce((a, l) => a + (S.mw[l][i] || 0), 0)), 'var(--ref)']];
  $('sp-leg').innerHTML = reihen.map(([l, , f]) => `<span><i style="background:${f}"></i>${l}</span>`).join('');
  const sum = J.map((_, i) => reihen.reduce((a, r) => a + (r[1][i] || 0), 0));
  const A = achsen(svg, {xT: [J[0] - .6, J.at(-1) + .6], xTicks: J.filter(j => j % 2 === 0), xFmt: v => v, yT: nice(0, Math.max(...sum) / 1000), yFmt: v => fmt(v, 1), yLbl: 'GW neu je Jahr (Anlagen ab 10 MW)', m: {l: 40, r: 10, t: 24, b: 30}});
  const bw = (A.x(1) - A.x(0)) * .75;
  J.forEach((j, i) => { let s = 0; reihen.forEach(([l, v, f]) => { const x = (v[i] || 0) / 1000; if (!x) return; const r = el('rect', {x: A.x(j) - bw / 2, y: A.y(s + x), width: bw, height: A.y(s) - A.y(s + x), fill: f, stroke: 'var(--surface)', 'stroke-width': .6}, svg); s += x;
    hover(r, () => `<b>${j}</b><br>` + reihen.filter(q => q[1][i]).map(([ll, vv]) => `${ll}: ${fmt(vv[i], 0)} MW`).join('<br>') + `<br>${S.n[i]} Solarparks`); }); });
  const ges = S.laender.map(l => [l, S.mw[l].reduce((a, b) => a + (b || 0), 0)]).sort((a, b) => b[1] - a[1]), alle = ges.reduce((a, b) => a + b[1], 0);
  $('sp-befund').innerHTML = `${ikonSvg('solar', 18, {marker: true})} ${fmt(S.n.reduce((a, b) => a + b, 0), 0)} große Solarparks mit zusammen ${fmt(alle / 1000, 1)} GW. Fast die Hälfte steht in <b>${ges[0][0]}</b> und ${ges[1][0]} (${fmt((ges[0][1] + ges[1][1]) / alle * 100, 0)} %) – viel Fläche, günstiger Boden. Der Zubau ist seit 2020 stark gestiegen.`;
})();

// ── 82) Die Windkraft-Gemeinden ──
(() => {
  const T = X8.wind_top, S = X8.wind_selbst, svg = $('wg'), ml = 300, zh = 21, max = Math.max(...T.map(t => t[6]));
  svg.setAttribute('viewBox', `0 0 1180 ${T.length * zh + 30}`);
  T.forEach((t, i) => { const [a, n, anz, mw, bj, alt, kw, ew] = t, y = 6 + i * zh, w = kw / max * (1180 - ml - 260);
    el('text', {x: ml - 8, y: y + 13, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = `${i + 1}. ${n} (${LAND[a.slice(0, 2)]})`;
    const r = el('rect', {x: ml, y: y + 2, width: w, height: zh - 6, rx: 3, fill: 'var(--q-wind)'}, svg);
    hover(r, () => `<b>${n}</b><br>${fmt(anz, 0)} Windräder · ${fmt(mw, 0)} MW<br>${fmt(kw, 0)} kW je Einwohner (${fmt(ew, 0)} Einwohner)<br>mittleres Baujahr ${bj}, ${fmt(alt, 0)} % älter als 20 Jahre`);
    el('text', {x: ml + w + 6, y: y + 13, class: 'lbl'}, svg).textContent = `${fmt(kw, 0)} kW je Einw. · ${fmt(anz, 0)} Windräder`;
    const g = el('g', {transform: `translate(${ml + w + 200},${y})`}, svg); for (let q = 0; q < Math.min(8, Math.round(anz / 10)); q++) { const gg = el('g', {transform: `translate(${q * 14},0)`}, g); gg.innerHTML = ikonSvg('wind', 13); } });
  $('wg-befund').innerHTML = `${ikonSvg('wind', 18, {marker: true})} In <b>${fmt(S.gem_mit, 0)}</b> von ${fmt(S.gem_alle, 0)} Gemeinden drehen sich Windräder. <b>${fmt(S.n, 0)} Gemeinden</b> mit zusammen ${fmt(S.ew / 1e6, 1)} Mio. Einwohnern erzeugen rechnerisch mehr Windstrom, als ihre Haushalte verbrauchen. Spitzenreiter ist <b>${T[0][1]}</b> mit ${fmt(T[0][6], 0)} kW je Einwohner.`;
})();

// ── 83) Neue Windräder ──
(() => {
  const N = X.neuwind, svg = $('nw'), S = N.stufen;
  const A = achsen(svg, {xT: [-0.5, S.length - .5], xTicks: S.map((_, i) => i), xFmt: i => S[i].l, yT: nice(0, Math.max(...S.map(s => s.dy))), yFmt: v => `+${fmt(v, 0)}`, yLbl: 'Veränderung AfD zwischen den Landtagswahlen, Punkte', m: {l: 40, r: 10, t: 24, b: 34}});
  const bw = (A.x(1) - A.x(0)) * .55;
  S.forEach((s, i) => { const r = el('rect', {x: A.x(i) - bw / 2, y: A.y(s.dy), width: bw, height: A.y(0) - A.y(s.dy), rx: 4, fill: i ? 'var(--q-wind)' : 'var(--ref)'}, svg);
    hover(r, () => `<b>${s.l}</b><br>${fmt(s.n, 0)} Gemeinden<br>AfD im Mittel +${fmt(s.dy, 1)} Punkte`); el('text', {x: A.x(i), y: A.y(s.dy) - 6, 'text-anchor': 'middle', class: 'lbl-b'}, svg).textContent = `+${fmt(s.dy, 1)}`;
    if (i) { const g = el('g', {transform: `translate(${A.x(i) - 9},${A.y(s.dy) - 40})`}, svg); g.innerHTML = ikonSvg('wind', 18, {marker: true}); } });
  const sig = Math.abs(N.b / N.se) > 1.96;
  $('nw-befund').innerHTML = `Zwischen den letzten beiden Landtagswahlen legte die AfD fast überall zu – in Gemeinden mit neuen Windrädern nicht stärker als ohne. Im Vergleich innerhalb desselben Kreises: <b>${N.b >= 0 ? '+' : ''}${fmt(N.b, 2)} Punkte</b> (± ${fmt(1.96 * N.se, 2)}) – ${sig ? 'ein messbarer' : 'kein messbarer'} Unterschied. ${fmt(N.mit, 0)} von ${fmt(N.n, 0)} Gemeinden bekamen in der Zeit neue Anlagen.`;
})();

// ── 84) Europa in Bewegung ──
(() => {
  const svg = $('gm'), keys = Object.keys(IND); let xk = 'ee_strom', yk = 'strom_hh', jahr = 2024, lauf = null;
  const sel = (id, k) => { $(id).innerHTML = keys.map(q => `<option value="${q}" ${q === k ? 'selected' : ''}>${IND[q][0]} (${IND[q][1]})</option>`).join(''); };
  sel('gm-x', xk); sel('gm-y', yk); $('gm-j').value = jahr;
  const zeichne = () => { svg.innerHTML = ''; $('gm-o').textContent = jahr;
    const allX = L27.flatMap(g => Object.values(E[xk]?.[g] || {})), allY = L27.flatMap(g => Object.values(E[yk]?.[g] || {}));
    const A = achsen(svg, {xT: nice(Math.min(0, ...allX), Math.max(...allX)), yT: nice(Math.min(0, ...allY), Math.max(...allY)), xLbl: `${IND[xk][0]} (${IND[xk][1]})`, yLbl: `${IND[yk][0]} (${IND[yk][1]})`, m: {l: 54, r: 20, t: 26, b: 40}});
    el('text', {x: A.W - 30, y: A.m.t + 60, 'text-anchor': 'end', style: 'font-size:72px;font-weight:700;fill:var(--grid)'}, svg).textContent = jahr;
    if ($('gm-spur').checked) { const sp = []; for (let j = 2010; j <= jahr; j++) { const a = ew(xk, 'DE', j), b = ew(yk, 'DE', j); if (a != null && b != null) sp.push([A.x(a), A.y(b)]); } el('path', {d: linie(sp), fill: 'none', stroke: 'var(--s2)', 'stroke-width': 1.5, 'stroke-dasharray': '3 3'}, svg); }
    const maxB = Math.max(...L27.map(g => ew('bev', g, 2024) || 0));
    L27.map(g => [g, ew(xk, g, jahr), ew(yk, g, jahr), ew('bev', g, jahr) || ew('bev', g, 2024)]).filter(q => q[1] != null && q[2] != null).sort((a, b) => b[3] - a[3]).forEach(([g, a, b, n]) => {
      const r = 5 + 28 * Math.sqrt((n || 1e6) / maxB), c = el('circle', {cx: A.x(a), cy: A.y(b), r, fill: g === 'DE' ? 'var(--s2)' : 'var(--s1)', 'fill-opacity': .55, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg);
      hover(c, () => `<b>${EUL[g]} ${jahr}</b><br>${IND[xk][0]}: ${fmt(a, 1)} ${IND[xk][1]}<br>${IND[yk][0]}: ${fmt(b, 1)} ${IND[yk][1]}`);
      el('text', {x: A.x(a), y: A.y(b) + 4, 'text-anchor': 'middle', class: g === 'DE' ? 'lbl-b' : 'lbl', style: 'font-size:10px'}, svg).textContent = g; });
    const pts = L27.map(g => [ew(xk, g, jahr), ew(yk, g, jahr)]).filter(q => q[0] != null && q[1] != null); if (pts.length > 5) { const m = olsJS(pts.map(q => q[1]), [pts.map(q => q[0])]), r = Math.sign(m.b[1]) * Math.sqrt(Math.max(0, m.r2));
      $('gm-befund').innerHTML = `${jahr}: Zwischen <b>${IND[xk][0]}</b> und <b>${IND[yk][0]}</b> liegt über ${pts.length} Länder eine Korrelation von r = ${fmt(r, 2)}. Deutschland (orange): ${fmt(ew(xk, 'DE', jahr), 1)} ${IND[xk][1]} und ${fmt(ew(yk, 'DE', jahr), 1)} ${IND[yk][1]}. Achsen frei wählen und abspielen – die gestrichelte Spur zeigt den Weg Deutschlands seit 2010.`; } };
  $('gm-x').onchange = e => { xk = e.target.value; zeichne(); }; $('gm-y').onchange = e => { yk = e.target.value; zeichne(); }; $('gm-j').oninput = e => { jahr = +e.target.value; zeichne(); }; $('gm-spur').onchange = zeichne;
  $('gm-play').onclick = () => { if (lauf) { clearInterval(lauf); lauf = null; $('gm-play').textContent = '▶ Abspielen'; return; } jahr = 2010; $('gm-play').textContent = '❚❚ Anhalten'; lauf = setInterval(() => { $('gm-j').value = jahr; zeichne(); if (++jahr > 2024) { clearInterval(lauf); lauf = null; $('gm-play').textContent = '▶ Abspielen'; } }, 700); };
  zeichne();
})();

// ── 85) Europakarte mit Zeitregler ──
(() => {
  const svg = $('ek'), G = X.eugeo; let k = 'ee_strom', jahr = 2024, lauf = null;
  svg.setAttribute('viewBox', '20 180 560 640');
  $('ek-i').innerHTML = Object.keys(IND).map(q => `<option value="${q}" ${q === k ? 'selected' : ''}>${IND[q][0]} (${IND[q][1]})</option>`).join(''); $('ek-j').value = jahr;
  const netzG = el('g', {'pointer-events': 'none', style: 'display:none'}); [['220', '--text2', .45], ['380', '--text', .75]].forEach(([k, f, b]) => el('path', {d: X.netz_eu[k] || '', fill: 'none', stroke: 'var(--surface)', 'stroke-width': b + 1.1, 'stroke-linejoin': 'round'}, netzG));
  [['220', '--text2', .45], ['380', '--text', .75], ['DC', '--s2', .9]].forEach(([k, f, b]) => el('path', {d: X.netz_eu[k] || '', fill: 'none', stroke: `var(${f})`, 'stroke-width': b, 'stroke-dasharray': k === 'DC' ? '3 2' : null}, netzG));
  const pfade = {}; Object.entries(G.d).forEach(([g, d]) => { pfade[g] = el('path', {d, stroke: 'var(--surface)', 'stroke-width': .6}, svg); hover(pfade[g], () => { const v = ew(k, g, jahr); return `<b>${EUL[g] || g}</b><br>${v == null ? 'keine Angabe' : `${fmt(v, 1)} ${IND[k][1]}`} (${jahr})`; }); });
  const zeichne = () => { $('ek-o').textContent = jahr; const alle = L27.flatMap(g => Object.values(E[k]?.[g] || {})).sort((a, b) => a - b), gr = [.2, .4, .6, .8].map(q => alle[Math.floor(q * (alle.length - 1))]), S = SEQ();
    const farbe = v => S[1 + gr.filter(g => v > g).length + (gr.filter(g => v > g).length >= 2 ? 1 : 0)];
    Object.entries(pfade).forEach(([g, p]) => { const v = L27.includes(g) ? ew(k, g, jahr) : null; p.setAttribute('fill', v == null ? css('--grid') : farbe(v)); });
    $('ek-leg').innerHTML = [0, 1, 2, 3, 4].map(i => `<span><i style="background:${farbe(i === 0 ? -1e9 : gr[i - 1] + 1e-9)}"></i>${i === 0 ? 'bis ' + fmt(gr[0], 1) : i === 4 ? 'ab ' + fmt(gr[3], 1) : fmt(gr[i - 1], 1) + '–' + fmt(gr[i], 1)}</span>`).join('') + `<span>${IND[k][1]}</span>`;
    const r = L27.map(g => [g, ew(k, g, jahr)]).filter(q => q[1] != null).sort((a, b) => b[1] - a[1]), de = r.findIndex(q => q[0] === 'DE');
    $('ek-liste').innerHTML = `<h4>${IND[k][0]} ${jahr}</h4><ol>${r.map(([g, v]) => `<li${g === 'DE' ? ' style="font-weight:700"' : ''}><span class="nm">${EUL[g]}</span><span>${fmt(v, 1)}</span></li>`).join('')}</ol>`;
    $('ek-befund').innerHTML = `${IND[k][0]} ${jahr}: vorn <b>${EUL[r[0][0]]}</b> (${fmt(r[0][1], 1)} ${IND[k][1]}), hinten ${EUL[r.at(-1)[0]]} (${fmt(r.at(-1)[1], 1)}). Deutschland: Platz <b>${de + 1}</b> von ${r.length} (${fmt(r[de]?.[1], 1)}). Mit ▶ durch die Jahre laufen lassen.`; };
  svg.appendChild(netzG); $('ek-netz').onchange = e => { netzG.style.display = e.target.checked ? '' : 'none'; };
  $('ek-i').onchange = e => { k = e.target.value; zeichne(); }; $('ek-j').oninput = e => { jahr = +e.target.value; zeichne(); };
  $('ek-play').onclick = () => { if (lauf) { clearInterval(lauf); lauf = null; $('ek-play').textContent = '▶ Abspielen'; return; } jahr = 2010; $('ek-play').textContent = '❚❚ Anhalten'; lauf = setInterval(() => { $('ek-j').value = jahr; zeichne(); if (++jahr > 2024) { clearInterval(lauf); lauf = null; $('ek-play').textContent = '▶ Abspielen'; } }, 800); };
  zeichne();
})();

// ── 86) Strompreis-Bestandteile ──
(() => {
  const K = E.komp, svg = $('sb'), T = [['NRG_SUP', 'Energie und Vertrieb', '--s1'], ['NETC', 'Netzentgelte', '--s3'], ['TAX_FEE_LEV_CHRG', 'Steuern, Abgaben, Umlagen', '--s2'], ['VAT', 'Mehrwertsteuer', '--s4']];
  $('sb-leg').innerHTML = T.map(([, n, f]) => `<span><i style="background:var(${f})"></i>${n}</span>`).join('');
  const jahr = Math.max(...Object.values(K).flatMap(d => Object.keys(d).map(Number)).filter(j => Object.keys(K).filter(k => K[k][j] != null).length > 60));
  const R = L27.map(g => [g, T.map(([c]) => (K[`${g}|${c}`]?.[jahr] ?? null))]).filter(r => r[1].some(v => v != null)).map(([g, v]) => [g, v.map(x => (x || 0) * 100)]).sort((a, b) => b[1].reduce((s, x) => s + x, 0) - a[1].reduce((s, x) => s + x, 0));
  const ml = 110, zh = 21, lo = Math.min(0, ...R.map(r => r[1].filter(v => v < 0).reduce((s, v) => s + v, 0))), hi = Math.max(...R.map(r => r[1].filter(v => v > 0).reduce((s, v) => s + v, 0))), xT = nice(lo, hi, 8), x = v => ml + (v - xT[0]) / (xT.at(-1) - xT[0]) * (1180 - ml - 60);
  svg.setAttribute('viewBox', `0 0 1180 ${R.length * zh + 40}`);
  xT.forEach(v => { el('line', {x1: x(v), x2: x(v), y1: 4, y2: R.length * zh + 6, stroke: v === 0 ? 'var(--text3)' : 'var(--grid)'}, svg); el('text', {x: x(v), y: R.length * zh + 22, 'text-anchor': 'middle'}, svg).textContent = `${v} ct`; });
  R.forEach(([g, v], i) => { const y = 6 + i * zh; let pos = 0, neg = 0; el('text', {x: ml - 8, y: y + 13, 'text-anchor': 'end', class: g === 'DE' ? 'lbl-b' : 'lbl'}, svg).textContent = EUL[g];
    v.forEach((w, j) => { if (!w) return; const a = w > 0 ? pos : neg + w, b = w > 0 ? pos + w : neg; if (w > 0) pos += w; else neg += w;
      const r = el('rect', {x: x(a), y: y + 2, width: Math.max(1, x(b) - x(a) - 1), height: zh - 5, rx: 2, fill: `var(${T[j][2]})`, opacity: w < 0 ? .5 : 1}, svg);
      hover(r, () => `<b>${EUL[g]} ${jahr}</b><br>` + T.map(([, n], q) => `${n}: ${fmt(v[q], 1)} ct`).join('<br>') + `<br><b>zusammen ${fmt(v.reduce((s, z) => s + z, 0), 1)} ct/kWh</b>`); });
    el('text', {x: x(pos) + 6, y: y + 13, class: 'lbl'}, svg).textContent = fmt(v.reduce((s, z) => s + z, 0), 1); });
  const de = R.find(r => r[0] === 'DE'); const rang = R.findIndex(r => r[0] === 'DE') + 1;
  $('sb-befund').innerHTML = de ? `${jahr} zahlten deutsche Haushalte <b>${fmt(de[1].reduce((s, z) => s + z, 0), 1)} ct/kWh</b> – ${rang === 1 ? 'der höchste Preis in der EU' : `Rang ${rang} von ${R.length}`}. Davon ${fmt(de[1][0], 1)} ct für Energie und Vertrieb, <b>${fmt(de[1][1], 1)} ct Netzentgelte</b> und ${fmt(de[1][2] + de[1][3], 1)} ct Steuern, Abgaben und Mehrwertsteuer. Die Netzentgelte gehören zu den höchsten in Europa.` : '';
})();

// ── 87) Energiemix in Klötzen ──
(() => {
  const M = E.mix, T = [['C0000X0350-0370', 'Kohle, Ölschiefer, Torf', '--q-stein', 'stein'], ['O4000XBIO', 'Öl', '--s4', 'oel'], ['G3000', 'Erdgas', '--q-gas', 'gas'], ['N900H', 'Kernenergie', '--q-kern', 'kern'], ['RA000', 'Erneuerbare', '--q-bio', 'bio'], ['REST', 'Sonstiges', '--ref', null]];
  $('mx-leg').innerHTML = T.map(([, n, f, ik]) => `<span>${ik ? ikonSvg(ik, 16, {marker: true, farbe: `var(${f})`}) : `<i style="background:var(${f})"></i>`} ${n}</span>`).join('');
  const jahr = Object.keys(M['DE|TOTAL'] || {}).at(-1);
  const R = L27.map(g => { const tot = M[`${g}|TOTAL`]?.[jahr]; if (!tot) return null; const t = T.map(([c]) => c === 'REST' ? null : Math.max(0, M[`${g}|${c}`]?.[jahr] || 0)); t[0] += Math.max(0, M[`${g}|S2000`]?.[jahr] || 0) + Math.max(0, M[`${g}|P1000`]?.[jahr] || 0); t[5] = Math.max(0, tot - t.slice(0, 5).reduce((a, b) => a + b, 0));
    const s = t.reduce((a, b) => a + b, 0), p = t.map(v => v / s * 100), z = p.map(Math.floor); let r = 100 - z.reduce((a, b) => a + b, 0); p.map((v, i) => [v - z[i], i]).sort((a, b) => b[0] - a[0]).slice(0, r).forEach(([, i]) => z[i]++);
    return [g, z, p]; }).filter(Boolean).sort((a, b) => (b[1][0] + b[1][1] + b[1][2]) - (a[1][0] + a[1][1] + a[1][2]));
  const box = $('mx'); R.forEach(([g, z, p]) => { const d = document.createElement('div'), svg = el('svg', {viewBox: '0 0 100 100'}); d.appendChild(svg); let n = 0;
    z.forEach((k, i) => { for (let a = 0; a < k; a++, n++) { const r = el('rect', {x: (n % 10) * 10 + .8, y: Math.floor(n / 10) * 10 + .8, width: 8.4, height: 8.4, rx: 1.5, fill: `var(${T[i][2]})`}, svg); hover(r, () => `<b>${EUL[g]} ${jahr}</b><br>` + T.map(([, nm], q) => `${nm}: ${fmt(p[q], 1)} %`).join('<br>')); } });
    d.insertAdjacentHTML('beforeend', `<div class="j" style="${g === 'DE' ? 'color:var(--s2)' : ''}">${EUL[g]}</div>`); box.appendChild(d); });
  const de = R.find(r => r[0] === 'DE');
  $('mx-befund').innerHTML = `${jahr}: Am stärksten von fossiler Energie abhängig ist <b>${EUL[R[0][0]]}</b> (${R[0][1][0] + R[0][1][1] + R[0][1][2]} von 100 Klötzen), am wenigsten <b>${EUL[R.at(-1)[0]]}</b> (${R.at(-1)[1][0] + R.at(-1)[1][1] + R.at(-1)[1][2]}). Deutschland: ${de[1][0] + de[1][1] + de[1][2]} fossile Klötze, ${de[1][4]} erneuerbare – über alle Sektoren, nicht nur beim Strom.`;
})();

// ── Hilfe: Hantel-Diagramm Ländervergleich ──
function hantel(id, k, j0, farbeNeu, einh, besser, extra) {
  const svg = $(id), jn = letztesJahr(k), R = L27.map(g => [g, ew(k, g, j0), letzt(k, g)[0]]).filter(r => r[2] != null).sort((a, b) => b[2] - a[2]);
  const vs = R.flatMap(r => [r[1], r[2]]).filter(v => v != null), xT = nice(Math.min(0, ...vs), Math.max(...vs)), ml = 110, zh = 21, x = v => ml + (v - xT[0]) / (xT.at(-1) - xT[0]) * (560 - ml - 50);
  svg.setAttribute('viewBox', `0 0 560 ${R.length * zh + 36}`);
  xT.forEach(v => { el('line', {x1: x(v), x2: x(v), y1: 4, y2: R.length * zh + 6, stroke: v === 0 ? 'var(--text3)' : 'var(--grid)'}, svg); el('text', {x: x(v), y: R.length * zh + 22, 'text-anchor': 'middle'}, svg).textContent = fmt(v, 0); });
  R.forEach(([g, a, b], i) => { const y = 14 + i * zh; el('text', {x: ml - 8, y: y + 4, 'text-anchor': 'end', class: g === 'DE' ? 'lbl-b' : 'lbl'}, svg).textContent = EUL[g];
    if (a != null) { el('line', {x1: x(a), x2: x(b), y1: y, y2: y, stroke: 'var(--ref)', 'stroke-width': 2.5}, svg); el('circle', {cx: x(a), cy: y, r: 4.5, fill: 'var(--ref)'}, svg); }
    const c = el('circle', {cx: x(b), cy: y, r: 6, fill: g === 'DE' ? 'var(--s2)' : `var(${farbeNeu})`, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg);
    hover(c, () => `<b>${EUL[g]}</b><br>${j0}: ${fmt(a, 1)} ${einh}<br>zuletzt (${letzt(k, g)[1]}): ${fmt(b, 1)} ${einh}`); el('text', {x: x(Math.max(a ?? b, b)) + 9, y: y + 4, class: 'lbl', style: 'font-size:10px'}, svg).textContent = fmt(b, 1); });
  return {R, jn};
}

// ── 88–89) Energiearmut, Importabhängigkeit ──
(() => {
  const {R, jn} = hantel('ea', 'kalt', 2019, '--s8', '%'); const de = R.find(r => r[0] === 'DE'), rang = R.findIndex(r => r[0] === 'DE') + 1;
  $('ea-befund').innerHTML = `${jn}: Am häufigsten frieren Menschen in <b>${EUL[R[0][0]]}</b> (${fmt(R[0][2], 0)} %), am seltensten in ${EUL[R.at(-1)[0]]} (${fmt(R.at(-1)[2], 1)} %). In Deutschland können <b>${fmt(de[2], 1)} %</b> ihre Wohnung nicht angemessen heizen – ${de[1] != null ? (de[2] > de[1] ? `mehr als 2019 (${fmt(de[1], 1)} %)` : `weniger als 2019 (${fmt(de[1], 1)} %)`) : ''}.`;
  const I = hantel('ia', 'abh', 2010, '--s1', '%'); const d2 = I.R.find(r => r[0] === 'DE');
  $('ia-befund').innerHTML = `Am abhängigsten von Energieimporten sind <b>${EUL[I.R[0][0]]}</b> (${fmt(I.R[0][2], 0)} %) und ${EUL[I.R[1][0]]}, am wenigsten ${EUL[I.R.at(-1)[0]]} (${fmt(I.R.at(-1)[2], 0)} %). Deutschland: <b>${fmt(d2[2], 0)} %</b> (2010: ${fmt(d2[1], 0)} %).`;
})();

// ── 90) Entkopplung ──
(() => {
  const svg = $('ek2'); let g = 'DE';
  $('ek2-land').innerHTML = L27.map(q => `<option value="${q}" ${q === g ? 'selected' : ''}>${EUL[q]}</option>`).join('');
  const zeichne = () => { svg.innerHTML = ''; const idx = (k, land) => { const b = ew(k, land, 2010); const r = []; for (let j = 2010; j <= 2024; j++) { const v = ew(k, land, j); r.push(v != null && b ? v / b * 100 : null); } return r; };
    const S = [['bip', g, '--s1', 2.5], ['thg', g, '--s2', 2.5], ['bip', 'EU27_2020', '--ref', 1.5], ['thg', 'EU27_2020', '--ref', 1.5]], R = S.map(([k, l]) => idx(k, l)), alle = R.flat().filter(v => v != null);
    const A = achsen(svg, {xT: [2010, 2024], xTicks: [2010, 2014, 2018, 2022], xFmt: v => v, yT: nice(Math.min(...alle), Math.max(...alle)), yLbl: 'Index 2010 = 100', m: {l: 40, r: 70, t: 24, b: 30}});
    el('line', {x1: A.x(2010), x2: A.x(2024), y1: A.y(100), y2: A.y(100), stroke: 'var(--axis)'}, svg);
    S.forEach(([k, l, f, w], i) => { const r = R[i]; el('path', {d: linie(r.map((v, j) => [A.x(2010 + j), v == null ? null : A.y(v)])), fill: 'none', stroke: `var(${f})`, 'stroke-width': w, 'stroke-dasharray': l === 'EU27_2020' && k === 'thg' ? '5 4' : ''}, svg);
      const li = r.length - 1 - [...r].reverse().findIndex(v => v != null); if (l !== 'EU27_2020') el('text', {x: A.x(2010 + li) + 5, y: A.y(r[li]) + 4, class: 'lbl-b'}, svg).textContent = `${k === 'bip' ? 'BIP' : 'THG'} ${fmt(r[li], 0)}`; });
    const sw = A.x(2011) - A.x(2010); for (let j = 2010; j <= 2024; j++) { const i = j - 2010, c = el('rect', {x: A.x(j) - sw / 2, y: 24, width: sw, height: 276, fill: 'transparent'}, svg);
      hover(c, () => `<b>${EUL[g]} ${j}</b><br>BIP je Kopf (Index): ${fmt(R[0][i], 0)}<br>Treibhausgase je Kopf (Index): ${fmt(R[1][i], 0)}<br>EU BIP je Kopf (Index): ${fmt(R[2][i], 0)}<br>EU Treibhausgase je Kopf (Index): ${fmt(R[3][i], 0)}`); }
    const b = R[0].filter(v => v != null).at(-1), t = R[1].filter(v => v != null).at(-1);
    $('ek2-befund').innerHTML = `${EUL[g]} seit 2010: Wirtschaftsleistung je Kopf <b>${b >= 100 ? '+' : ''}${fmt(b - 100, 0)} %</b>, Treibhausgase je Kopf <b>${fmt(t - 100, 0)} %</b>. ${b > 100 && t < 100 ? 'Wachstum und Emissionen haben sich entkoppelt.' : 'Eine Entkopplung ist hier nicht zu sehen.'} Land wählen zum Vergleich; grau: EU.`; };
  $('ek2-land').onchange = e => { g = e.target.value; zeichne(); }; zeichne();
})();

// ── 91) E-Autos ──
(() => {
  const svg = $('ea2'), k = 'bev_neu', J = Array.from({length: 13}, (_, i) => 2013 + i).filter(j => L27.some(g => ew(k, g, j) != null));
  const alle = L27.flatMap(g => J.map(j => ew(k, g, j)).filter(v => v != null)), A = achsen(svg, {xT: [J[0], J.at(-1)], xTicks: J.filter(j => j % 2 === 1), xFmt: v => v, yT: nice(0, Math.max(...alle)), yFmt: v => `${v} %`, m: {l: 40, r: 80, t: 16, b: 30}});
  const top = L27.map(g => [g, letzt(k, g)[0] || 0]).sort((a, b) => b[1] - a[1]), hl = {DE: '--s2', [top[0][0]]: '--s1', [top[1][0]]: '--s3'};
  [...L27].sort((a, b) => (a in hl) - (b in hl)).forEach(g => { const pts = J.map(j => [A.x(j), ew(k, g, j) == null ? null : A.y(ew(k, g, j))]), f = hl[g] ? `var(${hl[g]})` : 'var(--ref)';
    const p = el('path', {d: linie(pts), fill: 'none', stroke: f, 'stroke-width': hl[g] ? 2.6 : 1.2, opacity: hl[g] ? 1 : .6}, svg); hover(p, () => `<b>${EUL[g]}</b><br>zuletzt ${fmt(letzt(k, g)[0], 1)} % E-Autos an Neuzulassungen`);
    if (hl[g]) { const l = letzt(k, g); el('text', {x: A.x(l[1]) + 5, y: A.y(l[0]) + 4, class: 'lbl-b'}, svg).textContent = `${EUL[g]} ${fmt(l[0], 0)} %`; } });
  const de = letzt(k, 'DE'), rang = top.findIndex(t => t[0] === 'DE') + 1;
  $('ea2-befund').innerHTML = `Vorn: <b>${EUL[top[0][0]]}</b> mit ${fmt(top[0][1], 0)} % reinen E-Autos an den Neuzulassungen, dann ${EUL[top[1][0]]}. Deutschland: <b>${fmt(de[0], 1)} %</b> (${de[1]}), Platz ${rang} von ${top.length}.`;
})();

// ── 92) Industrie gegen Haushalt ──
(() => {
  const svg = $('ih'), j = Math.min(letztesJahr('strom_hh'), letztesJahr('strom_ind')), R = L27.map(g => [g, ew('strom_hh', g, j), ew('strom_ind', g, j)]).filter(r => r[1] != null && r[2] != null);
  const A = achsen(svg, {xT: nice(0, Math.max(...R.map(r => r[1]))), yT: nice(0, Math.max(...R.map(r => r[2]))), xLbl: `Haushalte, ct/kWh (${j})`, yLbl: 'Industrie, ct/kWh', m: {l: 40, r: 16, t: 24, b: 40}});
  const mx = Math.max(...R.map(r => r[1])); for (const [f, t] of [[1, 'gleich'], [.5, 'halb so viel']]) { el('line', {x1: A.x(0), y1: A.y(0), x2: A.x(mx), y2: A.y(mx * f), stroke: 'var(--ref)', 'stroke-dasharray': '5 4'}, svg); el('text', {x: A.x(mx) - 4, y: A.y(mx * f) - 6, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = t; }
  R.forEach(([g, h, i]) => { const c = el('circle', {cx: A.x(h), cy: A.y(i), r: 6, fill: g === 'DE' ? 'var(--s2)' : 'var(--s1)', 'fill-opacity': .75, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg); hover(c, () => `<b>${EUL[g]} ${j}</b><br>Haushalte ${fmt(h, 1)} ct · Industrie ${fmt(i, 1)} ct<br>Industrie zahlt ${fmt(i / h * 100, 0)} % des Haushaltspreises`);
    el('text', {x: A.x(h) + 8, y: A.y(i) + 4, class: g === 'DE' ? 'lbl-b' : 'lbl', style: 'font-size:10px'}, svg).textContent = g; });
  const q = R.map(r => [r[0], r[2] / r[1]]).sort((a, b) => a[1] - b[1]), de = q.find(x => x[0] === 'DE');
  $('ih-befund').innerHTML = `Im Verhältnis am stärksten entlastet ist die Industrie in <b>${EUL[q[0][0]]}</b> (zahlt ${fmt(q[0][1] * 100, 0)} % des Haushaltspreises), am wenigsten in ${EUL[q.at(-1)[0]]} (${fmt(q.at(-1)[1] * 100, 0)} %). Deutschland: <b>${fmt(de[1] * 100, 0)} %</b>.`;
})();

// ── 93–95) Gaspreise, Energiesteuern, Produktivität ──
(() => {
  const G = hantel('gp', 'gas_hh', 2019, '--q-gas', 'ct/kWh'), de = G.R.find(r => r[0] === 'DE');
  $('gp-befund').innerHTML = `${ikonSvg('gas', 18, {marker: true})} Am teuersten ist Gas für Haushalte in <b>${EUL[G.R[0][0]]}</b> (${fmt(G.R[0][2], 1)} ct/kWh), am billigsten in ${EUL[G.R.at(-1)[0]]} (${fmt(G.R.at(-1)[2], 1)} ct). Deutschland: <b>${fmt(de[2], 1)} ct</b>, 2019 waren es ${fmt(de[1], 1)} ct – ${fmt((de[2] / de[1] - 1) * 100, 0)} % mehr.`;
  const balken = (id, k, f, einh, dez) => { const svg = $(id), [, j] = letzt(k, 'DE'), R = L27.map(g => [g, letzt(k, g)[0]]).filter(r => r[1] != null).sort((a, b) => b[1] - a[1]), ml = 110, zh = 21, max = Math.max(...R.map(r => r[1]));
    svg.setAttribute('viewBox', `0 0 560 ${R.length * zh + 10}`);
    R.forEach(([g, v], i) => { const y = 4 + i * zh; el('text', {x: ml - 8, y: y + 13, 'text-anchor': 'end', class: g === 'DE' ? 'lbl-b' : 'lbl'}, svg).textContent = EUL[g];
      const r = el('rect', {x: ml, y: y + 2, width: v / max * (560 - ml - 60), height: zh - 6, rx: 3, fill: g === 'DE' ? 'var(--s2)' : `var(${f})`}, svg); hover(r, () => `<b>${EUL[g]}</b><br>${fmt(v, dez)} ${einh}`);
      el('text', {x: ml + v / max * (560 - ml - 60) + 6, y: y + 13, class: 'lbl', style: 'font-size:10.5px'}, svg).textContent = fmt(v, dez); });
    return {R, j}; };
  const S = balken('es', 'steuer', '--s7', '% des BIP', 2), ds = S.R.findIndex(r => r[0] === 'DE');
  $('es-befund').innerHTML = `Am meisten Energiesteuern im Verhältnis zur Wirtschaftsleistung erhebt <b>${EUL[S.R[0][0]]}</b> (${fmt(S.R[0][1], 1)} % des BIP), am wenigsten ${EUL[S.R.at(-1)[0]]}. Deutschland: ${fmt(S.R[ds][1], 2)} %, Platz ${ds + 1} von ${S.R.length}.`;
  const Pd = balken('ep', 'prod', '--s3', '€ je kg Öläquivalent', 1), dp = Pd.R.findIndex(r => r[0] === 'DE');
  $('ep-befund').innerHTML = `Am meisten Wirtschaftsleistung je Einheit Energie erzeugen <b>${EUL[Pd.R[0][0]]}</b> und ${EUL[Pd.R[1][0]]}. Deutschland liegt mit ${fmt(Pd.R[dp][1], 1)} € je kg Öläquivalent auf Platz <b>${dp + 1}</b> von ${Pd.R.length}.`;
})();

// ── 96) Endenergie je Kopf nach Sektor ──
(() => {
  const F = E.fc, svg = $('fc'), T = [['FC_IND_E', 'Industrie', '--s1'], ['FC_TRA_E', 'Verkehr', '--s2'], ['FC_OTH_HH_E', 'Haushalte', '--s3'], ['FC_OTH_CP_E', 'Gewerbe und Dienstleistungen', '--s4']];
  $('fc-leg').innerHTML = T.map(([, n, f]) => `<span><i style="background:var(${f})"></i>${n}</span>`).join('');
  const j = Object.keys(F['DE|FC_IND_E'] || {}).at(-1);
  const R = L27.map(g => { const b = ew('bev', g, j) || letzt('bev', g)[0]; if (!b) return null; return [g, T.map(([c]) => (F[`${g}|${c}`]?.[j] || 0) * 11.63 * 1000 / b)]; }).filter(Boolean).sort((a, b) => b[1].reduce((s, v) => s + v, 0) - a[1].reduce((s, v) => s + v, 0));
  const A = achsen(svg, {xT: [-0.5, R.length - .5], xTicks: R.map((_, i) => i), xFmt: i => R[i][0], yT: nice(0, Math.max(...R.map(r => r[1].reduce((s, v) => s + v, 0)))), yLbl: 'MWh je Einwohner und Jahr', m: {l: 40, r: 10, t: 24, b: 30}});
  const bw = (A.x(1) - A.x(0)) * .72;
  R.forEach(([g, v], i) => { let s = 0; v.forEach((w, q) => { const r = el('rect', {x: A.x(i) - bw / 2, y: A.y(s + w), width: bw, height: A.y(s) - A.y(s + w), fill: g === 'DE' ? mischen(css(T[q][2]), '#000000', .15) : `var(${T[q][2]})`, stroke: g === 'DE' ? 'var(--text)' : 'var(--surface)', 'stroke-width': g === 'DE' ? 1 : .6}, svg); s += w;
      hover(r, () => `<b>${EUL[g]} ${j}</b><br>` + T.map(([, n], z) => `${n}: ${fmt(v[z], 1)} MWh`).join('<br>') + `<br><b>zusammen ${fmt(v.reduce((a, b) => a + b, 0), 1)} MWh je Kopf</b>`); }); });
  const de = R.find(r => r[0] === 'DE'), rang = R.findIndex(r => r[0] === 'DE') + 1;
  $('fc-befund').innerHTML = `${j} verbrauchte ein Einwohner Deutschlands <b>${fmt(de[1].reduce((a, b) => a + b, 0), 0)} MWh</b> Endenergie (Platz ${rang} von ${R.length}), davon ${fmt(de[1][2], 1)} MWh im Haushalt. An der Spitze: ${EUL[R[0][0]]} (Tanktourismus), ${EUL[R[1][0]]}; am wenigsten: ${EUL[R.at(-1)[0]]}.`;
})();

// ── 97–98) Korrelationsmatrix und EU-Werkstatt ──
const EWS = {y: 'kalt', x: 'strom_hh', bip: false};
const ewRechne = () => { const svg = $('ew'); svg.innerHTML = ''; const R = L27.map(g => [g, letzt(EWS.y, g)[0], letzt(EWS.x, g)[0], letzt('bip', g)[0]]).filter(r => r[1] != null && r[2] != null && r[3] != null);
  let px = R.map(r => r[2]), py = R.map(r => r[1]); const roh = olsJS(py, [px]); let m = roh;
  if (EWS.bip) { const b = R.map(r => r[3]); m = olsJS(py, [px, b]); const ry = olsJS(py, [b]).res, rx = olsJS(px, [b]).res, my = mittelw(py), mx = mittelw(px); py = ry.map(v => v + my); px = rx.map(v => v + mx); }
  const A = achsen(svg, {xT: nice(Math.min(...px), Math.max(...px)), yT: nice(Math.min(...py), Math.max(...py)), xLbl: `${IND[EWS.x][0]} (${IND[EWS.x][1]})${EWS.bip ? ', bereinigt' : ''}`, yLbl: `${IND[EWS.y][0]} (${IND[EWS.y][1]})${EWS.bip ? ', bereinigt' : ''}`, m: {l: 46, r: 16, t: 24, b: 40}});
  const b = m.b[1], mx = mittelw(px), my = mittelw(py), x0 = Math.min(...px), x1 = Math.max(...px);
  el('line', {x1: A.x(x0), y1: A.y(my + b * (x0 - mx)), x2: A.x(x1), y2: A.y(my + b * (x1 - mx)), stroke: 'var(--text)', 'stroke-dasharray': '6 4', 'stroke-width': 2}, svg);
  R.forEach((r, i) => { const c = el('circle', {cx: A.x(px[i]), cy: A.y(py[i]), r: 6, fill: r[0] === 'DE' ? 'var(--s2)' : 'var(--s1)', 'fill-opacity': .75, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg); hover(c, () => `<b>${EUL[r[0]]}</b><br>${IND[EWS.y][0]}: ${fmt(r[1], 1)}<br>${IND[EWS.x][0]}: ${fmt(r[2], 1)}`);
    el('text', {x: A.x(px[i]) + 8, y: A.y(py[i]) + 4, class: r[0] === 'DE' ? 'lbl-b' : 'lbl', style: 'font-size:10px'}, svg).textContent = r[0]; });
  const se = m.se[1], sig = Math.abs(b / se) > 1.96;
  $('ew-erg').innerHTML = `Je 1 ${IND[EWS.x][1]} mehr ${IND[EWS.x][0]}: <b>${b >= 0 ? '+' : ''}${fmt(b, 2)} ${IND[EWS.y][1]}</b> ${IND[EWS.y][0]}${EWS.bip ? ' (bei gleicher Wirtschaftsleistung)' : ''} · ${sig ? 'deutlich' : 'nicht klar von null zu unterscheiden'} · Modell erklärt ${fmt(m.r2 * 100, 0)} % · ${R.length} Länder${EWS.bip ? `<br>Ohne Bereinigung: ${roh.b[1] >= 0 ? '+' : ''}${fmt(roh.b[1], 2)}` : ''}`;
  $('ew-befund').innerHTML = `Mit 27 Ländern lassen sich keine Ursachen beweisen, aber Muster prüfen. Voreinstellung: Frieren mehr Menschen, wo Strom teurer ist? Mit „Wirtschaftsleistung herausrechnen“ sieht man, ob dahinter eigentlich Armut steckt.`; };
(() => {
  const K = Object.keys(IND), svg = $('km'), n = K.length, ml = 150, mt = 120, cs = (560 - ml - 6) / n;
  svg.setAttribute('viewBox', `0 0 560 ${mt + n * cs + 8}`);
  const v = k => L27.map(g => letzt(k, g)[0]), kor = (a, b) => { const A = v(a), B = v(b), P = A.map((x, i) => [x, B[i]]).filter(p => p[0] != null && p[1] != null); const ma = mittelw(P.map(p => p[0])), mb = mittelw(P.map(p => p[1])); let s = 0, sa = 0, sb = 0; P.forEach(([x, y]) => { s += (x - ma) * (y - mb); sa += (x - ma) ** 2; sb += (y - mb) ** 2; }); return s / Math.sqrt(sa * sb); };
  const paare = [];
  K.forEach((a, i) => { el('text', {x: ml - 6, y: mt + i * cs + cs * .65, 'text-anchor': 'end', class: 'lbl', style: 'font-size:10px'}, svg).textContent = IND[a][0];
    el('text', {x: 0, y: 0, class: 'lbl', style: 'font-size:10px', transform: `translate(${ml + i * cs + cs * .6},${mt - 6}) rotate(-55)`}, svg).textContent = IND[a][0];
    K.forEach((b, j) => { const r = i === j ? 1 : kor(a, b); if (i < j) paare.push([a, b, r]);
      const q = el('rect', {x: ml + j * cs + .5, y: mt + i * cs + .5, width: cs - 1, height: cs - 1, rx: 2, fill: mischen(css('--div-mid'), css(r >= 0 ? '--div-pos' : '--div-neg'), Math.abs(r)), style: 'cursor:pointer'}, svg);
      hover(q, () => `<b>${IND[a][0]} – ${IND[b][0]}</b><br>r = ${fmt(r, 2)}<br>Klick: in der Werkstatt öffnen`);
      q.addEventListener('click', () => { if (i === j) return; EWS.y = a; EWS.x = b; $('ew-y').value = a; $('ew-x').value = b; ewRechne(); $('k98').scrollIntoView({behavior: 'smooth', block: 'start'}); }); }); });
  paare.sort((a, b) => Math.abs(b[2]) - Math.abs(a[2]));
  $('km-befund').innerHTML = `Am engsten hängen in Europa <b>${IND[paare[0][0]][0]}</b> und <b>${IND[paare[0][1]][0]}</b> zusammen (r = ${fmt(paare[0][2], 2)}), danach ${IND[paare[1][0]][0]} und ${IND[paare[1][1]][0]} (r = ${fmt(paare[1][2], 2)}). Ein Klick auf ein Feld öffnet das Paar in der Werkstatt.`;
  const sel = (id, k) => $(id).innerHTML = K.map(q => `<option value="${q}" ${q === k ? 'selected' : ''}>${IND[q][0]}</option>`).join('');
  sel('ew-y', EWS.y); sel('ew-x', EWS.x); $('ew-y').onchange = e => { EWS.y = e.target.value; ewRechne(); }; $('ew-x').onchange = e => { EWS.x = e.target.value; ewRechne(); };
  $('ew-bip').onclick = () => { EWS.bip = !EWS.bip; $('ew-bip').classList.toggle('an', EWS.bip); ewRechne(); }; ewRechne();
})();

// ── 99) Energiewende-Index ──
(() => {
  const K = [['ee_ges', 1], ['abh', -1], ['thg', -1], ['kalt', -1], ['strom_hh', -1], ['bev_neu', 1]], gew = Object.fromEntries(K.map(([k]) => [k, 1])), svg = $('ix');
  $('ix-regler').innerHTML = K.map(([k, s]) => `<label>${IND[k][0]} ${s > 0 ? '↑' : '↓'} <output id="ix-o-${k}">1</output><input type="range" id="ix-${k}" min="0" max="3" step="0.5" value="1"></label>`).join('');
  const z = {}; K.forEach(([k, s]) => { const v = L27.map(g => letzt(k, g)[0]), ok = v.filter(x => x != null), m = mittelw(ok), sd = sdv(ok); L27.forEach((g, i) => (z[g] ||= {})[k] = v[i] == null ? 0 : s * (v[i] - m) / sd); });
  const zeichne = () => { svg.innerHTML = ''; const sw = Object.values(gew).reduce((a, b) => a + b, 0) || 1;
    const R = L27.map(g => [g, K.reduce((a, [k]) => a + gew[k] * z[g][k], 0) / sw]).sort((a, b) => b[1] - a[1]), ml = 110, zh = 21, mx = Math.max(...R.map(r => Math.abs(r[1]))), x0 = ml + (560 - ml - 20) / 2, sx = v => x0 + v / mx * (560 - ml - 40) / 2;
    svg.setAttribute('viewBox', `0 0 560 ${R.length * zh + 10}`); el('line', {x1: x0, x2: x0, y1: 0, y2: R.length * zh + 4, stroke: 'var(--text3)'}, svg);
    R.forEach(([g, v], i) => { const y = 4 + i * zh; el('text', {x: ml - 8, y: y + 13, 'text-anchor': 'end', class: g === 'DE' ? 'lbl-b' : 'lbl'}, svg).textContent = `${i + 1}. ${EUL[g]}`;
      const r = el('rect', {x: Math.min(x0, sx(v)), y: y + 2, width: Math.abs(sx(v) - x0), height: zh - 6, rx: 3, fill: g === 'DE' ? 'var(--s2)' : v >= 0 ? 'var(--div-pos)' : 'var(--div-neg)'}, svg);
      hover(r, () => `<b>${EUL[g]}</b> – Platz ${i + 1}<br>` + K.map(([k]) => `${IND[k][0]}: ${fmt(letzt(k, g)[0], 1)} ${IND[k][1]}`).join('<br>')); });
    const d = R.findIndex(r => r[0] === 'DE') + 1;
    $('ix-befund').innerHTML = `Mit diesen Gewichten liegt <b>${EUL[R[0][0]]}</b> vorn, Deutschland auf <b>Platz ${d}</b> von 27. Regler verschieben: Wer Versorgungssicherheit (Importabhängigkeit) wichtiger nimmt als Klimaschutz, bekommt eine andere Rangliste.`; };
  K.forEach(([k]) => $('ix-' + k).addEventListener('input', e => { gew[k] = +e.target.value; $('ix-o-' + k).textContent = fmt(gew[k], 1); zeichne(); })); zeichne();
})();

// ── 100) Rangplätze eines Landes ──
(() => {
  const svg = $('ra'), K = Object.keys(IND).filter(k => IND[k][2] !== 0); let g = 'DE';
  $('ra-land').innerHTML = L27.map(q => `<option value="${q}" ${q === g ? 'selected' : ''}>${EUL[q]}</option>`).join('');
  const zeichne = () => { svg.innerHTML = ''; const ml = 190, W = 560, zh = 40, x = q => ml + q * (W - ml - 60);
    svg.setAttribute('viewBox', `0 0 560 ${K.length * zh + 30}`); el('text', {x: x(0), y: 12}, svg).textContent = 'Platz 27'; el('text', {x: x(1), y: 12, 'text-anchor': 'end'}, svg).textContent = 'Platz 1';
    const plaetze = [];
    K.forEach((k, i) => { const y = 34 + i * zh, R = L27.map(q => [q, letzt(k, q)[0]]).filter(r => r[1] != null).sort((a, b) => IND[k][2] * (a[1] - b[1])), n = R.length;
      el('text', {x: ml - 10, y: y + 4, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = IND[k][0];
      R.forEach(([q], j) => { const t = el('line', {x1: x(j / (n - 1)), x2: x(j / (n - 1)), y1: y - 8, y2: y + 8, stroke: 'var(--axis)', 'stroke-width': 2}, svg); hover(t, () => `${EUL[q]}: ${fmt(letzt(k, q)[0], 1)} ${IND[k][1]}`); });
      const j = R.findIndex(r => r[0] === g); if (j < 0) return; const platz = n - j; plaetze.push([k, platz, n]);
      const c = el('circle', {cx: x(j / (n - 1)), cy: y, r: 7, fill: 'var(--s2)', stroke: 'var(--surface)', 'stroke-width': 2}, svg); hover(c, () => `<b>${EUL[g]}</b><br>${IND[k][0]}: ${fmt(R[j][1], 1)} ${IND[k][1]}<br>Platz ${platz} von ${n}`);
      el('text', {x: W - 50, y: y + 4, class: 'lbl-b'}, svg).textContent = `${platz}.`; });
    plaetze.sort((a, b) => a[1] - b[1]);
    $('ra-befund').innerHTML = `${EUL[g]} steht am besten da bei <b>${IND[plaetze[0][0]][0]}</b> (Platz ${plaetze[0][1]}), am schlechtesten bei <b>${IND[plaetze.at(-1)[0]][0]}</b> (Platz ${plaetze.at(-1)[1]} von ${plaetze.at(-1)[2]}). Land wählen zum Vergleich.`; };
  $('ra-land').onchange = e => { g = e.target.value; zeichne(); }; zeichne();
})();
</script>
</body>
</html>
