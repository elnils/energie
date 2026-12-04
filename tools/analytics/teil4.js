
// ───────────── Symbolsatz (24 × 24, f = Füllung, s = Linie) ─────────────
const ICON = {
  solar: [['M12 7.2a4.8 4.8 0 1 0 0 9.6a4.8 4.8 0 1 0 0-9.6Z', 'f'], ['M12 1.5v3M12 19.5v3M1.5 12h3M19.5 12h3M4.6 4.6l2.1 2.1M17.3 17.3l2.1 2.1M4.6 19.4l2.1-2.1M17.3 6.7l2.1-2.1', 's']],
  wind: [['M11.2 23h1.6l-.45-12.2h-.7Z', 'f'], ['M12 9.3a1.5 1.5 0 1 0 0 3a1.5 1.5 0 1 0 0-3Z', 'f'], ['M11.4 10.4L10.6 1.2L13 1.4L12.7 10.3Z', 'f'], ['M12.7 11.3L20.9 15.6L19.8 17.6L12.1 12.4Z', 'f'], ['M11.3 11.6L4.2 17.7L2.9 15.8L10.6 10.6Z', 'f']],
  gas: [['M12 1.8c.9 3.9 5.6 6.2 5.6 11.6a5.6 5.6 0 0 1-11.2 0c0-3.2 1.8-4.6 2.3-7.5c1.5 1.1 2.2 2.7 2.3 4.4c1.2-2 1.4-5 1-8.5Z', 'f']],
  stein: [['M2.5 17.5l2.8-6.2l5.4-2.2l4 3l-1 6.6l-7.3 1.2Z', 'f'], ['M13.6 9.6l4.8-3.1l3.7 3.9l-.9 6.5h-4.6l.6-5.4Z', 'f']],
  braun: [['M2 19h20v2H2Z', 'f'], ['M4 18.5l2.5-5l4.5-1.6l3.4 2.4l-.6 4.2Z', 'f'], ['M13.5 18.5l1.5-6l4-2.2l3 3.3l-.4 4.9Z', 'f'], ['M9 6.5a2 2 0 1 0 0 .1M14 4.5a1.5 1.5 0 1 0 0 .1', 's']],
  kern: [['M12 10.2a1.8 1.8 0 1 0 0 3.6a1.8 1.8 0 1 0 0-3.6Z', 'f'], ['M2 12a10 3.8 0 1 0 20 0a10 3.8 0 1 0-20 0Z', 's'], ['M7 3.34A10 3.8 60 1 0 17 20.66A10 3.8 60 1 0 7 3.34Z', 's'], ['M7 20.66A10 3.8 120 1 0 17 3.34A10 3.8 120 1 0 7 20.66Z', 's']],
  wasser: [['M12 1.8C9 7 5.8 10.6 5.8 14.6a6.2 6.2 0 0 0 12.4 0C18.2 10.6 15 7 12 1.8Z', 'f']],
  bio: [['M4 20.5C4 11 10 4 20.5 3.5C20.5 13.5 13.5 20 4 20.5Z', 'f'], ['M4.8 19.7L14 10.5', 'x']],
  speicher: [['M2.5 7.5h16.5v9H2.5Z', 's'], ['M19.5 10h2.2v4h-2.2Z', 'f'], ['M5 10h9.5v4H5Z', 'f']],
  oel: [['M6 2.5h12v19H6Z', 'f'], ['M6 8h12M6 16h12', 'x']],
  h2: [['M8 12m-5 0a5 5 0 1 0 10 0a5 5 0 1 0-10 0Z', 'f'], ['M16 12m-5 0a5 5 0 1 0 10 0a5 5 0 1 0-10 0Z', 'f']],
  lade: [['M8.5 2v5M15.5 2v5', 's'], ['M5 7h14v3.5a7 7 0 0 1-14 0Z', 'f'], ['M12 17.5v4.5', 's']],
  waerme: [['M12 2.5l9 8h-2.5v10h-13v-10H3Z', 'f'], ['M9 19v-4c0-1.5 1-1.5 1-3M12.5 19v-4c0-1.5 1-1.5 1-3', 'x']],
};
const QNAME = {solar: 'Solar', wind: 'Wind', wind_an: 'Wind', wind_see: 'Wind auf See', gas: 'Erdgas', stein: 'Steinkohle', braun: 'Braunkohle', kern: 'Kernkraft', wasser: 'Wasserkraft', bio: 'Biomasse', speicher: 'Speicher', oel: 'Öl, Abfall, Sonstige', h2: 'Wasserstoff', lade: 'Ladepunkte', waerme: 'Wärmepumpe'};
const QFARBE = {solar: '--q-solar', wind: '--q-wind', wind_an: '--q-wind_an', wind_see: '--q-wind_see', gas: '--q-gas', stein: '--q-stein', braun: '--q-braun', kern: '--q-kern', wasser: '--q-wasser', bio: '--q-bio', speicher: '--s7', oel: '--q-oel', h2: '--s3', lade: '--s1', waerme: '--s2'};
const ikonId = t => ICON[t] ? t : t === 'wind_an' || t === 'wind_see' ? 'wind' : 'oel';
// SVG: Symbol in Farbe, optional auf farbigem Kreis (Marker)
function ikonSvg(t, gr = 24, {farbe, marker} = {}) {
  const f = farbe || `var(${QFARBE[t] || '--ref'})`, vorder = marker ? '#fff' : f, ab = marker ? f : 'var(--surface)';
  const teile = ICON[ikonId(t)].map(([d, m]) => m === 'f' ? `<path d="${d}" fill="${vorder}"/>` : m === 's' ? `<path d="${d}" fill="none" stroke="${vorder}" stroke-width="1.8" stroke-linecap="round"/>` : `<path d="${d}" fill="none" stroke="${ab}" stroke-width="1.6" stroke-linecap="round"/>`).join('');
  return marker ? `<svg width="${gr}" height="${gr}" viewBox="-4 -4 32 32" style="display:inline-block;vertical-align:middle;overflow:visible;width:${gr}px;height:${gr}px;flex:none"><circle cx="12" cy="12" r="15" fill="${f}"/>${teile}</svg>`
    : `<svg width="${gr}" height="${gr}" viewBox="0 0 24 24" style="display:inline-block;vertical-align:middle;overflow:visible;width:${gr}px;height:${gr}px;flex:none">${teile}</svg>`;
}
// Canvas: Marker mit Symbol
const P2D = {}; Object.entries(ICON).forEach(([k, v]) => P2D[k] = v.map(([d, m]) => [new Path2D(d), m]));
function ikonCanvas(c, t, x, y, r, farbe, rand) {
  c.save(); c.beginPath(); c.arc(x, y, r, 0, 2 * Math.PI); c.fillStyle = farbe; c.fill(); if (rand) { c.strokeStyle = rand; c.lineWidth = 1.2; c.stroke(); }
  const s = r * 1.3 / 24; c.translate(x - 12 * s, y - 12 * s); c.scale(s, s);
  P2D[ikonId(t)].forEach(([p, m]) => { if (m === 'f') { c.fillStyle = '#fff'; c.fill(p); } else { c.strokeStyle = m === 's' ? '#fff' : farbe; c.lineWidth = 1.8; c.lineCap = 'round'; c.stroke(p); } });
  c.restore();
}

// ── 51) Symbolsatz ──
$('sy').innerHTML = Object.keys(ICON).map(k => `<div style="text-align:center;font-size:12px;color:var(--text2)"><div style="display:flex;gap:8px;justify-content:center;align-items:center;margin-bottom:4px">${ikonSvg(k, 30)}${ikonSvg(k, 26, {marker: true})}</div>${QNAME[k]}</div>`).join('');

// ── 52) Strommix in Symbolen ──
(() => {
  const W_ = X.waffel, svg = $('is'), J = Object.keys(W_.jahre), G = [['solar', 'solar'], ['wind', 'wind'], ['bio', 'bio'], ['wasser', 'wasser'], ['gas', 'gas'], ['stein', 'stein'], ['braun', 'braun'], ['kern', 'kern'], ['oel', 'oel']];
  let jahr = J.filter(j => !W_.jahre[j].teil).at(-1);
  const zeichne = () => { svg.innerHTML = ''; const d = W_.jahre[jahr], je = 5, gr = 17, ml = 104;
    let y = 8;
    G.forEach(([k, ik]) => { const twh = d.pct[k] / 100 * d.twh, n = twh / je; if (twh < .5) return;
      el('text', {x: ml - 8, y: y + 13, 'text-anchor': 'end', class: 'lbl-b'}, svg).textContent = QNAME[k];
      const zeilen = Math.max(1, Math.ceil(n / 24));
      for (let i = 0; i < Math.ceil(n); i++) { const teil = Math.min(1, n - i), g = el('g', {transform: `translate(${ml + (i % 24) * gr},${y + Math.floor(i / 24) * gr})`}, svg);
        const cid = `cl-${k}-${i}`; if (teil < 1) { const cp = el('clipPath', {id: cid}, el('defs', {}, svg)); el('rect', {x: 0, y: -2, width: 16 * teil, height: 20}, cp); g.setAttribute('clip-path', `url(#${cid})`); }
        g.innerHTML = ikonSvg(ik, 16).replace('<svg ', '<svg x="0" y="0" ');
        hover(g, () => `<b>${QNAME[k]} ${jahr}</b><br>${fmt(twh, 0)} TWh · ${fmt(d.pct[k], 1)} %`); }
      el('text', {x: ml + Math.min(Math.ceil(n), 24) * gr + 4, y: y + 13, class: 'lbl'}, svg).textContent = `${fmt(twh, 0)} TWh`;
      y += zeilen * gr + 8; });
    svg.setAttribute('viewBox', `0 0 560 ${y + 4}`);
    const ws = (d.pct.wind + d.pct.solar) / 100 * d.twh, fos = ['gas', 'stein', 'braun', 'oel'].reduce((a, k) => a + d.pct[k], 0) / 100 * d.twh;
    $('is-befund').innerHTML = `${jahr}: Wind und Sonne lieferten <b>${fmt(ws, 0)} TWh</b> – ${fmt(ws / je, 0)} Symbole –, Gas, Kohle und Öl zusammen <b>${fmt(fos, 0)} TWh</b>. Jedes Symbol steht für 5 TWh, etwa so viel wie 1,7 Millionen Haushalte im Jahr verbrauchen.`; };
  segment('is-jahr', J.map(j => [j, j + (W_.jahre[j].teil ? ' bisher' : '')]), jahr, k => { jahr = k; zeichne(); }); zeichne();
})();

// ── 53) Kacheln ──
(() => {
  const d = X.waffel.jahre[X.letzt || '2025'] || Object.values(X.waffel.jahre).at(-2), twh = k => d.pct[k] / 100 * d.twh;
  const K = [['solar', 'Solarstrom', `${fmt(twh('solar'), 0)} TWh`, `${fmt(d.pct.solar, 0)} % der Erzeugung`], ['wind', 'Windstrom', `${fmt(twh('wind'), 0)} TWh`, `${fmt(d.pct.wind, 0)} % der Erzeugung`],
    ['braun', 'Braunkohle', `${fmt(twh('braun'), 0)} TWh`, `${fmt(d.pct.braun, 0)} %`], ['gas', 'Erdgas', `${fmt(twh('gas'), 0)} TWh`, `${fmt(d.pct.gas, 0)} %`],
    ['speicher', 'Große Speicher', `${fmt(X.kw.filter(p => p.t === 'speicher').reduce((a, p) => a + p.mw, 0) / 1000, 1)} GW`, 'Anlagen ab 10 MW'],
    ['h2', 'Elektrolyse', `${fmt(X.h2.filter(p => p.art === 'projekt' && p.stufe === 'Operation').reduce((a, p) => a + (p.mw || 0), 0), 0)} MW`, 'in Betrieb'],
    ['lade', 'Ladepunkte', `${fmt(Object.values(X.werte).reduce((a, w) => a + w.lp, 0) / 1000, 0)} Tsd.`, 'öffentlich, in Betrieb'],
    ['wind_see', 'Windräder', `${fmt(X.wind.length, 0)}`, 'an Land und auf See']];
  $('ka').innerHTML = K.map(([t, n, v, s]) => `<div style="border:1px solid var(--border);border-radius:12px;padding:12px;display:flex;gap:12px;align-items:center">${ikonSvg(t, 34, {marker: true})}<div><div style="font-size:12px;color:var(--text2)">${n}</div><div style="font-size:20px;font-weight:700;font-variant-numeric:tabular-nums">${v}</div><div style="font-size:11.5px;color:var(--text3)">${s}</div></div></div>`).join('');
})();

// ── Netzgebiete für die Gemeindekarte: erst Schnappschuss, beim ersten Aufruf laufende Daten (data/netzkosten.json) ──
const NETZ = ['netz', 'nkew', 'wzew'];
const NZ = {zu: {}, B: {}, NB: {}, col: {}, live: false, D: null, nachher: null,
  eigen: e => Math.max(0, (e.eog || 0) - (e.vorg || 0)),
  e(a) { const m = this.zu[a], nb = m && this.NB[m]; return nb ? this.B[nb.bnr] || null : null; },
  name(a) { const m = this.zu[a]; if (!m) return ''; const nb = this.NB[m] || {}, e = this.B[nb.bnr]; return (e && e.n) || nb.n || m; },
  farbe(a) { const m = this.zu[a]; return m && this.col[m] || css('--grid'); },
  hinweis() { const D = this.D, g = D && D.stand && D.stand.gemeinden; return g && g.offen ? `<span>Zuordnung läuft: ${fmt(g.zugeordnet, 0)} von ${fmt(g.gesamt, 0)} Gemeinden</span>` : ''; },
  zeilen(a) { if (!this.zu[a]) return ''; const e = this.e(a), z = (n, w) => `<li><span class="nm">${n}</span><span>${w}</span></li>`;
    return z('Stromnetz', this.name(a)) + (e && e.ew ? z('Netzkosten je Einwohner', fmt(this.eigen(e) / e.ew, 0) + ' €') + (e.wz ? z('Entlastung je Einwohner', fmt(e.wz / e.ew, 0) + ' €') : '') : ''); },
  aufbau(D, ids, raster) { this.D = D; this.B = D.strom.betreiber || {}; this.NB = D.netzbetreiber || {}; this.zu = {};
    Object.entries(D.zuordnung || {}).forEach(([a, v]) => { const m = Array.isArray(v) ? v[0] : v; if (m) this.zu[a] = m; });
    // Farben: benachbarte Netzgebiete (gleiche Rasterzelle) bekommen verschiedene Farben
    const nach = {}, n = {}; Object.values(raster).forEach(L => { const s = [...new Set(L.map(a => this.zu[a]).filter(Boolean))]; s.forEach(m => { nach[m] ||= new Set(); s.forEach(k => k !== m && nach[m].add(k)); }); });
    Object.values(this.zu).forEach(m => n[m] = (n[m] || 0) + 1);
    const hexN = c => { const x = document.createElement('canvas').getContext('2d'); x.fillStyle = c; return x.fillStyle; };   // #fff → #ffffff
    const pal = [1, 2, 3, 4, 5, 6, 7, 8].map(i => mischen(hexN(css('--s' + i)), hexN(css('--surface')), .38)), idx = {};
    Object.keys(n).sort((p, q) => n[q] - n[p]).forEach(m => { const belegt = new Set([...(nach[m] || [])].map(k => idx[k])); let i = 0; while (belegt.has(i) && i < pal.length) i++; idx[m] = i % pal.length; });
    this.col = Object.fromEntries(Object.entries(idx).map(([m, i]) => [m, pal[i]])); } };
let nzLaden = () => {};

// ── Großanschlüsse (Marktstammdatenregister): Großverbraucher Strom/Gas, Gasspeicher und Gaserzeugung ──
const GA = {D: null, live: false, gross: [], gase: [],
  ARTEN: [['Biomethan-Erzeugung', 'Biomethan', 'bio', '--q-bio'], ['Power-to-Gas (Wasserstoff)', 'Wasserstoff (Power-to-Gas)', 'h2', '--s3'], ['Power-to-Gas (Methan)', 'Methan (Power-to-Gas)', 'h2', '--s6'],
    ['Kavernenspeicher', 'Gasspeicher', 'speicher', '--s1'], ['Porenspeicher', 'Gasspeicher', 'speicher', '--s1'], ['Aquiferspeicher', 'Gasspeicher', 'speicher', '--s1'],
    ['Liquefied Natural Gas', 'LNG-Terminal', 'gas', '--s2'], ['Förderung fossilen Erdgases', 'Erdgasförderung', 'gas', '--q-stein']],
  bbox: () => null,
  aufbau(D, mitte) { this.D = D; const K = Math.cos(51.15 * Math.PI / 180), SX = 1000 / (9.5 * K);
    const xy = z => { const m = mitte(z[2]), b = this.bbox(z[2]); if (z[4] != null && z[5] != null) { const x = (z[5] - 5.7) * 1000 / 9.5, y = (55.1 - z[4]) * SX;
        // Koordinaten weit außerhalb der eigenen Gemeinde (Tippfehler im Register): Gemeindemitte nehmen
        if (!b || (x > b[0] - 8 && x < b[2] + 8 && y > b[1] - 8 && y < b[3] + 8)) return [x, y, true]; }
      return m ? [...m, false] : null; }, an = z => z[6] === 'b';
    this.gross = [...(D.strom || []).filter(an).map(z => { const p = xy(z); return p && {x: p[0], y: p[1], art: 'strom', z, r: z[8] > 0 ? 7 : 5}; }),
      ...(D.gas || []).filter(an).map(z => { const p = xy(z); return p && {x: p[0], y: p[1], art: z[8] ? 'gaskw' : 'gas', z, r: Math.max(4, Math.min(16, Math.sqrt((z[7] || 2e4) / 1000) * .55))}; })].filter(Boolean).sort((a, b) => b.r - a.r);
    this.gase = (D.erzeugung || []).filter(an).map(z => { const p = xy(z), a = this.ARTEN.find(x => x[0] === z[7]) || [z[7], z[7], 'gas', '--ref'];
      return p && {x: p[0], y: p[1], art: a[1], ikon: a[2], farbe: a[3], z, genau: p[2], r: a[2] === 'speicher' ? Math.max(8, Math.min(20, Math.sqrt(z[9] || 100) * .45)) : Math.max(6, Math.min(14, Math.sqrt((z[8] || 1000) / 1000) * 2.2))}; }).filter(Boolean).sort((a, b) => b.r - a.r); },
  FARBE: {strom: '--s7', gas: '--q-gas', gaskw: '--s8'},
  NAME: {strom: 'Stromgroßverbraucher (Hoch- und Höchstspannung)', gas: 'Gasgroßverbraucher (Industrie)', gaskw: 'Gaskraftwerk oder Gas-KWK'},
  tip(p) { const z = p.z, kw = v => v >= 1e6 ? fmt(v / 1e6, 1) + ' GW' : fmt(v / 1000, 0) + ' MW';
    if (p.art === 'strom') return `<b>${z[0]}</b>${z[1] ? '<br>' + z[1] : ''}<br>${this.NAME.strom}<br>${z[3] || ''} · ${z[7]}${z[8] ? `<br>${z[8]} Verbrauchseinheit${z[8] > 1 ? 'en' : ''} über 50 MW` : ''}${z[10] ? `<br>Netz: ${z[10]}` : ''}`;
    if (p.art === 'gas' || p.art === 'gaskw') return `<b>${z[0]}</b>${z[1] ? '<br>' + z[1] : ''}<br>${this.NAME[p.art]}<br>${z[3] || ''}${z[7] ? ` · bis ${kw(z[7])} Gas` : ''}${z[10] ? `<br>Netz: ${z[10]}` : ''}`;
    return `<b>${z[0]}</b>${z[1] ? '<br>' + z[1] : ''}<br>${p.art}, ${z[3] || ''}${z[9] ? `<br>Arbeitsgas ${fmt(z[9] / 1000, 2)} TWh` : ''}${z[8] ? `<br>Leistung ${kw(z[8])}` : ''}${p.genau ? '' : '<br><i>Lage nur auf Gemeindeebene bekannt</i>'}`; } };
let gaLaden = () => {};

// ── Ausbau und Planung (Marktstammdatenregister): geplante Anlagen ab 1 MW, Großspeicher, Solarparks je Gemeinde ──
const AU = {D: null, live: false, plan: [], bess: [], sol: {}, gem: {},
  ARTEN: {wl: ['Windrad an Land', '--q-wind', 'wind'], ws: ['Windrad auf See', '--s3', 'wind_see'], bs: ['Batteriespeicher', '--s7', 'speicher'], ps: ['Pumpspeicher', '--q-wasser', 'speicher'],
    gas: ['Gaskraftwerk', '--q-gas', 'gas'], pv: ['Solarpark', '--q-solar', 'solar']},
  aufbau(D, mitte) { this.D = D; const K = Math.cos(51.15 * Math.PI / 180), SX = 1000 / (9.5 * K), gem = {};
    const xy = z => { const m = mitte(z[5]), b = GA.bbox(z[5]); if (z[3] != null && z[4] != null) { const x = (z[4] - 5.7) * 1000 / 9.5, y = (55.1 - z[3]) * SX;
        if (!b || (x > b[0] - 8 && x < b[2] + 8 && y > b[1] - 8 && y < b[3] + 8)) return [x, y, true]; }
      return m ? [...m, false] : null; };
    const punkt = z => { const p = xy(z); return p && {x: p[0], y: p[1], art: z[1], z, genau: p[2], r: Math.max(2.5, Math.min(18, Math.sqrt(z[7] || 1) * 1.25))}; };
    (D.planung || []).forEach(z => { if (!z[5]) return; const g = ((gem[z[5]] ||= {})[z[1]] ||= [0, 0]); g[0]++; g[1] += z[7] || 0; });
    this.gem = D.gem || gem; this.sol = D.solar_gem || (D.solarparks && D.solarparks.gemeinde) || {};
    this.plan = (D.planung || []).filter(z => this.ARTEN[z[1]]).map(punkt).filter(Boolean).sort((a, b) => b.r - a.r);
    this.bess = [...(D.speicher || []), ...(D.planung || []).filter(z => z[1] === 'bs' || z[1] === 'ps')].map(punkt).filter(Boolean).sort((a, b) => b.r - a.r); },
  datum: d => d ? `${d.slice(5, 7)}/${d.slice(0, 4)}` : '',
  tip(p) { const z = p.z, a = this.ARTEN[z[1]] || [z[1]], plan = z[2] === 31;
    return `${ikonSvg(a[2] || 'speicher', 18)} <b>${z[0] || 'ohne Namen'}</b><br>${a[0]} · ${plan ? 'geplant' : 'in Betrieb'}<br>${fmt(z[7], z[7] < 10 ? 1 : 0)} MW${z[8] ? ` · ${fmt(z[8], 0)} MWh` : ''}${z[9] ? `<br>${plan ? 'geplante Inbetriebnahme' : 'in Betrieb seit'} ${this.datum(z[9])}` : ''}${z[10] ? `<br>Genehmigung gemeldet ${z[10]}` : ''}${z[11] ? `<br>${z[11]}` : ''}${p.genau ? '' : `<br><i>Lage nur auf ${(z[5] || '').length === 5 ? 'Kreis' : 'Gemeinde'}ebene bekannt</i>`}`; },
  zeilen(a) { const z = (n, w) => `<li><span class="nm">${n}</span><span>${w}</span></li>`, s = this.sol[a], g = this.gem[a] || {};
    return (s ? z('Solarparks', `${fmt(s[0], 0)} · ${fmt(s[1], 1)} MW${s[2] ? ` · ${fmt(s[2], 0)} ha` : ''}`) : '') + (g.wl ? z('Geplante Windräder', `${fmt(g.wl[0], 0)} · ${fmt(g.wl[1], 0)} MW`) : '')
      + (g.bs ? z('Geplante Batteriespeicher', `${fmt(g.bs[0], 0)} · ${fmt(g.bs[1], 0)} MW`) : '') + (g.gas ? z('Geplante Gaskraftwerke', `${fmt(g.gas[0], 0)} · ${fmt(g.gas[1], 0)} MW`) : ''); } };
let auLaden = () => {};

// ── 50) Gemeindekarte ──
(() => {
  const cv = $('gk'), G = X.gem, Wt = X.werte, ids = Object.keys(X.pfade);
  const pfad = {}, bbox = {};
  ids.forEach(a => { pfad[a] = new Path2D(X.pfade[a]); const z = X.pfade[a].match(/-?\d+\.?\d*/g).map(Number); let x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9;
    for (let i = 0; i < z.length; i += 2) { x0 = Math.min(x0, z[i]); x1 = Math.max(x1, z[i]); y0 = Math.min(y0, z[i + 1]); y1 = Math.max(y1, z[i + 1]); } bbox[a] = [x0, y0, x1, y1]; });
  const laender = new Path2D((X.laender || '').replace(/-?\d+\.?\d*/g, v => (+v * X.lfak).toFixed(1)));
  const raster = {}, ZE = 20; ids.forEach(a => { const [x0, y0, x1, y1] = bbox[a]; for (let i = Math.floor(x0 / ZE); i <= Math.floor(x1 / ZE); i++) for (let j = Math.floor(y0 / ZE); j <= Math.floor(y1 / ZE); j++) (raster[`${i},${j}`] ||= []).push(a); });
  if (X.nk) NZ.aufbau(X.nk, ids, raster);
  const kreisBox = {};   // nur Kreisschlüssel bekannt (große Kraftwerke im Register): Mitte des Kreises
  const mitteG = a => { let b = bbox[a]; if (!b && a && a.length === 5) b = kreisBox[a] ||= ids.filter(x => x.startsWith(a)).reduce((k, x) => { const c = bbox[x]; return k ? [Math.min(k[0], c[0]), Math.min(k[1], c[1]), Math.max(k[2], c[2]), Math.max(k[3], c[3])] : c.slice(); }, null);
    return b ? [(b[0] + b[2]) / 2, (b[1] + b[3]) / 2] : null; };
  GA.bbox = a => bbox[a] || null;
  if (X.gross) GA.aufbau(X.gross, mitteG);
  if (X.ab) AU.aufbau(X.ab, mitteG);
  gaLaden = () => { if (GA.live || GA.laedt) return; GA.laedt = true; fetch('../data/mastr_gross.json?v=' + Math.floor(Date.now() / 36e5)).then(r => r.ok ? r.json() : null).then(j => { const d = j && (j.data || j);
    if (!d || !d.strom || !d.gas) return; GA.live = true; GA.aufbau(d, mitteG); if (['gross', 'gase'].includes(st.pu)) { symLeg(); zeichne(); } }).catch(() => {}); };
  auLaden = () => { if (AU.live || AU.laedt) return; AU.laedt = true; fetch('../data/mastr_ausbau.json?v=' + Math.floor(Date.now() / 36e5)).then(r => r.ok ? r.json() : null).then(j => { const d = j && (j.data || j);
    if (!d || !d.planung || !d.solarparks) return; AU.live = true; AU.aufbau(d, mitteG); if (['plan', 'bess'].includes(st.pu)) { symLeg(); zeichne(); } if (st.fl === 'solar') { klassen(); zeichne(); } if (st.wahl) info(st.wahl); }).catch(() => {}); };
  nzLaden = () => { if (NZ.live || NZ.laedt) return; NZ.laedt = true; fetch('../data/netzkosten.json?v=' + Math.floor(Date.now() / 36e5)).then(r => r.ok ? r.json() : null).then(j => { const d = j && (j.data || j);
    if (!d || !d.strom || !d.zuordnung) return; NZ.live = true; NZ.aufbau(d, ids, raster); if (NETZ.includes(st.fl)) { klassen(); zeichne(); } if (st.wahl) info(st.wahl); }).catch(() => {}); };
  const FL = [['dichte', 'Einwohner je km²', w => w.km2 ? w.ew / w.km2 : null, v => fmt(v, 0)], ['wind', 'Windleistung (MW je 10 km²)', w => w.km2 ? w.wind / w.km2 * 10 : null, v => fmt(v, 1)],
    ['lade', 'Ladepunkte je 1.000 Einw.', w => w.ew > 50 ? w.lp / w.ew * 1000 : null, v => fmt(v, 1)],
    ['solar', 'Solarparks (MW je 10 km²)', (w, a) => { const s = AU.sol[a]; return s && w.km2 ? s[1] / w.km2 * 10 : null; }, v => fmt(v, 1)],
    ['netz', 'Stromnetzbetreiber', (w, a) => NZ.zu[a] ? 1 : null, () => ''],
    ['nkew', 'Netzkosten je Einwohner (€ im Jahr)', (w, a) => { const e = NZ.e(a); return e && e.ew > 0 ? NZ.eigen(e) / e.ew : null; }, v => fmt(v, 0) + ' €', [250, 325, 400, 500, 650]],
    ['wzew', 'Entlastung je Einwohner (€ im Jahr)', (w, a) => { const e = NZ.e(a); return e && e.ew > 0 ? (e.wz || 0) / e.ew : null; }, v => fmt(v, 0) + ' €', [10, 25, 50, 100, 200]],
    ['keine', 'ohne', () => null, () => '']];
  const PU = [['kw', 'Kraftwerke ab 10 MW'], ['wind', 'Windräder'], ['h2', 'Wasserstoff'], ['gross', 'Großverbraucher'], ['gase', 'Gasspeicher und -erzeugung'], ['plan', 'Geplante Anlagen'], ['bess', 'Großspeicher'], ['keine', 'keine']];
  const st = {fl: 'dichte', pu: 'kw', k: 1, ox: 0, oy: 0, wahl: null}; const aus = new Set(), ausP = new Set();
  const SEQ_ = SEQ(); let grenzen = [], werteF = {};
  const klassen = () => { const f = FL.find(x => x[0] === st.fl); werteF = {}; ids.forEach(a => { const v = f[2](Wt[a] || {}, a); if (v != null && isFinite(v)) werteF[a] = v; });
    const vs = Object.values(werteF).filter(v => v > 0).sort((a, b) => a - b); grenzen = f[4] || [.2, .4, .6, .8, .95].map(q => vs[Math.floor(q * (vs.length - 1))] || 0);
    if (NETZ.includes(st.fl)) nzLaden(); if (st.fl === 'solar') auLaden();
    if (st.fl === 'netz') { $('gk-leg').innerHTML = `<span>Jede Farbe ein Netzgebiet (benachbarte Gebiete unterscheiden sich), Gemeinde antippen zeigt das ganze Gebiet</span><span><i style="background:var(--grid)"></i>noch nicht zugeordnet</span>${NZ.hinweis()}`; return; }
    $('gk-leg').innerHTML = (st.fl === 'keine' ? '' : [`<span><i style="background:var(--grid)"></i>0 oder keine Angabe</span>`, ...grenzen.map((g, i) => `<span><i style="background:${SEQ_[i + 1]}"></i>${i === 0 ? 'bis ' : 'ab '}${f[3](i === 0 ? g : grenzen[i - 1])}</span>`)].join('') + `<span>${f[1]}</span>`) + (NETZ.includes(st.fl) ? NZ.hinweis() : ''); };
  const farbeF = a => { if (st.fl === 'netz') return NZ.farbe(a); const v = werteF[a]; if (v == null || v <= 0) return css('--grid'); return SEQ_[1 + Math.min(5, grenzen.filter(g => v > g).length)]; };
  let W = 0, H = 0, basis = 1;
  const zeichne = () => { const {c, w, h} = leinwand(cv); W = w; H = h; basis = Math.min(w / X.w, h / X.h);
    c.clearRect(0, 0, w, h); c.save(); c.translate(st.ox, st.oy); c.scale(basis * st.k, basis * st.k);
    const lw = 1 / (basis * st.k), rand = css('--surface');
    ids.forEach(a => { c.fillStyle = farbeF(a); c.fill(pfad[a]); });
    if (st.k > 2.2) { c.strokeStyle = rand; c.lineWidth = .6 * lw; ids.forEach(a => c.stroke(pfad[a])); }
    if (st.k < 3) { c.strokeStyle = css('--text3'); c.lineWidth = 1.1 * lw; c.stroke(laender); }
    if (st.wahl && NETZ.includes(st.fl) && NZ.zu[st.wahl]) { const m = NZ.zu[st.wahl]; c.strokeStyle = css('--text'); c.lineWidth = 1.1 * lw; ids.forEach(a => { if (NZ.zu[a] === m) c.stroke(pfad[a]); }); }
    if (st.wahl) { c.strokeStyle = css('--text'); c.lineWidth = 2.2 * lw; c.stroke(pfad[st.wahl]); }
    c.restore();
    const P = (x, y) => [st.ox + x * basis * st.k, st.oy + y * basis * st.k];
    if (st.pu === 'wind') { c.fillStyle = css('--text'); const r = Math.min(3.5, .6 + st.k * .3); X.wind.forEach(([x, y, mw]) => { const [sx, sy] = P(x, y); if (sx < -5 || sy < -5 || sx > w + 5 || sy > h + 5) return; c.globalAlpha = .5; c.beginPath(); c.arc(sx, sy, r * Math.sqrt(Math.max(.5, mw) / 3), 0, 6.3); c.fill(); }); c.globalAlpha = 1;
      if (st.k >= 3) X.wind.forEach(([x, y]) => { const [sx, sy] = P(x, y); if (sx > -10 && sy > -10 && sx < w + 10 && sy < h + 10) ikonCanvas(c, 'wind', sx, sy, Math.min(11, 4 + st.k * .6), css('--q-wind'), rand); }); }
    if (st.pu === 'kw') [...X.kw].filter(p => !aus.has(p.t)).sort((a, b) => b.mw - a.mw).forEach(p => { const [sx, sy] = P(p.x, p.y); if (sx < -20 || sy < -20 || sx > w + 20 || sy > h + 20) return;
      const r = Math.max(6.5, Math.min(26, Math.sqrt(p.mw) * .5 * Math.sqrt(st.k))); ikonCanvas(c, p.t, sx, sy, r, css(QFARBE[p.t] || '--q-oel'), p.g ? rand : css('--text')); });
    if (st.pu === 'gross') GA.gross.forEach(p => { const [sx, sy] = P(p.x, p.y); if (sx < -20 || sy < -20 || sx > w + 20 || sy > h + 20) return; const r = p.r * Math.min(2, Math.sqrt(st.k));
      c.beginPath(); c.arc(sx, sy, r, 0, 6.3); c.fillStyle = css(GA.FARBE[p.art]); c.globalAlpha = .8; c.fill(); c.globalAlpha = 1; c.lineWidth = 1.5; c.strokeStyle = rand; c.stroke(); });
    if (st.pu === 'gase') GA.gase.forEach(p => { const [sx, sy] = P(p.x, p.y); if (sx < -20 || sy < -20 || sx > w + 20 || sy > h + 20) return; ikonCanvas(c, p.ikon, sx, sy, p.r * Math.min(1.6, Math.sqrt(st.k)), css(p.farbe), p.genau ? rand : css('--text')); });
    if (st.pu === 'plan' || st.pu === 'bess') (st.pu === 'plan' ? AU.plan.filter(p => !ausP.has(p.art)) : AU.bess).forEach(p => { const [sx, sy] = P(p.x, p.y); if (sx < -20 || sy < -20 || sx > w + 20 || sy > h + 20) return;
      const r = p.r * Math.min(2, Math.sqrt(st.k)), f = css((AU.ARTEN[p.art] || [0, '--ref'])[1]), geplant = p.z[2] === 31; c.beginPath(); c.arc(sx, sy, r, 0, 6.3);
      if (st.pu === 'bess' && geplant) { c.lineWidth = 2.2; c.strokeStyle = f; c.stroke(); } else { c.fillStyle = f; c.globalAlpha = .78; c.fill(); c.globalAlpha = 1; c.lineWidth = r > 4 ? 1.2 : .6; c.strokeStyle = p.genau ? rand : css('--text'); c.stroke(); } });
    if (st.pu === 'h2') X.h2.forEach(p => { const [sx, sy] = P(p.x, p.y); const r = p.art === 'projekt' ? Math.max(8, Math.min(22, Math.sqrt(p.mw || 1) * 1.6)) : Math.max(7, Math.min(20, Math.sqrt((p.t || 0) / 1000) * 2.6));
      ikonCanvas(c, 'h2', sx, sy, r, p.art === 'projekt' ? css(p.stufe === 'Operation' ? '--s3' : '--s1') : css('--s7'), rand); });
  };
  const welt = (mx, my) => [(mx - st.ox) / (basis * st.k), (my - st.oy) / (basis * st.k)];
  const ctxTest = document.createElement('canvas').getContext('2d');
  const finde = (wx, wy) => (raster[`${Math.floor(wx / ZE)},${Math.floor(wy / ZE)}`] || []).find(a => { const b = bbox[a]; return wx >= b[0] && wx <= b[2] && wy >= b[1] && wy <= b[3] && ctxTest.isPointInPath(pfad[a], wx, wy); });
  const punktNah = (mx, my) => { const P = (x, y) => [st.ox + x * basis * st.k, st.oy + y * basis * st.k]; let best = null, bd = 1e9;
    const liste = st.pu === 'kw' ? X.kw.filter(p => !aus.has(p.t)) : st.pu === 'h2' ? X.h2 : st.pu === 'gross' ? GA.gross : st.pu === 'gase' ? GA.gase : st.pu === 'plan' ? AU.plan.filter(p => !ausP.has(p.art)) : st.pu === 'bess' ? AU.bess : st.pu === 'wind' && st.k >= 2 ? X.wind.map(([x, y, mw, j]) => ({x, y, mw, j, wind: 1})) : [];
    liste.forEach(p => { const [sx, sy] = P(p.x, p.y), d = Math.hypot(sx - mx, sy - my); if (d < bd) { bd = d; best = p; } }); return bd < 12 ? best : null; };
  const info = a => { const w = Wt[a] || {}, ag = a; const kw = X.kw.filter(p => p.ags === ag || p.ags === ag.slice(0, 5) && false), wi = w.wind || 0;
    $('gk-info').innerHTML = `<h4 style="font-size:14px;color:var(--text)">${G[a]}</h4><ol style="list-style:none;padding:0">
      <li><span class="nm">Einwohner</span><span>${fmt(w.ew, 0)}</span></li><li><span class="nm">Fläche</span><span>${fmt(w.km2, 1)} km²</span></li>
      <li><span class="nm">Einwohner je km²</span><span>${fmt(w.km2 ? w.ew / w.km2 : null, 0)}</span></li><li><span class="nm">Windleistung</span><span>${fmt(wi, 1)} MW</span></li>
      <li><span class="nm">Ladepunkte</span><span>${fmt(w.lp, 0)}</span></li><li><span class="nm">Ladeleistung</span><span>${fmt(w.lkw, 0)} kW</span></li>
      <li><span class="nm">Kraftwerke ab 10 MW</span><span>${X.kw.filter(p => p.ags === a).length}</span></li>${NZ.zeilen(a)}${AU.zeilen(a)}</ol>
      <div class="hinweis3d">Gemeindeschlüssel ${a}. Später hier auch: Heizungsarten (Zensus) je Gemeinde.</div>`; };
  const tipGem = (ev, a) => { const w = Wt[a] || {}, f = FL.find(x => x[0] === st.fl); zeig(ev, `<b>${G[a]}</b><br>${fmt(w.ew, 0)} Einwohner${NETZ.includes(st.fl) ? `<br>Stromnetz: ${NZ.name(a) || 'noch nicht zugeordnet'}` : ''}${st.fl !== 'keine' && st.fl !== 'netz' ? `<br>${f[1]}: ${werteF[a] != null ? f[3](werteF[a]) : '–'}` : ''}`); };
  let zug = null, bewegt = false; const finger = new Map(); let pinch = null;
  cv.addEventListener('pointerdown', ev => { finger.set(ev.pointerId, [ev.clientX, ev.clientY]); if (finger.size === 2) { const [a, b] = [...finger.values()]; pinch = {d: Math.hypot(a[0] - b[0], a[1] - b[1]), k: st.k}; zug = null; return; } zug = {x: ev.clientX, y: ev.clientY, ox: st.ox, oy: st.oy}; bewegt = false; cv.setPointerCapture(ev.pointerId); cv.style.cursor = 'grabbing'; });
  const losgelassen = ev => { finger.delete(ev.pointerId); if (finger.size < 2) pinch = null; }; cv.addEventListener('pointercancel', losgelassen);
  cv.addEventListener('pointerup', ev => { losgelassen(ev); cv.style.cursor = 'grab'; const war = zug; zug = null; if (war && !bewegt) { const r = cv.getBoundingClientRect(), [wx, wy] = welt(ev.clientX - r.left, ev.clientY - r.top), a = finde(wx, wy); if (a) { st.wahl = a; info(a); zeichne(); } } });
  cv.addEventListener('pointermove', ev => { const r = cv.getBoundingClientRect(), mx = ev.clientX - r.left, my = ev.clientY - r.top;
    if (finger.has(ev.pointerId)) finger.set(ev.pointerId, [ev.clientX, ev.clientY]);
    if (pinch && finger.size === 2) { const [a, b] = [...finger.values()], d = Math.hypot(a[0] - b[0], a[1] - b[1]); zoom(pinch.k * d / pinch.d / st.k, (a[0] + b[0]) / 2 - r.left, (a[1] + b[1]) / 2 - r.top); bewegt = true; return; }
    if (zug) { if (Math.hypot(ev.clientX - zug.x, ev.clientY - zug.y) > 3) bewegt = true; st.ox = zug.ox + ev.clientX - zug.x; st.oy = zug.oy + ev.clientY - zug.y; requestAnimationFrame(zeichne); weg(); return; }
    const p = punktNah(mx, my);
    if (p) { if (p.wind) return zeig(ev, `<b>Windrad</b><br>${fmt(p.mw, 1)} MW${p.j ? ` · in Betrieb seit ${p.j}` : ''}`);
      if (st.pu === 'gross' || st.pu === 'gase') return zeig(ev, GA.tip(p));
      if (st.pu === 'plan' || st.pu === 'bess') return zeig(ev, AU.tip(p));
      if (st.pu === 'kw') return zeig(ev, `${ikonSvg(p.t, 18)} <b>${p.n}</b><br>${p.b || ''}<br>${QNAME[p.t] || p.t} · ${fmt(p.mw, 0)} MW${p.g ? '' : '<br><i>Lage nur auf Kreisebene bekannt</i>'}`);
      return zeig(ev, `${ikonSvg('h2', 18)} <b>${p.n || 'unbenannt'}</b>${p.ort ? ', ' + p.ort : ''}<br>${p.art === 'projekt' ? `Elektrolyse ${fmt(p.mw, 0)} MW · ${p.stufe === 'Operation' ? 'in Betrieb' : 'im Bau'}` : `Verbraucher: ${fmt(p.t, 0)} t je Jahr`}<br>${p.nutz || ''}`); }
    const [wx, wy] = welt(mx, my), a = finde(wx, wy); if (a) tipGem(ev, a); else weg(); });
  cv.addEventListener('pointerleave', weg);
  const zoom = (f, mx = W / 2, my = H / 2) => { const k2 = Math.max(1, Math.min(60, st.k * f)), g = k2 / st.k; st.ox = mx - (mx - st.ox) * g; st.oy = my - (my - st.oy) * g; st.k = k2; if (st.k === 1) mitte(); zeichne(); };
  const mitte = () => { st.ox = (W - X.w * basis) / 2; st.oy = (H - X.h * basis) / 2; };
  cv.addEventListener('wheel', ev => { ev.preventDefault(); const r = cv.getBoundingClientRect(); zoom(ev.deltaY < 0 ? 1.25 : 0.8, ev.clientX - r.left, ev.clientY - r.top); }, {passive: false});
  $('gk-voll').onclick = () => { const card = cv.closest('.card'), an = !card.classList.contains('vollbild'); card.classList.toggle('vollbild', an); document.body.style.overflow = an ? 'hidden' : '';
    if (an) cv.dataset.frei = '1'; else delete cv.dataset.frei; cv.setAttribute('height', an ? Math.max(400, innerHeight - cv.getBoundingClientRect().top - 24) : 860); delete cv.dataset.h; $('gk-voll').textContent = an ? 'Vollbild beenden' : 'Vollbild'; st.k = 1; const {w, h} = leinwand(cv); W = w; H = h; basis = Math.min(w / X.w, h / X.h); mitte(); zeichne(); };
  $('gk-rein').onclick = () => zoom(1.6); $('gk-raus').onclick = () => zoom(1 / 1.6); $('gk-reset').onclick = () => { st.k = 1; mitte(); st.wahl = null; zeichne(); };
  const namen = {}; ids.forEach(a => { const n = `${G[a]} (${a.slice(0, 5)})`; namen[n] = a; });
  $('gk-dl').innerHTML = Object.keys(namen).sort((a, b) => a.localeCompare(b, 'de')).map(n => `<option value="${n}">`).join('');
  $('gk-suche').addEventListener('change', e => { const v = e.target.value.trim().toLowerCase(); const a = namen[e.target.value] || ids.find(x => G[x].toLowerCase() === v) || ids.find(x => G[x].toLowerCase().startsWith(v)); if (!a) return;
    const [x0, y0, x1, y1] = bbox[a]; st.k = Math.max(1, Math.min(40, .35 * Math.min(W / ((x1 - x0) * basis), H / ((y1 - y0) * basis)))); st.ox = W / 2 - (x0 + x1) / 2 * basis * st.k; st.oy = H / 2 - (y0 + y1) / 2 * basis * st.k; st.wahl = a; info(a); zeichne(); });
  segment('gk-flaeche', FL.map(f => [f[0], f[1].split(' (')[0]]), st.fl, k => { st.fl = k; klassen(); zeichne(); });
  const symLeg = () => { const box = $('gk-sym');
    if (st.pu === 'plan' || st.pu === 'bess') { auLaden(); const kreis = (f, leer) => `<i style="display:inline-block;width:12px;height:12px;border-radius:50%;${leer ? `border:2px solid var(${f});box-sizing:border-box` : `background:var(${f})`};margin-right:6px;vertical-align:-1px"></i>`;
      if (st.pu === 'bess') { const n = (a, s) => AU.bess.filter(p => p.art === a && (s ? p.z[2] === 31 : p.z[2] !== 31)), gwS = L => fmt(L.reduce((t, p) => t + (p.z[7] || 0), 0) / 1000, 1) + ' GW';
        box.innerHTML = `<span>${kreis('--s7')}Batteriespeicher in Betrieb <span style="color:var(--text3)">${fmt(n('bs').length, 0)} · ${gwS(n('bs'))}</span></span><span>${kreis('--s7', 1)}geplant <span style="color:var(--text3)">${fmt(n('bs', 1).length, 0)} · ${gwS(n('bs', 1))}</span></span><span>${kreis('--q-wasser')}Pumpspeicher <span style="color:var(--text3)">${gwS(n('ps'))}</span></span><span class="hinweis3d">Speicher ab 1 MW, Kreisgröße nach Leistung</span>`; return; }
      const arten = Object.keys(AU.ARTEN).filter(a => AU.plan.some(p => p.art === a)).sort((p, q) => AU.plan.filter(x => x.art === q).reduce((s, x) => s + x.z[7], 0) - AU.plan.filter(x => x.art === p).reduce((s, x) => s + x.z[7], 0));
      box.innerHTML = arten.map(a => { const L = AU.plan.filter(p => p.art === a); return `<button class="knopf" data-a="${a}" style="opacity:${ausP.has(a) ? .35 : 1};display:inline-flex;gap:6px;align-items:center">${kreis(AU.ARTEN[a][1])}${AU.ARTEN[a][0]} <span style="color:var(--text3)">${fmt(L.length, 0)} · ${fmt(L.reduce((s, p) => s + (p.z[7] || 0), 0) / 1000, 1)} GW</span></button>`; }).join('')
        + (AU.live ? '' : '<span class="hinweis3d">Windräder an Land werden geladen …</span>') + '<span class="hinweis3d">Anlagen ab 1 MW mit Status „in Planung“, Kreisgröße nach Leistung; antippen zum Aus- und Einblenden. Dunkler Rand: Lage nur auf Gemeinde- oder Kreisebene bekannt.</span>';
      box.querySelectorAll('button').forEach(b => b.onclick = () => { const a = b.dataset.a; ausP.has(a) ? ausP.delete(a) : ausP.add(a); symLeg(); zeichne(); }); return; }
    if (st.pu === 'gross' || st.pu === 'gase') { gaLaden(); const kreis = f => `<i style="display:inline-block;width:12px;height:12px;border-radius:50%;background:var(${f});margin-right:6px;vertical-align:-1px"></i>`;
      if (st.pu === 'gross') { const n = k => GA.gross.filter(p => p.art === k).length;
        box.innerHTML = ['strom', 'gas', 'gaskw'].map(k => `<span>${kreis(GA.FARBE[k])}${GA.NAME[k]} <span style="color:var(--text3)">${fmt(n(k), 0)}</span></span>`).join('') + '<span class="hinweis3d">Kreisgröße Gas: maximale Bezugsleistung. Stromverbraucher mit Einheiten über 50 MW größer.</span>'; }
      else { const g = {}; GA.gase.forEach(p => { (g[p.art] ||= {n: 0, p}).n++; });
        box.innerHTML = Object.entries(g).sort((a, b) => b[1].n - a[1].n).map(([a, {n, p}]) => `<span>${ikonSvg(p.ikon, 18, {marker: true, farbe: `var(${p.farbe})`})} ${a} <span style="color:var(--text3)">${fmt(n, 0)}</span></span>`).join('') + '<span class="hinweis3d">Speicher nach Arbeitsgasvolumen. Dunkler Rand: Lage nur auf Gemeindeebene bekannt.</span>'; }
      return; }
    if (st.pu !== 'kw') { box.innerHTML = st.pu === 'h2' ? `<span>${ikonSvg('h2', 18, {marker: true, farbe: 'var(--s3)'})} Elektrolyse in Betrieb</span><span>${ikonSvg('h2', 18, {marker: true, farbe: 'var(--s1)'})} im Bau</span><span>${ikonSvg('h2', 18, {marker: true, farbe: 'var(--s7)'})} Verbraucher (Raffinerie, Chemie, Stahl)</span>` : st.pu === 'wind' ? `<span>${ikonSvg('wind', 18, {marker: true})} ein Punkt je Windrad, ab starkem Zoom als Symbol</span>` : ''; return; }
    const arten = [...new Set(X.kw.map(p => p.t))].sort((a, b) => X.kw.filter(p => p.t === b).reduce((s, p) => s + p.mw, 0) - X.kw.filter(p => p.t === a).reduce((s, p) => s + p.mw, 0));
    box.innerHTML = arten.map(t => `<button class="knopf" data-t="${t}" style="opacity:${aus.has(t) ? .35 : 1};display:inline-flex;gap:6px;align-items:center">${ikonSvg(t, 24, {marker: true})}${QNAME[t] || t} <span style="color:var(--text3)">${fmt(X.kw.filter(p => p.t === t).reduce((s, p) => s + p.mw, 0) / 1000, 1)} GW</span></button>`).join('') + '<span class="hinweis3d">antippen zum Aus- und Einblenden</span>';
    box.querySelectorAll('button').forEach(b => b.onclick = () => { const t = b.dataset.t; aus.has(t) ? aus.delete(t) : aus.add(t); symLeg(); zeichne(); }); };
  segment('gk-punkte', PU, st.pu, k => { st.pu = k; symLeg(); zeichne(); }); symLeg();
  neuZeichnen.push(() => { zeichne(); });
  klassen(); { const {w, h} = leinwand(cv); W = w; H = h; basis = Math.min(w / X.w, h / X.h); mitte(); } zeichne();
  const wGem = ids.filter(a => (Wt[a]?.wind || 0) > 0).length, top = ids.filter(a => Wt[a]?.km2).sort((a, b) => Wt[b].wind - Wt[a].wind)[0];
  $('gk-befund').innerHTML = `${fmt(ids.length, 0)} Gemeinden, ${fmt(X.wind.length, 0)} Windräder, ${fmt(X.kw.length, 0)} große Kraftwerke und ${fmt(X.h2.length, 0)} Wasserstoff-Standorte. In <b>${fmt(wGem, 0)} Gemeinden</b> drehen sich Windräder; die meiste Leistung hat <b>${G[top]}</b> mit ${fmt(Wt[top].wind, 0)} MW. Mausrad oder Knöpfe zum Zoomen, Ziehen zum Verschieben, Klick auf eine Gemeinde für Details.`;
  $('gk-wie').textContent = `Grenzen: Eurostat GISCO, Gemeinden (LAU) 2024, mit Einwohnern und Fläche. Windräder und Kraftwerke ab 10 MW: Marktstammdatenregister (Kraftwerke mit dunklem Rand: genaue Lage nicht veröffentlicht, Punkt im Kreis). Ladepunkte: Ladesäulenregister der Bundesnetzagentur, nach Koordinaten der Gemeinde zugeordnet. Wasserstoff: European Hydrogen Observatory (grün = Elektrolyse in Betrieb, blau = im Bau, violett = Verbraucher). Stromnetzbetreiber: jede Gemeinde dem Netzbetreiber mit den meisten Anlagen im Niederspannungsnetz laut Marktstammdatenregister zugeordnet; Städte mit mehreren Netzen erscheinen unter einem. Netzkosten: Erlösobergrenze ohne vorgelagerte Netze (§ 23b EnWG) geteilt durch die Einwohner im Netzgebiet – bei großen Regionalnetzen etwas zu hoch, weil ihre Hoch- und Mittelspannung auch die Netze von Stadtwerken versorgt. Entlastung: bundesweite Verteilung der Netzkosten für Wind und Solar (Bundesnetzagentur). Großverbraucher, Gasspeicher und Gaserzeugung: Marktstammdatenregister, nur Einheiten in Betrieb (Stromverbraucher ab Hochspannung). Geplante Anlagen und Großspeicher (ab 1 MW), Solarparks je Gemeinde: Marktstammdatenregister, wöchentlich aktualisiert; bei großen Kraftwerken nennt das Register oft nur den Kreis, dann steht der Punkt in der Kreismitte.`;
  info(top);
})();

// ── 54) Datenkalender ──
(() => {
  const A = 'automatisch', HD = 'von Hand';
  const R = [
    ['laufend', 'Energy-Charts (Fraunhofer ISE)', 'Strommix, Preise, Handel, installierte Leistung', 'Deutschland und Europa', 'Viertelstunde bis Stunde', 'laufend', A, 'im Dashboard'],
    ['laufend', 'SMARD (Bundesnetzagentur)', 'Erzeugung, Verbrauch, Großhandelspreise, Netzeingriffe', 'Deutschland', 'Viertelstunde', 'laufend', A, 'im Dashboard'],
    ['laufend', 'ENTSO-E Transparenzplattform', 'Erzeugung je Kraftwerksblock, Grenzflüsse', 'Europa, je Block', 'Stunde', 'laufend', A + ' (Schlüssel)', 'teils im Dashboard, Blöcke neu'],
    ['laufend', 'GIE AGSI+', 'Füllstand der Gasspeicher', 'je Speicher und Land', 'täglich', 'täglich', A, 'im Dashboard'],
    ['laufend', 'ENTSOG', 'Gasflüsse an Grenz- und LNG-Punkten', 'je Punkt', 'täglich', 'täglich', A, 'im Dashboard'],
    ['laufend', 'Börsenpreise (Brent, TTF, Kohle), EZB-Wechselkurse', 'Rohstoffpreise, Dollarkurs', 'Welt', 'täglich', 'an Handelstagen', A, 'im Dashboard'],
    ['laufend', 'Marktstammdatenregister', 'jede Anlage: Solar, Wind, Speicher, Kraftwerke, Elektrolyseure', 'Gemeinde, teils Koordinaten', 'täglich', 'laufend; im Dashboard wöchentlich gezählt', A, 'Kreise im Dashboard, Gemeinden neu'],
    ['woechentlich', 'Marktstammdatenregister: Großanschlüsse', 'Großverbraucher Strom (ab Hochspannung) und Gas, Gasspeicher, Biomethan, Power-to-Gas', 'Punkt', 'laufend', 'im Dashboard wöchentlich abgefragt', A, 'neu'],
    ['woechentlich', 'Marktstammdatenregister: Ausbau und Planung', 'geplante Anlagen ab 1 MW, Großspeicher, Solarparks nach Vornutzung, Windflotte und Stilllegungen, Dachanlagen', 'Punkt, Gemeinde', 'laufend', 'im Dashboard wöchentlich abgefragt', A, 'neu'],
    ['woechentlich', 'Bundesnetzagentur Gasverbrauch', 'Gasverbrauch Haushalte/Gewerbe und Industrie', 'Deutschland', 'wöchentlich', 'meist donnerstags', A, 'im Dashboard'],
    ['woechentlich', 'EU Weekly Oil Bulletin', 'Benzin, Diesel, Heizöl je Land', 'EU-Länder', 'wöchentlich', 'Daten von Montag, Anfang der Woche', A, 'im Dashboard'],
    ['monatlich', 'Eurostat HICP / Destatis VPI', 'Verbraucherpreise, Energiepreise, Gewichte', 'Länder', 'monatlich', 'Schnellschätzung Monatsende, endgültig Mitte Folgemonat', A, 'im Dashboard, Inflationsbeiträge neu'],
    ['monatlich', 'Ladesäulenregister (Bundesnetzagentur)', 'öffentliche Ladepunkte mit Koordinaten', 'Punkt', 'etwa monatlich', 'unregelmäßig im Monat', A, 'Kreise im Dashboard, Gemeinden neu'],
    ['monatlich', 'Kraftwerksliste (Bundesnetzagentur)', 'Kraftwerke ab 10 MW mit Betreiber, Baujahr, Status', 'Block', 'mehrmals im Jahr', 'zuletzt 05.11.2026', A, 'neu'],
    ['halbjaehrlich', 'Eurostat Energiepreise (nrg_pc_*)', 'Strom- und Gaspreise Haushalte und Industrie', 'Länder', 'halbjährlich', 'etwa April und Oktober', A, 'im Dashboard'],
    ['halbjaehrlich', 'European Hydrogen Observatory: Projekte', 'Elektrolyse-Projekte mit Ort, MW, Stand', 'Punkt', 'etwa halbjährlich', 'zuletzt September 2026', A, 'neu'],
    ['jaehrlich', 'Eurostat Energiebilanz, Importabhängigkeit, Importe nach Herkunft', 'Förderung, Import, Export, Verbrauch je Träger; Lieferländer', 'Länder', 'jährlich', 'Daten bis zum Vorvorjahr, Anfang des Jahres', A, 'neu'],
    ['jaehrlich', 'European Hydrogen Observatory: Kapazität, Bedarf, Kosten, Handel', 'Wasserstoff je Land und Anlage', 'Land, Anlage', 'jährlich', 'zuletzt November 2026', A, 'neu'],
    ['jaehrlich', 'Netzentgelttransparenz (§ 23b EnWG)', 'Erlösobergrenzen, Netzkosten, Engpassmanagement und Strukturdaten je Netzbetreiber', 'Netzbetreiber, über das Register je Gemeinde', 'jährlich', 'Tabelle meist im Sommer, Gas im Frühjahr', A, 'neu'],
    ['jaehrlich', 'Verteilung von Netzkosten (Bundesnetzagentur)', 'Entlastung von Netzbetreibern mit viel Wind und Solar, Aufschlag für besondere Netznutzung', 'Netzbetreiber', 'jährlich', 'Liste zum Jahresende', A, 'neu'],
    ['jaehrlich', 'Kraftfahrt-Bundesamt (FZ1)', 'Pkw und E-Autos je Kreis, Stichtag 1. Januar', 'Kreis', 'jährlich', 'Frühjahr', A, 'im Dashboard'],
    ['jaehrlich', 'INKAR (BBSR)', 'Einkommen, Wohnfläche, Pendler, Sozialdaten', 'Kreis, teils Gemeinde', 'jährlich', 'meist im Sommer', A, 'im Dashboard'],
    ['jaehrlich', 'Destatis Gemeindeverzeichnis', 'Einwohner und Fläche je Kreis und Gemeinde', 'Gemeinde', 'jährlich (Quartalsstände)', 'Jahresstand im Folgejahr', A, 'im Dashboard'],
    ['jaehrlich', 'Eurostat GISCO', 'Grenzen von Ländern, Kreisen, Gemeinden', 'Gemeinde', 'jährlich', 'unregelmäßig im Jahr', A, 'Kreise im Dashboard, Gemeinden neu'],
    ['jaehrlich', 'Umweltbundesamt', 'Treibhausgasemissionen nach Sektoren', 'Deutschland', 'jährlich', 'Vorjahreswerte meist im März', A, 'neu möglich'],
    ['jaehrlich', 'AG Energiebilanzen', 'Primärenergieverbrauch, Energiebilanz Deutschland', 'Deutschland', 'jährlich', 'Schätzung zum Jahresende, Bilanz später', A, 'neu möglich'],
    ['jaehrlich', 'Monitoringbericht (Bundesnetzagentur, Bundeskartellamt)', 'Marktanteile, Netzentgelte, Versorgerwechsel', 'Deutschland', 'jährlich', 'meist zum Jahresende', HD, 'neu möglich'],
    ['jaehrlich', 'BGR Energiestudie', 'Reserven, Ressourcen, Förderung weltweit', 'Länder', 'etwa alle 1–2 Jahre', 'unregelmäßig', HD, 'neu (Tabelle)'],
    ['jaehrlich', 'Euratom-Versorgungsagentur', 'Herkunft des Urans in der EU', 'EU', 'jährlich', 'Jahresbericht, meist Jahresmitte', HD, 'neu (Tabelle)'],
    ['selten', 'Zensus 2022', 'Heizungsart, Baujahr, Eigentum, Gebäudetypen', 'Kreis und Gemeinde', 'etwa alle 10 Jahre', 'nächster Zensus geplant für 2031', A, 'im Dashboard (Kreise)'],
    ['konzerne', 'Geschäftsberichte RWE, E.ON, EnBW, Uniper, LEAG, Vattenfall, Steag/Iqony', 'Erzeugung nach Quelle, Leistung, Umsatz, Ergebnis, Investitionen, CO₂, Auslandsanteil', 'Konzern, Segment, Land', 'jährlich, dazu Quartale', 'Jahreszahlen meist Februar bis April, Quartale Mai, August, November', HD, 'neu (Tabelle)'],
    ['konzerne', 'Geschäftsberichte EDF, Engie, Enel, Iberdrola, Ørsted, Equinor, OMV, TotalEnergies', 'wie oben, dazu Leistung je Land', 'Konzern, Land', 'jährlich, dazu Quartale', 'Jahreszahlen meist Februar und März', HD, 'neu (Tabelle)'],
  ];
  const FI = [['alle', 'Alle'], ['laufend', 'Laufend'], ['woechentlich', 'Wöchentlich'], ['monatlich', 'Monatlich'], ['halbjaehrlich', 'Halbjährlich'], ['jaehrlich', 'Jährlich'], ['selten', 'Seltener'], ['konzerne', 'Konzerne']];
  const zeichne = f => { $('dk').innerHTML = `<tr><th>Quelle</th><th style="text-align:left">Inhalt</th><th style="text-align:left">Ebene</th><th style="text-align:left">Rhythmus</th><th style="text-align:left">Üblicher Termin</th><th style="text-align:left">Abruf</th><th style="text-align:left">Stand</th></tr>`
    + R.filter(r => f === 'alle' || r[0] === f).map(r => `<tr><td style="font-weight:600">${r[1]}</td>${r.slice(2).map((c, i) => `<td style="text-align:left;${i === 4 ? (c === HD ? 'color:var(--s2);font-weight:600' : 'color:var(--s3)') : ''}">${c}</td>`).join('')}</tr>`).join(''); };
  segment('dk-filter', FI, 'alle', zeichne); zeichne('alle');
})();
</script>
</body>
</html>
