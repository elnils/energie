
// ───────────── Seite 8: Netz und Infrastruktur ─────────────
const LN = {AT: 'Österreich', BE: 'Belgien', BG: 'Bulgarien', CY: 'Zypern', CZ: 'Tschechien', DE: 'Deutschland', DK: 'Dänemark', EE: 'Estland', GR: 'Griechenland', ES: 'Spanien', FI: 'Finnland', FR: 'Frankreich', HR: 'Kroatien', HU: 'Ungarn', IE: 'Irland', IT: 'Italien', LT: 'Litauen', LU: 'Luxemburg', LV: 'Lettland', MT: 'Malta', NL: 'Niederlande', PL: 'Polen', PT: 'Portugal', RO: 'Rumänien', SE: 'Schweden', SI: 'Slowenien', SK: 'Slowakei',
  NO: 'Norwegen', CH: 'Schweiz', GB: 'Großbritannien', AL: 'Albanien', BA: 'Bosnien-Herz.', RS: 'Serbien', ME: 'Montenegro', MK: 'Nordmazedonien', XK: 'Kosovo', UA: 'Ukraine', MD: 'Moldau', LI: 'Liechtenstein'};
const ln = c => LN[c] || c;
const I2E = {GR: 'EL', GB: 'UK'}, E2I = {EL: 'GR', UK: 'GB'};
const KL = [['220', '220–275 kV', '--seq-4'], ['380', '330–420 kV', '--seq-7'], ['500+', '500–750 kV', '--s7'], ['DC', 'Gleichstrom', '--s2']];
const gk = {}; X.grenz.forEach(([a, b, v]) => { gk[a] = (gk[a] || 0) + v; gk[b] = (gk[b] || 0) + v; });
Object.keys(X.kz).forEach(k => { if (k.startsWith('EU')) delete X.kz[k]; });
const kmSum = c => Object.values(X.netz_km[c] || {}).reduce((a, b) => a + b, 0);
const nachbarn = c => X.grenz.filter(g => g[0] === c || g[1] === c).map(g => [g[0] === c ? g[1] : g[0], g[2]]);
const leg = (id, L) => $(id).innerHTML = L.map(([n, f, linie]) => `<span><i class="${linie ? 'linie' : ''}" style="background:${f}"></i>${n}</span>`).join('');
const balkenH = (svg, daten, {wert, label, farbe, fmtW, max, links = 112, rechts = 52, hl}) => {
  svg.innerHTML = ''; const W = svg.viewBox.baseVal.width, H = svg.viewBox.baseVal.height, n = daten.length, bh = (H - 10) / n, mx = max || Math.max(...daten.map(wert));
  const x = v => links + v / mx * (W - links - rechts);
  daten.forEach((d, i) => { const y = 4 + i * bh, g = el('g', {}, svg), v = wert(d);
    el('text', {x: links - 8, y: y + bh / 2 + 4, 'text-anchor': 'end', 'font-weight': hl && hl(d) ? 700 : 400}, g).textContent = label(d);
    el('rect', {x: links, y: y + bh * .14, width: Math.max(1, x(v) - links), height: bh * .72, rx: 3, fill: farbe(d)}, g);
    el('text', {x: x(v) + 5, y: y + bh / 2 + 4, fill: 'var(--text2)'}, g).textContent = fmtW(v);
    el('rect', {x: 0, y, width: W, height: bh, fill: 'transparent'}, g); hover(g, () => typeof d.tip === 'function' ? d.tip() : `<b>${label(d)}</b><br>${fmtW(v)}`); });
};

// ── 101 Europakarte ──
(() => {
  const svg = $('nk'), G = X.eugeo; svg.setAttribute('viewBox', `0 0 ${G.w} ${G.h}`); svg.style.overflow = 'hidden';
  let modus = 'netz';
  const qMax = 250;
  const info = c => { const k = X.netz_km[c] || {}, q = X.quote[c], nb = nachbarn(c).sort((a, b) => b[1] - a[1]);
    return `<b style="font-size:15px">${ln(c)}</b><table>
      ${KL.map(([id, n]) => `<tr><td>${n}</td><td>${fmt(k[id] || 0, 0)} km</td></tr>`).join('')}
      <tr><td>Grenzkapazität gesamt</td><td>${fmt((gk[c] || 0) / 1000, 1)} GW</td></tr>
      <tr><td>Kraftwerksleistung</td><td>${q ? fmt(q[1] / 1000, 0) + ' GW' : '–'}</td></tr>
      <tr><td>Anbindung</td><td>${q ? fmt(q[2], 0) + ' %' : '–'}</td></tr></table>
      ${nb.length ? `<div style="margin-top:6px;font-size:12px;color:var(--text2)">Stärkste Verbindungen: ${nb.slice(0, 4).map(([n, v]) => `${ln(n)} ${fmt(v / 1000, 1)} GW`).join(' · ')}</div>` : ''}`; };
  const zeichne = () => { svg.innerHTML = '';
    const gl = el('g', {}, svg);
    Object.entries(G.d).forEach(([e, d]) => { const c = E2I[e] || e, q = X.quote[c];
      const f = modus === 'anb' && q ? rampe(SEQ(), Math.min(1, q[2] / qMax) * .85 + .05) : css('--grid');
      const p = el('path', {d, fill: f, class: 'land'}, gl);
      const zeig_ = ev => { $('nk-info').innerHTML = info(c); p.setAttribute('stroke', 'var(--text)'); p.setAttribute('stroke-width', 1.4); };
      p.addEventListener('mouseenter', zeig_); p.addEventListener('click', zeig_); p.addEventListener('mouseleave', () => { p.setAttribute('stroke', 'var(--surface)'); p.setAttribute('stroke-width', .6); }); });
    const blass = modus !== 'netz';
    KL.forEach(([id, , f]) => { if (!X.netz_eu[id]) return; el('path', {d: X.netz_eu[id], fill: 'none', stroke: css(f), 'stroke-width': id === '220' ? .55 : .9, 'stroke-dasharray': id === 'DC' ? '3 2' : null, opacity: blass ? .28 : .95, 'pointer-events': 'none'}, svg); });
    if (modus === 'grenz') {
      const mx = X.grenz[0][2];
      X.grenz.forEach(([a, b, v]) => { const A = X.mitte[a], B = X.mitte[b]; if (!A || !B) return;
        const g = el('g', {}, svg);
        el('line', {x1: A[0], y1: A[1], x2: B[0], y2: B[1], stroke: 'var(--s2)', 'stroke-width': 1 + 9 * Math.sqrt(v / mx), 'stroke-linecap': 'round', opacity: .85}, g);
        el('line', {x1: A[0], y1: A[1], x2: B[0], y2: B[1], stroke: 'transparent', 'stroke-width': 14}, g);
        hover(g, () => `<b>${ln(a)} – ${ln(b)}</b><br>${fmt(v / 1000, 1)} GW Leitungskapazität`); });
      Object.entries(X.mitte).forEach(([c, [x, y]]) => { if (gk[c]) el('circle', {cx: x, cy: y, r: 2.4, fill: 'var(--text)'}, svg); });
    }
    const L = modus === 'netz' ? KL.filter(([id]) => X.netz_eu[id]).map(([, n, f]) => [n, css(f), 1]) : modus === 'grenz' ? [['Leitungskapazität zwischen zwei Ländern (Breite)', css('--s2'), 1]] : [['Anbindung: wenig', rampe(SEQ(), .05)], ['viel', rampe(SEQ(), .9)], ['keine Daten', css('--grid')]];
    leg('nk-leg', L); };
  segment('nk-seg', [['netz', 'Leitungen nach Spannung'], ['grenz', 'Verbindungen zwischen Ländern'], ['anb', 'Anbindung je Land']], modus, k => { modus = k; zeichne(); });
  zeichne(); $('nk-info').innerHTML = info('DE');
  const de = X.netz_km.DE, sum = kmSum('DE');
  $('nk-befund').innerHTML = `Rund <b>${fmt(Object.values(X.netz_km).reduce((a, d) => a + Object.values(d).reduce((x, y) => x + y, 0), 0) / 1000, 0)} Tausend Kilometer</b> Höchstspannungsleitungen verbinden Europa, davon ${fmt(sum / 1000, 1)} Tausend in Deutschland. Deutschland hat mit ${nachbarn('DE').length} Ländern direkte Leitungen – mehr als fast jedes andere Land.`;
})();

// ── 102 Anbindung je Land ──
(() => {
  const L = Object.entries(X.quote).sort((a, b) => b[1][2] - a[1][2]);
  balkenH($('an'), L, {wert: d => d[1][2], label: d => ln(d[0]), farbe: d => d[0] === 'DE' ? css('--s2') : css('--s1'), fmtW: v => fmt(v, 0) + ' %', hl: d => d[0] === 'DE', links: 104});
  $('an').querySelectorAll('g').forEach((g, i) => { const [c, [k, inst, q]] = L[i]; hover(g, () => `<b>${ln(c)}</b><br>Grenzkapazität ${fmt(k / 1000, 1)} GW<br>Kraftwerke ${fmt(inst / 1000, 0)} GW<br>Anbindung ${fmt(q, 0)} %`); });
  const de = X.quote.DE, rang = L.findIndex(d => d[0] === 'DE') + 1;
  $('an-befund').innerHTML = `Kroatien, Slowenien und Ungarn könnten über ihre Grenzleitungen rechnerisch ein Vielfaches ihrer eigenen Kraftwerksleistung austauschen. <b>Deutschland liegt mit ${fmt(de[2], 0)} % auf Platz ${rang} von ${L.length}</b> – die großen Länder (Frankreich, Italien, Spanien) sind am schwächsten angebunden.`;
})();

// ── 103 Grenzpaare ──
(() => {
  const L = X.grenz.slice(0, 20);
  balkenH($('gp'), L, {wert: d => d[2] / 1000, label: d => `${d[0]} – ${d[1]}`, farbe: d => d.includes('DE') ? css('--s2') : css('--s1'), fmtW: v => fmt(v, 1) + ' GW', hl: d => d.includes('DE'), links: 70});
  $('gp').querySelectorAll('g').forEach((g, i) => { const [a, b, v] = L[i]; hover(g, () => `<b>${ln(a)} – ${ln(b)}</b><br>${fmt(v / 1000, 1)} GW`); });
  const n = L.filter(d => d.includes('DE')).length;
  $('gp-befund').innerHTML = `Die stärkste Verbindung Europas verläuft zwischen <b>Deutschland und der Schweiz</b> (${fmt(L[0][2] / 1000, 0)} GW) – ein Erbe der Pumpspeicher in den Alpen. ${n} der 20 stärksten Verbindungen führen nach Deutschland.`;
})();

// ── 104 Nachbarn: Handel und Preisgleichheit ──
(() => {
  const K = Object.entries(X.kopplung);
  // Handel
  const svg = $('nb-h'), H = K.filter(d => d[1].handel != null).sort((a, b) => b[1].handel - a[1].handel), mx = Math.max(...H.map(d => Math.abs(d[1].handel)));
  const W = 520, m = 104, mitte = m + 44 + (W - m - 88) / 2, sx = (W - m - 88) / 2 / mx, bh = 360 / H.length;
  el('line', {x1: mitte, x2: mitte, y1: 0, y2: 370, stroke: 'var(--axis)'}, svg);
  H.forEach(([c, d], i) => { const y = 6 + i * bh, v = d.handel, g = el('g', {}, svg);
    el('text', {x: m - 8, y: y + bh / 2 + 4, 'text-anchor': 'end'}, g).textContent = ln(c);
    el('rect', {x: v >= 0 ? mitte : mitte + v * sx, y: y + bh * .15, width: Math.abs(v) * sx, height: bh * .7, rx: 3, fill: v >= 0 ? 'var(--s1)' : 'var(--s2)'}, g);
    el('text', {x: v >= 0 ? mitte + v * sx + 5 : mitte + v * sx - 5, y: y + bh / 2 + 4, 'text-anchor': v >= 0 ? 'start' : 'end', fill: 'var(--text2)'}, g).textContent = (v > 0 ? '+' : '') + fmt(v, 1);
    el('rect', {x: 0, y, width: W, height: bh, fill: 'transparent'}, g);
    hover(g, () => `<b>${ln(c)}</b><br>${v >= 0 ? 'Import nach Deutschland' : 'Export aus Deutschland'}: ${fmt(Math.abs(v), 1)} TWh<br>im Schnitt ${fmt(Math.abs(v) / 8.76, 2)} GW – Leitungen: ${fmt((d.kap || 0) / 1000, 1)} GW`); });
  el('text', {x: mitte + 6, y: 376, class: 'lbl'}, svg).textContent = 'Import →'; el('text', {x: mitte - 6, y: 376, class: 'lbl', 'text-anchor': 'end'}, svg).textContent = '← Export';
  // Kopplung
  const s2 = $('nb-k'), P = K.filter(d => d[0] !== 'LU' && d[1].kap);
  const a = achsen(s2, {xT: nice(0, 24), yT: nice(0, 60), xLbl: 'Leitungskapazität zu Deutschland, GW', yLbl: 'Stunden mit gleichem Preis, %', m: {l: 40, r: 16, t: 26, b: 36}});
  P.forEach(([c, d]) => { const g = el('g', {}, s2), x = a.x(d.kap / 1000), y = a.y(d.gleich);
    el('circle', {cx: x, cy: y, r: 6, fill: ['CH', 'NO', 'SE'].includes(c) ? 'var(--s2)' : 'var(--s1)', stroke: 'var(--surface)', 'stroke-width': 2}, g);
    el('text', {x: c === 'CH' ? x - 9 : x + 9, y: y + 4, fill: 'var(--text2)', 'text-anchor': c === 'CH' ? 'end' : 'start'}, g).textContent = ln(c);
    el('circle', {cx: x, cy: y, r: 14, fill: 'transparent'}, g);
    hover(g, () => `<b>${ln(c)}</b><br>Leitungen ${fmt(d.kap / 1000, 1)} GW<br>gleicher Preis in ${fmt(d.gleich, 0)} % der Stunden<br>Preisabstand im Schnitt ${fmt(d.diff, 0)} €/MWh<br>Durchschnittspreis ${fmt(d.preis, 0)} €/MWh (DE ${fmt(X.preis_de, 0)})`); });
  const imp = H.filter(d => d[1].handel > 0).reduce((s, d) => s + d[1].handel, 0), dk = X.kopplung.DK;
  $('nb-befund').innerHTML = `2025 kam der meiste Importstrom aus <b>Dänemark und Frankreich</b>, nach Österreich floss am meisten ab. Mit Dänemark hat Deutschland in <b>${fmt(dk.gleich, 0)} % der Stunden denselben Börsenpreis</b> – mit Norwegen fast nie, obwohl dort der Strom im Schnitt ${fmt(X.preis_de - X.kopplung.NO.preis, 0)} €/MWh billiger ist.`;
})();

// ── 105 Nord-Süd-Engpass ──
(() => {
  const cv = $('ns-cv'), G = X.degeo, P = X.de_proj; let modus = 'beides';
  const laender = new Path2D(G.laender), netz = KL.map(([id, , f]) => [new Path2D(X.netz_de[id] || ''), f, id]);
  const yVon = lat => (P.lat1 - lat) * P.sx;
  const zeichne = () => { const w = cv.clientWidth, h = Math.min(620, w * G.h / G.w); cv.setAttribute('height', h);
    const {c} = leinwand(cv), k = h / G.h, ox = (w - G.w * k) / 2; c.save(); c.translate(ox, 0); c.scale(k, k);
    c.fillStyle = css('--grid'); c.fill(laender); c.strokeStyle = css('--surface'); c.lineWidth = 1 / k; c.stroke(laender);
    const y0 = yVon(+$('ns-lat').value);
    if (modus !== 'netz') { const wf = css('--q-wind'); c.globalAlpha = .55; c.fillStyle = wf;
      for (const [x, y, mw] of X.windpkt) { c.beginPath(); c.arc(x, y, Math.max(.45, Math.sqrt(mw) * .5), 0, 7); c.fill(); } c.globalAlpha = 1; }
    if (modus !== 'wind') netz.forEach(([p, f, id]) => { c.save(); if (id !== 'DC') c.clip(laender); c.strokeStyle = css(f); c.lineWidth = (id === '220' ? 1 : 1.7) / k * .9; c.setLineDash(id === 'DC' ? [4 / k, 3 / k] : []); c.stroke(p); c.restore(); });
    c.setLineDash([6 / k, 4 / k]); c.strokeStyle = css('--s8'); c.lineWidth = 2 / k; c.beginPath(); c.moveTo(0, y0); c.lineTo(G.w, y0); c.stroke(); c.setLineDash([]);
    c.restore();
    c.font = '600 13px system-ui'; c.fillStyle = css('--text'); c.textAlign = 'left';
    c.fillText('Norden', Math.max(4, ox - 50), y0 * k - 8); c.fillText('Süden', Math.max(4, ox - 50), y0 * k + 18); };
  const rechne = () => { const y0 = yVon(+$('ns-lat').value);
    let wn = 0, ws = 0, en = 0, es = 0, kap = 0, n = 0;
    X.windpkt.forEach(p => p[1] < y0 ? wn += p[2] : ws += p[2]); X.ew_y.forEach(([y, e]) => y < y0 ? en += e : es += e);
    X.de_lin.forEach(([a, b, k]) => { if ((a - y0) * (b - y0) < 0) { kap += k; n++; } });
    const wa = wn / (wn + ws) * 100, ea = en / (en + es) * 100;
    $('ns-info').innerHTML = `<b style="font-size:15px">Trennlinie bei ${fmt(+$('ns-lat').value, 2)}° Nord</b>
      <table><tr><td></td><td>Norden</td><td>Süden</td></tr>
      <tr><td>Windleistung</td><td><b>${fmt(wn / 1000, 0)} GW</b></td><td><b>${fmt(ws / 1000, 0)} GW</b></td></tr>
      <tr><td>Anteil Wind</td><td>${fmt(wa, 0)} %</td><td>${fmt(100 - wa, 0)} %</td></tr>
      <tr><td>Anteil Einwohner</td><td>${fmt(ea, 0)} %</td><td>${fmt(100 - ea, 0)} %</td></tr></table>
      <div style="margin-top:8px">Leitungen über die Linie: <b>${n}</b> mit zusammen <b>${fmt(kap / 1000, 0)} GW</b> thermischer Kapazität – sicher nutzbar ist davon nur ein Teil.</div>`;
    return {wn, ws, wa, ea, kap}; };
  segment('ns-seg', [['beides', 'Netz und Windräder'], ['netz', 'nur Netz'], ['wind', 'nur Windräder']], modus, k => { modus = k; zeichne(); });
  $('ns-lat').addEventListener('input', () => { zeichne(); rechne(); });
  zeichne(); const r = rechne(); neuZeichnen.push(zeichne);
  $('ns-befund').innerHTML = `Nördlich des 51. Breitengrads (etwa Kassel–Leipzig) stehen <b>${fmt(r.wa, 0)} % der Windleistung</b>, aber nur ${fmt(r.ea, 0)} % der Menschen leben dort – und im Süden sitzt ein Großteil der Industrie. Die neuen Gleichstrom-Trassen wie SuedLink sollen ab 2028 zusätzlich Strom in den Süden bringen.`;
  hover(cv, () => 'Windräder: Punktgröße nach Leistung. Rote Linie: Trennlinie (Regler oben).');
})();

// ── 106 Netzkilometer ──
(() => {
  let modus = 'abs';
  const C = Object.keys(X.netz_km).filter(c => X.quote[c] || ['NO', 'CH', 'GB'].includes(c));
  const zeichne = () => { const svg = $('km'); svg.innerHTML = '';
    const f = c => modus === 'abs' ? 1 : modus === 'ew' ? (X.kz[c] && X.kz[c].bev ? 1e6 / X.kz[c].bev : null) : (X.quote[c] ? 1000 / X.quote[c][1] : null);
    const L = C.filter(c => f(c) != null).map(c => [c, KL.map(([id]) => (X.netz_km[c][id] || 0) * f(c))]).sort((a, b) => b[1].reduce((x, y) => x + y) - a[1].reduce((x, y) => x + y));
    const W = 520, H = 600, l = 100, r = 56, bh = (H - 8) / L.length, mx = Math.max(...L.map(d => d[1].reduce((x, y) => x + y))), x = v => v / mx * (W - l - r);
    L.forEach(([c, ws], i) => { const y = 4 + i * bh, g = el('g', {}, svg); let x0 = l;
      el('text', {x: l - 8, y: y + bh / 2 + 4, 'text-anchor': 'end', 'font-weight': c === 'DE' ? 700 : 400}, g).textContent = ln(c);
      ws.forEach((v, j) => { if (v <= 0) return; const b = x(v); el('rect', {x: x0, y: y + bh * .14, width: Math.max(.5, b - (ws.slice(j + 1).some(u => u > 0) ? 1.5 : 0)), height: bh * .72, rx: 2, fill: css(KL[j][2])}, g); x0 += b; });
      const sum = ws.reduce((a, b) => a + b);
      el('text', {x: x0 + 5, y: y + bh / 2 + 4, fill: 'var(--text2)'}, g).textContent = fmt(modus === 'abs' ? sum / 1000 : sum, modus === 'abs' ? 1 : 0) + (modus === 'abs' ? ' Tsd.' : '');
      el('rect', {x: 0, y, width: W, height: bh, fill: 'transparent'}, g);
      hover(g, () => `<b>${ln(c)}</b><br>${KL.map(([, n], j) => `${n}: ${fmt(ws[j], 0)} km`).join('<br>')}<br>${modus === 'abs' ? '' : modus === 'ew' ? '(je Million Einwohner)' : '(je Gigawatt Kraftwerksleistung)'}`); });
    const rang = L.findIndex(d => d[0] === 'DE') + 1;
    $('km-befund').innerHTML = modus === 'abs' ? `Frankreich hat mit Abstand das längste Höchstspannungsnetz – ein Erbe der zentralen Atomkraftwerke, deren Strom im ganzen Land verteilt werden muss. <b>Deutschland folgt auf Platz ${rang}.</b>`
      : modus === 'ew' ? `Je Einwohner haben dünn besiedelte Länder wie Norwegen, Schweden und Finnland die längsten Netze. <b>Deutschland liegt auf Platz ${rang}</b> – dicht besiedelt, kurze Wege.`
      : `Je Gigawatt Kraftwerksleistung hat <b>Deutschland eines der kürzesten Netze (Platz ${rang})</b>: Viele neue Wind- und Solaranlagen hängen an Leitungen, die für weniger Leistung gebaut wurden.`; };
  segment('km-seg', [['abs', 'Kilometer'], ['ew', 'je Mio. Einwohner'], ['gw', 'je GW Kraftwerke']], modus, k => { modus = k; zeichne(); });
  leg('km-leg', KL.filter(([id]) => C.some(c => X.netz_km[c][id])).map(([, n, f]) => [n, css(f)])); zeichne();
})();

// ── 107 Spannungsebenen ──
(() => {
  const EB = ['Niederspannung', 'Mittelspannung', 'Hochspannung', 'Höchstspannung'];
  const ebene = s => { s = (s || '').replace(/oe/g, 'ö'); const zur = s.match(/^UmspannungZur(\w+)/); if (zur) return Math.min(3, EB.findIndex(e => zur[1].startsWith(e.slice(0, 5))) + 1);
    for (let i = 3; i >= 0; i--) if (s.includes(EB[i].slice(0, i === 3 ? 6 : 5))) return s.startsWith('Umspann') ? i : i; return -1; };
  // „Umspannebene Hochspannung/Mittelspannung“ → höchste genannte Ebene
  const TR = [[/Braunkohle/, 'braun'], [/Steinkohle|Grubengas/, 'stein'], [/Erdgas/, 'gas'], [/Kern/, 'kern'], [/Wasser$|Pumpspeicher/, 'wasser'], [/Wind/, 'wind'], [/Solar/, 'solar'], [/Bio/, 'bio'], [/Batterie/, 'speicher']];
  const tr = n => (TR.find(([r]) => r.test(n)) || [0, 'oel'])[1];
  const wind = [0, 0, 0, 0], gross = EB.map(() => ({}));
  Object.entries(X.span_wind).forEach(([k, [n, mw]]) => { const e = ebene(k); if (e >= 0) wind[e] += mw; });
  Object.entries(X.span_gross).forEach(([k, d]) => { const e = ebene(k); if (e < 0) return; Object.entries(d).forEach(([t, mw]) => { const q = tr(t); gross[e][q] = (gross[e][q] || 0) + mw; }); });
  const TRAEGER = ['braun', 'stein', 'gas', 'kern', 'wasser', 'speicher', 'wind', 'solar', 'bio', 'oel'];
  const svg = $('sp'), W = 520, l = 116, r = 50, mx = Math.max(...gross.map(d => Object.values(d).reduce((a, b) => a + b, 0)), ...wind), x = v => v / mx * (W - l - r);
  EB.forEach((e, i) => { const y = 10 + i * 112;
    el('text', {x: 0, y: y + 12, 'font-weight': 650}, svg).textContent = e;
    // Wind
    const g1 = el('g', {}, svg); el('text', {x: l - 8, y: y + 38, 'text-anchor': 'end', fill: 'var(--text2)'}, g1).textContent = 'Windräder';
    el('rect', {x: l, y: y + 24, width: Math.max(1, x(wind[i])), height: 22, rx: 3, fill: css('--q-wind')}, g1);
    el('text', {x: l + x(wind[i]) + 5, y: y + 39, fill: 'var(--text2)'}, g1).textContent = fmt(wind[i] / 1000, 1) + ' GW';
    hover(g1, () => `<b>Windräder an ${e}</b><br>${fmt(wind[i] / 1000, 1)} GW`);
    // Großkraftwerke gestapelt
    const g2 = el('g', {}, svg); el('text', {x: l - 8, y: y + 72, 'text-anchor': 'end', fill: 'var(--text2)'}, g2).textContent = 'Großkraftwerke';
    let x0 = l; const sum = Object.values(gross[i]).reduce((a, b) => a + b, 0);
    TRAEGER.forEach(t => { const v = gross[i][t]; if (!v) return; const b = x(v); el('rect', {x: x0, y: y + 58, width: Math.max(.5, b - 1), height: 22, rx: 2, fill: css(QFARBE[t])}, g2); x0 += b; });
    el('text', {x: x0 + 5, y: y + 73, fill: 'var(--text2)'}, g2).textContent = fmt(sum / 1000, 1) + ' GW';
    hover(g2, () => `<b>Großkraftwerke an ${e}</b><br>${TRAEGER.filter(t => gross[i][t] > 50).sort((a, b) => gross[i][b] - gross[i][a]).map(t => `${QNAME[t]}: ${fmt(gross[i][t] / 1000, 1)} GW`).join('<br>')}`); });
  leg('sp-leg', TRAEGER.filter(t => gross.some(d => d[t] > 300)).map(t => [QNAME[t], css(QFARBE[t])]));
  const wv = (wind[0] + wind[1] + wind[2]) / wind.reduce((a, b) => a + b) * 100;
  $('sp-befund').innerHTML = `<b>${fmt(wv, 0)} % der Windleistung</b> hängen an Mittel- und Hochspannung, also an den regionalen Verteilnetzen. Kohle-, Gas- und Kernkraftwerke speisen dagegen meist direkt ins Höchstspannungsnetz.`;
})();

// ── 108 Netzentgelt-Werkstatt ──
(() => {
  const XV = [['ee', 'Anteil Erneuerbare am Strom, %', c => X.kz[c] && X.kz[c].ee], ['quote', 'Anbindung an Nachbarn, %', c => X.quote[c] && X.quote[c][2]],
    ['kmew', 'Netzkilometer je Mio. Einwohner', c => X.kz[c] && X.kz[c].bev && X.netz_km[c] ? kmSum(c) / X.kz[c].bev * 1e6 : null],
    ['kmgw', 'Netzkilometer je GW Kraftwerke', c => X.quote[c] && X.netz_km[c] ? kmSum(c) / X.quote[c][1] * 1000 : null],
    ['hh', 'Haushaltsstrompreis gesamt, ct/kWh', c => X.kz[c] && X.kz[c].hh]];
  $('nw-x').innerHTML = XV.map(([k, n]) => `<option value="${k}">${n}</option>`).join('');
  const zeichne = () => { const svg = $('nw'); svg.innerHTML = ''; const [k, name, f] = XV.find(v => v[0] === $('nw-x').value);
    const P = Object.keys(X.kz).map(c => [c, f(c), X.kz[c].netc != null ? X.kz[c].netc * 100 : null]).filter(p => p[1] != null && p[2] != null && isFinite(p[1]));
    const xs = P.map(p => p[1]), ys = P.map(p => p[2]);
    const a = achsen(svg, {xT: nice(Math.min(0, ...xs), Math.max(...xs)), yT: nice(0, Math.max(...ys)), xLbl: name, yLbl: 'Netzentgelt, ct/kWh', yFmt: v => fmt(v, v % 1 ? 1 : 0)});
    const n = P.length, mx = xs.reduce((s, v) => s + v) / n, my = ys.reduce((s, v) => s + v) / n;
    const sxx = xs.reduce((s, v) => s + (v - mx) ** 2, 0), sxy = P.reduce((s, p) => s + (p[1] - mx) * (p[2] - my), 0), syy = ys.reduce((s, v) => s + (v - my) ** 2, 0);
    const b = sxy / sxx, a0 = my - b * mx, rr = sxy / Math.sqrt(sxx * syy);
    const res = P.map(p => p[2] - a0 - b * p[1]), se = Math.sqrt(res.reduce((s, v) => s + v * v, 0) / (n - 2) / sxx);
    const x0 = Math.min(...xs), x1 = Math.max(...xs);
    el('line', {x1: a.x(x0), x2: a.x(x1), y1: a.y(a0 + b * x0), y2: a.y(a0 + b * x1), stroke: 'var(--text3)', 'stroke-width': 2, 'stroke-dasharray': '5 4'}, svg);
    P.forEach(([c, xv, yv]) => { const g = el('g', {}, svg);
      el('circle', {cx: a.x(xv), cy: a.y(yv), r: c === 'DE' ? 7 : 5.5, fill: c === 'DE' ? 'var(--s2)' : 'var(--s1)', stroke: 'var(--surface)', 'stroke-width': 2}, g);
      if (['DE', 'FR', 'DK', 'ES', 'PL', 'SE', 'IT', 'NL', 'BG', 'BE', 'MT', 'FI'].includes(c)) el('text', {x: a.x(xv) + 8, y: a.y(yv) + 4, fill: 'var(--text2)', 'font-size': 11}, g).textContent = c;
      el('circle', {cx: a.x(xv), cy: a.y(yv), r: 12, fill: 'transparent'}, g);
      hover(g, () => `<b>${ln(c)}</b><br>Netzentgelt ${fmt(yv, 1)} ct/kWh<br>${name}: ${fmt(xv, 1)}`); });
    const t = b / se, sig = Math.abs(t) > 2;
    $('nw-erg').innerHTML = `<b>${n} Länder</b><br>Je +1 bei „${name}“: Netzentgelt <b>${b >= 0 ? '+' : ''}${fmt(b, 3)} ct/kWh</b> (± ${fmt(se, 3)})<br>Korrelation r = <b>${fmt(rr, 2)}</b><br><span style="color:var(--text2)">${sig ? 'Der Zusammenhang ist statistisch deutlich.' : 'Der Zusammenhang ist schwach oder zufällig – andere Faktoren zählen mehr.'}</span><br><br>Deutschland: ${fmt(X.kz.DE.netc * 100, 1)} ct/kWh – ${['ES', 'PT', 'DK'].map(c => X.kz[c] && X.kz[c].netc != null ? `${ln(c)} ${fmt(X.kz[c].netc * 100, 1)}` : '').filter(Boolean).join(', ')}.`;
    return {b, rr}; };
  $('nw-x').onchange = zeichne; const r = zeichne();
  const rang = Object.entries(X.kz).filter(d => d[1].netc != null).sort((a, b) => b[1].netc - a[1].netc).findIndex(d => d[0] === 'DE') + 1;
  $('nw-befund').innerHTML = `Deutsche Haushalte zahlen <b>${fmt(X.kz.DE.netc * 100, 1)} Cent je Kilowattstunde</b> allein fürs Netz – Platz ${rang} in Europa. Länder mit viel Ökostrom haben im Schnitt etwas höhere Netzentgelte (r = ${fmt(r.rr, 2)}), aber Spanien und Portugal zeigen, dass es auch günstig geht. Wählen Sie oben andere Vergleiche.`;
})();

// ── 109 Netzentgelte 2019 → 2025 ──
(() => {
  const L = Object.entries(X.kz).filter(d => d[1].netc != null && d[1].netc19 != null).sort((a, b) => b[1].netc - a[1].netc);
  const svg = $('ne'), a = achsen(svg, {xT: [0, L.length], yT: nice(0, Math.max(...L.map(d => Math.max(d[1].netc, d[1].netc19))) * 100), yLbl: 'ct/kWh', yFmt: v => fmt(v, v % 1 ? 1 : 0), xTicks: [], m: {l: 34, r: 8, t: 24, b: 30}});
  const bw = (a.x(1) - a.x(0));
  L.forEach(([c, d], i) => { const xm = a.x(i + .5), g = el('g', {}, svg), v0 = d.netc19 * 100, v1 = d.netc * 100;
    el('line', {x1: xm, x2: xm, y1: a.y(v0), y2: a.y(v1), stroke: 'var(--border)', 'stroke-width': 3}, g);
    el('circle', {cx: xm, cy: a.y(v0), r: 4.5, fill: 'var(--ref)'}, g);
    el('circle', {cx: xm, cy: a.y(v1), r: 5.5, fill: 'var(--s2)', stroke: 'var(--surface)', 'stroke-width': 1.5}, g);
    el('text', {x: xm, y: 316, 'text-anchor': 'middle', 'font-size': 11, 'font-weight': c === 'DE' ? 700 : 400}, g).textContent = c;
    el('rect', {x: xm - bw / 2, y: 0, width: bw, height: 330, fill: 'transparent'}, g);
    hover(g, () => `<b>${ln(c)}</b><br>2019: ${fmt(v0, 1)} ct/kWh<br>2025: ${fmt(v1, 1)} ct/kWh<br>${v1 >= v0 ? '+' : ''}${fmt(v1 - v0, 1)} ct`); });
  const de = X.kz.DE, st = L.filter(d => d[1].netc > d[1].netc19).length;
  $('ne-befund').innerHTML = `In Deutschland stiegen die Netzentgelte von ${fmt(de.netc19 * 100, 1)} auf <b>${fmt(de.netc * 100, 1)} ct/kWh</b> (+${fmt((de.netc / de.netc19 - 1) * 100, 0)} %). In ${st} von ${L.length} Ländern wurde das Netz teurer – der Ausbau für Wind, Solar, Wärmepumpen und E-Autos kostet überall.`;
})();

// ───────────── Netzkosten je Netzbetreiber (§ 23b EnWG) ─────────────
// Erst der eingebettete Schnappschuss, danach die laufend aktualisierte Datei data/netzkosten.json.
const NK = {D: X.nk || null, live: false, cb: []};
const nkNeu = f => { NK.cb.push(f); if (NK.D) try { f(NK.D); } catch (e) { console.error(e); } };
setTimeout(async () => { try { const r = await fetch('../data/netzkosten.json?v=' + Math.floor(Date.now() / 36e5)); if (!r.ok) return;
  const j = await r.json(), d = j && (j.data || j); if (!d || !d.strom || !d.strom.betreiber) return;
  if (!d.ew_gesamt && d.gv) d.ew_gesamt = Object.values(d.gv).reduce((a, b) => a + b, 0);
  NK.D = d; NK.live = true; NK.cb.forEach(f => { try { f(d); } catch (e) { console.error(e); } }); } catch (e) {} }, 400);
const nkEigen = e => Math.max(0, (e.eog || 0) - (e.vorg || 0));           // ohne Zahlungen an vorgelagerte Netze → keine Doppelzählung
const nkEE = e => (e.ee_hs || 0) + (e.ee_ms || 0) + (e.ee_ns || 0);
const euro = v => Math.abs(v) >= 1e9 ? fmt(v / 1e9, 1) + ' Mrd. €' : Math.abs(v) >= 1e6 ? fmt(v / 1e6, Math.abs(v) >= 1e8 ? 0 : 1) + ' Mio. €' : fmt(v / 1e3, 0) + ' Tsd. €';
const nkKurz = n => (n || '').replace(/\s*(GmbH\s*&\s*Co\.?\s*KG|GmbH|mbH|AG|eG|KG|AöR|Anstalt des öffentlichen Rechts)\s*$/i, '').replace(/\s+/g, ' ').trim();
const nkJahr = D => { const z = {}; Object.values(D.strom.betreiber).forEach(e => { if (e.jahr) z[e.jahr] = (z[e.jahr] || 0) + 1; }); return Object.entries(z).sort((a, b) => b[1] - a[1])[0]?.[0] || ''; };
const nkStand = D => { const s = D.stand || {}, t = s.tabellen || {}, w = s.waelzung || {};
  return `Stand der Tabellen: Strom ${t.strom || '–'}, Gas ${t.gas || '–'}; Verteilung der EE-Netzkosten ${w.stand || '–'}.${NK.live ? ' Laufend aktualisiert.' : ''}`; };
let nbWahl = () => {};
// Kachelbild (squarified treemap): Fläche ∝ Wert
const kacheln = (items, x, y, w, h) => { let rest = items.filter(d => d.v > 0); const tot = rest.reduce((s, d) => s + d.v, 0); if (!tot) return [];
  const k = w * h / tot, out = []; let X0 = x, Y0 = y, W0 = w, H0 = h;
  while (rest.length) { const kurz = Math.min(W0, H0); let reihe = [], best = Infinity, i = 0, sum = 0;
    while (i < rest.length) { const s2 = sum + rest[i].v * k, r2 = [...reihe, rest[i].v * k], mx = Math.max(...r2), mn = Math.min(...r2);
      const schlecht = Math.max(kurz * kurz * mx / (s2 * s2), s2 * s2 / (kurz * kurz * mn)); if (schlecht > best) break; best = schlecht; reihe = r2; sum = s2; i++; }
    const dicke = sum / kurz; let pos = 0;
    rest.slice(0, i).forEach((d, j) => { const len = reihe[j] / dicke; d.r = W0 >= H0 ? [X0, Y0 + pos, dicke, len] : [X0 + pos, Y0, len, dicke]; pos += len; out.push(d); });
    if (W0 >= H0) { X0 += dicke; W0 -= dicke; } else { Y0 += dicke; H0 -= dicke; }
    rest = rest.slice(i); }
  return out; };

// ── 115 Wohin das Geld fürs Netz fließt ──
(() => {
  let modus = 'strom', D;
  const F = {uenb: '--s1', wz: '--s2', vnb: '--s3', gas: '--q-gas', rest: '--ref'};
  const fl = k => `color-mix(in srgb, var(${F[k]}) 58%, var(--surface))`;   // folgt dem Farbschema
  const zeichne = () => { const svg = $('tm'); svg.innerHTML = ''; const breit = svg.clientWidth || 900, W = breit < 600 ? Math.max(300, Math.round(breit)) : 900, H = W < 600 ? Math.round(W * 1.45) : 460, B = D.strom.betreiber, ew = D.ew_gesamt || 83.5e6, jahr = nkJahr(D);
    const liste = modus === 'strom' ? Object.entries(B).map(([nr, e]) => ({nr, e, v: nkEigen(e), g: e.uenb ? 'uenb' : e.wz > 0 ? 'wz' : 'vnb'}))
      : Object.entries((D.gas || {}).betreiber || {}).map(([nr, e]) => ({nr, e, v: nkEigen(e), g: 'gas'}));
    const tot = liste.reduce((s, d) => s + d.v, 0), min = tot * .0008;
    const gruppen = modus === 'strom' ? [['uenb', 'Übertragungsnetze'], ['vnb', 'Verteilnetze']] : [['gas', 'Gasverteilnetze']];
    let x0 = 0;
    gruppen.forEach(([g, gname]) => { const L = liste.filter(d => g === 'vnb' ? d.g !== 'uenb' : d.g === g).sort((a, b) => b.v - a.v);
      const gs = L.reduce((s, d) => s + d.v, 0), hoch = W < 600, gw = hoch ? W : W * gs / tot, gh = hoch ? H * gs / tot : H, gross = L.filter(d => d.v >= min), klein = L.filter(d => d.v < min);
      const items = [...gross]; if (klein.length) items.push({rest: klein, v: klein.reduce((s, d) => s + d.v, 0), g: 'rest'});
      kacheln(items, hoch ? 0 : x0, hoch ? x0 : 0, gw, gh).forEach(d => { const [x, y, w, h] = d.r, gg = el('g', {style: d.rest ? '' : 'cursor:pointer'}, svg);
        el('rect', {x: x + 1, y: y + 1, width: Math.max(0, w - 2), height: Math.max(0, h - 2), rx: 3, style: `fill:${fl(d.g)}`}, gg);
        const name = d.rest ? `${fmt(d.rest.length, 0)} weitere Netzbetreiber` : nkKurz(d.e.n), zeichen = Math.floor((w - 12) / 6.6);
        if (w > 46 && h > 30) { const t = el('text', {x: x + 7, y: y + 17, 'font-size': 12, 'font-weight': 600, style: 'fill:var(--text)'}, gg); t.textContent = name.length > zeichen ? name.slice(0, Math.max(1, zeichen - 1)) + '…' : name;
          if (w > 66) el('text', {x: x + 7, y: y + 31, 'font-size': 11, style: 'fill:var(--text2)'}, gg).textContent = euro(d.v); }
        hover(gg, () => d.rest ? `<b>${name}</b><br>zusammen ${euro(d.v)}<br>je unter ${euro(min)}<br>${d.rest.slice(0, 6).map(r => nkKurz(r.e.n)).join(', ')} …`
          : `<b>${d.e.n}</b><br>Netzkosten ${jahr}: <b>${euro(d.v)}</b> (${fmt(d.v / tot * 100, 1)} %)` + (modus === 'strom' ? `${d.e.engp ? `<br>davon Engpassmanagement ${euro(d.e.engp)}` : ''}${d.e.ima ? `<br>davon Investitionsmaßnahmen ${euro(d.e.ima)}` : ''}${d.e.verm ? `<br>davon vermiedene Netzentgelte ${euro(d.e.verm)}` : ''}${d.e.wz ? `<br>Entlastung durch bundesweite Verteilung: ${euro(d.e.wz)}` : ''}${d.e.ml ? `<br>${fmt(d.e.ml, 0)} Anschlüsse · ${fmt(d.v / d.e.ml, 0)} € je Anschluss` : ''}` : '') + (d.e.vorg ? `<br><span style="color:var(--text3)">zusätzlich an vorgelagerte Netze: ${euro(d.e.vorg)}</span>` : ''));
        if (!d.rest && modus === 'strom') gg.addEventListener('click', () => nbWahl(d.nr)); });
      if (gruppen.length > 1 && !hoch) el('text', {x: x0 + 6, y: H + 16, 'font-size': 12, fill: 'var(--text2)'}, svg).textContent = `${gname}: ${euro(gs)}`;
      x0 += hoch ? gh : gw; });
    svg.setAttribute('viewBox', `0 0 ${W} ${H + (gruppen.length > 1 && W >= 600 ? 22 : 0)}`);
    const S = (D.summen || {}).strom || {}, sum = k => (S[k] ? (S[k].uenb || 0) + (S[k].vnb || 0) : 0);
    const kz = (z, t, f) => `<div><b>${z}</b><span>${f ? `<i style="background:${fl(f)}"></i>` : ''}${t}</span></div>`;
    if (modus === 'strom') { const u = liste.filter(d => d.g === 'uenb').reduce((s, d) => s + d.v, 0), w = liste.filter(d => d.g === 'wz').reduce((s, d) => s + d.v, 0);
      $('tm-z').innerHTML = kz(euro(tot), `Stromnetz ${jahr} insgesamt`) + kz(fmt(tot / ew, 0) + ' €', 'je Einwohner und Jahr') + kz(euro(u), 'Übertragungsnetze', 'uenb')
        + kz(euro(tot - u), 'Verteilnetze', 'vnb') + (sum('engp') > 0 ? kz(euro(sum('engp')), 'davon Engpassmanagement') : '') + kz(euro(((D.stand || {}).waelzung || {}).gesamt || sum('wz')), 'bundesweit umverteilt', 'wz');
      leg('tm-leg', [['Übertragungsnetz (Höchstspannung)', fl('uenb')], ['Verteilnetz mit Entlastung für Wind und Solar', fl('wz')], ['übrige Verteilnetze', fl('vnb')], ['kleinere Netzbetreiber zusammengefasst', fl('rest')]]);
      const top5 = liste.filter(d => !d.e.uenb).sort((a, b) => b.v - a.v).slice(0, 5).reduce((s, d) => s + d.v, 0), n = liste.filter(d => d.v > 0).length;
      $('tm-befund').innerHTML = `Das Stromnetz kostet ${jahr} rund <b>${euro(tot)}</b>, das sind etwa <b>${fmt(tot / ew, 0)} € je Einwohner</b>. Ein Drittel davon entfällt auf die vier Übertragungsnetzbetreiber, der Rest auf ${fmt(n - 4, 0)} Verteilnetzbetreiber – die fünf größten allein tragen ${fmt(top5 / (tot - u) * 100, 0)} % der Verteilnetzkosten.`;
      $('tm-wie').textContent = `Fläche = Netzkosten des Netzbetreibers ${jahr}: angepasste Erlösobergrenze ohne die Zahlungen an vorgelagerte Netze, damit nichts doppelt gezählt wird (diese stecken schon in den Kosten des vorgelagerten Netzes). Netzbetreiber unter ${euro(min)} zusammengefasst. Engpassmanagement: Redispatch und Einspeisemanagement. „Bundesweit umverteilt“: Mehrkosten durch den Ausbau von Wind und Solar, die seit 2025 über einen bundesweiten Aufschlag getragen werden. Antippen öffnet den Netzbetreiber in Grafik 116. Quellen: Regulierungsbehörden (§ 23b EnWG), Bundesnetzagentur, Destatis. ${nkStand(D)}`;
    } else { const vorg = Object.values((D.gas || {}).betreiber || {}).reduce((s, e) => s + (e.vorg || 0), 0);
      $('tm-z').innerHTML = kz(euro(tot), `Gasverteilnetze ${jahr} insgesamt`, 'gas') + kz(fmt(tot / ew, 0) + ' €', 'je Einwohner und Jahr') + kz(euro(vorg), 'zusätzlich an vorgelagerte Netze') + kz(fmt(liste.filter(d => d.v > 0).length, 0), 'Gasverteilnetzbetreiber');
      leg('tm-leg', [['Gasverteilnetz', fl('gas')], ['kleinere Netzbetreiber zusammengefasst', fl('rest')]]);
      $('tm-befund').innerHTML = `Die Gasverteilnetze kosten ${jahr} rund <b>${euro(tot)}</b>, gut ein Fünftel des Stromnetzes. Dazu kommen ${euro(vorg)} für vorgelagerte Netze, vor allem die Fernleitungen.`;
      $('tm-wie').textContent = `Fläche = Netzkosten des Gasverteilnetzbetreibers ${jahr}: angepasste Erlösobergrenze ohne Zahlungen an vorgelagerte Netze. Die Fernleitungsnetze selbst sind in der Tabelle nicht enthalten. Quellen: Regulierungsbehörden (§ 23b EnWG), Destatis. ${nkStand(D)}`; } };
  segment('tm-seg', [['strom', 'Strom'], ['gas', 'Gas']], modus, k => { modus = k; zeichne(); });
  nkNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ── 116 Netzbetreiber-Werkstatt ──
(() => {
  const XV = [['ee', 'angeschlossene Erzeugungsleistung je Anschluss, kW', e => nkEE(e) / e.ml, true, 'Erzeugungsleistung'],
    ['km', 'Leitungslänge je Anschluss, Meter', e => e.km * 1000 / e.ml, true, 'Leitungslänge'],
    ['last', 'Höchstlast je Anschluss, kW', e => e.last / e.ml, false, 'Höchstlast'],
    ['eff', 'Effizienzwert der Regulierung, %', e => e.eff * 100, false, 'Effizienzwert']];
  $('nbw-x').innerHTML = XV.map(([k, n]) => `<option value="${k}">${n}</option>`).join('');
  let D, wahl = null, letzt = null;
  const info = (nr, reg) => { const e = nr && D.strom.betreiber[nr];
    if (!e) { $('nbw-info').innerHTML = reg || ''; return; }
    const v = nkEigen(e), z = (n, w) => w == null || w === '' ? '' : `<tr><td>${n}</td><td>${w}</td></tr>`;
    $('nbw-info').innerHTML = `<b style="font-size:15px">${e.n}</b><table>${z('Netzkosten ' + (e.jahr || ''), euro(v))}${z('je Anschluss', e.ml ? fmt(v / e.ml, 0) + ' €' : null)}${z('Anschlüsse (Messlokationen)', e.ml ? fmt(e.ml, 0) : null)}
      ${z('Einwohner im Netzgebiet', e.ew ? fmt(e.ew, 0) + ` (${fmt(e.gem, 0)} Gem.)` : null)}${z('je Einwohner', e.ew ? fmt(v / e.ew, 0) + ' €' : null)}${z('Leitungslänge', e.km ? fmt(e.km, 0) + ' km' : null)}
      ${z('Erzeugungsleistung im Netz', nkEE(e) ? fmt(nkEE(e) / 1000, 0) + ' MW' : null)}${z('Engpassmanagement', e.engp ? euro(e.engp) : null)}${z('Entlastung (bundesweit verteilt)', e.wz ? `${euro(e.wz)} · ${fmt(e.wz / v * 100, 0)} %` : null)}
      ${z('an vorgelagerte Netze', e.vorg ? euro(e.vorg) : null)}${z('Effizienzwert', e.eff ? fmt(e.eff * 100, 1) + ' %' : null)}</table>
      ${e.ml ? '' : `<div style="margin-top:6px;font-size:12px;color:var(--text2)">Keine Strukturdaten veröffentlicht (${e.uenb ? 'Übertragungsnetz' : 'vereinfachtes Verfahren für kleinere Netzbetreiber'}), deshalb nicht im Diagramm.</div>`}
      <div style="margin-top:6px"><button class="knopf" id="nbw-zu">Zur Übersicht</button></div>`;
    $('nbw-zu').onclick = () => { wahl = null; $('nbw-q').value = ''; zeichne(); }; };
  const zeichne = () => { const svg = $('nbw'); svg.innerHTML = ''; const [k, name, f, lg, kurz] = XV.find(v => v[0] === $('nbw-x').value), B = D.strom.betreiber;
    const P = Object.entries(B).filter(([, e]) => !e.uenb && e.ml >= 1000 && nkEigen(e) > 0).map(([nr, e]) => [nr, e, f(e), nkEigen(e) / e.ml])
      .filter(p => p[2] != null && isFinite(p[2]) && (!lg || p[2] > 0) && p[3] < 3000);
    const tx = v => lg ? Math.log10(v) : v, xs = P.map(p => tx(p[2])), ys = P.map(p => p[3]);
    let xT; if (lg) { const st = [.1, .2, .5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000].map(Math.log10), lo = Math.min(...xs), hi = Math.max(...xs); xT = [st.filter(v => v <= lo).at(-1) ?? lo, ...st.filter(v => v > lo && v < hi), st.find(v => v >= hi) ?? hi]; }
    else xT = nice(Math.min(...xs), Math.max(...xs));
    const yT = nice(0, Math.max(...ys));
    const a = achsen(svg, {xT, yT, xLbl: name + (lg ? ' (logarithmisch)' : ''), yLbl: 'Netzkosten je Anschluss, € im Jahr', xFmt: v => { const w = lg ? 10 ** v : v; return fmt(w, w < 1 ? 1 : 0); }});
    const n = P.length, mx = xs.reduce((s, v) => s + v) / n, my = ys.reduce((s, v) => s + v) / n;
    const sxx = xs.reduce((s, v) => s + (v - mx) ** 2, 0), sxy = xs.reduce((s, v, i) => s + (v - mx) * (ys[i] - my), 0), syy = ys.reduce((s, v) => s + (v - my) ** 2, 0);
    const b = sxy / sxx, a0 = my - b * mx, rr = sxy / Math.sqrt(sxx * syy), x0 = Math.min(...xs), x1 = Math.max(...xs);
    el('line', {x1: a.x(x0), x2: a.x(x1), y1: a.y(a0 + b * x0), y2: a.y(a0 + b * x1), stroke: 'var(--text3)', 'stroke-width': 2, 'stroke-dasharray': '5 4'}, svg);
    const mxml = Math.max(...P.map(p => p[1].ml)), belegt = [];
    const frei = (x, y, w) => { if (belegt.some(b => x < b[0] + b[2] && x + w > b[0] && Math.abs(y - b[1]) < 13)) return false; belegt.push([x, y, w]); return true; };
    [...P].sort((p, q) => q[1].ml - p[1].ml).forEach(([nr, e, xv, yv]) => { const g = el('g', {style: 'cursor:pointer'}, svg), r = 3.5 + 11 * Math.sqrt(e.ml / mxml), an = nr === wahl;
      el('circle', {cx: a.x(tx(xv)), cy: a.y(yv), r, fill: e.wz > 0 ? 'var(--s2)' : 'var(--s1)', 'fill-opacity': wahl && !an ? .35 : .85, stroke: an ? 'var(--text)' : 'var(--surface)', 'stroke-width': an ? 2.5 : 1.5}, g);
      const lx = a.x(tx(xv)) + r + 4, lt = nkKurz(e.n);
      if (an || (!wahl && e.ml > mxml * .12 && lx + lt.length * 6.2 < 636 && frei(lx, a.y(yv), lt.length * 6.2))) el('text', {x: a.x(tx(xv)) + r + 4, y: a.y(yv) + 4, 'font-size': 11, 'font-weight': an ? 700 : 400, style: 'fill:var(--text);paint-order:stroke;stroke:var(--surface);stroke-width:3px;stroke-linejoin:round'}, g).textContent = nkKurz(e.n);
      el('circle', {cx: a.x(tx(xv)), cy: a.y(yv), r: Math.max(r, 9), fill: 'transparent'}, g);
      hover(g, () => `<b>${e.n}</b><br>${fmt(yv, 0)} € je Anschluss<br>${kurz}: ${fmt(xv, xv < 10 ? 1 : 0)}<br>${fmt(e.ml, 0)} Anschlüsse${e.wz ? `<br>Entlastung ${euro(e.wz)}` : ''}`);
      g.addEventListener('click', () => { wahl = nr; $('nbw-q').value = e.n; zeichne(); }); });
    const eff = lg ? b * Math.log10(2) : b, se = Math.sqrt(xs.reduce((s, v, i) => s + (ys[i] - a0 - b * v) ** 2, 0) / (n - 2) / sxx), sig = Math.abs(b / se) > 2;
    const reg = `<b>${n} Netzbetreiber</b> mit veröffentlichten Strukturdaten<br>${lg ? `Bei doppelt so viel ${kurz} je Anschluss` : `Je +1 bei ${kurz}`}: Netzkosten je Anschluss im Schnitt <b>${eff >= 0 ? '+' : ''}${fmt(eff, 0)} €</b><br>Korrelation r = <b>${fmt(rr, 2)}</b><br><span style="color:var(--text2)">${sig ? 'Der Zusammenhang ist statistisch deutlich.' : 'Der Zusammenhang ist statistisch schwach.'} Zusammenhang heißt nicht Ursache. Punkt antippen oder oben suchen für Details.</span>`;
    letzt = {k, rr, eff, n, P};
    info(wahl, reg); return letzt; };
  nbWahl = nr => { wahl = nr; const e = D.strom.betreiber[nr]; $('nbw-q').value = e ? e.n : ''; zeichne(); $('nbw').closest('.card').scrollIntoView({behavior: 'smooth', block: 'start'}); };
  $('nbw-x').onchange = zeichne;
  $('nbw-q').addEventListener('change', ev => { const v = ev.target.value.trim().toLowerCase(); if (!v) { wahl = null; zeichne(); return; }
    const L = Object.entries(D.strom.betreiber); const t = L.find(([, e]) => e.n.toLowerCase() === v) || L.find(([, e]) => e.n.toLowerCase().includes(v)); if (t) { wahl = t[0]; zeichne(); } });
  leg('nbw-leg', [['mit Entlastung für Wind und Solar', css('--s2')], ['ohne', css('--s1')], ['Kreisgröße: Zahl der Anschlüsse', 'transparent']]);
  nkNeu(d => { D = d;
    $('nbw-dl').innerHTML = Object.values(D.strom.betreiber).filter(e => nkEigen(e) > 0).map(e => e.n).sort((a, b) => a.localeCompare(b, 'de')).map(n => `<option value="${n.replace(/"/g, '&quot;')}">`).join('');
    const sel = $('nbw-x').value; $('nbw-x').value = 'ee'; const r = zeichne(); const q = r.P.map(p => p[3]).sort((a, b) => a - b), med = q[Math.floor(q.length / 2)];
    $('nbw-x').value = sel; zeichne();
    $('nbw-befund').innerHTML = `Ein Stromanschluss kostet im mittleren Verteilnetz <b>${fmt(med, 0)} € Netzkosten im Jahr</b>. Wo viel Wind- und Solarleistung angeschlossen ist, liegt der Wert deutlich höher (r = ${fmt(r.rr, 2)}): Ländliche Netze mit langen Leitungen und vielen Anlagen müssen stärker ausgebaut werden und haben weniger Kunden, auf die sie die Kosten verteilen.`;
    $('nbw-wie').textContent = `Netzkosten = angepasste Erlösobergrenze ${nkJahr(D)} ohne Zahlungen an vorgelagerte Netze, geteilt durch die Zahl der Messlokationen. Strukturdaten (Anschlüsse, Leitungslänge, Höchstlast, Erzeugungsleistung) aus dem Effizienzvergleich der 4. Regulierungsperiode; sie liegen nur für Netzbetreiber im Regelverfahren vor, ohne Übertragungsnetze. Regression über den Logarithmus der x-Größe bei logarithmischer Achse. Einwohner im Netzgebiet: Gemeinden über die Anlagen im Niederspannungsnetz laut Marktstammdatenregister zugeordnet. Quellen: Regulierungsbehörden (§ 23b EnWG), Bundesnetzagentur, Destatis. ${nkStand(D)}`; });
})();

// ── 117 Entlastung für Wind- und Solarregionen ──
(() => {
  let modus = 'betrag', D;
  const zeichne = () => { const svg = $('wz'), B = D.strom.betreiber;
    const L = Object.values(B).filter(e => e.wz > 0).map(e => ({e, v: e.wz, ant: nkEigen(e) > 0 ? e.wz / nkEigen(e) * 100 : null}));
    const S = modus === 'betrag' ? L.sort((a, b) => b.v - a.v) : L.filter(d => d.ant != null && nkEigen(d.e) > 5e6).sort((a, b) => b.ant - a.ant), top = S.slice(0, 20);
    const breit = svg.clientWidth || 900, W = breit < 600 ? Math.max(300, Math.round(breit)) : 900, eng = W < 600, zch = eng ? 17 : 34;
    svg.setAttribute('viewBox', `0 0 ${W} ${top.length * 24 + 12}`);
    balkenH(svg, top.map(d => ({...d, tip: () => `<b>${d.e.n}</b><br>Entlastung ${euro(d.v)}${d.ant != null ? `<br>${fmt(d.ant, 0)} % der eigenen Netzkosten (${euro(nkEigen(d.e))})` : ''}${d.e.ew ? `<br>${fmt(d.v / d.e.ew, 0)} € je Einwohner im Netzgebiet` : ''}`})),
      {wert: d => modus === 'betrag' ? d.v / 1e6 : d.ant, label: d => { const n = nkKurz(d.e.n); return n.length > zch ? n.slice(0, zch - 1) + '…' : n; }, farbe: () => css('--s2'), links: eng ? 118 : 250, rechts: eng ? 74 : 150,
       fmtW: v => modus === 'betrag' ? fmt(v, v < 10 ? 1 : 0) + ' Mio. €' : fmt(v, 0) + (eng ? ' %' : ' % der Netzkosten')});
    const w = (D.stand || {}).waelzung || {}, ges = w.gesamt || L.reduce((s, d) => s + d.v, 0), kz = (z, t) => `<div><b>${z}</b><span>${t}</span></div>`;
    $('wz-z').innerHTML = kz(euro(ges), 'werden bundesweit umverteilt') + kz(fmt(L.length, 0), 'Netzbetreiber werden entlastet')
      + (w.aufschlag_ct ? kz(fmt(w.aufschlag_ct, 2) + ' ct/kWh', `Aufschlag für besondere Netznutzung ${w.aufschlag_jahr || ''}${w.anteil_ee ? `, davon rund ${w.anteil_ee} % für diese Entlastung` : ''}`)
        + kz(fmt(3500 * w.aufschlag_ct / 100 * (w.anteil_ee || 100) / 100, 0) + ' €', 'trägt ein Haushalt mit 3.500 kWh im Jahr dazu bei') : '');
    const t5 = L.sort((a, b) => b.v - a.v).slice(0, 5).reduce((s, d) => s + d.v, 0);
    $('wz-befund').innerHTML = `Netzbetreiber, an deren Netz besonders viel Wind- und Solarleistung hängt, dürfen einen Teil der Ausbaukosten auf alle Stromkunden in Deutschland verteilen: <b>${euro(ges)}</b> im Jahr. Fünf große Verteilnetze im Norden, Osten und in Bayern erhalten davon ${fmt(t5 / ges * 100, 0)} %.`;
    $('wz-wie').textContent = `Liste der wälzungsberechtigten Netzbetreiber der Bundesnetzagentur (Festlegung BK8-24-001-A, Stand ${w.stand || '–'}), Beträge in Euro je Jahr. Anteil = Entlastung geteilt durch die Netzkosten des Netzbetreibers (angepasste Erlösobergrenze ohne vorgelagerte Netze, § 23b EnWG); nur Netzbetreiber über 5 Mio. € Netzkosten. Die Namen der Liste sind den Betriebsnummern über Namensabgleich zugeordnet. Aufschlag: Bundesnetzagentur. ${nkStand(D)}`; };
  segment('wz-seg', [['betrag', 'Betrag'], ['anteil', 'Anteil an den Netzkosten']], modus, k => { modus = k; zeichne(); });
  nkNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ───────────── Ausbau, Planung und Rückbau (Marktstammdatenregister) ─────────────
// Erst der eingebettete Schnappschuss (nur Summen), danach die wöchentlich aktualisierte Datei data/mastr_ausbau.json.
const AB = {D: X.ab || null, live: false, cb: []};
const abNeu = f => { AB.cb.push(f); if (AB.D) try { f(AB.D); } catch (e) { console.error(e); } };
setTimeout(async () => { try { const r = await fetch('../data/mastr_ausbau.json?v=' + Math.floor(Date.now() / 36e5)); if (!r.ok) return;
  const j = await r.json(), d = j && (j.data || j); if (!d || !d.planung_summen || !d.wind || !d.dach || !d.solarparks) return;
  AB.D = d; AB.live = true; AB.cb.forEach(f => { try { f(d); } catch (e) { console.error(e); } }); } catch (e) {} }, 700);
const abStand = D => `Marktstammdatenregister der Bundesnetzagentur, Stand ${D.stand ? new Date(D.stand).toLocaleDateString('de-DE') : '–'}.${AB.live ? ' Wöchentlich aktualisiert.' : ''}`;
const abJahr = D => (D.planung_summen && D.planung_summen.stand_jahr) || new Date(D.stand || X.stand).getFullYear();
const gw = (mw, d) => fmt(mw / 1000, d ?? (Math.abs(mw) >= 1e4 ? 0 : 1)) + ' GW';
const ART = {wl: ['Wind an Land', '--q-wind'], ws: ['Wind auf See', '--s3'], pv: ['Solar ab 1 MW', '--q-solar'], bs: ['Batteriespeicher', '--s7'], gas: ['Gaskraftwerke', '--q-gas'], bio: ['Biomasse', '--q-bio'], so: ['Sonstige', '--ref']};
const artVon = a => ART[a] ? a : 'so';
const kzA = (z, t, f) => `<div><b>${f ? `<i style="background:var(${f})"></i>` : ''}${z}</b><span>${t}</span></div>`;
const LAND = {BW: 'Baden-Württemberg', BY: 'Bayern', BE: 'Berlin', BB: 'Brandenburg', HB: 'Bremen', HH: 'Hamburg', HE: 'Hessen', MV: 'Mecklenburg-Vorpommern', NI: 'Niedersachsen', NW: 'Nordrhein-Westfalen',
  RP: 'Rheinland-Pfalz', SL: 'Saarland', SN: 'Sachsen', ST: 'Sachsen-Anhalt', SH: 'Schleswig-Holstein', TH: 'Thüringen', AWZ: 'Nord- und Ostsee (AWZ)', ka: 'ohne Angabe'};
const breite = (svg, voll = 900) => { const b = svg.clientWidth || voll; return b < 600 ? Math.max(300, Math.round(b)) : voll; };
// gestapelte Säulen (eine Achse, 2px Fuge zwischen den Segmenten)
const saeulen = (svg, spalten, reihen, {wert, farbe, yLbl, yFmt = v => fmt(v, 0), tip, xFmt = s => s, summe, m}) => {
  const tot = spalten.map(s => reihen.reduce((t, r) => t + Math.max(0, wert(s, r)), 0)), yT = nice(0, Math.max(...tot, 1e-9));
  const a = achsen(svg, {xT: [-.5, spalten.length - .5], yT, xTicks: [], yLbl, yFmt, m: m || {l: 46, r: 10, t: 28, b: 30}}), bw = a.x(1) - a.x(0);
  const jedes = Math.ceil(spalten.length / Math.max(1, Math.floor((a.W - 60) / 46)));
  spalten.forEach((s, i) => { const g = el('g', {}, svg); let y0 = 0;
    reihen.forEach(r => { const v = Math.max(0, wert(s, r)); if (!v) return; const h = a.y(y0) - a.y(y0 + v);
      el('rect', {x: a.x(i) - bw * .38, y: a.y(y0 + v), width: bw * .76, height: Math.max(.5, h - (y0 > 0 ? 2 : 0)), rx: 2, style: `fill:var(${farbe(r)})`}, g); y0 += v; });
    if (i % jedes === 0 || i === spalten.length - 1) el('text', {x: a.x(i), y: a.H - a.m.b + 16, 'text-anchor': 'middle'}, svg).textContent = xFmt(s, i);
    if (summe && tot[i] > 0) el('text', {x: a.x(i), y: a.y(tot[i]) - 5, 'text-anchor': 'middle', 'font-size': 11, style: 'fill:var(--text2)'}, g).textContent = summe(tot[i], s);
    el('rect', {x: a.x(i) - bw / 2, y: 0, width: bw, height: a.H, fill: 'transparent'}, g); hover(g, () => tip(s, i, tot[i])); });
  return a; };

// ── 118 Was schon geplant ist ──
(() => {
  let modus = 'jahr', D;
  const zeichne = () => { const S = D.planung_summen, J0 = abJahr(D), svg = $('pl'); svg.innerHTML = '';
    const reihen = ['wl', 'ws', 'pv', 'bs', 'gas', 'bio', 'so'];
    const bucket = k => k === 'ka' ? 'ka' : +k < J0 ? 'alt' : +k > J0 + 4 ? 'spaet' : k;
    const T = {}, L = {}, G = {};
    Object.entries(S.jahr).forEach(([a, J]) => Object.entries(J).forEach(([k, v]) => { const t = ((T[bucket(k)] ||= {})[artVon(a)] ||= [0, 0, 0]); t[0] += v[0]; t[1] += v[1]; t[2] += v[2]; }));
    Object.entries(S.land).forEach(([a, J]) => Object.entries(J).forEach(([k, v]) => { const l = (L[k] ||= {}); l[artVon(a)] = (l[artVon(a)] || 0) + v; }));
    Object.entries(S.gesamt).forEach(([a, v]) => { const g = (G[artVon(a)] ||= [0, 0, 0, 0]); v.forEach((x, i) => g[i] += x); });
    const eng = breite(svg) < 600, W = breite(svg);
    const tipT = (titel, z, tot) => `<b>${titel}</b> · ${gw(tot)} geplant<br>${reihen.filter(r => z && z[r] && (Array.isArray(z[r]) ? z[r][1] : z[r]) >= 1).map(r => { const v = z[r], mw = Array.isArray(v) ? v[1] : v;
      return `<i style="display:inline-block;width:9px;height:9px;border-radius:2px;background:var(${ART[r][1]});margin-right:5px"></i>${ART[r][0]}: ${gw(mw, mw < 1000 ? 2 : 1)}${Array.isArray(v) ? ` (${fmt(v[0], 0)} ${r === 'wl' || r === 'ws' ? 'Windräder' : 'Anlagen'}${v[2] > 0 ? `, ${fmt(v[2] / 1000, 1)} GWh` : ''})` : ''}`; }).join('<br>')}`;
    if (modus === 'jahr') {
      const BK = ['alt', ...[0, 1, 2, 3, 4].map(i => String(J0 + i)), 'spaet', 'ka'].filter(b => T[b]);
      const BN = b => b === 'alt' ? `überfällig: geplant vor ${J0}, noch nicht in Betrieb` : b === 'spaet' ? `geplant ab ${J0 + 5}` : b === 'ka' ? 'ohne geplantes Datum' : `geplante Inbetriebnahme ${b}`;
      svg.setAttribute('viewBox', `0 0 ${W} ${eng ? 330 : 360}`);
      saeulen(svg, BK, reihen, {wert: (b, r) => (T[b][r] || [0, 0])[1] / 1000, farbe: r => ART[r][1], yLbl: 'Gigawatt', summe: v => fmt(v, v < 10 ? 1 : 0),
        xFmt: b => b === 'alt' ? (eng ? 'früher' : 'überfällig') : b === 'spaet' ? `ab ${J0 + 5}` : b === 'ka' ? 'o. Datum' : b, tip: b => tipT(BN(b), T[b], reihen.reduce((t, r) => t + (T[b][r] || [0, 0])[1], 0))});
    } else {
      const LK = Object.keys(L).sort((p, q) => Object.values(L[q]).reduce((a, b) => a + b, 0) - Object.values(L[p]).reduce((a, b) => a + b, 0));
      const links = eng ? 92 : 190, zh = 22, H = LK.length * zh + 34; svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
      const mx = Math.max(...LK.map(k => Object.values(L[k]).reduce((a, b) => a + b, 0))) / 1000, xT = nice(0, mx), x = v => links + v / xT.at(-1) * (W - links - 46);
      xT.forEach(v => { el('line', {x1: x(v), x2: x(v), y1: 4, y2: H - 22, stroke: v ? 'var(--grid)' : 'var(--axis)'}, svg); el('text', {x: x(v), y: H - 6, 'text-anchor': 'middle', 'font-size': 10.5}, svg).textContent = fmt(v, 0); });
      el('text', {x: W - 4, y: H - 6, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = 'GW';
      LK.forEach((k, i) => { const y = 4 + i * zh, g = el('g', {}, svg); let x0 = 0; const tot = Object.values(L[k]).reduce((a, b) => a + b, 0);
        el('text', {x: links - 8, y: y + zh / 2 + 4, 'text-anchor': 'end'}, g).textContent = eng ? k : LAND[k] || k;
        reihen.forEach(r => { const v = (L[k][r] || 0) / 1000; if (v <= 0) return; el('rect', {x: x(x0) + (x0 > 0 ? 1 : 0), y: y + 3, width: Math.max(.5, x(x0 + v) - x(x0) - (x0 > 0 ? 1 : 0)), height: zh - 6, rx: 2, style: `fill:var(${ART[r][1]})`}, g); x0 += v; });
        el('text', {x: x(x0) + 5, y: y + zh / 2 + 4, 'font-size': 11, style: 'fill:var(--text2)'}, g).textContent = fmt(tot / 1000, 1);
        el('rect', {x: 0, y, width: W, height: zh, fill: 'transparent'}, g); hover(g, () => tipT(LAND[k] || k, L[k], tot)); });
    }
    leg('pl-leg', reihen.filter(r => G[r] && G[r][1] > 0).map(r => [ART[r][0], `var(${ART[r][1]})`]));
    const wl = G.wl || [0, 0, 0, 0], bs = G.bs || [0, 0, 0, 0], gas = G.gas || [0, 0, 0, 0], pv = G.pv || [0, 0, 0, 0], ws = G.ws || [0, 0, 0, 0];
    const heute = Object.values(D.wind.jahr).reduce((s, v) => s + v[1], 0), alle = Object.values(G).reduce((s, v) => s + v[1], 0);
    $('pl-z').innerHTML = kzA(gw(wl[1]), `Wind an Land: ${fmt(wl[0], 0)} Windräder, ${fmt(wl[3] / Math.max(1, wl[0]) * 100, 0)} % mit Genehmigung`, ART.wl[1]) + kzA(gw(bs[1]), `Batteriespeicher mit ${fmt(bs[2] / 1000, 0)} GWh`, ART.bs[1])
      + kzA(gw(gas[1]), 'Gaskraftwerke', ART.gas[1]) + kzA(gw(ws[1]), 'Wind auf See', ART.ws[1]) + kzA(gw(pv[1]), 'Solar ab 1 MW (unvollständig)', ART.pv[1]);
    const jahre = Object.entries(T).filter(([b]) => /^\d+$/.test(b)).map(([b, z]) => [b, Object.values(z).reduce((s, v) => s + v[1], 0)]).sort((p, q) => q[1] - p[1]).slice(0, 2).map(x => x[0]).sort();
    $('pl-befund').innerHTML = `Im Register stehen geplante Anlagen ab 1 MW mit zusammen <b>${gw(alle)}</b>. Allein die geplanten Windräder an Land bringen ${gw(wl[1])} – das wären ${fmt(wl[1] / heute * 100, 0)} % mehr als die heute laufende Windleistung an Land (${gw(heute)}). Dazu kommen ${gw(bs[1])} Batteriespeicher und ${gw(gas[1])} Gaskraftwerke. Die meisten Vorhaben sollen ${jahre.join(' und ')} ans Netz gehen.`;
    $('pl-wie').textContent = `Einheiten ab 1 MW mit dem Status „In Planung“, nach dem geplanten Datum der Inbetriebnahme oder nach Bundesland. „Überfällig“: Das geplante Datum ist verstrichen, die Anlage ist aber noch nicht als in Betrieb gemeldet. Windräder müssen schon mit der Genehmigung gemeldet werden; ob sie gebaut werden, hängt unter anderem vom Zuschlag in der Ausschreibung ab. Solaranlagen werden meist erst mit der Inbetriebnahme eingetragen, die Solar-Planung ist daher stark unvollständig. Leistung brutto, bei Speichern zusätzlich nutzbare Kapazität. ${abStand(D)}`; };
  segment('pl-seg', [['jahr', 'nach geplantem Jahr'], ['land', 'nach Bundesland']], modus, k => { modus = k; zeichne(); });
  abNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ── 122 Großbatteriespeicher ──
(() => {
  let modus = 'gw', D;
  const KW = /Jänschwalde|Boxberg|Lippendorf|Schwarze Pumpe|Gundremmingen|Philippsburg|Grohnde|Brokdorf|Biblis|Isar|Grafenrheinfeld|Krümmel|Brunsbüttel|Unterweser|Emsland|Neckarwestheim|Neurath|Niederaußem|Weisweiler|Frimmersdorf|Datteln|Scholven|Ibbenbüren|Bergkamen|Heyden|Voerde|Walsum|Staudinger|Mehrum|Wilhelmshaven|Moorburg|Lünen|Gersteinwerk|Westfalen|Schkopau|Buschhaus|Jänsch/i;
  const zeichne = () => { const J0 = abJahr(D), SJ = D.speicher_jahre || {}, bsJ = SJ.bs || {}, psJ = SJ.ps || {}, P = (D.planung_summen.jahr.bs || {}), i = modus === 'gw' ? 1 : 2, svg = $('bs');
    const jahre = Object.keys(bsJ).filter(k => /^\d+$/.test(k)).map(Number), j0 = Math.max(2012, Math.min(...jahre));
    const kum = [], plan = []; let s = Object.entries(bsJ).filter(([k]) => k === 'ka' || +k < j0).reduce((t, [, v]) => t + v[i], 0);
    for (let j = j0; j <= J0; j++) { s += (bsJ[j] || [0, 0, 0])[i]; kum.push([j, s]); }
    let p = s + Object.entries(P).filter(([k]) => k !== 'ka' && +k <= J0).reduce((t, [, v]) => t + v[i], 0); plan.push([J0, s], [J0 + .999, p]);
    const ende = Math.max(J0 + 3, ...Object.keys(P).filter(k => /^\d+$/.test(k)).map(Number).filter(k => k <= J0 + 6));
    for (let j = J0 + 1; j <= ende; j++) { p += (P[j] || [0, 0, 0])[i]; plan.push([j + .999, p]); }
    const psSum = modus === 'gw' ? Object.values(psJ).reduce((t, v) => t + v[1], 0) : 0, eng = breite(svg, 640) < 520, W = breite(svg, 640);
    svg.innerHTML = ''; svg.setAttribute('viewBox', `0 0 ${W} ${eng ? 320 : 380}`);
    const yT = nice(0, Math.max(p, psSum) / 1000), a = achsen(svg, {xT: [j0, ende + 1], yT, xTicks: [], yLbl: modus === 'gw' ? 'Gigawatt (Leistung)' : 'Gigawattstunden (Kapazität)', yFmt: v => fmt(v, yT.at(-1) < 5 ? 1 : 0), m: {l: 46, r: eng ? 12 : 20, t: 30, b: 30}});
    for (let j = j0; j <= ende; j += (eng ? 3 : 2)) el('text', {x: a.x(j + .5), y: a.H - a.m.b + 16, 'text-anchor': 'middle'}, svg).textContent = j;
    el('path', {d: `M${a.x(j0)},${a.y(0)}` + kum.map(([j, v]) => `L${a.x(j + 1)},${a.y(v / 1000)}`).join('') + `L${a.x(J0 + 1)},${a.y(0)}Z`, style: 'fill:color-mix(in srgb,var(--s7) 30%,var(--surface))'}, svg);
    el('path', {d: `M${a.x(j0)},${a.y(0)}` + kum.map(([j, v]) => `L${a.x(j + 1)},${a.y(v / 1000)}`).join(''), fill: 'none', style: 'stroke:var(--s7)', 'stroke-width': 2}, svg);
    el('path', {d: `M${a.x(J0 + 1)},${a.y(s / 1000)}` + plan.slice(1).map(([j, v]) => `L${a.x(j + .001)},${a.y(v / 1000)}`).join(''), fill: 'none', style: 'stroke:var(--s7)', 'stroke-width': 2, 'stroke-dasharray': '5 4'}, svg);
    if (psSum > 0) { const y = a.y(psSum / 1000); el('line', {x1: a.m.l, x2: a.W - a.m.r, y1: y, y2: y, stroke: 'var(--ref)', 'stroke-dasharray': '2 3'}, svg);
      el('text', {x: a.m.l + 6, y: y - 6, 'font-size': 11, style: 'fill:var(--text2)'}, svg).textContent = `alle Pumpspeicher heute: ${fmt(psSum / 1000, 1)} ${modus === 'gw' ? 'GW' : 'GWh'}`; }
    el('text', {x: a.x(J0 + 1) - 6, y: a.y(s / 1000) - 8, 'text-anchor': 'end', 'font-size': 11.5, 'font-weight': 650}, svg).textContent = `in Betrieb ${fmt(s / 1000, 1)}`;
    el('text', {x: Math.min(a.x(ende + 1) - 2, a.W - 4), y: a.y(p / 1000) - 8, 'text-anchor': 'end', 'font-size': 11.5, 'font-weight': 650}, svg).textContent = `mit Planung ${fmt(p / 1000, 1)}`;
    const E = modus === 'gw' ? 'GW' : 'GWh';
    for (let j = j0; j <= ende; j++) { const g = el('g', {}, svg); el('rect', {x: a.x(j), y: 0, width: a.x(j + 1) - a.x(j), height: a.H - a.m.b, fill: 'transparent'}, g);
      hover(g, () => { if (j <= J0) { const v = bsJ[j] || [0, 0, 0], k = kum.find(x => x[0] === j); return `<b>${j}${j === J0 ? ' (bis heute)' : ''}</b><br>neu in Betrieb: ${fmt(v[0], 0)} Speicher, ${fmt(v[1] / 1000, 2)} GW, ${fmt(v[2] / 1000, 2)} GWh<br>Bestand Ende ${j}: ${fmt(k[1] / 1000, 2)} ${E}`; }
        const v = P[j] || [0, 0, 0], k = plan.find(x => Math.floor(x[0]) === j); return `<b>${j} (geplant)</b><br>${fmt(v[0], 0)} Speicher, ${fmt(v[1] / 1000, 2)} GW, ${fmt(v[2] / 1000, 2)} GWh<br>Bestand, wenn alles gebaut wird: ${fmt((k ? k[1] : p) / 1000, 1)} ${E}`; }); }
    leg('bs-leg', [['in Betrieb (Batteriespeicher ab 1 MW)', 'var(--s7)'], ['dazu geplant', 'var(--s7)', true], ...(modus === 'gw' ? [['Pumpspeicher zum Vergleich', 'var(--ref)', true]] : [])]);
    const best = Object.values(bsJ).reduce((t, v) => [t[0] + v[0], t[1] + v[1], t[2] + v[2]], [0, 0, 0]), ges = D.planung_summen.gesamt.bs || [0, 0, 0, 0], neu = bsJ[J0] || [0, 0, 0];
    const vorher = Object.entries(bsJ).filter(([k]) => k !== String(J0)).reduce((t, [, v]) => t + v[1], 0), psGW = Object.values(psJ).reduce((t, v) => t + v[1], 0);
    $('bs-z').innerHTML = kzA(gw(best[1], 1), `in Betrieb, ${fmt(best[2] / 1000, 1)} GWh, ${fmt(best[0], 0)} Speicher`, '--s7') + kzA(gw(neu[1], 1), `neu seit Januar ${J0}`) + kzA(gw(ges[1], 1), `geplant, ${fmt(ges[2] / 1000, 0)} GWh, ${fmt(ges[0], 0)} Speicher`) + kzA(gw(psGW, 1), 'alle Pumpspeicher zum Vergleich', '--ref');
    const top = (D.planung_summen.groesste.bs || []).slice(0, 8), amKW = top.filter(z => KW.test(z[0])).length;
    $('bs-info').innerHTML = `<b>Die größten geplanten Speicher</b><table>${top.map(z => `<tr><td>${z[0]}<br><span style="color:var(--text3)">${LAND[z[1]] || z[1] || ''}${z[4] ? ', geplant ' + z[4].slice(0, 4) : ''}</span></td><td>${fmt(z[2], 0)} MW${z[3] ? `<br><span style="color:var(--text3)">${fmt(z[3], 0)} MWh</span>` : ''}</td></tr>`).join('')}</table>`;
    $('bs-befund').innerHTML = `Große Batteriespeicher leisten heute <b>${gw(best[1], 1)}</b>${neu[1] > vorher * .5 ? ` – ${fmt(neu[1] / 1000, 1)} GW davon kamen erst ${J0} dazu` : ''}. Geplant sind weitere ${gw(ges[1], 1)} mit ${fmt(ges[2] / 1000, 0)} GWh – ${ges[1] > psGW ? 'mehr Leistung als alle Pumpspeicher-Kraftwerke zusammen' : `zum Vergleich: alle Pumpspeicher leisten ${gw(psGW, 1)}`}.${amKW >= 3 ? ` ${amKW} der 8 größten Projekte entstehen an Standorten alter Kohle- oder Atomkraftwerke, wo starke Netzanschlüsse frei werden.` : ''}`;
    $('bs-wie').textContent = `Batteriespeicher ab 1 MW: in Betrieb nach Inbetriebnahmejahr (aufsummiert), geplant nach geplantem Datum der Inbetriebnahme; Speicher mit überfälligem Datum zählen zum laufenden Jahr, Speicher ohne Datum fehlen in der Linie. Leistung brutto, Kapazität = nutzbare Speicherkapazität. Pumpspeicher: alle Anlagen ab 1 MW in Betrieb, nur bei der Leistung gezeigt – ihre Kapazitätsangaben im Register sind lückenhaft. ${abStand(D)}`; };
  segment('bs-seg', [['gw', 'Leistung (GW)'], ['gwh', 'Kapazität (GWh)']], modus, k => { modus = k; zeichne(); });
  abNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ── 120 Solarparks: worauf sie gebaut werden ──
(() => {
  let modus = 'gw', D;
  const GR = [['acker', 'Ackerland', '--s4'], ['agrar', 'sonstige Landwirtschaft', '--s5'], ['gruen', 'Grünland', '--s6'], ['siedlung', 'Gewerbe, Bergbau, Konversion', '--s1'], ['verkehr', 'Verkehrsflächen', '--s2'],
    ['natur', 'Wald, Heide, Moor, Gewässer', '--q-wasser'], ['ka', 'keine Angabe', '--grid']];
  const LF = 16.6e6;   // landwirtschaftlich genutzte Fläche in Deutschland, Hektar (Destatis, Agrarstrukturerhebung 2023: rund 16,6 Mio. ha)
  const zeichne = () => { const S = D.solarparks, J0 = abJahr(D), svg = $('spk'); svg.innerHTML = '';
    const wert = (j, g) => { const z = S.jahr[j] || {}; return g === 'natur' ? (z.natur || 0) + (z.wasser || 0) : z[g] || 0; };
    const J = Object.keys(S.jahr).map(Number).filter(j => j >= 2004 && j <= J0).map(String), tot = j => GR.reduce((t, [g]) => t + wert(j, g), 0);
    const W = breite(svg), eng = W < 600; svg.setAttribute('viewBox', `0 0 ${W} ${eng ? 320 : 360}`);
    saeulen(svg, J, GR.map(g => g[0]), {wert: (j, g) => modus === 'gw' ? wert(j, g) / 1000 : wert(j, g) / (tot(j) || 1) * 100, farbe: g => GR.find(x => x[0] === g)[2],
      yLbl: modus === 'gw' ? 'Gigawatt neu im Jahr' : 'Anteil an der neuen Leistung, %', yFmt: v => fmt(v, 0), xFmt: j => eng ? "'" + j.slice(2) : j,
      tip: j => { const t = tot(j); return `<b>${j}${+j === J0 ? ' (bis heute)' : ''}</b> · ${gw(t, 1)} neue Solarparks<br>${GR.filter(([g]) => wert(j, g) > 0).map(([g, n, f]) => `<i style="display:inline-block;width:9px;height:9px;border-radius:2px;background:var(${f});margin-right:5px"></i>${n}: ${fmt(wert(j, g), 0)} MW (${fmt(wert(j, g) / t * 100, 0)} %)`).join('<br>')}`; }});
    leg('spk-leg', GR.map(([, n, f]) => [n, `var(${f})`]));
    const ha = S.mw * (S.ha_je_mw || 1.3), j1 = String(J0 - 1), bek = j => tot(j) - wert(j, 'ka'), agr = j => wert(j, 'acker') + wert(j, 'gruen') + wert(j, 'agrar');
    const jw = bek(String(J0)) > 500 ? String(J0) : j1;
    $('spk-z').innerHTML = kzA(gw(S.mw, 1), `${fmt(S.anzahl, 0)} Solarparks in Betrieb`, '--q-solar') + kzA(gw(tot(String(J0)), 1), `neu seit Januar ${J0}`) + kzA(fmt(ha / 100, 0) + ' km²', `geschätzte Fläche, ${fmt(ha / LF * 100, 2)} % der Agrarfläche`)
      + kzA(fmt(agr(jw) / Math.max(1, bek(jw)) * 100, 0) + ' %', `der neuen Leistung ${jw} auf Agrarflächen`, '--s4');
    const M = S.merkmal_mw || {}, MK = [['Randstreifen längs von Autobahnen oder Schienenwegen', 'an Autobahnen und Schienen'], ['Benachteiligtes Gebiet', 'benachteiligte Agrargebiete'], ['Fläche wird landwirtschaftlich genutzt', 'Fläche weiter landwirtschaftlich genutzt'],
      ['Konversionsfläche', 'Konversionsflächen'], ['Besondere Solaranlage', 'Agri-PV, schwimmend, Parkplatz, Moor (§ 85c EEG)'], ['Fläche wird als Parkplatz genutzt', 'über Parkplätzen'], ['Fläche ist ein wiedervernässter Moorboden', 'auf wiedervernässtem Moor']].filter(([k]) => M[k] > 0);
    const sm = $('spk-m'), Wm = breite(sm); sm.setAttribute('viewBox', `0 0 ${Wm} ${MK.length * 24 + 12}`);
    balkenH(sm, MK.map(([k, n]) => ({k, n, v: M[k] / 1000, tip: () => `<b>${n}</b><br>${gw(M[k], 1)} Solarparks (${fmt(M[k] / S.mw * 100, 0)} % der Leistung)`})), {wert: d => d.v, label: d => Wm < 600 && d.n.length > 22 ? d.n.slice(0, 21) + '…' : d.n,
      farbe: () => 'var(--q-solar)', links: Wm < 600 ? 150 : 300, rechts: 60, fmtW: v => v < .1 ? fmt(v * 1000, 0) + ' MW' : fmt(v, 1) + ' GW'});
    $('spk-befund').innerHTML = `Solarparks in Deutschland leisten <b>${gw(S.mw, 1)}</b>, und jedes Jahr kommt mehr dazu: ${J0} bisher ${gw(tot(String(J0)), 1)}. Gebaut wird inzwischen vor allem auf Äckern und Wiesen: ${fmt(agr(jw) / Math.max(1, bek(jw)) * 100, 0)} % der neuen Leistung ${jw} entfiel auf Agrarflächen. Alle Solarparks zusammen belegen schätzungsweise ${fmt(ha / 100, 0)} km² – ${fmt(ha / LF * 100, 1)} % der landwirtschaftlichen Fläche.`;
    $('spk-wie').textContent = `Freiflächen-Solaranlagen in Betrieb nach Inbetriebnahmejahr und überwiegender Nutzung der Fläche vor dem Bau. Diese Angabe ist erst seit 2023 Pflicht; bei älteren Anlagen fehlt sie oft („keine Angabe“). Fläche: in Anspruch genommene Fläche, wo angegeben (${gw(S.mw_mit_flaeche || 0, 0)} der Leistung, ${fmt(S.ha_je_mw || 0, 2)} ha je MW), auf alle Solarparks hochgerechnet. Agrarfläche: rund 16,6 Mio. ha (Destatis, Agrarstrukturerhebung 2023). Besondere Lagen: Mehrfachnennung möglich. ${abStand(D)}`; };
  segment('spk-seg', [['gw', 'Gigawatt'], ['ant', 'Anteile']], modus, k => { modus = k; zeichne(); });
  abNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ── 121 Dachanlagen im Wandel ──
(() => {
  let D;
  const R = [['sued', 'Module nach Süden', '--s1', z => z.sued / z.geb * 100], ['teil', 'Eigenverbrauch (Teileinspeisung)', '--s4', z => z.teil / z.geb * 100],
    ['sp', 'neue Batteriespeicher je 100 neue Dachanlagen', '--s7', z => z.speicher / z.geb * 100], ['b', 'Einspeisung begrenzt (70 % oder 60 %)', '--s2', z => ((z.b70 || 0) + (z.b60 || 0)) / z.geb * 100]];
  const zeichne = () => { const T = D.dach, J0 = abJahr(D), svg = $('da'); svg.innerHTML = '';
    const J = Object.keys(T).map(Number).filter(j => j >= 2010 && T[j] && T[j].geb > 0).sort((a, b) => a - b);
    const W = breite(svg), eng = W < 600; svg.setAttribute('viewBox', `0 0 ${W} ${eng ? 320 : 360}`);
    const mx = Math.max(100, ...J.flatMap(j => R.map(r => r[3](T[j]) || 0)));
    const a = achsen(svg, {xT: [J[0], J.at(-1)], yT: nice(0, mx), xTicks: J.filter(j => j % (eng ? 4 : 2) === 0), xFmt: v => v, yLbl: 'Anteil in % (Speicher: je 100 Dachanlagen)', m: {l: 40, r: eng ? 12 : 150, t: 26, b: 30}});
    R.forEach(([k, n, f, w]) => { el('path', {d: linie(J.map(j => [a.x(j), a.y(w(T[j]) || 0)])), fill: 'none', style: `stroke:var(${f})`, 'stroke-width': 2}, svg);
      const lj = J.at(-1); el('circle', {cx: a.x(lj), cy: a.y(w(T[lj]) || 0), r: 4, style: `fill:var(${f});stroke:var(--surface)`, 'stroke-width': 2}, svg); });
    if (!eng) { const lj = J.at(-1); const ys = R.map(r => [r, a.y(r[3](T[lj]) || 0)]).sort((p, q) => p[1] - q[1]); let letzt = -99;
      ys.forEach(([r, y]) => { y = Math.max(y, letzt + 14); letzt = y; el('text', {x: a.x(lj) + 8, y: y + 4, 'font-size': 11.5}, svg).textContent = r[0] === 'sp' ? `${fmt(r[3](T[lj]), 0)} Speicher je 100` : `${fmt(r[3](T[lj]), 0)} % ${r[1].split(' (')[0]}`; }); }
    J.forEach((j, i) => { const g = el('g', {}, svg), x0 = i ? (a.x(J[i - 1]) + a.x(j)) / 2 : a.m.l, x1 = i < J.length - 1 ? (a.x(j) + a.x(J[i + 1])) / 2 : a.x(j) + 8;
      el('rect', {x: x0, y: 0, width: x1 - x0, height: a.H - a.m.b, fill: 'transparent'}, g);
      hover(g, () => { const z = T[j]; return `<b>${j}${j === J0 ? ' (bis heute)' : ''}</b> · ${fmt(z.geb, 0)} neue Dachanlagen<br>${R.map(([, n, f, w]) => `<i style="display:inline-block;width:9px;height:9px;border-radius:2px;background:var(${f});margin-right:5px"></i>${n}: ${fmt(w(z), 0)} %`).join('<br>')}${z.balkon ? `<br>dazu ${fmt(z.balkon, 0)} Balkonkraftwerke` : ''}`; }); });
    leg('da-leg', R.map(([, n, f]) => [n, `var(${f})`, true]));
    const jl = T[J0] && T[J0].geb > 5e4 ? J0 : J0 - 1, z = T[jl], bk = T[J0] || {};
    $('da-z').innerHTML = kzA(fmt(z.geb / 1000, 0) + ' Tsd.', `neue Dachanlagen ${jl}`, '--q-solar') + kzA(fmt((bk.balkon || 0) / 1000, 0) + ' Tsd.', `Balkonkraftwerke seit Januar ${J0}`) + kzA(fmt(z.speicher / 1000, 0) + ' Tsd.', `neue Batteriespeicher ${jl}`, '--s7');
    const z0 = T[J[0]];
    $('da-befund').innerHTML = `Neue Solaranlagen auf Dächern dienen heute vor allem dem eigenen Verbrauch: ${jl} speisten <b>${fmt(z.teil / z.geb * 100, 0)} %</b> nur den Überschuss ein (${J[0]}: ${fmt(z0.teil / z0.geb * 100, 0)} %), und auf 100 neue Dachanlagen kamen <b>${fmt(z.speicher / z.geb * 100, 0)} neue Batteriespeicher</b> – auch zu älteren Anlagen und Balkonkraftwerken. Nach Süden zeigen nur noch ${fmt(z.sued / z.geb * 100, 0)} % (${J[0]}: ${fmt(z0.sued / z0.geb * 100, 0)} %); Ost- und Westdächer liefern mehr Strom morgens und abends, wenn er im Haus gebraucht wird.`;
    $('da-wie').textContent = `Gebäude-Solaranlagen in Betrieb nach Inbetriebnahmejahr (Zählung über die Filter des Registers). Ausrichtung: Hauptausrichtung „Süd“ (übrige: Ost, West, Ost-West, Südost, Südwest u. a.). Eigenverbrauch: „Teileinspeisung (einschließlich Eigenverbrauch)“. Speicher: alle neuen Stromspeicher des Jahres, auch zu älteren Solaranlagen und Balkonkraftwerken. Begrenzung: Wirkleistung auf 70 % (bis 2022 für kleine Anlagen üblich) oder 60 % (seit 2025 für neue Anlagen ohne Steuerungstechnik) begrenzt. Balkonkraftwerke sind nicht enthalten. ${abStand(D)}`; };
  abNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ── 119 Repowering: alte Windräder gehen, größere kommen ──
(() => {
  let D;
  const zeichne = () => { const Wd = D.wind, J0 = abJahr(D), svg = $('rp'), grenze = J0 - 21; svg.innerHTML = '';
    const J = []; for (let j = 1990; j <= J0; j++) J.push(j);
    const zu = j => (Wd.jahr[j] || [0, 0])[1] / 1000, ab = j => (Wd.still[j] || [0, 0])[1] / 1000;
    const W = breite(svg), eng = W < 600; svg.setAttribute('viewBox', `0 0 ${W} ${eng ? 330 : 380}`);
    const yT = nice(-Math.max(...J.map(ab)), Math.max(...J.map(zu))), a = achsen(svg, {xT: [J[0] - .5, J.at(-1) + .5], yT, xTicks: J.filter(j => j % (eng ? 10 : 5) === 0), xFmt: v => v, yLbl: 'Gigawatt', yFmt: v => fmt(Math.abs(v), 1), m: {l: 42, r: 10, t: 28, b: 30}});
    const bw = a.x(1) - a.x(0);
    J.forEach(j => { const g = el('g', {}, svg), v = zu(j), s = ab(j), alt = j <= grenze;
      if (v > 0) el('rect', {x: a.x(j) - bw * .4, y: a.y(v), width: bw * .8, height: a.y(0) - a.y(v), rx: 2, style: `fill:var(${alt ? '--s2' : '--q-wind'})`}, g);
      if (s > 0) el('rect', {x: a.x(j) - bw * .4, y: a.y(0) + 1, width: bw * .8, height: Math.max(1, a.y(-s) - a.y(0) - 1), rx: 2, style: 'fill:var(--ref)'}, g);
      el('rect', {x: a.x(j) - bw / 2, y: 0, width: bw, height: a.H - a.m.b, fill: 'transparent'}, g);
      hover(g, () => { const z = Wd.jahr[j] || [0, 0, null, null], st = Wd.still[j];
        return `<b>Baujahr ${j}</b><br>${fmt(z[0], 0)} Windräder mit ${fmt(z[1], 0)} MW noch in Betrieb${z[0] ? `<br>im Schnitt ${fmt(z[1] / z[0], 1)} MW${z[2] ? `, Nabenhöhe ${fmt(z[2], 0)} m` : ''}` : ''}${alt ? '<br><i>seit über 20 Jahren am Netz</i>' : ''}${st ? `<br><br><b>${j} abgebaut</b><br>${fmt(st[0], 0)} Windräder mit ${fmt(st[1], 0)} MW` : ''}`; }); });
    el('text', {x: a.m.l + 6, y: a.y(0) + 16, 'font-size': 11, style: 'fill:var(--text2)'}, svg).textContent = '↓ endgültig stillgelegt im Jahr';
    leg('rp-leg', [['in Betrieb, seit über 20 Jahren am Netz', 'var(--s2)'], ['in Betrieb, jünger', 'var(--q-wind)'], ['stillgelegt (nach Jahr der Stilllegung)', 'var(--ref)']]);
    const alt = Object.entries(Wd.jahr).filter(([j]) => +j <= grenze).reduce((t, [, v]) => [t[0] + v[0], t[1] + v[1]], [0, 0]);
    const bald = Object.entries(Wd.jahr).filter(([j]) => +j > grenze && +j <= grenze + 4).reduce((t, [, v]) => t + v[1], 0), neu = Wd.jahr[J0] && Wd.jahr[J0][0] > 50 ? Wd.jahr[J0] : Wd.jahr[J0 - 1], st0 = Wd.still[J0] || [0, 0];
    const sj = Object.keys(Wd.still).map(Number).filter(j => Wd.still[j][0] >= 100).sort()[0];
    $('rp-z').innerHTML = kzA(gw(alt[1], 1), `${fmt(alt[0], 0)} Windräder über 20 Jahre, im Schnitt ${fmt(alt[1] / alt[0], 1)} MW`, '--s2') + kzA(gw(bald, 1), `fallen bis ${J0 + 4} zusätzlich aus der Vergütung`) + kzA(fmt(neu[1] / neu[0], 1) + ' MW', 'hat ein neues Windrad im Schnitt', '--q-wind')
      + kzA(fmt(st0[1], 0) + ' MW', `abgebaut seit Januar ${J0} (${fmt(st0[0], 0)} Windräder)`, '--ref');
    $('rp-befund').innerHTML = `<b>${fmt(alt[0], 0)} Windräder</b> an Land laufen seit über 20 Jahren – die feste EEG-Vergütung ist für sie ausgelaufen. Sie leisten im Schnitt ${fmt(alt[1] / alt[0], 1)} MW, ein neues Windrad ${fmt(neu[1] / neu[0], 1)} MW. ${sj ? `Seit ${sj} werden jedes Jahr Hunderte alte Anlagen abgebaut, ` : ''}${J0} bisher ${fmt(st0[0], 0)} mit ${fmt(st0[1], 0)} MW; im Mittel waren sie ${fmt(Wd.alter_still_median, 0)} Jahre alt. Oft ersetzt ein neues Windrad mehrere alte am selben Standort.`;
    $('rp-wie').textContent = `Oben: Windräder an Land, die heute in Betrieb sind, nach Inbetriebnahmejahr. „Über 20 Jahre“: in Betrieb seit ${grenze} oder früher – die EEG-Vergütung gilt 20 Jahre plus das Jahr der Inbetriebnahme. Unten: Windräder an Land und auf See mit Status „endgültig stillgelegt“, nach Datum der Stilllegung. Ältere Stilllegungen sind im Register unvollständig, weil es erst seit 2019 besteht. ${abStand(D)}`; };
  abNeu(d => { D = d; zeichne(); }); neuZeichnen.push(() => D && zeichne());
})();

// ── 110 Hersteller ──
const HG = ['Enercon', 'Vestas', 'Nordex', 'Siemens Gamesa', 'Senvion (REpower)', 'GE', 'Vensys/Goldwind'];
const HF = n => { const i = HG.indexOf(n); return i >= 0 ? css('--s' + (i + 1)) : css('--ref'); };
(() => {
  const H = X.hersteller, J = H.jahre, serien = [...HG.map(n => [n, H.mw[n] || J.map(() => 0)]), ['übrige und unbekannt', J.map((_, j) => H.namen.filter(n => !HG.includes(n)).reduce((s, n) => s + (H.mw[n][j] || 0), 0))]];
  let modus = 'mw';
  const zeichne = () => { const svg = $('he'); svg.innerHTML = '';
    const tot = J.map((_, j) => serien.reduce((s, [, v]) => s + (v[j] || 0), 0));
    const yT = modus === 'mw' ? nice(0, Math.max(...tot) / 1000) : [0, 25, 50, 75, 100];
    const a = achsen(svg, {xT: [J[0] - .5, J.at(-1) + .5], yT, xTicks: J.filter(j => j % 5 === 0), xFmt: v => v, yLbl: modus === 'mw' ? 'Gigawatt' : 'Anteil, %', yFmt: v => fmt(v, modus === 'mw' && yT[1] < 1 ? 1 : 0)});
    const bw = a.x(1) - a.x(0);
    J.forEach((j, i) => { let y0 = 0; const g = el('g', {}, svg);
      serien.forEach(([n, v]) => { const w = (v[i] || 0) / (modus === 'mw' ? 1000 : tot[i] / 100 || 1); if (w <= 0) return;
        el('rect', {x: a.x(j) - bw * .4, y: a.y(y0 + w), width: bw * .8, height: Math.max(0, a.y(y0) - a.y(y0 + w) - (y0 > 0 ? 1 : 0)), fill: HF(n), rx: 1.5}, g); y0 += w; });
      el('rect', {x: a.x(j) - bw / 2, y: 0, width: bw, height: a.H, fill: 'transparent'}, g);
      hover(g, () => `<b>${j}${j === J.at(-1) ? ' (bis heute)' : ''}</b> · ${fmt(tot[i] / 1000, 1)} GW neu<br>${serien.filter(([, v]) => v[i] > 0).sort((p, q) => q[1][i] - p[1][i]).map(([n, v]) => `${n}: ${fmt(v[i] / 1000, 2)} GW (${fmt(v[i] / tot[i] * 100, 0)} %)`).join('<br>')}`); }); };
  segment('he-seg', [['mw', 'Gigawatt'], ['ant', 'Marktanteil']], modus, k => { modus = k; zeichne(); });
  leg('he-leg', serien.map(([n]) => [n, HF(n)])); zeichne();
  const g = H.gesamt, sum = Object.values(g).reduce((a, b) => a + b);
  $('he-befund').innerHTML = `<b>Enercon aus Aurich</b> hat ${fmt(g.Enercon / sum * 100, 0)} % der heutigen Windleistung gebaut, Vestas aus Dänemark ${fmt(g.Vestas / sum * 100, 0)} %. In den letzten Jahren haben Nordex und Vestas aufgeholt; chinesische Hersteller spielen in Deutschland bisher kaum eine Rolle (${fmt(g['Vensys/Goldwind'] / sum * 100, 1)} %).`;
})();

// ── 111 Made in Europe (Klötze) ──
(() => {
  const H = X.hersteller.gesamt, HK = [['Deutschland', ['Enercon', 'Nordex', 'Senvion (REpower)', 'Fuhrländer', 'eno energy'], '--s1'], ['Dänemark', ['Vestas'], '--s2'], ['Deutschland/Spanien', ['Siemens Gamesa'], '--s3'],
    ['übriges Europa', ['weitere europäische'], '--s6'], ['USA', ['GE'], '--s4'], ['China', ['Vensys/Goldwind'], '--s8'], ['unbekannt', ['unbekannt / sonstige'], '--ref']];
  const sum = Object.values(H).reduce((a, b) => a + b), W = HK.map(([n, l, f]) => [n, l.reduce((s, x) => s + (H[x] || 0), 0) / sum * 100, f]);
  // größte Reste auf 100 Klötze
  const k = W.map(w => Math.floor(w[1])); let rest = 100 - k.reduce((a, b) => a + b); W.map((w, i) => [w[1] - k[i], i]).sort((a, b) => b[0] - a[0]).forEach(([, i]) => { if (rest > 0 && W[i][1] > 0) { k[i]++; rest--; } });
  $('mi').innerHTML = W.map((w, i) => Array(k[i]).fill(`<i style="background:var(${w[2]})" data-i="${i}"></i>`).join('')).join('');
  $('mi').querySelectorAll('i').forEach(e => hover(e, () => { const w = W[+e.dataset.i]; return `<b>${w[0]}</b><br>${fmt(w[1], 1)} % der Windleistung<br>${HK[+e.dataset.i][1].join(', ')}`; }));
  leg('mi-leg', W.map(([n, v, f]) => [`${n} ${fmt(v, v < 1 ? 1 : 0)} %`, css(f)]));
  const eu = W.slice(0, 4).reduce((s, w) => s + w[1], 0);
  $('mi-befund').innerHTML = `<b>${fmt(eu, 0)} % der deutschen Windleistung</b> stammen von europäischen Herstellern, ${fmt(W[4][1], 0)} % von GE aus den USA – und nur ${fmt(W[5][1], 1)} % von einer Tochter des chinesischen Konzerns Goldwind.`;
})();

// ── 112 Größenvergleich ──
(() => {
  const G = X.groesse, J = G.jahre, svg = $('gr'), W = 520, H = 400, boden = 370, top = 30;
  const wahl = [2000, 2010, 2020, J.filter((j, i) => G.nabe[i]).at(-1)];
  const mxH = Math.max(...wahl.map(j => G.nabe[J.indexOf(j)] + G.rotor[J.indexOf(j)] / 2), 157) * 1.03; let s = (boden - top) / mxH;
  const breite = () => wahl.reduce((t, j) => t + G.rotor[J.indexOf(j)] * s * .9, 0);
  if (breite() > W - 30) s *= (W - 30) / breite();
  el('line', {x1: 0, x2: W, y1: boden, y2: boden, stroke: 'var(--axis)'}, svg);
  const dom = boden - 157 * s; el('line', {x1: 0, x2: W, y1: dom, y2: dom, stroke: 'var(--ref)', 'stroke-dasharray': '4 4'}, svg);
  el('text', {x: 4, y: dom + 14, class: 'lbl'}, svg).textContent = 'Kölner Dom, 157 m';
  const luft = (W - breite()) / (wahl.length + 1); let xc = luft;
  wahl.forEach((j, i) => { const n = G.nabe[J.indexOf(j)], r = G.rotor[J.indexOf(j)] / 2, cx = xc + r * s * .9, hy = boden - n * s, g = el('g', {}, svg), f = rampe(SEQ().slice(2), i / (wahl.length - 1)); xc += 2 * r * s * .9 + luft;
    el('path', {d: `M${cx - Math.max(1.5, n * s * .025)},${boden}L${cx - .8},${hy}L${cx + .8},${hy}L${cx + Math.max(1.5, n * s * .025)},${boden}Z`, fill: f}, g);
    [0, 120, 240].forEach(w => { const t = (w - 90) * Math.PI / 180; el('path', {d: `M${cx},${hy}L${cx + Math.cos(t - .05) * r * s * .25},${hy + Math.sin(t - .05) * r * s * .25}L${cx + Math.cos(t) * r * s},${hy + Math.sin(t) * r * s}L${cx + Math.cos(t + .07) * r * s * .25},${hy + Math.sin(t + .07) * r * s * .25}Z`, fill: f}, g); });
    el('circle', {cx, cy: hy, r: 2.5, fill: f}, g);
    el('text', {x: cx, y: boden + 18, 'text-anchor': 'middle', 'font-weight': 650}, g).textContent = j;
    el('text', {x: cx, y: hy - r * s - 6, 'text-anchor': 'middle', 'font-size': 11, fill: 'var(--text2)'}, g).textContent = fmt(n + r, 0) + ' m';
    el('rect', {x: cx - r * s, y: 0, width: 2 * r * s, height: H, fill: 'transparent'}, g);
    hover(g, () => `<b>Baujahr ${j}</b><br>Nabenhöhe ${fmt(n, 0)} m<br>Rotordurchmesser ${fmt(2 * r, 0)} m<br>Gesamthöhe ${fmt(n + r, 0)} m<br>überstrichene Fläche ${fmt(Math.PI * r * r, 0)} m²`); });
  const a = J.indexOf(2000), b = J.indexOf(wahl.at(-1)), fl = (G.rotor[b] / G.rotor[a]) ** 2;
  $('gr-befund').innerHTML = `Ein typisches neues Windrad ist heute <b>${fmt(G.nabe[b] + G.rotor[b] / 2, 0)} Meter hoch</b> – höher als der Kölner Dom. Seine Rotorfläche ist ${fmt(fl, 0)}-mal so groß wie im Jahr 2000. Deshalb ersetzt beim Repowering ein neues Windrad oft drei bis fünf alte.`;
})();

// ── 113 Speicher ──
(() => {
  const S = X.speicher, svg = $('sk-n'), W = 520, l = 170, r = 90, mx = Math.log10(Math.max(...S.map(s => s[1]))), bh = 270 / S.length;
  [1, 100, 1e4, 1e6].forEach(v => { const x = l + Math.log10(v) / mx * (W - l - r); el('line', {x1: x, x2: x, y1: 0, y2: 276, stroke: 'var(--grid)'}, svg); el('text', {x, y: 292, 'text-anchor': 'middle', 'font-size': 10.5}, svg).textContent = v >= 1e6 ? '1 Mio.' : fmt(v, 0); });
  S.forEach(([n, z], i) => { const y = 4 + i * bh, g = el('g', {}, svg), b = Math.log10(Math.max(1, z)) / mx * (W - l - r);
    el('text', {x: l - 8, y: y + bh / 2 + 4, 'text-anchor': 'end'}, g).textContent = n;
    el('rect', {x: l, y: y + bh * .18, width: b, height: bh * .64, rx: 3, fill: rampe(SEQ().slice(2), i / 3)}, g);
    el('text', {x: l + b + 6, y: y + bh / 2 + 4, 'font-weight': 650}, g).textContent = fmt(z, 0);
    el('rect', {x: 0, y, width: W, height: bh, fill: 'transparent'}, g); hover(g, () => `<b>${n}</b><br>${fmt(z, 0)} Speicher in Betrieb`); });
  const J = Object.keys(X.speicher_gross).map(Number), V = J.map(j => X.speicher_gross[j]), s2 = $('sk-j'), heute = new Date(X.stand).getFullYear();
  const JJ = []; for (let j = J[0]; j <= J.at(-1); j++) JJ.push(j);
  const a = achsen(s2, {xT: [JJ[0] - .5, JJ.at(-1) + .5], yT: nice(0, Math.max(...V)), xTicks: JJ.filter(j => j % 2 === 0), xFmt: v => v, yLbl: 'Megawatt', m: {l: 46, r: 10, t: 24, b: 30}});
  const bw = a.x(1) - a.x(0);
  JJ.forEach(j => { const v = X.speicher_gross[j] || 0, g = el('g', {}, s2);
    el('rect', {x: a.x(j) - bw * .38, y: a.y(v), width: bw * .76, height: a.y(0) - a.y(v), rx: 3, fill: j === heute ? 'var(--s2)' : 'var(--s1)'}, g);
    el('rect', {x: a.x(j) - bw / 2, y: 0, width: bw, height: 300, fill: 'transparent'}, g); hover(g, () => `<b>${j}${j === heute ? ' (bis heute)' : ''}</b><br>${fmt(v, 0)} MW neue Großspeicher`); });
  const v1 = X.speicher_gross[heute] || 0, v0 = X.speicher_gross[heute - 1] || 1;
  $('sk-befund').innerHTML = `In deutschen Kellern stehen <b>${fmt(S[0][1] / 1e6, 1)} Millionen Heimspeicher</b>, am Netz nur ${fmt(S[3][1], 0)} Großspeicher über 10 MW. Doch die holen auf: ${heute} gingen bisher ${fmt(v1, 0)} MW große Speicher ans Netz – ${fmt(v1 / v0, 0)}-mal so viel wie im Vorjahr.`;
})();

// ── 114 Infrastruktur in Zahlen ──
(() => {
  const de = X.netz_km.DE, nb = nachbarn('DE'), wn = Object.values(X.hersteller.gesamt).reduce((a, b) => a + b), sp = X.speicher.reduce((s, x) => s + x[1], 0);
  const F = [['wind', 'var(--q-wind)', fmt(de['380'] / 1000, 1) + ' Tsd. km', 'Leitungen 330–420 kV', 'netz'], [null, 'var(--seq-4)', fmt(de['220'] / 1000, 1) + ' Tsd. km', 'Leitungen 220–275 kV'], [null, 'var(--s2)', fmt(de.DC, 0) + ' km', 'Gleichstromleitungen (vor allem Seekabel)'],
    [null, 'var(--s1)', nb.length, 'Nachbarländer mit direkter Leitung'], [null, 'var(--s1)', fmt(gk.DE / 1000, 0) + ' GW', 'Leitungskapazität über die Grenzen'], [null, 'var(--text2)', fmt(X.inst.DE / 1000, 0) + ' GW', 'installierte Kraftwerksleistung'],
    ['wind', 'var(--q-wind)', fmt(wn / 1000, 0) + ' GW', 'Windleistung in Betrieb'], ['speicher', 'var(--s7)', fmt(sp / 1e6, 2) + ' Mio.', 'Batteriespeicher'], [null, 'var(--s1)', fmt(X.knoten.DE, 0), 'Netzknoten ab 220 kV']];
  const netzIkon = f => `<svg width="30" height="30" viewBox="0 0 24 24"><path d="M12 2L7 22M12 2l5 20M8.6 15h6.8M9.8 9.5h4.4M5 6h14M3 6l2 3M21 6l-2 3" fill="none" stroke="${f}" stroke-width="1.7" stroke-linecap="round"/></svg>`;
  $('fz').innerHTML = F.map(([ik, f, z, t]) => `<div class="fakt">${ik ? ikonSvg(ik, 30, {farbe: f}) : netzIkon(f)}<div class="z">${z}</div><div class="t">${t}</div></div>`).join('');
})();
</script>
</body>
</html>
