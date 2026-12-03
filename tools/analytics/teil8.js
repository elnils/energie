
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
