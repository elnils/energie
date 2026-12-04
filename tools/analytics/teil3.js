
const LN = {QA: 'Katar', DZ: 'Algerien', TT: 'Trinidad und Tobago', RU: 'Russland', NO: 'Norwegen', NL: 'Niederlande', BE: 'Belgien', US: 'USA', FR: 'Frankreich', UK: 'Großbritannien', KZ: 'Kasachstan', LY: 'Libyen', NG: 'Nigeria', CO: 'Kolumbien', AU: 'Australien', ZA: 'Südafrika', PL: 'Polen', CA: 'Kanada', IQ: 'Irak', GY: 'Guyana', REST: 'Sonstige / nicht ausgewiesen',
  AT: 'Österreich', BG: 'Bulgarien', CY: 'Zypern', CZ: 'Tschechien', DE: 'Deutschland', DK: 'Dänemark', EE: 'Estland', EL: 'Griechenland', ES: 'Spanien', FI: 'Finnland', HR: 'Kroatien', HU: 'Ungarn', IE: 'Irland', IT: 'Italien', LT: 'Litauen', LU: 'Luxemburg', LV: 'Lettland', MT: 'Malta', PT: 'Portugal', RO: 'Rumänien', SE: 'Schweden', SI: 'Slowenien', SK: 'Slowakei', EU27_2020: 'EU'};
const BW = (geo, s, b) => X.bilanz.werte[`${geo}|${s}|${b}`] || {};

// ── 34) Eigene Förderung gegen Import ──
(() => {
  const svg = $('ei'), T = X.bilanz.traeger, jahre = ['1990', '2000', '2010', '2020', '2024'].filter(j => BW('DE', 'G3000', 'GIC')[j] != null);
  let jahr = jahre.at(-1);
  const zeichne = () => { svg.innerHTML = ''; const ml = 120, kl = 10, gr = 9.4, zh = 46;
    let summeF = 0, summeI = 0;
    const wert = (s, b) => s === 'C0100' ? ['C0110', 'C0121', 'C0129'].reduce((a, c) => a + (BW('DE', c, b)[jahr] || 0), 0) : (BW('DE', s, b)[jahr] || 0);
    T.forEach(([s, n], i) => { const y = 16 + i * zh; let f = wert(s, 'PPRD'), imp = Math.max(0, wert(s, 'IMP') - wert(s, 'EXP')); if (s === 'N900H') { imp = f; f = 0; }
      const nf = Math.round(f / kl), ni = Math.round(imp / kl); summeF += f; summeI += imp;
      el('text', {x: ml - 10, y: y + 13, 'text-anchor': 'end', class: 'lbl-b'}, svg).textContent = n;
      const zeile = (k, farbe, typ, v) => { for (let a = 0; a < k; a++) { const idx = typ === 'f' ? a : nf + a, row = Math.floor(idx / 105), col = idx % 105;
        const r = el('rect', {x: ml + col * gr, y: y + row * (gr + 1), width: gr - 1.6, height: gr - 1.6, rx: 1.5, fill: farbe}, svg);
        hover(r, () => `<b>${n} ${jahr}</b><br>eigene Förderung ${fmt(f, 0)} TWh<br>Import netto ${fmt(imp, 0)} TWh<br>Anteil eigen: ${fmt(f / Math.max(1, f + imp) * 100, 0)} %`); } };
      zeile(nf, 'var(--s1)', 'f'); zeile(ni, 'var(--seq-2)', 'i');
      const ende = nf + ni, row = Math.floor(Math.max(0, ende - 1) / 105);
      el('text', {x: ml + Math.min(ende, 105) * gr + 6, y: y + row * (gr + 1) + 9, class: 'lbl'}, svg).textContent = `${fmt(f / Math.max(1, f + imp) * 100, 0)} % eigen`; });
    const eeF = BW('DE', 'RA000', 'PPRD')[jahr] || 0;
    $('ei-befund').innerHTML = `${jahr} förderte Deutschland <b>${fmt(summeF, 0)} TWh</b> Energie selbst und führte <b>${fmt(summeI, 0)} TWh</b> netto ein. Öl und Gas kommen fast vollständig von außen; die größte heimische Quelle ${eeF > (BW('DE', 'C0220', 'PPRD')[jahr] || 0) ? 'sind inzwischen die <b>Erneuerbaren</b>' : 'ist noch die <b>Braunkohle</b>'}.`; };
  segment('ei-jahr', jahre.map(j => [j, j]), jahr, k => { jahr = k; zeichne(); }); zeichne();
})();

// ── 35) Importabhängigkeit ──
(() => {
  const svg = $('ab'), A_ = X.abh, P = [['TOTAL', 'Energie insgesamt'], ['G3000', 'Erdgas'], ['O4000XBIO', 'Öl'], ['C0000X0350-0370', 'Kohle']];
  const W = 560, pw = 255, ph = 150;
  P.forEach(([s, n], i) => { const ox = (i % 2) * (pw + 30) + 20, oy = Math.floor(i / 2) * (ph + 46) + 22;
    const de = A_[`DE|${s}`] || {}, eu = A_[`EU27_2020|${s}`] || {}, jahre = Object.keys(de).sort();
    const max = Math.max(110, ...Object.values(de), ...Object.values(eu)), x = j => ox + 28 + (j - 2000) / (+jahre.at(-1) - 2000) * (pw - 40), y = v => oy + ph - v / max * ph;
    el('text', {x: ox, y: oy - 6, class: 'lbl-b'}, svg).textContent = n;
    [0, 50, 100].forEach(v => { el('line', {x1: ox + 28, x2: ox + pw - 12, y1: y(v), y2: y(v), stroke: v === 100 ? 'var(--axis)' : 'var(--grid)'}, svg); el('text', {x: ox + 22, y: y(v) + 4, 'text-anchor': 'end'}, svg).textContent = v + ' %'; });
    [2000, 2010, 2020].forEach(j => el('text', {x: x(j), y: oy + ph + 14, 'text-anchor': 'middle'}, svg).textContent = j);
    for (const [r, f] of [[eu, '--s1'], [de, '--s2']]) { const js = Object.keys(r).sort();
      el('path', {d: linie(js.map(j => [x(+j), y(r[j])])), fill: 'none', stroke: `var(${f})`, 'stroke-width': 2}, svg);
      const l = js.at(-1); const c = el('circle', {cx: x(+l), cy: y(r[l]), r: 3.5, fill: `var(${f})`}, svg);
      hover(c, () => `<b>${n} ${l}</b><br>${f === '--s2' ? 'Deutschland' : 'EU'}: ${fmt(r[l])} %`); }
    const l = jahre.at(-1); el('text', {x: x(+l) + 6, y: y(de[l]) + (de[l] > (eu[l] || 0) ? -4 : 12), class: 'lbl-b', style: 'font-size:11px'}, svg).textContent = `${fmt(de[l], 0)} %`; });
  const t = A_['DE|TOTAL'], l = Object.keys(t).sort().at(-1), e = A_['EU27_2020|TOTAL'];
  $('ab-befund').innerHTML = `${l} kamen <b>${fmt(t[l], 0)} %</b> der in Deutschland verbrauchten Energie netto aus dem Ausland (EU: ${fmt(e[l], 0)} %). 2000 waren es ${fmt(t['2000'], 0)} %. Bei Öl liegt die Abhängigkeit seit Jahrzehnten bei fast 100 %, bei Gas bei ${fmt(A_['DE|G3000'][l], 0)} %.`;
})();

// ── 36) Herkunft der Importe ──
(() => {
  const svg = $('he'), HK = X.herkunft, ART = [['G3000', 'Erdgas'], ['LNG_EU', 'LNG in die EU'], ['O4100_TOT', 'Rohöl'], ['C0100', 'Steinkohle']];
  const MON_L = ['Januar', 'Februar', 'März', 'April', 'Mai', 'Juni', 'Juli', 'August', 'September', 'Oktober', 'November', 'Dezember'];
  const farbe = p => p === 'RU' ? 'var(--s8)' : p === 'REST' ? 'var(--grid)' : null;
  const sonst = ['--s1', '--s3', '--s4', '--s7', '--s5', '--s6', '--s2'];
  const zeichne = art => { svg.innerHTML = ''; const H_ = HK[art], J = H_.jahre, P = Object.keys(H_.reihen);
    const andere = P.filter(p => p !== 'RU' && p !== 'REST'), fb = p => farbe(p) || `var(${sonst[andere.indexOf(p) % sonst.length]})`;
    const reihenfolge = ['RU', ...andere, 'REST'].filter(p => H_.reihen[p]);
    $('he-leg').innerHTML = reihenfolge.map(p => `<span><i style="background:${fb(p)}${p === 'REST' ? ';outline:1px solid var(--border)' : ''}"></i>${LN[p] || p}</span>`).join('');
    const A = achsen(svg, {xT: [-0.5, J.length - .5], xTicks: J.map((_, i) => i).filter(i => J.length <= 8 || (J.length - 1 - i) % 3 === 0), xFmt: i => J[i], yT: [0, 25, 50, 75, 100], yFmt: v => v + ' %', m: {l: 40, r: 8, t: 16, b: 30}});
    const bw = (A.x(1) - A.x(0)) * .78;
    J.forEach((j, i) => { let s = 0; reihenfolge.forEach(p => { const v = H_.reihen[p][i] || 0; if (v <= 0) return;
      const r = el('rect', {x: A.x(i) - bw / 2, y: A.y(s + v), width: bw, height: A.y(s) - A.y(s + v), fill: fb(p), stroke: 'var(--surface)', 'stroke-width': .6}, svg); s += v;
      hover(r, () => `<b>${ART.find(a => a[0] === art)[1]} ${j}</b><br>` + reihenfolge.filter(q => H_.reihen[q][i] > .5).map(q => `${LN[q] || q}: ${fmt(H_.reihen[q][i], 0)} %`).join('<br>') + `<br>Menge: ${fmt(H_.menge[i], 0)} ${H_.einheit}` + (H_.ru_twh ? `<br>davon aus Russland: ${fmt(H_.ru_twh[i], 0)} TWh` : '') + (H_.bis && /\*$/.test(j) ? `<br>Zeitraum: Januar bis ${MON_L[+H_.bis.slice(5) - 1]} ${H_.bis.slice(0, 4)}` : '')); }); });
    const ru = H_.reihen.RU || [], max = Math.max(...ru), jm = J[ru.indexOf(max)], l = J.length - 1, gross = andere.sort((a, b) => H_.reihen[b][l] - H_.reihen[a][l])[0];
    const jl = J[l].replace('*', ''), bis = H_.bis ? ` (Januar bis ${MON_L[+H_.bis.slice(5) - 1]})` : '';
    $('he-befund').innerHTML = art === 'LNG_EU'
      ? `Russisches Flüssiggas fließt weiter in die EU: ${jl}${bis} kamen <b>${fmt(ru[l] || 0, 0)} %</b> des LNG aus Russland, ${fmt(H_.ru_twh[l], 0)} TWh (${jm.replace('*', '')}: ${fmt(max, 0)} %). Größter Lieferant: <b>${LN[gross]}</b> mit ${fmt(H_.reihen[gross][l], 0)} %. Neue kurzfristige Lieferverträge sind seit 25. April 2026 verboten, langfristige laufen am 1. Januar 2027 aus (Verordnung (EU) 2026/261).`
      : `${ART.find(a => a[0] === art)[1]}: Russland lieferte ${jm} noch <b>${fmt(max, 0)} %</b>, ${J[l]} <b>${fmt(ru[l] || 0, 0)} %</b>. Wichtigster Lieferant ist heute <b>${LN[gross]}</b> mit ${fmt(H_.reihen[gross][l], 0)} %.`
        + (art === 'G3000' ? ' Russisches LNG, das über Terminals in Belgien, den Niederlanden oder Frankreich kommt, zählt die Statistik unter diesen Ländern – siehe „LNG in die EU“.' : ''); };
  segment('he-art', ART, 'G3000', zeichne); zeichne('G3000');
})();

// ── 37) Förderung in Deutschland ──
(() => {
  const svg = $('fd'), R = [['C0220', 'Braunkohle', '--q-braun'], ['G3000', 'Erdgas', '--q-gas'], ['O4100_TOT', 'Rohöl', '--q-oel'], ['RA000', 'Erneuerbare', '--q-bio']];
  $('fd-leg').innerHTML = R.map(([, n, f]) => `<span><i class="linie" style="background:var(${f})"></i>${n}</span>`).join('');
  const alle = R.flatMap(([s]) => Object.values(BW('DE', s, 'PPRD'))), J = Object.keys(BW('DE', 'C0220', 'PPRD')).sort();
  const A = achsen(svg, {xT: [+J[0], +J.at(-1)], xTicks: [1990, 2000, 2010, 2020], xFmt: v => v, yT: nice(0, Math.max(...alle)), yLbl: 'TWh je Jahr', m: {l: 44, r: 84, t: 24, b: 30}});
  const endY = {}; R.map(([s]) => { const r = BW('DE', s, 'PPRD'), l = Object.keys(r).sort().at(-1); return [s, A.y(r[l])]; }).sort((a, b) => a[1] - b[1]).forEach(([s, y], i, arr) => { endY[s] = i && y - endY[arr[i - 1][0]] < 13 ? endY[arr[i - 1][0]] + 13 : y; });
  R.forEach(([s, n, f]) => { const r = BW('DE', s, 'PPRD'), js = Object.keys(r).sort();
    el('path', {d: linie(js.map(j => [A.x(+j), A.y(r[j])])), fill: 'none', stroke: `var(${f})`, 'stroke-width': 2.4}, svg);
    const l = js.at(-1); el('text', {x: A.x(+l) + 6, y: endY[s] + 4, class: 'lbl-b'}, svg).textContent = n;
    js.forEach(j => { const c = el('circle', {cx: A.x(+j), cy: A.y(r[j]), r: 6, fill: 'transparent'}, svg); hover(c, () => `<b>${n} ${j}</b><br>${fmt(r[j], 0)} TWh`); }); });
  const b = BW('DE', 'C0220', 'PPRD'), e = BW('DE', 'RA000', 'PPRD'), l = J.at(-1), kreuz = J.find(j => (e[j] || 0) > (b[j] || 0));
  $('fd-befund').innerHTML = `Die Braunkohleförderung sank von <b>${fmt(b['1990'], 0)} TWh</b> (1990) auf <b>${fmt(b[l], 0)} TWh</b> (${l}). Erneuerbare stiegen auf <b>${fmt(e[l], 0)} TWh</b> und sind seit <b>${kreuz}</b> die größte heimische Energiequelle.`;
})();

// ── 38) Förderung in Europa ──
(() => {
  const F = X.foerderung_eu, E = X.europa, svg = $('fe'), ART = [['G3000', 'Erdgas', '--q-gas'], ['O4100_TOT', 'Rohöl', '--q-oel'], ['C0000X0350-0370', 'Kohle', '--q-braun'], ['N900H', 'Kernenergie', '--q-kern'], ['RA000', 'Erneuerbare', '--q-bio']];
  svg.setAttribute('viewBox', '60 240 470 470');
  const mitte = {...E.mitte, NO: [300, 300], SE: [350, 300], FI: [420, 260], UK: [178, 420], FR: [195, 560]};
  const zeichne = art => { svg.innerHTML = ''; const [s, n, f] = ART.find(a => a[0] === art);
    for (const [k, d] of Object.entries(E.d)) el('path', {d, fill: 'var(--grid)', stroke: 'var(--surface)', 'stroke-width': .6}, svg);
    const W_ = Object.entries(F.werte).map(([g, v]) => [g, v[s] || 0]).filter(([g, v]) => v > 0 && mitte[g]), max = Math.max(...W_.map(w => w[1]));
    W_.sort((a, b) => b[1] - a[1]).forEach(([g, v]) => { const r = 3 + Math.sqrt(v / max) * 34, c = el('circle', {cx: mitte[g][0], cy: mitte[g][1], r, fill: `var(${f})`, 'fill-opacity': .72, stroke: 'var(--surface)', 'stroke-width': 1}, svg);
      hover(c, () => `<b>${LN[g] || g}</b><br>${n}: ${fmt(v, 0)} TWh (${F.jahr})`);
      if (r > 12) el('text', {x: mitte[g][0], y: mitte[g][1] + 3, 'text-anchor': 'middle', class: 'lbl-b', style: 'font-size:8px;paint-order:stroke;stroke:var(--surface);stroke-width:2px'}, svg).textContent = `${g} ${fmt(v, 0)}`; });
    const top = W_.sort((a, b) => b[1] - a[1]).slice(0, 3), de = F.werte.DE?.[s] || 0, sum = W_.reduce((a, w) => a + w[1], 0);
    $('fe-befund').innerHTML = `${n} ${F.jahr}: Die größten Förderländer sind <b>${top.map(([g, v]) => `${LN[g] || g} (${fmt(v, 0)} TWh)`).join(', ')}</b>. Deutschland kommt auf ${fmt(de, 0)} TWh – ${fmt(de / sum * 100, 0)} % der hier gezeigten Länder.`;
    $('fe-wie').textContent = `Primärförderung ${F.jahr} in TWh je Land (Eurostat nrg_bal_c), Kreisfläche nach Menge. EU-Länder plus Norwegen und Großbritannien. Kernenergie zählt als heimische Förderung, obwohl das Uran importiert wird.`; };
  segment('fe-art', ART.map(a => [a[0], a[1]]), 'G3000', zeichne); zeichne('G3000');
})();

// ── 39) Rohstoffpreise ──
(() => {
  const P = X.preise, svg = $('pr'), K = [['brent_crude', '--s1'], ['ttf_eu_proxy', '--s2'], ['coal_atw', '--s3']];
  const M = P.brent_crude.monate, idx = m => M.indexOf(m);
  const alle = K.flatMap(([k]) => P[k].index.filter(v => v != null));
  const A = achsen(svg, {xT: [0, M.length - 1], xTicks: M.map((m, i) => m.endsWith('-01') ? i : null).filter(i => i != null), xFmt: i => M[i].slice(0, 4), yT: nice(0, Math.max(...alle)), yLbl: 'Index, Durchschnitt 2019 = 100', m: {l: 44, r: 120, t: 24, b: 30}});
  el('line', {x1: A.x(0), x2: A.x(M.length - 1), y1: A.y(100), y2: A.y(100), stroke: 'var(--axis)', 'stroke-dasharray': '4 3'}, svg);
  K.forEach(([k, f]) => { const r = P[k]; el('path', {d: linie(r.monate.map((m, i) => [A.x(idx(m)), r.index[i] == null ? null : A.y(r.index[i])])), fill: 'none', stroke: `var(${f})`, 'stroke-width': 2}, svg);
    const l = r.index.length - 1; el('text', {x: A.x(idx(r.monate[l])) + 6, y: A.y(r.index[l]) + 4, class: 'lbl-b'}, svg).textContent = `${r.n.split(' ')[0]} ${fmt(r.index[l], 0)}`; });
  const fl = el('line', {y1: A.m.t, y2: A.H - A.m.b, stroke: 'var(--axis)', opacity: 0}, svg), fla = el('rect', {x: A.m.l, y: A.m.t, width: A.W - A.m.l - A.m.r, height: A.H - A.m.t - A.m.b, fill: 'transparent'}, svg);
  fla.addEventListener('mousemove', ev => { const b = svg.getBoundingClientRect(), vx = (ev.clientX - b.left) / b.width * A.W, i = Math.max(0, Math.min(M.length - 1, Math.round((vx - A.m.l) / (A.W - A.m.l - A.m.r) * (M.length - 1))));
    fl.setAttribute('x1', A.x(i)); fl.setAttribute('x2', A.x(i)); fl.setAttribute('opacity', 1);
    zeig(ev, `<b>${MONATE[+M[i].slice(5) - 1]} ${M[i].slice(0, 4)}</b><br>` + K.map(([k]) => { const j = P[k].monate.indexOf(M[i]); return `${P[k].n}: ${fmt(P[k].wert[j], 1)} ${P[k].einheit} (Index ${fmt(P[k].index[j], 0)})`; }).join('<br>')); });
  fla.addEventListener('mouseleave', () => { fl.setAttribute('opacity', 0); weg(); });
  const g = P.ttf_eu_proxy, sp = Math.max(...g.index), ms = g.monate[g.index.indexOf(sp)];
  $('pr-befund').innerHTML = `Erdgas schoss im <b>${MONATE[+ms.slice(5) - 1]} ${ms.slice(0, 4)}</b> auf das <b>${fmt(sp / 100, 0)}-Fache</b> des Niveaus von 2019. Heute liegt Gas beim ${fmt(g.index.at(-1) / 100, 1)}-Fachen, Öl beim ${fmt(P.brent_crude.index.at(-1) / 100, 1)}-Fachen, Kohle beim ${fmt(P.coal_atw.index.at(-1) / 100, 1)}-Fachen.`;
})();

// ── 40) Wasserstoff woher und wofür ──
(() => {
  const H2 = X.h2, k = H2.kap.Germany, b = H2.bedarf.Germany;
  const waffel = (svg, teile, legId) => { const ges = teile.reduce((a, t) => a + t[1], 0); const anteil = teile.map(t => [...t, t[1] / ges * 100]);
    const ganz = anteil.map(t => Math.floor(t[3])); let rest = 100 - ganz.reduce((a, b) => a + b, 0);
    anteil.map((t, i) => [t[3] - ganz[i], i]).sort((a, b) => b[0] - a[0]).slice(0, rest).forEach(([, i]) => ganz[i]++);
    $(legId).innerHTML = anteil.map(t => `<span><i style="background:var(${t[2]})"></i>${t[0]} ${fmt(t[3], t[3] < 1 ? 1 : 0)} %</span>`).join('');
    let n = 0; anteil.forEach((t, i) => { for (let a = 0; a < ganz[i]; a++, n++) { const r = el('rect', {x: (n % 10) * 30 + 1.5, y: Math.floor(n / 10) * 30 + 1.5, width: 27, height: 27, rx: 4, fill: `var(${t[2]})`}, $(svg));
      hover(r, () => `<b>${t[0]}</b><br>${fmt(t[1] / 1000, 0)} Tsd. t je Jahr · ${fmt(t[3], 1)} %`); } }); };
  waffel('hw1', [['Erdgas-Reformierung', k['Reforming'] || 0, '--s7'], ['Nebenprodukt Chemie', k['By-product'] || 0, '--s4'], ['Elektrolyse', k['Water electrolysis'] || 0, '--s3']], 'hw-leg1');
  const NUTZ = {Refining: 'Raffinerien', Ammonia: 'Ammoniak (Dünger)', Methanol: 'Methanol', 'Other chemicals': 'sonstige Chemie', 'Industrial heat': 'Industriewärme'};
  const tb = Object.entries(b).sort((a, b) => b[1] - a[1]), haupt = tb.filter(([n]) => NUTZ[n]), rest = tb.filter(([n]) => !NUTZ[n]).reduce((a, x) => a + x[1], 0);
  const fN = ['--s1', '--s2', '--s5', '--s6', '--s4'];
  waffel('hw2', [...haupt.map(([n, v], i) => [NUTZ[n], v, fN[i]]), ['Verkehr, Strom, Wärme, Sonstiges', rest, '--ref']], 'hw-leg2');
  const ges = Object.values(k).reduce((a, b) => a + b, 0), bedG = Object.values(b).reduce((a, x) => a + x, 0);
  $('hw-befund').innerHTML = `Deutschland kann rund <b>${fmt(ges / 1e6, 1)} Mio. t</b> Wasserstoff im Jahr herstellen und verbraucht etwa <b>${fmt(bedG / 1e6, 1)} Mio. t</b>. Davon stammen nur <b>${fmt((k['Water electrolysis'] || 0) / ges * 100, 1)} %</b> aus Elektrolyse – fast alles wird aus Erdgas gewonnen und in Raffinerien und für Dünger verbraucht. Verkehr und Heizen spielen praktisch keine Rolle.`;
})();

// ── 41) Elektrolyse gegen Ziel ──
(() => {
  const P = X.h2.projekte.Germany, svg = $('el'), bet = P.Operation || 0, bau = P.Construction || 0, ziel = 10000;
  const nb = Math.round(bet / 100), nbau = Math.round(bau / 100), gr = 22;
  for (let i = 0; i < 100; i++) { const f = i < nb ? 'var(--s3)' : i < nb + nbau ? 'var(--s1)' : 'var(--grid)';
    const r = el('rect', {x: (i % 25) * gr + 4, y: Math.floor(i / 25) * gr + 10, width: gr - 3, height: gr - 3, rx: 3, fill: f}, svg);
    hover(r, () => `in Betrieb ${fmt(bet, 0)} MW<br>im Bau ${fmt(bau, 0)} MW<br>Ziel 2030: ${fmt(ziel, 0)} MW`); }
  el('text', {x: 4, y: 4 * gr + 30, class: 'lbl'}, svg).textContent = `Ziel 2030: 10.000 MW = 100 Klötze`;
  svg.setAttribute('viewBox', `0 0 560 ${4 * gr + 40}`);
  $('el-tab').innerHTML = `<tr><th>Projekt</th><th>Ort</th><th>MW</th><th>Start</th></tr>` + X.h2.projekte_de.slice(0, 7).map(p => `<tr><td>${p.n}</td><td style="text-align:left">${p.ort || ''}</td><td>${fmt(p.mw, 0)}</td><td>${p.start || ''} ${p.stufe === 'Operation' ? '✓' : ''}</td></tr>`).join('');
  $('el-befund').innerHTML = `In Betrieb sind <b>${fmt(bet, 0)} MW</b> Elektrolyse, im Bau weitere <b>${fmt(bau, 0)} MW</b>. Selbst wenn alles fertig wird, wären das <b>${fmt((bet + bau) / ziel * 100, 0)} %</b> des Ziels von 10 GW für 2030.`;
})();

// ── 42) Elektrolyse in Europa ──
(() => {
  const P = X.h2.projekte, svg = $('ee'), L = Object.entries(P).map(([l, v]) => [l, v.Operation || 0, v.Construction || 0]).filter(x => x[1] + x[2] > 5).sort((a, b) => (b[1] + b[2]) - (a[1] + a[2])).slice(0, 14);
  const NAMEN = {Germany: 'Deutschland', Spain: 'Spanien', France: 'Frankreich', Netherlands: 'Niederlande', Italy: 'Italien', Denmark: 'Dänemark', Sweden: 'Schweden', Norway: 'Norwegen', Finland: 'Finnland', Portugal: 'Portugal', Belgium: 'Belgien', Austria: 'Österreich', Poland: 'Polen', 'United Kingdom': 'Großbritannien', Greece: 'Griechenland', Hungary: 'Ungarn', Czechia: 'Tschechien', Switzerland: 'Schweiz', Lithuania: 'Litauen', Croatia: 'Kroatien', Romania: 'Rumänien', Slovakia: 'Slowakei', Ireland: 'Irland', Iceland: 'Island', Estonia: 'Estland', Latvia: 'Lettland', Bulgaria: 'Bulgarien', Slovenia: 'Slowenien', Luxembourg: 'Luxemburg', Cyprus: 'Zypern'};
  const max = Math.max(...L.map(x => x[1] + x[2])), ml = 120, x = v => ml + v / max * (560 - ml - 70), zh = 31;
  svg.setAttribute('viewBox', `0 0 560 ${L.length * zh + 10}`);
  L.forEach(([l, b, c], i) => { const y = 6 + i * zh; el('text', {x: ml - 8, y: y + 15, 'text-anchor': 'end', class: l === 'Germany' ? 'lbl-b' : 'lbl'}, svg).textContent = NAMEN[l] || l;
    const r1_ = el('rect', {x: ml, y: y + 3, width: Math.max(1, x(b) - ml), height: 18, rx: 3, fill: 'var(--s3)'}, svg), r2 = el('rect', {x: x(b) + 1, y: y + 3, width: Math.max(0, x(b + c) - x(b) - 1), height: 18, rx: 3, fill: 'var(--s1)'}, svg);
    [r1_, r2].forEach(r => hover(r, () => `<b>${NAMEN[l] || l}</b><br>in Betrieb ${fmt(b, 0)} MW<br>im Bau ${fmt(c, 0)} MW`));
    el('text', {x: x(b + c) + 6, y: y + 16, class: 'lbl'}, svg).textContent = `${fmt(b + c, 0)} MW`; });
  const op = L.slice().sort((a, b) => b[1] - a[1])[0];
  $('ee-befund').innerHTML = `Rechnet man Betrieb und Bau zusammen, liegt <b>${NAMEN[L[0][0]]}</b> vorn (${fmt(L[0][1] + L[0][2], 0)} MW). Die meiste Leistung, die heute schon läuft, hat <b>${NAMEN[op[0]]}</b> (${fmt(op[1], 0)} MW). Europaweit sind es zusammen erst ${fmt(Object.values(P).reduce((a, v) => a + (v.Operation || 0), 0), 0)} MW in Betrieb.`;
})();

// ── 43) Kosten je kg ──
(() => {
  const K = X.h2.kosten, svg = $('hk'), sel = $('hk-land');
  const TECH = [['SMR', 'Erdgas (grau)'], ['Reforming with carbon capture', 'Erdgas mit CO₂-Abscheidung (blau)'], ['Grid electrolysis', 'Elektrolyse am Netz'], ['Renewable hydrogen directly connected to a renewable electricity generation source', 'Elektrolyse direkt an Wind/Solar']];
  const KA = [['strom', 'Energie (Strom bzw. Gas)', '--s1', ['Wholesale electricity costs', 'Electricity costs', 'Natural gas costs']], ['capex', 'Anlage (Investition)', '--s2', ['CAPEX']], ['co2', 'CO₂-Kosten', '--s8', ['CO2 costs']], ['netz', 'Netzentgelte, Steuern', '--s4', ['Grid Fees', 'Taxes', 'Grid fees and taxes']], ['opex', 'Betrieb', '--ref', ['Other OPEX']]];
  $('hk-leg').innerHTML = KA.map(([, n, f]) => `<span><i style="background:var(${f})"></i>${n}</span>`).join('');
  const NAMEN = {Germany: 'Deutschland', Spain: 'Spanien', France: 'Frankreich', Netherlands: 'Niederlande', Italy: 'Italien', Poland: 'Polen', Sweden: 'Schweden', Denmark: 'Dänemark', Austria: 'Österreich', Norway: 'Norwegen', Finland: 'Finnland', Portugal: 'Portugal', Belgium: 'Belgien'};
  sel.innerHTML = Object.keys(K).sort((a, b) => (NAMEN[a] || a).localeCompare(NAMEN[b] || b)).map(l => `<option value="${l}" ${l === 'Germany' ? 'selected' : ''}>${NAMEN[l] || l}</option>`).join('');
  const zeichne = () => { svg.innerHTML = ''; const L = K[sel.value], ml = 210, max = 9, x = v => ml + v / max * (560 - ml - 50), zh = 62;
    [0, 2, 4, 6, 8].forEach(v => { el('line', {x1: x(v), x2: x(v), y1: 4, y2: TECH.length * zh, stroke: 'var(--grid)'}, svg); el('text', {x: x(v), y: TECH.length * zh + 14, 'text-anchor': 'middle'}, svg).textContent = `${v} €`; });
    const summen = TECH.map(([t, n], i) => { const T = L[t] || {}; let s = 0; const y = 8 + i * zh;
      el('text', {x: ml - 8, y: y + 18, 'text-anchor': 'end', class: 'lbl-b'}, svg).textContent = n.split(' (')[0];
      if (n.includes('(')) el('text', {x: ml - 8, y: y + 32, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = '(' + n.split(' (')[1];
      KA.forEach(([k, kn, f, cs]) => { const v = cs.reduce((a, c) => a + (T[c] || 0), 0); if (v <= 0) return;
        const r = el('rect', {x: x(s), y: y + 4, width: Math.max(1, x(s + v) - x(s) - 1), height: 30, rx: 3, fill: `var(${f})`}, svg); s += v;
        hover(r, () => `<b>${n}</b><br>${KA.map(([kk, nn, ff, cc]) => `${nn}: ${fmt(cc.reduce((a, c) => a + (T[c] || 0), 0), 2)} €`).join('<br>')}`); });
      el('text', {x: x(s) + 6, y: y + 24, class: 'lbl-b'}, svg).textContent = `${fmt(s, 2)} €/kg`; return s; });
    svg.setAttribute('viewBox', `0 0 560 ${TECH.length * zh + 22}`);
    $('hk-befund').innerHTML = `In ${NAMEN[sel.value] || sel.value} kostet grauer Wasserstoff aus Erdgas rund <b>${fmt(summen[0], 1)} €/kg</b>, grüner aus Elektrolyse am Netz <b>${fmt(summen[2], 1)} €/kg</b> – ${fmt((summen[2] / summen[0] - 1) * 100, 0)} % mehr. Bei Elektrolyse ist die Anlage selbst fast so teuer wie der Strom.`; };
  sel.addEventListener('change', zeichne); zeichne();
})();

// ── 44) CO2-Teppich ──
const CO2J = Object.keys(X.co2).map(Number).sort((a, b) => a - b);
const co2Farbe = v => v == null ? css('--grid') : rampe([css('--s3'), css('--div-mid'), css('--s2'), css('--div-neg')], Math.min(1, v / 600));
(() => {
  const cv = $('ct'); let jahr = CO2J.at(-2);
  $('ct-leg').innerHTML = [50, 200, 350, 500].map(v => `<span><i style="background:${co2Farbe(v)}"></i>${v} g</span>`).join('') + '<span>je kWh</span>';
  const zeichne = () => { const T = X.co2[jahr].tage, {c, w, h} = leinwand(cv), ml = 44, mb = 20, mt = 4, pw = w - ml - 6, ph = h - mb - mt, cw = pw / T.length, ch = ph / 24;
    T.forEach((tag, d) => tag.forEach((v, s) => { c.fillStyle = co2Farbe(v); c.fillRect(ml + d * cw, mt + s * ch, Math.ceil(cw + .3), Math.ceil(ch)); }));
    c.fillStyle = css('--text3'); c.font = '11px system-ui'; c.textAlign = 'right'; [0, 6, 12, 18].forEach(s => c.fillText(`${s} Uhr`, ml - 6, mt + (s + .5) * ch + 4));
    c.textAlign = 'center'; MONATE.forEach((m, i) => { if (i % 2) return; const d = (new Date(jahr, i, 15) - new Date(jahr, 0, 1)) / 864e5; if (d < T.length) c.fillText(m, ml + d * cw, h - 5); });
    cv.onmousemove = ev => { const r = cv.getBoundingClientRect(), d = Math.floor((ev.clientX - r.left - ml) / cw), s = Math.floor((ev.clientY - r.top - mt) / ch);
      if (d < 0 || d >= T.length || s < 0 || s > 23) return weg(); zeig(ev, `<b>${new Date(jahr, 0, 1 + d).toLocaleDateString('de-DE')}, ${s}–${s + 1} Uhr</b><br>${fmt(T[d][s], 0)} g CO₂ je kWh`); };
    cv.onmouseleave = weg;
    const proStunde = Array.from({length: 24}, (_, s) => { const v = T.map(t => t[s]).filter(x => x != null); return v.reduce((a, b) => a + b, 0) / v.length; });
    const best = proStunde.indexOf(Math.min(...proStunde)), schlecht = proStunde.indexOf(Math.max(...proStunde));
    $('ct-befund').innerHTML = `${jahr} verursachte eine Kilowattstunde im Schnitt <b>${fmt(X.co2[jahr].mittel, 0)} g CO₂</b> (2015: ${fmt(X.co2[2015].mittel, 0)} g). Am saubersten war Strom um <b>${best}–${best + 1} Uhr</b> (${fmt(proStunde[best], 0)} g), am schmutzigsten um ${schlecht}–${schlecht + 1} Uhr (${fmt(proStunde[schlecht], 0)} g) – gut zu wissen fürs Laden des E-Autos.`; };
  segment('ct-jahr', CO2J.map(j => [j, j]), jahr, k => { jahr = +k; zeichne(); }); neuZeichnen.push(zeichne); zeichne();
})();

// ── 45) H2-Rechner ──
(() => {
  const R = X.h2rechner; let jahr = String(CO2J.at(-2));
  const ids = ['capex', 'netz', 'verb', 'zins'];
  const rechne = () => { const v = Object.fromEntries(ids.map(i => [i, +$('hr-' + i).value]));
    $('hr-o-capex').textContent = `${fmt(v.capex, 0)} €/kW`; $('hr-o-netz').textContent = `${fmt(v.netz, 0)} €/MWh`; $('hr-o-verb').textContent = `${fmt(v.verb, 0)} kWh`; $('hr-o-zins').textContent = `${fmt(v.zins, 1)} %`;
    const d = R[jahr], q = v.zins / 100, ann = q * (1 + q) ** 20 / ((1 + q) ** 20 - 1);
    const fix = v.capex * 1000 * (ann + 0.03);                       // € je MW und Jahr
    const kosten = d.h.map((n, i) => { const kg = n * 1000 / v.verb; return fix / kg + (d.preis[i] + v.netz) * v.verb / 1000; });
    const co2 = d.co2.map(g => g * v.verb / 1000);
    const iMin = kosten.indexOf(Math.min(...kosten));
    for (const [id, werte, lbl, ref] of [['hr1', kosten, '€ je kg Wasserstoff', [[2.86 + .26 + .57 + .09, 'grau aus Erdgas ≈ 3,8 €']]], ['hr2', co2, 'kg CO₂ je kg Wasserstoff', [[3.38, 'EU-Grenze „kohlenstoffarm“ 3,38 kg'], [10.5, 'grau aus Erdgas ≈ 9–12 kg']]]]) {
      const svg = $(id); svg.innerHTML = '';
      const yMax = id === 'hr1' ? Math.min(20, Math.max(8, ...werte.slice(Math.floor(werte.length * .15)))) : Math.max(12, ...werte) * 1.05;
      const A = achsen(svg, {xT: [0, 8760], xTicks: [0, 2000, 4000, 6000, 8000], xFmt: v => fmt(v, 0), yT: nice(0, yMax), yFmt: v => fmt(v, 0), xLbl: 'Betriebsstunden im Jahr (billigste zuerst)', yLbl: lbl, m: {l: 40, r: 16, t: 24, b: 38}});
      const cid = id + 'c'; const cp = el('clipPath', {id: cid}, el('defs', {}, svg)); el('rect', {x: A.m.l, y: A.m.t - 4, width: A.W - A.m.l - A.m.r, height: A.H - A.m.t - A.m.b + 4}, cp);
      ref.forEach(([y, t]) => { el('line', {x1: A.m.l, x2: A.W - A.m.r, y1: A.y(y), y2: A.y(y), stroke: 'var(--ref)', 'stroke-width': 1.5, 'stroke-dasharray': '6 4'}, svg); el('text', {x: A.W - A.m.r - 4, y: A.y(y) - 5, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = t; });
      el('path', {d: linie(d.h.map((n, i) => [A.x(n), A.y(werte[i])])), fill: 'none', stroke: id === 'hr1' ? 'var(--s1)' : 'var(--s2)', 'stroke-width': 2.5, 'clip-path': `url(#${cid})`}, svg);
      el('circle', {cx: A.x(d.h[iMin]), cy: A.y(Math.min(werte[iMin], yMax)), r: 5, fill: 'var(--text)', stroke: 'var(--surface)', 'stroke-width': 2}, svg);
      const fl = el('rect', {x: A.m.l, y: A.m.t, width: A.W - A.m.l - A.m.r, height: A.H - A.m.t - A.m.b, fill: 'transparent'}, svg);
      fl.addEventListener('mousemove', ev => { const b = svg.getBoundingClientRect(), vx = (ev.clientX - b.left) / b.width * A.W, n = (vx - A.m.l) / (A.W - A.m.l - A.m.r) * 8760;
        let i = d.h.findIndex(h => h >= n); if (i < 0) i = d.h.length - 1;
        zeig(ev, `<b>${fmt(d.h[i], 0)} Betriebsstunden</b><br>Ø Strompreis ${fmt(d.preis[i], 0)} €/MWh<br>Kosten ${fmt(kosten[i], 2)} €/kg<br>${fmt(co2[i], 1)} kg CO₂ je kg`); });
      fl.addEventListener('mouseleave', weg); }
    const iGrenze = co2.findIndex(c => c > 3.38);
    $('hr-befund').innerHTML = `Mit Strompreisen von ${jahr} wäre Wasserstoff am billigsten, wenn der Elektrolyseur rund <b>${fmt(d.h[iMin], 0)} Stunden</b> im Jahr läuft: <b>${fmt(kosten[iMin], 2)} €/kg</b> – grauer Wasserstoff kostet etwa 3,8 €. Dabei entstehen aber <b>${fmt(co2[iMin], 1)} kg CO₂ je kg</b>. ${iGrenze > 0 ? `Unter der EU-Grenze von 3,38 kg bleibt er nur, wenn er höchstens ${fmt(d.h[iGrenze - 1], 0)} Stunden läuft.` : 'Die EU-Grenze von 3,38 kg ist mit Netzstrom in keinem Fall zu schaffen.'} Regler verschieben.`; };
  segment('hr-jahr', Object.keys(R).filter(j => +j >= 2019).map(j => [j, j]), jahr, k => { jahr = k; rechne(); });
  ids.forEach(i => $('hr-' + i).addEventListener('input', rechne)); rechne();
})();

// ── 46) Treemap Kraftwerke nach Betreiber ──
const TRN = {braun: 'Braunkohle', stein: 'Steinkohle', gas: 'Erdgas', kern: 'Kernkraft', oel: 'Öl, Abfall, Sonstige', bio: 'Biomasse', wasser: 'Wasserkraft', speicher: 'Speicher', wind_an: 'Wind an Land', wind_see: 'Wind auf See', solar: 'Solar'};
const TRF = {braun: '--q-braun', stein: '--q-stein', gas: '--q-gas', kern: '--q-kern', oel: '--q-oel', bio: '--q-bio', wasser: '--q-wasser', speicher: '--q-wind_see', wind_an: '--q-wind_an', wind_see: '--q-wind_see', solar: '--q-solar'};
function squarify(items, x, y, w, h) { const out = [], total = items.reduce((a, b) => a + b.v, 0); let rest = [...items].filter(i => i.v > 0).sort((a, b) => b.v - a.v).map(r => ({...r, a: r.v / total * w * h}));
  const worst = (row, len) => { const s = row.reduce((a, b) => a + b.a, 0), mx = Math.max(...row.map(r => r.a)), mn = Math.min(...row.map(r => r.a)); return Math.max(len * len * mx / (s * s), (s * s) / (len * len * mn)); };
  while (rest.length) { const len = Math.min(w, h); let row = [rest[0]], i = 1; while (i < rest.length && worst([...row, rest[i]], len) <= worst(row, len)) { row.push(rest[i]); i++; }
    const s = row.reduce((a, b) => a + b.a, 0);
    if (w >= h) { const rw = s / h; let yy = y; row.forEach(r => { const rh = r.a / rw; out.push({...r, x, y: yy, w: rw, h: rh}); yy += rh; }); x += rw; w -= rw; }
    else { const rh = s / w; let xx = x; row.forEach(r => { const rw2 = r.a / rh; out.push({...r, x: xx, y, w: rw2, h: rh}); xx += rw2; }); y += rh; h -= rh; }
    rest = rest.slice(i); }
  return out; }
(() => {
  const K = X.konzerne, svg = $('tk'); let art = 'gross';
  const zeichne = () => { svg.innerHTML = ''; const G = Object.entries(K.kap).map(([g, tr]) => ({n: g, v: Object.values(tr).reduce((a, b) => a + b, 0), tr}));
    if (art === 'alle') G.push({n: 'Kleine Anlagen und ohne Betreiberangabe (Wind, Sonne, Biogas, BHKW …)', v: Object.values(K.klein).reduce((a, b) => a + b, 0), tr: K.klein});
    const benutzt = new Set(); const ges = G.reduce((a, g) => a + g.v, 0);
    squarify(G, 0, 0, 1180, 460).forEach(b => { const innen = squarify(Object.entries(b.tr).map(([t, v]) => ({t, v})), b.x + 2, b.y + 2, b.w - 4, b.h - 4);
      innen.forEach(c => { benutzt.add(c.t); const r = el('rect', {x: c.x + .6, y: c.y + .6, width: Math.max(0, c.w - 1.2), height: Math.max(0, c.h - 1.2), rx: 2, fill: `var(${TRF[c.t]})`, 'fill-opacity': .9}, svg);
        hover(r, () => `<b>${b.n}</b><br>${TRN[c.t]}: ${fmt(c.v / 1000, 1)} GW<br>insgesamt ${fmt(b.v / 1000, 1)} GW (${fmt(b.v / ges * 100, 1)} %)`); });
      el('rect', {x: b.x, y: b.y, width: b.w, height: b.h, fill: 'none', stroke: 'var(--surface)', 'stroke-width': 3}, svg);
      if (b.w > 70 && b.h > 30) { const t = el('text', {x: b.x + 7, y: b.y + 18, class: 'lbl-b', style: 'fill:#fff;paint-order:stroke;stroke:rgba(0,0,0,.4);stroke-width:2.5px'}, svg); t.textContent = `${b.n.length > b.w / 7 ? b.n.slice(0, Math.floor(b.w / 7)) + '…' : b.n} ${fmt(b.v / 1000, 1)} GW`; } });
    $('tk-leg').innerHTML = Object.keys(TRN).filter(t => benutzt.has(t)).map(t => `<span><i style="background:var(${TRF[t]})"></i>${TRN[t]}</span>`).join('');
    const s = G.filter(g => !g.n.startsWith('Kleine')).sort((a, b) => b.v - a.v), gross = s.reduce((a, g) => a + g.v, 0), vier = ['RWE', 'LEAG', 'EnBW', 'Uniper'].reduce((a, n) => a + (K.kap[n] ? Object.values(K.kap[n]).reduce((x, y) => x + y, 0) : 0), 0), alle = gross + Object.values(K.klein).reduce((a, b) => a + b, 0);
    $('tk-befund').innerHTML = art === 'gross' ? `Unter den großen Kraftwerken (ab 10 MW, zusammen ${fmt(gross / 1000, 0)} GW) gehören <b>${fmt(vier / gross * 100, 0)} %</b> den vier Großen RWE, LEAG, EnBW und Uniper. Fast ebenso viel betreiben <b>Stadtwerke und Gemeinschaftskraftwerke</b> (${fmt((K.kap['Stadtwerke, kommunal und Gemeinschaftswerke'] ? Object.values(K.kap['Stadtwerke, kommunal und Gemeinschaftswerke']).reduce((a, b) => a + b, 0) : 0) / gross * 100, 0)} %).`
      : `Nimmt man alle Anlagen dazu, schrumpfen die vier Großen auf <b>${fmt(vier / alle * 100, 0)} %</b> der installierten Leistung: Der größte Teil steckt in Millionen kleiner Wind-, Solar- und Biogasanlagen – von Bürgern, Landwirten, Gewerbe und Fonds.`;
    $('tk-wie').textContent = `Kraftwerksliste der Bundesnetzagentur (Datenstand ${K.stand}, aus dem Marktstammdatenregister): Nettonennleistung der Anlagen in Betrieb oder in Reserve, nach eingetragenem Betreiber zu Gruppen zusammengefasst. Betreiber ist nicht immer gleich Eigentümer – Gemeinschaftskraftwerke gehören oft mehreren. Kleinere Anlagen sind in der Liste nur nach Bundesland und Energieträger zusammengefasst.`; };
  segKnopf('tk-art', b => { art = b.dataset.a; zeichne(); }); zeichne();
})();

// ── 47) Einordnung: Anteil an der Erzeugung ──
(() => {
  const K = X.konzerne, svg = $('ke');
  const GR = [['RWE', '--s1'], ['LEAG', '--s2'], ['EnBW', '--s3'], ['Uniper', '--s4'], ['EPH-Gruppe (MIBRAG, Saale)', '--s5'], ['Steag/Iqony', '--s6'], ['Stadtwerke, kommunal und Gemeinschaftswerke', '--s7'], ['Industrie (Eigenerzeugung)', '--s8']];
  const sum = g => K.erz[g] ? Object.values(K.erz[g]).reduce((a, b) => a + b, 0) : 0;
  const teile = GR.map(([g, f]) => [g, sum(g), `var(${f})`]);
  const weitere = Object.keys(K.erz).filter(g => !GR.some(x => x[0] === g)).reduce((a, g) => a + sum(g), 0);
  teile.push(['Weitere große Betreiber (Onyx, Vattenfall, Ausland …)', weitere, 'var(--ref)']);
  const bekannt = teile.reduce((a, t) => a + t[1], 0); teile.push(['Viele kleine Betreiber: Wind, Sonne, Biogas, BHKW', Math.max(0, K.ges - bekannt), 'var(--seq-1)']);
  const pct = teile.map(t => t[1] / K.ges * 100), ganz = pct.map(Math.floor); let rest = 100 - ganz.reduce((a, b) => a + b, 0);
  pct.map((p, i) => [p - ganz[i], i]).sort((a, b) => b[0] - a[0]).slice(0, rest).forEach(([, i]) => ganz[i]++);
  let n = 0; const gr = 29;
  teile.forEach((t, i) => { for (let a = 0; a < ganz[i]; a++, n++) { const r = el('rect', {x: (n % 20) * gr + 2, y: Math.floor(n / 20) * (gr + 2) + 2, width: gr - 4, height: gr - 4, rx: 4, fill: t[2], stroke: i === teile.length - 1 ? 'var(--border)' : 'none'}, svg);
    hover(r, () => `<b>${t[0]}</b><br>≈ ${fmt(t[1], 0)} TWh · ${fmt(pct[i], 1)} % der Nettoerzeugung ${K.jahr}`); } });
  svg.setAttribute('viewBox', `0 0 ${20 * gr + 4} ${5 * (gr + 2) + 4}`);
  $('ke-liste').innerHTML = `<h4>Geschätzter Anteil an der Stromerzeugung ${K.jahr}</h4><ol style="list-style:none;padding:0">` + teile.map((t, i) => `<li><span class="nm"><i style="display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:6px;background:${t[2]}"></i>${t[0]}</span><span>${fmt(pct[i], 0)} %</span></li>`).join('') + '</ol>';
  const rwe = sum('RWE'), leag = sum('LEAG');
  $('ke-befund').innerHTML = `Jeder Klotz = 1 % der deutschen Nettostromerzeugung ${K.jahr} (${fmt(K.ges, 0)} TWh). RWE und LEAG zusammen erzeugen geschätzt <b>${fmt((rwe + leag) / K.ges * 100, 0)} %</b> – vor allem aus Braunkohle. Der größte Block sind aber die <b>vielen kleinen Betreiber</b> mit rund ${fmt(pct.at(-1), 0)} %: Strom aus Wind, Sonne und Biogas kommt überwiegend nicht von Konzernen.`;
  $('ke-wie').textContent = `Schätzung: installierte Leistung je Betreiber und Energieträger × durchschnittliche Volllaststunden ${K.jahr} je Energieträger (aus Energy-Charts, z. B. Braunkohle ${fmt(K.flh.braun, 0)} h, Erdgas ${fmt(K.flh.gas, 0)} h). Wind- und Solarparks der Konzerne stecken in „kleine Betreiber“, weil die Liste sie nicht einzeln führt. Genauer und automatisch ginge es mit der tatsächlichen Erzeugung je Kraftwerksblock von der ENTSO-E-Plattform – der Zugang ist im Abruf des Dashboards schon eingerichtet.`;
})();

// ── 48) Zubau und Stilllegung ──
(() => {
  const Wx = X.wechsel, svg = $('zr'), J = Object.keys(Wx).map(Number), T = ['kern', 'braun', 'stein', 'gas', 'oel', 'bio', 'wasser', 'speicher'];
  $('zr-leg').innerHTML = T.map(t => `<span><i style="background:var(${TRF[t]})"></i>${TRN[t]}</span>`).join('');
  const neu = j => T.reduce((a, t) => a + (Wx[j][t + '|neu'] || 0), 0), weg = j => T.reduce((a, t) => a + (Wx[j][t + '|weg'] || 0), 0);
  const A = achsen(svg, {xT: [J[0] - .6, J.at(-1) + .6], xTicks: J.filter(j => j % 2 === 0), xFmt: v => v, yT: nice(-Math.max(...J.map(weg)), Math.max(...J.map(neu)), 6), yFmt: v => fmt(Math.abs(v), 0), yLbl: 'GW je Jahr', m: {l: 36, r: 10, t: 24, b: 30}});
  el('text', {x: A.m.l + 6, y: A.y(0) - 6 - 0, class: 'lbl'}, svg); el('text', {x: A.W - A.m.r, y: A.m.t + 4, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = '↑ neu in Betrieb';
  el('text', {x: A.W - A.m.r, y: A.H - A.m.b - 6, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = '↓ stillgelegt';
  const bw = (A.x(1) - A.x(0)) * .72;
  J.forEach(j => { let oben = 0, unten = 0; T.forEach(t => { for (const [k, sg] of [['neu', 1], ['weg', -1]]) { const v = Wx[j][t + '|' + k] || 0; if (v < .01) continue;
      const y0 = sg > 0 ? oben : unten, y1 = y0 + sg * v; if (sg > 0) oben = y1; else unten = y1;
      const r = el('rect', {x: A.x(j) - bw / 2, y: A.y(Math.max(y0, y1)), width: bw, height: Math.abs(A.y(y0) - A.y(y1)), fill: `var(${TRF[t]})`, stroke: 'var(--surface)', 'stroke-width': .6}, svg);
      hover(r, () => `<b>${j}</b><br>neu: ${fmt(neu(j), 1)} GW · stillgelegt: ${fmt(weg(j), 1)} GW<br>` + T.filter(tt => Wx[j][tt + '|neu'] || Wx[j][tt + '|weg']).map(tt => `${TRN[tt]}: +${fmt(Wx[j][tt + '|neu'] || 0, 1)} / −${fmt(Wx[j][tt + '|weg'] || 0, 1)}`).join('<br>')); } }); });
  el('line', {x1: A.m.l, x2: A.W - A.m.r, y1: A.y(0), y2: A.y(0), stroke: 'var(--text3)'}, svg);
  const s = (f, k, t) => J.reduce((a, j) => a + (Wx[j][t + '|' + k] || 0), 0), kohleWeg = s(0, 'weg', 'braun') + s(0, 'weg', 'stein'), gasNeu = s(0, 'neu', 'gas'), spNeu = s(0, 'neu', 'speicher');
  $('zr-befund').innerHTML = `Seit ${J[0]} gingen <b>${fmt(kohleWeg, 0)} GW</b> Kohle- und <b>${fmt(s(0, 'weg', 'kern'), 0)} GW</b> Kernkraftwerke vom Netz. Neu dazu kamen unter den großen Anlagen vor allem <b>${fmt(gasNeu, 0)} GW Gas</b> und <b>${fmt(spNeu, 0)} GW Speicher</b> – der Rest des Ersatzes sind Wind und Sonne, die hier nicht einzeln gelistet sind.`;
})();

// ── 49) Kohleblöcke ──
(() => {
  const B = X.bloecke.filter(b => b.von), svg = $('kb'), defs = el('defs', {}, svg);
  for (const t of ['braun', 'stein']) { const p = el('pattern', {id: 'res-' + t, width: 4, height: 4, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)'}, defs); el('rect', {width: 2, height: 4, fill: `var(${TRF[t]})`}, p); }
  const x0 = 1950, x1 = 2027, ml = 30, W = 560, x = j => ml + (Math.max(j, x0) - x0) / (x1 - x0) * (W - ml - 10), basis = 350, sw = (x(1952) - x(1950));
  [1960, 1980, 2000, 2020].forEach(j => { el('line', {x1: x(j), x2: x(j), y1: 10, y2: basis, stroke: 'var(--grid)'}, svg); el('text', {x: x(j), y: basis + 16, 'text-anchor': 'middle'}, svg).textContent = j; });
  el('line', {x1: ml, x2: W - 10, y1: basis, y2: basis, stroke: 'var(--axis)'}, svg);
  const stapel = {};
  B.forEach(b => { const s = Math.min(sw - 1.5, Math.sqrt(b.mw) * .45), sp = Math.floor((Math.max(b.von, x0) - x0) / 2); stapel[sp] = (stapel[sp] || 0); const y = basis - stapel[sp] - s - 1; stapel[sp] += s + 1.5;
    const still = b.st.includes('stillgelegt'), res = b.st.toLowerCase().includes('reserve') || b.st.includes('vorläufig');
    const r = el('rect', {x: ml + sp * sw + (sw - s) / 2, y, width: s, height: s, rx: 1.5, fill: still ? 'transparent' : res ? `url(#res-${b.t})` : `var(${TRF[b.t]})`, stroke: still ? 'var(--text3)' : res ? `var(${TRF[b.t]})` : 'none', 'stroke-width': 1}, svg);
    hover(r, () => `<b>${b.n}</b><br>${b.b || 'Betreiber nicht angegeben'}<br>${TRN[b.t]} · ${fmt(b.mw, 0)} MW · ${b.land}<br>in Betrieb seit ${b.von}${b.bis ? `, stillgelegt ${b.bis}` : ''}<br>${b.st}`); });
  const aktiv = B.filter(b => b.st === 'InBetrieb'), alt = aktiv.filter(b => b.von < 1980), weg = B.filter(b => b.st.includes('stillgelegt') && b.bis);
  $('kb-befund').innerHTML = `Von ${B.length} Kohleblöcken ab 50 MW sind noch <b>${aktiv.length}</b> regulär in Betrieb (${fmt(aktiv.reduce((a, b) => a + b.mw, 0) / 1000, 1)} GW). <b>${alt.length}</b> davon stammen aus der Zeit vor 1980. Von den ${weg.length} stillgelegten Blöcken gingen <b>${weg.filter(b => b.bis >= 2020).length}</b> seit 2020 vom Netz – seit dem Kohleausstiegsgesetz.`;
})();
</script>
</body>
</html>
