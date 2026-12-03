
const LZ = X.letzt;
const streu = (svg, P, {xLbl, yLbl, m: mm, c: cc, xFmt = v => fmt(v, 0), tip, xmin}) => {
  const xT = nice(xmin ?? Math.min(...P.map(p => p.x)), Math.max(...P.map(p => p.x))), yT = nice(0, Math.max(...P.map(p => p.y)));
  const A = achsen(svg, {xT, yT, xLbl, yLbl, xFmt});
  if (mm != null) el('line', {x1: A.x(xT[0]), y1: A.y(Math.max(yT[0], mm * xT[0] + cc)), x2: A.x(xT.at(-1)), y2: A.y(Math.max(yT[0], mm * xT.at(-1) + cc)), stroke: 'var(--ref)', 'stroke-width': 2, 'stroke-dasharray': '6 4'}, svg);
  [...P].sort((a, b) => a.s - b.s).forEach(p => { const c = el('circle', {cx: A.x(p.x), cy: A.y(p.y), r: 4, fill: p.s ? 'var(--s2)' : 'var(--s1)', 'fill-opacity': .7, stroke: 'var(--surface)', 'stroke-width': 1}, svg); hover(c, () => tip(p)); });
  return A;
};
const koefPlot = (svg, M, links, rechts) => {
  const W = 560, m = {l: 180, r: 20, t: 28, b: 30}, K = [...M.koef].sort((a, b) => b.b - a.b), lo = Math.min(-0.3, ...K.map(k => k.lo)), hi = Math.max(0.4, ...K.map(k => k.hi));
  const xT = nice(lo, hi, 5), H = m.t + K.length * 40 + m.b; svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
  const x = v => m.l + (v - xT[0]) / (xT.at(-1) - xT[0]) * (W - m.l - m.r);
  xT.forEach(v => { el('line', {x1: x(v), x2: x(v), y1: m.t - 8, y2: H - m.b, stroke: v === 0 ? 'var(--axis)' : 'var(--grid)', 'stroke-width': v === 0 ? 1.5 : 1}, svg); el('text', {x: x(v), y: H - m.b + 16, 'text-anchor': 'middle'}, svg).textContent = fmt(v, 1); });
  el('text', {x: x(0) - 6, y: m.t - 12, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = links; el('text', {x: x(0) + 6, y: m.t - 12, class: 'lbl'}, svg).textContent = rechts;
  K.forEach((k, i) => { const yy = m.t + 16 + i * 40, sig = k.lo > 0 || k.hi < 0, f = k.b >= 0 ? 'var(--s1)' : 'var(--s2)';
    el('text', {x: m.l - 12, y: yy + 4, 'text-anchor': 'end', class: sig ? 'lbl-b' : 'lbl'}, svg).textContent = k.name;
    el('line', {x1: x(k.lo), x2: x(k.hi), y1: yy, y2: yy, stroke: f, 'stroke-width': 3, 'stroke-linecap': 'round', opacity: sig ? 1 : .35}, svg);
    const c = el('circle', {cx: x(k.b), cy: yy, r: 6, fill: f, stroke: 'var(--surface)', 'stroke-width': 2, opacity: sig ? 1 : .45}, svg);
    hover(c, () => `<b>${k.name}</b><br>Effekt ${fmt(k.b, 2)} (95 %: ${fmt(k.lo, 2)} bis ${fmt(k.hi, 2)})${sig ? '' : '<br>nicht klar von null zu unterscheiden'}`); });
  return K;
};

// ── 55) Merit-Order-Effekt ──
(() => {
  const M = X.merit, J = Object.keys(M), svg = $('me');
  $('me-leg').innerHTML = `<span>${ikonSvg('wind', 16, {marker: true})} Wind</span><span>${ikonSvg('solar', 16, {marker: true})} Sonne</span><span>Punkt: Schätzwert, Strich: 95-%-Bereich</span>`;
  const alle = J.flatMap(j => [M[j].wind - 2 * M[j].wind_se, M[j].solar - 2 * M[j].solar_se]);
  const A = achsen(svg, {xT: [-0.5, J.length - .5], xTicks: J.map((_, i) => i), xFmt: i => J[i], yT: nice(Math.min(...alle), 0), yFmt: v => fmt(v, 0), yLbl: '€/MWh je zusätzlichem GW', m: {l: 40, r: 10, t: 24, b: 30}});
  J.forEach((j, i) => { for (const [k, dx, f] of [['wind', -.14, '--q-wind'], ['solar', .14, '--q-solar']]) { const b = M[j][k], s = M[j][k + '_se'];
    el('line', {x1: A.x(i + dx), x2: A.x(i + dx), y1: A.y(b - 1.96 * s), y2: A.y(b + 1.96 * s), stroke: `var(${f})`, 'stroke-width': 3, 'stroke-linecap': 'round'}, svg);
    const c = el('circle', {cx: A.x(i + dx), cy: A.y(b), r: 5.5, fill: `var(${f})`, stroke: 'var(--surface)', 'stroke-width': 2}, svg);
    hover(c, () => `<b>${j}: ${k === 'wind' ? 'Wind' : 'Sonne'}</b><br>1 GW mehr senkt den Preis um ${fmt(-b, 2)} €/MWh<br>Gaspreis-Effekt: ${fmt(M[j].gas, 2)} € je € Gas<br>Modell erklärt ${fmt(M[j].r2 * 100, 0)} %`); } });
  const a = M['2019'] || M[J[0]], b = M[LZ];
  $('me-befund').innerHTML = `${LZ} senkte jedes zusätzliche GW Wind den Strompreis um <b>${fmt(-b.wind, 1)} €/MWh</b>, jedes GW Sonne um <b>${fmt(-b.solar, 1)} €</b> – 2019 war es je rund ${fmt(-a.wind, 1)} €. Der Effekt ist größer geworden, weil die Kraftwerke, die Wind verdrängt, heute teurer sind (Gas, CO₂). 10 GW mehr Wind sparen damit rund ${fmt(-b.wind * 10, 0)} €/MWh.`;
})();

// ── 56) Preis-Schätzer ──
(() => {
  const S = X.schaetzer, svg = $('ps'); let frei = 0;
  ['wind', 'solar', 'gas'].forEach(k => $('ps-i-' + k).innerHTML = ikonSvg(k, 15));
  $('ps-wind').value = Math.round(S.mittel.wind); $('ps-solar').value = Math.round(S.mittel.solar); $('ps-last').value = Math.round(S.mittel.last); $('ps-gas').value = Math.round(S.mittel.gas);
  const ids = ['wind', 'solar', 'last', 'gas', 'std', 'mon'];
  const rechne = () => { const v = Object.fromEntries(ids.map(i => [i, +$('ps-' + i).value]));
    $('ps-o-wind').textContent = `${v.wind} GW`; $('ps-o-solar').textContent = `${v.solar} GW`; $('ps-o-last').textContent = `${v.last} GW`; $('ps-o-gas').textContent = `${v.gas} €/MWh`; $('ps-o-std').textContent = `${v.std} Uhr`; $('ps-o-mon').textContent = MONATE[v.mon - 1];
    const p = S.b0 + S.wind * v.wind + S.solar * v.solar + S.last * v.last + S.gas * v.gas + S.frei * frei + S.stunde[v.std] + S.monat[v.mon - 1];
    const ref = S.b0 + S.wind * S.mittel.wind + S.solar * S.mittel.solar + S.last * S.mittel.last + S.gas * S.mittel.gas + S.stunde[v.std] + S.monat[v.mon - 1];
    svg.innerHTML = ''; const x = q => 20 + Math.max(-50, Math.min(300, q)) / 350 * 510 + 50 / 350 * 510 * 0, x0 = 20 + 50 / 350 * 510, sx = v2 => x0 + v2 / 350 * 510;
    [-50, 0, 50, 100, 150, 200, 250, 300].forEach(t => { el('line', {x1: sx(t), x2: sx(t), y1: 30, y2: 120, stroke: t === 0 ? 'var(--axis)' : 'var(--grid)'}, svg); el('text', {x: sx(t), y: 138, 'text-anchor': 'middle'}, svg).textContent = t; });
    el('rect', {x: Math.min(sx(0), sx(p)), y: 44, width: Math.abs(sx(p) - sx(0)), height: 30, rx: 5, fill: p < 0 ? 'var(--div-pos)' : preisFarbe0(p)}, svg);
    el('text', {x: sx(Math.max(0, p)) + 8, y: 65, class: 'lbl-b', style: 'font-size:16px'}, svg).textContent = `${fmt(p, 0)} €/MWh`;
    el('line', {x1: sx(ref), x2: sx(ref), y1: 38, y2: 82, stroke: 'var(--text)', 'stroke-width': 2, 'stroke-dasharray': '4 3'}, svg);
    el('text', {x: sx(ref), y: 100, 'text-anchor': 'middle', class: 'lbl'}, svg).textContent = `bei mittlerem Wind, Sonne, Verbrauch, Gas: ${fmt(ref, 0)} €`;
    $('ps-befund').innerHTML = `Mit diesen Werten schätzt das Modell <b>${fmt(p, 0)} €/MWh</b> für ${v.std} Uhr im ${MONATE[v.mon - 1]}. Regler verschieben: Jedes GW Wind spart ${fmt(-S.wind, 1)} €, jeder Euro Gaspreis kostet ${fmt(S.gas, 2)} € mehr.`; };
  const preisFarbe0 = v => mischen(css('--div-mid'), css('--div-neg'), Math.min(1, v / 220) ** .85);
  ids.forEach(i => $('ps-' + i).addEventListener('input', rechne)); segKnopf('ps-tag', b => { frei = +b.dataset.t; rechne(); }); rechne();
  $('ps-wie').textContent = `Das Modell aus Grafik 55 für ${S.jahr} (lineare Regression, Stundenwerte). Es gibt typische Preise wieder, keine Ausreißer: Knappheitsspitzen, Importe und Kraftwerksausfälle kennt es nicht. Außerhalb üblicher Werte (z. B. 60 GW Wind bei 80 GW Verbrauch) wird es ungenau.`;
})();

// ── 57) Wasserfall ──
(() => {
  const W_ = X.wasserfall, svg = $('wf');
  const st = [['Ø Preis ' + W_.von, W_.p0, 'gesamt', 'var(--ref)'], ['Gas teurer', W_.gas, 'delta', 'var(--q-gas)', 'gas'], ['mehr Wind und Sonne', W_.ee, 'delta', 'var(--q-wind)', 'wind'], ['Verbrauch', W_.last, 'delta', 'var(--s7)'], ['Sonstiges (v. a. CO₂-Preis, Atomausstieg)', W_.rest, 'delta', 'var(--s8)'], ['Ø Preis ' + W_.bis, W_.p1, 'gesamt', 'var(--text2)']];
  const A = achsen(svg, {xT: [-0.5, st.length - .5], xTicks: [], yT: nice(0, Math.max(W_.p1, W_.p0 + W_.gas) * 1.08), yLbl: '€/MWh', m: {l: 44, r: 10, t: 24, b: 58}});
  let lauf = 0; const bw = (A.x(1) - A.x(0)) * .62;
  st.forEach(([n, v, art, f, ik], i) => { const y0 = art === 'gesamt' ? 0 : lauf, y1 = art === 'gesamt' ? v : lauf + v; if (art === 'gesamt') lauf = v; else lauf += v;
    // Klötze: 5 €/MWh je Klotz
    const lo = Math.min(y0, y1), hi = Math.max(y0, y1), n5 = Math.ceil((hi - lo) / 5 - 0.15);
    for (let k = 0; k < n5; k++) { const a = lo + k * 5; el('rect', {x: A.x(i) - bw / 2, y: A.y(Math.min(hi, a + 5)) + 1, width: bw, height: Math.max(1, A.y(a) - A.y(Math.min(hi, a + 5)) - 2), rx: 2.5, fill: f, opacity: art === 'gesamt' ? .85 : 1}, svg); }
    const r = el('rect', {x: A.x(i) - bw / 2, y: A.y(hi), width: bw, height: A.y(lo) - A.y(hi), fill: 'transparent'}, svg);
    hover(r, () => `<b>${n}</b><br>${art === 'gesamt' ? fmt(v, 1) + ' €/MWh' : (v > 0 ? '+' : '') + fmt(v, 1) + ' €/MWh'}`);
    el('text', {x: A.x(i), y: A.y(hi) - 6, 'text-anchor': 'middle', class: 'lbl-b'}, svg).textContent = art === 'gesamt' ? `${fmt(v, 0)} €` : `${v > 0 ? '+' : '−'}${fmt(Math.abs(v), 0)} €`;
    const t = el('text', {x: A.x(i), y: A.H - A.m.b + 18, 'text-anchor': 'middle', class: 'lbl'}, svg); t.textContent = n.length > 26 ? n.split(' (')[0] : n;
    if (n.includes('(')) el('text', {x: A.x(i), y: A.H - A.m.b + 32, 'text-anchor': 'middle'}, svg).textContent = '(' + n.split(' (')[1];
    if (ik) { const g = el('g', {transform: `translate(${A.x(i) - 9},${A.H - A.m.b + 36})`}, svg); g.innerHTML = ikonSvg(ik, 18, {marker: true}); }
    if (i < st.length - 1) el('line', {x1: A.x(i) + bw / 2, x2: A.x(i + 1) - bw / 2, y1: A.y(lauf), y2: A.y(lauf), stroke: 'var(--text3)', 'stroke-dasharray': '3 3'}, svg); });
  $('wf-befund').innerHTML = `Der Strompreis stieg von <b>${fmt(W_.p0, 0)} €/MWh</b> (${W_.von}) auf <b>${fmt(W_.p1, 0)} €</b> (${W_.bis}). Rechnerisch gehen <b>+${fmt(W_.gas, 0)} €</b> auf den teureren Gaspreis (${fmt(W_.gas0, 0)} → ${fmt(W_.gas1, 0)} €/MWh); mehr Wind und Sonne haben den Preis um <b>${fmt(-W_.ee, 0)} €</b> gedrückt. Der Rest von +${fmt(W_.rest, 0)} € steckt in Dingen, die das Modell nicht kennt – vor allem dem CO₂-Preis.`;
  $('wf-wie').textContent = `Regression über alle Tage ${W_.von}–${W_.bis} (Tagesmittel): Strompreis aus Gaspreis, Wind- und Solarleistung, Verbrauch, Wochenende und Monat (erklärt ${fmt(W_.r2 * 100, 0)} %). Jeder Beitrag = Wirkung je Einheit × Änderung des Jahresmittels zwischen ${W_.von} und ${W_.bis}. Jeder Klotz = 5 €/MWh. Ein echter CO₂-Preis fehlt in den Daten – kommt er dazu, wird „Sonstiges“ kleiner.`;
})();

// ── 58) Kopplung an Gas ──
(() => {
  const R = X.gaskopplung, svg = $('gk'), t = s => new Date(s).getTime();
  const A = achsen(svg, {xT: [t(R[0][0]), t(R.at(-1)[0])], xTicks: [], yT: nice(Math.min(0, ...R.map(r => r[1] - 2 * r[2])), Math.max(3, ...R.map(r => r[1] + 2 * r[2]))), yFmt: v => fmt(v, 1), yLbl: '€/MWh Strom je €/MWh Gas', m: {l: 44, r: 10, t: 24, b: 30}});
  for (let j = new Date(R[0][0]).getFullYear() + 1; j <= new Date(R.at(-1)[0]).getFullYear(); j++) el('text', {x: A.x(new Date(j, 0, 1).getTime()), y: A.H - A.m.b + 16, 'text-anchor': 'middle'}, svg).textContent = j;
  let d = R.map((r, i) => `${i ? 'L' : 'M'}${A.x(t(r[0]))},${A.y(r[1] + 1.96 * r[2])}`).join(''); for (let i = R.length - 1; i >= 0; i--) d += `L${A.x(t(R[i][0]))},${A.y(R[i][1] - 1.96 * R[i][2])}`;
  el('path', {d: d + 'Z', fill: 'var(--q-gas)', 'fill-opacity': .15}, svg);
  el('line', {x1: A.m.l, x2: A.W - A.m.r, y1: A.y(2), y2: A.y(2), stroke: 'var(--ref)', 'stroke-dasharray': '6 4'}, svg); el('text', {x: A.W - A.m.r - 4, y: A.y(2) - 6, 'text-anchor': 'end', class: 'lbl'}, svg).textContent = 'Gas setzt fast immer den Preis (≈ 2)';
  el('path', {d: linie(R.map(r => [A.x(t(r[0])), A.y(r[1])])), fill: 'none', stroke: 'var(--q-gas)', 'stroke-width': 2.5}, svg);
  const fla = el('rect', {x: A.m.l, y: A.m.t, width: A.W - A.m.l - A.m.r, height: A.H - A.m.t - A.m.b, fill: 'transparent'}, svg);
  hover(fla, ev => { const b = svg.getBoundingClientRect(), vx = (ev.clientX - b.left) / b.width * A.W, tt = t(R[0][0]) + (vx - A.m.l) / (A.W - A.m.l - A.m.r) * (t(R.at(-1)[0]) - t(R[0][0])); const r = R.reduce((a, x) => Math.abs(t(x[0]) - tt) < Math.abs(t(a[0]) - tt) ? x : a);
    return `<b>180 Tage bis ${new Date(r[0]).toLocaleDateString('de-DE')}</b><br>+1 € Gas → +${fmt(r[1], 2)} € Strom`; });
  const l = R.at(-1), max = R.reduce((a, r) => r[1] > a[1] ? r : a);
  $('gk-befund').innerHTML = `Zuletzt stieg der Strompreis um <b>${fmt(l[1], 1)} €/MWh</b>, wenn Gas 1 €/MWh teurer wurde. Am engsten war die Kopplung um <b>${new Date(max[0]).toLocaleDateString('de-DE', {month: 'long', year: 'numeric'})}</b> (${fmt(max[1], 1)}). Je mehr Stunden Wind und Sonne den Preis setzen, desto lockerer wird diese Verbindung.`;
})();

// ── 59) Temperatur ──
(() => {
  const T = X.temp, J = Object.keys(T.eff), P = T.punkte, [j0, j1] = Object.keys(P);
  $('te-leg').innerHTML = `<span><i style="background:var(--ref);border-radius:50%"></i>${j0}</span><span><i style="background:var(--s1);border-radius:50%"></i>${j1}</span>`;
  const s1 = $('te1'), alle = [...P[j0], ...P[j1]];
  const A = achsen(s1, {xT: nice(Math.min(...alle.map(p => p[0])), Math.max(...alle.map(p => p[0]))), yT: nice(Math.min(...alle.map(p => p[1])) - 2, Math.max(...alle.map(p => p[1]))), xLbl: 'Tagesmittel Temperatur in °C', yLbl: 'Stromverbrauch, GW (Werktage)'});
  for (const [j, f] of [[j0, '--ref'], [j1, '--s1']]) { P[j].forEach(([x, y]) => el('circle', {cx: A.x(x), cy: A.y(y), r: 2.8, fill: `var(${f})`, 'fill-opacity': .6}, s1));
    const k = P[j].filter(p => p[0] < 15), mx = k.reduce((a, p) => a + p[0], 0) / k.length, my = k.reduce((a, p) => a + p[1], 0) / k.length, b = -T.eff[j].b;
    el('line', {x1: A.x(Math.min(...k.map(p => p[0]))), y1: A.y(my + b * (Math.min(...k.map(p => p[0])) - mx)), x2: A.x(15), y2: A.y(my + b * (15 - mx)), stroke: `var(${f})`, 'stroke-width': 2.5}, s1); }
  const s2 = $('te2'), mx = Math.max(...J.map(j => T.eff[j].b + 2 * T.eff[j].se));
  const B = achsen(s2, {xT: [-0.5, J.length - .5], xTicks: J.map((_, i) => i), xFmt: i => `'${J[i].slice(2)}`, yT: nice(0, mx), yFmt: v => fmt(v, 1), yLbl: 'GW mehr je 1 °C kälter', m: {l: 40, r: 10, t: 24, b: 30}});
  const bw = (B.x(1) - B.x(0)) * .6;
  J.forEach((j, i) => { const e = T.eff[j]; const r = el('rect', {x: B.x(i) - bw / 2, y: B.y(e.b), width: bw, height: B.y(0) - B.y(e.b), rx: 4, fill: j == J.at(-1) ? 'var(--seq-3)' : 'var(--s1)'}, s2);
    el('line', {x1: B.x(i), x2: B.x(i), y1: B.y(e.b - 1.96 * e.se), y2: B.y(e.b + 1.96 * e.se), stroke: 'var(--text)', 'stroke-width': 1.5}, s2);
    hover(r, () => `<b>${j}</b><br>${fmt(e.b, 2)} GW mehr je Grad kälter<br>(${e.n} Werktage unter 15 °C)`); });
  const a = T.eff['2016'], b = T.eff[LZ], c = T.eff[J.at(-1)];
  $('te-befund').innerHTML = `${LZ} brauchte Deutschland an einem Werktag <b>${fmt(b.b, 2)} GW mehr Strom</b> je Grad Kälte, 2016 waren es ${fmt(a.b, 2)} GW – ein Plus von ${fmt((b.b / a.b - 1) * 100, 0)} %. ${J.at(-1) != LZ ? `${J.at(-1)} liegt bisher sogar bei ${fmt(c.b, 2)} GW. ` : ''}Das passt zu mehr Wärmepumpen: Kälte verschiebt Last vom Gas zum Strom – wichtig für windstille Winterabende.`;
  // Wärmepumpen-Symbol neben die Überschrift
  $('te-befund').insertAdjacentHTML('afterbegin', ikonSvg('waerme', 18, {marker: true}) + ' ');
})();

// ── 60) Handel ──
(() => {
  const Hd = X.handel, svg = $('ha'), J = Object.keys(Hd.jahre), k = Hd.kanten;
  const alle = J.flatMap(j => Hd.jahre[j].mitte.filter(v => v != null));
  const A = achsen(svg, {xT: [0, 80], xTicks: [0, 20, 40, 60, 80], yT: nice(Math.min(...alle), Math.max(...alle)), yFmt: v => fmt(v, 0), xLbl: 'Wind + Sonne in GW', yLbl: 'Stromhandel in GW (+ Import, − Export)', m: {l: 40, r: 50, t: 24, b: 38}});
  $('ha-leg').innerHTML = J.map(j => `<span><i class="linie" style="background:${jahrFarbe(+j, J.map(Number))}"></i>${j}</span>`).join('') + `<span>${ikonSvg('wind', 15)}${ikonSvg('solar', 15)}</span>`;
  const ende = [];
  J.forEach(j => { const r = Hd.jahre[j], f = jahrFarbe(+j, J.map(Number));
    el('path', {d: linie(r.mitte.map((v, i) => [A.x(k[i] + 2.5), v == null ? null : A.y(v)])), fill: 'none', stroke: f, 'stroke-width': 2.5}, svg);
    r.mitte.forEach((v, i) => { if (v == null) return; const c = el('circle', {cx: A.x(k[i] + 2.5), cy: A.y(v), r: 4, fill: f, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg); hover(c, () => `<b>${j}</b>, ${k[i]}–${k[i + 1]} GW Wind + Sonne<br>Handel im Mittel ${v > 0 ? '+' : ''}${fmt(v, 1)} GW`); });
    const li = r.mitte.length - 1 - [...r.mitte].reverse().findIndex(v => v != null); ende.push([j, A.x(k[li] + 2.5) + 6, A.y(r.mitte[li]) + 4]); });
  ende.sort((a, b) => a[2] - b[2]).forEach((e, i, arr) => { if (i && e[2] - arr[i - 1][2] < 13) e[2] = arr[i - 1][2] + 13; el('text', {x: e[1], y: e[2], class: 'lbl-b'}, svg).textContent = e[0]; });
  const l = Hd.jahre[LZ];
  $('ha-befund').innerHTML = `${LZ}: Bei wenig Wind und Sonne importiert Deutschland im Mittel <b>${fmt(l.mitte.find(v => v != null), 0)} GW</b>, bei sehr viel exportiert es bis zu <b>${fmt(-Math.min(...l.mitte.filter(v => v != null)), 0)} GW</b>. Je 10 GW mehr Wind und Sonne verschiebt sich der Handel um rund ${fmt(-l.b * 10, 1)} GW Richtung Export. Die ganze Kurve ist seit 2015 nach oben gewandert: mehr Import bei gleichem Wetter.`;
})();

// ── 61) Negative Preise ──
(() => {
  const N = X.negativ, svg = $('ng'), J = Object.keys(N.jahre), k = N.kanten; let jahr = String(LZ);
  const zeichne = () => { svg.innerHTML = ''; const r = N.jahre[jahr];
    const A = achsen(svg, {xT: [0, 130], xTicks: [0, 25, 50, 75, 100, 125], yT: [0, 25, 50, 75, 100], xFmt: v => `${v} %`, yFmt: v => `${v} %`, xLbl: 'Wind + Sonne in % des Verbrauchs', yLbl: 'Anteil der Stunden mit negativem Preis', m: {l: 44, r: 14, t: 24, b: 38}});
    for (const [n, f] of [['werktag', '--s1'], ['frei', '--s2']]) { el('path', {d: linie(r[n].map((v, i) => [A.x(k[i] + 5), v == null ? null : A.y(v)])), fill: 'none', stroke: `var(${f})`, 'stroke-width': 2.5}, svg);
      r[n].forEach((v, i) => { if (v == null) return; const c = el('circle', {cx: A.x(k[i] + 5), cy: A.y(v), r: 4, fill: `var(${f})`, stroke: 'var(--surface)', 'stroke-width': 1.5}, svg); hover(c, () => `<b>${n === 'frei' ? 'Wochenende/Feiertag' : 'Werktag'} ${jahr}</b><br>${k[i]}–${k[i + 1]} % Wind + Sonne<br>${fmt(v, 0)} % der Stunden negativ`); }); }
    const i8 = k.indexOf(80), w = r.werktag[i8], f = r.frei[i8];
    $('ng-befund').innerHTML = `${jahr}: Decken Wind und Sonne 80–90 % des Verbrauchs, ist der Preis an <b>Werktagen in ${fmt(w, 0)} %</b> dieser Stunden negativ, an <b>Wochenenden und Feiertagen in ${fmt(f, 0)} %</b>. Ab etwa 100 % ist er fast immer negativ – dann muss Strom exportiert oder gespeichert werden.`; };
  segment('ng-jahr', J.map(j => [j, j + (j > LZ ? ' bisher' : '')]), jahr, kk => { jahr = kk; zeichne(); }); zeichne();
})();

// ── 62) Atomausstieg ──
(() => {
  const At = X.atom, s1 = $('at1'), M = At.monate;
  const A = achsen(s1, {xT: [0, M.length - 1], xTicks: M.map((m, i) => m.endsWith('-01') ? i : null).filter(i => i != null), xFmt: i => M[i].slice(0, 4), yT: nice(Math.min(...At.imp), Math.max(...At.imp)), yFmt: v => fmt(v, 0), yLbl: 'Stromhandel, GW im Monatsmittel (+ Import)', m: {l: 40, r: 10, t: 24, b: 30}});
  const ia = M.indexOf('2023-04');
  el('rect', {x: A.x(ia), y: A.m.t, width: A.W - A.m.r - A.x(ia), height: A.H - A.m.t - A.m.b, fill: 'var(--q-kern)', 'fill-opacity': .07}, s1);
  el('line', {x1: A.x(ia), x2: A.x(ia), y1: A.m.t, y2: A.H - A.m.b, stroke: 'var(--q-kern)', 'stroke-width': 2, 'stroke-dasharray': '5 4'}, s1);
  const g = el('g', {transform: `translate(${A.x(ia) + 6},${A.m.t + 2})`}, s1); g.innerHTML = ikonSvg('kern', 18, {marker: true}); el('text', {x: A.x(ia) + 30, y: A.m.t + 16, class: 'lbl-b'}, s1).textContent = 'letzte Kernkraftwerke vom Netz';
  const bw = (A.x(1) - A.x(0)) * .75;
  M.forEach((m, i) => { const v = At.imp[i]; const r = el('rect', {x: A.x(i) - bw / 2, y: A.y(Math.max(0, v)), width: bw, height: Math.abs(A.y(0) - A.y(v)), rx: 1.5, fill: v > 0 ? 'var(--s1)' : 'var(--s2)'}, s1); hover(r, () => `<b>${MONATE[+m.slice(5) - 1]} ${m.slice(0, 4)}</b><br>${v > 0 ? 'Import' : 'Export'} ${fmt(Math.abs(v), 1)} GW im Mittel`); });
  const s2 = $('at2'), B = achsen(s2, {xT: [-0.5, 1.5], xTicks: [], yT: nice(Math.min(At.roh_vor, 0, At.effekt) - .5, Math.max(At.roh_nach, At.effekt) + .5), yFmt: v => fmt(v, 0), yLbl: 'GW (+ Import)', m: {l: 36, r: 10, t: 24, b: 50}});
  [['vorher', At.roh_vor, '--s2', 0], ['nachher', At.roh_nach, '--s1', 1]].forEach(([n, v, f, i]) => { el('rect', {x: B.x(i) - 40, y: B.y(Math.max(0, v)), width: 80, height: Math.abs(B.y(0) - B.y(v)), rx: 5, fill: `var(${f})`}, s2);
    el('text', {x: B.x(i), y: v > 0 ? B.y(v) - 6 : B.y(v) + 16, 'text-anchor': 'middle', class: 'lbl-b'}, s2).textContent = `${v > 0 ? '+' : '−'}${fmt(Math.abs(v), 1)} GW`;
    el('text', {x: B.x(i), y: B.H - B.m.b + 18, 'text-anchor': 'middle', class: 'lbl'}, s2).textContent = n === 'vorher' ? 'Jahr davor' : 'Jahr danach'; });
  el('line', {x1: B.x(0) + 40, x2: B.x(1) - 40, y1: B.y(At.roh_vor), y2: B.y(At.roh_vor), stroke: 'var(--text3)', 'stroke-dasharray': '3 3'}, s2);
  el('text', {x: B.x(.5), y: B.H - 8, 'text-anchor': 'middle', class: 'lbl'}, s2).textContent = `bereinigt: +${fmt(At.effekt, 1)} GW (± ${fmt(1.96 * At.se, 1)})`;
  $('at-befund').innerHTML = `Im Jahr vor dem Atomausstieg exportierte Deutschland im Mittel <b>${fmt(-At.roh_vor, 1)} GW</b>, im Jahr danach importierte es <b>${fmt(At.roh_nach, 1)} GW</b>. Bereinigt um Wetter, Jahreszeit, Verbrauch und Gaspreis bleibt ein Sprung von <b>${fmt(At.effekt, 1)} GW</b> – etwa die Leistung der drei zuletzt abgeschalteten Kraftwerke (rund 4 GW). Rechnerisch wurde der Atomstrom also fast vollständig durch Importe ersetzt – ob das am Ausstieg liegt oder an günstigerem Strom nebenan, kann das Modell nicht trennen.`;
})();

// ── 63) E-Autos ──
(() => {
  const M = X.ev, K = koefPlot($('ev'), M, '← weniger E-Autos', 'mehr E-Autos →');
  const s = K.filter(k => k.lo > 0 || k.hi < 0);
  $('ev-befund').innerHTML = `${ikonSvg('lade', 18, {marker: true})} Am stärksten hängt der E-Auto-Anteil mit <b>${K[0].name}</b> zusammen, danach mit ${K[1].name} und ${K[2].name}. ${K.filter(k => !(k.lo > 0 || k.hi < 0)).length ? `Keinen klaren Zusammenhang gibt es mit <b>${K.filter(k => !(k.lo > 0 || k.hi < 0)).map(k => k.name).join(', ')}</b>. ` : ''}Zusammen erklären die Größen <b>${fmt(M.r2 * 100, 0)} %</b> der Unterschiede zwischen den Kreisen.`;
  $('ev-wie').textContent = `Mehrfache Regression über ${M.n} Kreise, alle Größen standardisiert (Effekt in Standardabweichungen). Ziel: Anteil reiner E-Autos am Pkw-Bestand (Kraftfahrt-Bundesamt). Ladepunkte können Ursache und Folge sein – wo viele E-Autos fahren, werden mehr Ladesäulen gebaut.`;
})();

// ── 64) Balkonkraftwerke ──
(() => {
  const B = X.balkon, svg = $('bk');
  streu(svg, B.punkte, {xLbl: 'Anteil Mieterhaushalte in %', yLbl: 'Balkonkraftwerke je 1.000 Einw.', m: B.m, c: B.c, tip: p => `<b>${p.n}</b><br>${fmt(p.x, 0)} % Mieter · ${fmt(p.y, 1)} Balkonkraftwerke je 1.000 Einw.`});
  $('bk-befund').innerHTML = `${ikonSvg('solar', 18, {marker: true})} Anders als oft gedacht: Je mehr Menschen zur Miete wohnen, desto <b>weniger</b> Balkonkraftwerke gibt es (r = ${fmt(B.r, 2)}). Je 10 Prozentpunkte mehr Mieter sind es rund ${fmt(-B.m * 10, 1)} weniger je 1.000 Einwohner. Wer ein eigenes Haus hat, hat schlicht mehr Platz und muss niemanden fragen.`;
  $('bk-wie').textContent = `${B.punkte.length} Kreise, für die das Marktstammdatenregister schon gezählt ist (die übrigen folgen im rollierenden Abruf). Mieteranteil = 100 % minus Eigentümerquote (Zensus 2022). Zusammenhang, keine Ursache: Mieter dürfen seit 2024 Balkonkraftwerke verlangen – der Effekt könnte sich verschieben.`;
})();

// ── 65) Speicherquote ──
(() => {
  const Q = X.speicher, svg = $('sq');
  streu(svg, Q.punkte, {xLbl: 'Einkommen je Einwohner und Monat (€)', yLbl: 'Batteriespeicher je 100 Solaranlagen', m: Q.m, c: Q.c, xmin: Math.min(...Q.punkte.map(p => p.x)) - 50, tip: p => `<b>${p.n}</b><br>${fmt(p.y, 0)} Speicher je 100 Solaranlagen<br>Einkommen ${fmt(p.x, 0)} €`});
  const s = [...Q.punkte].sort((a, b) => b.y - a.y);
  $('sq-befund').innerHTML = `${ikonSvg('speicher', 18, {marker: true})} Ob zur Solaranlage ein Speicher kommt, hängt <b>kaum vom Einkommen</b> ab (r = ${fmt(Q.r, 2)}). Die höchste Quote hat <b>${s[0].n}</b> mit ${fmt(s[0].y, 0)} Speichern je 100 Anlagen, die niedrigste ${s.at(-1).n} (${fmt(s.at(-1).y, 0)}). Was die Unterschiede erklärt, wäre eine eigene Analyse wert – Kandidaten sind das Alter der Anlagen und Förderprogramme der Länder.`;
})();

// ── 66) Wetterjahre ──
(() => {
  const Wj = X.wetterjahr, svg = $('wj'); let art = 'wind';
  const zeichne = () => { svg.innerHTML = ''; const r = Wj[art], J = Object.keys(r).filter(j => r[j]), m = J.reduce((a, j) => a + r[j], 0) / J.length, abw = J.map(j => (r[j] / m - 1) * 100);
    const A = achsen(svg, {xT: [-0.5, J.length - .5], xTicks: J.map((_, i) => i), xFmt: i => `'${J[i].slice(2)}`, yT: nice(Math.min(...abw), Math.max(...abw)), yFmt: v => `${v > 0 ? '+' : ''}${fmt(v, 0)} %`, m: {l: 46, r: 10, t: 16, b: 30}});
    const bw = (A.x(1) - A.x(0)) * .62;
    J.forEach((j, i) => { const v = abw[i]; const rr = el('rect', {x: A.x(i) - bw / 2, y: A.y(Math.max(0, v)), width: bw, height: Math.abs(A.y(0) - A.y(v)), rx: 3, fill: v >= 0 ? 'var(--div-pos)' : 'var(--div-neg)'}, svg);
      hover(rr, () => `<b>${j}</b><br>${fmt(r[j], 0)} Volllaststunden<br>${v > 0 ? '+' : ''}${fmt(v, 1)} % zum Mittel`); });
    const s = J.map((j, i) => [j, abw[i]]).sort((a, b) => a[1] - b[1]);
    $('wj-befund').innerHTML = `${ikonSvg(art, 18, {marker: true})} ${art === 'wind' ? 'Wind an Land' : 'Sonne'}: Das schwächste Jahr war <b>${s[0][0]}</b> (${fmt(s[0][1], 0)} %), das stärkste <b>${s.at(-1)[0]}</b> (+${fmt(s.at(-1)[1], 0)} %). ${LZ}: ${fmt(abw[J.indexOf(String(LZ))], 0)} %. Solche Schwankungen erklären oft mehr als der Ausbau, warum ein Jahr mehr oder weniger Ökostrom bringt.`; };
  segment('wj-art', [['wind', 'Wind an Land'], ['solar', 'Sonne']], art, k => { art = k; zeichne(); }); zeichne();
})();
</script>
</body>
</html>
