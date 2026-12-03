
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

