<script>
// ══ Werkzeugleiste und Quellenangabe für jede Grafik (wie in Energie Analytics) ══
(() => {
const META = __META__, SEITE = __SEITE__, ABRUF = __ABRUF__;
const datum = s => { const d = new Date(s); return isNaN(d) ? s : d.toLocaleDateString('de-DE', {day: '2-digit', month: '2-digit', year: 'numeric'}); };
const esc = s => String(s).replace(/[&<>"]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]));
const txt = h => { const d = document.createElement('div'); d.innerHTML = h; return d.textContent.replace(/\s+/g, ' ').trim(); };
const ESTAT = c => `https://ec.europa.eu/eurostat/databrowser/view/${c}/default/table?lang=de`;
const toast = t => { let e = document.getElementById('wz-toast'); if (!e) { e = document.createElement('div'); e.id = 'wz-toast'; document.body.appendChild(e); } e.textContent = t; e.classList.add('an'); clearTimeout(e._t); e._t = setTimeout(() => e.classList.remove('an'), 2200); };
const kopiere = (t, ok) => (navigator.clipboard ? navigator.clipboard.writeText(t) : Promise.reject()).then(() => toast(ok), () => { prompt('Zum Kopieren:', t); });
const herunter = (blob, name) => { const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = name; document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 500); };
const slug = s => s.toLowerCase().replace(/ä/g, 'ae').replace(/ö/g, 'oe').replace(/ü/g, 'ue').replace(/ß/g, 'ss').replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 60);

// ── Gemerkt: dieselbe Liste wie Analytics und Dashboard ──
const gem = () => { try { return JSON.parse(localStorage.getItem('analytics-gemerkt') || '[]'); } catch (e) { return []; } };
const istGemerkt = id => gem().includes(id);
function merken(id, info) { try { let g = gem(); const inf = JSON.parse(localStorage.getItem('analytics-gemerkt-info') || '{}');
  if (g.includes(id)) { g = g.filter(x => x !== id); delete inf[id]; } else { g.push(id); inf[id] = info; }
  localStorage.setItem('analytics-gemerkt', JSON.stringify(g)); localStorage.setItem('analytics-gemerkt-info', JSON.stringify(inf)); return g.includes(id); } catch (e) { return false; } }

// ── Werte einer Grafik einsammeln: jede Stelle mit Hinweis beim Darüberfahren einmal abfragen ──
function sammeln(card, schnell) { const html = new Set(); window.__sammle = h => { if (h) html.add(String(h)); };
  const eintr = window.__hv.filter(([e, t]) => /^(mousemove|pointermove|mouseenter|pointerenter|mouseover)$/.test(t) && e.isConnected && card.contains(e) && !e.closest('.wz,.qbox,.wz-tab'));
  card.querySelectorAll('canvas, svg, div').forEach(e => { if (e.onmousemove) eintr.push([e, 'mousemove', e.onmousemove]); if (e.onpointermove) eintr.push([e, 'pointermove', e.onpointermove]); });
  let n = 0; const max = schnell ? 3000 : 25000, infos = [...card.querySelectorAll('[id$="-info"]')]; infos.forEach(f => { f._vorher = f.innerHTML; f._alt = f.innerHTML; });
  const rufe = (e, fn, r, x, y) => { if (++n > max) return; const ev = {clientX: x, clientY: y, pageX: x + scrollX, pageY: y + scrollY, offsetX: x - r.left, offsetY: y - r.top, target: e, currentTarget: e, buttons: 0, pointerType: 'mouse', preventDefault() {}, stopPropagation() {}};
    try { fn.call(e, ev); } catch (err) {} infos.forEach(f => { const h = f.innerHTML; if (h && h !== f._alt) { f._alt = h; html.add(h); } }); };
  for (const [e, , fn] of eintr) { const r = e.getBoundingClientRect(); if (!r.width && !r.height) continue;
    if (r.width <= 140) { rufe(e, fn, r, r.left + r.width / 2, r.top + r.height / 2); continue; }
    const nx = schnell ? 60 : Math.min(500, Math.ceil(r.width / 2)), xs = Array.from({length: nx}, (_, i) => r.left + (i + .5) * r.width / nx);
    if (schnell) { xs.forEach(x => rufe(e, fn, r, x, r.top + r.height / 2)); continue; }
    // drei Zeilen; hängt der Hinweis auch von der Höhe ab (Teppich, Karte), dichter abtasten
    const zeile = fy => { const vor = html.size; xs.forEach(x => rufe(e, fn, r, x, r.top + fy * r.height)); return html.size - vor; };
    const a = zeile(.25), b2 = zeile(.5), c = zeile(.75);
    if (b2 + c > a * .5 && r.height > 120) { const ny = Math.min(60, Math.floor(r.height / 4)), nx2 = Math.min(400, Math.ceil(r.width / 2));
      for (let j = 0; j < ny; j++) for (let i = 0; i < nx2; i++) rufe(e, fn, r, r.left + (i + .5) * r.width / nx2, r.top + (j + .5) * r.height / ny); } }
  window.__sammle = null; infos.forEach(f => { f.innerHTML = f._vorher; });
  window.__hv.filter(([e, t]) => /^(mouseleave|pointerleave|mouseout)$/.test(t) && e.isConnected && card.contains(e)).forEach(([e, , fn]) => { try { fn.call(e, {target: e, currentTarget: e}); } catch (err) {} });
  const tip = document.getElementById('tip'); if (tip) tip.style.display = 'none';
  // Hinweistext → Zeile: fett = Bezeichnung, „Name: Wert“ = Spalte
  const spalten = ['Bezeichnung'], zeilen = [], gesehen = new Set();
  const norm = h => h.replace(/<\/t[dh]>\s*<t[dh][^>]*>/gi, ': ').replace(/<\/dt>\s*<dd[^>]*>/gi, ': ').replace(/<\/(tr|dd|div|p|li)>/gi, '<br>').replace(/<(table|tbody|thead|tr|td|th|dl|dt|div|p|ul|li)[^>]*>/gi, '').replace(/<b\s[^>]*>/gi, '<b>').replace(/<strong[^>]*>/gi, '<b>').replace(/<\/strong>/gi, '</b>');
  for (const h0 of html) { const h = norm(h0), teile = h.split(/<br\s*\/?>/i), z = {}; let rest = teile;
    const m = teile[0].match(/^\s*<b>(.*?)<\/b>(.*)$/is); if (m) { z.Bezeichnung = txt(m[1]); rest = [m[2], ...teile.slice(1)]; }
    let k = 1; rest.map(txt).filter(Boolean).forEach(t => { const kv = t.match(/^([^:]{1,48}):\s+(.+)$/); const sp = kv ? kv[1] : (z.Bezeichnung ? 'Angabe ' + k++ : (k++, 'Bezeichnung')); const v = kv ? kv[2] : t;
      if (z[sp] != null && sp !== 'Bezeichnung') z[sp] += ' · ' + v; else z[sp] = z[sp] ? z[sp] + ' · ' + v : v; if (!spalten.includes(sp)) spalten.push(sp); });
    if (!z.Bezeichnung) { const ks = Object.keys(z); if (ks.length === 1 && ks[0] !== 'Angabe 1') { z.Bezeichnung = ks[0]; z.Wert = z[ks[0]]; delete z[ks[0]]; if (!spalten.includes('Wert')) spalten.push('Wert'); } }
    const key = JSON.stringify(z); if (!gesehen.has(key)) { gesehen.add(key); zeilen.push(z); } }
  const sp = spalten.filter(s => zeilen.some(z => z[s] != null && z[s] !== ''));
  return {spalten: sp, zeilen: zeilen.map(z => sp.map(s => z[s] ?? ''))}; }
const zeitraum = (t, card) => { const J = s => { const j = new Set(); (String(s).match(/(?<!(?:ab|vor|seit|nach|bis|Basis|Index|Basisjahr)\s)\b(19[6-9]\d|20[0-4]\d)\b(?!\s*=)/g) || []).forEach(x => j.add(+x)); return j; };
  let j = new Set(); t.spalten.concat(...t.zeilen).forEach(v => J(v).forEach(x => j.add(x)));
  // keine Jahre in den Werten: Achsen- und Feldbeschriftungen der Grafik und der Titel
  if (!j.size && card) { [...card.querySelectorAll('svg text')].filter(e => !e.closest('.wz,.qbox,.leg')).forEach(e => J(e.textContent).forEach(x => j.add(x))); J((card.querySelector('h2') || {}).textContent || '').forEach(x => j.add(x)); }
  const a = [...j].filter(x => x <= new Date().getFullYear() + 1).sort((x, y) => x - y); if (!a.length) return '';
  return a.length === 1 ? `Datenjahr <b>${a[0]}</b>` : `Zeitraum in der Grafik <b>${a[0]}–${a.at(-1)}</b>`; };

// ── Export als Bild: Titel, Kernaussage, Legende, Grafik, Quellen ──
const STILE = ['fill', 'stroke', 'stroke-width', 'stroke-dasharray', 'stroke-linecap', 'stroke-linejoin', 'opacity', 'fill-opacity', 'stroke-opacity', 'font-size', 'font-weight', 'font-family', 'font-style', 'text-anchor', 'dominant-baseline', 'letter-spacing', 'paint-order', 'visibility', 'display'];
function inline(svg) { const k = svg.cloneNode(true), a = [svg, ...svg.querySelectorAll('*')], b = [k, ...k.querySelectorAll('*')];
  a.forEach((e, i) => { const cs = getComputedStyle(e); b[i].setAttribute('style', STILE.map(p => `${p}:${cs.getPropertyValue(p)}`).join(';')); });
  k.querySelectorAll('[style*="display:none"]').forEach(e => e.remove()); return k; }
function umbruch(t, max) { const w = t.split(' '), z = ['']; w.forEach(x => { if ((z.at(-1) + ' ' + x).length > max && z.at(-1)) z.push(x); else z[z.length - 1] = (z.at(-1) + ' ' + x).trim(); }); return z.filter(Boolean); }
function exportSvg(card, info) { const W = 1200, P = 36, ff = "'Source Sans 3',system-ui,sans-serif"; let y = P, body = '';
  const T = (s, size, gew, farbe, max) => { umbruch(s, max).forEach(z => { y += size * 1.3; body += `<text x="${P}" y="${y}" style="font:${gew} ${size}px ${ff};fill:${farbe}">${esc(z)}</text>`; }); };
  T(info.titel, 26, 700, '#111', 80); y += 6; const bef = card.querySelector('.befund'); if (bef && bef.textContent.trim()) { T(txt(bef.innerHTML), 16, 400, '#333', 130); y += 6; }
  const leg = [...card.querySelectorAll('.leg span, .leg button')].filter(s => s.offsetParent).map(s => { const i = s.querySelector('i'); return [i ? getComputedStyle(i).backgroundColor : 'transparent', s.textContent.trim()]; }).filter(x => x[1]);
  if (leg.length) { let x = P; y += 20; leg.forEach(([f, n]) => { const w = 22 + n.length * 7.4; if (x + w > W - P) { x = P; y += 22; } body += `<rect x="${x}" y="${y - 11}" width="12" height="12" rx="2" fill="${f}"/><text x="${x + 18}" y="${y}" style="font:400 13px ${ff};fill:#444">${esc(n)}</text>`; x += w + 14; }); y += 10; }
  const grafiken = [...card.querySelectorAll('svg, canvas')].filter(e => !e.closest('.wz,.qbox,.leg,.ctl,button,.wz-tab') && e.getBoundingClientRect().width > 120 && !(e.tagName === 'svg' && e.parentElement.closest('svg')));
  grafiken.forEach(g => { const r = g.getBoundingClientRect(), w = Math.min(W - 2 * P, Math.max(r.width * 1.25, 640)), h = r.height * w / r.width, gx = P + (W - 2 * P - w) / 2; y += 12;
    if (g.tagName === 'svg') { const k = inline(g); k.setAttribute('x', gx); k.setAttribute('y', y); k.setAttribute('width', w); k.setAttribute('height', h); if (!k.getAttribute('viewBox')) k.setAttribute('viewBox', `0 0 ${r.width} ${r.height}`); body += new XMLSerializer().serializeToString(k); }
    else { try { body += `<image x="${gx}" y="${y}" width="${w}" height="${h}" href="${g.toDataURL('image/png')}"/>`; } catch (e) {} }
    y += h; });
  y += 18; body += `<line x1="${P}" x2="${W - P}" y1="${y}" y2="${y}" stroke="#ddd"/>`; y += 4;
  T('Quellen: ' + info.quellenKurz, 13, 400, '#555', 165); T(info.zeile2, 13, 400, '#555', 165); T('Energie Analytics · ' + location.href.split('#')[0] + '#' + card.id, 12, 400, '#888', 170);
  y += P - 10; return {text: `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${y}" viewBox="0 0 ${W} ${y}"><rect width="100%" height="100%" fill="#fff"/>${body}</svg>`, W, H: y}; }
function alsBild(e, name) { const img = new Image(); img.onload = () => { const c = document.createElement('canvas'), s = 2; c.width = e.W * s; c.height = e.H * s; const x = c.getContext('2d'); x.scale(s, s); x.drawImage(img, 0, 0); c.toBlob(b => herunter(b, name + '.png'), 'image/png'); };
  img.onerror = () => toast('Bild konnte nicht erzeugt werden'); img.src = 'data:image/svg+xml;charset=utf-8,' + encodeURIComponent(e.text); }

// ── Jede Grafik ausstatten ──
document.querySelectorAll('main section.card[id^="k"]').forEach(card => {
  const nr = +card.id.slice(1), m = META[nr]; if (!m) return;
  const titel = txt((card.querySelector('h2') || {}).innerHTML || '').replace(/^\d+\s*/, ''), takt = (card.querySelector('.takt') || {}).textContent || '';
  const quellenKurz = m.map(([h, t, , , codes]) => `${h}: ${t}${codes.length ? ' (' + codes.join(', ') + ')' : ''}`).join('; ');
  const zeile2 = () => [`Datenabruf ${datum(ABRUF)}`, card._zr ? card._zr.replace(/<\/?b>/g, '') : '', ...m.map(q => q[5]).filter(Boolean), `Lizenzen: ${[...new Set(m.map(q => q[3]))].join(', ')}`].filter(Boolean).join(' · ');
  const id = 'k' + nr, url = () => location.href.split('#')[0] + '#' + id;
  const info = () => ({titel, frage: txt((card.querySelector('.befund') || {}).innerHTML || '').slice(0, 140), url: 'grafiken/' + SEITE + '#' + id, grafik: true});
  // Leiste
  const wz = document.createElement('div'); wz.className = 'wz';
  wz.innerHTML = `<button data-a="merken" class="stern${istGemerkt(id) ? ' an' : ''}" title="Merken – erscheint in Analytics und im Dashboard unter Favoriten">${istGemerkt(id) ? '★' : '☆'} <span>Merken</span></button><button data-a="tabelle">Tabelle</button><span class="wz-dl"><button data-a="dl">Download ▾</button><span class="wz-menu"><button data-a="png">Bild (PNG)</button><button data-a="svg">Vektorgrafik (SVG)</button><button data-a="csv">Daten (CSV)</button></span></span><button data-a="teilen">Teilen</button><button data-a="zitieren">Zitieren</button>`;
  const h2 = card.querySelector('h2'); (h2 || card.firstChild).after(wz);
  // Tabelle (wird beim Öffnen aus der aktuellen Ansicht erzeugt)
  const tab = document.createElement('div'); tab.className = 'wz-tab';
  const wie = card.querySelector('.wie'); if (wie) wie.before(tab); else card.appendChild(tab);
  // Quellenblock
  const q = document.createElement('div'); q.className = 'qbox';
  const qListe = m.map(([h, t, u, l, codes, st]) => `<li><b>${esc(h)}</b>: <a href="${esc(u)}" target="_blank" rel="noopener">${esc(t)}</a>${codes.length ? `, Datensatz ${codes.map(c => `<a href="${ESTAT(c)}" target="_blank" rel="noopener"><code>${c}</code></a>`).join(', ')}` : ''}${st ? ` · ${esc(st)}` : ''} · Lizenz ${esc(l)}</li>`).join('');
  const qMeta = () => `<span>Datenabruf <b>${datum(ABRUF)}</b></span>${card._zr ? `<span>${card._zr}</span>` : ''}${takt ? `<span>Die Quelle erscheint ${esc(takt)}</span>` : ''}<span>Grafik Nr. ${nr}</span>`;
  q.innerHTML = `<div class="qt">Quellen</div><ol>${qListe}</ol><div class="qm">${qMeta()}</div>`; card.appendChild(q);
  const zr = () => { if (card._zr == null) { card._zr = zeitraum(sammeln(card, true), card); q.querySelector('.qm').innerHTML = qMeta(); } };
  card._zr = null; (window.requestIdleCallback || setTimeout)(() => { try { zr(); } catch (e) { card._zr = ''; } }, {timeout: 4000});
  // Umschalten in der Grafik (Auswahl, Regler) kann den gezeigten Zeitraum ändern
  let neuZr; const nachZr = () => { clearTimeout(neuZr); neuZr = setTimeout(() => { card._zr = null; try { zr(); } catch (e) { card._zr = ''; } }, 250); };
  card.addEventListener('click', e => { if (e.target.closest('.seg,.ctl,button') && !e.target.closest('.wz,.qbox,.wz-tab')) nachZr(); });
  card.addEventListener('change', e => { if (!e.target.closest('.wz,.qbox,.wz-tab')) nachZr(); });
  const zitat = () => { zr(); return `Energie Analytics (${new Date(ABRUF).getFullYear()}): „${titel}“ (Grafik Nr. ${nr}). Daten: ${quellenKurz}. ${zeile2()}. ${url()} (aufgerufen am ${datum(new Date())}).`; };
  const tabelle = () => { const t = sammeln(card); card._zr = zeitraum(t, card); q.querySelector('.qm').innerHTML = qMeta();
    if (!t.zeilen.length) { tab.innerHTML = '<p class="wz-hinweis">Für diese Grafik gibt es keine Werte als Tabelle – sie ist ein Rechner oder eine Skizze ohne Einzelwerte.</p>'; return t; }
    tab.innerHTML = `<div class="wz-scroll"><table><thead><tr>${t.spalten.map(s => `<th>${esc(s)}</th>`).join('')}</tr></thead><tbody>${t.zeilen.slice(0, 500).map(z => `<tr>${z.map(v => `<td>${esc(v)}</td>`).join('')}</tr>`).join('')}</tbody></table></div><p class="wz-hinweis">${t.zeilen.length} Zeilen${t.zeilen.length > 500 ? ', die ersten 500 hier, alle im CSV-Download' : ''}. Werte wie in der Grafik angezeigt (gerundet), für die gerade eingestellte Ansicht.</p>`; return t; };
  card.addEventListener('click', ev => { if (tab.classList.contains('an') && ev.target.closest('.ctl, .seg, button, select, input') && !ev.target.closest('.wz,.wz-tab,.qbox')) setTimeout(tabelle, 80); });
  card.addEventListener('change', ev => { if (tab.classList.contains('an') && !ev.target.closest('.wz')) setTimeout(tabelle, 80); });
  wz.addEventListener('click', ev => { const b = ev.target.closest('button'); if (!b) return; const a = b.dataset.a, menu = wz.querySelector('.wz-menu');
    if (a === 'merken') { const an = merken(id, info()); b.classList.toggle('an', an); b.innerHTML = `${an ? '★' : '☆'} <span>Merken</span>`; toast(an ? 'Gemerkt – steht jetzt in Analytics und im Dashboard unter Favoriten' : 'Nicht mehr gemerkt'); }
    if (a === 'tabelle') { tab.classList.toggle('an'); b.classList.toggle('an', tab.classList.contains('an')); if (tab.classList.contains('an')) tabelle(); }
    if (a === 'dl') { ev.stopPropagation(); menu.classList.toggle('an'); }
    if (a === 'png' || a === 'svg') { menu.classList.remove('an'); zr(); const e = exportSvg(card, {titel, quellenKurz, zeile2: zeile2()}); if (a === 'png') alsBild(e, slug(titel)); else herunter(new Blob([e.text], {type: 'image/svg+xml'}), slug(titel) + '.svg'); }
    if (a === 'csv') { menu.classList.remove('an'); const t = sammeln(card); card._zr = zeitraum(t, card); if (!t.zeilen.length) return toast('Diese Grafik hat keine Einzelwerte zum Herunterladen');
      const c = v => /[;"\n]/.test(v) ? `"${String(v).replace(/"/g, '""')}"` : v;
      const kopf = [`# ${titel}`, `# Quellen: ${quellenKurz}`, `# ${zeile2()}`, `# Werte wie in der Grafik angezeigt (gerundet). ${url()}`];
      herunter(new Blob(['﻿' + kopf.join('\n') + '\n' + [t.spalten, ...t.zeilen].map(z => z.map(c).join(';')).join('\n')], {type: 'text/csv;charset=utf-8'}), slug(titel) + '.csv'); }
    if (a === 'teilen') kopiere(url(), 'Link kopiert');
    if (a === 'zitieren') kopiere(zitat(), 'Quellenangabe kopiert'); });
});
document.addEventListener('click', () => document.querySelectorAll('.wz-menu.an').forEach(m => m.classList.remove('an')));
})();
</script>
