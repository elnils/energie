// ═════════ Zeitraum für alle Grafiken mit Zeitachse (wie im Dashboard) ═════════
const ZEIT_OPT = [['std', 'Standard'], ['7d', 'Woche', 7], ['30d', 'Monat', 30], ['90d', '3 Mon.', 90], ['ytd', 'Jahr bisher'], ['1y', '1 J.', 365], ['2y', '2 J.', 730], ['5y', '5 J.', 1826], ['max', 'Gesamt']];
const ZEIT = {k: (() => { try { const v = localStorage.getItem('analytics-zeitraum'); return ZEIT_OPT.some(o => o[0] === v) ? v : 'std'; } catch (e) { return 'std'; } })(),
  ab() { const o = ZEIT_OPT.find(o => o[0] === this.k); if (!o || o[0] === 'std') return null; if (o[0] === 'max') return Date.UTC(1900, 0, 1); if (o[0] === 'ytd') return Date.UTC(new Date().getFullYear(), 0, 1); return Date.now() - o[2] * 864e5; },
  name() { return (ZEIT_OPT.find(o => o[0] === this.k) || [])[1]; }};
// Sicht auf den Zustand einer Grafik: ohne eigenen Ausschnitt gilt der gewählte Zeitraum
const zeitSicht = (st, d) => new Proxy(st, {get: (t, k) => k === 'x0' && t.x0 == null && d.zeitachse && !t.eigen && ZEIT.ab() != null ? ZEIT.ab() : t[k]});
function zeitLeiste(I) { const z = document.createElement('div'); z.className = 'zeitleiste';
  z.innerHTML = `<span class="zl-t">Zeitraum</span><div class="zl-opt" role="group" aria-label="Zeitraum">${ZEIT_OPT.map(([k, n]) => `<button data-zt="${k}" class="${k === ZEIT.k ? 'an' : ''}">${n}</button>`).join('')}</div><span class="zl-h">gilt für alle Grafiken mit Zeitachse</span>`;
  z.querySelectorAll('[data-zt]').forEach(b => b.onclick = () => { ZEIT.k = b.dataset.zt; try { localStorage.setItem('analytics-zeitraum', ZEIT.k); } catch (e) {}
    z.querySelectorAll('[data-zt]').forEach(x => x.classList.toggle('an', x === b));
    Object.entries(ZUSTAND).forEach(([id, st]) => { if (S[id] && S[id].zeitachse) { st.x0 = st.x1 = null; st.eigen = false; } });
    document.querySelectorAll('.sek').forEach(s => s._zeichne && s._zeichne()); });
  I.appendChild(z); zeitOben(); }
const zeitOben = () => { const z = document.querySelector('.zeitleiste'), t = document.querySelector('.tabs'), k = document.querySelector('.kopf'); if (!z) return;
  const fest = e => e && /sticky|fixed/.test(getComputedStyle(e).position); z.style.top = (fest(t) ? (parseFloat(getComputedStyle(t).top) || 0) + t.offsetHeight : fest(k) ? k.offsetHeight : 0) + 'px'; };
addEventListener('resize', zeitOben);
// Zeitachse: Anfang nicht vor den Daten, und mindestens drei Werte zeigen (z. B. Monatswerte bei „Woche“)
function zeitKlemme(o) { let lo = Infinity, hi = -Infinity; const xs = [];
  o.serien.forEach(s => s.pts.forEach(p => { if (p[1] == null) return; xs.push(p[0]); if (p[0] < lo) lo = p[0]; if (p[0] > hi) hi = p[0]; }));
  if (!xs.length || lo < 1e11) return; if (o.x0 < lo) o.x0 = lo;
  if (xs.filter(v => v >= o.x0 && v <= o.x1).length < 3) { const u = [...new Set(xs)].sort((a, b) => a - b); o.x0 = Math.min(o.x0, u[Math.max(0, u.length - 3)]); if (o.x1 < hi && o.x1 < o.x0) o.x1 = hi; }
  // Beschriftung: sind zu wenige eigene Marken im Fenster, passende Marken für die Spanne erzeugen
  if ((o.xTicks || []).filter(t => t[0] >= o.x0 && t[0] <= o.x1).length >= 3) return;
  const tage = (o.x1 - o.x0) / 864e5, tk = [], d = new Date(o.x0), J = v => String(v).slice(2);
  if (tage <= 45) { d.setUTCHours(0, 0, 0, 0); const n = tage <= 10 ? 1 : 7; for (; d <= o.x1; d.setUTCDate(d.getUTCDate() + n)) tk.push([+d, `${d.getUTCDate()}.${d.getUTCMonth() + 1}.`]); }
  else if (tage <= 900) { d.setUTCDate(1); d.setUTCHours(0, 0, 0, 0); const n = tage <= 400 ? 1 : 3; for (; d <= o.x1; d.setUTCMonth(d.getUTCMonth() + n)) tk.push([+d, d.getUTCMonth() === 0 || !tk.length ? `${MON[d.getUTCMonth()]} ${J(d.getUTCFullYear())}` : MON[d.getUTCMonth()]]); }
  else { for (let y = new Date(o.x0).getUTCFullYear(); y <= new Date(o.x1).getUTCFullYear(); y++) tk.push([Date.UTC(y, 0, 1), String(y)]); }
  o.xTicks = tk; }

