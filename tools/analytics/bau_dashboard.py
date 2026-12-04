"""Baut Energie Analytics für das Dashboard: analytics.html (lädt die Live-Dateien selbst) und data/analytics_basis.json."""
import os, json, re
h = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + ''
lies = lambda f: open(os.path.join(h, f)).read()
def ersetze(s, a, b):
    assert s.count(a) == 1, a[:80]; return s.replace(a, b)
# 1) feste Basis (jährlich): Kreise, EU, Gemeinden, Netz, Kennzahlen
d = json.loads(lies('daten14.json'))
basis = {k: d[k] for k in ('de', 'eu', 'gem', 'laender', 'zahlen', 'netz')}
basis['zahlen'].pop('neuwind', None)
json.dump(basis, open(os.path.join(REPO, 'data', 'analytics_basis.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
# 2) Seite
kopf = lies('teil_kopf.html').replace('<title>Entwürfe Analytics</title>', '<title>Energie Analytics</title>')
kopf = re.sub(r'@media \(prefers-color-scheme:dark\)\{:root:not\(\[data-theme="light"\]\)\{.*?\}\}\n', '', kopf, count=1, flags=re.S)
kopf = re.sub(r':root\[data-theme="dark"\]\{.*?\}\n', '', kopf, count=1, flags=re.S)
assert 'prefers-color-scheme' not in kopf and 'data-theme="dark"' not in kopf
kopf = kopf.replace('<title>', '<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>\n<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600;700&display=swap" rel="stylesheet">\n<title>', 1)
kopf = kopf.replace('<head>', '<head>\n<meta name="robots" content="noai, noimageai">\n<script src="messung.js?v=1" defer></script>\n<meta name="description" content="Energie Analytics: Fragen, Karten und Vergleiche zu Strom, Gas, Netz und Preisen in Deutschland und Europa – mit laufend aktualisierten Daten.">', 1)
body = lies('teil13_body.html')
kopfneu = """<header class="kopf">
  <div class="marke"><a class="mlogo" href="#start"><span class="logo-mark" aria-hidden="true">⚡</span>Energie<span class="logo-sub">Analytics</span></a><button class="app-chev" id="app-chev" aria-label="Zwischen Energie-Dashboard und Energie Analytics wechseln" title="Dashboard / Analytics"><svg viewBox="0 0 24 24"><path d="M6 9l6 6 6-6" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"/></svg></button></div>
  <div class="suche"><svg viewBox="0 0 24 24"><circle cx="10.5" cy="10.5" r="6.5" fill="none" stroke="var(--text3)" stroke-width="2"/><path d="M15.5 15.5L21 21" stroke="var(--text3)" stroke-width="2" stroke-linecap="round"/></svg>
    <input id="q" type="search" placeholder="Grafik, Ort oder Zahl suchen" autocomplete="off" aria-label="Suche"><div class="treffer" id="treffer"></div></div>
  <div class="rechts"><span class="hstand">Stand <b id="stand">…</b></span><a class="hbtn" href="#gemerkt" title="Gemerkte Grafiken">☆<span> Gemerkt</span></a><a class="hbtn" href="index.html" title="Zum Energie-Dashboard">⚡<span> Dashboard</span></a></div>
</header>
<nav class="tabs"><div class="nav1" id="nav1" aria-label="Kategorien"></div><div class="nav2" id="nav2" aria-label="Fragen"></div></nav>
<div class="leiste"><div class="jetzt" id="jetzt"></div></div>
<div class="seite">
  <main id="inhalt"><p class="leer" id="laedt">Daten werden geladen …</p></main>
</div>"""
body = re.sub(r'<div class="seite">.*?<main id="inhalt"></main>\n</div>', lambda m: kopfneu, body, count=1, flags=re.S)
assert 'class="leiste"' in body
body = ersetze(body, '</style>\n<header class="kopf">', lies('teil_dash.css') + '</style>\n<header class="kopf">')
body = ersetze(body, '<div class="modal" id="modal"><button class="zu" id="modal-zu" aria-label="Schließen">✕</button><div id="modal-inhalt"></div></div>',
  '''<div class="app-wahl" id="app-wahl" hidden><div class="app-scrim" data-zu></div><div class="app-panel" role="dialog" aria-label="Seite wählen"><div class="app-kopf"><button class="app-zu" data-zu aria-label="Schließen">×</button></div>
  <a class="app-w" href="index.html"><span class="app-mark">⚡</span><span class="app-t"><b>Energie-Dashboard</b><span>Lage, Preise, Versorgung – laufend aktualisiert</span></span></a>
  <a class="app-w an" href="analytics.html" aria-current="page"><span class="app-mark ana">A</span><span class="app-t"><b>Energie Analytics</b><span>Fragen, Karten, Netz und Vergleiche</span></span><span class="app-ok">✓</span></a></div></div>''')
body = ersetze(body, '.marke b svg{width:24px;height:24px;display:inline}', '''.marke b svg{width:24px;height:24px;display:inline}.mlogo{display:inline-flex;gap:8px;align-items:center;color:var(--text);text-decoration:none}.mlogo em{font-style:normal;font-weight:500;color:var(--text2);margin-left:-2px}
.app-chev{border:0;background:none;color:var(--text2);cursor:pointer;padding:4px;margin-left:2px;display:inline-flex;border-radius:6px}.app-chev:hover{background:var(--bg);color:var(--text)}.app-chev svg{width:18px!important;height:18px!important}
.app-wahl[hidden]{display:none}.app-wahl{position:fixed;inset:0;z-index:300}.app-scrim{position:absolute;inset:0;background:rgba(0,0,0,.4)}
.app-panel{position:absolute;left:0;right:0;bottom:0;max-width:520px;margin:0 auto;background:var(--surface);border-radius:16px 16px 0 0;padding:4px 0 14px;box-shadow:0 -10px 40px rgba(0,0,0,.25)}
@media (min-width:760px){.app-panel{top:84px;bottom:auto;border-radius:14px}}
.app-kopf{display:flex;justify-content:flex-end;padding:2px 8px;border-bottom:1px solid var(--border)}.app-zu{border:0;background:none;font-size:22px;cursor:pointer;color:var(--text2)}
.app-w{display:flex;align-items:center;gap:14px;padding:13px 18px;border-bottom:1px solid var(--border);color:var(--text);text-decoration:none}.app-w.an{background:var(--bg)}
.app-mark{width:42px;height:42px;border-radius:10px;background:#12345c;color:#fff;font-weight:800;display:flex;align-items:center;justify-content:center;flex:none}.app-mark.ana{background:#0f766e}
.app-t{display:flex;flex-direction:column;flex:1}.app-t span{font-size:13px;color:var(--text2)}.app-ok{color:#0f766e;font-weight:700}''')
body = ersetze(body, '<script id="daten" type="application/json">__DATEN__</script>\n', '')
js = lies('teil_js.js').replace("const X = JSON.parse(document.getElementById('daten').textContent);", 'let X = null;').replace("$('stand').textContent = new Date(X.stand).toLocaleDateString('de-DE');", '')
haupt = lies('teil13.js')
haupt = ersetze(haupt, 'target="_blank" rel="noopener">${k.titel}</a>` : \'\'; }).filter(Boolean).join(', '>${k.titel}</a>` : \'\'; }).filter(Boolean).join(')
haupt = ersetze(haupt, "$('modal-zu').onclick = () => $('modal').classList.remove('an'); addEventListener('keydown', ev => { if (ev.key === 'Escape') $('modal').classList.remove('an'); });", '')
haupt = haupt.replace("Wahlergebnisse der Länder und der Bundeswahlleiterin, Marktstammdatenregister", "Bundeswahlleiterin, Wahlleitungen der Länder, GERDA (German Election Database), Marktstammdatenregister")
haupt = ersetze(haupt, "const merken = id => { GEMERKT = GEMERKT.includes(id) ? GEMERKT.filter(x => x !== id) : [...GEMERKT, id]; try { localStorage.setItem('analytics-gemerkt', JSON.stringify(GEMERKT)); } catch (e) {} };",
  "const gemerktInfo = () => { try { const o = {}, alt = JSON.parse(localStorage.getItem('analytics-gemerkt-info') || '{}'); for (const id of GEMERKT) { const d = S[id]; if (!d) { if (alt[id]) o[id] = alt[id]; continue; } o[id] = {titel: d.titel, frage: d.frage, kat: d.kat[0] === 'start' ? d.kat[1] || 'start' : d.kat[0]}; } localStorage.setItem('analytics-gemerkt-info', JSON.stringify(o)); } catch (e) {} };\n"
  "const merken = id => { GEMERKT = GEMERKT.includes(id) ? GEMERKT.filter(x => x !== id) : [...GEMERKT, id]; try { localStorage.setItem('analytics-gemerkt', JSON.stringify(GEMERKT)); } catch (e) {} gemerktInfo(); };")
haupt = ersetze(haupt, "$('stand').textContent = new Date(MX.stand || X.stand)", "gemerktInfo();\n$('stand').textContent = new Date(MX.stand || X.stand)")
haupt = ersetze(haupt, "'Gemerkt – oben unter „Gemerkt“'", "'Gemerkt – steht jetzt auch im Dashboard unter Favoriten'")
haupt = ersetze(haupt, "['vergleich', 'Vergleich']];", "['vergleich', 'Vergleich'], ['alle', 'Alle Grafiken']];")
haupt = ersetze(haupt, "function seite(kat, ziel, extra) { aktKat = kat; const ids = inKat(kat);", lies('teil_bib.js') + "function seite(kat, ziel, extra) { aktKat = kat; const ids = kat === 'alle' ? [] : inKat(kat);")
haupt = ersetze(haupt, "  const I = $('inhalt'); I.innerHTML = '';\n", "  const I = $('inhalt'); I.innerHTML = '';\n  if (kat === 'alle') { bibliothek(I, ziel); jetztLeiste(); scrollTo(0, 0); return; }\n")
haupt = ersetze(haupt, "const weitere = X.katalog.map(k => [k, w.filter(x => norm(k.titel).includes(x)).length]).filter(x => x[1]).sort((a, b) => b[1] - a[1]).slice(0, 4).map(x => x[0]);",
  "const weitere = X.katalog.map(k => { const t = ' ' + norm(k.titel), b = ' ' + norm(k.befund); return [k, w.reduce((s, x) => s + (t.includes(' ' + x) ? 3 : t.includes(x) ? 2 : b.includes(' ' + x) ? 1 : 0), 0)]; }).filter(x => x[1] >= Math.max(1, w.length)).sort((a, b) => b[1] - a[1]).slice(0, 6).map(x => x[0]);")
haupt = ersetze(haupt, "['Weitere Grafiken', R.weitere.map(k => [`${k.seite}#k${k.nr}`, k.titel, '↗'])]", "['Alle Grafiken', R.weitere.map(k => [`${k.seite}#k${k.nr}`, k.titel, ''])]")
haupt = ersetze(haupt, "${h.includes('.html') ? ' target=\"_blank\" rel=\"noopener\"' : ''}", '')
# Gemerkte Grafiken aus der Bibliothek auf der Seite „Gemerkt“; Zitieren und Datenstand je Abschnitt
haupt = ersetze(haupt, "  if (!ids.length) I.innerHTML += '<p class=\"leer\">", "  const gGem = kat === 'gemerkt' ? GEMERKT.filter(id => /^k\\d+$/.test(id)).map(id => X.katalog.find(k => 'k' + k.nr === id)).filter(Boolean) : [];\n  if (!ids.length && !gGem.length) I.innerHTML += '<p class=\"leer\">")
haupt = ersetze(haupt, "  ids.forEach(id => abschnitt(I, S[id])); jetztLeiste();", "  ids.forEach(id => abschnitt(I, S[id]));\n  if (gGem.length) { const box = document.createElement('div'); box.className = 'gem-graf'; box.innerHTML = `<h3>Gemerkte Grafiken</h3><div class=\"bib-grid\">${gGem.map(k => `<a class=\"gk\" href=\"${k.seite}#k${k.nr}\"><span class=\"gv\"><img src=\"grafiken/vorschau/k${k.nr}.jpg\" loading=\"lazy\" alt=\"\" width=\"560\" height=\"350\"></span><b>${k.titel}</b><span>${k.befund}</span><i>Grafik öffnen →</i></a>`).join('')}</div>`; I.appendChild(box); }\n  jetztLeiste();")
haupt = ersetze(haupt, '<button data-a="teilen">Teilen</button>', '<button data-a="teilen">Teilen</button><button data-a="zitieren">Zitieren</button>')
haupt = ersetze(haupt, 'Quelle: ${d.quelle}</div>', 'Quelle: ${d.quelle}</div><div class="mehr" style="color:var(--text3)">Datenstand ${standTag()}</div>')
haupt = ersetze(haupt, "    if (a === 'teilen') {", "    if (a === 'zitieren') { const u = location.href.split('#')[0] + '#' + (aktKat || 'start') + '/' + d.id, z = `Energie Analytics (${new Date().getFullYear()}): „${d.titel}“. Daten: ${d.quelle}. Datenstand ${standTag()}. ${u} (aufgerufen am ${new Date().toLocaleDateString('de-DE')}).`; (navigator.clipboard ? navigator.clipboard.writeText(z) : Promise.reject()).then(() => toast('Quellenangabe kopiert'), () => prompt('Zum Kopieren:', z)); }\n    if (a === 'teilen') {")
haupt = ersetze(haupt, "// ═════════ Abschnitt aufbauen ═════════", "const standTag = () => { try { return new Date(MX.stand || X.stand).toLocaleDateString('de-DE', {day: '2-digit', month: '2-digit', year: 'numeric'}); } catch (e) { return ''; } };\n// ═════════ Abschnitt aufbauen ═════════")
# Zeitraum-Leiste wie im Dashboard (gilt für alle Grafiken mit Zeitachse)
haupt = ersetze(haupt, "// ═════════ Abschnitt aufbauen ═════════", lies('teil_zeit.js') + "// ═════════ Abschnitt aufbauen ═════════")
haupt = ersetze(haupt, "function linien(svg, o) { ", "function linien(svg, o) { zeitKlemme(o); ")
haupt = ersetze(haupt, "const s = document.createElement('section'); s.className = 'sek';", "const sv = zeitSicht(st, d); const s = document.createElement('section'); s.className = 'sek';")
haupt = ersetze(haupt, "s.querySelector('.satz').innerHTML = d.satz(st);", "s.querySelector('.satz').innerHTML = d.satz(sv);")
haupt = ersetze(haupt, "const ctx = {st, raster:", "const ctx = {st: sv, raster:")
haupt = ersetze(haupt, "d.draw.call(d, ctx, st);", "d.draw.call(d, ctx, sv);")
haupt = ersetze(haupt, "const t = d.daten(st), T = s.querySelector('.tabelle');", "const t = d.daten(sv), T = s.querySelector('.tabelle');")
haupt = ersetze(haupt, "alsCsv(d.daten(st), d.quelle, name());", "alsCsv(d.daten(sv), d.quelle, name());")
haupt = ersetze(haupt, "st.zr = b.dataset.zr; st.x0 = st.x1 = null;", "st.zr = b.dataset.zr; st.x0 = st.x1 = null; st.eigen = true;")
haupt = ersetze(haupt, "${new Date(st.x1).toLocaleDateString('de-DE')}` : st.land ? `Ausschnitt: ${d.ausschnitt === 'eu' ? EUREG[st.land][0] : X.laender[st.land]}` : ''].filter(Boolean)",
  "${new Date(st.x1).toLocaleDateString('de-DE')}` : st.land ? `Ausschnitt: ${d.ausschnitt === 'eu' ? EUREG[st.land][0] : X.laender[st.land]}` : d.zeitachse && !st.eigen && ZEIT.ab() != null ? `Zeitraum: ${ZEIT.name()}` : ''].filter(Boolean)")
haupt = ersetze(haupt, "  if (d.steuer) d.steuer(s.querySelector('.steuer'), st, () => zeichne()); zeichne(); return s; }", "  s._zeichne = zeichne; if (d.steuer) d.steuer(s.querySelector('.steuer'), sv, () => zeichne()); zeichne(); return s; }")
haupt = ersetze(haupt, "  if (extra) abschnitt(I, extra);\n", "  if ([extra, ...ids.map(i => S[i])].some(x => x && x.zeitachse)) zeitLeiste(I);\n  if (extra) abschnitt(I, extra);\n")
_a = haupt.index('function jetztLeiste() {'); _e = haupt.index('aktualisiert sich mit dem Datenabruf</span>`; }', _a) + len('aktualisiert sich mit dem Datenabruf</span>`; }')
haupt = haupt[:_a] + lies('teil_favleiste.js') + haupt[_e:]
haupt = re.sub(r'</script>\s*</body>\s*</html>\s*$', '', haupt)
umschalter = '''
// Umschalter zwischen Dashboard und Analytics
(() => { const w = document.getElementById('app-wahl'); document.getElementById('app-chev').onclick = () => { w.hidden = false; }; w.querySelectorAll('[data-zu]').forEach(e => e.onclick = () => { w.hidden = true; }); addEventListener('keydown', ev => { if (ev.key === 'Escape') w.hidden = true; }); })();
'''
start = '''
ladeAlles().then(() => {''' + haupt + '''
}).catch(e => { console.error(e); const l = document.getElementById('laedt'); if (l) l.textContent = 'Die Daten konnten gerade nicht geladen werden. Bitte später erneut versuchen.'; });
</script>
</body>
</html>
'''
seite = kopf + body + js + lies('teil_icons.js') + lies('teil_laden.js') + umschalter + start
open(os.path.join(REPO, 'analytics.html'), 'w').write(seite)
print('analytics.html', len(seite) // 1024, 'KB; Basis', os.path.getsize(os.path.join(REPO, 'data', 'analytics_basis.json')) // 1024, 'KB')
