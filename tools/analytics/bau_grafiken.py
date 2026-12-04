"""Baut die Grafik-Bibliothek von Energie Analytics: grafiken/*.html und grafiken/katalog.json."""
import os, re, json
h = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + ''; ZIEL = os.path.join(REPO, 'grafiken')
os.makedirs(ZIEL, exist_ok=True)
lies = lambda f: open(os.path.join(h, f)).read()

SEITEN = [
  ('entwuerfe.html', 'zusammenhaenge.html', 'Zusammenhänge, Länder, Regionen',
   'Was hängt womit zusammen – zwischen den Kreisen, über die Zeit und zwischen Ländern. Jede Grafik sagt in einem Satz, was man sieht, und darunter, wie gerechnet wurde und wo die Grenzen sind.'),
  ('entwuerfe2.html', 'strom-und-preise.html', 'Strom, Preise und Haushalte',
   'Strom rund um die Uhr und übers Jahr, wie der Strompreis entsteht, Gas und Wärme, Regionen und Haushalte – mit Teppichen, Klötzen, Fächern und zwei 3D-Ansichten zum Drehen.'),
  ('entwuerfe3.html', 'rohstoffe-und-wasserstoff.html', 'Rohstoffe, Wasserstoff und Kraftwerke',
   'Woher Deutschland Gas, Öl und Kohle bezieht, wie weit der Wasserstoff ist und wem die Kraftwerke gehören.'),
  ('entwuerfe4.html', 'gemeindekarte.html', 'Gemeindekarte',
   'Deutschland bis auf die Ebene der rund 10.800 Gemeinden, mit Windrädern, Kraftwerken und Wasserstoff als Symbolen.'),
  ('entwuerfe5.html', 'effekte.html', 'Effekte und Ursachen',
   'Nicht nur zeigen, sondern erklären: Wie stark drückt Wind den Strompreis? Wie viel vom Preisanstieg kommt vom Gas? Was hat der Atomausstieg verändert? Gerechnet mit den Stundendaten seit 2015, Tagestemperaturen und den Kreisdaten.'),
  ('entwuerfe6.html', 'gesellschaft.html', 'Energie und Gesellschaft',
   'Zum Selberklicken: Zusammenhänge zwischen Energiewende, Sozialstruktur und Wahlbeteiligung für 400 Kreise und rund 10.500 Gemeinden. Dazu: Wer trägt die Kosten, wie abhängig ist die Versorgung, wie geht es der energieintensiven Industrie?'),
  ('entwuerfe7.html', 'vor-ort-und-europa.html', 'Energie vor Ort und Europa',
   'Windräder, Solarparks und Ladepunkte für rund 11.000 Gemeinden, dazu 17 Kennzahlen für alle 27 EU-Länder.'),
  ('entwuerfe8.html', 'netz-und-anlagen.html', 'Netz und Anlagen',
   'Europas Höchstspannungsnetz, Leitungen über die Grenzen, der Nord-Süd-Engpass, wer die Windräder baut, wie groß sie geworden sind und wo Speicher stehen.'),
]
RAUS = {51, 52, 53, 54, 83}   # Gestaltungsentwürfe (Symbolsatz, Datenkalender) ohne Daten; 83 betrachtet nur eine Partei

# Themen der Bibliothek (Reiter in Analytics) und Zuordnung je Abschnitt; einzelne Grafiken abweichend
THEMEN = [('strom', 'Strom'), ('preise', 'Preise'), ('netz', 'Netz und Anlagen'), ('waerme', 'Wärme und Gas'), ('regionen', 'Regionen'),
          ('europa', 'Europa'), ('versorgung', 'Rohstoffe und Wasserstoff'), ('gesellschaft', 'Gesellschaft'), ('rechnen', 'Selbst rechnen')]
AB = {'Regionen: was hängt womit zusammen?': 'regionen', 'Preise und Verbrauch über die Zeit': 'preise', 'Länder vergleichen': 'europa',
      'Wer trägt die Energiekosten?': 'gesellschaft', 'Strom rund um die Uhr und übers Jahr': 'strom', 'Wie der Strompreis entsteht': 'preise',
      'Gas und Wärme': 'waerme', 'Regionen in 3D und im Vergleich': 'regionen', 'Haushalte, Preise, Länder': 'preise',
      'Rohstoffe und Abhängigkeit': 'versorgung', 'Wasserstoff': 'versorgung', 'Konzerne und Kraftwerke': 'strom', 'Gemeindekarte': 'regionen',
      'Was den Strompreis treibt': 'preise', 'Verbrauch und Handel': 'strom', 'Atomausstieg': 'strom', 'Regionen': 'regionen', 'Wetterjahre': 'strom',
      'Selbst ausprobieren': 'rechnen', 'Windräder und Wahlen': 'gesellschaft', 'Verteilung: wer trägt was?': 'gesellschaft',
      'Abhängigkeit und Industrie': 'versorgung', 'Energie vor Ort – und wie gewählt wird': 'regionen', 'Europa in Bewegung': 'europa',
      'Europa im Detail': 'europa', 'Europa zum Selbstrechnen': 'rechnen', 'Europas Netz': 'netz', 'Deutschlands Netz': 'netz', 'Netzkosten': 'netz',
      'Hersteller und Anlagen': 'netz', 'Speicher': 'netz', 'Ausbau und Rückbau': 'netz'}
EINZELN = {29: 'versorgung', 32: 'europa', 33: 'waerme', 75: 'europa', 76: 'gesellschaft', 79: 'gesellschaft', 83: 'gesellschaft', 100: 'europa'}

seite_neu = {alt: neu for alt, neu, _, _ in SEITEN}
kat = [k for k in json.loads(lies('katalog.json')) if k['nr'] not in RAUS]
for k in kat:
    k['thema'] = EINZELN.get(k['nr']) or AB[k['abschnitt']]; k['seite'] = 'grafiken/' + seite_neu[k['seite']]
    for x in ('id', 'takt', 'abschnitt'): k.pop(x, None)
json.dump({'themen': THEMEN, 'grafiken': kat}, open(os.path.join(ZIEL, 'katalog.json'), 'w'), ensure_ascii=False, separators=(',', ':'))

KOPF_CSS = '''<style>
/* ══ Gleiches Erscheinungsbild wie Energie-Dashboard und Energie Analytics ══ */
:root{--bg:#f7f7f5;--surface:#fff;--border:#e6e6e6;--text:#111;--text2:#555;--text3:#8c8c8c;--bg-alt:#f3f3f1;--navy:#0f2540}
body{background:var(--bg);font-family:"Source Sans 3",system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
.gkopf{display:flex;align-items:center;justify-content:space-between;gap:16px;height:58px;padding:0 20px;position:sticky;top:0;z-index:200;
  background:linear-gradient(180deg,#2b6191 0%,#22527d 100%);color:#e8eef6;box-shadow:0 6px 18px -12px rgba(15,37,64,.6)}
.gmarke{display:flex;align-items:center;gap:2px}
.mlogo{display:inline-flex;align-items:center;gap:8px;color:#fff;text-decoration:none;font-weight:700;font-size:19px;letter-spacing:-.02em}
.mlogo .logo-mark{width:30px;height:30px;border-radius:9px;background:rgba(255,255,255,.1);color:#ffd166;font-size:15px;display:inline-flex;align-items:center;justify-content:center;margin-right:2px}
.mlogo .logo-sub{color:#8fa6c2;font-weight:400;margin-left:-2px}
.app-chev{border:0;background:none;color:#8fa6c2;cursor:pointer;padding:4px;margin-left:2px;display:inline-flex;border-radius:6px}.app-chev:hover{background:rgba(255,255,255,.1);color:#fff}.app-chev svg{width:18px;height:18px}
.grechts{display:flex;gap:10px;align-items:center}
.hbtn{background:rgba(255,255,255,.08);color:#fff;border:1px solid rgba(255,255,255,.18);border-radius:8px;padding:5px 11px;font-size:13px;font-weight:600;text-decoration:none;white-space:nowrap}
.hbtn:hover{background:rgba(255,255,255,.16);border-color:rgba(255,255,255,.3)}
.app-wahl[hidden]{display:none}.app-wahl{position:fixed;inset:0;z-index:300}.app-scrim{position:absolute;inset:0;background:rgba(0,0,0,.4)}
.app-panel{position:absolute;left:0;right:0;bottom:0;max-width:520px;margin:0 auto;background:#fff;border-radius:16px 16px 0 0;padding:4px 0 14px;box-shadow:0 -10px 40px rgba(0,0,0,.25)}
@media (min-width:760px){.app-panel{top:76px;bottom:auto;border-radius:14px}}
.app-kopf{display:flex;justify-content:flex-end;padding:2px 8px;border-bottom:1px solid var(--border)}.app-zu{border:0;background:none;font-size:22px;cursor:pointer;color:var(--text2)}
.app-w{display:flex;align-items:center;gap:14px;padding:13px 18px;border-bottom:1px solid var(--border);color:var(--text);text-decoration:none}.app-w.an{background:var(--bg)}
.app-mark{width:42px;height:42px;border-radius:10px;background:#12345c;color:#fff;font-weight:800;display:flex;align-items:center;justify-content:center;flex:none}.app-mark.ana{background:#0f766e}
.app-t{display:flex;flex-direction:column;flex:1}.app-t span{font-size:13px;color:var(--text2)}.app-ok{color:#0f766e;font-weight:700}
.gpfad{font-size:13px;color:var(--text3);margin:0 0 6px}.gpfad a{color:var(--text2);text-decoration:none}.gpfad a:hover{color:var(--text)}
main h1{font-size:28px;letter-spacing:-.02em}
.card{border-radius:12px;border-color:var(--border)}
.nr,.takt{display:none!important}
.card h2{padding-right:0}
.card:target{outline:2px solid #c9d6e8;outline-offset:2px}
.card{scroll-margin-top:74px}
.gfuss{max-width:1240px;margin:0 auto;padding:0 20px 40px;font-size:12.5px;color:var(--text3)}
/* ══ Werkzeugleiste und Quellen je Grafik ══ */
.wz{display:flex;flex-wrap:wrap;gap:2px 4px;align-items:center;margin:-2px 0 8px -6px;font-size:13px}
.wz button{border:0;background:none;font:inherit;font-size:13px;color:var(--text3);cursor:pointer;padding:3px 6px;border-radius:5px}
.wz button:hover,.wz button.an{color:var(--text);background:var(--bg)}
.wz .stern.an{color:#b7791f}
.wz-dl{position:relative}.wz-menu{display:none;position:absolute;left:0;top:100%;z-index:40;background:var(--surface);border:1px solid var(--border);border-radius:8px;box-shadow:0 10px 28px rgba(0,0,0,.12);padding:4px;min-width:170px}
.wz-menu.an{display:block}.wz-menu button{display:block;width:100%;text-align:left;padding:6px 10px;color:var(--text)}
.wz-tab{display:none;margin:10px 0 4px}.wz-tab.an{display:block}
.wz-scroll{max-height:380px;overflow:auto;border:1px solid var(--border);border-radius:8px}
.wz-tab table{border-collapse:collapse;width:100%;font-size:13px;font-variant-numeric:tabular-nums}
.wz-tab th{position:sticky;top:0;background:var(--bg-alt);text-align:left;font-weight:650;padding:6px 8px;border-bottom:1px solid var(--border);white-space:nowrap}
.wz-tab td{padding:5px 8px;border-bottom:1px solid var(--border);vertical-align:top;white-space:nowrap}
.wz-hinweis{font-size:12px;color:var(--text3);margin:6px 0 0}
.qbox{margin-top:12px;padding-top:10px;border-top:1px solid var(--border);font-size:12.5px;color:var(--text2);line-height:1.5}
.qbox .qt{font-size:11px;font-weight:700;letter-spacing:.07em;text-transform:uppercase;color:var(--text3);margin-bottom:2px}
.qbox ol{margin:0;padding-left:18px}.qbox li{margin:1px 0}.qbox a{color:var(--text2)}.qbox a:hover{color:var(--text)}.qbox code{font-size:12px}
.qbox .qm{display:flex;flex-wrap:wrap;gap:2px 16px;margin-top:5px;color:var(--text3)}.qbox .qm b{color:var(--text2);font-weight:600}
#wz-toast{position:fixed;left:50%;bottom:24px;transform:translateX(-50%) translateY(20px);background:#111;color:#fff;padding:9px 16px;border-radius:8px;font-size:14px;opacity:0;transition:all .2s;z-index:500;pointer-events:none}
#wz-toast.an{opacity:1;transform:translateX(-50%) translateY(0)}
@media (max-width:760px){.wz .stern span{display:none}.wz{margin-left:-4px}}

@media (max-width:760px){.gkopf{height:auto;min-height:52px;padding:6px 12px}.mlogo{font-size:17px}.hbtn span{display:none}.hbtn{padding:4px 9px}main h1{font-size:23px}}
</style>
'''
UMSCHALT = '''<div class="app-wahl" id="app-wahl" hidden><div class="app-scrim" data-zu></div><div class="app-panel" role="dialog" aria-label="Seite wählen"><div class="app-kopf"><button class="app-zu" data-zu aria-label="Schließen">×</button></div>
  <a class="app-w" href="../index.html"><span class="app-mark">⚡</span><span class="app-t"><b>Energie-Dashboard</b><span>Lage, Preise, Versorgung – laufend aktualisiert</span></span></a>
  <a class="app-w an" href="../analytics.html"><span class="app-mark ana">A</span><span class="app-t"><b>Energie Analytics</b><span>Fragen, Karten, Netz und Vergleiche</span></span><span class="app-ok">✓</span></a></div></div>'''
ENDE = '''<script>
(() => { const w = document.getElementById('app-wahl'); document.getElementById('app-chev').onclick = () => { w.hidden = false; }; w.querySelectorAll('[data-zu]').forEach(e => e.onclick = () => { w.hidden = true; }); addEventListener('keydown', ev => { if (ev.key === 'Escape') w.hidden = true; });
  // Gestaltungsentwürfe ohne Daten ausblenden, leere Abschnitte mit
  [__RAUS__].forEach(n => { const e = document.getElementById('k' + n); if (e) e.remove(); });
  document.querySelectorAll('main .grid').forEach(g => { if (!g.querySelector('section, .card')) { const a = g.previousElementSibling; if (a && a.classList.contains('abschnitt')) { document.querySelectorAll(`nav.inhalt a[href="#${a.id}"]`).forEach(x => x.remove()); a.remove(); } g.remove(); } });
  if (location.hash) { const z = document.getElementById(location.hash.slice(1)); if (z) setTimeout(() => z.scrollIntoView({block: 'start'}), 300); }
})();
</script>
'''
import sys, datetime; sys.path.insert(0, h); from quellen import KARTEN, meta
WZ_KOPF, WZ = lies('teil_werkzeug_kopf.js'), lies('teil_werkzeug.js')
ABRUF_STD = datetime.date.fromtimestamp(os.path.getmtime(os.path.join(h, 'daten.json'))).isoformat()
for alt, neu, titel, lead in SEITEN:
    s = lies(alt)
    s = re.sub(r'@media \(prefers-color-scheme:dark\)\{:root:not\(\[data-theme="light"\]\)\{.*?\}\}\n', '', s, count=1, flags=re.S)
    s = re.sub(r':root\[data-theme="dark"\]\{.*?\}\n', '', s, count=1, flags=re.S)
    assert 'prefers-color-scheme' not in s and 'data-theme="dark"' not in s, alt
    s = re.sub(r'<title>[^<]*</title>', f'<title>{titel} · Energie Analytics</title>', s, count=1)
    s = s.replace('</head>', '<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>\n<link href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;500;600;700&display=swap" rel="stylesheet">\n'
                  f'<meta name="description" content="{lead}">\n' + KOPF_CSS + '</head>', 1)
    assert s.count('<body>') == 1, alt
    s = s.replace('<body>', '<body>\n<header class="gkopf"><div class="gmarke"><a class="mlogo" href="../analytics.html"><span class="logo-mark" aria-hidden="true">⚡</span>Energie<span class="logo-sub">Analytics</span></a>'
                  '<button class="app-chev" id="app-chev" aria-label="Zwischen Energie-Dashboard und Energie Analytics wechseln" title="Dashboard / Analytics"><svg viewBox="0 0 24 24"><path d="M6 9l6 6 6-6" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"/></svg></button></div>'
                  '<div class="grechts"><a class="hbtn" href="../analytics.html#alle" title="Alle Grafiken">☰<span> Alle Grafiken</span></a><a class="hbtn" href="../index.html" title="Zum Energie-Dashboard">⚡<span> Dashboard</span></a></div></header>\n' + UMSCHALT, 1)
    m = re.search(r'<h1>.*?</h1>\s*<p class="lead">(.*?)</p>', s, re.S); assert m, alt
    stand = ' Datenstand <span id="stand"></span>.' if 'id="stand"' in m.group(1) else ''
    s = s[:m.start()] + f'<p class="gpfad"><a href="../analytics.html#alle">Energie Analytics · Alle Grafiken</a></p>\n  <h1>{titel}</h1>\n  <p class="lead">{lead}{stand}</p>' + s[m.end():]
    # Werkzeugleiste (Merken, Tabelle, Download, Teilen, Zitieren) und Quellen je Grafik
    assert s.count('<head>') == 1 and s.count('const zeig = (ev, html) => { tip.innerHTML = html;') == 1, alt
    s = s.replace('<head>', '<head>\n<meta name="robots" content="noai, noimageai">\n<script src="../messung.js?v=1" defer></script>\n' + WZ_KOPF, 1).replace('const zeig = (ev, html) => { tip.innerHTML = html;', 'const zeig = (ev, html) => { if (window.__sammle) return window.__sammle(html); tip.innerHTML = html;', 1)
    nrs = [int(x) for x in re.findall(r'<section (?:class="card[^"]*" id="k(\d+)"|id="k\d+" class="card[^"]*")', s) if x] + [int(x) for x in re.findall(r'<section id="k(\d+)" class="card', s)]
    st = re.search(r'"stand":"(\d{4}-\d\d-\d\d)', s)
    wz = WZ.replace('__META__', json.dumps({n: meta(n) for n in nrs if n in KARTEN}, ensure_ascii=False)).replace('__SEITE__', json.dumps(neu)).replace('__ABRUF__', json.dumps(st.group(1) if st else ABRUF_STD))
    i = s.rindex('</body>'); s = s[:i] + ENDE.replace('__RAUS__', ', '.join(map(str, sorted(RAUS)))) + wz + s[i:]
    open(os.path.join(ZIEL, neu), 'w').write(s)
    print(neu, len(s) // 1024, 'KB')
print(len(kat), 'Grafiken im Katalog')
