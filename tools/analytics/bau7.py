import os, json
h = os.path.dirname(os.path.abspath(__file__))
lies = lambda f: open(os.path.join(h, f)).read()
d7 = json.loads(lies('daten7.json')); d4 = json.loads(lies('daten4.json'))
d7['geo4'] = {'pfade': d4['pfade'], 'gem': d4['gem'], 'w': d4['w'], 'h': d4['h'], 'laender': d4['laender'], 'lfak': d4['lfak']}
d7['wind'] = [[p[0], p[1]] for p in d4['wind']]
d8 = json.loads(lies('daten8.json'))
d7['gem'] = {a: z[:3] for a, z in d7['gem'].items()}
for k in ('ltw_verlauf', 'kom_verlauf', 'groesse', 'ltw_jahre', 'kom_jahre', 'ltw_jahr_gem'): d7.pop(k, None)
d7['gw'] = {a: [w['ew'], w['km2'], w['wind'], w['lp']] for a, w in d4['werte'].items()}
import collections
kwn = collections.Counter(p['ags'] for p in d4['kw'] if len(p.get('ags') or '') == 8); d7['kwn'] = dict(kwn)
d9 = json.loads(lies('daten9.json')); d7['netz_de'] = {k: v for k, v in d9['netz_de'].items()}; d7['netz_eu'] = {k: v for k, v in d9['netz_eu'].items() if k != '500+'}
daten = json.dumps(d7, ensure_ascii=False, separators=(',', ':')).replace('</', '<\\/')
kopf = lies('teil_kopf.html').replace('<title>Entwürfe Analytics</title>', '<title>Energie vor Ort und Europa</title>')
daten8 = json.dumps(d8, ensure_ascii=False, separators=(',', ':')).replace('</', '<\\/')
seite = kopf + lies('teil7_body.html').replace('__DATEN__', daten).replace('<script>\n', '<script id="daten8" type="application/json">' + daten8 + '</script>\n<script>\nconst X8 = JSON.parse(document.getElementById("daten8").textContent);\n', 1) + lies('teil_js.js') + lies('teil_icons.js') + lies('teil7.js')
open(os.path.join(h, 'entwuerfe7.html'), 'w').write(seite)
print(len(seite) // 1024, 'KB')
