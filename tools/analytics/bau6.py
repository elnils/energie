import os
h = os.path.dirname(os.path.abspath(__file__))
lies = lambda f: open(os.path.join(h, f)).read()
import json
d6 = json.loads(lies('daten6.json'))
wahl = []
for k in wahl: d6['vars'].pop(k)
for kr in d6['kreise'].values():
    for k in wahl: kr.pop(k, None)
daten = json.dumps(d6, ensure_ascii=False, separators=(',', ':')).replace('</', '<\\/')
daten8 = lies('daten8.json').replace('</', '<\\/')
kopf = lies('teil_kopf.html').replace('<title>Entwürfe Analytics</title>', '<title>Energie, Gesellschaft, Wahlen</title>')
js = lies('teil_js.js')
seite = kopf + lies('teil6_body.html').replace('__DATEN__', daten).replace('<script>\n', '<script id="daten8" type="application/json">' + daten8 + '</script>\n<script>\nconst X8 = JSON.parse(document.getElementById("daten8").textContent);\n', 1) + js + lies('teil_icons.js') + lies('teil6.js')
open(os.path.join(h, 'entwuerfe6.html'), 'w').write(seite)
print(len(seite) // 1024, 'KB')
