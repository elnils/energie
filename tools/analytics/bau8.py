import os, json
h = os.path.dirname(os.path.abspath(__file__))
lies = lambda f: open(os.path.join(h, f)).read()
d = json.loads(lies('daten9.json'))
for k in ('span_gross',): pass
if os.path.exists(os.path.join(h, 'nk.json')): d['nk'] = json.loads(lies('nk.json'))
if os.path.exists(os.path.join(h, 'ausbau.json')): d['ab'] = json.loads(lies('ausbau.json'))
daten = json.dumps(d, ensure_ascii=False, separators=(',', ':')).replace('</', '<\\/')
kopf = lies('teil_kopf.html').replace('<title>Entwürfe Analytics</title>', '<title>Netz und Infrastruktur</title>')
seite = kopf + lies('teil8_body.html').replace('__DATEN__', daten) + lies('teil_js.js') + lies('teil_icons.js') + lies('teil8.js')
open(os.path.join(h, 'entwuerfe8.html'), 'w').write(seite)
print(len(seite) // 1024, 'KB')
