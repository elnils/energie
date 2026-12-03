import os
h = os.path.dirname(os.path.abspath(__file__))
lies = lambda f: open(os.path.join(h, f)).read()
daten = lies('daten5.json').replace('</', '<\\/')
kopf = lies('teil_kopf.html').replace('<title>Entwürfe Analytics</title>', '<title>Effekte und Regressionen</title>')
js = lies('teil_js.js')
seite = kopf + lies('teil5_body.html').replace('__DATEN__', daten) + js + lies('teil_icons.js') + lies('teil5.js')
open(os.path.join(h, 'entwuerfe5.html'), 'w').write(seite)
print(len(seite) // 1024, 'KB')
