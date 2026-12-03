import os
h = os.path.dirname(os.path.abspath(__file__))
lies = lambda f: open(os.path.join(h, f)).read()
daten = lies('daten3.json').replace('</', '<\\/')
body = lies('teil3_body.html').replace('__DATEN__', daten)
seite = lies('teil_kopf.html') + body + lies('teil_js.js') + lies('teil3.js')
open(os.path.join(h, 'entwuerfe3.html'), 'w').write(seite)
