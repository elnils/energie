import os
h = os.path.dirname(os.path.abspath(__file__))
t = open(os.path.join(h, 'vorlage.html')).read().replace('__DATEN__', open(os.path.join(h, 'daten.json')).read().replace('</', '<\\/'))
open(os.path.join(h, 'entwuerfe.html'), 'w').write(t)
