import os
h = os.path.dirname(os.path.abspath(__file__))
t = open(os.path.join(h, 'vorlage2.html')).read().replace('__DATEN__', open(os.path.join(h, 'daten2.json')).read().replace('</', '<\\/'))
open(os.path.join(h, 'entwuerfe2.html'), 'w').write(t)
