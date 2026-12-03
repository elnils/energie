"""Gibt jeder Grafik-Karte eine Sprungmarke id="kNR" (für Suche und Grafik des Tages)."""
import os, re
h = os.path.dirname(os.path.abspath(__file__))
for f in ['entwuerfe.html'] + [f'entwuerfe{i}.html' for i in range(2, 9)]:
    p = os.path.join(h, f); s = open(p).read()
    if f == 'entwuerfe.html':
        n = [0]
        def ersatz(m):
            n[0] += 1; return f'<section id="k{n[0]}" class="card{m.group(1) or ""}">'
        s = re.sub(r'<section(?: id="k\d+")? class="card( breit)?">', ersatz, s)
    else:
        s = re.sub(r'<section class="card( breit)?">(\s*<h2><span class="nr">(\d+)</span>)', lambda m: f'<section id="k{m.group(3)}" class="card{m.group(1) or ""}">{m.group(2)}', s)
    open(p, 'w').write(s)
    print(f, len(re.findall(r'<section id="k\d+"', s)))
