"""Ergänzt die Daten der schlanken Analytics-Seite um Netz und Infrastruktur (daten9, daten10) und um Live-Börsenpreise je Land."""
import json, os, math, collections
H = os.path.dirname(os.path.abspath(__file__)); DD = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data'
D = json.load(open(os.path.join(H, 'daten13.json'))); d9 = json.load(open(os.path.join(H, 'daten9.json'))); d10 = json.load(open(os.path.join(H, 'daten10.json')))
kD = math.cos(math.radians((47.2 + 55.1) / 2)); sxD = 420 / (9.5 * kD)
N = {'eu': {k: d9['netz_eu'][k] for k in ('220', '380', 'DC') if k in d9['netz_eu']}, 'de': {k: d9['netz_de'][k] for k in ('220', '380', 'DC') if k in d9['netz_de']},
     'mitte': d9['mitte'], 'grenz': d9['grenz'][:20], 'hersteller': d9['hersteller'], 'groesse': d9['groesse'], 'speicher': d9['speicher'], 'speicher_gross': d9['speicher_gross'],
     'schnitt': d9['schnitt'], 'laender': d9['degeo']['laender'], 'parks': [[round((lo - 5.7) * kD * sxD, 1), round((55.1 - la) * sxD, 1), mw] for la, lo, mw, _ in d10['parks']]}
D['netz'] = N
# Börsenpreise je Land (Viertelstunden → Stunden), Schlüssel wie in der Europakarte
e = json.load(open(os.path.join(DD, 'energy_charts.json')))['data']
Z = {'DE': ['price_de'], 'AT': ['price_at'], 'FR': ['price_fr'], 'PL': ['price_pl'], 'CH': ['price_ch'], 'NL': ['price_nl'], 'BE': ['price_be'], 'DK': ['price_dk1', 'price_dk2'], 'NO': ['price_no2'], 'SI': ['price_si'], 'HU': ['price_hu'], 'IT': ['price_it_north'], 'LU': ['price_de']}
st = collections.defaultdict(lambda: collections.defaultdict(list))
for land, ks in Z.items():
    for k in ks:
        v = e.get(k) or {}
        for u, p in zip(v.get('unix_seconds', []), v.get('price', [])):
            if p is not None: st[land][u // 3600].append(p)
alle = sorted(set().union(*[set(x) for x in st.values()]))
D['zonen'] = {'t0': alle[0] * 3600, 'n': len(alle), 'preise': {l: [round(sum(st[l][h]) / len(st[l][h]), 1) if st[l].get(h) else None for h in alle] for l in st}}
json.dump(D, open(os.path.join(H, 'daten14.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(H, 'daten14.json')) // 1024, 'KB', len(N['parks']), 'Parks', len(alle), 'Stunden ab', alle[0] * 3600, 'Handel ab', D['aktuell']['handel']['t0'])
