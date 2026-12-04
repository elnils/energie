"""Netzkosten: Schnappschuss aus data/netzkosten.json für die Seiten „Netz und Anlagen“ und „Gemeindekarte“.

Die Seiten zeigen zuerst diesen Schnappschuss und laden danach data/netzkosten.json neu
(wird vom Datenabruf laufend aktualisiert, scripts/fetchers/netzkosten.py). Beide haben dasselbe Format,
der Schnappschuss enthält nur die Felder, die die Grafiken brauchen.
"""
import os, json
h = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + ''
D = json.load(open(os.path.join(REPO, 'data', 'netzkosten.json')))['data']
FELDER = ('n', 'jahr', 'eog', 'vorg', 'verm', 'engp', 'ima', 'wz', 'ew', 'gem', 'uenb', 'ml', 'km', 'last', 'ee_hs', 'ee_ms', 'ee_ns', 'eff', 'bes', 'verf')
strom = {nr: {k: e[k] for k in FELDER if e.get(k) not in (None, '')} for nr, e in D['strom']['betreiber'].items()}
gas = {nr: {k: e[k] for k in ('n', 'jahr', 'eog', 'vorg') if e.get(k) not in (None, '')} for nr, e in D['gas']['betreiber'].items()}
nk = {'strom': {'betreiber': strom}, 'gas': {'betreiber': gas}, 'summen': D['summen'], 'stand': D['stand'], 'quellen': D['quellen'],
      'ew_gesamt': sum(D.get('gv', {}).values())}
json.dump(nk, open(os.path.join(h, 'nk.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
# Gemeindekarte: nur Zuordnung Gemeinde → Netzbetreiber und die Betreiber, die vorkommen
zu = {a: [v[0]] for a, v in D.get('zuordnung', {}).items() if v and v[0]}
nb = {m: D['netzbetreiber'][m] for m in set(v[0] for v in zu.values()) if m in D.get('netzbetreiber', {})}
gk = {'strom': {'betreiber': {nr: {k: e[k] for k in ('n', 'eog', 'vorg', 'wz', 'ew', 'gem', 'uenb') if k in e} for nr, e in strom.items()}}, 'zuordnung': zu, 'netzbetreiber': nb, 'stand': D['stand'], 'quellen': D['quellen']}
json.dump(gk, open(os.path.join(h, 'nk_gem.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('nk', os.path.getsize(os.path.join(h, 'nk.json')) // 1024, 'KB · nk_gem', os.path.getsize(os.path.join(h, 'nk_gem.json')) // 1024, 'KB ·',
      len(strom), 'Netzbetreiber,', len(zu), 'Gemeinden zugeordnet')
# Großanschlüsse (Marktstammdatenregister): nur Einheiten in Betrieb, gleiches Format wie data/mastr_gross.json
p = os.path.join(REPO, 'data', 'mastr_gross.json')
if os.path.exists(p):
    M = json.load(open(p))['data']
    g = {k: [z for z in M[k] if z[6] == 'b'] for k in ('strom', 'gas', 'erzeugung')}
    g.update({k: M[k] for k in ('spalten', 'stand', 'quelle', 'anzahl')})
    json.dump(g, open(os.path.join(h, 'gross.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
    print('gross', os.path.getsize(os.path.join(h, 'gross.json')) // 1024, 'KB')
