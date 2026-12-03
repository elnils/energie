"""Ergänzt daten9.json: installierte Leistung je Land (Eurostat nrg_inf_epc), Stromhandel DE je Nachbar 2025, Netzkennzahlen."""
import json, os, math, requests, collections
HIER = os.path.dirname(os.path.abspath(__file__)); ROH = os.path.join(HIER, 'roh')
D = json.load(open(os.path.join(HIER, 'daten9.json')))
ES = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'
EU = ['AT', 'BE', 'BG', 'CZ', 'DE', 'DK', 'EE', 'EL', 'ES', 'FI', 'FR', 'HR', 'HU', 'IE', 'IT', 'LT', 'LU', 'LV', 'NL', 'PL', 'PT', 'RO', 'SE', 'SI', 'SK', 'NO', 'CH', 'UK']
S = requests.Session()


def hol(ds, params):
    r = S.get(ES + ds, params=params, timeout=120).json(); ids, size = r['id'], r['size']
    inv = {d: {p: k for k, p in r['dimension'][d]['category']['index'].items()} for d in ids}; out = []
    for k, v in r['value'].items():
        k = int(k); pos = []
        for sz in reversed(size): pos.append(k % sz); k //= sz
        pos = dict(zip(ids, reversed(pos))); out.append(({x: inv[x][pos[x]] for x in ids}, v))
    return out


inst = {}
for d, v in hol('nrg_inf_epc', [('unit', 'MW'), ('siec', 'TOTAL'), ('plant_tec', 'CAP_NET_ELC'), ('operator', 'TOTAL'), ('lastTimePeriod', '1')] + [('geo', g) for g in EU]):
    inst[d['geo']] = round(v)
# Spitzenlast-Näherung: Bruttostromverbrauch nrg_bal_c? -> einfacher: installierte Leistung als Nenner (EU-Ziel 15 % bezieht sich darauf)
D['inst'] = inst
print('inst', len(inst), inst.get('DE'), inst.get('FR'))
# Grenzkapazität je Land (Summe aller Grenzleitungen) und Quote
ISO = {'EL': 'GR', 'UK': 'GB'}
gk = collections.defaultdict(float)
for a, b, v in D['grenz']:
    gk[a] += v; gk[b] += v
quote = {}
for g, mw in inst.items():
    k = gk.get(ISO.get(g, g), 0)
    if mw and k: quote[ISO.get(g, g)] = [round(k), mw, round(100 * k / mw, 1)]
D['quote'] = quote
print('quote', sorted(((v[2], k) for k, v in quote.items()), reverse=True))
# Tatsächlicher Handel DE 2025 je Nachbar (Energy-Charts cbet, roh/handel_2025.json)
f = os.path.join(ROH, 'handel_2025.json')
if os.path.exists(f):
    h = json.load(open(f)); print('handel keys', list(h)[:10] if isinstance(h, dict) else type(h))
json.dump(D, open(os.path.join(HIER, 'daten9.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
