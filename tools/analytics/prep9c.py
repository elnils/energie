"""Ergänzt daten9.json: Preiskopplung DE–Nachbarn 2025, EU-Kennzahlen aus daten7 (Netzentgelt, EE-Anteil, Preise, Einwohner),
Grenzpaar-Schwerpunkte für die Karte, Windpunkte für die DE-Karte. Codes im Netz: ISO (GR, GB); Eurostat: EL, UK."""
import json, os, csv, collections
import numpy as np
HIER = os.path.dirname(os.path.abspath(__file__)); SP = HIER; ROH = os.path.join(HIER, 'roh')
D = json.load(open(os.path.join(HIER, 'daten9.json'))); d7 = json.load(open(os.path.join(HIER, 'daten7.json'))); d4 = json.load(open(os.path.join(HIER, 'daten4.json')))
E2I = {'EL': 'GR', 'UK': 'GB'}
z = np.load(os.path.join(ROH, 'zonen_2025.npz')); de = z['DE-LU']
ZONE = {'FR': 'FR', 'NL': 'NL', 'BE': 'BE', 'AT': 'AT', 'CH': 'CH', 'CZ': 'CZ', 'PL': 'PL', 'DK': 'DK1', 'SE': 'SE4', 'NO': 'NO2'}
gr = {(a if b == 'DE' else b): v for a, b, v in D['grenz'] if 'DE' in (a, b)}
h = json.load(open(os.path.join(ROH, 'handel_2025.json')))
EN = {'Austria': 'AT', 'Belgium': 'BE', 'Czech Republic': 'CZ', 'Denmark': 'DK', 'France': 'FR', 'Luxembourg': 'LU', 'Netherlands': 'NL', 'Norway': 'NO', 'Poland': 'PL', 'Sweden': 'SE', 'Switzerland': 'CH'}
handel = {EN[k]: v for k, v in h.items() if k in EN}
kop = {}
for c, zn in ZONE.items():
    p = z[zn]; ok = ~np.isnan(p) & ~np.isnan(de); d = np.abs(p[ok] - de[ok])
    kop[c] = {'kap': gr.get(c), 'gleich': round(float(np.mean(d < 1)) * 100, 1), 'diff': round(float(np.mean(d)), 1), 'preis': round(float(np.mean(p[ok])), 1), 'handel': handel.get(c)}
kop['LU'] = {'kap': gr.get('LU'), 'gleich': 100.0, 'diff': 0.0, 'preis': round(float(np.nanmean(de)), 1), 'handel': handel.get('LU')}
D['kopplung'] = kop; D['preis_de'] = round(float(np.nanmean(de)), 1)
print('Kopplung', {k: (v['kap'], v['gleich'], v['diff'], v['handel']) for k, v in kop.items()})
# EU-Kennzahlen
eu = d7['eu']
def letzt(reihe, jahr=None):
    if not reihe: return None
    if jahr: return reihe.get(str(jahr))
    j = max(reihe, key=int); return reihe[j]
kz = {}
for g in set(c.split('|')[0] for c in eu['komp']) | set(eu['ee_strom']):
    i = E2I.get(g, g)
    kz[i] = {'netc': letzt(eu['komp'].get(g + '|NETC'), 2025), 'netc19': letzt(eu['komp'].get(g + '|NETC'), 2019), 'ee': letzt(eu['ee_strom'].get(g), 2024),
             'hh': letzt(eu['strom_hh'].get(g), 2025), 'ind': letzt(eu['strom_ind'].get(g), 2025), 'bev': letzt(eu['bev'].get(g), 2025) or letzt(eu['bev'].get(g), 2024)}
D['kz'] = kz
print('DE kz', kz.get('DE'), 'n', len(kz))
# Schwerpunkte der Länder (für Grenzpfeile) aus den Netzknoten
bx = collections.defaultdict(list)
for r in csv.DictReader(open(os.path.join(SP, 'dl', 'netz', 'buses.csv'))): bx[r['country']].append((float(r['x']), float(r['y'])))
import math
lon0, lat0, lon1, lat1 = -11.0, 34.5, 32.0, 71.2; k = math.cos(math.radians((lat0 + lat1) / 2)); sx = 600 / ((lon1 - lon0) * k)
P = lambda lon, lat: [round((lon - lon0) * k * sx, 1), round((lat1 - lat) * sx, 1)]
KORR = {'NO': (9.5, 60.5), 'SE': (15.5, 59.5), 'FI': (25.5, 61.5), 'FR': (2.4, 46.8), 'GB': (-1.8, 53), 'IT': (11.5, 44.0), 'ES': (-3.7, 40.3), 'DK': (9.6, 55.9), 'GR': (22.3, 39.6), 'HR': (16.0, 45.4)}
D['mitte'] = {c: P(*KORR[c]) if c in KORR else P(float(np.median([p[0] for p in v])), float(np.median([p[1] for p in v]))) for c, v in bx.items()}
# Windpunkte für die DE-Karte (420er Projektion), MW
D['windpkt'] = [[round(p[0] * .42, 1), round(p[1] * .42, 1), p[2]] for p in d4['wind']]
D.pop('bau', None)
json.dump(D, open(os.path.join(HIER, 'daten9.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten9.json')) // 1024, 'KB')
