"""Ergänzt daten9.json: deutsche Leitungen als [y0, y1, Kapazität] (Pixel der DE-Karte) für den verschiebbaren Nord-Süd-Schnitt,
Einwohner je Gemeinde-Mittelpunkt (für Verbrauchsnäherung nördlich/südlich)."""
import json, os, csv, math
HIER = os.path.dirname(os.path.abspath(__file__)); SP = HIER; NETZ = os.path.join(SP, 'dl', 'netz')
D = json.load(open(os.path.join(HIER, 'daten9.json'))); csv.field_size_limit(10 ** 9)
lon0, lat0, lon1, lat1 = 5.7, 47.2, 15.2, 55.1; k = math.cos(math.radians((lat0 + lat1) / 2)); sx = 420 / ((lon1 - lon0) * k)
Y = lambda lat: round((lat1 - lat) * sx, 1)
bus = {r['bus_id']: (r['country'], float(r['y'])) for r in csv.DictReader(open(os.path.join(NETZ, 'buses.csv')))}
lin = []
for f, cap in (('lines.csv', 's_nom'), ('links.csv', 'p_nom')):
    for r in csv.DictReader(open(os.path.join(NETZ, f))):
        a, b = bus.get(r['bus0']), bus.get(r['bus1'])
        if a and b and a[0] == b[0] == 'DE': lin.append([Y(a[1]), Y(b[1]), round(float(r[cap] or 0))])
D['de_lin'] = lin; D['de_proj'] = {'lat1': lat1, 'sx': sx}
# Einwohner nach Lage: Gemeinde-Schwerpunkte aus den Kartenpfaden (grob: Mittel der Punkte)
d4 = json.load(open(os.path.join(HIER, 'daten4.json'))); ew = []
for a, p in d4['pfade'].items():
    w = d4['werte'].get(a)
    if not w or not w.get('ew'): continue
    ys = [float(v) for v in __import__('re').findall(r'[ML]-?[\d.]+,(-?[\d.]+)', p)]
    if ys: ew.append([round(sum(ys) / len(ys) * .42, 1), w['ew']])
D['ew_y'] = ew
print(len(lin), 'Leitungen;', len(ew), 'Gemeinden', sum(e[1] for e in ew))
json.dump(D, open(os.path.join(HIER, 'daten9.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
