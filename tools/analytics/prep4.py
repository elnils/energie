"""Gemeindekarte: Grenzen (GISCO LAU 2024), Windräder und große Kraftwerke (MaStR), Ladepunkte (BNetzA),
Wasserstoffprojekte (European Hydrogen Observatory). Mit python3 -I starten."""
import json, os, re, csv, io, math, time, collections, datetime as dt
import numpy as np, requests, openpyxl

HIER = os.path.dirname(os.path.abspath(__file__)); DL = os.path.join(HIER, 'dl'); ROH = os.path.join(HIER, 'roh')
S = requests.Session()
BOX = (5.7, 47.2, 15.2, 55.1); BREITE = 1000
lon0, lat0, lon1, lat1 = BOX; K = math.cos(math.radians((lat0 + lat1) / 2)); SX = BREITE / ((lon1 - lon0) * K); HOEHE = (lat1 - lat0) * SX
proj = lambda lon, lat: ((lon - lon0) * K * SX, (lat1 - lat) * SX)
r1 = lambda v, n=1: None if v is None else round(float(v), n)

# ── Gemeindegrenzen ──
gj = json.load(open(os.path.join(DL, 'lau', 'lau2024.geojson')))
gem, pfade = {}, {}


def vereinfache(pts, tol):
    """Douglas-Peucker in Bildschirmeinheiten."""
    if len(pts) < 4: return pts
    a, b = np.array(pts[0]), np.array(pts[-1]); d = b - a; n = np.hypot(*d) or 1e-9
    P = np.array(pts) - a; dist = np.abs(d[0] * P[:, 1] - d[1] * P[:, 0]) / n
    i = int(np.argmax(dist))
    if dist[i] > tol: return vereinfache(pts[:i + 1], tol)[:-1] + vereinfache(pts[i:], tol)
    return [pts[0], pts[-1]]


for f in gj['features']:
    p = f['properties']
    if p['CNTR_CODE'] != 'DE': continue
    ags = p['GISCO_ID'].split('_')[1]
    g = f['geometry']; polys = g['coordinates'] if g['type'] == 'MultiPolygon' else [g['coordinates']]
    teile = []
    for poly in polys:
        for ring in poly[:1]:
            pts = [proj(x, y) for x, y in ring]
            P_ = np.array(pts); i_ = int(np.argmax(np.hypot(*(P_ - P_[0]).T)))
            v = vereinfache(pts[:i_ + 1], 0.35)[:-1] + vereinfache(pts[i_:], 0.35)
            if len(v) >= 3 and (max(q[0] for q in v) - min(q[0] for q in v) > .4 or len(polys) == 1):
                teile.append('M' + 'L'.join(f'{x:.1f},{y:.1f}' for x, y in v) + 'Z')
    if not teile: continue
    pfade[ags] = ''.join(teile)
    gem[ags] = {'n': p['LAU_NAME'], 'ew': int(p.get('POP_2024') or 0), 'km2': r1(p.get('AREA_KM2'), 2)}
print('Gemeinden', len(gem), 'Pfade KB', sum(len(v) for v in pfade.values()) // 1024)

# Punkt-in-Gemeinde: Raster über die Umrisse
ringe = {}
for ags, d in pfade.items():
    ringe[ags] = [np.array([[float(a) for a in q.split(',')] for q in r.strip('MZ').split('L')]) for r in re.findall(r'M[^M]+', d)]
ZELLE = 8; raster = collections.defaultdict(list)
for ags, rs in ringe.items():
    for r in rs:
        x0, y0 = r.min(0) // ZELLE; x1, y1 = r.max(0) // ZELLE
        for cx in range(int(x0), int(x1) + 1):
            for cy in range(int(y0), int(y1) + 1): raster[(cx, cy)].append((ags, r))


def innen(x, y, r):
    xs, ys = r[:, 0], r[:, 1]; xj, yj = np.roll(xs, 1), np.roll(ys, 1)
    m = ((ys > y) != (yj > y)) & (x < (xj - xs) * (y - ys) / np.where(yj - ys == 0, 1e-9, yj - ys) + xs)
    return bool(np.count_nonzero(m) % 2)


def gemeinde_von(x, y):
    for ags, r in raster.get((int(x // ZELLE), int(y // ZELLE)), []):
        if innen(x, y, r): return ags
    return None


# ── Windräder (MaStR, mit Koordinaten) ──
U = 'https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/GetErweiterteOeffentlicheEinheitStromerzeugung'
wf = os.path.join(ROH, 'mastr_wind.json')
if not os.path.exists(wf):
    alle, seite = [], 1
    while True:
        d = S.get(U, params={'sort': '', 'page': seite, 'pageSize': 5000, 'group': '', 'filter': "Energieträger~eq~'2497'~and~Betriebs-Status~eq~'35'"}, timeout=180).json()
        alle += [{k: e.get(k) for k in ('Breitengrad', 'Laengengrad', 'Nettonennleistung', 'Gemeindeschluessel', 'AnlagenbetreiberName', 'InbetriebnahmeDatum', 'Lage')} for e in d['Data']]
        print('Wind', len(alle), d['Total'], flush=True)
        if len(alle) >= d['Total'] or not d['Data']: break
        seite += 1; time.sleep(1.5)
    json.dump(alle, open(wf, 'w'))
wind = json.load(open(wf))
wpunkte, wgem = [], collections.defaultdict(float)
for e in wind:
    gs = str(e.get('Gemeindeschluessel') or '')
    kw = e.get('Nettonennleistung') or 0
    if len(gs) == 8: wgem[gs] += kw / 1000
    if e.get('Breitengrad') and e.get('Laengengrad'):
        x, y = proj(e['Laengengrad'], e['Breitengrad'])
        if 0 <= x <= BREITE and 0 <= y <= HOEHE:
            jahr = int(re.findall(r'-?\d+', e.get('InbetriebnahmeDatum') or '0')[0]) // 1000 if e.get('InbetriebnahmeDatum') else None
            wpunkte.append([round(x, 1), round(y, 1), round(kw / 1000, 1), dt.datetime.utcfromtimestamp(jahr).year if jahr else 0])
print('Wind Punkte', len(wpunkte), 'Gemeinden', len(wgem))

# ── Große Kraftwerke ab 10 MW ──
mg = json.load(open(os.path.join(ROH, 'mastr_gross.json')))
TR = {'Braunkohle': 'braun', 'Steinkohle': 'stein', 'Erdgas': 'gas', 'Mineralölprodukte': 'oel', 'nicht biogener Abfall': 'oel', 'andere Gase': 'gas', 'Wärme': 'oel',
      'Biomasse': 'bio', 'Wasser': 'wasser', 'Speicher': 'speicher', 'Wind': 'wind_an', 'Solare Strahlungsenergie': 'solar', 'Druck aus Gasleitungen': 'oel', 'Kernenergie': 'kern'}
kgeo = json.load(open(os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/geo/kreise.json'))
vo = json.load(open(os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/vor_ort.json'))['data']['kreise']
ags2nuts = {k['ags']: n for n, k in vo.items()}
fak = BREITE / float(kgeo['width'])


def kreis_mitte(ags5):
    n = ags2nuts.get(ags5); d = kgeo['shapes'].get(n, {}).get('d') if n else None
    if not d: return None
    pts = np.array([[float(a) for a in q.split(',')] for r in re.findall(r'M[^M]+', d) for q in r.strip('MZ').split('L')])
    return (pts.mean(0) * fak).tolist()


kw_punkte = []; rng = np.random.default_rng(1)
for e in mg:
    tr = TR.get(e.get('EnergietraegerName'), 'oel'); mw = (e.get('Nettonennleistung') or 0) / 1000
    gs = str(e.get('Gemeindeschluessel') or ''); genau = bool(e.get('Breitengrad'))
    if genau: x, y = proj(e['Laengengrad'], e['Breitengrad'])
    else:
        m = kreis_mitte(gs[:5]) if len(gs) >= 5 else None
        if not m: continue
        x, y = m[0] + rng.normal(0, 3), m[1] + rng.normal(0, 3)
    kw_punkte.append({'x': round(x, 1), 'y': round(y, 1), 'mw': round(mw, 1), 't': tr, 'n': e.get('EinheitName'), 'b': e.get('AnlagenbetreiberName'), 'g': genau, 'ags': gs})
print('Kraftwerke', len(kw_punkte), 'genau', sum(p['g'] for p in kw_punkte))

# ── Ladepunkte (Ladesäulenregister, mit Koordinaten) ──
lf = os.path.join(ROH, 'lade.csv')
if not os.path.exists(lf):
    seite = S.get('https://www.bundesnetzagentur.de/DE/Fachthemen/ElektrizitaetundGas/E-Mobilitaet/start.html', timeout=40).text
    url = sorted(set(re.findall(r'https://data\.bundesnetzagentur\.de/[^"\']*Ladesaeulenregister[^"\']*\.csv', seite)))[-1]
    open(lf, 'wb').write(S.get(url, timeout=180).content)
raw = open(lf, 'rb').read()
try: txt = raw.decode('utf-8')
except UnicodeDecodeError: txt = raw.decode('cp1252')
z = txt.splitlines(); st = next(i for i, l in enumerate(z) if l.startswith('Ladeeinrichtungs-ID'))
rd = csv.reader(z[st:], delimiter=';'); kopf = next(rd)
ib, il, ist, ilp, ikw = kopf.index('Breitengrad'), kopf.index('Längengrad'), kopf.index('Status'), kopf.index('Anzahl Ladepunkte'), kopf.index('Nennleistung Ladeeinrichtung [kW]')
lgem = collections.defaultdict(lambda: [0, 0.0]); ohne = 0
for r in rd:
    if len(r) <= max(ib, il, ilp, ikw) or r[ist] != 'In Betrieb': continue
    try:
        lat, lon = float(r[ib].replace(',', '.')), float(r[il].replace(',', '.'))
        x, y = proj(lon, lat); a = gemeinde_von(x, y)
        if not a: ohne += 1; continue
        lgem[a][0] += int(r[ilp] or 0); lgem[a][1] += float((r[ikw] or '0').replace(',', '.'))
    except ValueError: ohne += 1
print('Ladepunkte Gemeinden', len(lgem), 'ohne Zuordnung', ohne)

# ── Wasserstoffprojekte und -verbraucher ──
def blatt(f, name=None):
    wb = openpyxl.load_workbook(os.path.join(DL, 'h2', f), read_only=True, data_only=True)
    ws = wb[name] if name else wb.worksheets[0]
    zz = [r for r in ws.iter_rows(values_only=True) if r and any(c is not None for c in r)]
    kk = [c.strip() if isinstance(c, str) else c for c in zz[0]]
    return [dict(zip(kk, r)) for r in zz[1:]]


h2 = []
for r in blatt('Hydrogen_production_and_consumption_projects_Sep2026.xlsx'):
    if r.get('Country') != 'Germany': continue
    try: lat, lon = float(r['Latitude']), float(r['Longitude'])
    except (TypeError, ValueError): continue
    x, y = proj(lon, lat); mw = r.get('Production capacity MW/MWel')
    h2.append({'x': round(x, 1), 'y': round(y, 1), 'mw': r1(mw if isinstance(mw, (int, float)) else 0), 'n': (r['Name'] or '').strip(), 'ort': r['City'], 'stufe': r['Project stage'], 'art': 'projekt', 'nutz': r.get('End-use')})
for r in blatt('Hydrogen_demand_2025.xlsx', 'Annual consumption per plant'):
    if r.get('Country') != 'Germany': continue
    try: lat, lon = float(r['Latitude plant']), float(r['Longitude plant'])
    except (TypeError, ValueError): continue
    x, y = proj(lon, lat); t = r.get('Total consumption T/Y')
    h2.append({'x': round(x, 1), 'y': round(y, 1), 't': r1(t if isinstance(t, (int, float)) else 0, 0), 'n': r.get('Owner/project name'), 'ort': r.get('City'), 'art': 'verbrauch', 'nutz': r.get('End-use')})
print('H2 Punkte', len(h2))

werte = {a: {'ew': g['ew'], 'km2': g['km2'], 'wind': r1(wgem.get(a, 0), 1), 'lp': lgem[a][0] if a in lgem else 0, 'lkw': r1(lgem[a][1], 0) if a in lgem else 0} for a, g in gem.items()}
out = {'w': BREITE, 'h': round(HOEHE, 1), 'pfade': pfade, 'gem': {a: g['n'] for a, g in gem.items()}, 'werte': werte, 'wind': wpunkte, 'kw': kw_punkte, 'h2': h2,
       'laender': kgeo.get('laender', ''), 'lfak': fak, 'stand': dt.date.today().isoformat()}
json.dump(out, open(os.path.join(HIER, 'daten4.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten4.json')) // 1024, 'KB')
