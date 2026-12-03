"""Effekte und Regressionen aus Stunden-, Tages- und Kreisdaten (Entwürfe Teil 5)."""
import json, os, re, glob, math, collections, datetime as dt
import numpy as np

HIER = os.path.dirname(os.path.abspath(__file__)); ROH = os.path.join(HIER, 'roh')
D = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/'
lade = lambda f: json.load(open(D + f))
r1 = lambda v, n=1: None if v is None or not np.isfinite(v) else round(float(v), n)
out = {}

H = {}
for f in sorted(glob.glob(os.path.join(ROH, 'de_*.npz'))):
    y = int(re.findall(r'(\d{4})', f)[-1]); z = np.load(f); H[y] = {k: z[k] for k in z.files}
JAHRE = sorted(H); HEUTE = dt.date.today(); LETZT = max(y for y in JAHRE if y < HEUTE.year)


def ostern(j):
    a = j % 19; b = j // 100; c = j % 100; d = b // 4; e = b % 4; f = (b + 8) // 25; g = (b - f + 1) // 3; h = (19 * a + b - d - g + 15) % 30
    i = c // 4; k = c % 4; l = (32 + 2 * e + 2 * i - h - k) % 7; m = (a + 11 * h + 22 * l) // 451; mo = (h + l - 7 * m + 114) // 31; t = ((h + l - 7 * m + 114) % 31) + 1
    return dt.date(j, mo, t)


def feiertage(j):
    o = ostern(j)
    return {dt.date(j, 1, 1), o - dt.timedelta(2), o + dt.timedelta(1), dt.date(j, 5, 1), o + dt.timedelta(39), o + dt.timedelta(50), dt.date(j, 10, 3),
            dt.date(j, 12, 24), dt.date(j, 12, 25), dt.date(j, 12, 26), dt.date(j, 12, 31)}


# Gaspreis (TTF) täglich, vorwärts aufgefüllt
com = lade('commodities.json'); com = com.get('data', com)
ttf = {dt.datetime.utcfromtimestamp(p['ts']).date(): p['v'] for p in com['ttf_eu_proxy']['series'] if p['v']}
# Temperatur: Mittel aus sechs Städten
T = json.load(open(os.path.join(ROH, 'temp.json')))
temp = {}
for i, t in enumerate(T[0]['daily']['time']):
    v = [c['daily']['temperature_2m_mean'][i] for c in T if c['daily']['temperature_2m_mean'][i] is not None]
    if v: temp[dt.date.fromisoformat(t)] = sum(v) / len(v)

# ── Stundentabelle ──
rows = []
for y in JAHRE:
    h = H[y]; n = len(h['last']); d0 = dt.datetime(y, 1, 1)
    ft = feiertage(y); letzter = None
    for i in range(n):
        t = d0 + dt.timedelta(hours=i); dd = t.date()
        rows.append((y, dd, t.hour, t.month, dd.weekday() >= 5 or dd in ft, h['preis'][i], h['last'][i] / 1000, (h['wind_an'][i] + h['wind_see'][i]) / 1000, h['solar'][i] / 1000,
                     (h['handel'][i] / 1000) if np.isfinite(h['handel'][i]) else np.nan))
A = np.array([[r[0], r[2], r[3], r[4], r[5], r[6], r[7], r[8], r[9]] for r in rows], float)
datum = [r[1] for r in rows]
# Gaspreis je Stunde (letzter bekannter Tageswert)
tage_ttf = sorted(ttf); import bisect
gas_h = np.array([ttf[tage_ttf[max(0, bisect.bisect_right(tage_ttf, d) - 1)]] if tage_ttf and d >= tage_ttf[0] else np.nan for d in datum])
J, HH, MO, FREI, PREIS, LAST, WIND, SOLAR, IMP = A.T
ok = np.isfinite(PREIS) & np.isfinite(LAST) & np.isfinite(WIND) & np.isfinite(SOLAR)


def ols(y, X):
    b, *_ = np.linalg.lstsq(X, y, rcond=None); res = y - X @ b; n, p = X.shape
    s2 = res @ res / (n - p); se = np.sqrt(np.diag(s2 * np.linalg.pinv(X.T @ X))); r2 = 1 - res @ res / ((y - y.mean()) @ (y - y.mean()))
    return b, se, r2


def dummies(v, werte):
    return np.column_stack([(v == w).astype(float) for w in werte[1:]])


# ── A) Merit-Order-Effekt je Jahr ──
mo_eff = {}
for y in JAHRE:
    m = ok & (J == y) & np.isfinite(gas_h)
    if m.sum() < 2000: continue
    X = np.column_stack([np.ones(m.sum()), WIND[m], SOLAR[m], LAST[m], gas_h[m], FREI[m], dummies(HH[m], list(range(24))), dummies(MO[m], list(range(1, 13)))])
    b, se, r2 = ols(PREIS[m], X)
    mo_eff[y] = {'wind': r1(b[1], 2), 'wind_se': r1(se[1], 2), 'solar': r1(b[2], 2), 'solar_se': r1(se[2], 2), 'last': r1(b[3], 2), 'gas': r1(b[4], 2), 'frei': r1(b[5], 1), 'r2': r1(r2, 2), 'n': int(m.sum())}
    if y == LETZT:   # für den Preis-Schätzer
        out['schaetzer'] = {'b0': r1(b[0], 3), 'wind': r1(b[1], 3), 'solar': r1(b[2], 3), 'last': r1(b[3], 3), 'gas': r1(b[4], 3), 'frei': r1(b[5], 3),
                            'stunde': [0] + [r1(v, 2) for v in b[6:29]], 'monat': [0] + [r1(v, 2) for v in b[29:40]], 'jahr': y,
                            'mittel': {'wind': r1(WIND[m].mean()), 'solar': r1(SOLAR[m].mean()), 'last': r1(LAST[m].mean()), 'gas': r1(gas_h[m].mean())}}
out['merit'] = mo_eff
print('Merit', {y: (v['wind'], v['solar'], v['gas']) for y, v in mo_eff.items()})

# ── Tagestabelle ──
tag = collections.defaultdict(lambda: collections.defaultdict(list))
for i, d in enumerate(datum):
    if ok[i]:
        for k, v in (('p', PREIS[i]), ('l', LAST[i]), ('w', WIND[i]), ('s', SOLAR[i]), ('imp', IMP[i])): tag[d][k].append(v)
tage = sorted(d for d in tag if len(tag[d]['p']) >= 20)
Td = {k: np.array([np.nanmean(tag[d][k]) for d in tage]) for k in ('p', 'l', 'w', 's', 'imp')}
Td['gas'] = np.array([ttf[tage_ttf[max(0, bisect.bisect_right(tage_ttf, d) - 1)]] if d >= tage_ttf[0] else np.nan for d in tage])
Td['t'] = np.array([temp.get(d, np.nan) for d in tage])
Td['frei'] = np.array([float(d.weekday() >= 5 or d in feiertage(d.year)) for d in tage])
Td['mo'] = np.array([d.month for d in tage]); Td['j'] = np.array([d.year for d in tage])

# ── B) Kopplung Strom an Gas: gleitende Steigung (180 Tage) ──
roll = []
for i in range(180, len(tage), 7):
    s = slice(i - 180, i); g, p, w, s_ = Td['gas'][s], Td['p'][s], Td['w'][s], Td['s'][s]
    m = np.isfinite(g) & np.isfinite(p)
    if m.sum() < 120: continue
    X = np.column_stack([np.ones(m.sum()), g[m], w[m] + s_[m], Td['l'][s][m]])
    b, se, r2 = ols(p[m], X)
    roll.append([tage[i - 1].isoformat(), r1(b[1], 2), r1(se[1], 2)])
out['gaskopplung'] = roll

# ── M) Wasserfall: warum ist Strom teurer als 2019? ──
m = np.isfinite(Td['gas']) & np.isfinite(Td['p']) & (Td['j'] >= 2019) & (Td['j'] <= LETZT)
X = np.column_stack([np.ones(m.sum()), Td['gas'][m], Td['w'][m] + Td['s'][m], Td['l'][m], Td['frei'][m], dummies(Td['mo'][m], list(range(1, 13)))])
b, se, r2 = ols(Td['p'][m], X)
def mittel(k, y): mm = m & (Td['j'] == y); return float(np.nanmean(Td[k][mm]))
p0, p1 = mittel('p', 2019), mittel('p', LETZT)
gas_e = b[1] * (mittel('gas', LETZT) - mittel('gas', 2019))
ee_e = b[2] * ((mittel('w', LETZT) + mittel('s', LETZT)) - (mittel('w', 2019) + mittel('s', 2019)))
last_e = b[3] * (mittel('l', LETZT) - mittel('l', 2019))
out['wasserfall'] = {'von': 2019, 'bis': LETZT, 'p0': r1(p0), 'p1': r1(p1), 'gas': r1(gas_e), 'ee': r1(ee_e), 'last': r1(last_e), 'rest': r1(p1 - p0 - gas_e - ee_e - last_e), 'r2': r1(r2, 2),
                     'b_gas': r1(b[1], 2), 'b_ee': r1(b[2], 2), 'gas0': r1(mittel('gas', 2019)), 'gas1': r1(mittel('gas', LETZT)), 'ee0': r1(mittel('w', 2019) + mittel('s', 2019)), 'ee1': r1(mittel('w', LETZT) + mittel('s', LETZT))}
print('Wasserfall', out['wasserfall'])

# ── C) Temperaturempfindlichkeit des Stromverbrauchs ──
temp_eff = {}
for y in JAHRE:
    mm = (Td['j'] == y) & np.isfinite(Td['t']) & (Td['t'] < 15) & (Td['frei'] == 0)
    if mm.sum() < 60: continue
    X = np.column_stack([np.ones(mm.sum()), Td['t'][mm]])
    b, se, r2 = ols(Td['l'][mm], X)
    temp_eff[y] = {'b': r1(-b[1], 3), 'se': r1(se[1], 3), 'n': int(mm.sum())}
# Punkte zum Zeigen: Werktage, zwei Jahre
pkt = {}
for y in (2016, LETZT):
    mm = (Td['j'] == y) & np.isfinite(Td['t']) & (Td['frei'] == 0)
    pkt[y] = [[r1(Td['t'][i]), r1(Td['l'][i])] for i in np.where(mm)[0]]
out['temp'] = {'eff': temp_eff, 'punkte': pkt}
print('Temp', temp_eff)

# ── D) Wind/Sonne und Stromhandel ──
handel = {}
for y in [y for y in (2015, 2019, 2022, LETZT) if y in H]:
    mm = ok & (J == y) & np.isfinite(IMP); x = WIND[mm] + SOLAR[mm]; v = IMP[mm]
    kk = np.arange(0, 85, 5); mi = []
    for i in range(len(kk) - 1):
        s = (x >= kk[i]) & (x < kk[i + 1]); mi.append(r1(v[s].mean()) if s.sum() > 30 else None)
    b, se, r2 = ols(v, np.column_stack([np.ones(mm.sum()), x, LAST[mm]]))
    handel[y] = {'mitte': mi, 'b': r1(b[1], 3), 'r2': r1(r2, 2)}
out['handel'] = {'kanten': list(range(0, 85, 5)), 'jahre': handel}

# ── E) Wahrscheinlichkeit negativer Preise ──
neg = {}
for y in [y for y in (2019, 2023, LETZT, HEUTE.year) if y in H]:
    mm = ok & (J == y); x = (WIND[mm] + SOLAR[mm]) / LAST[mm] * 100; p = PREIS[mm] < 0; fr = FREI[mm] == 1
    kk = np.arange(0, 135, 10); r = {'werktag': [], 'frei': []}
    for i in range(len(kk) - 1):
        s = (x >= kk[i]) & (x < kk[i + 1])
        for nm, f in (('werktag', ~fr), ('frei', fr)):
            q = s & f; r[nm].append(r1(p[q].mean() * 100) if q.sum() >= 15 else None)
    neg[y] = r
out['negativ'] = {'kanten': list(range(0, 135, 10)), 'jahre': neg}

# ── F) Atomausstieg 15.4.2023: Importe vorher/nachher, bereinigt ──
grenze = dt.date(2023, 4, 15)
mm = np.array([dt.date(2022, 4, 15) <= d < dt.date(2024, 4, 15) for d in tage]) & np.isfinite(Td['imp']) & np.isfinite(Td['gas'])
nach = np.array([d >= grenze for d in tage], float)
X = np.column_stack([np.ones(mm.sum()), nach[mm], Td['w'][mm], Td['s'][mm], Td['l'][mm], Td['gas'][mm], Td['frei'][mm], dummies(Td['mo'][mm], list(range(1, 13)))])
b, se, r2 = ols(Td['imp'][mm], X)
roh_vor = float(np.nanmean(Td['imp'][mm & (nach == 0)])); roh_nach = float(np.nanmean(Td['imp'][mm & (nach == 1)]))
Xp = np.column_stack([np.ones(mm.sum()), nach[mm], Td['w'][mm], Td['s'][mm], Td['l'][mm], Td['gas'][mm], Td['frei'][mm], dummies(Td['mo'][mm], list(range(1, 13)))])
b2, se2, r22 = ols(Td['p'][mm], Xp)
monat = collections.defaultdict(list)
for i in np.where(np.isfinite(Td['imp']) & (Td['j'] >= 2021))[0]: monat[tage[i].strftime('%Y-%m')].append(Td['imp'][i])
out['atom'] = {'roh_vor': r1(roh_vor, 2), 'roh_nach': r1(roh_nach, 2), 'effekt': r1(b[1], 2), 'se': r1(se[1], 2), 'r2': r1(r2, 2),
               'preis_eff': r1(b2[1], 1), 'preis_se': r1(se2[1], 1), 'monate': sorted(monat), 'imp': [r1(np.mean(monat[k]), 2) for k in sorted(monat)]}
print('Atom', out['atom']['roh_vor'], out['atom']['roh_nach'], out['atom']['effekt'], out['atom']['se'], out['atom']['preis_eff'])

# ── N) Windjahr und Sonnenjahr ──
kz = lade('kennzahlen.json')['data']['years']
out['wetterjahr'] = {'wind': {y['year']: y.get('flh_wind_on') for y in kz if not y.get('partial')}, 'solar': {y['year']: y.get('flh_solar') for y in kz if not y.get('partial')}}

# ── Kreise: E-Autos, Balkonkraftwerke, Speicherquote ──
vo = lade('vor_ort.json')['data']['kreise']; st = lade('kreise_struktur.json')['kreise']
K = []
for nuts, k in vo.items():
    s = st.get(k['ags'], {})
    if not k.get('ew') or not s.get('wo') or not k.get('pkw') or not s.get('eink'): continue
    K.append({'n': re.sub(r', (Stadt|kreisfreie Stadt|Landeshauptstadt|Stadtkreis|Freie und Hansestadt)$', '', k['name']), 'stadt': 'Stadt' in (k.get('art') or '') or 'Stadtkreis' in (k.get('art') or ''),
              'bev': k['bev'] / k['pkw'] * 100 if k.get('bev') is not None else None, 'eink': s['eink'], 'lade': (k.get('lade_lp') or 0) / k['ew'] * 10000,
              'eigen': (s.get('geb_12') or 0) / s['geb'] * 100 if s.get('geb') else None, 'dichte': math.log(k['ew'] / k['km2']), 'etq': s.get('etq'),
              'balkon': k['balkon_n'] / k['ew'] * 1000 if k.get('z_balkon') else None, 'miete': 100 - s['etq'] if s.get('etq') else None,
              'speicherq': k['speicher_n'] / k['solar_n'] * 100 if k.get('z_speicher') and k.get('solar_n') else None, 'pendler': s.get('ausp'), 'diesel': s.get('pkw_diesel')})


def std_ols(namen, ziel, rows_):
    R = [r for r in rows_ if r[ziel] is not None and all(r[n] is not None for n, _ in namen)]
    y = np.array([r[ziel] for r in R]); X = np.array([[r[n] for n, _ in namen] for r in R])
    Xs = (X - X.mean(0)) / X.std(0); ys = (y - y.mean()) / y.std()
    b, se, r2 = ols(ys, np.column_stack([np.ones(len(ys)), Xs]))
    return {'koef': [{'name': l, 'b': r1(b[i + 1], 3), 'lo': r1(b[i + 1] - 1.96 * se[i + 1], 3), 'hi': r1(b[i + 1] + 1.96 * se[i + 1], 3)} for i, (n, l) in enumerate(namen)], 'r2': r1(r2, 3), 'n': len(R)}


out['ev'] = std_ols([('eink', 'Einkommen'), ('lade', 'Ladepunkte je Einwohner'), ('eigen', 'Anteil Eigenheime'), ('dichte', 'Siedlungsdichte (log)'), ('pendler', 'Auspendler'), ('diesel', 'Diesel-Anteil der Pkw')], 'bev', K)
bk = [k for k in K if k['balkon'] is not None and k['miete'] is not None]
xb, yb = np.array([k['miete'] for k in bk]), np.array([k['balkon'] for k in bk])
mb, cb = np.polyfit(xb, yb, 1)
out['balkon'] = {'punkte': [{'n': k['n'], 'x': r1(k['miete']), 'y': r1(k['balkon']), 's': k['stadt']} for k in bk], 'm': r1(mb, 3), 'c': r1(cb, 2), 'r': r1(np.corrcoef(xb, yb)[0, 1], 2)}
sq = [k for k in K if k['speicherq'] is not None]
xs_, ys_ = np.array([k['eink'] for k in sq]), np.array([k['speicherq'] for k in sq])
ms, cs = np.polyfit(xs_, ys_, 1)
out['speicher'] = {'punkte': [{'n': k['n'], 'x': r1(k['eink'], 0), 'y': r1(k['speicherq']), 's': k['stadt']} for k in sq], 'm': r1(ms, 4), 'c': r1(cs, 2), 'r': r1(np.corrcoef(xs_, ys_)[0, 1], 2)}
print('EV r2', out['ev']['r2'], 'Balkon r', out['balkon']['r'], len(bk), 'Speicher r', out['speicher']['r'])

out['letzt'] = LETZT; out['stand'] = HEUTE.isoformat()
json.dump(out, open(os.path.join(HIER, 'daten5.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten5.json')) // 1024, 'KB')
