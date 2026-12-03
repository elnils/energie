"""Rechnet die Daten für die zweite Entwurfsseite. Läuft auf den Stundendaten aus hol_stunden.py
und den Dashboard-Dateien; Eurostat und Energy-Charts werden für Jahreswerte direkt abgefragt."""
import json, math, os, glob, re, datetime as dt
import numpy as np, requests

D = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/'
HIER = os.path.dirname(os.path.abspath(__file__))
ROH = os.path.join(HIER, 'roh')
lade = lambda f: json.load(open(D + f))
out = {}
r1 = lambda v, n=1: None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)

JAHRE = sorted(int(re.findall(r'de_(\d{4})', f)[0]) for f in glob.glob(os.path.join(ROH, 'de_*.npz')))
H = {}
for y in JAHRE:
    z = np.load(os.path.join(ROH, f'de_{y}.npz'))
    H[y] = {k: z[k] for k in z.files}
HEUTE = dt.date.today()
VOLL = [y for y in JAHRE if y < HEUTE.year]
LETZT = VOLL[-1]
print('Jahre', JAHRE)


def tage(a):
    n = len(a) // 24
    return a[:n * 24].reshape(n, 24)


def monat_idx(y):
    n = len(H[y]['last'])
    d0 = dt.date(y, 1, 1)
    return np.array([(d0 + dt.timedelta(hours=i)).month for i in range(n)])


# ── 9) Preis-Teppich (Tag × Stunde) und Preis-Gebirge (Monat × Stunde) ──
tep, geb = {}, {}
for y in JAHRE:
    p = tage(H[y]['preis'])
    tep[y] = [[None if not np.isfinite(v) else int(round(v)) for v in row] for row in p]
    mi = monat_idx(y)
    geb[y] = []
    for m in range(1, 13):
        sel = H[y]['preis'][mi == m]
        if np.isfinite(sel).sum() < 24 * 5:
            geb[y].append(None); continue
        geb[y].append([r1(np.nanmean(tage(sel)[:, h]), 0) for h in range(24)])
out['teppich'] = tep
out['gebirge'] = geb

# ── 10) Verteilung der Stundenpreise je Jahr (Ridgeline) ──
kanten = np.arange(-150, 410, 10)
rid = {}
for y in JAHRE:
    p = H[y]['preis']; p = p[np.isfinite(p)]
    c, _ = np.histogram(np.clip(p, -149.9, 399.9), kanten)
    rid[y] = {'f': [round(v / len(p) * 100, 2) for v in c], 'median': r1(np.median(p)), 'neg': r1((p < 0).mean() * 100),
              'p95': r1(np.percentile(p, 95), 0), 'p5': r1(np.percentile(p, 5), 0), 'n': int(len(p))}
out['ridge'] = {'kanten': kanten.tolist(), 'jahre': rid}

# ── 11) Die Ente: Residuallast im Tagesverlauf ──
ente = {}
for y in JAHRE:
    h = H[y]; res = (h['last'] - h['wind_an'] - h['wind_see'] - h['solar']) / 1000
    mi = monat_idx(y); ente[y] = {}
    for name, sel in [('jahr', np.ones_like(mi, bool)), ('sommer', (mi >= 4) & (mi <= 9)), ('winter', (mi <= 3) | (mi >= 10))]:
        t = tage(np.where(sel, res, np.nan))
        ente[y][name] = [r1(np.nanmean(t[:, i])) for i in range(24)]
out['ente'] = ente

# ── 12) Jahresdauerlinie der Residuallast ──
dauer = {}
for y in VOLL:
    h = H[y]; res = (h['last'] - h['wind_an'] - h['wind_see'] - h['solar']) / 1000
    res = np.sort(res[np.isfinite(res)])[::-1]
    q = np.linspace(0, len(res) - 1, 201).astype(int)
    dauer[y] = {'v': [r1(res[i]) for i in q], 'unter10': int((res < 10).sum()), 'unter0': int((res < 0).sum()), 'max': r1(res[0]), 'n': int(len(res))}
out['dauer'] = dauer

# ── 13) Energie-Uhr: mittlerer Strommix nach Uhrzeit je Monat ──
QUELLEN = [('braun', 'Braunkohle'), ('stein', 'Steinkohle'), ('gas', 'Erdgas'), ('kern', 'Kernkraft'), ('oel', 'Sonstige'),
           ('bio', 'Biomasse'), ('wasser', 'Wasserkraft'), ('wind_see', 'Wind auf See'), ('wind_an', 'Wind an Land'), ('solar', 'Solar')]
uhr = {}
for y in (2015, LETZT):
    mi = monat_idx(y); uhr[y] = {}
    for m in range(1, 13):
        sel = mi == m
        uhr[y][m] = {k: [r1(np.nanmean(tage(H[y][k][sel])[:, i]) / 1000, 2) for i in range(24)] for k, _ in QUELLEN}
        imp = np.clip(np.nan_to_num(H[y]['handel']), 0, None)
        uhr[y][m]['import'] = [r1(np.nanmean(tage(imp[sel])[:, i]) / 1000, 2) for i in range(24)]
        uhr[y][m]['last'] = [r1(np.nanmean(tage(H[y]['last'][sel])[:, i]) / 1000, 2) for i in range(24)]
out['uhr'] = {'quellen': QUELLEN, 'jahre': uhr}

# ── 14) Strommix in 100 Klötzen je Jahr ──
GRP = [('braun', 'Braunkohle'), ('stein', 'Steinkohle'), ('gas', 'Erdgas'), ('kern', 'Kernkraft'), ('oel', 'Sonstige'),
       ('bio', 'Biomasse'), ('wasser', 'Wasserkraft'), ('wind', 'Wind'), ('solar', 'Solar')]
waf = {}
for y in JAHRE:
    h = H[y]; s = {k: float(np.nansum(h[k])) for k, _ in QUELLEN}
    s['wind'] = s.pop('wind_an') + s.pop('wind_see')
    ges = sum(s[k] for k, _ in GRP)
    anteil = {k: s[k] / ges * 100 for k, _ in GRP}
    ganz = {k: int(v) for k, v in anteil.items()}
    rest = 100 - sum(ganz.values())
    for k in sorted(anteil, key=lambda k: anteil[k] - ganz[k], reverse=True)[:rest]:
        ganz[k] += 1
    waf[y] = {'kl': ganz, 'pct': {k: r1(v) for k, v in anteil.items()}, 'twh': r1(ges / 1e6, 0), 'teil': y not in VOLL}
out['waffel'] = {'gruppen': GRP, 'jahre': waf}

# ── 15) Kalender der negativen Preise (Tageswerte) ──
kt = lade('kennzahlen_tage.json')
out['kalender'] = {y: [r1(v, 0) for v in kt['jahre'][y]['neg_h']] for y in sorted(kt['jahre'])}

# ── 16) Dunkelflauten ──
streifen, episoden = {}, []
for y in JAHRE:
    h = H[y]; ws = (h['wind_an'] + h['wind_see'] + h['solar']); last = h['last']
    t_ws, t_l = tage(ws), tage(last)
    streifen[y] = [r1(np.nansum(a) / np.nansum(b) * 100, 0) if np.isfinite(b).sum() > 12 else None for a, b in zip(t_ws, t_l)]
    # gleitendes 24-h-Mittel des Anteils Wind+Solar an der Last
    k = np.ones(24) / 24
    a = np.convolve(np.nan_to_num(ws), k, 'same'); b = np.convolve(np.nan_to_num(last), k, 'same')
    anteil = np.where(b > 0, a / b, np.nan)
    flaute = anteil < 0.10
    i = 0; n = len(flaute)
    while i < n:
        if flaute[i]:
            j = i
            while j < n and flaute[j]: j += 1
            if j - i >= 24:
                start = dt.datetime(y, 1, 1) + dt.timedelta(hours=i)
                episoden.append({'start': start.strftime('%Y-%m-%d %H'), 'h': int(j - i), 'anteil': r1(np.nanmean(anteil[i:j]) * 100),
                                 'preis': r1(np.nanmean(h['preis'][i:j]), 0), 'last': r1(np.nanmean(last[i:j]) / 1000, 0)})
            i = j
        else:
            i += 1
episoden.sort(key=lambda e: -e['h'])
out['flaute'] = {'streifen': streifen, 'episoden': episoden[:12], 'je_jahr': {y: sum(e['h'] for e in episoden if e['start'][:4] == str(y)) for y in JAHRE}}

# ── 17) Jahresrad Wind und Solar (GWh je Tag, 7-Tage-Mittel) ──
rad = {}
for y in (2015, LETZT):
    h = H[y]
    glatt = lambda v: np.convolve(np.r_[v[-3:], v, v[:3]], np.ones(7) / 7, 'valid')
    rad[y] = {'solar': [r1(v, 0) for v in glatt(tage(h['solar']).sum(1) / 1000)],
              'wind': [r1(v, 0) for v in glatt(tage(h['wind_an'] + h['wind_see']).sum(1) / 1000)],
              'last': [r1(v, 0) for v in glatt(tage(h['last']).sum(1) / 1000)]}
out['rad'] = rad

# ── 18) Batteriespeicher: Preisspanne je Tag und einfacher Erlös ──
bat = {}
for y in JAHRE:
    p = tage(H[y]['preis']); p = p[np.isfinite(p).all(1)]
    s = np.sort(p, 1)
    spanne = s[:, -1] - s[:, 0]
    erl = np.clip(0.85 * s[:, -2:].sum(1) - s[:, :2].sum(1), 0, None)          # 1 MW / 2 MWh, ein Zyklus je Tag
    q = np.percentile(spanne, [10, 25, 50, 75, 90])
    bat[y] = {'q': [r1(v, 0) for v in q], 'erl': r1(erl.sum() / 1000 * 365 / len(p), 0), 'tage': int(len(p)), 'max': r1(spanne.max(), 0)}
out['batterie'] = bat

# ── 21) Preis gegen Anteil Wind + Solar (Dichte) ──
xk = np.arange(0, 125, 5); yk = np.arange(-100, 310, 10)
dichte = {}
for y in [j for j in (2019, 2023, LETZT, HEUTE.year) if j in H]:
    h = H[y]; x = (h['wind_an'] + h['wind_see'] + h['solar']) / h['last'] * 100; p = h['preis']
    ok = np.isfinite(x) & np.isfinite(p)
    c, _, _ = np.histogram2d(np.clip(x[ok], 0, 119.9), np.clip(p[ok], -99.9, 299.9), [xk, yk])
    med = []
    for i in range(len(xk) - 1):
        sel = ok & (x >= xk[i]) & (x < xk[i + 1])
        med.append(r1(np.median(p[sel]), 0) if sel.sum() >= 20 else None)
    dichte[y] = {'c': c.astype(int).tolist(), 'med': med, 'n': int(ok.sum())}
out['dichte'] = {'xk': xk.tolist(), 'yk': yk.tolist(), 'jahre': dichte}

# ── 22) Preiskorrelation zwischen Gebotszonen ──
zf = sorted(glob.glob(os.path.join(ROH, 'zonen_*.npz')))
if zf:
    z = np.load(zf[-1]); namen = [k for k in z.files if np.isfinite(z[k]).sum() > 4000]
    M = np.vstack([z[k] for k in namen]); ok = np.isfinite(M).all(0); M = M[:, ok]
    C = np.corrcoef(M)
    # Reihenfolge: einfache hierarchische Clusterung (mittlere Verknüpfung)
    cl = [[i] for i in range(len(namen))]
    while len(cl) > 1:
        best = None
        for a in range(len(cl)):
            for b in range(a + 1, len(cl)):
                d = np.mean([1 - C[i, j] for i in cl[a] for j in cl[b]])
                if best is None or d < best[0]: best = (d, a, b)
        _, a, b = best
        A, B = cl[a], cl[b]
        p, q = max([(A, B), (A, B[::-1]), (A[::-1], B), (A[::-1], B[::-1])], key=lambda o: C[o[0][-1], o[1][0]])
        neu = p + q
        cl = [c for k, c in enumerate(cl) if k not in (a, b)] + [neu]
    ordn = cl[0]
    out['korr'] = {'zonen': [namen[i] for i in ordn], 'r': [[r1(C[i, j], 2) for j in ordn] for i in ordn],
                   'mittel': {namen[i]: r1(np.mean(z[namen[i]][ok])) for i in ordn}, 'stunden': int(ok.sum()), 'jahr': int(re.findall(r'(\d{4})', zf[-1])[-1])}

# ── 23) Stromhandel Deutschlands mit den Nachbarn ──
NAME_ISO = {'France': 'FR', 'Netherlands': 'NL', 'Belgium': 'BE', 'Luxembourg': 'LU', 'Switzerland': 'CH', 'Austria': 'AT', 'Czech Republic': 'CZ',
            'Czechia': 'CZ', 'Poland': 'PL', 'Denmark': 'DK', 'Sweden': 'SE', 'Norway': 'NO'}
handel = {}
for f in sorted(glob.glob(os.path.join(ROH, 'handel_*.json'))):
    y = int(re.findall(r'(\d{4})', f)[-1]); d = json.load(open(f))
    handel[y] = {NAME_ISO[k]: v for k, v in d.items() if k in NAME_ISO}
eu = lade('geo/europa.json')


def schwerpunkt(dpath):
    best = None
    for ring in re.findall(r'M([^MZ]+)Z?', dpath):
        pts = np.array([[float(a) for a in p.split(',')] for p in ring.strip().split('L') if p.strip()])
        if len(pts) < 3: continue
        x, y = pts[:, 0], pts[:, 1]; a = 0.5 * np.sum(x * np.roll(y, -1) - np.roll(x, -1) * y)
        if abs(a) < 1e-9: continue
        cx = np.sum((x + np.roll(x, -1)) * (x * np.roll(y, -1) - np.roll(x, -1) * y)) / (6 * a)
        cy = np.sum((y + np.roll(y, -1)) * (x * np.roll(y, -1) - np.roll(x, -1) * y)) / (6 * a)
        if best is None or abs(a) > best[0]: best = (abs(a), cx, cy)
    return [round(best[1], 1), round(best[2], 1)] if best else None


LAENDER_KARTE = ['DE', 'FR', 'NL', 'BE', 'LU', 'CH', 'AT', 'CZ', 'PL', 'DK', 'SE', 'NO', 'IT', 'ES', 'UK', 'SK', 'HU', 'SI', 'LT', 'LV', 'EE', 'FI', 'PT', 'IE', 'HR']
out['handel'] = {'jahre': handel, 'geo': {k: eu['shapes'][k]['d'] for k in LAENDER_KARTE if k in eu['shapes']},
                 'mitte': {k: schwerpunkt(eu['shapes'][k]['d']) for k in ['DE', 'FR', 'NL', 'BE', 'LU', 'CH', 'AT', 'CZ', 'PL', 'DK', 'SE', 'NO']},
                 'w': float(eu['width']), 'h': float(eu['height'])}
# Korrekturen für Länder mit weit entfernten Schwerpunkten (Norwegen, Schweden: Südteil)
for k, (dx, dy) in {'NO': (0, 0), 'SE': (0, 0)}.items():
    pass

# ── 19) Merit Order: installierte Leistung und Brennstoffpreise ──
S = requests.Session()
try:
    ip = S.get('https://api.energy-charts.info/installed_power', params={'country': 'de', 'time_step': 'yearly', 'installation_decommission': 'false'}, timeout=60).json()
    jahre_ip = [int(t) for t in ip['time']]
    cap = {}
    for p in ip['production_types']:
        werte = [(j, v) for j, v in zip(jahre_ip, p['data']) if v is not None and j <= HEUTE.year]
        if werte: cap[p['name']] = werte[-1]
    out['merit_cap'] = {k: [j, round(v, 2)] for k, (j, v) in cap.items()}
except Exception as e:
    print('installed_power fehlt', e)
com = lade('commodities.json'); com = com.get('data', com)
fx = lade('fx.json')['data']['lang']; usd = fx['kurse']['USD'][-1]
letzt = lambda k: com[k]['series'][-1]['v']
out['merit_preise'] = {'gas': r1(letzt('ttf_eu_proxy')), 'kohle_usd_t': r1(letzt('coal_atw')), 'brent_usd': r1(letzt('brent_crude')), 'usd': round(usd, 4),
                       'kohle': r1(letzt('coal_atw') / usd / 8.14), 'oel': r1(letzt('brent_crude') / usd / 1.7),
                       'last_mittel': r1(np.nanmean(H[LETZT]['last']) / 1000), 'last_max': r1(np.nanmax(H[LETZT]['last']) / 1000),
                       'last_min': r1(np.nanmin(H[LETZT]['last']) / 1000)}

# ── 20) Kannibalisierung: Marktwertfaktor Solar gegen Solaranteil ──
kz = lade('kennzahlen.json')['data']['years']
kan = {'DE': [{'j': y['year'], 'x': r1(y['solar_twh'] / y['load_twh'] * 100), 'y': r1(y['mvf_solar'], 3)} for y in kz if y.get('mvf_solar') and y.get('load_twh')]}
LNAME = {'AT': 'Österreich', 'BE': 'Belgien', 'CH': 'Schweiz', 'CZ': 'Tschechien', 'DK': 'Dänemark', 'ES': 'Spanien', 'FR': 'Frankreich',
         'IT': 'Italien', 'NL': 'Niederlande', 'NO': 'Norwegen', 'PL': 'Polen', 'SE': 'Schweden', 'DE': 'Deutschland'}
for iso in LNAME:
    if iso == 'DE': continue
    j = json.load(open(D + f'laender/{iso.lower()}_jahre.json'))['data']
    kan[iso] = [{'j': y['year'], 'x': r1(y['solar_twh'] / y['load_twh'] * 100), 'y': r1(y['mvf_solar'], 3)} for y in j['years']
                if y.get('mvf_solar') and y.get('load_twh') and y.get('solar_twh') and y['solar_twh'] > 0.3]
out['kannibal'] = {'reihen': kan, 'namen': LNAME}

# ── 33) Rangliste Erneuerbare ──
bump = {}
for iso in LNAME:
    j = kz if iso == 'DE' else json.load(open(D + f'laender/{iso.lower()}_jahre.json'))['data']['years']
    bump[iso] = {y['year']: r1(y['ren_share_load']) for y in j if y.get('ren_share_load') and not y.get('partial')}
out['bump'] = {'werte': bump, 'namen': LNAME}

# ── 24) Gasspeicher-Fächer ──
gs = lade('gas_storage_history.json')['data']['countries']['de']['rows']
fuell = {r[0]: r[1] for r in gs if r[1] is not None}
letzt_tag = max(fuell); heute = dt.date.fromisoformat(letzt_tag)
ende = dt.date(heute.year + (1 if heute.month >= 4 else 0), 4, 1)
tage_n = (ende - heute).days
pfade = {}
for y in range(2017, heute.year):
    t0 = dt.date(y, heute.month, heute.day) if not (heute.month == 2 and heute.day == 29) else dt.date(y, 2, 28)
    a = fuell.get(t0.isoformat())
    if a is None: continue
    pf = []
    for i in range(tage_n + 1):
        v = fuell.get((t0 + dt.timedelta(days=i)).isoformat())
        pf.append(None if v is None else round(fuell[letzt_tag] + v - a, 2))
    if sum(v is not None for v in pf) > tage_n * 0.9:
        pfade[y] = pf
mat = np.array([[np.nan if v is None else v for v in p] for p in pfade.values()])
fach = {q: [r1(np.nanpercentile(mat[:, i], q)) for i in range(mat.shape[1])] for q in (0, 25, 50, 75, 100)}
bisher = [[d, v] for d, v in sorted(fuell.items()) if d >= f'{heute.year - (0 if heute.month >= 4 else 1)}-04-01']
vorjahr = [[d, v] for d, v in sorted(fuell.items()) if f'{heute.year - (1 if heute.month >= 4 else 2)}-04-01' <= d < f'{heute.year - (0 if heute.month >= 4 else 1)}-04-01']
out['facher'] = {'heute': letzt_tag, 'stand': fuell[letzt_tag], 'ende': ende.isoformat(), 'pfade': pfade, 'fach': fach, 'bisher': bisher, 'vorjahr': vorjahr}

# ── Kreise: 3D-Karte, Bienenschwarm, Steckbrief, Heizungs-Treemap ──
vo = lade('vor_ort.json')['data']['kreise']; st = lade('kreise_struktur.json')['kreise']; geo = lade('geo/kreise.json')
kr = {}
for nuts, k in vo.items():
    s = st.get(k['ags'], {})
    if not k.get('ew') or nuts not in geo['shapes']: continue
    ew = k['ew']
    name = re.sub(r', (Stadt|kreisfreie Stadt|Kreisfreie Stadt|Landeshauptstadt|Stadtkreis|Freie und Hansestadt|Wissenschaftsstadt|Universitätsstadt)$', '', k['name']).replace('Freie Hansestadt ', '')
    wo = s.get('wo') or 0
    kr[nuts] = {'n': name, 'l': k['land'], 'xy': schwerpunkt(geo['shapes'][nuts]['d']), 'ew': ew,
                'solar': r1(k['solar_n'] / ew * 1000) if k.get('z_solar') else None, 'balkon': r1(k['balkon_n'] / ew * 1000) if k.get('z_balkon') else None,
                'speicher': r1(k['speicher_n'] / ew * 1000) if k.get('z_speicher') else None, 'wind': r1((k.get('wind_mw') or 0) / k['km2'] * 100, 0),
                'bio': r1((k.get('bio_mw') or 0) * 1000 / ew * 1000, 0),
                'lade': r1((k.get('lade_lp') or 0) / ew * 10000), 'bev': r1((k.get('bev') or 0) / k['pkw'] * 100) if k.get('pkw') else None,
                'wp': r1((s.get('wo_wp') or 0) / wo * 100) if wo else None, 'fw': r1((s.get('wo_fw') or 0) / wo * 100) if wo else None,
                'gas': r1((s.get('wo_gas') or 0) / wo * 100) if wo else None, 'oel': r1((s.get('wo_oel') or 0) / wo * 100) if wo else None,
                'eink': r1(s.get('eink'), 0), 'etq': r1(s.get('etq')), 'alt': r1((s.get('wo_alt') or 0) / s['wo_bj'] * 100) if s.get('wo_bj') else None,
                'dichte': r1(ew / k['km2'], 0), 'wofl': r1(s.get('wofl'))}
out['kreise'] = kr
out['kreise_geo'] = {'w': geo['width'], 'h': geo['height'], 'laender': geo.get('laender', '')}
# Heizungsarten je Bundesland (Wohnungen)
HZ = [('wo_gas', 'Gas'), ('wo_oel', 'Heizöl'), ('wo_fw', 'Fernwärme'), ('wo_wp', 'Wärmepumpe'), ('wo_holz', 'Holz/Pellets'), ('wo_strom', 'Strom direkt'), ('wo_kohle', 'Kohle')]
bl = {}
for nuts, k in vo.items():
    s = st.get(k['ags'], {})
    if not s.get('wo'): continue
    b = bl.setdefault(k['land'], {c: 0 for c, _ in HZ} | {'wo': 0})
    for c, _ in HZ: b[c] += s.get(c) or 0
    b['wo'] += s['wo']
out['heizung'] = {'arten': HZ, 'laender': bl}

# ── Eurostat: Energiebilanz (Sankey) und Inflationsbeiträge ──
ES = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'


def eurostat(ds, params):
    r = S.get(ES + ds, params=params, timeout=120).json()
    ids, size = r['id'], r['size']
    inv = {dim: {p: k for k, p in r['dimension'][dim]['category']['index'].items()} for dim in ids}
    res = []
    for k, v in r['value'].items():
        k = int(k); pos = []
        for sz in reversed(size):
            pos.append(k % sz); k //= sz
        pos = dict(zip(ids, reversed(pos)))
        res.append(({d: inv[d][pos[d]] for d in ids}, v))
    return res


try:
    PROD = ['C0000X0350-0370', 'P1000', 'S2000', 'O4000XBIO', 'G3000', 'N900H', 'RA000', 'W6100_6220', 'E7000', 'H8000']
    FLOW = ['GIC', 'TI_EHG_E', 'FC_IND_E', 'FC_TRA_E', 'FC_OTH_HH_E', 'FC_OTH_CP_E', 'FC_OTH_AF_E', 'FC_OTH_FISH_E', 'FC_OTH_NSP_E', 'FC_NE', 'NRG_E', 'DL']
    res = eurostat('nrg_bal_c', [('geo', 'DE'), ('unit', 'GWH'), ('lastTimePeriod', '2')] + [('siec', p) for p in PROD] + [('nrg_bal', f) for f in FLOW])
    jahr_s = max(d['time'] for d, _ in res)
    B = {}
    for d, v in res:
        if d['time'] == jahr_s: B[(d['siec'], d['nrg_bal'])] = v / 1000
    out['sankey'] = {'jahr': jahr_s, 'b': {f'{a}|{b}': round(v, 2) for (a, b), v in B.items()}}
    print('Sankey', jahr_s, len(B))
except Exception as e:
    print('Sankey fehlt', e)

try:
    ITEMS = ['CP0451', 'CP0452', 'CP0453', 'CP0454', 'CP0455', 'CP0722', 'TOTAL', 'NRG']
    raten = eurostat('prc_hicp_minr', [('geo', 'DE'), ('unit', 'RCH_A'), ('sinceTimePeriod', '2019-01')] + [('coicop18', c) for c in ITEMS])
    gew = None
    for ds in ('prc_hicp_iw', 'prc_hicp_inw'):
        try:
            gew = eurostat(ds, [('geo', 'DE'), ('sinceTimePeriod', '2019')] + [('coicop18', c) for c in ITEMS])
            if gew: print('Gewichte aus', ds); break
        except Exception as e:
            print('Gewichte', ds, e); gew = None
    if not gew:
        gew = eurostat('prc_hicp_inw', [('geo', 'DE'), ('sinceTimePeriod', '2019')] + [('coicop', c) for c in ITEMS])
    R, G = {}, {}
    for d, v in raten: R.setdefault(d['coicop18'], {})[d['time']] = v
    for d, v in gew: G.setdefault(d.get('coicop18') or d.get('coicop'), {})[d['time']] = v
    monate = sorted(R['TOTAL'])
    beitrag = {}
    for c in ITEMS[:6]:
        beitrag[c] = []
        for m in monate:
            w = G.get(c, {}).get(m[:4]) or G.get(c, {}).get(str(int(m[:4]) - 1))
            r = R.get(c, {}).get(m)
            beitrag[c].append(None if w is None or r is None else round(w / 1000 * r, 3))
    out['infl'] = {'monate': monate, 'beitrag': beitrag, 'gesamt': [R['TOTAL'].get(m) for m in monate], 'energie': [R.get('NRG', {}).get(m) for m in monate],
                   'gewicht': {c: G.get(c, {}).get(max(G.get(c, {'0': 0}))) for c in ITEMS}}
    print('Inflation', monate[-1])
except Exception as e:
    print('Inflation fehlt', e)

# ── 32) Energiekosten eines Haushalts je Jahr ──
ep = lade('eurostat_prices.json'); ep = ep.get('data', ep)
mk = lade('makro.json')['data']['series']


def halbjahr(key):
    r = {}
    for p in ep[key]['series_per_country'].get('DE', []):
        if p.get('v') is not None: r.setdefault(int(p['period'][:4]), []).append(p['v'])
    return {y: sum(v) / len(v) for y, v in r.items()}


strom, gas_p = halbjahr('electricity_household'), halbjahr('gas_household')


def jahresmittel(sid):
    r = {}
    for p in mk[sid]['series']:
        if p.get('v') is not None: r.setdefault(int(p['date'][:4]), []).append(p['v'])
    return {y: sum(v) / len(v) for y, v in r.items()}


e95, hoel = jahresmittel('de_fuel_e95'), jahresmittel('de_fuel_heating')
hh = {}
for y in range(2015, HEUTE.year + 1):
    s_ = strom.get(y) or strom.get(y - 1); g_ = gas_p.get(y) or gas_p.get(y - 1)
    hh[y] = {'strom': r1(s_, 4), 'gas': r1(g_, 4), 'benzin': r1(e95.get(y), 4), 'heizoel': r1(hoel.get(y), 4),
             'geschaetzt': {'strom': y not in strom, 'gas': y not in gas_p}}
out['haushalt'] = {'preise': hh, 'einheit_benzin': mk['de_fuel_e95'].get('unit'), 'einheit_heizoel': mk['de_fuel_heating'].get('unit')}
print('Benzin-Einheit', mk['de_fuel_e95'].get('unit'), list(e95.items())[-1], 'Heizöl', mk['de_fuel_heating'].get('unit'), list(hoel.items())[-1])

out['stand'] = HEUTE.isoformat()
out['letzt'] = LETZT
json.dump(out, open(os.path.join(HIER, 'daten2.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten2.json')) // 1024, 'KB')
