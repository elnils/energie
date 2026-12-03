"""Daten für die schlanke Analytics-Seite: Verlaufsreihen aus dem Dashboard-Abruf (Tageskennzahlen, Spritpreise,
Rohstoffpreise, Börsenstrom je Monat) plus das bereits Aufbereitete aus daten11.json."""
import json, os, datetime as dt, collections
H = os.path.dirname(os.path.abspath(__file__)); DD = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data'
def lade(f): d = json.load(open(os.path.join(DD, f))); return d.get('data', d), d.get('updated')
D = json.load(open(os.path.join(H, 'daten11.json'))); V = {}
# Tageskennzahlen 2015 bis heute
k, _ = lade('kennzahlen_tage.json'); J = k['jahre']; jahre = sorted(J)
def kum(a, b):
    s1 = s2 = 0; o = []
    for x, y in zip(a, b):
        s1 += x or 0; s2 += y or 0; o.append(round(s1 / s2 * 100, 2) if s2 else None)
    return o
V['ee_kum'] = {j: [round(x, 1) if x is not None else None for x in kum(J[j]['ee'], J[j]['last'])] for j in jahre}
V['ee_kum_n'] = {j: len(J[j]['ee']) for j in jahre}
V['neg_kum'] = {j: [round(sum(J[j]['neg_h'][:i + 1])) for i in range(len(J[j]['neg_h']))] for j in jahre}
V['ee_jahr'] = {j: round(sum(J[j]['ee']) / sum(J[j]['last']) * 100, 1) for j in jahre}
V['neg_jahr'] = {j: sum(J[j]['neg_h']) for j in jahre}
V['preis_jahr'] = {j: round(sum(J[j]['preis_h']) / sum(J[j]['h']), 1) for j in jahre}
# Börsenstrom Monatsmittel
e, _ = lade('energy_charts.json'); pm = e['price_de_monthly']; mo = collections.defaultdict(list)
for u, p in zip(pm['unix_seconds'], pm['price']):
    if p is not None: t = dt.datetime.fromtimestamp(u, dt.timezone.utc); mo[f'{t.year}-{t.month:02d}'].append(p)
V['strom_monat'] = [[m, round(sum(v) / len(v), 1)] for m, v in sorted(mo.items()) if len(v) > 24 * 20]
# Rohstoffe: Wochenwerte
c, _ = lade('commodities.json')
def woche(s):
    o = {}
    for p in s:
        t = dt.datetime.fromtimestamp(p['ts'], dt.timezone.utc).date(); o[t - dt.timedelta(days=t.weekday())] = p['v']
    return [[d.isoformat(), round(v, 2)] for d, v in sorted(o.items()) if d.year >= 2019]
V['ttf'] = woche(c['ttf_eu_proxy']['series']); V['brent'] = woche(c['brent_crude']['series']); V['kohle'] = woche(c['coal_atw']['series'])
# Spritpreise (Tageswerte seit Abrufbeginn)
V['sprit_tag'] = [[r['date'], r['e5_avg'], r['e10_avg'], r['diesel_avg']] for r in map(json.loads, open(os.path.join(DD, 'history', 'fuel.jsonl'))) if r.get('e10_avg')]
# Gasspeicher EU-Länder aktuell
g = [json.loads(l) for l in open(os.path.join(DD, 'history', 'gas_storage.jsonl'))]; last = g[-1]; vor = next((r for r in g if r['date'] >= (dt.date.fromisoformat(last['date']) - dt.timedelta(days=30)).isoformat()), g[0])
V['gas_laender'] = {k[:-4]: [last[k], vor.get(k)] for k in last if k.endswith('_pct')}; V['gas_laender_datum'] = [last['date'], vor['date']]
D['verlauf'] = V
json.dump(D, open(os.path.join(H, 'daten13.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(H, 'daten13.json')) // 1024, 'KB', V['ee_jahr'], V['neg_jahr'], V['strom_monat'][-2:], V['ttf'][-1], V['sprit_tag'][-1], V['gas_laender'])
