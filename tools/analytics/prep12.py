"""Aktuelle Daten aus dem Dashboard-Abruf (data/*.json) für die Kategorie „Aktuell“ im Analytics-Entwurf.
Liest nur, was das Dashboard ohnehin regelmäßig zieht. Ergänzt daten11.json um den Schlüssel 'aktuell'."""
import json, os, datetime as dt, collections
H = os.path.dirname(os.path.abspath(__file__)); DD = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data'
def lade(f): d = json.load(open(os.path.join(DD, f))); return d.get('data', d), d.get('updated')
A = {}
# 1) Strommix der letzten Tage (SMARD, Viertelstunden → Stunden, GW)
m, st = lade('smard.json'); S = m['series']
GR = {'wind': ['wind_onshore', 'wind_offshore'], 'solar': ['solar'], 'bio': ['biomass'], 'wasser': ['hydro', 'other_renewables'], 'braun': ['lignite'], 'stein': ['hard_coal'], 'gas': ['natural_gas'], 'sonst': ['other_conventional', 'pumped_storage', 'nuclear']}
std = collections.defaultdict(lambda: collections.defaultdict(list))
for g, qs in GR.items():
    for q in qs:
        for p in S.get(q, []):
            if p['v'] is not None: std[p['ts'] // 3600000][(g, q)].append(p['v'])
last = collections.defaultdict(list)
for p in S['load']:
    if p['v'] is not None: last[p['ts'] // 3600000].append(p['v'])
hs = sorted(h for h in std if h in last and len(std[h]) >= 8)[-24 * 7:]
A['mix'] = {'t0': hs[0] * 3600, 'gruppen': list(GR), 'werte': {g: [round(sum(sum(v) / len(v) for (gg, q), v in std[h].items() if gg == g) * 4 / 1000, 2) for h in hs] for g in GR},
            'last': [round(sum(last[h]) / len(last[h]) * 4 / 1000, 2) for h in hs], 'stand': st}
# 2) Börsenpreise heute und morgen (Viertelstunden, €/MWh)
d, st = lade('strom_live.json')
ts = d['preis_heute']['ts'] + (d['preis_morgen'] or {}).get('ts', []); v = d['preis_heute']['v'] + (d['preis_morgen'] or {}).get('v', [])
A['preis'] = {'ts': ts, 'v': v, 'stand': st}
# 3) Gasspeicher Deutschland: Füllstand je Jahr (Tag des Jahres)
g, st = lade('gas_storage_history.json'); rows = g['countries']['de']['rows']; J = collections.defaultdict(dict)
for r in rows:
    if r[1] is None: continue
    t = dt.date.fromisoformat(r[0]); J[t.year][t.timetuple().tm_yday] = r[1]
gs, st2 = lade('gas_storage.json')
for r in gs['gas'].get('de', {}).get('data', []) if isinstance(gs['gas'].get('de'), dict) else []:
    t = dt.date.fromisoformat(r['date']); J[t.year][t.timetuple().tm_yday] = r['fill_pct']
A['gas'] = {'jahre': {j: [[k, J[j][k]] for k in sorted(J[j]) if k % 3 == 0 or k == max(J[j])] for j in sorted(J) if j >= 2017}, 'stand': st2 or st}
# 4) Sprit und Heizöl
f, st = lade('fuel.json'); C = f['cities']
n = sum(c['count'] for c in C.values()); A['sprit'] = {'staedte': {k: [c['e5_avg'], c['e10_avg'], c['diesel_avg'], c['count']] for k, c in C.items()},
    'schnitt': [round(sum(c[x] * c['count'] for c in C.values()) / n, 3) for x in ('e5_avg', 'e10_avg', 'diesel_avg')], 'stand': st}
h, st = lade('heating_oil.json'); A['heizoel'] = {'jetzt': h['reference_price_eur_l'], 'monat': [[x['period'], x['v']] for x in h['destatis_monthly']['consumer_eur_100l']], 'stand': st}
# 5) Stromflüsse über die Grenzen (Energy-Charts, GW, + = Import)
e, st = lade('energy_charts.json'); cb = e['cbet_de']; us = cb['unix_seconds']; L = {}
for c in cb['countries']:
    if c['name'].lower() in ('sum', 'summe'): continue
    hh = collections.defaultdict(list)
    for u, x in zip(us, c['data']):
        if x is not None: hh[u // 3600].append(x)
    L[c['name']] = hh
alle = sorted(set().union(*[set(x) for x in L.values()]))[-24 * 7:]
A['handel'] = {'t0': alle[0] * 3600, 'laender': {k: [round(sum(v[h]) / len(v[h]), 2) if v.get(h) else None for h in alle] for k, v in L.items()}, 'stand': st}
D = json.load(open(os.path.join(H, 'daten11.json'))); D['aktuell'] = A
json.dump(D, open(os.path.join(H, 'daten11.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print({k: (v.get('stand'), len(json.dumps(v)) // 1024) for k, v in A.items()}, A['sprit']['schnitt'], list(A['gas']['jahre'])[-3:], len(A['preis']['v']))
