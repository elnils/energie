"""Ausbau und Planung: Schnappschuss aus data/mastr_ausbau.json.

ausbau.json      für „Netz und Anlagen“: nur Summen (geplante Anlagen, Großspeicher je Jahr, Solarparks,
                 Windflotte, Dachanlagen, Notstrom), ohne Einzelanlagen.
ausbau_karte.json für die Gemeindekarte: geplante Anlagen (ohne Windräder an Land) und Großspeicher als Punkte, Solarparks
                 und geplante Anlagen je Gemeinde.

Beide Seiten zeigen zuerst den Schnappschuss und laden danach data/mastr_ausbau.json neu
(wöchentlich aktualisiert, scripts/fetchers/mastr_ausbau.py). Die Felder heißen in Schnappschuss und Datei gleich.
"""
import os, json
h = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.normpath(os.path.join(h, '..', '..'))
D = json.load(open(os.path.join(REPO, 'data', 'mastr_ausbau.json')))['data']
seite = {k: D[k] for k in ('planung_summen', 'speicher_jahre', 'arten', 'vornutzung', 'wind', 'dach', 'notstrom', 'stand', 'quelle', 'hinweis') if k in D}
seite['solarparks'] = {k: v for k, v in D['solarparks'].items() if k != 'gemeinde'}
json.dump(seite, open(os.path.join(h, 'ausbau.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
# Karte: Einzelanlagen ohne Betreiber (kommt live nach), Namen gekürzt
kurz = lambda z: [z[0][:48], *z[1:11], '']
# Windräder an Land (über 8.000 Punkte) nicht einbetten: Sie kommen beim Öffnen der Ebene aus der laufenden Datei. Die Zählung je Gemeinde bleibt drin.
gem = {}
for z in D['planung']:
    if z[5]:
        g = gem.setdefault(z[5], {}).setdefault(z[1], [0, 0])
        g[0] += 1
        g[1] = round(g[1] + (z[7] or 0), 1)
karte = {'planung': [kurz(z) for z in D['planung'] if z[1] in ('ws', 'bs', 'ps', 'gas', 'pv')], 'speicher': [kurz(z) for z in D['speicher']], 'gem': gem, 'ohne_wind': True,
         'spalten': D['spalten'], 'arten': D['arten'], 'solar_gem': D['solarparks']['gemeinde'], 'stand': D['stand'], 'quelle': D['quelle']}
json.dump(karte, open(os.path.join(h, 'ausbau_karte.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('ausbau', os.path.getsize(os.path.join(h, 'ausbau.json')) // 1024, 'KB · ausbau_karte', os.path.getsize(os.path.join(h, 'ausbau_karte.json')) // 1024, 'KB ·',
      len(karte['planung']), 'geplante Anlagen,', len(karte['speicher']), 'Großspeicher,', len(karte['solar_gem']), 'Gemeinden mit Solarparks')
