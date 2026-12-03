"""Analytics-Entwurf: Kennzahlen je Kreis und EU-Land, Gemeinde-Steckbriefe, Katalog, Zahlen für die Antwortkarten."""
import json, os
H = os.path.dirname(os.path.abspath(__file__)); lies = lambda f: json.load(open(os.path.join(H, f)))
d4, d6, d7, d8, d9, d5 = lies('daten4.json'), lies('daten6.json'), lies('daten7.json'), lies('daten8.json'), lies('daten9.json'), lies('daten5.json')
_v = json.load(open(os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/vor_ort.json')); vo = (_v.get('data') or _v)['kreise']
out = {}
# Deutschland: Kreise
out['de'] = {'geo': d6['geo'], 'vars': d6['vars'], 'kreise': d6['kreise'], 'ags': {n: v['ags'] for n, v in vo.items() if n in d6['kreise']}}
# Europa: Jahresreihen
E = d7['eu']; EUK = ['AT', 'BE', 'BG', 'CY', 'CZ', 'DE', 'DK', 'EE', 'EL', 'ES', 'FI', 'FR', 'HR', 'HU', 'IE', 'IT', 'LT', 'LU', 'LV', 'MT', 'NL', 'PL', 'PT', 'RO', 'SE', 'SI', 'SK']
EV = {'ee_strom': ['Ökostrom-Anteil am Strom', '%', 'Energie'], 'ee_ges': ['Erneuerbare am Energieverbrauch', '%', 'Energie'], 'strom_hh': ['Strompreis Haushalte', 'ct/kWh', 'Preise'],
      'strom_ind': ['Strompreis Industrie', 'ct/kWh', 'Preise'], 'gas_hh': ['Gaspreis Haushalte', 'ct/kWh', 'Preise'], 'netc': ['Netzentgelt im Strompreis', 'ct/kWh', 'Preise'],
      'abh': ['Importabhängigkeit Energie', '%', 'Versorgung'], 'kalt': ['Können Wohnung nicht warm halten', '% der Bevölkerung', 'Gesellschaft'], 'thg': ['Treibhausgase je Kopf', 't CO₂e', 'Klima'],
      'bev_neu': ['E-Autos an Neuzulassungen', '%', 'Verkehr'], 'steuer': ['Energiesteuern', '% des BIP', 'Preise'], 'prod': ['Energieproduktivität', '€ BIP je kg Öläquivalent', 'Wirtschaft'],
      'quote': ['Anbindung an Nachbarn (Netz)', '% der Kraftwerksleistung', 'Netz'], 'netzkm': ['Höchstspannungsnetz je Mio. Einw.', 'km', 'Netz']}
eu = {k: {} for k in EV}
for k in EV:
    if k in E:
        for g in EUK:
            if g in E[k]: eu[k][g] = {j: round(v, 2) for j, v in E[k][g].items() if v is not None and int(j) >= 2010}
for g in EUK:
    r = E['komp'].get(g + '|NETC')
    if r: eu['netc'][g] = {j: round(v * 100, 2) for j, v in r.items()}
I2E = {'GR': 'EL', 'GB': 'UK'}
for c, v in d9['quote'].items(): eu['quote'][I2E.get(c, c)] = {'2025': v[2]}
for c, km in d9['netz_km'].items():
    g = I2E.get(c, c); b = (E['bev'].get(g) or {}).get('2025') or (E['bev'].get(g) or {}).get('2024')
    if b and g in EUK: eu['netzkm'][g] = {'2025': round(sum(km.values()) / b * 1e6, 0)}
out['eu'] = {'geo': d9['eugeo'], 'vars': EV, 'werte': eu}
# Gemeinden: Name, Land, Einwohner, Windräder, MW, kW/EW, mittleres Baujahr, Ladepunkte
G = []
for a, n in d4['gem'].items():
    w = d4['werte'].get(a) or {}; wg = d8['wind_gem'].get(a)
    G.append([a, n, w.get('ew') or 0, wg[0] if wg else 0, round(wg[1], 1) if wg else 0, round(wg[4], 1) if wg else 0, wg[2] if wg else None, w.get('lp') or 0, round(w.get('km2') or 0, 1)])
out['gem'] = G
out['laender'] = d7['laender']
# Katalog (ohne Bilder) + Seite 10
kat = lies('katalog.json')
kat += [{'nr': 115, 'titel': 'Energiewetter live: Wind, Sonne, Verbrauch und Preis auf einem Zeitstrahl', 'befund': 'Aus der Wettervorhersage berechnet: wie viel Wind- und Solarstrom kommt, was das für Preis und Netz bedeutet.', 'abschnitt': 'Live', 'takt': 'stündlich', 'seite': 'entwuerfe10.html'},
        {'nr': 116, 'titel': 'Preis-Ausblick: Was Strom an der Börse kosten dürfte', 'befund': 'Erwarteter Börsenpreis für die nächsten Tage mit Spanne, günstigste Stunden zum Laden.', 'abschnitt': 'Live', 'takt': 'stündlich', 'seite': 'entwuerfe10.html'},
        {'nr': 117, 'titel': 'Simulation gegen Wirklichkeit', 'befund': 'Wie gut die Berechnung aus dem Wetter die gemessene Wind- und Solarleistung trifft.', 'abschnitt': 'Live', 'takt': 'stündlich', 'seite': 'entwuerfe10.html'},
        {'nr': 118, 'titel': 'Was wäre, wenn … dieses Wetter auf mehr Anlagen trifft?', 'befund': 'Ziele 2030, doppelt so viele Anlagen, Speicher – mit dem Wetter dieser Tage durchgerechnet.', 'abschnitt': 'Live', 'takt': 'stündlich', 'seite': 'entwuerfe10.html'},
        {'nr': 119, 'titel': 'Nord-Süd-Druck: Wo der Windstrom gerade entsteht', 'befund': 'Anteil des Windstroms aus dem Norden, Stunde für Stunde.', 'abschnitt': 'Live', 'takt': 'stündlich', 'seite': 'entwuerfe10.html'},
        {'nr': 120, 'titel': 'Wo in Europa gerade der Wind weht', 'befund': 'Windgeschwindigkeit je Land zum gewählten Zeitpunkt.', 'abschnitt': 'Live', 'takt': 'stündlich', 'seite': 'entwuerfe10.html'}]
out['katalog'] = [{k: e[k] for k in ('nr', 'titel', 'befund', 'abschnitt', 'takt', 'seite')} for e in kat]
# Zahlen für Antwortkarten
K = E['komp']; komp = {j: {c: round(K['DE|' + c][j] * 100, 1) for c in ('NRG_SUP', 'NETC', 'TAX_FEE_LEV_CHRG', 'VAT')} for j in ('2019', '2025')}
summe = {g: sum((K.get(f'{g}|{c}') or {}).get('2025', 0) or 0 for c in ('NRG_SUP', 'NETC', 'TAX_FEE_LEV_CHRG', 'VAT')) * 100 for g in EUK}
rang = sorted([g for g in summe if summe[g] > 0], key=lambda g: -summe[g])
out['zahlen'] = {'komp': komp, 'eeg19': round(K['DE|TAX_RNW']['2019'] * 100, 1), 'eeg25': round(K['DE|TAX_RNW']['2025'] * 100, 1), 'summe_de': round(summe['DE'], 1), 'rang_de': rang.index('DE') + 1, 'n_rang': len(rang),
                 'eu_mittel': round(sum(summe[g] for g in rang) / len(rang), 1), 'wasserfall': d5['wasserfall'], 'schnitt': d9['schnitt'], 'neuwind': d7['neuwind']}
json.dump(out, open(os.path.join(H, 'daten11.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(H, 'daten11.json')) // 1024, 'KB', out['zahlen']['summe_de'], out['zahlen']['rang_de'], out['zahlen']['komp'], len(G))
