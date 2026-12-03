"""Alle Stromerzeugungseinheiten ab 10 MW in Betrieb aus dem Marktstammdatenregister (mit Kreis)."""
import json, os, time, requests
U = 'https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/GetErweiterteOeffentlicheEinheitStromerzeugung'
F = "Nettonennleistung der Einheit~gt~'10000'~and~Betriebs-Status~eq~'35'"
alle, seite = [], 1
while True:
    for v in range(4):
        try:
            d = requests.get(U, params={'sort': '', 'page': seite, 'pageSize': 500, 'group': '', 'filter': F}, timeout=120).json(); break
        except Exception as e:
            print('retry', e); time.sleep(5)
    alle += d['Data']
    print(seite, len(alle), d['Total'], flush=True)
    if len(alle) >= d['Total'] or not d['Data']: break
    seite += 1; time.sleep(1.5)
print(sorted(alle[0].keys()))
ziel = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'roh', 'mastr_gross.json')
json.dump(alle, open(ziel, 'w'))
