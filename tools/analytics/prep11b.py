"""Ergänzt daten11.json um Zahlen für die Antwortkarten (Wahl-Befunde, Nord-Süd) und entfernt die Live-Einträge aus dem Katalog."""
import json, os
H = os.path.dirname(os.path.abspath(__file__)); lies = lambda f: json.load(open(os.path.join(H, f)))
D, d6, d7, d9 = lies('daten11.json'), lies('daten6.json'), lies('daten7.json'), lies('daten9.json')
D['katalog'] = [k for k in D['katalog'] if k['nr'] <= 114]
sp = d6['spez']['erg']['afd']
D['zahlen']['spez_afd'] = {'n': len(sp), 'min': min(e['b'] for e in sp), 'max': max(e['b'] for e in sp), 'pos': sum(e['lo'] > 0 for e in sp), 'neg': sum(e['hi'] < 0 for e in sp), 'einheit': d6['vars']['wind'][1]}
D['zahlen']['gem_afd'] = {k: d6['gemeinden']['erg']['afd'][k] for k in ('hat', 'hat_se', 'je10', 'je10_se', 'roh_hat')}
D['zahlen']['wald'] = d7['wald']
y = d9['schnitt']['y']; ew = d9['ew_y']; D['zahlen']['nord_ew'] = round(100 * sum(e[1] for e in ew if e[0] < y) / sum(e[1] for e in ew), 1)
json.dump(D, open(os.path.join(H, 'daten11.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print(D['zahlen']['spez_afd'], D['zahlen']['gem_afd'], D['zahlen']['nord_ew'], len(D['katalog']))
