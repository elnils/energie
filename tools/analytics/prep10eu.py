import json, os, time, numpy as np, requests
H = os.path.dirname(os.path.abspath(__file__)); d = json.load(open(os.path.join(H, 'daten10.json'))); S = requests.Session()
EU = d['eu']['gitter']; u, v, rad, temp = [], [], [], []
for i in range(0, len(EU), 100):
    tl = EU[i:i + 100]
    for k in range(8):
        r = S.get('https://api.open-meteo.com/v1/forecast', params={'latitude': ','.join(str(p[0]) for p in tl), 'longitude': ','.join(str(p[1]) for p in tl), 'hourly': 'wind_speed_100m,wind_direction_100m,shortwave_radiation,temperature_2m', 'past_days': 3, 'forecast_days': 7, 'wind_speed_unit': 'ms', 'timezone': 'GMT'}, timeout=120)
        if r.status_code == 200: break
        print('warte', r.status_code); time.sleep(20 + 10 * k)
    r.raise_for_status(); j = r.json(); j = j if isinstance(j, list) else [j]
    assert j[0]['hourly']['time'][0] == d['zeit'][0], j[0]['hourly']['time'][0]
    for p in j:
        h = p['hourly']; ws = np.array(h['wind_speed_100m'], float); wd = np.radians(np.array(h['wind_direction_100m'], float))
        u.append(np.round(-ws * np.sin(wd), 1).tolist()); v.append(np.round(-ws * np.cos(wd), 1).tolist()); rad.append([round(x or 0) for x in h['shortwave_radiation']]); temp.append([round(x) if x is not None else None for x in h['temperature_2m']])
    print(i, len(u)); time.sleep(3)
assert len(u) == len(EU)
d['eu'].update(u=u, v=v, rad=rad, temp=temp); json.dump(d, open(os.path.join(H, 'daten10.json'), 'w'), separators=(',', ':')); print('ok')
