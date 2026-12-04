"""
Ausbau, Planung und Rückbau aus dem Marktstammdatenregister (Bundesnetzagentur).

Felder des Registers, die das Dashboard sonst nicht nutzt:

1. Geplante Anlagen ab 1 MW (Betriebs-Status „In Planung“): Windräder mit
   Genehmigung, Batteriespeicher, Gaskraftwerke, Solarparks – mit geplantem
   Inbetriebnahmedatum. Windräder müssen ab der Genehmigung gemeldet werden,
   Solaranlagen meist erst mit dem Bau; die Solar-Planung ist deshalb unvollständig.
2. Großspeicher ab 1 MW in Betrieb (Batterie und Pumpspeicher) mit Leistung und
   nutzbarer Speicherkapazität.
3. Solarparks (Freiflächenanlagen in Betrieb): Nutzung der Fläche vor dem Bau,
   in Anspruch genommene Fläche, zusätzliche Merkmale (Randstreifen, benachteiligtes
   Gebiet, Konversionsfläche …), je Inbetriebnahmejahr und je Gemeinde.
4. Windräder an Land in Betrieb nach Inbetriebnahmejahr (Anzahl, Leistung, Nabenhöhe,
   Rotordurchmesser) und endgültig stillgelegte Windräder nach Stilllegungsjahr.
5. Dachanlagen je Inbetriebnahmejahr: Ausrichtung Ost-West, Teileinspeisung
   (Eigenverbrauch), Begrenzung auf 70 % oder 60 %, dazu neue Batteriespeicher und Balkonkraftwerke
   (nur Zählungen, über Filter des Registers).
6. Notstromaggregate in Betrieb nach Energieträger, Rechenzentren nach Betreibernamen.

Abruf ohne Schlüssel über die JSON-Schnittstelle der Webseite, einmal pro Woche.
"""
import re
import statistics
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import requests

URL = 'https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/GetErweiterteOeffentlicheEinheitStromerzeugung'
QUELLE = 'Marktstammdatenregister (Bundesnetzagentur)'
IN_BETRIEB, IN_PLANUNG, STILLGELEGT = "Betriebs-Status~eq~'35'", "Betriebs-Status~eq~'31'", "Betriebs-Status~eq~'38'"
SOLAR, WIND, SPEICHER = "Energieträger~eq~'2495'", "Energieträger~eq~'2497'", "Energieträger~eq~'2496'"
AB_1MW = "Bruttoleistung der Einheit~gt~999"
FREI, GEBAEUDE, BALKON = "Art der Solaranlage~eq~'852'", "Art der Solaranlage~eq~'853'", "Art der Solaranlage~eq~'2961'"

BL = {'Baden-Württemberg': 'BW', 'Bayern': 'BY', 'Berlin': 'BE', 'Brandenburg': 'BB', 'Bremen': 'HB', 'Hamburg': 'HH', 'Hessen': 'HE',
      'Mecklenburg-Vorpommern': 'MV', 'Niedersachsen': 'NI', 'Nordrhein-Westfalen': 'NW', 'Rheinland-Pfalz': 'RP', 'Saarland': 'SL',
      'Sachsen': 'SN', 'Sachsen-Anhalt': 'ST', 'Schleswig-Holstein': 'SH', 'Thüringen': 'TH', 'Ausschließliche Wirtschaftszone': 'AWZ'}
# Rechenzentren an Betreibernamen erkennen (Näherung)
RZ = re.compile(r'data ?cent|rechenzentr|equinix|digital realty|ntt global|hetzner|vantage|interxion|e-shelter|telehouse|cyrusone|'
                r'global switch|maincubes|colt dc|iron mountain|nlighten|microsoft|google|amazon|aws |firstcolo|noris network|'
                r'plusserver|ionos|1&1|strato|atruvia|dataport|it\.niedersachsen|itdz|akdb|komm\.one', re.I)


def _datum(v):
    m = re.search(r'(-?\d+)', v or '')
    return datetime.fromtimestamp(int(m.group(1)) / 1000, tz=timezone.utc).date() if m else None


def _ym(v):
    d = _datum(v)
    return f'{d.year:04d}-{d.month:02d}' if d else None


def _r(v, n=1):
    return None if v in (None, '') else round(float(v), n)


class _Register:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers['User-Agent'] = 'Mozilla/5.0 (Energie-Dashboard)'

    def _get(self, f, seite, groesse, timeout):
        for versuch in range(4):
            try:
                r = self.s.get(URL, timeout=timeout, params={'page': seite, 'pageSize': groesse, 'sort': '', 'group': '', 'filter': f})
                r.raise_for_status()
                d = r.json()
                if d.get('Errors'):
                    raise RuntimeError(f'MaStR: {d["Errors"]}')
                return d
            except (requests.RequestException, ValueError):
                if versuch == 3:
                    raise

    def zahl(self, f):
        return self._get(f, 1, 1, 120).get('Total') or 0

    def alle(self, f):
        out, seite = [], 1
        while True:
            d = self._get(f, seite, 2000, 300)
            out += d.get('Data') or []
            if len(out) >= (d.get('Total') or 0) or not d.get('Data'):
                return out
            seite += 1


def _art(x):
    e = x.get('EnergietraegerName') or ''
    if e == 'Wind':
        return 'ws' if x.get('WindAnLandOderSeeId') == 889 else 'wl'
    if e == 'Solare Strahlungsenergie':
        return 'pv'
    if e == 'Speicher':
        return 'ps' if 'Pump' in (x.get('StromspeichertechnologieBezeichnung') or '') else 'bs'
    if e in ('Erdgas', 'andere Gase', 'Wasserstoff', 'Grubengas'):
        return 'gas'
    if e in ('Biomasse', 'Klärschlamm'):
        return 'bio'
    return 'so'


def _zeile(x, datum_feld):
    name = (x.get('EinheitName') or '').replace('＆', '&').strip()[:70]
    betr = (x.get('AnlagenbetreiberMaskedName') or '').replace('＆', '&').strip()
    if betr.startswith('natürliche Person'):
        betr = ''
    gen = _datum(x.get('GenehmigungRegistrierungsdatum'))
    return [name, _art(x), x.get('BetriebsStatusId'), _r(x.get('Breitengrad'), 3), _r(x.get('Laengengrad'), 3), x.get('Gemeindeschluessel'),
            BL.get(x.get('Bundesland'), ''), _r((x.get('Bruttoleistung') or 0) / 1000, 2), _r((x.get('NutzbareSpeicherkapazitaet') or 0) / 1000, 1) or None,
            _ym(x.get(datum_feld)), gen.year if gen else None, betr[:60]]


def _vornutzung(x):
    v = x.get('VorherigeNutzungsartDerFlaecheBezeichnung') or ''
    b = x.get('VorherigerNutzungsartenBereichDerFlaecheBezeichnung') or ''
    if not v and not b:
        return 'ka'
    if v == 'Landwirtschaft - Ackerland':
        return 'acker'
    if v == 'Landwirtschaft - Grünland':
        return 'gruen'
    if v.startswith('Landwirtschaft'):
        return 'agrar'
    if b == 'Gewässer':
        return 'wasser'
    if b == 'Verkehr':
        return 'verkehr'
    if b == 'Vegetation':
        return 'natur'
    return 'siedlung'   # Gewerbe, Industrie, Tagebau, Halde, Konversion


def _solarparks(liste):
    jahr = defaultdict(Counter)
    gem = defaultdict(lambda: [0, 0.0, 0.0])
    merkmal = Counter()
    ha_mw = [0.0, 0.0]
    for x in liste:
        mw = (x.get('Bruttoleistung') or 0) / 1000
        d = _datum(x.get('InbetriebnahmeDatum'))
        if d:
            jahr[d.year][_vornutzung(x)] += mw
        ha = x.get('InAnspruchgenommeneFlaeche') or 0
        if ha and mw:
            ha_mw[0] += ha
            ha_mw[1] += mw
        if x.get('Gemeindeschluessel'):
            g = gem[x['Gemeindeschluessel']]
            g[0] += 1
            g[1] += mw
            g[2] += ha
        for m in re.split(r',\s*(?=[A-ZÄÖÜ])', x.get('ZusaetzlicheFlaechenMerkmaleBezeichnung') or ''):
            if m:
                merkmal[m.split(':')[0].strip()] += mw
    return {
        'jahr': {str(y): {k: round(v, 1) for k, v in c.items()} for y, c in sorted(jahr.items())},
        'gemeinde': {a: [g[0], round(g[1], 1), round(g[2], 1)] for a, g in gem.items()},
        'merkmal_mw': {k: round(v) for k, v in merkmal.most_common()},
        'anzahl': len(liste),
        'mw': round(sum((x.get('Bruttoleistung') or 0) for x in liste) / 1000),
        'ha_je_mw': round(ha_mw[0] / ha_mw[1], 3) if ha_mw[1] else None,
        'mw_mit_flaeche': round(ha_mw[1]),
    }


def _wind(betrieb, still):
    jahr = defaultdict(lambda: [0, 0.0, [], []])
    for x in betrieb:
        if x.get('WindAnLandOderSeeId') == 889:
            continue
        d = _datum(x.get('InbetriebnahmeDatum'))
        if not d:
            continue
        j = jahr[d.year]
        j[0] += 1
        j[1] += (x.get('Bruttoleistung') or 0) / 1000
        if x.get('NabenhoeheWindenergieanlage'):
            j[2].append(x['NabenhoeheWindenergieanlage'])
        if x.get('RotordurchmesserWindenergieanlage'):
            j[3].append(x['RotordurchmesserWindenergieanlage'])
    st = defaultdict(lambda: [0, 0.0])
    alter = []
    for x in still:
        s, i = _datum(x.get('EndgueltigeStilllegungDatum')), _datum(x.get('InbetriebnahmeDatum'))
        if s:
            st[s.year][0] += 1
            st[s.year][1] += (x.get('Bruttoleistung') or 0) / 1000
            if i and s > i:
                alter.append((s - i).days / 365.25)
    return {
        'jahr': {str(y): [j[0], round(j[1], 1), round(statistics.mean(j[2])) if j[2] else None, round(statistics.mean(j[3])) if j[3] else None]
                 for y, j in sorted(jahr.items())},
        'still': {str(y): [v[0], round(v[1], 1)] for y, v in sorted(st.items())},
        'alter_still_median': round(statistics.median(alter), 1) if alter else None,
        'spalten': {'jahr': ['anzahl', 'mw', 'nabenhoehe_m', 'rotor_m'], 'still': ['anzahl', 'mw']},
    }


def _notstrom(liste):
    b = [x for x in liste if x.get('BetriebsStatusId') == 35]
    tr = Counter()
    for x in b:
        tr[x.get('EnergietraegerName') or 'sonstige'] += (x.get('Bruttoleistung') or 0) / 1000
    rz = [x for x in b if RZ.search(x.get('AnlagenbetreiberMaskedName') or x.get('AnlagenbetreiberName') or '')]
    return {'anzahl': len(b), 'mw': round(sum((x.get('Bruttoleistung') or 0) for x in b) / 1000),
            'traeger_mw': {k: round(v) for k, v in tr.most_common()},
            'rechenzentren': [len(rz), round(sum((x.get('Bruttoleistung') or 0) for x in rz) / 1000)]}


def _dach(reg, bis):
    def zeitraum(y):
        return f"~and~Inbetriebnahmedatum der Einheit~gt~'31.12.{y - 1}'~and~Inbetriebnahmedatum der Einheit~lt~'01.01.{y + 1}'"
    geb = IN_BETRIEB + '~and~' + SOLAR + '~and~' + GEBAEUDE
    teile = {'geb': '', 'ow': "~and~Hauptausrichtung der Solar-Module~eq~'704'", 'sued': "~and~Hauptausrichtung der Solar-Module~eq~'699'",
             'teil': "~and~Volleinspeisung oder Teileinspeisung~eq~'689'", 'b70': "~and~Leistungsbegrenzung~eq~'803'", 'b60': "~and~Leistungsbegrenzung~eq~'804'"}
    q = {}
    for y in range(2010, bis + 1):
        for k, f in teile.items():
            q[(y, k)] = geb + f + zeitraum(y)
        q[(y, 'speicher')] = IN_BETRIEB + '~and~' + SPEICHER + zeitraum(y)
        q[(y, 'balkon')] = IN_BETRIEB + '~and~' + SOLAR + '~and~' + BALKON + zeitraum(y)
    with ThreadPoolExecutor(3) as ex:
        werte = dict(zip(q, ex.map(reg.zahl, q.values())))
    out = defaultdict(dict)
    for (y, k), v in werte.items():
        out[str(y)][k] = v
    return dict(out)


def _summen(zeilen, heute):
    """Summen der geplanten Anlagen je Art: nach geplantem Jahr, nach Bundesland, die größten Vorhaben."""
    jahr, land, gesamt, gross = defaultdict(lambda: defaultdict(lambda: [0, 0.0, 0.0])), defaultdict(Counter), defaultdict(lambda: [0, 0.0, 0.0, 0]), defaultdict(list)
    for z in zeilen:
        art, mw, mwh, datum, gen = z[1], z[7] or 0, z[8] or 0, z[9], z[10]
        j = jahr[art][datum[:4] if datum else 'ka']
        j[0] += 1
        j[1] += mw
        j[2] += mwh
        land[art][z[6] or 'ka'] += mw
        g = gesamt[art]
        g[0] += 1
        g[1] += mw
        g[2] += mwh
        g[3] += 1 if gen else 0
        gross[art].append(z)
    r = lambda v: round(v, 1)
    return {
        'jahr': {a: {k: [v[0], r(v[1]), r(v[2])] for k, v in sorted(j.items())} for a, j in jahr.items()},
        'land': {a: {k: r(v) for k, v in c.most_common()} for a, c in land.items()},
        'gesamt': {a: [g[0], r(g[1]), r(g[2]), g[3]] for a, g in gesamt.items()},
        'groesste': {a: [[z[0], z[6], z[7], z[8], z[9], z[11]] for z in sorted(L, key=lambda z: -(z[7] or 0))[:12]] for a, L in gross.items()},
        'spalten': {'jahr': ['anzahl', 'mw', 'mwh'], 'gesamt': ['anzahl', 'mw', 'mwh', 'mit_genehmigung'],
                    'groesste': ['name', 'land', 'mw', 'mwh', 'datum', 'betreiber']},
        'stand_jahr': heute.year,
    }


def _speicher_jahre(zeilen):
    out = defaultdict(lambda: defaultdict(lambda: [0, 0.0, 0.0]))
    for z in zeilen:
        j = out[z[1]][z[9][:4] if z[9] else 'ka']
        j[0] += 1
        j[1] += z[7] or 0
        j[2] += z[8] or 0
    return {a: {k: [v[0], round(v[1], 1), round(v[2], 1)] for k, v in sorted(j.items())} for a, j in out.items()}


def fetch() -> dict:
    reg = _Register()
    heute = date.today()
    auftraege = {
        'planung': IN_PLANUNG + '~and~' + AB_1MW,
        'speicher': IN_BETRIEB + '~and~' + SPEICHER + '~and~' + AB_1MW,
        'frei': IN_BETRIEB + '~and~' + SOLAR + '~and~' + FREI,
        'wind': IN_BETRIEB + '~and~' + WIND,
        'still': STILLGELEGT + '~and~' + WIND,
        'notstrom': IN_BETRIEB + "~and~Einheit dient als Notstromaggregat~eq~1",
    }
    with ThreadPoolExecutor(3) as ex:
        roh = dict(zip(auftraege, ex.map(reg.alle, auftraege.values())))
    if len(roh['planung']) < 3000 or len(roh['wind']) < 20000 or len(roh['frei']) < 10000 or len(roh['speicher']) < 200:
        raise RuntimeError('MaStR: zu wenige Einheiten ' + str({k: len(v) for k, v in roh.items()}))
    dach = _dach(reg, heute.year)

    planung = [_zeile(x, 'GeplantesInbetriebsnahmeDatum') for x in roh['planung']]
    speicher = [_zeile(x, 'InbetriebnahmeDatum') for x in roh['speicher']]
    return {'data': {
        'planung': planung,
        'speicher': speicher,
        'planung_summen': _summen(planung, heute),
        'speicher_jahre': _speicher_jahre(speicher),
        'spalten': ['name', 'art', 'status', 'lat', 'lon', 'ags', 'land', 'mw', 'mwh', 'datum', 'genehmigung_gemeldet', 'betreiber'],
        'arten': {'wl': 'Wind an Land', 'ws': 'Wind auf See', 'pv': 'Solar', 'bs': 'Batteriespeicher', 'ps': 'Pumpspeicher',
                  'gas': 'Gaskraftwerk', 'bio': 'Biomasse', 'so': 'Sonstige'},
        'solarparks': _solarparks(roh['frei']),
        'vornutzung': {'acker': 'Ackerland', 'gruen': 'Grünland', 'agrar': 'sonstige Landwirtschaft', 'siedlung': 'Gewerbe, Bergbau, Konversion',
                       'verkehr': 'Verkehrsflächen', 'natur': 'Wald, Heide, Moor', 'wasser': 'Gewässer', 'ka': 'keine Angabe'},
        'wind': _wind(roh['wind'], roh['still']),
        'dach': dach,
        'notstrom': _notstrom(roh['notstrom']),
        'stand': heute.isoformat(),
        'quelle': QUELLE,
        'hinweis': ('Planung: Einheiten ab 1 MW mit Status „In Planung“. Windräder werden ab der Genehmigung gemeldet, '
                    'Solaranlagen meist erst mit Inbetriebnahme – die Solar-Planung ist daher unvollständig.'),
    }}
