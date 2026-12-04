"""
Große Strom- und Gasanschlüsse aus dem Marktstammdatenregister (Bundesnetzagentur).

Drei öffentliche Listen, die sonst niemand im Dashboard nutzt:

1. Stromverbrauchseinheiten: Großverbraucher, die direkt am Hoch- oder
   Höchstspannungsnetz hängen (Stahl, Chemie, Papier, Elektrokessel, Bahn …).
   Registrierungspflichtig sind nur Anschlüsse ab Hochspannung; Einträge in
   Nieder- und Mittelspannung sind fast immer Fehlregistrierungen von
   Privatleuten und werden verworfen.
2. Gasverbrauchseinheiten: große Gasverbraucher am Fernleitungs- oder
   Hochdrucknetz, mit maximaler Bezugsleistung und Kennzeichen, ob Strom
   erzeugt wird (Gaskraftwerke, KWK).
3. Gaserzeugungseinheiten: Biomethan-Einspeisung, Power-to-Gas (Wasserstoff,
   Methan), Erdgasförderung, LNG-Terminals und Gasspeicher mit Arbeitsgas.

Abruf ohne Schlüssel über die JSON-Schnittstelle der Webseite, einmal pro Woche.
Ausgabe kompakt als Listen (Spalten in `spalten`), Koordinaten auf 3 Stellen
(etwa 100 m) gerundet.
"""
import re
from datetime import date, datetime, timezone

import requests

BASIS = 'https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/GetErweiterteOeffentlicheEinheit'
QUELLE = 'Marktstammdatenregister (Bundesnetzagentur)'
HOCH = ('Höchstspannung', 'Hochspannung', 'Umspannebene Höchstspannung/Hochspannung', 'Umspannebene Hochspannung/Mittelspannung')
STATUS = {'In Betrieb': 'b', 'In Planung': 'p', 'Vorübergehend stillgelegt': 'v', 'Endgültig stillgelegt': 's'}


def _alle(s, art: str) -> list:
    out, seite = [], 1
    while True:
        r = s.get(BASIS + art, timeout=240, params={'page': seite, 'pageSize': 2000, 'sort': '', 'group': '', 'filter': ''})
        r.raise_for_status()
        d = r.json()
        if d.get('Errors'):
            raise RuntimeError(f'MaStR {art}: {d["Errors"]}')
        out += d.get('Data') or []
        if len(out) >= (d.get('Total') or 0) or not d.get('Data'):
            return out
        seite += 1


def _datum(v):
    m = re.search(r'(-?\d+)', v or '')
    return datetime.fromtimestamp(int(m.group(1)) / 1000, tz=timezone.utc).date().isoformat() if m else None


def _r(v, n=3):
    return None if v in (None, '') else round(float(v), n)


def _name(x: dict) -> str:
    return (x.get('EinheitName') or '').replace('＆', '&').strip()


def _betreiber(x: dict) -> str:
    n = (x.get('AnlagenbetreiberMaskedName') or x.get('AnlagenbetreiberName') or '').replace('＆', '&').strip()
    return '' if n.startswith('natürliche Person') else n


def _nb(x: dict) -> str:
    return re.sub(r'\s*\([SG]NB\d+\)\s*$', '', x.get('NetzbetreiberMaskedNamen') or x.get('NetzbetreiberNamen') or '').strip()


def fetch() -> dict:
    s = requests.Session()
    s.headers['User-Agent'] = 'Mozilla/5.0 (Energie-Dashboard)'
    sv, gv, ge = _alle(s, 'Stromverbrauch'), _alle(s, 'Gasverbrauch'), _alle(s, 'Gaserzeugung')
    if len(sv) < 300 or len(gv) < 300 or len(ge) < 150:
        raise RuntimeError(f'MaStR: zu wenige Einheiten ({len(sv)}, {len(gv)}, {len(ge)})')

    strom = []
    for x in sv:
        ebene = x.get('SpannungsebenenNamen') or ''
        if ebene not in HOCH or x.get('Breitengrad') is None:
            continue
        strom.append([_name(x), _betreiber(x), x.get('Gemeindeschluessel'), x.get('Gemeinde'), _r(x.get('Breitengrad')), _r(x.get('Laengengrad')),
                      STATUS.get(x.get('BetriebsStatusName'), '?'), ebene.replace('Umspannebene ', 'Umspannung '), x.get('EinheitenUeber50MW') or 0,
                      _datum(x.get('InbetriebnahmeDatum')), _nb(x)])
    gas = []
    for x in gv:
        if x.get('Breitengrad') is None:
            continue
        gas.append([_name(x), _betreiber(x), x.get('Gemeindeschluessel'), x.get('Gemeinde'), _r(x.get('Breitengrad')), _r(x.get('Laengengrad')),
                    STATUS.get(x.get('BetriebsStatusName'), '?'), _r(x.get('MaximaleGasbezugsLeistung'), 0), 1 if x.get('IsStromerzeugung') else 0,
                    _datum(x.get('InbetriebnahmeDatum')), _nb(x)])
    erz = []
    for x in ge:
        art = x.get('TechnologieName') or x.get('ArtDesGasspeichers') or 'sonstige'
        erz.append([_name(x), _betreiber(x), x.get('Gemeindeschluessel'), x.get('Gemeinde'), _r(x.get('Breitengrad')), _r(x.get('Laengengrad')),
                    STATUS.get(x.get('BetriebsStatusName'), '?'), art, _r(x.get('Erzeugungsleistung'), 0),
                    _r((x.get('MaxArbeitsvolumen') or 0) / 1e6, 1) if x.get('MaxArbeitsvolumen') else None,
                    _r(x.get('MaxAusspeicherleistung'), 0), _datum(x.get('InbetriebnahmeDatum')), _nb(x)])

    def zaehle(liste, i_status='b'):
        return sum(1 for z in liste if z[6] == i_status)
    return {'data': {
        'strom': strom, 'gas': gas, 'erzeugung': erz,
        'spalten': {
            'strom': ['name', 'betreiber', 'ags', 'gemeinde', 'lat', 'lon', 'status', 'spannungsebene', 'einheiten_ueber_50mw', 'inbetriebnahme', 'netzbetreiber'],
            'gas': ['name', 'betreiber', 'ags', 'gemeinde', 'lat', 'lon', 'status', 'max_bezug_kw', 'stromerzeugung', 'inbetriebnahme', 'netzbetreiber'],
            'erzeugung': ['name', 'betreiber', 'ags', 'gemeinde', 'lat', 'lon', 'status', 'art', 'leistung_kw', 'arbeitsgas_mio_kwh', 'ausspeicher_kw', 'inbetriebnahme', 'netzbetreiber']},
        'status': {v: k for k, v in STATUS.items()},
        'anzahl': {'strom_in_betrieb': zaehle(strom), 'gas_in_betrieb': zaehle(gas), 'erzeugung_in_betrieb': zaehle(erz)},
        'stand': date.today().isoformat(),
        'quelle': QUELLE,
        'hinweis': 'Stromverbraucher nur ab Hochspannung (registrierungspflichtig); niedrigere Spannungsebenen sind meist Fehlregistrierungen.',
    }}
