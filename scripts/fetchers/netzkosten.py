"""
Netzkosten und Netzgebiete Strom (und Gas) je Netzbetreiber und Gemeinde.

  Netzkosten (Erlösobergrenzen)   Regulierungsbehörden von Bund und Ländern,
                                  netzentgelttransparenz.de: Netzbetreiberdaten
                                  nach § 23b EnWG, je eine Excel-Tabelle für
                                  Strom und Gas (einmal im Jahr zur Jahresmitte,
                                  dazwischen vorläufige Stände)
  Entlastung bei hohem EE-Ausbau  Bundesnetzagentur, Verteilung von Netzkosten
                                  (Festlegung BK8-24-001-A): Liste der
                                  Netzbetreiber mit Wälzungsbeträgen (PDF)
  Netzbetreiber                   Marktstammdatenregister: alle
                                  Stromnetzbetreiber mit Betriebsnummer der
                                  Bundesnetzagentur (verknüpft beide Quellen)
  Netzgebiete                     Marktstammdatenregister: Anlagen in Betrieb
                                  je Gemeinde und ihr Anschlussnetzbetreiber.
                                  Je Gemeinde zählt der Netzbetreiber, an dem
                                  die meisten Anlagen am Niederspannungsnetz
                                  hängen (Hausanschlüsse); ohne solche Anlagen
                                  der mit den meisten Anlagen überhaupt.
  Gemeinden, Einwohner            Statistisches Bundesamt, Gemeindeverzeichnis
                                  (Quartalsauszug)

Takt: täglicher Aufruf. Die Tabellen werden höchstens einmal pro Woche neu
gelesen. Die Abfrage im Marktstammdatenregister braucht ein bis zwei Sekunden
je Gemeinde; jeder Lauf ordnet in seiner Frist die Gemeinden ohne Zuordnung
und danach die ältesten neu zu, nach etwa einer Woche ist ganz Deutschland
zugeordnet. Netzgebiete ändern sich selten, eine Zuordnung gilt 120 Tage.

Ausgabe: data.strom.betreiber[<Betriebsnummer>] mit Kosten, Strukturdaten,
Wälzung und Einwohnern im Netzgebiet; data.gas.betreiber; data.gemeinden[<AGS>]
= [Betriebsnummer oder MaStR-Nummer, Anteil in %, Anlagen in der Stichprobe,
Datum]; data.summen; data.stand. Jede Quelle ist einzeln abgesichert; fällt
eine aus, bleiben die Werte des letzten Laufs stehen.
"""
import difflib
import io
import json
import os
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date

from core import http, paths

TRANSPARENZ = 'https://www.netzentgelttransparenz.de/'
WAELZUNG_SEITE = ('https://www.bundesnetzagentur.de/DE/Fachthemen/ElektrizitaetundGas/'
                  'Aktuelles/VerteilungNetzkosten/start.html')
BNETZA = 'https://www.bundesnetzagentur.de'
MASTR_AKTEURE = 'https://www.marktstammdatenregister.de/MaStR/Akteur/MarktakteurJson/GetOeffentlicheMarktakteure'
MASTR_EINHEITEN = ('https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/'
                   'GetErweiterteOeffentlicheEinheitStromerzeugung')
GV = ('https://www.destatis.de/DE/Themen/Laender-Regionen/Regionales/Gemeindeverzeichnis/'
      'Administrativ/Archiv/GVAuszugQ/AuszugGV3QAktuell.xlsx?__blob=publicationFile')

FRIST = int(os.environ.get('NETZ_FRIST', '600'))     # Sekunden für Gemeindeabfragen je Lauf
GUELTIG = 120                                         # Tage, die eine Gemeindezuordnung gilt
WOCHE = 6
UENB = {'10000009', '10000010', '10000011', '10000012'}   # wird unten über die Namen ergänzt


def _vorher() -> dict:
    try:
        with open(os.path.join(paths.DATA_DIR, 'netzkosten.json'), encoding='utf-8') as fh:
            raw = json.load(fh)
        return raw.get('data') or raw
    except Exception:
        return {}


def _frisch(stand: dict, teil: str) -> bool:
    d = (stand or {}).get('geladen', {}).get(teil)
    try:
        return (date.today() - date.fromisoformat(d)).days < WOCHE
    except Exception:
        return False


def _zahl(v):
    if v is None or v == '':
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(' ', '')
    if s.lower() in ('n.a.', 'na', '-', '–'):
        return None
    if ',' in s and '.' in s:
        s = s.replace('.', '').replace(',', '.')
    else:
        s = s.replace(',', '.')
    try:
        return float(s)
    except ValueError:
        return None


def _nr(v) -> str:
    s = str(v or '').strip()
    return s[:-2] if s.endswith('.0') else s


def _name_norm(n: str) -> str:
    s = (n or '').lower().replace('ß', 'ss').replace('&', ' und ')
    s = re.sub(r'\b(gmbh|mbh|ag|kg|eg|co|se|und|netz|netze|netzgesellschaft|verteilnetz|strom|energie|'
               r'stadtwerke|stadtwerk|versorgung|energieversorgung|gesellschaft|der|die|das|fuer|für|anstalt|des|öffentlichen|rechtes|rechts|adör|aör|kommunalunternehmen|marktes|elektrizitäts)\b', ' ', s)
    return re.sub(r'[^a-z0-9äöü]+', '', s)


# ── § 23b EnWG ──────────────────────────────────────────────────────────────
def _links_transparenz(s) -> dict:
    r = s.get(TRANSPARENZ, timeout=60)
    r.raise_for_status()
    html = r.text
    links = {}
    for m in re.finditer(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', html, flags=re.S):
        href, txt = m.group(1).replace('&amp;', '&'), re.sub(r'<[^>]+>', ' ', m.group(2))
        t = (txt + ' ' + href).lower()
        if 'strom' in t and ('xlsx' in t or 'netzbetreiberdaten' in t) and 'strom' not in links:
            links['strom'] = href
        elif 'gas' in t and ('xlsx' in t or 'netzbetreiberdaten' in t) and 'gas' not in links:
            links['gas'] = href
    stand = {}
    for art in ('Strom', 'Gas'):
        m = re.search(rf'Netzbetreiberdaten {art}[^(]*\((\d{{1,2}}\.\s*\w+\s+\d{{4}})\)', re.sub(r'<[^>]+>', ' ', html))
        if m:
            stand[art.lower()] = re.sub(r'\s+', ' ', m.group(1))
    for k, v in links.items():
        if not v.startswith('http'):
            links[k] = TRANSPARENZ.rstrip('/') + '/' + v.lstrip('/')
    if 'strom' not in links:
        raise RuntimeError('netzentgelttransparenz.de: keine Strom-Tabelle verlinkt')
    return links, stand


def _blatt(wb, muster: str):
    name = next((n for n in wb.sheetnames if re.search(muster, n)), None)
    if not name:
        return []
    zeilen = list(wb[name].iter_rows(values_only=True))
    k = next(i for i, r in enumerate(zeilen) if r and str(r[0] or '').strip() == 'Unternehmen')
    kopf = [re.sub(r'\s+', ' ', str(c or '')).strip() for c in zeilen[k]]
    return [dict(zip(kopf, r)) for r in zeilen[k + 2:] if r and r[0]]


def _feld(z: dict, *muster):
    for m in muster:
        for k, v in z.items():
            if re.search(m, k, flags=re.I):
                return v
    return None


def _tabelle(s, url: str, gas: bool) -> dict:
    import openpyxl
    r = s.get(url, timeout=180)
    r.raise_for_status()
    wb = openpyxl.load_workbook(io.BytesIO(r.content), read_only=True, data_only=True)
    out = {}

    def b(z):
        nr = _nr(z.get('Betriebs-Nr.'))
        if not nr:
            return None
        return out.setdefault(nr, {'n': str(z.get('Unternehmen') or '').strip(), 'bes': {}})

    for z in _blatt(wb, r'Angepasste'):
        e = b(z)
        if e is None:
            continue
        j = _nr(z.get('Jahr'))
        # bei mehreren Netzen eines Betreibers die Werte addieren
        def add(k, v):
            if v is not None:
                e[k] = round((e.get(k) or 0) + v)
        add('eog', _zahl(_feld(z, r'^Angepasste EOG')))
        add('dnbk', _zahl(_feld(z, r'Dauerhaft nicht beeinflussbare')))
        add('vorg', _zahl(_feld(z, r'^Vorgelagerte Netzkosten')))
        add('verm', _zahl(_feld(z, r'^Vermiedene Netzentgelte')))
        add('engp', _zahl(_feld(z, r'passmanagement')))
        add('ima', _zahl(_feld(z, r'Investitionsmaßnahmen')))
        add('qe', _zahl(_feld(z, r'Qualitätselement')))
        add('vk', _zahl(_feld(z, r'^Volatile Kosten')))
        e['jahr'] = j
        e['zust'] = str(z.get('Zuständigkeit') or '').strip()
        e['verf'] = str(z.get('Verfahren') or '').strip()
    for z in _blatt(wb, r'Beschieden'):
        e = b(z)
        j, v = _nr(z.get('Jahr')), _zahl(_feld(z, r'^Beschiedene EOG'))
        if e is not None and j and v is not None:
            e['bes'][j] = round((e['bes'].get(j) or 0) + v)
    for z in _blatt(wb, r'Nr\. 7'):
        e = b(z)
        if e is None:
            continue
        e['eff'] = _zahl(_feld(z, r'^angewendeter Effizienzwert'))
        if gas:
            e['ml'] = _zahl(_feld(z, r'Summe der Messlokationen'))
        else:
            e['ml'] = _zahl(_feld(z, r'^Messs?lokationen'))
            e['km'] = _zahl(_feld(z, r'Stromkreislänge \(Kabel'))
            e['last'] = _zahl(_feld(z, r'Jahreshöchstlast MS/NS'))
            e['ee_hs'] = _zahl(_feld(z, r'Erzeugungsleistung HoeS'))
            e['ee_ms'] = _zahl(_feld(z, r'Erzeugungsleistung MS und'))
            e['ee_ns'] = _zahl(_feld(z, r'Erzeugungsleistung NS'))
    for e in out.values():
        for k in [k for k, v in e.items() if v is None]:
            del e[k]
    if len(out) < 300:
        raise RuntimeError(f'§ 23b {"Gas" if gas else "Strom"}: nur {len(out)} Netzbetreiber gelesen')
    return out


# ── Wälzung (EE-Mehrkosten) ─────────────────────────────────────────────────
def _waelzung(s) -> tuple:
    from pypdf import PdfReader
    r = s.get(WAELZUNG_SEITE, timeout=60)
    r.raise_for_status()
    m = re.search(r'href="([^"]*ListeNB[^"]*\.pdf[^"]*)"', r.text)
    if not m:
        raise RuntimeError('Verteilung Netzkosten: keine Liste verlinkt')
    url = m.group(1).replace('&amp;', '&')
    url = url if url.startswith('http') else BNETZA + url
    p = s.get(url, timeout=120)
    p.raise_for_status()
    text = '\n'.join((pg.extract_text() or '') for pg in PdfReader(io.BytesIO(p.content)).pages)
    stand = (re.search(r'Stand:?\s*(\d{2}\.\d{2}\.\d{4})', text) or [None, None])[1]
    gesamt = re.search(r'gesamte Wälzungsbetrag[^\d]*([\d.]+)', text)
    liste = []
    for zeile in text.splitlines():
        z = re.match(r'^\s*\d*\.\s+(.+?)\s+([\d.]+)\s*(\*|[\d,]+\s*%)?\s*$', zeile)
        if z:
            liste.append([z.group(1).strip(), float(z.group(2).replace('.', '')) * 1000])
    if len(liste) < 50:
        raise RuntimeError(f'Wälzungsliste: nur {len(liste)} Zeilen gelesen')
    # Aufschlag für besondere Netznutzung (ct/kWh) und Anteil der EE-Verteilung daran, aus dem Seitentext
    seite = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', r.text))
    auf = re.search(r'Aufschlag für besondere Netznutzung\s+([\d,]+)\s*ct/kWh', seite)
    ant = re.search(r'(?:knapp|etwa|rund|ca\.)?\s*(\d+)\s*Prozent auf die Kosten der EE', seite)
    return liste, {'stand': stand, 'gesamt': float(gesamt.group(1).replace('.', '')) * 1000 if gesamt else None, 'url': url,
                   'aufschlag_ct': float(auf.group(1).replace(',', '.')) if auf else None,
                   'aufschlag_jahr': (re.search(r'Im Jahr (\d{4}) beträgt der Aufschlag', seite) or [None, None])[1],
                   'anteil_ee': int(ant.group(1)) if ant else None}


# ── Marktstammdatenregister ─────────────────────────────────────────────────
def _netzbetreiber(s) -> dict:
    alle, seite = [], 1
    while True:
        r = s.get(MASTR_AKTEURE, timeout=180, params={'page': seite, 'pageSize': 1000, 'filter': "Marktfunktion~eq~'1'"})
        r.raise_for_status()
        d = r.json()
        alle += d.get('Data') or []
        if len(alle) >= d.get('Total', 0) or not d.get('Data'):
            break
        seite += 1
    if len(alle) < 500:
        raise RuntimeError(f'MaStR: nur {len(alle)} Stromnetzbetreiber gelesen')
    return {x['MaStRNummer']: {'n': (x.get('NameConcealed') or '').strip(), 'bnr': x.get('BNetzABetriebsnummer')}
            for x in alle if x.get('MaStRNummer')}


def _gemeinden(s) -> dict:
    import openpyxl
    r = s.get(GV, timeout=120)
    r.raise_for_status()
    wb = openpyxl.load_workbook(io.BytesIO(r.content), read_only=True)
    ws = wb[[n for n in wb.sheetnames if n.lower() != 'inhalt'][0]]
    out = {}
    for row in ws.iter_rows(values_only=True):
        if str(row[0] or '').strip() == '60' and row[6]:
            ags = f'{row[2]}{row[3]}{row[4]}{row[6]}'
            if re.fullmatch(r'\d{8}', ags):
                out[ags] = int(row[9] or 0)
    if len(out) < 10000:
        raise RuntimeError(f'Gemeindeverzeichnis: nur {len(out)} Gemeinden gelesen')
    return out


def _zuordnen(s, gem: dict, vorher: dict, frist: int) -> tuple:
    """Anschlussnetzbetreiber je Gemeinde: Stichprobe von bis zu 100 Anlagen in Betrieb."""
    heute = date.today()

    def alter(ags):
        v = vorher.get(ags)
        if not v:
            return '0'
        try:
            if (heute - date.fromisoformat(v[3])).days < GUELTIG:
                return None
        except Exception:
            return '0'
        return v[3]
    auftraege = sorted((a for a in gem if alter(a) is not None), key=alter)
    ende, ergebnis, fehler = time.time() + frist, {}, 0

    def eins(ags):
        if time.time() > ende:
            return None
        r = s.get(MASTR_EINHEITEN, timeout=90, params={
            'sort': '', 'page': 1, 'pageSize': 100, 'group': '',
            'filter': f"Gemeindeschlüssel~eq~'{ags}'~and~Betriebs-Status~eq~'35'"})
        r.raise_for_status()
        d = r.json()
        alle, ns = Counter(), Counter()
        for e in d.get('Data') or []:
            m = re.search(r'SNB\d+', e.get('NetzbetreiberMaStRNummer') or '')
            if not m:
                continue
            alle[m.group()] += 1
            if 'Niederspannung' in (e.get('SpannungsebenenNamen') or ''):
                ns[m.group()] += 1
        c = ns or alle
        if not c:
            return [None, 0, 0, heute.isoformat()]
        top, n = c.most_common(1)[0]
        return [top, round(100 * n / sum(c.values())), sum(c.values()), heute.isoformat()]

    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = {ex.submit(eins, a): a for a in auftraege}
        for f in as_completed(futs):
            try:
                v = f.result()
            except Exception:
                v, fehler = None, fehler + 1
            if v is not None:
                ergebnis[futs[f]] = v
    return ergebnis, fehler, len(auftraege)


# ── Zusammenführen ──────────────────────────────────────────────────────────
def _verknuepfen(strom: dict, nb: dict, waelz: list, gem: dict, zuordnung: dict) -> dict:
    bnr_von = {m: v.get('bnr') for m, v in nb.items()}
    # Wälzung über die Namen den Betriebsnummern zuordnen
    namen = {_name_norm(e['n']): nr for nr, e in strom.items()}
    # dazu die aktuellen Namen aus dem Marktstammdatenregister (nach Umbenennungen)
    for v in nb.values():
        if v.get('bnr') in strom:
            namen.setdefault(_name_norm(v['n']), v['bnr'])
    for nr, e in strom.items():
        e.pop('wz', None)
    offen = []
    for name, betrag in waelz:
        k = _name_norm(name)
        nr = namen.get(k)
        if not nr:
            nah = difflib.get_close_matches(k, list(namen), n=1, cutoff=0.88)
            nr = namen[nah[0]] if nah else None
        if nr:
            strom[nr]['wz'] = round((strom[nr].get('wz') or 0) + betrag)
        else:
            offen.append(name)
    for e in strom.values():
        e['ew'], e['gem'] = 0, 0
    n = 0
    for ags, v in zuordnung.items():
        if ags not in gem or not v or not v[0]:
            continue
        nr, n = bnr_von.get(v[0]) or v[0], n + 1
        if nr in strom:
            strom[nr]['ew'] += gem[ags]
            strom[nr]['gem'] += 1
    for e in strom.values():
        if not e['gem']:
            del e['ew'], e['gem']
    for nr, e in strom.items():
        if nr in UENB or re.search(r'Amprion|TenneT TSO|50Hertz Transmission|TransnetBW', e['n']):
            e['uenb'] = True
    return n, offen


def _summen(strom: dict, gas: dict) -> dict:
    def summe(d, k, f=lambda e: True):
        return round(sum((e.get(k) or 0) for e in d.values() if f(e)))
    u, v = (lambda e: e.get('uenb')), (lambda e: not e.get('uenb'))
    out = {'strom': {k: {'uenb': summe(strom, k, u), 'vnb': summe(strom, k, v)}
                     for k in ('eog', 'vorg', 'verm', 'engp', 'ima', 'dnbk', 'wz')}}
    jahre = sorted({j for e in strom.values() for j in e.get('bes', {})})
    out['strom']['bes'] = {j: {'n': sum(1 for e in strom.values() if j in e.get('bes', {})),
                               'eog': round(sum(e['bes'][j] for e in strom.values() if j in e.get('bes', {})))} for j in jahre}
    out['strom']['n'] = len(strom)
    if gas:
        out['gas'] = {k: summe(gas, k) for k in ('eog', 'vorg', 'dnbk')}
        out['gas']['n'] = len(gas)
    return out


def fetch() -> dict:
    s = http.get_session()
    alt = _vorher()
    alt_stand = alt.get('stand') or {}
    stand = {'geladen': dict(alt_stand.get('geladen') or {})}
    for k in ('tabellen', 'waelzung', 'gv'):
        if alt_stand.get(k):
            stand[k] = alt_stand[k]
    fehler, heute = [], date.today().isoformat()

    strom = (alt.get('strom') or {}).get('betreiber') or {}
    gas = (alt.get('gas') or {}).get('betreiber') or {}
    if not (_frisch(alt_stand, 'tabellen') and strom):
        try:
            links, tst = _links_transparenz(s)
            strom = _tabelle(s, links['strom'], gas=False)
            if links.get('gas'):
                try:
                    gas = _tabelle(s, links['gas'], gas=True)
                except Exception as e:
                    fehler.append(f'§ 23b Gas: {type(e).__name__}: {e}'[:200])
            stand['tabellen'] = {'strom': tst.get('strom'), 'gas': tst.get('gas'), 'url': links}
            stand['geladen']['tabellen'] = heute
        except Exception as e:
            fehler.append(f'§ 23b: {type(e).__name__}: {e}'[:200])
    if not strom:
        raise RuntimeError('keine Netzkosten: ' + '; '.join(fehler))

    waelz = alt.get('waelzung_liste') or []
    if not (_frisch(alt_stand, 'waelzung') and waelz):
        try:
            waelz, wst = _waelzung(s)
            stand['waelzung'] = wst
            stand['geladen']['waelzung'] = heute
        except Exception as e:
            fehler.append(f'Wälzung: {type(e).__name__}: {e}'[:200])

    nb = alt.get('netzbetreiber') or {}
    if not (_frisch(alt_stand, 'mastr_nb') and nb):
        try:
            nb = _netzbetreiber(s)
            stand['geladen']['mastr_nb'] = heute
        except Exception as e:
            fehler.append(f'MaStR Netzbetreiber: {type(e).__name__}: {e}'[:200])

    gem = alt.get('gv') or {}
    if not (_frisch(alt_stand, 'gv') and gem):
        try:
            gem = _gemeinden(s)
            stand['geladen']['gv'] = heute
        except Exception as e:
            fehler.append(f'Gemeindeverzeichnis: {type(e).__name__}: {e}'[:200])

    zuordnung = dict(alt.get('zuordnung') or {})
    offen_n = None
    if gem and FRIST > 0:
        try:
            neu, f_n, offen_n = _zuordnen(s, gem, zuordnung, FRIST)
            zuordnung.update(neu)
            if f_n:
                fehler.append(f'MaStR Gemeinden: {f_n} Abrufe fehlgeschlagen')
        except Exception as e:
            fehler.append(f'MaStR Gemeinden: {type(e).__name__}: {e}'[:200])

    n_zu, wz_offen = _verknuepfen(strom, nb, waelz, gem, zuordnung)
    stand['gemeinden'] = {'zugeordnet': n_zu, 'gesamt': len(gem),
                          'offen': sum(1 for a in gem if a not in zuordnung)}
    return {
        'data': {
            'strom': {'betreiber': strom},
            'gas': {'betreiber': gas},
            'summen': _summen(strom, gas),
            # Gemeinde -> [MaStR-Nr. des Netzbetreibers, Anteil %, Anlagen in der Stichprobe, Datum]
            'zuordnung': zuordnung,
            # MaStR-Nr. -> Name und Betriebsnummer der Bundesnetzagentur (Schlüssel in strom.betreiber)
            'netzbetreiber': nb,
            'gv': gem,
            'waelzung_liste': waelz,
            'waelzung_ohne_zuordnung': wz_offen,
            'stand': stand,
            'hinweise': fehler,
            'quellen': {
                'kosten': 'Regulierungsbehörden des Bundes und der Länder, netzentgelttransparenz.de (§ 23b EnWG)',
                'waelzung': 'Bundesnetzagentur, Verteilung von Netzkosten (BK8-24-001-A)',
                'mastr': 'Marktstammdatenregister (Bundesnetzagentur)',
                'gv': 'Statistisches Bundesamt, Gemeindeverzeichnis',
            },
        }
    }
