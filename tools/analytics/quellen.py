"""Quellenverzeichnis für die Grafik-Bibliothek: Herausgeber, Datensatz, Adresse, Lizenz – und Erkennung im Text jeder Grafik."""
import re

# Schlüssel: (Herausgeber, Datensatz/Titel, Adresse, Lizenz, Suchmuster im Text der Grafik)
QUELLEN = {
    'ec': ('Fraunhofer ISE', 'Energy-Charts: öffentliche Nettostromerzeugung, Day-Ahead-Preise, grenzüberschreitender Handel', 'https://www.energy-charts.info', 'CC BY 4.0',
           r'Energy-Charts|Day-Ahead|Stundendaten|Nettostromerzeugung|Volllaststunden'),
    'smard': ('Bundesnetzagentur', 'SMARD Strommarktdaten', 'https://www.smard.de', 'CC BY 4.0', r'SMARD'),
    'eurostat': ('Eurostat', 'Europäische Statistik (Datenbank)', 'https://ec.europa.eu/eurostat/data/database', 'CC BY 4.0',
                 r'Eurostat|\b(?:nrg|ilc|env|nama|tran|sdg|demo|road|prc|ten|lfst|une|teina|tps)_[a-z0-9_]+'),
    'mastr': ('Bundesnetzagentur', 'Marktstammdatenregister (MaStR)', 'https://www.marktstammdatenregister.de', 'DL-DE/BY-2.0',
              r'Marktstammdatenregister|MaStR|Windr[äa]d|Balkonkraftwerk|Solaranlagen|Batteriespeicher|Hersteller'),
    'kwl': ('Bundesnetzagentur', 'Kraftwerksliste', 'https://www.bundesnetzagentur.de/DE/Fachthemen/ElektrizitaetundGas/Versorgungssicherheit/Erzeugungskapazitaeten/Kraftwerksliste/start.html', 'DL-DE/BY-2.0',
            r'Kraftwerksliste|Konzern|Kraftwerke? (?:gehör|nach Betreiber)'),
    'inkar': ('Bundesinstitut für Bau-, Stadt- und Raumforschung (BBSR)', 'INKAR – Indikatoren und Karten zur Raum- und Stadtentwicklung', 'https://www.inkar.de', 'DL-DE/BY-2.0',
              r'INKAR|Einkommen|Sozialdaten|Arbeitslos|Eigentümer|Mieter|Kreisdaten'),
    'zensus': ('Statistische Ämter des Bundes und der Länder', 'Zensus 2022', 'https://www.zensus2022.de', 'DL-DE/BY-2.0', r'Zensus'),
    'kba': ('Kraftfahrt-Bundesamt', 'Fahrzeugbestand nach Kreisen', 'https://www.kba.de', 'DL-DE/BY-2.0', r'\bKBA\b|Kraftfahrt-Bundesamt|E-Autos?|Elektroautos?|Pkw'),
    'wahl': ('Die Bundeswahlleiterin', 'Ergebnisse der Bundestagswahl 2025 und der Europawahl 2024', 'https://www.bundeswahlleiterin.de', 'DL-DE/BY-2.0',
             r'Bundeswahlleiter|Wahlergebnis|Bundestagswahl|Europawahl|Wahl 2025|gewählt|Zweitstimm|Stimmenanteil|Wahlbeteiligung'),
    'gerda': ('Heddesheimer, Hilbig, Sichart, Wiedemann', 'GERDA – German Election Database (Gemeindeergebnisse, harmonisiert)', 'https://www.german-elections.com', 'siehe Projektseite', r'GERDA'),
    'openmeteo': ('Open-Meteo', 'Historische Wetterdaten (Tagestemperaturen)', 'https://open-meteo.com', 'CC BY 4.0', r'Open-Meteo|Temperatur|°C|Wetterjahr'),
    'h2': ('Clean Hydrogen Partnership', 'European Hydrogen Observatory', 'https://observatory.clean-hydrogen.europa.eu', 'siehe Quelle', r'Hydrogen Observatory|Wasserstoff|Elektrolyse'),
    'pypsa': ('PyPSA-Eur / OpenStreetMap-Mitwirkende', 'Höchstspannungsnetz Europa (prebuilt network)', 'https://github.com/PyPSA/pypsa-eur', 'ODbL 1.0',
              r'PyPSA|OpenStreetMap|Höchstspannung|Leitungen|Umspannwerk|Engpass|Netzknoten'),
    'gisco': ('Eurostat GISCO, © EuroGeographics', 'Verwaltungsgrenzen (LAU 2024, NUTS)', 'https://ec.europa.eu/eurostat/web/gisco', 'siehe GISCO-Nutzungsbedingungen',
              r'GISCO|EuroGeographics|Gemeindegrenzen|Gemeinde für Gemeinde'),
    'tk': ('Markttransparenzstelle für Kraftstoffe über Tankerkönig', 'Kraftstoffpreise', 'https://creativecommons.tankerkoenig.de', 'CC BY 4.0', r'Tankerk[öo]nig|Markttransparenzstelle|Kraftstoff|Diesel|Super E'),
    'agsi': ('Gas Infrastructure Europe', 'AGSI – Aggregated Gas Storage Inventory', 'https://agsi.gie.eu', 'siehe Quelle', r'AGSI|Gasspeicher|Füllstand'),
    'entsoe': ('ENTSO-E', 'Transparency Platform', 'https://transparency.entsoe.eu', 'siehe Quelle', r'ENTSO-E'),
    'ttf': ('ICE Endex, abgerufen über Yahoo Finance', 'Erdgas Dutch TTF, Tagesschlusskurse (Abruf des Energie-Dashboards)', 'https://www.ice.com/products/27996665/Dutch-TTF-Natural-Gas-Futures', 'Nutzung nach Anbieterbedingungen', r'\bTTF\b'),
    'rohstoffe': ('ICE, abgerufen über Yahoo Finance', 'Rohöl Brent, Steinkohle API2, Erdgas TTF, CO₂-Zertifikate (Abruf des Energie-Dashboards)', 'https://finance.yahoo.com', 'Nutzung nach Anbieterbedingungen', r'(?!)'),
    'bnetza_gas': ('Bundesnetzagentur', 'Gasverbrauch von Haushalten und Gewerbe (Lagebericht Gasversorgung)', 'https://www.bundesnetzagentur.de/DE/Gasversorgung/aktuelle_gasversorgung/start.html', 'CC BY 4.0', r'(?!)'),
    'wob': ('Europäische Kommission', 'Weekly Oil Bulletin', 'https://energy.ec.europa.eu/data-and-analysis/weekly-oil-bulletin_en', 'CC BY 4.0', r'Weekly Oil Bulletin'),
    'nws': ('Bundesregierung', 'Fortschreibung der Nationalen Wasserstoffstrategie (2023)', 'https://www.bmwk.de/Redaktion/DE/Wasserstoff/Dossiers/wasserstoffstrategie.html', 'siehe Quelle', r'Nationale Wasserstoffstrategie'),
    'destatis': ('Statistisches Bundesamt (Destatis)', 'GENESIS-Online', 'https://www-genesis.destatis.de', 'DL-DE/BY-2.0', r'Destatis|Statistische[sn]? Bundesamt|Verbraucherpreis|GENESIS'),
    'ladesaeulen': ('Bundesnetzagentur', 'Ladesäulenregister', 'https://www.bundesnetzagentur.de/DE/Fachthemen/ElektrizitaetundGas/E-Mobilitaet/start.html', 'CC BY 4.0', r'Ladesäule|Ladepunkt'),
    'fh': ('Freedom House', 'Freedom in the World', 'https://freedomhouse.org/report/freedom-world', 'siehe Quelle', r'Freedom House|nicht freie'),
    'netzentgelt': ('Regulierungsbehörden des Bundes und der Länder', 'Veröffentlichung nach § 23b EnWG: Erlösobergrenzen und Strukturdaten der Netzbetreiber', 'https://www.netzentgelttransparenz.de', 'siehe Quelle',
                    r'23b EnWG|Erlösobergrenze'),
    'waelzung': ('Bundesnetzagentur', 'Verteilung von Netzkosten: Liste der wälzungsberechtigten Netzbetreiber (BK8-24-001-A)', 'https://www.bundesnetzagentur.de/DE/Fachthemen/ElektrizitaetundGas/Aktuelles/VerteilungNetzkosten/start.html', 'siehe Quelle',
                 r'BK8-24-001|wälzungsberechtigt|besondere Netznutzung'),
    'remod': ('Fraunhofer ISE', 'REMod-Szenarien (Wege zu einem klimaneutralen Energiesystem)', 'https://www.ise.fraunhofer.de/de/veroeffentlichungen/studien/wege-zu-einem-klimaneutralen-energiesystem.html', 'siehe Quelle', r'REMod'),
}
CODE = re.compile(r'\b((?:nrg|ilc|env|nama|tran|sdg|demo|road|prc|ten|lfst|une|teina|tps)_[a-z0-9_]+)\b')

def finde(text):
    k = [q for q, v in QUELLEN.items() if re.search(v[4], text)]
    return k, sorted(set(CODE.findall(text)))

# Zuordnung je Grafik (Nummer im Katalog): Quellen und Eurostat-Datensätze; „stand“ = Datenstand der Quelle, wo bekannt
E = lambda *c: ('eurostat',) + c
KARTEN = {
  1: ['zensus', 'mastr', 'inkar'], 2: ['zensus', 'inkar'], 3: ['mastr', 'inkar', 'zensus'], 4: ['tk', 'rohstoffe'], 5: ['bnetza_gas', 'openmeteo'],
  6: ['ec'], 7: [E('prc_hicp_minr')], 8: ['inkar', 'zensus'],
  9: ['ec'], 10: ['ec'], 11: ['ec'], 12: ['ec'], 13: ['ec'], 14: ['ec'], 15: ['ec'], 16: ['ec'], 17: ['ec'], 18: ['kwl', 'ec', 'rohstoffe'],
  19: ['ec'], 20: ['ec'], 21: ['ec', 'mastr'], 22: ['ec'], 23: ['ec'], 24: ['agsi'], 25: ['zensus'], 26: ['mastr', 'ladesaeulen', 'kba', 'zensus', 'inkar'],
  27: ['inkar', 'zensus', 'mastr', 'kba', 'ladesaeulen'], 28: ['inkar', 'zensus', 'mastr', 'kba', 'ladesaeulen', 'wahl'], 29: [E('nrg_bal_c')],
  30: [E('prc_hicp_minr', 'prc_hicp_inw')], 31: [E('nrg_pc_204', 'nrg_pc_202'), 'wob'], 32: ['ec'], 33: ['inkar', 'zensus'],
  34: [E('nrg_bal_c')], 35: [E('nrg_ind_id')], 36: [E('nrg_ti_gas', 'nrg_ti_gasm', 'nrg_ti_oil', 'nrg_ti_sff')], 37: [E('nrg_bal_c')], 38: [E('nrg_bal_c')], 39: ['rohstoffe'],
  40: ['h2'], 41: ['h2', 'nws'], 42: ['h2'], 43: ['h2'], 44: ['ec'], 45: ['ec', 'h2'], 46: ['kwl', 'mastr'], 47: ['kwl', 'mastr', 'ec'], 48: ['kwl'], 49: ['kwl'],
  50: ['gisco', 'mastr', 'kwl', 'h2', 'zensus', 'ladesaeulen', 'netzentgelt', 'waelzung', 'destatis'], 55: ['ec', 'ttf'], 56: ['ec', 'ttf'], 57: ['ec', 'ttf'], 58: ['ec', 'ttf'], 59: ['ec', 'openmeteo'],
  60: ['ec'], 61: ['ec'], 62: ['ec', 'ttf'], 63: ['kba', 'inkar', 'ladesaeulen'], 64: ['mastr', 'zensus', 'inkar'], 65: ['mastr', 'inkar'], 66: ['ec'],
  67: ['inkar', 'zensus', 'mastr', 'kba'], 68: ['inkar', 'zensus', 'mastr', 'kba'], 69: ['wahl', 'mastr', 'inkar', 'zensus'], 70: ['gerda', 'wahl', 'mastr'],
  71: ['mastr', 'inkar'], 72: ['inkar', 'zensus', 'mastr', 'kba', 'wahl'], 73: [E('nrg_ti_gas', 'nrg_ti_oil', 'nrg_ti_sff'), 'fh'], 74: [E('sts_inpr_m'), 'ttf'],
  75: [E('nrg_pc_204')], 76: ['mastr', 'wahl', 'gerda', 'ladesaeulen', 'gisco'], 77: ['mastr'], 78: ['mastr'], 79: ['gerda', 'mastr'], 80: ['ladesaeulen', 'gisco', 'zensus'],
  81: ['mastr'], 82: ['mastr', 'zensus'], 84: [E('nrg_ind_ren', 'nrg_ind_id', 'sdg_07_30', 'sdg_13_10', 'nama_10_pc', 'demo_pjan')],
  85: [E('nrg_ind_ren', 'nrg_ind_id', 'sdg_07_30', 'sdg_13_10', 'nrg_pc_204'), 'gisco', 'pypsa'], 86: [E('nrg_pc_204_c')], 87: [E('nrg_bal_c')], 88: [E('ilc_mdes01')],
  89: [E('nrg_ind_id')], 90: [E('nama_10_pc', 'sdg_13_10')], 91: [E('road_eqr_carpda')], 92: [E('nrg_pc_204', 'nrg_pc_205')], 93: [E('nrg_pc_202')],
  94: [E('env_ac_tax')], 95: [E('sdg_07_30')], 96: [E('nrg_bal_c', 'demo_pjan')],
  97: [E('nrg_ind_ren', 'nrg_ind_id', 'sdg_07_30', 'sdg_13_10', 'nrg_pc_204', 'ilc_mdes01', 'road_eqr_carpda', 'env_ac_tax', 'nama_10_pc')],
  98: [E('nrg_ind_ren', 'nrg_ind_id', 'sdg_07_30', 'sdg_13_10', 'nrg_pc_204', 'ilc_mdes01', 'road_eqr_carpda', 'env_ac_tax', 'nama_10_pc')],
  99: [E('nrg_ind_ren', 'nrg_ind_id', 'sdg_07_30', 'sdg_13_10', 'nrg_pc_204', 'ilc_mdes01', 'road_eqr_carpda')],
  100: [E('nrg_ind_ren', 'nrg_ind_id', 'sdg_07_30', 'sdg_13_10', 'nrg_pc_204', 'ilc_mdes01', 'road_eqr_carpda', 'env_ac_tax', 'nama_10_pc')],
  101: ['pypsa', 'gisco'], 102: ['pypsa', E('nrg_inf_epc')], 103: ['pypsa'], 104: ['pypsa', 'ec'], 105: ['mastr', 'pypsa'], 106: ['pypsa', E('demo_pjan', 'nrg_inf_epc')],
  107: ['mastr', 'kwl'], 108: [E('nrg_pc_204_c')], 109: [E('nrg_pc_204_c')], 110: ['mastr'], 111: ['mastr'], 112: ['mastr'], 113: ['mastr'], 114: ['pypsa', 'mastr', E('nrg_inf_epc')],
  115: ['netzentgelt', 'waelzung', 'destatis'], 116: ['netzentgelt', 'waelzung', 'mastr', 'destatis'], 117: ['waelzung', 'netzentgelt'],
  118: ['mastr'], 119: ['mastr'], 120: ['mastr', 'destatis'], 121: ['mastr'], 122: ['mastr'],
}
STAND = {'kwl': 'Stand der Liste: 05.11.2026', 'h2': 'Stand: September 2026'}

def meta(nr):
    """Quellenliste einer Grafik als [[Herausgeber, Datensatz, Adresse, Lizenz, [Codes], Stand]]."""
    out = []
    for e in KARTEN[nr]:
        k, codes = (e[0], list(e[1:])) if isinstance(e, tuple) else (e, [])
        h, t, u, l, _ = QUELLEN[k]
        out.append([h, t, u, l, codes, STAND.get(k, '')])
    return out
