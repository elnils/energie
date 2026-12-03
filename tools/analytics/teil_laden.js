
// ───────────── Daten laden: feste Basis + laufend abgerufene Dateien des Dashboards ─────────────
async function ladeAlles() {
  const j = async (f, opt) => { try { const r = await fetch(f, {cache: 'no-cache'}); if (!r.ok) throw 0; return await r.json(); } catch (e) { if (opt) return null; throw new Error(f); } };
  const t = async f => { try { const r = await fetch(f, {cache: 'no-cache'}); return r.ok ? await r.text() : ''; } catch (e) { return ''; } };
  const [B, sm, sl, gh, gs, fu, ho, ec, co, kt, fuH, gsH, KG] = await Promise.all([j('data/analytics_basis.json'), j('data/smard.json'), j('data/strom_live.json'), j('data/gas_storage_history.json'), j('data/gas_storage.json', 1), j('data/fuel.json'),
    j('data/heating_oil.json'), j('data/energy_charts.json'), j('data/commodities.json'), j('data/kennzahlen_tage.json'), t('data/history/fuel.jsonl'), t('data/history/gas_storage.jsonl'), j('grafiken/katalog.json', 1)]);
  const d = x => x && (x.data || x), avg = a => a.reduce((s, v) => s + v, 0) / a.length, r2 = v => Math.round(v * 100) / 100, A = {}, V = {};
  // Strommix der letzten 7 Tage (SMARD, Viertelstunden-Energie → Stundenleistung in GW)
  const SM = d(sm).series, GR = {wind: ['wind_onshore', 'wind_offshore'], solar: ['solar'], bio: ['biomass'], wasser: ['hydro', 'other_renewables'], braun: ['lignite'], stein: ['hard_coal'], gas: ['natural_gas'], sonst: ['other_conventional', 'pumped_storage', 'nuclear']};
  const std = new Map(), la = new Map();
  for (const [g, qs] of Object.entries(GR)) for (const q of qs) for (const p of SM[q] || []) { if (p.v == null) continue; const h = Math.floor(p.ts / 36e5); let o = std.get(h); if (!o) std.set(h, o = {}); (o[g + '|' + q] ||= []).push(p.v); }
  for (const p of SM.load || []) { if (p.v == null) continue; const h = Math.floor(p.ts / 36e5); if (!la.has(h)) la.set(h, []); la.get(h).push(p.v); }
  const hs = [...std.keys()].filter(h => la.has(h) && Object.keys(std.get(h)).length >= 8).sort((a, b) => a - b).slice(-168);
  A.mix = {t0: hs[0] * 3600, gruppen: Object.keys(GR), werte: Object.fromEntries(Object.keys(GR).map(g => [g, hs.map(h => { const o = std.get(h); let s = 0; for (const k in o) if (k.startsWith(g + '|')) s += avg(o[k]); return r2(s * 4 / 1000); })])), last: hs.map(h => r2(avg(la.get(h)) * 4 / 1000)), stand: sm.updated};
  // Börsenpreise heute und morgen
  const SL = d(sl); A.preis = {ts: [...SL.preis_heute.ts, ...((SL.preis_morgen || {}).ts || [])], v: [...SL.preis_heute.v, ...((SL.preis_morgen || {}).v || [])], stand: sl.updated};
  // Gasspeicher Deutschland je Jahr
  const tagDJ = s => { const [y, m, dd] = s.split('-').map(Number); return [y, (Date.UTC(y, m - 1, dd) - Date.UTC(y, 0, 0)) / 864e5]; }, GJ = {};
  for (const r of d(gh).countries.de.rows) { if (r[1] == null) continue; const [y, t_] = tagDJ(r[0]); (GJ[y] ||= {})[t_] = r[1]; }
  const gde = gs && d(gs).gas && d(gs).gas.de; if (gde && gde.data) for (const r of gde.data) if (r.fill_pct != null) { const [y, t_] = tagDJ(r.date); (GJ[y] ||= {})[t_] = r.fill_pct; }
  A.gas = {jahre: Object.fromEntries(Object.keys(GJ).filter(y => +y >= 2017).map(y => [y, Object.keys(GJ[y]).map(Number).sort((a, b) => a - b).map(t_ => [t_, GJ[y][t_]])])), stand: (gs && gs.updated) || gh.updated};
  // Sprit und Heizöl
  const C = d(fu).cities, n = Object.entries(C).filter(([k]) => !k.startsWith('_')).reduce((s, [, c]) => s + c.count, 0);
  A.sprit = {staedte: Object.fromEntries(Object.entries(C).map(([k, c]) => [k, [c.e5_avg, c.e10_avg, c.diesel_avg, c.count]])), schnitt: ['e5_avg', 'e10_avg', 'diesel_avg'].map(x => r2(Object.entries(C).filter(([k]) => !k.startsWith('_')).reduce((s, [, c]) => s + c[x] * c.count, 0) / n)), stand: fu.updated};
  const H = d(ho); A.heizoel = {jetzt: H.reference_price_eur_l, monat: H.destatis_monthly.consumer_eur_100l.map(x => [x.period, x.v]), stand: ho.updated};
  // Stromflüsse über die Grenzen (+ = Import), Stundenmittel, letzte 7 Tage
  const E = d(ec), cb = E.cbet_de, L = {};
  for (const c of cb.countries) { if (/^sum/i.test(c.name)) continue; const m = new Map(); cb.unix_seconds.forEach((u, i) => { const x = c.data[i]; if (x == null) return; const h = Math.floor(u / 3600); if (!m.has(h)) m.set(h, []); m.get(h).push(x); }); L[c.name] = m; }
  const alleH = [...new Set(Object.values(L).flatMap(m => [...m.keys()]))].sort((a, b) => a - b).slice(-168);
  A.handel = {t0: alleH[0] * 3600, laender: Object.fromEntries(Object.entries(L).map(([k, m]) => [k, alleH.map(h => m.has(h) ? r2(avg(m.get(h))) : null)])), stand: ec.updated};
  // Börsenstrom je Monat, Börsenpreise je Land
  const mo = {}; E.price_de_monthly.unix_seconds.forEach((u, i) => { const p = E.price_de_monthly.price[i]; if (p == null) return; const dt = new Date(u * 1000), k = `${dt.getUTCFullYear()}-${String(dt.getUTCMonth() + 1).padStart(2, '0')}`; (mo[k] ||= []).push(p); });
  V.strom_monat = Object.keys(mo).sort().filter(k => mo[k].length > 480).map(k => [k, Math.round(avg(mo[k]) * 10) / 10]);
  const ZK = {DE: ['price_de'], AT: ['price_at'], FR: ['price_fr'], PL: ['price_pl'], CH: ['price_ch'], NL: ['price_nl'], BE: ['price_be'], DK: ['price_dk1', 'price_dk2'], NO: ['price_no2'], SI: ['price_si'], HU: ['price_hu'], IT: ['price_it_north'], LU: ['price_de']}, zs = {};
  for (const [l, ks] of Object.entries(ZK)) { const m = new Map(); for (const k of ks) { const v = E[k] || {}; (v.unix_seconds || []).forEach((u, i) => { const p = (v.price || [])[i]; if (p == null) return; const h = Math.floor(u / 3600); if (!m.has(h)) m.set(h, []); m.get(h).push(p); }); } if (m.size) zs[l] = m; }
  const zh = [...new Set(Object.values(zs).flatMap(m => [...m.keys()]))].sort((a, b) => a - b);
  const ZO = {t0: zh[0] * 3600, n: zh.length, preise: Object.fromEntries(Object.entries(zs).map(([l, m]) => [l, zh.map(h => m.has(h) ? Math.round(avg(m.get(h)) * 10) / 10 : null)]))};
  // Rohstoffe, Wochenwerte seit 2019
  const CO = d(co), woche = s => { const o = new Map(); for (const p of s) { const dt = new Date(p.ts * 1000); if (dt.getUTCFullYear() < 2019) continue; const w = new Date(Date.UTC(dt.getUTCFullYear(), dt.getUTCMonth(), dt.getUTCDate() - ((dt.getUTCDay() + 6) % 7))); o.set(w.toISOString().slice(0, 10), Math.round(p.v * 100) / 100); } return [...o.entries()].sort(); };
  V.ttf = woche(CO.ttf_eu_proxy.series); V.brent = woche(CO.brent_crude.series); V.kohle = woche(CO.coal_atw.series);
  const letzt = r => { for (let i = r.length - 1; i >= 0; i--) if (r[i].v != null) return Math.round(r[i].v * 100) / 100; return null; };
  A.kurse = {ttf: letzt(CO.ttf_eu_proxy.series), brent: letzt(CO.brent_crude.series)};
  // Tageskennzahlen seit 2015
  const KJ = d(kt).jahre, js = Object.keys(KJ).sort(), kum = (a, b) => { let s1 = 0, s2 = 0; return a.map((x, i) => { s1 += x || 0; s2 += b[i] || 0; return s2 ? Math.round(s1 / s2 * 1000) / 10 : null; }); }, sum = a => a.reduce((s, x) => s + (x || 0), 0);
  V.ee_kum = Object.fromEntries(js.map(y => [y, kum(KJ[y].ee, KJ[y].last)])); V.neg_kum = Object.fromEntries(js.map(y => { let s = 0; return [y, KJ[y].neg_h.map(x => Math.round(s += x || 0))]; }));
  V.ee_jahr = Object.fromEntries(js.map(y => [y, Math.round(sum(KJ[y].ee) / sum(KJ[y].last) * 1000) / 10])); V.neg_jahr = Object.fromEntries(js.map(y => [y, sum(KJ[y].neg_h)])); V.preis_jahr = Object.fromEntries(js.map(y => [y, Math.round(sum(KJ[y].preis_h) / sum(KJ[y].h) * 10) / 10]));
  // Verläufe aus der Historie: Spritpreise je Tag, Gasspeicher je Land
  const zeilen = s => s.split('\n').filter(Boolean).map(l => { try { return JSON.parse(l); } catch (e) { return null; } }).filter(Boolean);
  V.sprit_tag = zeilen(fuH).filter(r => r.e10_avg).map(r => [r.date, r.e5_avg, r.e10_avg, r.diesel_avg]);
  const G = zeilen(gsH); if (G.length) { const last = G.at(-1), grenze = new Date(Date.parse(last.date) - 30 * 864e5).toISOString().slice(0, 10), vor = G.find(r => r.date >= grenze) || G[0];
    V.gas_laender = Object.fromEntries(Object.keys(last).filter(k => k.endsWith('_pct')).map(k => [k.slice(0, -4), [last[k], vor[k] ?? null]])); V.gas_laender_datum = [last.date, vor.date]; }
  X = {...B, aktuell: A, verlauf: V, zonen: ZO, katalog: (KG && KG.grafiken) || [], themen: (KG && KG.themen) || [], stand: sm.updated};
}
