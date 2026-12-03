// Leiste oben: dieselben Favoriten wie im Dashboard (eigene Auswahl, sonst die Standardauswahl)
const FAV_STD = ['spot_heute', 'e10', 'diesel', 'strom_da', 'brent', 'ttf'];
const FAVW = {
  spot_heute: () => { const jetzt = Date.now(); let v = null; PR.ts.forEach((t, i) => { if (Date.parse(t) <= jetzt && PR.v[i] != null) v = PR.v[i]; }); return v == null ? null : ['Strom jetzt', fmt(v, 0), '€/MWh', 'strom']; },
  e10: () => ['Super E10', fmt(SPT.at(-1)[2], 3), '€/l', 'kraftstoff'],
  diesel: () => ['Diesel', fmt(SPT.at(-1)[3], 3), '€/l', 'kraftstoff'],
  strom_da: () => { const h = PR.v.filter((v, i) => v != null && PR.ts[i].startsWith(heuteTag)); return h.length ? ['Strom Day-Ahead', fmt(mittel(h), 1), '€/MWh', 'strom'] : null; },
  brent: () => AK.kurse && AK.kurse.brent != null ? ['Rohöl Brent', fmt(AK.kurse.brent, 1), '$/Barrel', 'rohstoffe'] : null,
  ttf: () => AK.kurse && AK.kurse.ttf != null ? ['Erdgas TTF', fmt(AK.kurse.ttf, 1), '€/MWh', 'gas'] : null,
};
function jetztLeiste() {
  let ids = FAV_STD; try { const v = JSON.parse(localStorage.getItem('energydash:fav')); if (Array.isArray(v) && v.some(id => FAVW[id])) ids = v; } catch (e) {}
  const z = ids.filter(id => FAVW[id]).map(id => { try { return FAVW[id](); } catch (e) { return null; } }).filter(Boolean);
  $('jetzt').innerHTML = `<a class="k" href="index.html#tab=fav" title="Deine Favoriten im Dashboard">★</a>` + z.map(([l, w, u, tab]) => `<a href="index.html#tab=${tab}" title="Im Dashboard öffnen">${l} <b>${w}</b> <small>${u}</small></a>`).join('');
}
