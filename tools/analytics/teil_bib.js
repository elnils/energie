
// ═════════ Alle Grafiken: Bibliothek mit festem Datenstand ═════════
function bibliothek(I, thema) {
  const TH = X.themen || [], G = X.katalog, liste = th => G.filter(k => k.thema === th);
  if (thema && !TH.some(t => t[0] === thema)) thema = null;
  $('nav2').innerHTML = `<a href="#alle" class="${thema ? '' : 'an'}">Alle</a>` + TH.map(([k, n]) => `<a href="#alle/${k}" class="${thema === k ? 'an' : ''}">${n}</a>`).join('');
  const karte = k => `<a class="gk" href="${k.seite}#k${k.nr}" data-t="${esc(norm(k.titel + ' ' + k.befund))}"><span class="gv"><img src="grafiken/vorschau/k${k.nr}.jpg" loading="lazy" alt="" width="560" height="350"></span><b>${esc(k.titel)}</b><span>${esc(k.befund)}</span><i>Grafik öffnen →</i></a>`;
  const name = thema ? TH.find(t => t[0] === thema)[1] : 'Alle Grafiken';
  I.innerHTML = `<div class="bib-kopf"><h2>${name}</h2><p>${thema ? liste(thema).length : G.length} weitere Grafiken zum Stöbern und Selberklicken – Zusammenhänge zwischen Kreisen und Ländern, Ursachen von Preisen, Netz, Rohstoffe und Wasserstoff. Anders als die übrigen Analytics-Seiten aktualisieren sie sich nicht laufend, sondern haben einen festen Datenstand und werden neu gerechnet, wenn neue Jahreszahlen vorliegen.</p>
    <input id="bib-q" type="search" placeholder="${thema ? 'In diesem Thema' : 'In allen Grafiken'} suchen" autocomplete="off" aria-label="Grafiken filtern"></div>` +
    (thema ? TH.filter(t => t[0] === thema) : TH).map(([k, n]) => `<section class="bib"><h3>${n} <small>${liste(k).length}</small></h3><div class="bib-grid">${liste(k).map(karte).join('')}</div></section>`).join('') +
    '<p class="leer" id="bib-leer" hidden>Keine Grafik passt zu dieser Suche.</p>';
  $('bib-q').addEventListener('input', () => { const w = norm($('bib-q').value).split(' ').filter(Boolean);
    I.querySelectorAll('.gk').forEach(a => a.hidden = !w.every(x => a.dataset.t.includes(x)));
    I.querySelectorAll('.bib').forEach(s => s.hidden = !s.querySelector('.gk:not([hidden])'));
    $('bib-leer').hidden = !!I.querySelector('.gk:not([hidden])'); });
}
