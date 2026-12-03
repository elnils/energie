// Liest alle Entwurfsseiten: Nummer, Titel, Befund, Abschnitt, Takt – und macht Vorschaubilder.
const {chromium} = require('playwright'); const fs = require('fs');
(async () => {
  const b = await chromium.launch(); const kat = []; fs.mkdirSync(__dirname + '/vorschau', {recursive: true});
  for (const f of ['entwuerfe.html', 'entwuerfe2.html', 'entwuerfe3.html', 'entwuerfe4.html', 'entwuerfe5.html', 'entwuerfe6.html', 'entwuerfe7.html', 'entwuerfe8.html']) {
    const p = await b.newPage({viewport: {width: 1300, height: 900}, deviceScaleFactor: 1}); const errs = [];
    p.on('pageerror', e => errs.push(e.message));
    await p.goto('file://' + __dirname + '/' + f); await p.waitForTimeout(2500);
    const daten = await p.evaluate(() => [...document.querySelectorAll('section.card')].map(c => {
      let ab = c.closest('.grid')?.previousElementSibling; while (ab && !ab.classList.contains('abschnitt')) ab = ab.previousElementSibling;
      const h = c.querySelector('h2'), nr = h.querySelector('.nr')?.textContent;
      return {id: c.id, nr: nr ? +nr : +c.id.slice(1), titel: [...h.childNodes].filter(n => !(n.classList && n.classList.contains('nr'))).map(n => n.textContent).join('').trim(),
              befund: (c.querySelector('.befund')?.textContent || '').trim(), abschnitt: ab ? ab.textContent.trim() : '', takt: c.querySelector('.takt')?.textContent || ''}; }));
    const karten = await p.$$('section.card');
    for (let i = 0; i < karten.length; i++) { const d = daten[i]; d.seite = f; await karten[i].screenshot({path: `${__dirname}/vorschau/k${d.nr}.jpg`, type: 'jpeg', quality: 62}); kat.push(d); }
    console.log(f, daten.length, errs); await p.close();
  }
  fs.writeFileSync(__dirname + '/katalog.json', JSON.stringify(kat.sort((a, b) => a.nr - b.nr)));
  console.log('Grafiken', kat.length); await b.close();
})();
