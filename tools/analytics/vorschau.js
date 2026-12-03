// Macht für jede Grafik der Bibliothek ein kleines Vorschaubild: nur die Grafik selbst (größtes SVG/Canvas der Karte).
const {chromium} = require('playwright'); const {lokal, BASE} = require('./lokal.js'); const fs = require('fs');
const ZIEL = require('path').join(__dirname, '..', '..', 'grafiken', 'vorschau'); fs.mkdirSync(ZIEL, {recursive: true});
const ROH = __dirname + '/vorschau_roh'; fs.mkdirSync(ROH, {recursive: true});
(async () => {
  const b = await chromium.launch(); const ctx = await b.newContext({viewport: {width: 1300, height: 900}, deviceScaleFactor: 1}); await lokal(ctx);
  const kat = JSON.parse(fs.readFileSync(require('path').join(__dirname, '..', '..', 'grafiken', 'katalog.json'))).grafiken; let n = 0;
  for (const seite of [...new Set(kat.map(k => k.seite))]) {
    const p = await ctx.newPage(); await p.goto(BASE + seite); await p.waitForTimeout(3500);
    await p.addStyleTag({content: '.gkopf{position:static!important}.tip{display:none!important}'});
    for (const k of kat.filter(x => x.seite === seite)) {
      const box = await p.evaluate(nr => { const c = document.getElementById('k' + nr); if (!c) return null;
        const els = [...c.querySelectorAll('svg, canvas')].filter(e => !e.closest('.seg, button, .leg, .ctl')).map(e => [e, e.getBoundingClientRect()]).filter(([, r]) => r.width > 120 && r.height > 60);
        if (!els.length) return null; els.sort((a, b) => b[1].width * b[1].height - a[1].width * a[1].height);
        const [e] = els[0]; e.scrollIntoView({block: 'center'}); const r = e.getBoundingClientRect(); return {x: r.x + scrollX, y: r.y + scrollY, width: r.width, height: Math.min(r.height, r.width * 0.9)}; }, k.nr);
      await p.waitForTimeout(250);
      if (box) await p.screenshot({path: `${ROH}/k${k.nr}.png`, clip: box, fullPage: true});
      else { const c = await p.$('#k' + k.nr); await c.screenshot({path: `${ROH}/k${k.nr}.png`}); }
      n++;
    }
    await p.close(); console.log(seite, 'fertig');
  }
  console.log(n, 'Bilder'); await b.close();
})();
