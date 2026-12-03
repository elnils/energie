// Liefert Seiten des Repos im Test direkt aus dem Dateisystem (ohne laufenden Server)
const fs = require('fs'), path = require('path');
const ROOT = path.join(__dirname, '..', '..'), BASE = 'http://energie.test/';
const TYP = {'.html': 'text/html; charset=utf-8', '.json': 'application/json', '.jsonl': 'text/plain', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.png': 'image/png', '.webmanifest': 'application/manifest+json'};
async function lokal(ctx) {
  await ctx.route(BASE + '**', async r => {
    const u = new URL(r.request().url()); let f = path.join(ROOT, decodeURIComponent(u.pathname));
    if (!f.startsWith(ROOT)) return r.fulfill({status: 403});
    if (f.endsWith('/')) f += 'index.html';
    if (!fs.existsSync(f) || fs.statSync(f).isDirectory()) return r.fulfill({status: 404, body: ''});
    r.fulfill({status: 200, contentType: TYP[path.extname(f)] || 'application/octet-stream', body: fs.readFileSync(f)});
  });
}
module.exports = {lokal, BASE};
