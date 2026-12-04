/* Nutzungsmessung für alle Seiten: Dashboard (index.html), Energie Analytics und die Grafikseiten.

   Google Analytics setzt Cookies und überträgt Daten an Google, auch in die USA. Deshalb wird hier vor
   einer ausdrücklichen Zustimmung nichts geladen und nichts gesendet. Die Zustimmung gilt für alle
   Seiten gemeinsam (gleicher Schlüssel im localStorage). Das Dashboard zeigt seinen eigenen Dialog und
   ruft Messung.setzen(); auf den übrigen Seiten bringt dieses Skript einen gleichwertigen Dialog mit.

   Gemessen wird, was auf den Seiten passiert, nicht wer es tut:
     tab_view          Reiterwechsel im Dashboard (tab_name)
     navigation        Kategorien, Sprungmarken, Seitenwechsel innerhalb der Seite
     werkzeug          Merken, Tabelle, Download (PNG/SVG/CSV), Teilen, Zitieren, Favoriten, Erklärungen
     filter            Umschalter, Zeiträume, Kartenebenen, Auswahlfelder, Häkchen
     regler            Zeitregler (einmal je Regler und Seitenaufruf)
     klick             alle übrigen Knöpfe
     link_intern/link_extern  angeklickte Links mit Ziel
     search            Suchbegriffe (GA-Standardereignis, gekürzt), suche_treffer: angeklicktes Ergebnis
     grafik_gesehen    Grafik mindestens 2 Sekunden zur Hälfte im Bild (einmal je Grafik und Seitenaufruf)
     grafik_hover      Maus länger auf einer Grafik (einmal je Grafik und Seitenaufruf)
     grafik_klick      Klick in eine Grafik oder Karte, mit dem Objekt aus dem Tooltip (z. B. Gemeinde)
     scroll_tiefe      25/50/75/100 % der Seite
     kopieren, drucken, js_fehler
   Parameter: seite, bereich, grafik, grafik_titel, element, aktion, wert, ziel, objekt, prozent.
   Damit sie in den GA-Berichten erscheinen, müssen sie dort einmal als benutzerdefinierte Dimensionen
   (Ereignisbereich) angelegt werden. Mit ?ga_debug=1 in der Adresse erscheinen die Ereignisse in der
   DebugView von Google Analytics und in der Browser-Konsole. */
(() => {
  if (window.Messung) return;
  const GA_ID = 'G-TYK6N7Y5R5', KEY = 'energydash:consent:v3', ALT = ['energydash:consent:v2', 'energydash:consent'];
  const DEBUG = /[?&]ga_debug=1/.test(location.search);
  let LOG = DEBUG; try { LOG ||= localStorage.getItem('energydash:messung:log') === '1'; } catch (e) {}
  const m = location.pathname.match(/\/grafiken\/([\w-]+)\.html$/);
  const SEITE = m ? 'grafiken/' + m[1] : /analytics\.html$/.test(location.pathname) ? 'analytics' : 'dashboard';
  const kurz = (s, n = 80) => String(s ?? '').replace(/\s+/g, ' ').trim().slice(0, n);
  let an = false;

  const zustimmung = () => { try { return localStorage.getItem(KEY); } catch (e) { return null; } };

  const bereich = () => {
    if (SEITE === 'dashboard') return document.querySelector('.tab.active')?.dataset.tab || '';
    if (SEITE === 'analytics') return location.hash.replace(/^#/, '').split(/[/?&]/)[0] || 'start';
    return '';
  };

  function senden(name, p = {}) {
    if (!an) return;
    const d = {seite: SEITE, bereich: bereich(), ...p};
    for (const k in d) if (d[k] === '' || d[k] == null) delete d[k];
    if (LOG) console.debug('[messung]', name, d);
    window.gtag('event', name, d);
  }

  function laden() {
    if (an) return;
    an = true; window.__gaLoaded = true;
    window.dataLayer = window.dataLayer || [];
    window.gtag = window.gtag || function () { window.dataLayer.push(arguments); };
    // Consent Mode: Werbung bleibt immer abgelehnt, danach wird nie gefragt.
    window.gtag('consent', 'default', {ad_storage: 'denied', ad_user_data: 'denied', ad_personalization: 'denied', analytics_storage: 'granted'});
    const s = document.createElement('script'); s.async = true; s.src = 'https://www.googletagmanager.com/gtag/js?id=' + GA_ID; document.head.appendChild(s);
    window.gtag('js', new Date());
    const dunkel = document.documentElement.dataset.theme === 'dark' || (!document.documentElement.dataset.theme && matchMedia('(prefers-color-scheme: dark)').matches);
    window.gtag('set', 'user_properties', {
      farbschema: dunkel ? 'dunkel' : 'hell',
      geraet: innerWidth < 700 ? 'mobil' : innerWidth < 1100 ? 'tablet' : 'desktop',
      anzeige: matchMedia('(display-mode: standalone)').matches ? 'app' : 'browser'});
    const cfg = {anonymize_ip: true, content_group: SEITE};
    if (DEBUG) cfg.debug_mode = true;
    window.gtag('config', GA_ID, cfg);
    beobachten();
  }

  function setzen(ja) {
    try { localStorage.setItem(KEY, ja ? 'granted' : 'denied'); ALT.forEach(k => localStorage.removeItem(k)); } catch (e) {}
    if (ja) { const neu = !an; laden(); if (neu) senden('zustimmung', {aktion: 'ja'}); }
  }

  // ── Was wo geklickt wurde ───────────────────────────────────────────
  const BEHAELTER = 'section.card[id], section.sek[id], .fav, .card';
  function kontext(el) {
    const c = el && el.closest && el.closest(BEHAELTER);
    if (!c) return {};
    let id = c.id || '', titel = '';
    if (c.matches('.fav')) {
      const f = (c.getAttribute('onclick') || '').match(/'([^']+)'/);
      id = 'fav:' + (f ? f[1] : ''); titel = c.querySelector('.fav-lbl')?.textContent;
    } else {
      if (c.matches('.sek')) id = id.replace(/^s-/, '');
      if (!id) id = c.querySelector('canvas[id], svg[id]')?.id || c.dataset.src || '';
      titel = c.querySelector('h2, h3, .card-title')?.textContent;
    }
    return {grafik: kurz(id, 60), grafik_titel: kurz(String(titel ?? '').trim().replace(/^\d+\s*/, ''), 90)};
  }
  const name = el => {
    const t = kurz(el.textContent, 60);
    return /[\p{L}\p{N}]{2}/u.test(t) ? t : kurz(el.getAttribute('aria-label') || el.title || el.value || t, 60);
  };

  let letzteSuche = '', sucheZeit = 0;
  function klick(e) {
    const el = e.target.closest && e.target.closest('a[href], button, [role=button], [role=tab], summary');
    if (!el) return grafikKlick(e);
    if (el.closest('#consent, .ms-consent')) return;
    const k = kontext(el), n = name(el);
    if (letzteSuche && Date.now() - sucheZeit < 30000 && el.closest('[id*="such" i], [class*="such" i], [id*="treffer" i], [class*="treffer" i]'))
      senden('suche_treffer', {search_term: letzteSuche, element: n, ...k});
    const a = el.dataset.a;
    if (a) return senden('werkzeug', {aktion: a, element: n, ...k});
    if (el.matches('.fav-star, .stern')) return senden('werkzeug', {aktion: 'favorit', element: n, ...k});
    if (el.matches('.fav-info')) return senden('werkzeug', {aktion: 'erklaerung', ...k});
    if (el.matches('.tab')) return;                  // kommt als tab_view
    if (el.matches('.kat')) return senden('navigation', {aktion: 'kategorie', element: n});
    if (el.tagName === 'A') {
      const h = el.getAttribute('href') || '';
      if (h.startsWith('#')) return senden('navigation', {aktion: 'sprung', ziel: kurz(h, 60), element: n, ...k});
      const extern = el.host && el.host !== location.host;
      return senden(extern ? 'link_extern' : 'link_intern', {ziel: kurz(extern ? el.href : h, 100), element: n, ...k});
    }
    const g = el.parentElement, geschwister = g ? g.querySelectorAll(':scope > button').length : 0;
    if (el.dataset.k || (geschwister >= 2 && !el.closest('header, .kopf, .gkopf, .wz, .schiene')))
      return senden('filter', {aktion: kurz(g.id || g.className, 40), wert: kurz(el.dataset.k || n, 60), element: n, ...k});
    senden('klick', {aktion: kurz(el.id || el.className, 40), element: n, ...k});
  }

  // Klick in eine Grafik oder Karte: Was gerade im Tooltip steht, ist das angeklickte Objekt.
  function tooltipText() {
    for (const t of document.querySelectorAll('#tip, .tip, .tooltip, #tt, .chart-tip')) {
      if (t.offsetParent === null && getComputedStyle(t).position !== 'fixed') continue;
      if (getComputedStyle(t).opacity === '0' || getComputedStyle(t).visibility === 'hidden') continue;
      const b = t.querySelector('b, strong'); const s = kurz((b || t).textContent, 80);
      if (s) return s;
    }
    return '';
  }
  function grafikKlick(e) {
    const g = e.target.closest && e.target.closest('svg, canvas');
    if (!g || !g.closest(BEHAELTER)) return;
    const k = kontext(g), pos = tooltipText();
    setTimeout(() => senden('grafik_klick', {...k, objekt: tooltipText() || pos}), 60);
  }

  function aenderung(e) {
    const el = e.target;
    if (!el.matches || el.closest('#consent, .ms-consent')) return;
    const k = kontext(el), id = kurz(el.id || el.name || el.closest('label')?.textContent, 40);
    if (el.matches('input[type=range]')) {
      if (geregelt.has(el)) return; geregelt.add(el);
      return senden('regler', {aktion: id, ...k});
    }
    if (el.matches('input[type=checkbox], input[type=radio]'))
      return senden('filter', {aktion: id, wert: el.type === 'radio' ? kurz(el.value, 40) : el.checked ? 'an' : 'aus', element: kurz(el.closest('label')?.textContent, 60), ...k});
    if (el.matches('select')) return senden('filter', {aktion: id, wert: kurz(el.selectedOptions[0]?.textContent, 60), ...k});
  }
  const geregelt = new WeakSet();

  let st;
  function suche(e) {
    const el = e.target;
    if (!el.matches || !el.matches('input[type=search], #q, #favsuche, .suche input, input.suche')) return;
    clearTimeout(st);
    st = setTimeout(() => {
      const q = kurz(el.value, 40).toLowerCase();
      sucheZeit = Date.now();
      // Keine Adressen oder langen Ziffernfolgen weitergeben
      if (q.length < 2 || q === letzteSuche || /@|\d{6,}/.test(q)) return;
      letzteSuche = q; senden('search', {search_term: q, ...kontext(el)});
    }, 1500);
  }

  // ── Welche Grafiken wirklich angesehen werden ───────────────────────
  function beobachten() {
    if (!('IntersectionObserver' in window)) return;
    const gesehen = new WeakSet(), uhr = new Map(), beob = new WeakSet();
    const io = new IntersectionObserver(eintraege => eintraege.forEach(x => {
      const c = x.target, genug = x.isIntersecting && (x.intersectionRatio >= .5 || x.intersectionRect.height >= innerHeight * .5);
      if (genug && !uhr.has(c) && !gesehen.has(c)) uhr.set(c, setTimeout(() => { gesehen.add(c); uhr.delete(c); io.unobserve(c); senden('grafik_gesehen', kontext(c)); }, 2000));
      if (!genug && uhr.has(c)) { clearTimeout(uhr.get(c)); uhr.delete(c); }
    }), {threshold: [0, .25, .5, .75, 1]});
    const scan = () => document.querySelectorAll(BEHAELTER).forEach(c => {
      if (beob.has(c) || c.parentElement?.closest(BEHAELTER) || !c.querySelector('svg, canvas, table')) return;
      beob.add(c); io.observe(c);
    });
    scan(); let mt; new MutationObserver(() => { clearTimeout(mt); mt = setTimeout(scan, 800); }).observe(document.body, {childList: true, subtree: true});

    // Maus länger als 0,8 s auf einer Grafik
    const schwebt = new WeakSet(); let hu = null, hc = null;
    document.addEventListener('pointerover', e => {
      if (e.pointerType && e.pointerType !== 'mouse') return;
      const g = e.target.closest && e.target.closest('svg, canvas'), c = g && g.closest(BEHAELTER);
      if (c === hc) return; clearTimeout(hu); hc = c;
      if (c && !schwebt.has(c)) hu = setTimeout(() => { schwebt.add(c); senden('grafik_hover', kontext(c)); }, 800);
    }, true);

    // Scrolltiefe (je Seite, im Dashboard je Reiter)
    const marken = [25, 50, 75, 100], erreicht = new Set();
    const tiefe = () => {
      const h = document.documentElement.scrollHeight - innerHeight; if (h < 200) return;
      const p = (scrollY / h) * 100;
      const b = bereich(); // im Dashboard je Reiter
      marken.forEach(x => { if (p >= x - 2 && !erreicht.has(b + x)) { erreicht.add(b + x); senden('scroll_tiefe', {prozent: x}); } });
    };
    let sr; addEventListener('scroll', () => { clearTimeout(sr); sr = setTimeout(tiefe, 400); }, {passive: true});
  }

  // ── Dialog für Seiten ohne eigenen (Analytics, Grafikseiten) ─────────
  const CSS = `.ms-consent{position:fixed;inset:0;z-index:1000;background:rgba(10,20,35,.55);backdrop-filter:blur(4px);-webkit-backdrop-filter:blur(4px);display:flex;align-items:center;justify-content:center;padding:20px}
.ms-box{background:var(--card,var(--surface,#fff));color:var(--text,#191919);border-radius:20px;box-shadow:0 24px 60px -12px rgba(10,20,35,.45);width:min(520px,100%);max-height:calc(100vh - 40px);overflow:auto;padding:26px 26px 20px;font-size:13px;line-height:1.6;font-family:inherit}
.ms-box strong{display:block;font-size:19px;letter-spacing:-.01em;margin-bottom:8px}
.ms-box p{margin:0 0 6px;color:var(--text2,#56657a)}
.ms-box .ms-klein{font-size:11.5px;color:var(--text3,var(--text2,#56657a))}
.ms-knoepfe{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:18px}
.ms-knoepfe button{min-height:48px;border-radius:12px;font:inherit;font-size:15px;font-weight:600;cursor:pointer;border:1px solid var(--border,#dde3eb);background:var(--bg,#f6f7f9);color:var(--text,#191919)}
.ms-knoepfe button.ms-ja{background:#2563eb;border-color:#2563eb;color:#fff}
.ms-knoepfe button:hover{filter:brightness(1.05)}
.ms-fuss{text-align:center;font-size:12px;margin:24px 0 18px}
.ms-fuss a{color:var(--text2,#56657a)}
.ms-consent[hidden]{display:none}
body.ms-offen{overflow:hidden}
@media (max-width:600px){.ms-consent{align-items:flex-end;padding:0}.ms-box{border-radius:20px 20px 0 0;padding:22px 18px calc(18px + env(safe-area-inset-bottom))}}`;
  function dialog() {
    let d = document.querySelector('.ms-consent');
    if (!d) {
      const st = document.createElement('style'); st.textContent = CSS; document.head.appendChild(st);
      d = document.createElement('div'); d.className = 'ms-consent'; d.setAttribute('role', 'dialog'); d.setAttribute('aria-modal', 'true'); d.setAttribute('aria-labelledby', 'ms-titel');
      d.innerHTML = `<div class="ms-box"><strong id="ms-titel">Dürfen wir die Nutzung messen?</strong>
<p>Mit Google Analytics sehen wir, welche Seiten, Grafiken und Funktionen genutzt werden: aufgerufene Seiten und Reiter, angeklickte Knöpfe und Links, Suchbegriffe und welche Grafiken angesehen werden. Dabei werden Cookies gesetzt und Daten an Google übertragen, auch in die USA. IP-Adressen werden gekürzt, es gibt keine Werbung.</p>
<p class="ms-klein">Ohne Zustimmung wird nichts geladen und kein Cookie gesetzt – alle Grafiken und Daten funktionieren trotzdem vollständig. Die Auswahl gilt für alle Seiten und lässt sich unten über „Datenschutz“ jederzeit ändern.</p>
<div class="ms-knoepfe"><button class="ms-nein" type="button">Ablehnen</button><button class="ms-ja" type="button">Einverstanden</button></div></div>`;
      d.querySelector('.ms-ja').onclick = () => { setzen(true); zu(); };
      d.querySelector('.ms-nein').onclick = () => { setzen(false); zu(); };
      document.body.appendChild(d);
    }
    d.hidden = false; document.body.classList.add('ms-offen');
    setTimeout(() => d.querySelector(zustimmung() === 'granted' ? '.ms-ja' : '.ms-nein')?.focus(), 0);
  }
  const zu = () => { const d = document.querySelector('.ms-consent'); if (d) d.hidden = true; document.body.classList.remove('ms-offen'); };
  const oeffnen = () => document.getElementById('consent') && typeof window.openConsent === 'function' ? window.openConsent() : dialog();

  function start() {
    document.addEventListener('click', klick, true);
    document.addEventListener('change', aenderung, true);
    document.addEventListener('input', suche, true);
    document.addEventListener('copy', () => senden('kopieren', kontext(getSelection()?.anchorNode?.parentElement)));
    addEventListener('beforeprint', () => senden('drucken'));
    let fehler = 0;
    addEventListener('error', e => { if (fehler++ < 5 && e.message) senden('js_fehler', {element: kurz(e.message, 100), ziel: kurz((e.filename || '').split('/').pop() + ':' + e.lineno, 60)}); });
    addEventListener('unhandledrejection', e => { if (fehler++ < 5) senden('js_fehler', {element: kurz(e.reason?.message || e.reason, 100), ziel: 'promise'}); });

    if (document.getElementById('consent')) return;      // Dashboard: eigener Dialog, ruft Messung.setzen()
    if (window.top === window) {
      const f = document.createElement('p'); f.className = 'ms-fuss';
      f.innerHTML = '<a href="#" role="button">Datenschutz</a>';
      f.firstChild.onclick = ev => { ev.preventDefault(); dialog(); };
      if (!document.querySelector('style[data-ms]')) { const s = document.createElement('style'); s.dataset.ms = '1'; s.textContent = '.ms-fuss{text-align:center;font-size:12px;margin:24px 0 18px}.ms-fuss a{color:var(--text2,#56657a)}'; document.head.appendChild(s); }
      document.body.appendChild(f);
    }
    const z = zustimmung();
    if (z === 'granted') laden();
    // Automatisierte Browser (Vorschaubilder, Tests) und eingebettete Ansichten bekommen keinen Dialog.
    else if (z === null && !navigator.webdriver && window.top === window) dialog();
  }

  window.Messung = {laden, setzen, zustimmung, ereignis: senden, oeffnen, kontext};
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();
})();
