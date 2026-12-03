<script>
// Merkt sich, welche Elemente beim Darüberfahren Werte zeigen – daraus entsteht die Tabelle jeder Grafik
window.__hv = [];
(() => { const orig = EventTarget.prototype.addEventListener;
  EventTarget.prototype.addEventListener = function (typ, fn, opt) { if (/^(mousemove|pointermove|mouseenter|pointerenter|mouseover|mouseleave|pointerleave|mouseout)$/.test(typ) && this instanceof Element) window.__hv.push([this, typ, fn]); return orig.call(this, typ, fn, opt); }; })();
</script>
