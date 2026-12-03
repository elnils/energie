"""Verkleinert die Bildschirmfotos aus vorschau.js zu Vorschaubildern (560 × 350, weißer Rand weg) für „Alle Grafiken“."""
import os, glob
from PIL import Image, ImageChops
h = os.path.dirname(os.path.abspath(__file__))
ROH = os.path.join(h, 'vorschau_roh'); ZIEL = os.path.join(h, '..', '..', 'grafiken', 'vorschau')
os.makedirs(ZIEL, exist_ok=True)
W, H = 560, 350
for f in sorted(glob.glob(os.path.join(ROH, 'k*.png'))):
    im = Image.open(f).convert('RGB')
    bb = ImageChops.difference(im, Image.new('RGB', im.size, (255, 255, 255))).getbbox()
    if bb: im = im.crop((max(0, bb[0] - 6), max(0, bb[1] - 6), min(im.width, bb[2] + 6), min(im.height, bb[3] + 6)))
    s = min(W / im.width, H / im.height); im = im.resize((max(1, int(im.width * s)), max(1, int(im.height * s))), Image.LANCZOS)
    out = Image.new('RGB', (W, H), (255, 255, 255)); out.paste(im, ((W - im.width) // 2, (H - im.height) // 2))
    out.save(os.path.join(ZIEL, os.path.basename(f)[:-4] + '.jpg'), 'JPEG', quality=72, optimize=True, progressive=True)
print(len(glob.glob(os.path.join(ZIEL, '*.jpg'))), 'Vorschaubilder')
