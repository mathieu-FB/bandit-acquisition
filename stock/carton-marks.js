// ============================================================
// Carton marks : un document Word par référence (SKU) à partir du template
// stock/templates/carton-marks.docx — photo produit, logo, nom, SKU, CIP,
// code-barres EAN-13 (généré ici, PNG sans dépendance), quantité par carton,
// poids net/brut, dimensions carton, « CARTON No. i / N » (une page par carton).
// Le docx est un zip : on remplace le texte des paragraphes (en gardant leur
// mise en forme), les images (photo, code-barres) et on duplique le corps par carton.
// ============================================================
'use strict';
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const JSZip = require('jszip');

const TEMPLATE = path.join(__dirname, 'templates', 'carton-marks.docx');
const MIME_DOCX = 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
const esc = (s) => String(s ?? '').replace(/[&<>]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));

// ---------- PNG minimal (RGB 8 bits, filtre 0) ----------
const CRC_TABLE = (() => { const t = new Int32Array(256); for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; t[n] = c; } return t; })();
const crc32 = (buf) => { let c = -1; for (let i = 0; i < buf.length; i++) c = CRC_TABLE[(c ^ buf[i]) & 0xFF] ^ (c >>> 8); return (c ^ -1) >>> 0; };
function pngEncode(width, height, pixelAt /* (x, y) => 0 noir | 1 blanc */) {
  const stride = width * 3 + 1;
  const raw = Buffer.alloc(stride * height);
  for (let y = 0; y < height; y++) { raw[y * stride] = 0; for (let x = 0; x < width; x++) { const v = pixelAt(x, y) ? 255 : 0; const o = y * stride + 1 + x * 3; raw[o] = v; raw[o + 1] = v; raw[o + 2] = v; } }
  const chunk = (type, data) => { const len = Buffer.alloc(4); len.writeUInt32BE(data.length); const td = Buffer.concat([Buffer.from(type, 'ascii'), data]); const crc = Buffer.alloc(4); crc.writeUInt32BE(crc32(td)); return Buffer.concat([len, td, crc]); };
  const ihdr = Buffer.alloc(13); ihdr.writeUInt32BE(width, 0); ihdr.writeUInt32BE(height, 4); ihdr[8] = 8; ihdr[9] = 2;
  return Buffer.concat([Buffer.from([0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]), chunk('IHDR', ihdr), chunk('IDAT', zlib.deflateSync(raw, { level: 9 })), chunk('IEND', Buffer.alloc(0))]);
}

// ---------- EAN-13 ----------
const L = ['0001101', '0011001', '0010011', '0111101', '0100011', '0110001', '0101111', '0111011', '0110111', '0001011'];
const G = ['0100111', '0110011', '0011011', '0100001', '0011101', '0111001', '0000101', '0010001', '0001001', '0010111'];
const R = L.map(s => s.replace(/[01]/g, c => (c === '0' ? '1' : '0')));
const PARITY = ['LLLLLL', 'LLGLGG', 'LLGGLG', 'LLGGGL', 'LGLLGG', 'LGGLLG', 'LGGGLL', 'LGLGLG', 'LGLGGL', 'LGGLGL'];
function ean13Checksum(d12) { let s = 0; for (let i = 0; i < 12; i++) s += Number(d12[i]) * (i % 2 ? 3 : 1); return (10 - s % 10) % 10; }
function validEan13(code) { const s = String(code || '').replace(/\s/g, ''); return /^\d{13}$/.test(s) && ean13Checksum(s) === Number(s[12]) ? s : null; }
function ean13Modules(code) {
  const d = code.split('').map(Number);
  let s = '101';
  for (let i = 1; i <= 6; i++) s += (PARITY[d[0]][i - 1] === 'L' ? L : G)[d[i]];
  s += '01010';
  for (let i = 7; i <= 12; i++) s += R[d[i]];
  return s + '101';
}
// PNG du code-barres (barres seules ; les chiffres sont écrits en texte sous l'image).
function barcodePng(code, { module = 4, height = 150, quiet = 10 } = {}) {
  const m = ean13Modules(code);
  const width = (m.length + 2 * quiet) * module;
  const guard = new Set([0, 1, 2, 45, 46, 47, 48, 49, 92, 93, 94]); // barres de garde plus longues
  return { buffer: pngEncode(width, height, (x, y) => { const i = Math.floor(x / module) - quiet; if (i < 0 || i >= m.length) return 1; if (m[i] !== '1') return 1; return y < height - (guard.has(i) ? 0 : Math.round(height * 0.08)) ? 0 : 1; }), width, height };
}

// ---------- Dimensions d'une image (pour garder les proportions dans Word) ----------
function imageSize(buf) {
  if (buf.length > 24 && buf.readUInt32BE(0) === 0x89504E47) return { type: 'png', ext: 'png', width: buf.readUInt32BE(16), height: buf.readUInt32BE(20) };
  if (buf.length > 4 && buf[0] === 0xFF && buf[1] === 0xD8) {
    let i = 2;
    while (i + 9 < buf.length) {
      if (buf[i] !== 0xFF) { i++; continue; }
      const marker = buf[i + 1];
      if (marker >= 0xC0 && marker <= 0xCF && ![0xC4, 0xC8, 0xCC].includes(marker)) return { type: 'jpeg', ext: 'jpeg', height: buf.readUInt16BE(i + 5), width: buf.readUInt16BE(i + 7) };
      i += 2 + buf.readUInt16BE(i + 2);
    }
    return { type: 'jpeg', ext: 'jpeg', width: 0, height: 0 };
  }
  return null;
}

// ---------- Manipulation du document.xml ----------
const paraTextOf = (p) => [...p.matchAll(/<w:t(?: [^>]*)?>([^<]*)<\/w:t>/g)].map(m => m[1]).join('');
// Remplace tout le texte d'un paragraphe par un seul run (mise en forme du 1er run / du paragraphe conservée).
function setParaText(p, text) {
  const open = p.match(/^<w:p(?: [^>]*)?>/)[0];
  const pPr = (p.match(/<w:pPr>[\s\S]*?<\/w:pPr>/) || [''])[0];
  const firstRun = p.match(/<w:r(?: [^>]*)?>([\s\S]*?)<\/w:r>/);
  let rPr = firstRun ? (firstRun[1].match(/<w:rPr>[\s\S]*?<\/w:rPr>/) || [''])[0] : '';
  if (!rPr) rPr = (pPr.match(/<w:rPr>[\s\S]*?<\/w:rPr>/) || [''])[0];
  return `${open}${pPr}<w:r>${rPr}<w:t xml:space="preserve">${esc(text)}</w:t></w:r></w:p>`;
}
const setDrawingSize = (xml, cx, cy) => xml.replace(/<wp:extent cx="\d+" cy="\d+"/, `<wp:extent cx="${cx}" cy="${cy}"`).replace(/<a:ext cx="\d+" cy="\d+"/, `<a:ext cx="${cx}" cy="${cy}"`);
const fmtKg = (v) => (v == null ? 'XX' : String(Math.round(v * 100) / 100).replace('.', ','));
const fmtCm = (v) => (v == null ? 'XX' : String(Math.round(v * 10) / 10).replace('.', ','));

/**
 * Génère le docx des carton marks d'une ligne de commande.
 * @param {Object} o
 * @param {Object} o.ligne — { sku, qte_commandee, qte_annulee_fournisseur }
 * @param {Object} o.ref — ligne du référentiel (nom_court, cip, ean_13, colisage, poids_net, poids_brut, carton_*, image_url)
 * @param {string} o.reference — référence de la commande (PET-2612-01)
 * @param {Buffer|null} [o.photo] — image produit (jpeg/png) ; null → emplacement retiré
 * @returns {Promise<{buffer:Buffer, filename:string, mime:string, sku:string, cartons:number|null, pages:number, manques:string[]}>}
 */
async function build({ ligne, ref = {}, reference, photo = null }) {
  const manques = [];
  const qty = Math.max(0, Number(ligne.qte_commandee || 0) - Number(ligne.qte_annulee_fournisseur || 0));
  const cartonsFourn = Number(ref.cartons_fournisseur) > 0 ? Math.ceil(Number(ref.cartons_fournisseur)) : null; // packing list fournisseur
  let colisage = Number(ref.colisage) > 1 ? Number(ref.colisage) : null;
  if (!colisage && cartonsFourn && qty) colisage = Math.ceil(qty / cartonsFourn);
  if (!colisage) manques.push('colisage');
  const cartons = cartonsFourn || (colisage ? Math.ceil(qty / colisage) : null);
  const net = ref.carton_poids_net != null ? Number(ref.carton_poids_net) : (ref.poids_net != null && colisage ? ref.poids_net * colisage : null);
  const gross = ref.carton_poids_brut != null ? Number(ref.carton_poids_brut) : (ref.poids_brut != null && colisage ? ref.poids_brut * colisage : null);
  if (net == null) manques.push('poids net');
  if (gross == null) manques.push('poids brut carton');
  const dims = ['carton_longueur', 'carton_largeur', 'carton_hauteur'].map(k => (ref[k] != null ? Number(ref[k]) : null));
  if (dims.some(v => v == null)) manques.push('dimensions carton');
  const ean = validEan13(ref.ean_13);
  if (!ean) manques.push(ref.ean_13 ? 'EAN-13 invalide' : 'EAN-13');
  if (!ref.cip) manques.push('CIP');
  if (!photo) manques.push('photo');
  const nom = (ref.nom_court || ref.nom_long || ligne.sku).toUpperCase();

  const zip = await JSZip.loadAsync(fs.readFileSync(TEMPLATE));
  let xml = await zip.file('word/document.xml').async('string');
  let rels = await zip.file('word/_rels/document.xml.rels').async('string');
  const relTarget = (rid) => (rels.match(new RegExp(`<Relationship Id="${rid}"[^>]*Target="([^"]+)"`)) || [])[1];

  // Corps : paragraphes avant <w:sectPr>
  const bodyStart = xml.indexOf('<w:body>') + '<w:body>'.length;
  const sectAt = xml.lastIndexOf('<w:sectPr');
  const head = xml.slice(0, bodyStart), tail = xml.slice(sectAt);
  let paras = xml.slice(bodyStart, sectAt).match(/<w:p[ >][\s\S]*?<\/w:p>/g) || [];
  paras = paras.map(p => p.replace(/ w14:(paraId|textId)="[^"]*"/g, '')); // identifiants uniques : retirés avant duplication

  // Images : rId du 1er dessin (photo, carré), du 3e (code-barres)
  const drawings = paras.flatMap(p => [...p.matchAll(/<w:r(?: [^>]*)?>(?:(?!<\/w:r>)[\s\S])*?<w:drawing>[\s\S]*?<\/w:drawing>[\s\S]*?<\/w:r>/g)].map(m => m[0]));
  const embeds = drawings.map(d => (d.match(/r:embed="(rId\d+)"/) || [])[1]);
  const photoRid = embeds[0], barcodeRid = embeds[2];
  const photoBox = Number((drawings[0].match(/<wp:extent cx="(\d+)"/) || [])[1]) || 2256817;
  const barcodeBox = Number((drawings[2] && drawings[2].match(/<wp:extent cx="(\d+)"/) || [])[1]) || 2801566;
  const barcodeIdx = drawings[2] ? paras.findIndex(p => p.includes(drawings[2])) : -1; // repéré avant un éventuel retrait du dessin

  // Photo : remplace le média (nouveau fichier au bon format) ou retire le dessin
  const photoInfo = photo ? imageSize(photo) : null;
  if (photoInfo && photoRid) {
    const old = relTarget(photoRid);
    const target = `media/photo.${photoInfo.ext}`;
    rels = rels.replace(new RegExp(`(<Relationship Id="${photoRid}"[^>]*Target=")[^"]+`), `$1${target}`);
    if (old) zip.remove('word/' + old);
    zip.file('word/' + target, photo);
    const ratio = photoInfo.width && photoInfo.height ? photoInfo.height / photoInfo.width : 1;
    const cx = ratio > 1 ? Math.round(photoBox / ratio) : photoBox, cy = ratio > 1 ? photoBox : Math.round(photoBox * ratio);
    paras = paras.map(p => p.replace(drawings[0], setDrawingSize(drawings[0], cx, cy)));
  } else if (photoRid) {
    dropDrawing(0, photoRid);
  }
  // Code-barres
  if (barcodeRid) {
    if (ean) {
      const bc = barcodePng(ean);
      const old = relTarget(barcodeRid);
      rels = rels.replace(new RegExp(`(<Relationship Id="${barcodeRid}"[^>]*Target=")[^"]+`), `$1media/barcode.png`);
      if (old) zip.remove('word/' + old);
      zip.file('word/media/barcode.png', bc.buffer);
      const cx = barcodeBox, cy = Math.round(barcodeBox * bc.height / bc.width);
      paras = paras.map(p => p.replace(drawings[2], setDrawingSize(drawings[2], cx, cy)));
    } else dropDrawing(2, barcodeRid);
  }
  // Retire un dessin du template (photo ou code-barres absents) avec son média et sa relation.
  function dropDrawing(idx, rid) {
    const old = relTarget(rid);
    paras = paras.map(p => p.replace(drawings[idx], ''));
    rels = rels.replace(new RegExp(`<Relationship Id="${rid}"[^>]*/>`), '');
    if (old) zip.remove('word/' + old);
  }
  let ct = await zip.file('[Content_Types].xml').async('string');
  for (const [ext, mime] of [['png', 'image/png'], ['jpeg', 'image/jpeg']]) if (!new RegExp(`Extension="${ext}"`, 'i').test(ct)) ct = ct.replace('</Types>', `<Default Extension="${ext}" ContentType="${mime}"/></Types>`);
  zip.file('[Content_Types].xml', ct);
  zip.file('word/_rels/document.xml.rels', rels);

  // Texte des paragraphes
  let titleDone = false;
  paras = paras.map((p, i) => {
    const t = paraTextOf(p).trim();
    if (/^SKU\s*:/i.test(t)) return setParaText(p, `SKU : ${ligne.sku}`);
    if (/^CIP\s*:/i.test(t)) return setParaText(p, `CIP : ${ref.cip || 'XX'}`);
    if (/^QTY\s*\/\s*CTN/i.test(t)) return setParaText(p, `QTY/CTN: ${colisage || 'XX'}`);
    if (/^Net Weight/i.test(t)) return setParaText(p, `Net Weight : ${fmtKg(net)} kg`);
    if (/^Gross Weight/i.test(t)) return setParaText(p, `Gross Weight : ${fmtKg(gross)} kg`);
    if (/^CTN SIZE/i.test(t)) return setParaText(p, `CTN SIZE: ${dims.map(fmtCm).join('cm / ')}cm`);
    if (/^CARTON No/i.test(t)) return setParaText(p, 'CARTON No. {{i}} / {{n}}');
    if (!titleDone && t && !/^(SKU|CIP)/i.test(t) && i < (barcodeIdx < 0 ? paras.length : barcodeIdx)) { titleDone = true; return setParaText(p, nom); }
    return p;
  });
  // Chiffres de l'EAN sous le code-barres (le PNG ne contient que les barres)
  if (barcodeIdx >= 0) {
    const sz = (paras[barcodeIdx].match(/<w:sz w:val="(\d+)"/) || [, '32'])[1];
    paras.splice(barcodeIdx + 1, 0, `<w:p><w:pPr><w:jc w:val="center"/></w:pPr><w:r><w:rPr><w:sz w:val="${sz}"/><w:szCs w:val="${sz}"/></w:rPr><w:t xml:space="preserve">${ean ? `EAN ${ean}` : 'EAN : XX'}</w:t></w:r></w:p>`);
  }

  // Une page par carton
  const pages = cartons || 1;
  const pageBreak = '<w:p><w:r><w:br w:type="page"/></w:r></w:p>';
  const body = [];
  for (let i = 1; i <= pages; i++) {
    const lastQty = cartons && i === cartons && qty % colisage ? qty % colisage : null;
    body.push(paras.map(p => p.replace('CARTON No. {{i}} / {{n}}', `CARTON No. ${cartons ? i : 'XX'} / ${cartons || 'XX'}`).replace(/QTY\/CTN: \d+/, lastQty ? `QTY/CTN: ${lastQty}` : `QTY/CTN: ${colisage || 'XX'}`)).join(''));
  }
  xml = head + body.join(pageBreak) + tail;
  zip.file('word/document.xml', xml);
  const buffer = await zip.generateAsync({ type: 'nodebuffer', compression: 'DEFLATE' });
  return { buffer, filename: `Carton-marks ${String(reference || '').replace(/[^A-Za-z0-9+_-]+/g, '_')} ${ligne.sku}.docx`, mime: MIME_DOCX, sku: ligne.sku, cartons, pages, manques, ean };
}

module.exports = { build, barcodePng, ean13Modules, validEan13, imageSize, MIME_DOCX, TEMPLATE };
