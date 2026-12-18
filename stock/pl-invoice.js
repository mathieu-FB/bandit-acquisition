// ============================================================
// Packing list + commercial invoice sur le template transitaire (Sparx).
// On remplit le classeur modèle (stock/templates/transitaire-sparx.xlsx) sans
// toucher à sa mise en forme : feuilles « Packing List » et « Commercial Invoice »
// (les feuilles Instructions / Agents / Livraison sont conservées telles quelles).
// Un classeur par fournisseur (= exportateur) ; une expédition groupée multi-
// fournisseurs produit donc plusieurs classeurs.
// Données : référentiel SKU (désignation EN, EAN, HS code, origine, poids,
// colisage, données carton) et paramètres globaux (société, adresses).
// ============================================================
'use strict';
const path = require('path');
const ExcelJS = require('exceljs');

const TEMPLATE = path.join(__dirname, 'templates', 'transitaire-sparx.xlsx');
const MIME_XLSX = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
const DATA_FIRST = 16;      // première ligne de données dans les deux feuilles
const TEMPLATE_ROWS = 15;   // lignes 16..30 prévues dans le template
const SITES = { stock: { code: 'LEMPDES', destination: 'LEMPDES (Veto Santé / Bandit)' }, distributeur: { code: 'DOMLOUP', destination: 'DOMLOUP (Elvetis)' } };

const r2 = (v) => Math.round(v * 100) / 100;
const r3 = (v) => Math.round(v * 1000) / 1000;
const refOf = (b) => b.reference || b.numero;
const lines = (s) => String(s || '').split(/\r?\n|;\s*/).map(x => x.trim()).filter(Boolean);
const dayIso = (d) => d.toISOString().slice(0, 10);
const siteFor = (bdc) => SITES[(bdc.type_commande || 'stock') === 'distributeur' ? 'distributeur' : 'stock'];

// Bloc EXPORTER : identité lue sur la packing list du fournisseur (prioritaire), sinon fiche fournisseur.
function exporterBlock(f, e = null) {
  const adr = lines(f.adresse);
  const x = e || {};
  return [`Company: ${x.company || f.nom || ''}`, `Address: ${x.address || adr[0] || ''}`, `City / Country: ${x.city_country || adr.slice(1).join(', ')}`,
    `Phone / Email: ${[x.phone || f.contact, x.email || f.email].filter(Boolean).join(' / ')}`, `VAT No.: ${x.vat || f.tva || ''}`, `EORI No.: ${x.eori || f.eori || ''}`].join('\n');
}
function consigneeBlock(params, fallback) {
  if (!params.societe_nom && !params.societe_adresse) return fallback; // on garde le bloc French Bandit du template
  const adr = lines(params.societe_adresse);
  return [`Company: ${params.societe_nom || 'French Bandit'}`, `Address: ${adr[0] || ''}`, `City / Country: ${adr.slice(1).join(', ') || 'FRANCE'}`, `Phone / Email: ${[params.contact_livraison_tel, params.mail_reply_to].filter(Boolean).join(' / ')}`, `VAT No.: ${params.societe_tva || ''}`, `EORI No.: ${params.societe_eori || ''}`].join('\n');
}

// Insère des lignes de données au-delà des 15 du template : les fusions et formules
// situées sous la zone ne sont pas décalées par exceljs → on les gère à la main.
function ensureRows(ws, needed) {
  const extra = needed - TEMPLATE_ROWS;
  if (extra <= 0) return 0;
  const last = DATA_FIRST + TEMPLATE_ROWS - 1;
  const rowOf = (ref) => Number(ref.match(/\d+/)[0]);
  const below = ws.model.merges.filter(m => rowOf(m.split(':')[0]) > last);
  for (const m of below) ws.unMergeCells(m);
  ws.duplicateRow(last, extra, true);
  for (const m of below) ws.mergeCells(m.replace(/([A-Z]+)(\d+)/g, (_, c, r) => c + (Number(r) + extra)));
  return extra;
}
const setDate = (cell, d) => { cell.value = d; cell.numFmt = 'dd/mm/yyyy'; };

// Enrichit une ligne de commande avec le référentiel et note les données manquantes.
function enrich(l, ref, noteManque) {
  const r = ref || {};
  const qty = Math.max(0, Number(l.qte_commandee || 0) - Number(l.qte_annulee_fournisseur || 0));
  const desc = r.nom_en || r.nom_long || r.nom_court || '';
  if (!desc) noteManque(l.sku, 'désignation');
  if (!r.hs_code_10 && !r.hs_code_6) noteManque(l.sku, 'HS code');
  if (!r.pays_fabrication) noteManque(l.sku, 'origine');
  // Nombre de cartons annoncé par le fournisseur (packing list extraite) : prioritaire sur le calcul qté / colisage.
  const cartonsFourn = Number(r.cartons_fournisseur) > 0 ? Math.ceil(Number(r.cartons_fournisseur)) : null;
  let colisage = Number(r.colisage) > 1 ? Number(r.colisage) : null;
  if (!colisage && cartonsFourn && qty) colisage = Math.ceil(qty / cartonsFourn);
  if (!colisage) noteManque(l.sku, 'colisage');
  const cartonGross = r.carton_poids_brut != null ? Number(r.carton_poids_brut) : (r.poids_brut != null && colisage ? r3(r.poids_brut * colisage) : null);
  if (cartonGross == null) noteManque(l.sku, 'poids brut carton');
  const dims = ['carton_longueur', 'carton_largeur', 'carton_hauteur'].map(k => (r[k] != null ? Number(r[k]) : null));
  if (dims.some(v => v == null)) noteManque(l.sku, 'dimensions carton');
  return {
    sku: l.sku, qty, desc, hs: r.hs_code_10 || r.hs_code_6 || '', origin: r.pays_fabrication || '', ean: r.ean_13 || r.ean_12 || '',
    colisage, cartons: cartonsFourn || (colisage ? Math.ceil(qty / colisage) : null), cartonGross, dims,
    unit: l.pa_unitaire != null ? Number(l.pa_unitaire) : null, devise: l.devise || null,
  };
}

/**
 * @param {Object} o
 * @param {Array<{bdc:Object, fournisseur:Object, lignes:Array}>} o.commandes — commandes de l'expédition (porteuse en premier)
 * @param {Function} o.getRef — sku → ligne du référentiel (ou null)
 * @param {Object} o.params — paramètres globaux (clé → valeur)
 * @param {Date} [o.date]
 * @returns {Promise<{fichiers:Array, manques:Array, nb_lignes:number, totaux:Object}>}
 */
async function build({ commandes, getRef, params = {}, date = new Date() }) {
  if (!commandes || !commandes.length) throw new Error('aucune commande');
  const manques = [];
  const noteManque = (sku, champ) => { let m = manques.find(x => x.sku === sku); if (!m) manques.push(m = { sku, champs: [] }); if (!m.champs.includes(champ)) m.champs.push(champ); };
  const lead = commandes[0].bdc;
  const site = siteFor(lead);
  const allRefs = commandes.map(c => refOf(c.bdc));
  const mode = lead.mode_transport === 'mer' ? 'Sea freight' : lead.mode_transport === 'avion' ? 'Air freight' : '';

  // Un classeur par fournisseur
  const parFournisseur = new Map();
  for (const c of commandes) { const k = c.fournisseur.id; if (!parFournisseur.has(k)) parFournisseur.set(k, { fournisseur: c.fournisseur, commandes: [] }); parFournisseur.get(k).commandes.push(c); }

  const fichiers = [];
  const totauxAll = { qty: 0, cartons: 0, gross: 0 };
  for (const { fournisseur: f, commandes: cs } of parFournisseur.values()) {
    const refs = cs.map(c => refOf(c.bdc));
    const rows = [];
    for (const c of cs) for (const l of c.lignes) { const e = enrich(l, getRef(l.sku, c.bdc.id), noteManque); if (e.qty > 0) rows.push({ ...e, po: refOf(c.bdc), devise: c.bdc.devise || e.devise || f.devise || 'EUR' }); } // devise de la commande (prix saisis dans cette devise)
    if (!rows.length) continue;
    const n = rows.length;

    const wb = new ExcelJS.Workbook();
    await wb.xlsx.readFile(TEMPLATE);
    wb.calcProperties.fullCalcOnLoad = true; // Excel recalcule les formules à l'ouverture
    const pl = wb.getWorksheet('Packing List');
    const inv = wb.getWorksheet('Commercial Invoice');
    if (!pl || !inv) throw new Error('template transitaire : feuilles « Packing List » / « Commercial Invoice » introuvables');
    ensureRows(pl, n); ensureRows(inv, n);
    const nRows = Math.max(n, TEMPLATE_ROWS); // la zone de données garde au moins les 15 lignes du template
    const plTot = DATA_FIRST + nRows;      // ligne TOTALS (31 dans le template)
    const plNotes = plTot + 4;             // texte des notes (35)
    const invSub = DATA_FIRST + nRows + 1; // Goods subtotal (32)
    const invTot = invSub + 4;             // TOTAL INVOICE (36)
    const lastRow = DATA_FIRST + nRows - 1;

    // ---- Packing list : en-tête ----
    const consignee = consigneeBlock(params, pl.getCell('E4').value);
    const exporter = exporterBlock(f, (cs.find(c => c.exporter) || {}).exporter || null);
    pl.getCell('A4').value = exporter;
    // L'invoice reprend l'exporter par formule : valeur en cache mise à jour pour les aperçus sans recalcul (Drive, Quick Look)
    inv.getCell('A4').value = { formula: `IF('Packing List'!A4="","",'Packing List'!A4)`, result: exporter };
    pl.getCell('E4').value = consignee;
    pl.getCell('B10').value = refs.join(' + ');
    setDate(pl.getCell('D10'), date);
    pl.getCell('F10').value = refs.join(' + ');
    pl.getCell('D11').value = f.incoterm || '';
    pl.getCell('F11').value = mode;
    pl.getCell('J11').value = [...new Set(rows.map(r => r.origin).filter(Boolean))].join(', ');
    pl.getCell('D12').value = site.destination;
    pl.getCell('F12').value = params.transitaire_nom || 'Sparx Logistics';
    pl.getCell('J12').value = lead.transport_infos || '';
    // ---- Packing list : lignes ----
    let gross = 0, cartons = 0, qtyTot = 0;
    const sums = { E: 0, F: 0, G: 0, H: 0, L: 0, O: 0, P: 0 };
    rows.forEach((x, i) => {
      const r = DATA_FIRST + i;
      const row = pl.getRow(r);
      row.getCell(1).value = x.cartons;                                   // A  Numbers of cartons
      row.getCell(3).value = x.sku;                                       // C  Item reference
      row.getCell(4).value = x.desc;                                      // D  Description
      row.getCell(5).value = x.colisage;                                  // E  Quantity per carton
      const totalGross = x.cartons && x.cartonGross != null ? r3(x.cartonGross * x.cartons) : null;
      const volume = x.cartons && x.dims.every(v => v != null) ? r3(x.cartons * x.dims[0] * x.dims[1] * x.dims[2] / 1e6) : null;
      // Formules du template réécrites par ligne (avec valeur en cache pour les aperçus sans recalcul)
      const exact = x.colisage && x.cartons && x.cartons * x.colisage === x.qty; // sinon (dernier carton incomplet) la quantité est écrite en valeur
      row.getCell(6).value = exact ? { formula: `IF(OR(A${r}="",E${r}=""),"",A${r}*E${r})`, result: x.qty } : x.qty; // F Quantity
      row.getCell(7).value = x.cartonGross;                               // G  Unit gross weight (carton)
      row.getCell(8).value = x.cartons ? { formula: `IF(G${r}="","",G${r}*A${r})`, result: totalGross ?? '' } : (x.cartonGross != null ? x.cartonGross : null); // H Total gross
      [9, 10, 11].forEach((c, k) => { row.getCell(c).value = x.dims[k]; }); // I J K  L × W × H (cm)
      row.getCell(12).value = { formula: `IF(OR(A${r}="",I${r}="",J${r}="",K${r}=""),"",A${r}*I${r}*J${r}*K${r}/1000000)`, result: volume ?? '' }; // L Volume
      row.getCell(14).value = '';                                         // N  Multi réf (cartons mono-SKU)
      row.getCell(15).value = site.code === 'LEMPDES' ? x.qty : null;     // O  Lempdes
      row.getCell(16).value = site.code === 'DOMLOUP' ? x.qty : null;     // P  Domloup
      sums.E += x.colisage || 0; sums.F += x.qty; sums.G += x.cartonGross || 0; sums.H += totalGross || (x.cartons ? 0 : (x.cartonGross || 0)); sums.L += volume || 0;
      sums.O += site.code === 'LEMPDES' ? x.qty : 0; sums.P += site.code === 'DOMLOUP' ? x.qty : 0;
      qtyTot += x.qty; cartons += x.cartons || 0; gross += totalGross || 0;
    });
    // Lignes du template restées vides : leurs formules « partagées » pointaient sur la ligne 16 (réécrite) → on les pose explicitement.
    for (let r = DATA_FIRST + n; r < DATA_FIRST + TEMPLATE_ROWS; r++) {
      pl.getCell(`F${r}`).value = { formula: `IF(OR(A${r}="",E${r}=""),"",A${r}*E${r})`, result: '' };
      pl.getCell(`H${r}`).value = { formula: `IF(G${r}="","",G${r}*A${r})`, result: '' };
      pl.getCell(`L${r}`).value = { formula: `IF(OR(A${r}="",I${r}="",J${r}="",K${r}=""),"",A${r}*I${r}*J${r}*K${r}/1000000)`, result: '' };
      inv.getCell(`H${r}`).value = { formula: `IF(OR(E${r}="",G${r}=""),"",E${r}*G${r})`, result: '' };
    }
    for (const col of ['E', 'F', 'G', 'H', 'L', 'O', 'P']) pl.getCell(`${col}${plTot}`).value = { formula: `SUM(${col}${DATA_FIRST}:${col}${lastRow})`, result: r3(sums[col]) };
    const notes = [`Order(s): ${refs.join(' + ')}${allRefs.length > refs.length ? ` — shipped together with ${allRefs.filter(r => !refs.includes(r)).join(', ')}` : ''}.`, `Deliver to: ${site.destination} — appointment required (see sheet « Livraison »).`, 'Cartons mono-SKU, labelled with the carton marks provided.',
      manques.filter(m => rows.some(r => r.sku === m.sku)).length ? `Missing data to complete before dispatch: ${manques.filter(m => rows.some(r => r.sku === m.sku)).map(m => `${m.sku} (${m.champs.join(', ')})`).join(' ; ')}.` : null].filter(Boolean);
    pl.getCell(`A${plNotes}`).value = notes.join('\n');
    pl.getCell(`A${plNotes}`).alignment = { ...(pl.getCell(`A${plNotes}`).alignment || {}), wrapText: true, vertical: 'top' };

    // ---- Commercial invoice ----
    inv.getCell('E4').value = consignee;
    inv.getCell('B10').value = refs.join(' + ');
    setDate(inv.getCell('F10'), date);
    inv.getCell('B11').value = rows[0].devise;
    inv.getCell('F11').value = lines(f.adresse).slice(1).join(', ') || '';
    inv.getCell('H12').value = f.conditions_paiement || '';
    inv.getCell('F13').value = { formula: `IF('Packing List'!H${plTot}=0,"",'Packing List'!H${plTot})`, result: sums.H ? r3(sums.H) : '' };
    let amount = 0;
    rows.forEach((x, i) => {
      const r = DATA_FIRST + i;
      const row = inv.getRow(r);
      row.getCell(1).value = x.sku; row.getCell(2).value = x.desc; row.getCell(3).value = x.hs; row.getCell(4).value = x.origin;
      row.getCell(5).value = x.qty; row.getCell(6).value = 'pcs'; row.getCell(7).value = x.unit;
      row.getCell(8).value = { formula: `IF(OR(E${r}="",G${r}=""),"",E${r}*G${r})`, result: x.unit != null ? r2(x.unit * x.qty) : '' };
      if (x.unit != null) amount += x.unit * x.qty;
    });
    inv.getCell(`H${invSub}`).value = { formula: `SUM(H${DATA_FIRST}:H${lastRow})`, result: r2(amount) };
    inv.getCell(`H${invTot}`).value = { formula: `SUM(H${invSub}:H${invSub + 3})`, result: r2(amount) };

    const buffer = Buffer.from(await wb.xlsx.writeBuffer());
    const totaux = { qty: qtyTot, cartons: cartons || null, gross: gross ? r3(gross) : null, amount: r2(amount), devise: rows[0].devise };
    totauxAll.qty += qtyTot; totauxAll.cartons += cartons; totauxAll.gross += gross;
    fichiers.push({ buffer, filename: `PL-Invoice ${refs.join('+').replace(/[^A-Za-z0-9+_-]+/g, '_')} ${dayIso(date)}.xlsx`, mime: MIME_XLSX, fournisseur_nom: f.nom, refs, nb_lignes: n, totaux, manques: manques.filter(m => rows.some(r => r.sku === m.sku)), site: site.code });
  }
  if (!fichiers.length) throw new Error('aucune ligne à expédier');
  return { fichiers, manques, nb_lignes: fichiers.reduce((a, f) => a + f.nb_lignes, 0), totaux: { qty: totauxAll.qty, cartons: totauxAll.cartons || null, gross: totauxAll.gross ? r3(totauxAll.gross) : null }, site: site.code, feuilles: ['Packing List', 'Commercial Invoice'] };
}

module.exports = { build, enrich, siteFor, MIME_XLSX, TEMPLATE };
