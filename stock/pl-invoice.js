// ============================================================
// Packing list + commercial invoice (modèle transitaire) — classeur XLSX.
// Une expédition = 1 classeur : feuille « Packing list » (toutes les commandes du groupe)
// + une feuille « Invoice » par fournisseur. Les données viennent du référentiel SKU
// (désignation EN, EAN, HS code, origine, poids, colisage) et des paramètres globaux (société, adresses).
// Pas de dépendance au suivi : on reçoit des objets déjà chargés.
// ============================================================
'use strict';
const XLSX = require('xlsx');

const MIME_XLSX = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
const r2 = (v) => Math.round(v * 100) / 100;
const r3 = (v) => Math.round(v * 1000) / 1000;
const dayIso = (ms) => new Date(ms || Date.now()).toISOString().slice(0, 10);

// Adresse de livraison : entrepôt VS (paramètres existants) ou distributeur (drop-ship).
function consigneeFor(bdc, params) {
  if ((bdc.type_commande || 'stock') === 'distributeur') {
    return { label: 'Deliver to (distributor)', lines: [bdc.distributeur_nom || params.distributeur_nom || 'ELVETIS', ...(params.distributeur_adresse || '').split(/\n|,\s*/).filter(Boolean), bdc.distributeur_numero ? `Their PO: ${bdc.distributeur_numero}` : null].filter(Boolean) };
  }
  const l = [params.adresse_livraison_nom, params.adresse_livraison_ligne1, [params.adresse_livraison_cp, params.adresse_livraison_ville].filter(Boolean).join(' '), params.adresse_livraison_pays, params.contact_livraison_nom ? `Contact: ${params.contact_livraison_nom}${params.contact_livraison_tel ? ' · ' + params.contact_livraison_tel : ''}` : null].filter(Boolean);
  return { label: 'Deliver to (warehouse)', lines: l.length ? l : ['(adresse de livraison à renseigner dans Stock › Paramètres)'] };
}
function buyerLines(params) {
  const l = [params.societe_nom || 'French Bandit', ...(params.societe_adresse || '').split('\n').filter(Boolean), params.societe_tva ? `VAT: ${params.societe_tva}` : null, params.societe_eori ? `EORI: ${params.societe_eori}` : null].filter(Boolean);
  return l;
}
function supplierLines(f) {
  return [f.nom, ...(f.adresse || '').split('\n').filter(Boolean), f.contact ? `Contact: ${f.contact}` : null, f.email || null].filter(Boolean);
}
const refOf = (b) => b.reference || b.numero;

/**
 * @param {Object} o
 * @param {Array<{bdc:Object, fournisseur:Object, lignes:Array}>} o.commandes — commandes de l'expédition (porteuse en premier)
 * @param {Function} o.getRef — sku → ligne du référentiel (ou null)
 * @param {Object} o.params — paramètres globaux (clé → valeur)
 * @returns {{buffer:Buffer, filename:string, mime:string, manques:Array<{sku:string, champs:string[]}>, totaux:Object}}
 */
function build({ commandes, getRef, params = {} }) {
  if (!commandes || !commandes.length) throw new Error('aucune commande');
  const lead = commandes[0].bdc;
  const refs = commandes.map(c => refOf(c.bdc));
  const consignee = consigneeFor(lead, params);
  const buyer = buyerLines(params);
  const manques = [];
  const noteManque = (sku, champ) => { let m = manques.find(x => x.sku === sku); if (!m) manques.push(m = { sku, champs: [] }); if (!m.champs.includes(champ)) m.champs.push(champ); };

  // ---- Lignes enrichies ----
  const rows = [];
  for (const c of commandes) {
    for (const l of c.lignes) {
      const r = getRef(l.sku) || {};
      const qty = Number(l.qte_commandee || 0) - Number(l.qte_annulee_fournisseur || 0);
      if (qty <= 0) continue;
      const desc = r.nom_en || r.nom_long || r.nom_court || '';
      if (!desc) noteManque(l.sku, 'désignation');
      if (!r.hs_code_10 && !r.hs_code_6) noteManque(l.sku, 'HS code');
      if (!r.pays_fabrication) noteManque(l.sku, 'origine');
      if (r.poids_net == null) noteManque(l.sku, 'poids net');
      if (r.poids_brut == null) noteManque(l.sku, 'poids brut');
      const colisage = Number(r.colisage) > 1 ? Number(r.colisage) : null;
      if (!colisage) noteManque(l.sku, 'colisage');
      rows.push({
        supplier: c.fournisseur.nom, po: refOf(c.bdc), sku: l.sku, ean: r.ean_13 || r.ean_12 || '', desc,
        hs: r.hs_code_10 || r.hs_code_6 || '', origin: r.pays_fabrication || '', qty,
        colisage, cartons: colisage ? Math.ceil(qty / colisage) : null,
        net: r.poids_net != null ? r3(r.poids_net * qty) : null, gross: r.poids_brut != null ? r3(r.poids_brut * qty) : null,
        dims: [r.longueur, r.largeur, r.hauteur].every(v => v != null) ? `${r.longueur}×${r.largeur}×${r.hauteur}` : '',
        unit: l.pa_unitaire != null ? Number(l.pa_unitaire) : null, devise: l.devise || c.bdc.devise || c.fournisseur.devise || 'EUR',
      });
    }
  }
  const sum = (k) => rows.reduce((a, x) => a + (x[k] || 0), 0);
  const totaux = { qty: sum('qty'), cartons: rows.some(x => x.cartons != null) ? sum('cartons') : null, net: rows.some(x => x.net != null) ? r3(sum('net')) : null, gross: rows.some(x => x.gross != null) ? r3(sum('gross')) : null };

  // ---- Feuille Packing list ----
  const wb = XLSX.utils.book_new();
  const head = (title, meta) => [[title], [], ...meta, []];
  const blocks = (cols) => { // colonnes d'adresses côte à côte : [['Shipper', lines], ['Buyer', lines], ...]
    const h = Math.max(...cols.map(c => c[1].length));
    const out = [cols.map(c => c[0].toUpperCase())];
    for (let i = 0; i < h; i++) out.push(cols.map(c => c[1][i] || ''));
    return out;
  };
  const shippers = [...new Map(commandes.map(c => [c.fournisseur.id, c.fournisseur])).values()];
  const plMeta = [
    ['Reference', refs.join(' + ')], ['Date', dayIso()],
    ['Purchase order(s)', commandes.map(c => `${refOf(c.bdc)} — ${c.fournisseur.nom}`).join(' ; ')],
    ['Transport', [lead.mode_transport ? (lead.mode_transport === 'mer' ? 'Sea freight' : 'Air freight') : null, lead.transport_infos].filter(Boolean).join(' · ') || ''],
    ['Incoterm', [...new Set(shippers.map(s => s.incoterm).filter(Boolean))].join(' / ')],
  ];
  const pl = head('PACKING LIST', plMeta);
  pl.push(...blocks([['Shipper' + (shippers.length > 1 ? 's' : ''), shippers.flatMap((s, i) => (i ? [''] : []).concat(supplierLines(s)))], ['Buyer', buyer], [consignee.label, consignee.lines]]), []);
  const plHead = ['#', 'Supplier', 'PO', 'SKU', 'EAN', 'Description', 'HS code', 'Origin', 'Qty (pcs)', 'Pcs / carton', 'Cartons', 'Net weight (kg)', 'Gross weight (kg)', 'Unit size L×W×H (cm)'];
  pl.push(plHead);
  rows.forEach((x, i) => pl.push([i + 1, x.supplier, x.po, x.sku, x.ean, x.desc, x.hs, x.origin, x.qty, x.colisage ?? '', x.cartons ?? '', x.net ?? '', x.gross ?? '', x.dims]));
  pl.push(['', '', '', '', '', 'TOTAL', '', '', totaux.qty, '', totaux.cartons ?? '', totaux.net ?? '', totaux.gross ?? '', '']);
  if (manques.length) { pl.push([]); pl.push([`${manques.length} SKU with missing data (fill in Stock › Référentiel): ` + manques.map(m => `${m.sku} (${m.champs.join(', ')})`).join(' ; ')]); }
  const wsPl = XLSX.utils.aoa_to_sheet(pl);
  wsPl['!cols'] = [4, 22, 16, 12, 15, 42, 12, 10, 10, 10, 9, 14, 14, 18].map(wch => ({ wch }));
  XLSX.utils.book_append_sheet(wb, wsPl, 'Packing list');

  // ---- Une facture par fournisseur ----
  const usedNames = new Set(['Packing list']);
  for (const s of shippers) {
    const cs = commandes.filter(c => c.fournisseur.id === s.id);
    const lines = rows.filter(x => cs.some(c => refOf(c.bdc) === x.po));
    const devise = lines[0] ? lines[0].devise : (s.devise || 'EUR');
    const inv = head('COMMERCIAL INVOICE', [
      ['Invoice no.', cs.map(c => refOf(c.bdc)).join(' + ')], ['Date', dayIso()], ['Purchase order(s)', cs.map(c => refOf(c.bdc)).join(' + ')],
      ['Incoterm', s.incoterm || ''], ['Currency', devise], ['Payment terms', s.conditions_paiement || ''],
    ]);
    inv.push(...blocks([['Seller', supplierLines(s)], ['Buyer', buyer], [consignee.label, consignee.lines]]), []);
    inv.push(['#', 'PO', 'SKU', 'Description', 'HS code', 'Origin', 'Qty (pcs)', `Unit price (${devise})`, `Amount (${devise})`]);
    let total = 0;
    lines.forEach((x, i) => { const amt = x.unit != null ? r2(x.unit * x.qty) : null; if (amt != null) total += amt; inv.push([i + 1, x.po, x.sku, x.desc, x.hs, x.origin, x.qty, x.unit ?? '', amt ?? '']); });
    inv.push(['', '', '', 'TOTAL', '', '', lines.reduce((a, x) => a + x.qty, 0), '', r2(total)]);
    const ws = XLSX.utils.aoa_to_sheet(inv);
    ws['!cols'] = [4, 16, 12, 42, 12, 10, 10, 14, 14].map(wch => ({ wch }));
    let name = shippers.length > 1 ? `Invoice ${(s.code || s.nom).slice(0, 20)}` : 'Invoice';
    while (usedNames.has(name)) name += '_';
    usedNames.add(name);
    XLSX.utils.book_append_sheet(wb, ws, name.replace(/[\\/?*[\]:]/g, ' ').slice(0, 31));
  }

  const buffer = XLSX.write(wb, { type: 'buffer', bookType: 'xlsx' });
  const filename = `PL-Invoice ${refs.join('+').replace(/[^A-Za-z0-9+_-]+/g, '_')} ${dayIso()}.xlsx`;
  return { buffer, filename, mime: MIME_XLSX, manques, totaux, nb_lignes: rows.length, feuilles: wb.SheetNames };
}

module.exports = { build, MIME_XLSX };
