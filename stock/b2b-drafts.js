// ============================================================
// Sorties B2B depuis Shopify : les commandes provisoires (draft orders) B2B
// ouvertes sont des sorties de stock fermes à venir. Elles remplacent la saisie
// manuelle des « commandes distributeur » : chaque draft ouvert est synchronisé
// dans stock_commandes_distributeur (source = shopify_draft) et le moteur de
// réappro les lit comme avant (getCommandesDistributeurALivrerForSku).
//   - draft ouvert / facture envoyée → à livrer (date = création + délai paramétré)
//   - draft complété (devenu commande)  → livrée (la vente réelle prend le relais)
//   - draft supprimé                    → annulée
// Règle B2B : tag « b2b » sur le draft ou sur le client (même règle que le reporting).
// ============================================================
'use strict';
const cache = require('../cache');
const stockDb = require('./db');

const SOURCE = 'shopify_draft';
const API = '2024-01';
let db;

function init() {
  db = cache.getDb();
  const safeAlter = (sql) => { try { db.exec(sql); } catch { /* colonne déjà présente */ } };
  safeAlter(`ALTER TABLE stock_commandes_distributeur ADD COLUMN source TEXT`);
  safeAlter(`ALTER TABLE stock_commandes_distributeur ADD COLUMN source_id TEXT`);
  safeAlter(`ALTER TABLE stock_commandes_distributeur ADD COLUMN source_updated_at TEXT`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_stock_cd_source ON stock_commandes_distributeur(source, source_id)`);
}

const configured = () => !!(process.env.SHOPIFY_STORE_URL && process.env.SHOPIFY_ACCESS_TOKEN);
const hasTag = (s, tag) => String(s || '').split(',').some(t => t.trim().toLowerCase() === tag);
const isB2B = (d) => hasTag(d.tags, 'b2b') || hasTag(d.customer && d.customer.tags, 'b2b');
const delaiJours = () => { const v = Number(stockDb.getParametreGlobal('b2b_draft_delai_j')); return v > 0 ? v : 15; };
const DAY = 86400000;

async function shopifyGet(url) {
  const r = await fetch(url, { headers: { 'X-Shopify-Access-Token': process.env.SHOPIFY_ACCESS_TOKEN, 'Content-Type': 'application/json' } });
  if (r.status === 404) return { status: 404, data: null, link: null };
  if (!r.ok) throw new Error(`Shopify ${r.status} ${url.replace(/\?.*$/, '')}`);
  return { status: r.status, data: await r.json(), link: r.headers.get('link') };
}
async function fetchDrafts(status) {
  const fields = 'id,name,status,created_at,updated_at,completed_at,tags,note,email,customer,shipping_address,line_items,total_price,currency';
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/${API}/draft_orders.json?${new URLSearchParams({ status, limit: '250', fields })}`;
  const out = [];
  while (url) {
    const { data, link } = await shopifyGet(url);
    out.push(...((data && data.draft_orders) || []));
    const m = link && link.includes('rel="next"') ? link.match(/<([^>]+)>;\s*rel="next"/) : null;
    url = m ? m[1] : null;
  }
  return out;
}
async function fetchDraft(id) {
  const { status, data } = await shopifyGet(`https://${process.env.SHOPIFY_STORE_URL}/admin/api/${API}/draft_orders/${id}.json`);
  return status === 404 ? null : (data && data.draft_order) || null;
}

function nomDistributeur(d) {
  const c = d.customer || {}, a = (c.default_address || d.shipping_address || {});
  return (a.company || [c.first_name, c.last_name].filter(Boolean).join(' ') || d.email || 'Client B2B').trim();
}
// Lignes du draft → { sku, qte_commandee, pv_unitaire } ; SKU retrouvé par variant_id si absent.
function lignesOf(d, skipped) {
  const map = new Map();
  for (const li of d.line_items || []) {
    let sku = (li.sku || '').trim();
    if (!sku && li.variant_id) { const r = db.prepare(`SELECT sku FROM stock_referentiel_sku WHERE shopify_variant_id = ?`).get(String(li.variant_id)); sku = r ? r.sku : ''; }
    if (!sku) { skipped.push({ draft: d.name, ligne: li.title || li.name || '?', raison: 'sans SKU' }); continue; }
    const qty = Number(li.quantity || 0);
    if (qty <= 0) continue;
    const cur = map.get(sku) || { sku, qte_commandee: 0, pv_unitaire: Number(li.price) || null, devise: d.currency || 'EUR' };
    cur.qte_commandee += qty;
    map.set(sku, cur);
  }
  return [...map.values()];
}
const sameLines = (a, b) => a.length === b.length && a.every(x => { const y = b.find(z => z.sku === x.sku); return y && y.qte_commandee === x.qte_commandee; });

function replaceLines(cdId, lignes) {
  const tx = db.transaction(() => {
    db.prepare(`DELETE FROM stock_commandes_distributeur_lignes WHERE commande_id = ?`).run(cdId);
    const ins = db.prepare(`INSERT INTO stock_commandes_distributeur_lignes (commande_id, sku, qte_commandee, qte_livree, pv_unitaire, devise) VALUES (?, ?, ?, 0, ?, ?)`);
    for (const l of lignes) ins.run(cdId, l.sku, l.qte_commandee, l.pv_unitaire, l.devise || 'EUR');
    db.prepare(`UPDATE stock_commandes_distributeur SET montant_total = ?, updated_at = ? WHERE id = ?`).run(lignes.reduce((s, l) => s + l.qte_commandee * (l.pv_unitaire || 0), 0), Date.now(), cdId);
  });
  tx();
}

/**
 * Synchronise les drafts B2B ouverts avec les commandes distributeur.
 * @returns {Promise<Object>} statistiques (fetched, b2b, created, updated, livrees, annulees, skipped, dryRun)
 */
async function sync({ dryRun = false } = {}) {
  if (!configured()) return { ok: false, reason: 'Shopify non configuré (SHOPIFY_STORE_URL / SHOPIFY_ACCESS_TOKEN)' };
  const drafts = [...await fetchDrafts('open'), ...await fetchDrafts('invoice_sent')];
  const b2b = drafts.filter(isB2B);
  const existing = db.prepare(`SELECT * FROM stock_commandes_distributeur WHERE source = ?`).all(SOURCE);
  const byId = new Map(existing.map(e => [String(e.source_id), e]));
  const stats = { ok: true, dryRun, fetched: drafts.length, b2b: b2b.length, created: 0, updated: 0, livrees: 0, annulees: 0, skipped: [], details: [] };
  const seen = new Set();
  for (const d of b2b) {
    const id = String(d.id);
    seen.add(id);
    const lignes = lignesOf(d, stats.skipped);
    if (!lignes.length) { stats.skipped.push({ draft: d.name, raison: 'aucune ligne avec SKU' }); continue; }
    const nom = nomDistributeur(d);
    const created = Date.parse(d.created_at) || Date.now();
    const ex = byId.get(id);
    if (!ex) {
      stats.created++; stats.details.push({ draft: d.name, action: 'créée', distributeur: nom, lignes: lignes.length, qte: lignes.reduce((s, l) => s + l.qte_commandee, 0) });
      if (dryRun) continue;
      const { id: cdId } = stockDb.createCommandeDistributeur({ distributeur_nom: nom, numero_externe: d.name, date_reception_commande: created, date_livraison_prevue: created + delaiJours() * DAY, notes: `Draft Shopify ${d.name}${d.note ? ' — ' + d.note : ''}`, lignes });
      db.prepare(`UPDATE stock_commandes_distributeur SET source = ?, source_id = ?, source_updated_at = ? WHERE id = ?`).run(SOURCE, id, d.updated_at || null, cdId);
      continue;
    }
    const curLines = stockDb.getCommandeDistributeurLignes(ex.id).map(l => ({ sku: l.sku, qte_commandee: l.qte_commandee }));
    const changed = !sameLines(curLines, lignes) || ex.distributeur_nom !== nom || ex.numero_externe !== d.name || ex.statut !== 'a_livrer';
    if (!changed) continue;
    stats.updated++; stats.details.push({ draft: d.name, action: ex.statut !== 'a_livrer' ? 'réouverte' : 'mise à jour', distributeur: nom, lignes: lignes.length });
    if (dryRun) continue;
    if (!sameLines(curLines, lignes)) replaceLines(ex.id, lignes);
    stockDb.updateCommandeDistributeurMeta(ex.id, { distributeur_nom: nom, numero_externe: d.name, statut: 'a_livrer', date_livraison_reelle: null });
    db.prepare(`UPDATE stock_commandes_distributeur SET source_updated_at = ? WHERE id = ?`).run(d.updated_at || null, ex.id);
  }
  // Drafts disparus de la liste « ouverts » : complétés (→ livrée) ou supprimés (→ annulée)
  for (const ex of existing) {
    if (seen.has(String(ex.source_id)) || ex.statut !== 'a_livrer') continue;
    const d = await fetchDraft(ex.source_id);
    if (d && d.status === 'completed') {
      stats.livrees++; stats.details.push({ draft: ex.numero_externe, action: 'livrée (commande créée)' });
      if (!dryRun) stockDb.marquerCommandeDistributeurLivree(ex.id, Date.parse(d.completed_at) || Date.now());
    } else if (!d || !isB2B(d)) {
      stats.annulees++; stats.details.push({ draft: ex.numero_externe, action: d ? 'annulée (plus taguée b2b)' : 'annulée (draft supprimé)' });
      if (!dryRun) stockDb.updateCommandeDistributeurMeta(ex.id, { statut: 'annulee' });
    }
  }
  if (!dryRun) stockDb.setParametreGlobal('b2b_draft_last_sync', JSON.stringify({ at: Date.now(), fetched: stats.fetched, b2b: stats.b2b, created: stats.created, updated: stats.updated, livrees: stats.livrees, annulees: stats.annulees, skipped: stats.skipped.length }));
  return stats;
}

function status() {
  let last = null; try { last = JSON.parse(stockDb.getParametreGlobal('b2b_draft_last_sync') || 'null'); } catch { /* ignore */ }
  const rows = db.prepare(`SELECT c.*, (SELECT COUNT(*) FROM stock_commandes_distributeur_lignes l WHERE l.commande_id = c.id) AS nb_lignes, (SELECT COALESCE(SUM(l.qte_commandee - l.qte_livree), 0) FROM stock_commandes_distributeur_lignes l WHERE l.commande_id = c.id) AS qte_restante FROM stock_commandes_distributeur c WHERE c.source = ? AND c.statut = 'a_livrer' ORDER BY c.date_livraison_prevue`).all(SOURCE);
  const manuelles = db.prepare(`SELECT COUNT(*) AS n FROM stock_commandes_distributeur WHERE COALESCE(source, '') != ? AND statut = 'a_livrer'`).get(SOURCE).n;
  return { configured: configured(), delai_jours: delaiJours(), last, a_livrer: rows, manuelles_a_livrer: manuelles };
}

module.exports = { init, sync, status, isB2B, lignesOf, nomDistributeur, SOURCE };
