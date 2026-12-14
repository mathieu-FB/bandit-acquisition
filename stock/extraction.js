// ============================================================
// Extraction IA des documents fournisseurs (packing list) : Claude lit le fichier
// (PDF / image envoyés tels quels, Excel/CSV convertis en texte) et renvoie, par SKU
// de la commande, les données carton : nb de cartons, pièces par carton, poids brut /
// net par carton, dimensions, HS code, origine. Résultat mis en cache par document.
// Utilisé par la génération du modèle transitaire (PL + invoice) et des carton marks.
// ============================================================
'use strict';
const fs = require('fs');
const path = require('path');

const MODELS = ['claude-sonnet-5', 'claude-sonnet-4-6']; // le second sert de repli si le premier est refusé
const API = 'https://api.anthropic.com/v1/messages';
const MAX_TEXT = 60000;
const VERSION = 2; // v2 : bloc exporter
let db, st;
let client = null; // injectable (tests) : async ({ model, system, messages, tools, tool_choice }) → réponse API
const refused = new Set(); // modèles refusés par l'API (non disponibles sur le compte) : on ne les retente pas

function init({ db: d }) {
  db = d;
  db.exec(`CREATE TABLE IF NOT EXISTS stock_doc_extractions (
    doc_id INTEGER PRIMARY KEY, bdc_id INTEGER NOT NULL, kind TEXT NOT NULL, model TEXT, json TEXT NOT NULL, file_size INTEGER, created_at INTEGER NOT NULL)`);
  st = {
    get: db.prepare(`SELECT * FROM stock_doc_extractions WHERE doc_id = ?`),
    put: db.prepare(`INSERT OR REPLACE INTO stock_doc_extractions (doc_id, bdc_id, kind, model, json, file_size, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`),
  };
}
const configured = () => !!process.env.ANTHROPIC_API_KEY;

const TOOL = {
  name: 'packing_list_rows',
  description: 'Lignes extraites de la packing list du fournisseur, rapprochées des SKU de la commande.',
  input_schema: {
    type: 'object',
    properties: {
      rows: {
        type: 'array',
        items: {
          type: 'object',
          properties: {
            sku: { type: ['string', 'null'], description: 'SKU de la commande correspondant (exactement l\'un des SKU fournis), ou null si aucun ne correspond' },
            supplier_ref: { type: ['string', 'null'], description: 'Référence / item no. utilisée par le fournisseur sur la ligne' },
            description: { type: ['string', 'null'] },
            cartons: { type: ['number', 'null'], description: 'Nombre de cartons pour cette ligne' },
            pcs_per_carton: { type: ['number', 'null'] },
            qty: { type: ['number', 'null'], description: 'Quantité totale en pièces' },
            gross_weight_carton_kg: { type: ['number', 'null'], description: 'Poids brut d\'UN carton en kg' },
            net_weight_carton_kg: { type: ['number', 'null'], description: 'Poids net d\'UN carton en kg' },
            carton_length_cm: { type: ['number', 'null'] }, carton_width_cm: { type: ['number', 'null'] }, carton_height_cm: { type: ['number', 'null'] },
            hs_code: { type: ['string', 'null'] }, origin: { type: ['string', 'null'], description: 'Pays d\'origine (code ISO-2 si possible)' },
            confidence: { type: 'string', enum: ['high', 'medium', 'low'] },
          },
          required: ['sku', 'cartons', 'pcs_per_carton', 'qty', 'gross_weight_carton_kg', 'carton_length_cm', 'carton_width_cm', 'carton_height_cm'],
        },
      },
      exporter: {
        type: 'object', description: 'Bloc exportateur / shipper / seller tel qu\'écrit sur le document (le fournisseur, pas French Bandit)',
        properties: {
          company: { type: ['string', 'null'] }, address: { type: ['string', 'null'], description: 'Rue / bâtiment / zone (sans ville ni pays)' },
          city_country: { type: ['string', 'null'], description: 'Ville, province, code postal, pays' },
          phone: { type: ['string', 'null'] }, email: { type: ['string', 'null'] }, vat: { type: ['string', 'null'] }, eori: { type: ['string', 'null'] },
        },
      },
      totals: { type: 'object', properties: { cartons: { type: ['number', 'null'] }, gross_weight_kg: { type: ['number', 'null'] }, qty: { type: ['number', 'null'] } } },
      notes: { type: 'string', description: 'Remarques : unités converties, lignes ambiguës, totaux incohérents' },
    },
    required: ['rows'],
  },
};

const SYSTEM = `Tu extrais les données d'une packing list envoyée par un fournisseur (souvent chinois) à French Bandit.
Règles :
- Une ligne par SKU de la commande. Rapproche chaque ligne du document avec les SKU fournis (par référence, désignation, quantité). Si une ligne ne correspond à aucun SKU, renvoie sku = null avec supplier_ref.
- Les poids demandés sont ceux d'UN carton en kg (si le document donne le poids total de la ligne, divise par le nombre de cartons ; si grammes, convertis). Si le document donne un poids par pièce, multiplie par les pièces par carton.
- Dimensions en cm d'un carton (convertis mm/inch). Si plusieurs tailles de cartons pour une même ligne, prends la taille principale et signale-le dans notes.
- Bloc exporter : recopie l'identité du fournisseur qui expédie (exporter / shipper / seller / from), en caractères latins si le document en contient. Jamais les coordonnées de French Bandit (consignee / buyer).
- Si une donnée est absente, mets null : n'invente rien.
- Si une ligne a un carton incomplet (reste), cartons = nombre total de cartons incluant le dernier.
Réponds uniquement via l'outil packing_list_rows.`;

// Contenu envoyé au modèle selon le type de fichier
function contentFor(doc) {
  const buf = fs.readFileSync(doc.abspath);
  const mime = String(doc.mime || '');
  const ext = path.extname(doc.nom || doc.abspath).toLowerCase();
  if (/pdf/.test(mime) || ext === '.pdf') return { block: { type: 'document', source: { type: 'base64', media_type: 'application/pdf', data: buf.toString('base64') } }, kind: 'pdf' };
  if (/^image\/(png|jpeg|jpg|webp)/.test(mime) || ['.png', '.jpg', '.jpeg', '.webp'].includes(ext)) return { block: { type: 'image', source: { type: 'base64', media_type: mime.replace('jpg', 'jpeg') || 'image/jpeg', data: buf.toString('base64') } }, kind: 'image' };
  if (/spreadsheet|excel|csv/.test(mime) || ['.xlsx', '.xls', '.csv'].includes(ext)) {
    const XLSX = require('xlsx');
    const wb = XLSX.read(buf, { type: 'buffer' });
    let text = '';
    for (const n of wb.SheetNames) text += `=== Feuille « ${n} » ===\n` + XLSX.utils.sheet_to_csv(wb.Sheets[n], { blankrows: false }) + '\n';
    return { block: { type: 'text', text: text.slice(0, MAX_TEXT) }, kind: 'sheet' };
  }
  return null;
}

async function callApi(body) {
  if (client) return client(body);
  const r = await fetch(API, { method: 'POST', headers: { 'x-api-key': process.env.ANTHROPIC_API_KEY, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' }, body: JSON.stringify(body) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) { const e = new Error((j.error && j.error.message) || `Anthropic ${r.status}`); e.status = r.status; e.type = j.error && j.error.type; throw e; }
  return j;
}

/**
 * Extrait les données carton d'une packing list fournisseur.
 * @param {Object} o
 * @param {Object} o.doc — { id, bdc_id, abspath, mime, nom }
 * @param {Array} o.lignes — SKU de la commande : [{ sku, nom_court, nom_en, qte }]
 * @param {boolean} [o.force] — ignore le cache
 * @returns {Promise<{ok:boolean, rows?:Array, unmatched?:Array, notes?:string, model?:string, cached?:boolean, reason?:string}>}
 */
async function packingList({ doc, lignes, force = false }) {
  if (!configured() && !client) return { ok: false, reason: 'ANTHROPIC_API_KEY absente : extraction IA indisponible' };
  const size = fs.existsSync(doc.abspath) ? fs.statSync(doc.abspath).size : 0;
  if (!size) return { ok: false, reason: 'fichier introuvable' };
  const cached = st.get.get(doc.id);
  if (cached && !force && cached.file_size === size) {
    const c0 = JSON.parse(cached.json);
    if (c0.v >= VERSION) return { ...c0, model: cached.model, cached: true }; // extractions plus anciennes (sans bloc exporter) : relues
  }
  const c = contentFor(doc);
  if (!c) return { ok: false, reason: `format non pris en charge pour l'extraction (${doc.mime || path.extname(doc.nom)}) : dépose un PDF, un Excel ou une image` };
  const skuList = lignes.map(l => `- ${l.sku} — ${l.nom_en || l.nom_court || ''} — ${l.qte} pcs commandées`).join('\n');
  const messages = [{ role: 'user', content: [c.block, { type: 'text', text: `Packing list du fournisseur « ${doc.nom} ».\nSKU de la commande à rapprocher :\n${skuList}\n\nExtrais les données carton par SKU.` }] }];
  let lastErr = null, model = null, resp = null;
  for (const m of MODELS.filter(x => !refused.has(x))) {
    try { resp = await callApi({ model: m, max_tokens: 4000, system: SYSTEM, messages, tools: [TOOL], tool_choice: { type: 'tool', name: TOOL.name } }); model = m; break; }
    catch (e) { lastErr = e; if (!(e.status === 404 || e.type === 'not_found_error' || /model/i.test(e.message))) throw e; refused.add(m); }
  }
  if (!resp) throw lastErr || new Error('extraction impossible');
  const use = (resp.content || []).find(b => b.type === 'tool_use' && b.name === TOOL.name);
  if (!use || !use.input || !Array.isArray(use.input.rows)) return { ok: false, reason: 'réponse IA sans lignes exploitables' };
  const known = new Set(lignes.map(l => l.sku));
  const num = (v) => (v == null || v === '' || Number.isNaN(Number(v)) ? null : Number(v));
  const rows = use.input.rows.map(r => ({
    sku: r.sku && known.has(String(r.sku).trim()) ? String(r.sku).trim() : null, supplier_ref: r.supplier_ref || null, description: r.description || null,
    cartons: num(r.cartons), pcs_per_carton: num(r.pcs_per_carton), qty: num(r.qty), gross_weight_carton_kg: num(r.gross_weight_carton_kg), net_weight_carton_kg: num(r.net_weight_carton_kg),
    carton_length_cm: num(r.carton_length_cm), carton_width_cm: num(r.carton_width_cm), carton_height_cm: num(r.carton_height_cm),
    hs_code: r.hs_code ? String(r.hs_code).replace(/[^0-9]/g, '') || null : null, origin: r.origin ? String(r.origin).trim().toUpperCase() : null, confidence: r.confidence || null,
  }));
  // Pièces par carton déduites si le document ne donne que cartons + quantité
  for (const r of rows) if (!r.pcs_per_carton && r.cartons && r.qty && r.qty % r.cartons === 0) r.pcs_per_carton = r.qty / r.cartons;
  const e = use.input.exporter || {};
  const clean = (v) => (v == null || !String(v).trim() ? null : String(v).replace(/\s+/g, ' ').trim());
  const exporter = Object.fromEntries(['company', 'address', 'city_country', 'phone', 'email', 'vat', 'eori'].map(k => [k, clean(e[k])]));
  const out = { v: VERSION, ok: true, exporter: Object.values(exporter).some(Boolean) ? exporter : null, rows: rows.filter(r => r.sku), unmatched: rows.filter(r => !r.sku), totals: use.input.totals || null, notes: use.input.notes || '', kind: c.kind, usage: resp.usage || null };
  st.put.run(doc.id, doc.bdc_id, 'packing_list', model, JSON.stringify(out), size, Date.now());
  return { ...out, model, cached: false };
}

module.exports = { init, packingList, configured, contentFor, TOOL, _setClient: (fn) => { client = fn; } };
