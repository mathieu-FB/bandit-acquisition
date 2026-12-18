// ============================================================
// SUIVI DE COMMANDE FOURNISSEUR — pipeline en 7 phases, checklist par phase,
// documents, contacts, journal, prochaine action et points bloquants.
//
// Chaque tâche est d'un type :
//   doc    → cochée quand un document du type attendu est déposé
//   saisie → cochée quand les champs attendus sont renseignés
//   action → case manuelle (avec éventuellement une aide : bouton côté UI)
// Une tâche peut être N/A, ou ne pas s'appliquer selon le type de commande
// (stock VS / drop-ship distributeur). Une phase avance quand toutes ses
// tâches sont done ou na ; le statut BDC existant suit (stock projeté, ETA).
// Validation (phase 1 → 2) et archivage (6 → 7) sont des actions explicites.
//
// Expédition groupée : une commande peut suivre une commande « porteuse »
// (transport_bdc_id). Les tâches, documents, champs et contacts de niveau
// expédition vivent sur la porteuse et sont lus/écrits à travers elle.
// ============================================================

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const cache = require('../cache');
const stockDb = require('./db');
const drive = require('./drive');
const mails = require('./mails'); // modèles de mails, relances, digest (charge ce module en différé)
const plInvoice = require('./pl-invoice');
const cartonMarks = require('./carton-marks');
const extraction = require('./extraction'); // lecture IA des packing lists fournisseur
const fx = require('./fx'); // devises € / $ et taux BCE

const TYPES ={ stock: 'Stock VS', distributeur: 'Drop-ship distributeur' };
const isDistrib = (b) => (b.type_commande || 'stock') === 'distributeur';
const isStock = (b) => !isDistrib(b);

const DOC_TYPES = {
  proforma: { label: 'Proforma / facture finale fournisseur' },
  avis_virement_acompte: { label: 'Avis de virement — acompte' },
  packing_list: { label: 'Packing list fournisseur' },
  modele_pl_invoice: { label: 'Modèle packing list + invoice (transitaire)', shipment: true },
  devis_transitaire: { label: 'Devis transitaire validé', shipment: true },
  avis_virement_complement: { label: 'Avis de virement — complément' },
  carton_marks: { label: 'Carton marks' },
  photo_carton_marks: { label: 'Photo des carton marks' },
  photo_production: { label: 'Photos de la production / contrôle qualité' },
  confirmation_reception: { label: 'Confirmation de réception (entrepôt)' },
  facture_transitaire: { label: 'Facture finale transitaire', shipment: true },
  facture_stock: { label: 'Facture stock (VS) / distributeur (ELVETIS)', labelFor: (b) => isDistrib(b) ? 'Facture distributeur (ELVETIS)' : 'Facture stock (VS)' },
  ima: { label: 'IMA (déclaration douane)', shipment: true },
};
const SHIPMENT_DOC_TYPES = new Set(Object.entries(DOC_TYPES).filter(([, v]) => v.shipment).map(([k]) => k));
const SHIPMENT_FIELDS = new Set(['mode_transport', 'transport_infos', 'etd', 'date_eta', 'date_demande_devis', 'numero_reception_vs']);

const PHASES = [
  { code: 'validation', label: 'Validation', statut: 'brouillon', taches: [
    { code: 'prix_verifies', label: 'Prix vérifiés avec le référentiel', type: 'action', aide: 'comparatif_prix' },
  ] },
  { code: 'acompte', label: 'Acompte payé', statut: 'confirme', taches: [
    { code: 'proforma', label: 'Proforma stockée', type: 'doc', doc: 'proforma' },
    { code: 'avis_acompte', label: 'Avis de virement de l\'acompte stocké', type: 'doc', doc: 'avis_virement_acompte', champs: ['acompte_montant', 'acompte_date'] },
    { code: 'infos_distributeur', label: 'Commande ELVETIS renseignée (n° de commande, date de livraison)', type: 'saisie', champs: ['distributeur_numero'], applies: isDistrib, aide: 'distributeur' },
  ] },
  { code: 'production_en_cours', label: 'Production en cours', statut: 'confirme', taches: [
    { code: 'date_fin_production', label: 'Date de fin de production annoncée par le fournisseur', type: 'saisie', champs: ['date_fin_production_prevue'] },
    // Confirmer sans date annoncée : la date de confirmation devient la fin de production (le champ n'est posé que s'il est vide).
    { code: 'production_terminee', label: 'Production terminée (confirmée par le fournisseur)', type: 'action', doc_optionnel: 'photo_production', date: 'date_fin_production_prevue' },
  ] },
  { code: 'production', label: 'Production terminée', statut: 'confirme', taches: [
    { code: 'packing_list', label: 'Packing list fournisseur reçue et stockée', type: 'doc', doc: 'packing_list' },
    { code: 'modele_pl_invoice', label: 'Modèle packing list + invoice pour le transitaire', type: 'doc', doc: 'modele_pl_invoice', aide: 'generer_pl_invoice', shipment: true },
    { code: 'envoye_transitaire', label: 'Envoyé au transitaire pour devis', type: 'action', aide: 'mail_transitaire', date: 'date_demande_devis', shipment: true },
  ] },
  { code: 'devis_transit', label: 'Devis transitaire validé', statut: 'confirme', taches: [
    { code: 'devis_transitaire', label: 'Devis transitaire validé stocké', type: 'doc', doc: 'devis_transitaire', shipment: true },
    { code: 'numero_reception_vs', label: 'Mail copie Arnaud (VS) → numéro de réception obtenu', type: 'saisie', champs: ['numero_reception_vs'], aide: 'mail_arnaud', applies: isStock, shipment: true },
    { code: 'avis_complement', label: 'Complément payé au fournisseur — avis de virement stocké', type: 'doc', doc: 'avis_virement_complement', champs: ['complement_montant', 'complement_date'] },
    { code: 'contacts_transitaire', label: 'Personnes en charge chez le transitaire enregistrées', type: 'saisie', contacts: 'transitaire', shipment: true },
    { code: 'carton_marks', label: 'Carton marks générés et envoyés au fournisseur', type: 'doc', doc: 'carton_marks', aide: 'generer_carton_marks', mail: 'carton_marks_fournisseur' },
    { code: 'photo_carton_marks', label: 'Photo des carton marks validée', type: 'action', doc_optionnel: 'photo_carton_marks' },
  ] },
  { code: 'transit', label: 'En transit', statut: 'expedie', taches: [
    { code: 'infos_transport', label: 'Infos de livraison saisies (mode, date théorique de réception)', type: 'saisie', champs: ['mode_transport', 'date_eta'], shipment: true },
    // L'événement physique qui clôt le transit ; auto-coché par la saisie de réception existante.
    { code: 'arrivee', label: 'Marchandise arrivée (réception physique)', type: 'action', auto: b => !!b.date_reception_reelle, aide: 'receptionner' },
  ] },
  { code: 'reception', label: 'Marchandise reçue', statut: 'receptionne', taches: [
    { code: 'reception_vs', label: 'Réception et quantités confirmées — VS', type: 'action', doc_optionnel: 'confirmation_reception', applies: isStock },
    { code: 'reception_elvetis', label: 'Réception et quantités confirmées — ELVETIS', type: 'action', doc_optionnel: 'confirmation_reception', applies: isDistrib },
    { code: 'quantites_recues', label: 'Quantités reçues saisies sur le BDC', type: 'action', auto: b => !!b.date_reception_reelle, aide: 'receptionner' },
    { code: 'facture_transitaire', label: 'Facture transitaire stockée', type: 'doc', doc: 'facture_transitaire', shipment: true },
    { code: 'solde_fournisseur', label: 'Ajustement final fournisseur mis en paiement (si écart)', type: 'action', na_default: () => true },
    { code: 'facture_stock', label: (b) => isDistrib(b) ? 'Facture distributeur ELVETIS créée et stockée' : 'Facture stock VS créée et stockée', type: 'doc', doc: 'facture_stock' },
    { code: 'ima', label: 'IMA (déclaration douane) stockée', type: 'doc', doc: 'ima', shipment: true },
  ] },
  { code: 'archive', label: 'Archivée', statut: 'archive', taches: [] },
];
const PHASE_INDEX = Object.fromEntries(PHASES.map((p, i) => [p.code, i]));
const STATUT_TO_PHASE = { brouillon: 'validation', envoye: 'acompte', confirme: 'acompte', expedie: 'transit', receptionne: 'reception', archive: 'archive' };
const ALL_TASKS = PHASES.flatMap(p => p.taches);
const SHIPMENT_TASKS = new Set(ALL_TASKS.filter(t => t.shipment).map(t => t.code));

const SLA_DEFAULTS = {
  suivi_sla_devis_transitaire_j: 5,
  suivi_sla_photo_carton_marks_j: 3,
  suivi_alerte_complement_j: 7,
  suivi_sla_inactivite_j: 10,
  suivi_ecart_prix_pct: 5,
};
const INFO_FIELDS = ['mode_transport', 'transport_infos', 'etd', 'date_eta', 'numero_reception_vs', 'commande_distributeur_id', 'date_fin_production_prevue',
  'acompte_montant', 'acompte_date', 'complement_montant', 'complement_date', 'complement_echeance', 'date_demande_devis', 'drive_url', 'notes',
  'type_commande', 'distributeur_nom', 'distributeur_numero', 'distributeur_date_livraison',
  'taux_change', 'acompte_montant_eur', 'complement_montant_eur'];
const DATE_FIELDS = new Set(['etd', 'date_eta', 'acompte_date', 'complement_date', 'complement_echeance', 'date_demande_devis', 'distributeur_date_livraison', 'date_fin_production_prevue']);
const MAX_DOC_BYTES = 20 * 1024 * 1024;
const ALLOWED_MIME = /^(application\/pdf|image\/(png|jpeg|jpg|webp|heic)|application\/vnd\.openxmlformats-officedocument\.(spreadsheetml\.sheet|wordprocessingml\.document)|application\/vnd\.ms-excel|application\/msword|text\/csv)$/;

let db = null;
let st = null;
let docsDir = null;
const DAY = 86400000;
const now = () => Date.now();

// ------------------------------------------------------------
// Init : migrations idempotentes + défauts des délais d'alerte
// ------------------------------------------------------------
function init({ docsDir: dir }) {
  db = cache.getDb();
  docsDir = dir;
  fs.mkdirSync(docsDir, { recursive: true });
  const safeAlter = (sql) => { try { db.exec(sql); } catch { /* colonne déjà présente */ } };
  [
    'reference TEXT', 'phase TEXT', 'phase_since INTEGER', 'date_validation INTEGER', 'mode_transport TEXT', 'transport_infos TEXT',
    'etd INTEGER', 'numero_reception_vs TEXT', 'commande_distributeur_id INTEGER', 'acompte_montant REAL', 'acompte_date INTEGER',
    'complement_montant REAL', 'complement_date INTEGER', 'complement_echeance INTEGER', 'date_demande_devis INTEGER', 'archived_at INTEGER', 'drive_url TEXT', 'drive_folder_id TEXT',
    'type_commande TEXT', 'distributeur_nom TEXT', 'distributeur_numero TEXT', 'distributeur_date_livraison INTEGER', 'transport_bdc_id INTEGER', 'date_fin_production_prevue INTEGER',
    // Devise : taux = € pour 1 unité de la devise de la commande ; montants réellement débités en € (taux réel payé)
    'taux_change REAL', 'taux_source TEXT', 'taux_date TEXT', 'taux_fige INTEGER', 'acompte_montant_eur REAL', 'complement_montant_eur REAL',
  ].forEach(col => safeAlter(`ALTER TABLE stock_bdc ADD COLUMN ${col}`));
  safeAlter(`ALTER TABLE stock_fournisseurs ADD COLUMN code TEXT`);
  db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_stock_bdc_reference ON stock_bdc(reference)`);
  db.exec(`CREATE TABLE IF NOT EXISTS stock_bdc_taches (
    bdc_id INTEGER NOT NULL, code TEXT NOT NULL, statut TEXT NOT NULL DEFAULT 'todo',
    done_at INTEGER, note TEXT, PRIMARY KEY (bdc_id, code))`);
  db.exec(`CREATE TABLE IF NOT EXISTS stock_bdc_documents (
    id INTEGER PRIMARY KEY AUTOINCREMENT, bdc_id INTEGER NOT NULL, type TEXT NOT NULL, nom TEXT NOT NULL,
    mime TEXT, taille INTEGER, chemin TEXT NOT NULL, uploaded_at INTEGER NOT NULL, drive_url TEXT,
    drive_file_id TEXT, drive_error TEXT, drive_synced_at INTEGER)`);
  ['drive_file_id TEXT', 'drive_error TEXT', 'drive_synced_at INTEGER'].forEach(col => safeAlter(`ALTER TABLE stock_bdc_documents ADD COLUMN ${col}`));
  db.exec(`CREATE INDEX IF NOT EXISTS idx_stock_bdc_documents_bdc ON stock_bdc_documents(bdc_id)`);
  db.exec(`CREATE TABLE IF NOT EXISTS stock_bdc_contacts (
    id INTEGER PRIMARY KEY AUTOINCREMENT, bdc_id INTEGER NOT NULL, role TEXT NOT NULL, nom TEXT, email TEXT, tel TEXT)`);
  db.exec(`CREATE TABLE IF NOT EXISTS stock_bdc_journal (
    id INTEGER PRIMARY KEY AUTOINCREMENT, bdc_id INTEGER NOT NULL, ts INTEGER NOT NULL, kind TEXT NOT NULL, message TEXT NOT NULL, meta TEXT)`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_stock_bdc_journal_bdc ON stock_bdc_journal(bdc_id, ts)`);
  const ins = db.prepare(`INSERT INTO stock_parametres_globaux (key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO NOTHING`);
  for (const [k, v] of Object.entries(SLA_DEFAULTS)) ins.run(k, String(v), now());
  // Migration : type déduit pour les commandes existantes (drop-ship si une commande distributeur était liée).
  db.exec(`UPDATE stock_bdc SET type_commande = CASE WHEN commande_distributeur_id IS NOT NULL THEN 'distributeur' ELSE 'stock' END WHERE type_commande IS NULL`);
  migrerProductionEnCours();
  mails.init({ db, docsDir }); // après la création des tables documents/journal qu'il lit
  extraction.init({ db });

  st = {
    bdc: db.prepare(`SELECT * FROM stock_bdc WHERE id = ?`),
    allBdc: db.prepare(`SELECT * FROM stock_bdc WHERE statut != 'annule' ORDER BY created_at DESC`),
    followers: db.prepare(`SELECT id, reference, numero, nom, fournisseur_id FROM stock_bdc WHERE transport_bdc_id = ? AND statut != 'annule' ORDER BY id`),
    setBdc: (fields) => db.prepare(`UPDATE stock_bdc SET ${fields.map(f => `${f} = @${f}`).join(', ')}, updated_at = @updated_at WHERE id = @id`),
    maxRef: db.prepare(`SELECT reference FROM stock_bdc WHERE reference LIKE ? ORDER BY reference DESC LIMIT 1`),
    taches: db.prepare(`SELECT * FROM stock_bdc_taches WHERE bdc_id = ?`),
    setTache: db.prepare(`INSERT INTO stock_bdc_taches (bdc_id, code, statut, done_at, note) VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(bdc_id, code) DO UPDATE SET statut = excluded.statut, done_at = excluded.done_at, note = COALESCE(excluded.note, stock_bdc_taches.note)`),
    docs: db.prepare(`SELECT id, bdc_id, type, nom, mime, taille, uploaded_at, drive_url, drive_file_id, drive_error, drive_synced_at FROM stock_bdc_documents WHERE bdc_id = ? ORDER BY uploaded_at`),
    docsForDrive: db.prepare(`SELECT id, type, nom, mime, chemin, drive_file_id, drive_error FROM stock_bdc_documents WHERE bdc_id = ? ORDER BY uploaded_at`),
    setDocDrive: db.prepare(`UPDATE stock_bdc_documents SET drive_file_id = COALESCE(@file_id, drive_file_id), drive_url = COALESCE(@url, drive_url), drive_error = @error, drive_synced_at = CASE WHEN @file_id IS NULL THEN drive_synced_at ELSE @now END WHERE id = @id`),
    setBdcDrive: db.prepare(`UPDATE stock_bdc SET drive_folder_id = ?, drive_url = ?, updated_at = ? WHERE id = ?`),
    pendingDrive: db.prepare(`SELECT DISTINCT b.id FROM stock_bdc b LEFT JOIN stock_bdc_documents d ON d.bdc_id = b.id AND d.drive_file_id IS NULL
      WHERE b.reference IS NOT NULL AND b.statut NOT IN ('annule') AND (b.drive_folder_id IS NULL OR d.id IS NOT NULL)`),
    doc: db.prepare(`SELECT * FROM stock_bdc_documents WHERE id = ? AND bdc_id = ?`),
    insDoc: db.prepare(`INSERT INTO stock_bdc_documents (bdc_id, type, nom, mime, taille, chemin, uploaded_at) VALUES (?, ?, ?, ?, ?, ?, ?)`),
    delDoc: db.prepare(`DELETE FROM stock_bdc_documents WHERE id = ? AND bdc_id = ?`),
    contacts: db.prepare(`SELECT id, role, nom, email, tel FROM stock_bdc_contacts WHERE bdc_id = ? ORDER BY role, id`),
    delContacts: db.prepare(`DELETE FROM stock_bdc_contacts WHERE bdc_id = ?`),
    delContactsRole: db.prepare(`DELETE FROM stock_bdc_contacts WHERE bdc_id = ? AND role = ?`),
    delContactsNotRole: db.prepare(`DELETE FROM stock_bdc_contacts WHERE bdc_id = ? AND role != ?`),
    insContact: db.prepare(`INSERT INTO stock_bdc_contacts (bdc_id, role, nom, email, tel) VALUES (?, ?, ?, ?, ?)`),
    journal: db.prepare(`SELECT id, ts, kind, message, meta FROM stock_bdc_journal WHERE bdc_id = ? ORDER BY ts DESC, id DESC LIMIT ?`),
    lastActivity: db.prepare(`SELECT MAX(ts) AS ts FROM stock_bdc_journal WHERE bdc_id = ?`),
    insJournal: db.prepare(`INSERT INTO stock_bdc_journal (bdc_id, ts, kind, message, meta) VALUES (?, ?, ?, ?, ?)`),
    param: db.prepare(`SELECT value FROM stock_parametres_globaux WHERE key = ?`),
  };

  // Accès données pour la synchro Drive (drive.js ne dépend pas de ce module).
  drive.configure({
    getBdcContext: (id) => {
      const bdc = st.bdc.get(id);
      if (!bdc) return null;
      return { bdc, fournisseur: stockDb.getFournisseurById(bdc.fournisseur_id), documents: st.docsForDrive.all(id).map(d => ({ ...d, abspath: path.join(docsDir, d.chemin) })) };
    },
    setBdcDrive: (id, { folder_id, url }) => { st.setBdcDrive.run(folder_id, url, now(), id); journal(id, 'drive', `Dossier Drive créé`, { folder_id, url }); },
    setDocDrive: (docId, { file_id = null, url = null, error = null }) => st.setDocDrive.run({ id: docId, file_id, url, error, now: now() }),
    listPendingBdcIds: () => st.pendingDrive.all().map(r => r.id),
  });
}

// ------------------------------------------------------------
// Helpers
// ------------------------------------------------------------
function sla(key) {
  const row = st.param.get(key);
  const v = row ? parseFloat(row.value) : NaN;
  return Number.isFinite(v) ? v : SLA_DEFAULTS[key];
}
function toMs(v) {
  if (v === null || v === undefined || v === '') return null;
  if (typeof v === 'number') return v;
  const s = String(v);
  if (/^\d{4}-\d{2}-\d{2}$/.test(s)) return Date.parse(`${s}T12:00:00`);
  const n = Date.parse(s);
  return Number.isNaN(n) ? null : n;
}
const toDay = (ms) => (ms ? new Date(ms).toISOString().slice(0, 10) : null);
const daysSince = (ms) => (ms ? Math.floor((now() - ms) / DAY) : null);
const refOf = (b) => b ? (b.reference || b.numero) : null;
function journal(bdcId, kind, message, meta) {
  st.insJournal.run(bdcId, now(), kind, message, meta ? JSON.stringify(meta) : null);
}
function updateBdc(id, patch) {
  const fields = Object.keys(patch);
  if (!fields.length) return;
  st.setBdc(fields).run({ ...patch, id, updated_at: now() });
}
function fournisseurCode(f) {
  if (!f) return 'XXX';
  if (f.code && f.code.trim()) return f.code.trim().toUpperCase();
  const base = String(f.nom || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toUpperCase().replace(/[^A-Z]/g, '');
  return (base.slice(0, 3) || 'XXX');
}
function genererReference(bdc, dateMs) {
  const f = stockDb.getFournisseurById(bdc.fournisseur_id);
  const code = fournisseurCode(f);
  const d = new Date(dateMs || Date.now());
  const ym = `${String(d.getFullYear()).slice(2)}${String(d.getMonth() + 1).padStart(2, '0')}`;
  const prefix = `${code}-${ym}-`;
  const last = st.maxRef.get(`${prefix}%`);
  const n = last && last.reference ? parseInt(last.reference.slice(prefix.length), 10) + 1 : 1;
  return `${prefix}${String(n).padStart(2, '0')}`;
}
function loadBdc(id) {
  const bdc = st.bdc.get(id);
  if (!bdc) throw new Error(`BDC introuvable: ${id}`);
  return bdc;
}
// Porteuse d'expédition : la commande dont on lit/écrit les éléments de niveau expédition.
function leaderOf(bdc) { return bdc.transport_bdc_id ? (st.bdc.get(bdc.transport_bdc_id) || null) : null; }
function followersOf(id) { return st.followers.all(id); }
const applies = (t, bdc) => !t.applies || t.applies(bdc);
const labelOf = (t, bdc) => typeof t.label === 'function' ? t.label(bdc) : t.label;

// Aligne la phase stockée avec le statut (ex. réception saisie par l'écran
// existant → phase "reception") et initialise les BDC antérieurs au suivi.
// Devises : lignes alignées sur la devise de la commande ; taux BCE posé sur les commandes en devise
// qui n'en ont pas (figé si la commande est déjà validée). Idempotent, lancé au démarrage.
async function migrerDevises() {
  db.exec(`UPDATE stock_bdc SET devise = 'EUR' WHERE devise IS NULL OR UPPER(devise) NOT IN ('EUR', 'USD')`);
  db.exec(`UPDATE stock_bdc_lignes SET devise = (SELECT b.devise FROM stock_bdc b WHERE b.id = stock_bdc_lignes.bdc_id) WHERE devise IS NULL OR devise != (SELECT b.devise FROM stock_bdc b WHERE b.id = stock_bdc_lignes.bdc_id)`);
  const sans = db.prepare(`SELECT id, phase FROM stock_bdc WHERE devise = 'USD' AND (taux_change IS NULL OR taux_change <= 0) AND statut != 'annule'`).all();
  for (const r of sans) {
    try { await appliquerTauxBce(r.id); if ((r.phase || 'validation') !== 'validation') updateBdc(r.id, { taux_fige: 1 }); } catch (e) { console.error('[Devise] taux BCE BDC #' + r.id + ':', e.message); }
  }
  return sans.length;
}

// Migration unique (10/12/2026) : la phase « Production en cours » a été insérée avant « Production terminée ».
// Les commandes déjà en « production » sans confirmation de fin de production y sont ramenées.
function migrerProductionEnCours() {
  const FLAG = 'suivi_migration_production_en_cours';
  if (stockDb.getParametreGlobal(FLAG)) return 0;
  const rows = db.prepare(`SELECT id FROM stock_bdc WHERE phase = 'production' AND statut != 'annule'
    AND id NOT IN (SELECT bdc_id FROM stock_bdc_taches WHERE code = 'production_terminee' AND statut IN ('done', 'na'))`).all();
  const upd = db.prepare(`UPDATE stock_bdc SET phase = 'production_en_cours', phase_since = ? WHERE id = ?`);
  const jr = db.prepare(`INSERT INTO stock_bdc_journal (bdc_id, ts, kind, message, meta) VALUES (?, ?, 'phase', ?, NULL)`);
  db.transaction(() => { for (const r of rows) { upd.run(now(), r.id); jr.run(r.id, now(), 'Phase « Production en cours » (nouvelle étape insérée avant « Production terminée » : confirmation de fin de production attendue)'); } })();
  stockDb.setParametreGlobal(FLAG, String(now()));
  if (rows.length) console.log(`[Suivi] ${rows.length} commande(s) ramenée(s) en « Production en cours »`);
  return rows.length;
}

function syncPhase(bdc) {
  const implied = STATUT_TO_PHASE[bdc.statut] || 'validation';
  const cur = bdc.phase && PHASE_INDEX[bdc.phase] !== undefined ? bdc.phase : null;
  if (!cur || PHASE_INDEX[implied] > PHASE_INDEX[cur]) {
    updateBdc(bdc.id, { phase: implied, phase_since: now() });
    if (cur) journal(bdc.id, 'phase', `Phase « ${PHASES[PHASE_INDEX[implied]].label} » (statut ${bdc.statut})`);
    bdc.phase = implied; bdc.phase_since = now();
  }
  if (!bdc.type_commande) { bdc.type_commande = bdc.commande_distributeur_id ? 'distributeur' : 'stock'; updateBdc(bdc.id, { type_commande: bdc.type_commande }); }
  // Commande antérieure au suivi, déjà au-delà de la validation : elle n'est
  // jamais passée par valider() → référence attribuée ici (datée de l'envoi),
  // sinon le dossier Drive ne peut pas être nommé.
  if (PHASE_INDEX[bdc.phase] >= PHASE_INDEX.acompte && !bdc.reference && bdc.statut !== 'annule') {
    const date_validation = bdc.date_validation || bdc.date_envoi || bdc.date_creation || now();
    const reference = genererReference(bdc, date_validation);
    updateBdc(bdc.id, { reference, date_validation });
    bdc.reference = reference; bdc.date_validation = date_validation;
    journal(bdc.id, 'validation', `Référence ${reference} attribuée (commande antérieure au suivi)`, { reference });
    drive.syncBdcSoon(bdc.id);
  }
  return bdc;
}

// Contexte d'évaluation d'une commande : ses propres tâches/docs/contacts.
function ownCtx(bdc) {
  const rows = Object.fromEntries(st.taches.all(bdc.id).map(r => [r.code, r]));
  const documents = st.docs.all(bdc.id);
  const docsByType = {};
  documents.forEach(d => { (docsByType[d.type] = docsByType[d.type] || []).push(d); });
  return { bdc, rows, documents, docsByType, contacts: st.contacts.all(bdc.id) };
}

function tacheEffective(t, ctx) {
  const { bdc, rows, docsByType, contacts } = ctx;
  const row = rows[t.code];
  if (row && row.statut === 'na') return { statut: 'na', done_at: row.done_at, note: row.note };
  let satisfied = false;
  if (t.type === 'doc') satisfied = (docsByType[t.doc] || []).length > 0 && (!t.champs || t.champs.every(c => bdc[c] != null && bdc[c] !== ''));
  else if (t.type === 'saisie') satisfied = t.contacts ? contacts.some(c => c.role === t.contacts) : t.champs.every(c => bdc[c] != null && bdc[c] !== '');
  if (t.auto && t.auto(bdc)) satisfied = true;
  if (row && row.statut === 'done') return { statut: 'done', done_at: row.done_at, note: row.note };
  if (satisfied) return { statut: 'done', done_at: row ? row.done_at : null, note: row ? row.note : null, auto: true };
  if (!row && t.na_default && t.na_default(bdc)) return { statut: 'na', done_at: null, note: null, auto: true };
  return { statut: 'todo', done_at: null, note: row ? row.note : null };
}

// ------------------------------------------------------------
// Lecture
// ------------------------------------------------------------
// ---------- Devise de la commande ----------
// Taux = € pour 1 unité de devise. Source : bce (taux du jour, figé à la validation), manuel, ou paiement
// (taux réel tiré des montants débités en € de l'acompte / du complément, prioritaire dès qu'il existe).
function deviseInfo(bdc) {
  const code = fx.normDevise(bdc.devise) || 'EUR';
  const t = fx.tauxCommande(bdc);
  return {
    code, symbole: fx.DEVISES[code].symbole, taux: t.taux, taux_source: t.source, taux_reel: t.reel,
    taux_commande: code === 'EUR' ? 1 : (bdc.taux_change || null), taux_commande_source: code === 'EUR' ? 'fixe' : (bdc.taux_source || null), taux_date: bdc.taux_date || null, taux_fige: !!bdc.taux_fige,
    montant: bdc.montant_total, montant_eur: fx.versEur(bdc.montant_total, t.taux),
    acompte_eur: bdc.acompte_montant_eur ?? null, complement_eur: bdc.complement_montant_eur ?? null,
    modifiable: (bdc.phase || 'validation') === 'validation', // la devise se choisit avant validation
  };
}
// Met le taux BCE du jour sur une commande en devise étrangère (sauf taux figé ou saisi à la main, sauf force).
async function appliquerTauxBce(id, { force = false } = {}) {
  const b = loadBdc(id);
  const code = fx.normDevise(b.devise) || 'EUR';
  if (code === 'EUR') { if (b.taux_change !== 1) updateBdc(id, { taux_change: 1, taux_source: 'fixe', taux_date: null }); return getSuivi(id); }
  if (!force && (b.taux_fige || b.taux_source === 'manuel') && b.taux_change > 0) return getSuivi(id);
  const t = await fx.tauxBce(code, { force });
  if (!t) { if (force) throw new Error(`taux BCE ${code} indisponible : saisis le taux à la main`); return getSuivi(id); }
  if (t.taux !== b.taux_change || b.taux_source !== 'bce') {
    updateBdc(id, { taux_change: t.taux, taux_source: 'bce', taux_date: t.date });
    journal(id, 'devise', `Taux BCE appliqué : 1 ${fx.DEVISES[code].symbole} = ${t.taux.toFixed(4).replace('.', ',')} € (BCE du ${t.date || '?'})${t.stale ? ' — dernier taux connu' : ''}`, { taux: t.taux, date: t.date });
  }
  return getSuivi(id);
}
// Change la devise d'une commande non validée ; convertir:true convertit les prix des lignes au taux BCE.
async function setDevise(id, devise, { convertir = false } = {}) {
  const b = loadBdc(id);
  const to = fx.normDevise(devise);
  if (!to) throw new Error('devise : EUR ou USD');
  const from = fx.normDevise(b.devise) || 'EUR';
  if (to === from) return appliquerTauxBce(id);
  if ((b.phase || 'validation') !== 'validation') throw new Error('devise figée : la commande est déjà validée');
  const tFrom = from === 'EUR' ? 1 : (b.taux_change || (await fx.tauxBce(from) || {}).taux);
  const tTo = to === 'EUR' ? { taux: 1, date: null } : await fx.tauxBce(to);
  if (convertir && (!tFrom || !tTo)) throw new Error('taux BCE indisponible : conversion impossible (change la devise sans convertir, puis saisis les prix)');
  // Mise à jour en place (garde les ajustements par ligne : ETA, quantités annulées…)
  const upd = db.prepare(`UPDATE stock_bdc_lignes SET devise = ?, pa_unitaire = ? WHERE id = ?`);
  db.transaction(() => {
    for (const l of stockDb.getBdcLignes(id)) upd.run(to, convertir && l.pa_unitaire != null ? Math.round(l.pa_unitaire * tFrom / tTo.taux * 10000) / 10000 : l.pa_unitaire, l.id);
    db.prepare(`UPDATE stock_bdc SET devise = ?, montant_total = (SELECT COALESCE(SUM(qte_commandee * COALESCE(pa_unitaire, 0)), 0) FROM stock_bdc_lignes WHERE bdc_id = ?) WHERE id = ?`).run(to, id, id);
  })();
  updateBdc(id, to === 'EUR' ? { taux_change: 1, taux_source: 'fixe', taux_date: null } : { taux_change: tTo ? tTo.taux : null, taux_source: tTo ? 'bce' : null, taux_date: tTo ? tTo.date : null });
  journal(id, 'devise', `Devise ${from} → ${to}${convertir ? ` — prix convertis (1 ${fx.DEVISES[from].symbole} = ${(tFrom / tTo.taux).toFixed(4).replace('.', ',')} ${fx.DEVISES[to].symbole})` : ' — prix conservés tels quels'}`, { from, to, convertir });
  return getSuivi(id);
}

// Prix de la commande (dans sa devise) comparés au prix de référence du référentiel (en €),
// converti dans la devise de la commande au taux de la commande.
function verifierPrix(bdc) {
  const seuil = sla('suivi_ecart_prix_pct');
  const devise = fx.normDevise(bdc.devise) || 'EUR';
  const { taux } = fx.tauxCommande(bdc);
  const lignes = stockDb.getBdcLignes(bdc.id).map(l => {
    const ref = stockDb.getReferentielSku(l.sku) || {};
    const refEur = ref.pa_vs || ref.pa_dernier || null;
    const refDev = refEur == null ? null : devise === 'EUR' ? refEur : (taux ? Math.round(refEur / taux * 10000) / 10000 : null);
    const ecart = refDev && l.pa_unitaire != null ? (l.pa_unitaire - refDev) / refDev * 100 : null;
    return { ...l, devise, nom_court: ref.nom_court || null, prix_reference: refDev, prix_reference_eur: refEur, pa_unitaire_eur: fx.versEur(l.pa_unitaire, taux), source_prix: ref.pa_vs ? 'pa_vs' : (ref.pa_dernier ? 'pa_dernier' : null), ecart_pct: ecart != null ? Number(ecart.toFixed(1)) : null, alerte: ecart != null && Math.abs(ecart) > seuil };
  });
  return { seuil_pct: seuil, devise, taux, sans_taux: devise !== 'EUR' && !taux, lignes, nb_alertes: lignes.filter(l => l.alerte).length, nb_sans_reference: lignes.filter(l => l.prix_reference_eur == null).length };
}

function computeBloquants(bdc, tb, phases, docsByTypeShip, lastActivityTs) {
  const b = [];
  const cur = bdc.phase;
  const idx = PHASE_INDEX[cur];
  const tache = (phaseCode, code) => (phases.find(p => p.code === phaseCode) || { taches: [] }).taches.find(t => t.code === code);
  if (idx >= PHASE_INDEX.production && idx <= PHASE_INDEX.devis_transit && tb.date_demande_devis && !(docsByTypeShip.devis_transitaire || []).length) {
    const d = daysSince(tb.date_demande_devis);
    if (d >= sla('suivi_sla_devis_transitaire_j')) b.push({ level: 'crit', code: 'devis_transitaire', message: `Devis transitaire sans réponse depuis ${d} j`, jours: d });
  }
  const cm = tache('devis_transit', 'carton_marks'), photo = tache('devis_transit', 'photo_carton_marks');
  if (cm && cm.statut === 'done' && photo && photo.statut === 'todo' && cm.done_at) {
    const d = daysSince(cm.done_at);
    if (d >= sla('suivi_sla_photo_carton_marks_j')) b.push({ level: 'warn', code: 'photo_carton_marks', message: `Photo des carton marks non reçue depuis ${d} j`, jours: d });
  }
  if (bdc.complement_echeance && !bdc.complement_date) {
    const dj = Math.ceil((bdc.complement_echeance - now()) / DAY);
    if (dj < 0) b.push({ level: 'crit', code: 'complement', message: `Complément fournisseur en retard de ${-dj} j`, jours: -dj });
    else if (dj <= sla('suivi_alerte_complement_j')) b.push({ level: 'warn', code: 'complement', message: `Complément fournisseur à payer dans ${dj} j`, jours: dj });
  }
  if (cur === 'production_en_cours' && bdc.date_fin_production_prevue && bdc.date_fin_production_prevue < now() - DAY) {
    const d = daysSince(bdc.date_fin_production_prevue);
    b.push({ level: d >= 7 ? 'crit' : 'warn', code: 'fin_production', message: `Fin de production prévue dépassée de ${d} j sans confirmation du fournisseur`, jours: d });
  }
  if (cur === 'transit' && tb.date_eta && !bdc.date_reception_reelle && tb.date_eta < now() - DAY) {
    const d = daysSince(tb.date_eta);
    b.push({ level: 'crit', code: 'eta', message: `ETA dépassée de ${d} j sans réception`, jours: d });
  }
  if (cur !== 'archive' && cur !== 'validation' && lastActivityTs) {
    const d = daysSince(lastActivityTs);
    if (d >= sla('suivi_sla_inactivite_j')) b.push({ level: 'warn', code: 'inactivite', message: `Aucune activité depuis ${d} j`, jours: d });
  }
  return b;
}

function getSuivi(id, { journalLimit = 50 } = {}) {
  const bdc = syncPhase(loadBdc(id));
  const fournisseur = stockDb.getFournisseurById(bdc.fournisseur_id);
  const own = ownCtx(bdc);
  const leader = leaderOf(bdc);
  const ship = leader ? ownCtx(leader) : own; // contexte de niveau expédition
  const tb = ship.bdc;
  const curIdx = PHASE_INDEX[bdc.phase];
  const phases = PHASES.map((p, i) => ({
    code: p.code, label: p.label,
    etat: i < curIdx ? 'done' : (i === curIdx ? 'current' : 'todo'),
    taches: p.taches.filter(t => applies(t, bdc)).map(t => {
      const shared = !!(leader && SHIPMENT_TASKS.has(t.code));
      return {
        code: t.code, label: labelOf(t, bdc), type: t.type, doc: t.doc || null, doc_optionnel: t.doc_optionnel || null, champs: t.champs || null, aide: t.aide || null, mail: t.mail || null, date_champ: t.date || null,
        shipment: !!t.shipment, shared, shared_with: shared ? { id: leader.id, reference: refOf(leader) } : null,
        ...tacheEffective(t, shared ? ship : own),
      };
    }),
  }));
  const phaseCur = phases[curIdx];
  const prochaine = phaseCur.taches.find(t => t.statut === 'todo') || null;
  let prochaine_action = null;
  if (bdc.phase === 'validation') prochaine_action = prochaine ? { phase: 'validation', ...prochaine } : { phase: 'validation', code: 'valider', label: 'Valider la commande (acompte payé) → référence + phase 2', type: 'action', aide: 'valider' };
  else if (bdc.phase === 'reception' && !prochaine) prochaine_action = { phase: 'reception', code: 'archiver', label: 'Archiver la commande', type: 'action', aide: 'archiver' };
  else if (bdc.phase === 'archive') prochaine_action = null;
  else prochaine_action = prochaine ? { phase: bdc.phase, ...prochaine } : null;
  const la = st.lastActivity.get(id);
  const bloquants = computeBloquants(bdc, tb, phases, ship.docsByType, la && la.ts ? la.ts : bdc.phase_since);
  const total = phases.reduce((s, p) => s + p.taches.length, 0);
  const done = phases.reduce((s, p) => s + p.taches.filter(t => t.statut !== 'todo').length, 0);
  const prix = verifierPrix(bdc);
  // Documents : les siens + ceux de niveau expédition de la porteuse (lecture).
  const documents = [
    ...own.documents.map(d => ({ ...d, type_label: (DOC_TYPES[d.type] || {}).labelFor ? DOC_TYPES[d.type].labelFor(bdc) : ((DOC_TYPES[d.type] || {}).label || d.type) })),
    ...(leader ? ship.documents.filter(d => SHIPMENT_DOC_TYPES.has(d.type)).map(d => ({ ...d, type_label: DOC_TYPES[d.type].label, shared: true, shared_with: { id: leader.id, reference: refOf(leader) } })) : []),
  ];
  const docsByType = {};
  documents.forEach(d => { (docsByType[d.type] = docsByType[d.type] || []).push(d); });
  const contacts = [
    ...own.contacts.filter(c => !leader || c.role !== 'transitaire'),
    ...(leader ? ship.contacts.filter(c => c.role === 'transitaire').map(c => ({ ...c, shared: true })) : []),
  ];
  const followers = followersOf(id);
  const view = { ...bdc };
  if (leader) for (const f of SHIPMENT_FIELDS) view[f] = tb[f]; // champs d'expédition lus sur la porteuse
  return mails.decorate({
    bdc: { ...view, fournisseur_nom: fournisseur ? fournisseur.nom : null, fournisseur_code: fournisseurCode(fournisseur), type_commande: bdc.type_commande, type_label: TYPES[bdc.type_commande] || TYPES.stock },
    fournisseur,
    phase: bdc.phase, phase_label: phaseCur.label, jours_dans_phase: daysSince(bdc.phase_since),
    phases, prochaine_action, bloquants,
    progression: { done, total, pct: total ? Math.round(done / total * 100) : 0 },
    documents,
    doc_types: Object.entries(DOC_TYPES).map(([type, v]) => ({ type, label: v.labelFor ? v.labelFor(bdc) : v.label, nb: (docsByType[type] || []).length, shipment: !!v.shipment, shared: !!(leader && v.shipment) })),
    contacts,
    journal: st.journal.all(id, journalLimit).map(j => ({ ...j, meta: j.meta ? JSON.parse(j.meta) : null })),
    prix,
    devise: deviseInfo(bdc),
    dates: { validation: toDay(bdc.date_validation), fin_production: toDay(bdc.date_fin_production_prevue), demande_devis: toDay(tb.date_demande_devis), etd: toDay(tb.etd), eta: toDay(tb.date_eta), reception: toDay(bdc.date_reception_reelle), complement_echeance: toDay(bdc.complement_echeance), archive: toDay(bdc.archived_at), distributeur_livraison: toDay(bdc.distributeur_date_livraison) },
    drive: {
      connected: drive.isConnected(), folder_url: bdc.drive_url || null, folder_id: bdc.drive_folder_id || null,
      pending: own.documents.filter(d => !d.drive_file_id && !d.drive_error).length, errors: own.documents.filter(d => !d.drive_file_id && d.drive_error).length,
      synced: own.documents.filter(d => d.drive_file_id).length, folder_name: bdc.reference ? drive.folderNameFor(bdc) : null,
      reason: !drive.isConfigured() ? 'Google Drive non configuré' : !drive.isConnected() ? 'Google Drive non connecté (Stock › Paramètres)' : !bdc.reference ? 'commande non validée : le dossier Drive est créé à la validation' : null,
    },
    transport: {
      role: leader ? 'suiveuse' : (followers.length ? 'porteuse' : null),
      leader: leader ? { id: leader.id, reference: refOf(leader), fournisseur_nom: (stockDb.getFournisseurById(leader.fournisseur_id) || {}).nom || null } : null,
      suiveuses: followers.map(f => ({ id: f.id, reference: refOf(f), fournisseur_nom: (stockDb.getFournisseurById(f.fournisseur_id) || {}).nom || null })),
      shipment_fields: [...SHIPMENT_FIELDS], shipment_doc_types: [...SHIPMENT_DOC_TYPES], shipment_tasks: [...SHIPMENT_TASKS],
    },
    types: TYPES,
  });
}

function listSuivi({ includeArchived = false } = {}) {
  const rows = [];
  for (const raw of st.allBdc.all()) {
    const bdc = syncPhase(raw);
    if (!includeArchived && bdc.phase === 'archive') continue;
    const s = getSuivi(bdc.id, { journalLimit: 1 });
    const sev = s.bloquants.some(b => b.level === 'crit') ? 2 : (s.bloquants.length ? 1 : 0);
    rows.push({
      id: bdc.id, numero: bdc.numero, reference: bdc.reference, nom: bdc.nom, fournisseur_nom: s.bdc.fournisseur_nom,
      type_commande: bdc.type_commande, type_label: s.bdc.type_label,
      statut: bdc.statut, phase: bdc.phase, phase_label: s.phase_label, phase_index: PHASE_INDEX[bdc.phase], jours_dans_phase: s.jours_dans_phase,
      prochaine_action: s.prochaine_action ? s.prochaine_action.label : null, prochaine_action_code: s.prochaine_action ? s.prochaine_action.code : null,
      bloquants: s.bloquants, severite: sev, progression: s.progression,
      montant_total: bdc.montant_total, devise: s.devise.code, montant_eur: s.devise.montant_eur, taux: s.devise.taux, eta: s.dates.eta, complement_echeance: s.dates.complement_echeance, fin_production: s.dates.fin_production,
      nb_documents: s.documents.length, prix_alertes: s.prix.nb_alertes, has_notes: !!(bdc.notes && bdc.notes.trim()),
      transport_role: s.transport.role, transport_leader: s.transport.leader ? s.transport.leader.reference : null, transport_suiveuses: s.transport.suiveuses.length,
    });
  }
  rows.sort((a, b) => b.severite - a.severite || (b.jours_dans_phase || 0) - (a.jours_dans_phase || 0));
  return rows;
}

// Bloc cockpit : commandes en cours + alertes au format des alertes cockpit.
function cockpitBlock() {
  const rows = listSuivi();
  const alerts = [];
  for (const r of rows) {
    for (const b of r.bloquants) alerts.push({ level: b.level, title: `${r.reference || r.numero} (${r.fournisseur_nom || '?'}) : ${b.message}`, detail: `Phase ${r.phase_label} · ${r.prochaine_action || 'rien à faire'}`, action: 'Commande', href: `/stock.html#bdc/${r.id}` });
  }
  const prochaines = [];
  for (const r of rows) {
    if (r.complement_echeance && !r.bloquants.some(b => b.code === 'complement')) prochaines.push({ date: r.complement_echeance, label: `Complément ${r.reference || r.numero}` });
    if (r.fin_production && r.phase === 'production_en_cours' && !r.bloquants.some(b => b.code === 'fin_production')) prochaines.push({ date: r.fin_production, label: `Fin de production ${r.reference || r.numero} (${r.fournisseur_nom || '?'})` });
    if (r.eta && (r.phase === 'transit' || r.phase === 'devis_transit')) prochaines.push({ date: r.eta, label: `ETA ${r.reference || r.numero} (${r.fournisseur_nom || '?'})` });
  }
  prochaines.sort((a, b) => a.date.localeCompare(b.date));
  return { commandes: rows, alerts, prochaines_dates: prochaines.slice(0, 8) };
}

// ------------------------------------------------------------
// Écriture
// ------------------------------------------------------------
function avancerSiComplete(id) {
  for (let guard = 0; guard < PHASES.length; guard++) {
    const s = getSuivi(id, { journalLimit: 1 });
    const cur = PHASES[PHASE_INDEX[s.phase]];
    const next = PHASES[PHASE_INDEX[s.phase] + 1];
    if (!next || next.code === 'archive' || cur.code === 'validation') return;
    const phase = s.phases.find(p => p.code === cur.code);
    if (phase.taches.some(t => t.statut === 'todo')) return;
    updateBdc(id, { phase: next.code, phase_since: now() });
    if (s.bdc.statut !== next.statut) stockDb.updateBdcMeta(id, { statut: next.statut });
    journal(id, 'phase', `Phase « ${next.label} » atteinte`, { from: cur.code, to: next.code });
  }
}
// Après une écriture de niveau expédition sur une porteuse, ses suiveuses peuvent avancer.
function avancerGroupe(leaderId) {
  avancerSiComplete(leaderId);
  for (const f of followersOf(leaderId)) avancerSiComplete(f.id);
}

function setTache(id, code, statut, note) {
  if (!['todo', 'done', 'na'].includes(statut)) throw new Error(`statut tâche invalide: ${statut}`);
  const def = ALL_TASKS.find(t => t.code === code);
  if (!def) throw new Error(`tâche inconnue: ${code}`);
  const bdc = loadBdc(id);
  const leader = SHIPMENT_TASKS.has(code) ? leaderOf(bdc) : null;
  const target = leader || bdc; // tâche d'expédition d'une suiveuse → écrite sur la porteuse
  if (statut === 'todo') {
    // Une tâche cochée automatiquement (donnée, document, contact) ne se décoche pas : il faut changer la donnée.
    const eff = getSuivi(id, { journalLimit: 1 }).phases.flatMap(p => p.taches).find(t => t.code === code);
    if (eff && eff.statut === 'done' && eff.auto) {
      throw new Error(def.type === 'doc' ? 'tâche cochée par le document déposé : supprime le document pour la rouvrir'
        : def.contacts ? 'tâche cochée par le contact enregistré : retire le contact pour la rouvrir'
        : def.champs ? `tâche cochée car « ${def.champs.join(' / ')} » est renseigné : modifie ou efface ce champ (onglet Transport & paiements)`
        : 'tâche déduite automatiquement (réception saisie) : elle ne se décoche pas à la main');
    }
  }
  st.setTache.run(target.id, code, statut, statut === 'done' ? now() : null, note || null);
  if (def.date && statut === 'done' && !target[def.date]) updateBdc(target.id, { [def.date]: now() });
  const msg = `${labelOf(def, target)} → ${statut === 'done' ? 'fait' : statut === 'na' ? 'non applicable' : 'à faire'}${note ? ' — ' + note : ''}`;
  journal(target.id, 'tache', msg, { code, statut });
  if (leader) journal(id, 'tache', `${msg} (expédition portée par ${refOf(leader)})`, { code, statut, via: leader.id });
  // Réouvrir une tâche d'une phase déjà passée ramène la commande (et ses suiveuses concernées) à cette phase.
  const encoreFaite = statut === 'todo' && (getSuivi(target.id, { journalLimit: 1 }).phases.flatMap(p => p.taches).find(t => t.code === code) || {}).statut === 'done';
  if (statut === 'todo' && !encoreFaite) {
    const phaseTache = PHASES.find(p => p.taches.some(t => t.code === code));
    for (const b of [target, ...(SHIPMENT_TASKS.has(code) ? followersOf(target.id).map(f => loadBdc(f.id)) : [])]) reculerPhase(b.id, phaseTache.code, `tâche « ${labelOf(def, b)} » réouverte`);
  }
  avancerGroupe(target.id);
  return getSuivi(id);
}
// Ramène une commande à une phase antérieure (pas pour une tâche de validation : la validation est explicite,
// ni depuis une commande archivée). Le statut BDC suit pour que la phase ne soit pas re-déduite plus loin.
function reculerPhase(id, phaseCode, raison) {
  const b = loadBdc(id);
  const to = PHASE_INDEX[phaseCode];
  const from = PHASE_INDEX[b.phase];
  if (from === undefined || to < PHASE_INDEX.acompte || to >= from || b.phase === 'archive') return false; // validation : action explicite, pas de retour
  const ph = PHASES[to];
  updateBdc(id, { phase: ph.code, phase_since: now() });
  if (PHASE_INDEX[STATUT_TO_PHASE[b.statut] || 'validation'] > to) stockDb.updateBdcMeta(id, { statut: ph.statut });
  journal(id, 'phase', `Phase ramenée à « ${ph.label} » (${raison})`, { from: b.phase, to: ph.code });
  return true;
}

function addDocument(id, { type, nom, mime, buffer }) {
  if (!DOC_TYPES[type]) throw new Error(`type de document inconnu: ${type}`);
  if (!buffer || !buffer.length) throw new Error('fichier vide');
  if (buffer.length > MAX_DOC_BYTES) throw new Error('fichier > 20 Mo');
  if (mime && !ALLOWED_MIME.test(mime)) throw new Error(`type de fichier refusé: ${mime}`);
  const bdc = loadBdc(id);
  const leader = SHIPMENT_DOC_TYPES.has(type) ? leaderOf(bdc) : null;
  const target = leader || bdc; // document d'expédition d'une suiveuse → stocké sur la porteuse
  const safe = String(nom || 'document').replace(/[^A-Za-z0-9._-]+/g, '_').slice(0, 120);
  const dir = path.join(docsDir, String(target.id));
  fs.mkdirSync(dir, { recursive: true });
  const file = `${now()}-${crypto.randomBytes(4).toString('hex')}-${safe}`;
  fs.writeFileSync(path.join(dir, file), buffer);
  const r = st.insDoc.run(target.id, type, nom || safe, mime || null, buffer.length, path.join(String(target.id), file), now());
  const label = DOC_TYPES[type].labelFor ? DOC_TYPES[type].labelFor(target) : DOC_TYPES[type].label;
  journal(target.id, 'document', `Document déposé : ${label} (${nom || safe})`, { doc_id: r.lastInsertRowid, type });
  if (leader) journal(id, 'document', `Document déposé : ${label} (${nom || safe}) — sur la commande porteuse ${refOf(leader)}`, { doc_id: r.lastInsertRowid, type, via: leader.id });
  avancerGroupe(target.id);
  drive.syncBdcSoon(target.id); // pousse le fichier dans le dossier Drive (si connecté et commande validée)
  return getSuivi(id);
}
function getDocumentFile(id, docId) {
  const bdc = st.bdc.get(id);
  const d = st.doc.get(docId, id) || (bdc && bdc.transport_bdc_id ? st.doc.get(docId, bdc.transport_bdc_id) : null);
  if (!d) return null;
  return { ...d, abspath: path.join(docsDir, d.chemin) };
}
function deleteDocument(id, docId) {
  const d = st.doc.get(docId, id);
  if (!d) throw new Error('document introuvable (les documents d\'expédition se suppriment depuis la commande porteuse)');
  st.delDoc.run(docId, id);
  try { fs.unlinkSync(path.join(docsDir, d.chemin)); } catch { /* déjà absent */ }
  if (d.drive_file_id) drive.trashFileSoon(d.drive_file_id);
  journal(id, 'document', `Document supprimé : ${(DOC_TYPES[d.type] || {}).label || d.type} (${d.nom})`, { doc_id: docId, type: d.type });
  return getSuivi(id);
}

function setInfos(id, patch) {
  const bdc = loadBdc(id);
  const leader = leaderOf(bdc);
  const own = {}, shipPatch = {};
  for (const k of INFO_FIELDS) {
    if (!(k in patch)) continue;
    let v = patch[k];
    if (DATE_FIELDS.has(k)) v = toMs(v);
    else if (k === 'mode_transport' && v != null && v !== '' && !['avion', 'mer'].includes(v)) throw new Error('mode_transport : avion ou mer');
    else if (k === 'type_commande') { if (!TYPES[v]) throw new Error('type_commande : stock ou distributeur'); }
    else if (['acompte_montant', 'complement_montant', 'acompte_montant_eur', 'complement_montant_eur'].includes(k)) v = v === '' || v == null ? null : Number(v);
    else if (k === 'taux_change') { v = v === '' || v == null ? null : Number(String(v).replace(',', '.')); if (v != null && !(v > 0 && v < 1000)) throw new Error('taux de change invalide (nombre d\'€ pour 1 unité de devise)'); }
    else if (k === 'commande_distributeur_id') v = v === '' || v == null ? null : Number(v);
    else v = v === '' ? null : v;
    (leader && SHIPMENT_FIELDS.has(k) ? shipPatch : own)[k] = v;
  }
  if ('taux_change' in own && own.taux_change != null) { own.taux_source = 'manuel'; own.taux_date = new Date().toISOString().slice(0, 10); }
  const apply = (target, upd, viaFollower) => {
    const changes = [];
    const real = {};
    for (const [k, v] of Object.entries(upd)) if (target[k] !== v) { real[k] = v; if (k !== 'notes') changes.push(`${k}=${DATE_FIELDS.has(k) ? toDay(v) : v}`); }
    if (!Object.keys(real).length) return;
    updateBdc(target.id, real);
    if ('date_eta' in real) {
      stockDb.updateBdcMeta(target.id, { date_eta: real.date_eta }); // cohérence avec l'ETA du moteur
      for (const f of followersOf(target.id)) { stockDb.updateBdcMeta(f.id, { date_eta: real.date_eta }); updateBdc(f.id, { date_eta: real.date_eta }); journal(f.id, 'infos', `ETA ${toDay(real.date_eta)} reprise de la commande porteuse ${refOf(target)}`); }
    }
    if ('type_commande' in real) journal(target.id, 'infos', `Type de commande → ${TYPES[real.type_commande]}`);
    if (changes.length) { const { notes, ...meta } = real; journal(target.id, 'infos', `Infos mises à jour : ${changes.join(', ')}${viaFollower ? ` (expédition, via ${refOf(viaFollower)})` : ''}`, meta); }
  };
  apply(bdc, own, null);
  if (leader && Object.keys(shipPatch).length) { apply(leader, shipPatch, bdc); journal(id, 'infos', `Infos d'expédition mises à jour sur la commande porteuse ${refOf(leader)}`); }
  avancerGroupe(leader ? leader.id : id);
  if (!leader) avancerSiComplete(id);
  return getSuivi(id);
}

function setContacts(id, contacts) {
  const bdc = loadBdc(id);
  if (!Array.isArray(contacts)) throw new Error('contacts : tableau attendu');
  const leader = leaderOf(bdc);
  const tx = db.transaction(() => {
    if (leader) { st.delContactsNotRole.run(id, 'transitaire'); st.delContactsRole.run(leader.id, 'transitaire'); } else st.delContacts.run(id);
    for (const c of contacts) {
      if (!c || !['transitaire', 'fournisseur', 'entrepot'].includes(c.role)) throw new Error('role contact : transitaire | fournisseur | entrepot');
      if (!c.nom && !c.email) continue;
      const target = leader && c.role === 'transitaire' ? leader.id : id;
      st.insContact.run(target, c.role, c.nom || null, c.email || null, c.tel || null);
    }
  });
  tx();
  journal(id, 'contacts', `Contacts mis à jour (${contacts.length})${leader ? ` — contacts transitaire portés par ${refOf(leader)}` : ''}`);
  avancerGroupe(leader ? leader.id : id);
  if (!leader) avancerSiComplete(id);
  return getSuivi(id);
}

function valider(id, { force = false } = {}) {
  const s = getSuivi(id, { journalLimit: 1 });
  if (s.phase !== 'validation') throw new Error('commande déjà validée');
  const prix = s.phases[0].taches.find(t => t.code === 'prix_verifies');
  if (!force && prix.statut === 'todo') throw new Error('vérifie les prix avant de valider (ou force:true)');
  if (!stockDb.getBdcLignes(id).length) throw new Error('aucune ligne sur la commande');
  if (s.devise.code !== 'EUR' && !s.devise.taux) throw new Error(`taux de change ${s.devise.code} inconnu : renseigne-le (Transport & paiements) avant de valider`);
  const reference = s.bdc.reference || genererReference(s.bdc);
  updateBdc(id, { reference, date_validation: now(), phase: 'acompte', phase_since: now() });
  stockDb.updateBdcMeta(id, { statut: 'confirme' });
  journal(id, 'validation', `Commande validée — référence ${reference}`, { reference, force });
  if (s.devise.code !== 'EUR') {
    updateBdc(id, { taux_fige: 1 });
    journal(id, 'devise', `Taux figé à la validation : 1 ${s.devise.symbole} = ${Number(s.devise.taux_commande || s.devise.taux).toFixed(4).replace('.', ',')} €`, { taux: s.devise.taux_commande || s.devise.taux });
  }
  avancerSiComplete(id);
  drive.syncBdcSoon(id); // crée le dossier Drive (si connecté) sans bloquer la réponse
  return getSuivi(id);
}

function archiver(id, { force = false } = {}) {
  const s = getSuivi(id, { journalLimit: 1 });
  if (s.phase === 'archive') return s;
  if (!force && (s.phase !== 'reception' || s.phases.find(p => p.code === 'reception').taches.some(t => t.statut === 'todo'))) {
    throw new Error('toutes les tâches de réception doivent être faites ou N/A (ou force:true)');
  }
  updateBdc(id, { phase: 'archive', phase_since: now(), archived_at: now() });
  stockDb.updateBdcMeta(id, { statut: 'archive' });
  journal(id, 'archive', 'Commande archivée', { force });
  return getSuivi(id);
}

// ---------- Purge (suppression définitive) ----------
// Supprime une commande et tout son dossier : lignes, tâches, documents (+ fichiers), contacts, journal, mails.
// Les suiveuses d'une porteuse supprimée sont dégroupées. Le dossier Drive n'est pas touché.
function supprimerBdc(id) {
  const bdc = st.bdc.get(id);
  if (!bdc) throw new Error(`BDC #${id} introuvable`);
  db.transaction(() => {
    for (const f of followersOf(id)) updateBdc(f.id, { transport_bdc_id: null });
    for (const t of ['stock_bdc_mails', 'stock_bdc_journal', 'stock_bdc_contacts', 'stock_bdc_documents', 'stock_bdc_taches', 'stock_bdc_lignes']) db.prepare(`DELETE FROM ${t} WHERE bdc_id = ?`).run(id);
    db.prepare(`DELETE FROM stock_bdc WHERE id = ?`).run(id);
  })();
  fs.rmSync(path.join(docsDir, String(id)), { recursive: true, force: true });
  return { id, reference: refOf(bdc) };
}
// Purge de toutes les commandes sauf celles à garder (références ou numéros). dryRun (défaut) → aperçu seulement.
function purger({ keep = [], dryRun = true } = {}) {
  const keepSet = new Set([].concat(keep).map(k => String(k).trim().toUpperCase()).filter(Boolean));
  const match = (b, k) => String(b.reference || '').toUpperCase() === k || String(b.numero || '').toUpperCase() === k;
  const all = db.prepare(`SELECT id, reference, numero, statut, phase, fournisseur_id, montant_total, date_creation FROM stock_bdc ORDER BY id`).all();
  const gardees = all.filter(b => [...keepSet].some(k => match(b, k)));
  const manquantes = [...keepSet].filter(k => !all.some(b => match(b, k)));
  if (manquantes.length) throw new Error(`référence(s) à garder introuvable(s) : ${manquantes.join(', ')}`);
  const cibles = all.filter(b => !gardees.includes(b));
  const view = (b) => ({ id: b.id, reference: b.reference || b.numero, statut: b.statut, phase: b.phase, fournisseur: (stockDb.getFournisseurById(b.fournisseur_id) || {}).nom || null, montant: b.montant_total, documents: st.docs.all(b.id).length, creee: toDay(b.date_creation) });
  const out = { dryRun, nb: cibles.length, gardees: gardees.map(view), supprimees: cibles.map(view) };
  if (!dryRun) for (const b of cibles) supprimerBdc(b.id);
  return out;
}

// ---------- Génération du modèle packing list + invoice (XLSX) ----------
// Une expédition = un classeur : toutes les commandes du groupe (porteuse + suiveuses),
// une facture par fournisseur. Stocké comme document « modele_pl_invoice » (coche la tâche, part sur Drive).
// ---------- Données carton depuis la packing list fournisseur (extraction IA, en cache par document) ----------
// Lit les documents « packing_list » de la commande, rapproche les lignes des SKU et renvoie
// { parSku, documents, indisponible }. Les valeurs trouvées complètent le référentiel (champs vides
// seulement) : les prochaines commandes du même SKU en profitent sans nouvelle extraction.
const compactObj = (o) => Object.fromEntries(Object.entries(o).filter(([, v]) => v != null && v !== ''));
async function donneesPackingList(bdcId, { force = false } = {}) {
  const docs = st.docs.all(bdcId).filter(d => d.type === 'packing_list');
  const lignes = stockDb.getBdcLignes(bdcId).map(l => { const r = stockDb.getReferentielSku(l.sku) || {}; return { sku: l.sku, nom_court: r.nom_court, nom_en: r.nom_en, qte: Math.max(0, (l.qte_commandee || 0) - (l.qte_annulee_fournisseur || 0)) }; });
  const out = { parSku: {}, documents: [], indisponible: null, exporter: null };
  if (!docs.length || !lignes.length) return out;
  for (const d of docs) {
    let r;
    try { r = await extraction.packingList({ doc: { ...d, abspath: getDocumentFile(bdcId, d.id).abspath }, lignes, force }); }
    catch (e) { r = { ok: false, reason: e.message }; }
    out.documents.push({ doc_id: d.id, nom: d.nom, ok: !!r.ok, cached: !!r.cached, model: r.model || null, reason: r.reason || null, matched: r.ok ? r.rows.map(x => x.sku) : [], unmatched: r.ok ? r.unmatched.map(x => x.supplier_ref || x.description || '?') : [], notes: r.notes || '' });
    if (!r.ok) { if (!out.indisponible) out.indisponible = r.reason; continue; }
    for (const row of r.rows) out.parSku[row.sku] = { ...(out.parSku[row.sku] || {}), ...compactObj(row) };
    if (r.exporter) out.exporter = { ...(out.exporter || {}), ...compactObj(r.exporter) }; // la packing list la plus récente l'emporte
    if (!r.cached) journal(bdcId, 'extraction', `Packing list fournisseur lue (${d.nom}) : ${r.rows.length} SKU rapproché(s)${r.unmatched.length ? `, ${r.unmatched.length} ligne(s) non rapprochée(s)` : ''}`, { doc_id: d.id, model: r.model, skus: r.rows.map(x => x.sku), unmatched: r.unmatched, notes: r.notes });
  }
  for (const [sku, x] of Object.entries(out.parSku)) completerReferentiel(sku, x);
  if (out.exporter) completerFournisseur(loadBdc(bdcId).fournisseur_id, out.exporter);
  return out;
}
// Fiche fournisseur complétée depuis le bloc exporter de sa packing list (champs vides uniquement).
function completerFournisseur(fournisseurId, e) {
  const f = stockDb.getFournisseurById(fournisseurId);
  if (!f) return;
  const patch = {};
  const adresse = [e.address, e.city_country].filter(Boolean).join('\n');
  if (!(f.adresse || '').trim() && adresse) patch.adresse = adresse;
  if (!(f.email || '').trim() && e.email) patch.email = e.email;
  if (!(f.contact || '').trim() && e.phone) patch.contact = e.phone;
  const keys = Object.keys(patch);
  if (keys.length) db.prepare(`UPDATE stock_fournisseurs SET ${keys.map(k => `${k} = @${k}`).join(', ')}, updated_at = @now WHERE id = @id`).run({ ...patch, now: now(), id: f.id });
}
function completerReferentiel(sku, x) {
  const r = stockDb.getReferentielSku(sku);
  if (!r) return;
  const patch = {};
  if (!(Number(r.colisage) > 1) && x.pcs_per_carton > 0) patch.colisage = Math.round(x.pcs_per_carton);
  if (r.carton_poids_brut == null && x.gross_weight_carton_kg > 0) patch.carton_poids_brut = x.gross_weight_carton_kg;
  if (r.carton_longueur == null && x.carton_length_cm > 0) patch.carton_longueur = x.carton_length_cm;
  if (r.carton_largeur == null && x.carton_width_cm > 0) patch.carton_largeur = x.carton_width_cm;
  if (r.carton_hauteur == null && x.carton_height_cm > 0) patch.carton_hauteur = x.carton_height_cm;
  if (!r.hs_code_10 && !r.hs_code_6 && x.hs_code) patch[x.hs_code.length >= 8 ? 'hs_code_10' : 'hs_code_6'] = x.hs_code;
  if (!r.pays_fabrication && x.origin) patch.pays_fabrication = x.origin;
  if (!r.nom_en && x.description) patch.nom_en = x.description;
  const keys = Object.keys(patch);
  if (!keys.length) return;
  db.prepare(`UPDATE stock_referentiel_sku SET ${keys.map(k => `${k} = @${k}`).join(', ')}, updated_at = @now WHERE sku = @sku`).run({ ...patch, now: now(), sku });
}
// Référentiel d'un SKU enrichi des données de la packing list de la commande (prioritaires pour les cartons).
function refAvecPackingList(extraits, sku, bdcId) {
  const r = stockDb.getReferentielSku(sku) || {};
  const x = extraits[bdcId] && extraits[bdcId].parSku[sku];
  if (!x) return r;
  return {
    ...r,
    colisage: x.pcs_per_carton || r.colisage, cartons_fournisseur: x.cartons || null,
    carton_poids_brut: x.gross_weight_carton_kg ?? r.carton_poids_brut, carton_poids_net: x.net_weight_carton_kg ?? null,
    carton_longueur: x.carton_length_cm ?? r.carton_longueur, carton_largeur: x.carton_width_cm ?? r.carton_largeur, carton_hauteur: x.carton_height_cm ?? r.carton_hauteur,
    hs_code_10: r.hs_code_10 || (x.hs_code && x.hs_code.length >= 8 ? x.hs_code : null), hs_code_6: r.hs_code_6 || (x.hs_code && x.hs_code.length < 8 ? x.hs_code : null),
    pays_fabrication: r.pays_fabrication || x.origin || null, nom_en: r.nom_en || x.description || null,
  };
}
const resumeExtraction = (extraits) => {
  const all = Object.values(extraits);
  return { documents: all.flatMap(e => e.documents), skus: [...new Set(all.flatMap(e => Object.keys(e.parSku)))], indisponible: all.map(e => e.indisponible).find(Boolean) || null, exporter: all.map(e => e.exporter).find(Boolean) || null };
};

// Template transitaire (Sparx) rempli : un classeur par fournisseur de l'expédition.
// Les classeurs générés précédemment (nom « PL-Invoice … ») sont remplacés.
async function genererPlInvoice(id) {
  const bdc = loadBdc(id);
  const leader = leaderOf(bdc) || bdc;
  const groupe = [leader, ...followersOf(leader.id).map(f => loadBdc(f.id))];
  const extraits = {};
  for (const b of groupe) extraits[b.id] = await donneesPackingList(b.id);
  const commandes = groupe.map(b => {
    const f = stockDb.getFournisseurById(b.fournisseur_id) || { id: b.fournisseur_id, nom: '?' };
    return { bdc: b, fournisseur: { ...f, code: fournisseurCode(f) }, lignes: stockDb.getBdcLignes(b.id), exporter: extraits[b.id].exporter };
  });
  const params = Object.fromEntries(stockDb.listParametresGlobaux().map(p => [p.key, p.value]));
  const out = await plInvoice.build({ commandes, getRef: (sku, bdcId) => refAvecPackingList(extraits, sku, bdcId), params });
  for (const d of st.docs.all(leader.id)) if (d.type === 'modele_pl_invoice' && /^PL-Invoice /.test(d.nom)) deleteDocument(leader.id, d.id);
  for (const f of out.fichiers) addDocument(id, { type: 'modele_pl_invoice', nom: f.filename, mime: f.mime, buffer: f.buffer });
  journal(leader.id, 'generation', `Packing list + invoice (template transitaire) : ${out.fichiers.length} classeur${out.fichiers.length > 1 ? 's' : ''}, ${out.nb_lignes} ligne${out.nb_lignes > 1 ? 's' : ''}, ${groupe.length} commande${groupe.length > 1 ? 's' : ''}, livraison ${out.site}${out.manques.length ? ` — ${out.manques.length} SKU avec données manquantes` : ''}`, { manques: out.manques, fichiers: out.fichiers.map(f => f.filename) });
  return {
    suivi: getSuivi(id), fichiers: out.fichiers.map(f => ({ fichier: f.filename, fournisseur: f.fournisseur_nom, refs: f.refs, nb_lignes: f.nb_lignes, totaux: f.totaux, manques: f.manques })),
    fichier: out.fichiers[0].filename, manques: out.manques, nb_lignes: out.nb_lignes, feuilles: out.feuilles, totaux: out.totaux, site: out.site, commandes: groupe.map(refOf),
    packing_list: resumeExtraction(extraits),
  };
}

// Photo produit (Shopify CDN) pour les carton marks ; null si absente ou dans un format que Word ne lit pas.
async function fetchPhoto(url) {
  if (!url || typeof fetch !== 'function') return null;
  try {
    const u = /cdn\.shopify\.com/.test(url) ? url.replace(/\?.*$/, '') + '?width=900' : url;
    const r = await fetch(u, { signal: AbortSignal.timeout(8000) });
    if (!r.ok || !/image\/(jpeg|png)/.test(String(r.headers.get('content-type') || ''))) return null;
    const b = Buffer.from(await r.arrayBuffer());
    return b.length > 100 && b.length < 8e6 ? b : null;
  } catch { return null; }
}
// Carton marks : un document Word par SKU de la commande (une page par carton), depuis le template.
// Les documents générés précédemment pour la même commande sont remplacés.
async function genererCartonMarks(id) {
  const bdc = loadBdc(id);
  const lignes = stockDb.getBdcLignes(id).filter(l => (l.qte_commandee || 0) - (l.qte_annulee_fournisseur || 0) > 0);
  if (!lignes.length) throw new Error('aucune ligne à expédier sur cette commande');
  const prefix = `Carton-marks ${String(refOf(bdc)).replace(/[^A-Za-z0-9+_-]+/g, '_')} `;
  const extraits = { [id]: await donneesPackingList(id) };
  for (const d of st.docs.all(id)) if (d.type === 'carton_marks' && d.nom.startsWith(prefix)) deleteDocument(id, d.id);
  const fichiers = [];
  for (const l of lignes) {
    const ref = refAvecPackingList(extraits, l.sku, id);
    const photo = await fetchPhoto(ref.image_url);
    const out = await cartonMarks.build({ ligne: l, ref, reference: refOf(bdc), photo });
    addDocument(id, { type: 'carton_marks', nom: out.filename, mime: out.mime, buffer: out.buffer });
    fichiers.push({ sku: l.sku, fichier: out.filename, cartons: out.cartons, pages: out.pages, ean: out.ean, manques: out.manques });
  }
  const manques = fichiers.filter(f => f.manques.length).map(f => ({ sku: f.sku, champs: f.manques }));
  journal(id, 'generation', `Carton marks générés : ${fichiers.length} document${fichiers.length > 1 ? 's' : ''} Word, ${fichiers.reduce((a, f) => a + f.pages, 0)} page${fichiers.reduce((a, f) => a + f.pages, 0) > 1 ? 's' : ''}${manques.length ? ` — ${manques.length} SKU avec données manquantes` : ''}`, { fichiers: fichiers.map(f => f.fichier), manques });
  return { suivi: getSuivi(id), fichiers, manques, nb_documents: fichiers.length, pages: fichiers.reduce((a, f) => a + f.pages, 0), packing_list: resumeExtraction(extraits) };
}

// ---------- Expédition groupée ----------
function grouperTransport(id, avecId) {
  const bdc = loadBdc(id);
  const target = loadBdc(Number(avecId));
  if (target.id === bdc.id) throw new Error('une commande ne peut pas se regrouper avec elle-même');
  if (followersOf(id).length) throw new Error('cette commande est déjà porteuse d\'un groupe : dégroupe ses suiveuses d\'abord');
  const leaderId = target.transport_bdc_id || target.id; // on rejoint toujours la porteuse du groupe
  if (leaderId === bdc.id) throw new Error('déjà porteuse de cette commande');
  const leader = loadBdc(leaderId);
  if (leader.phase === 'archive' || leader.statut === 'annule') throw new Error('la commande porteuse est archivée ou annulée');
  if (isDistrib(leader) !== isDistrib(bdc)) throw new Error('impossible de regrouper une commande stock (réception VS) avec une commande drop-ship distributeur : destinations différentes');
  updateBdc(id, { transport_bdc_id: leaderId });
  if (leader.date_eta) { stockDb.updateBdcMeta(id, { date_eta: leader.date_eta }); updateBdc(id, { date_eta: leader.date_eta }); }
  journal(id, 'transport', `Transport regroupé avec ${refOf(leader)} (porteuse)`, { leader: leaderId });
  journal(leaderId, 'transport', `${refOf(bdc)} rejoint cette expédition`, { follower: id });
  avancerSiComplete(id);
  return getSuivi(id);
}
function degrouperTransport(id) {
  const bdc = loadBdc(id);
  if (!bdc.transport_bdc_id) throw new Error('cette commande n\'est pas regroupée');
  const leader = loadBdc(bdc.transport_bdc_id);
  // La suiveuse repart avec une copie des champs d'expédition qu'elle voyait via la porteuse (sans écraser ses propres valeurs).
  const copie = { transport_bdc_id: null };
  for (const f of SHIPMENT_FIELDS) if (bdc[f] == null && leader[f] != null) copie[f] = leader[f];
  updateBdc(id, copie);
  journal(id, 'transport', `Transport dégroupé de ${refOf(leader)}`, { leader: leader.id, champs_copies: Object.keys(copie).filter(k => k !== 'transport_bdc_id') });
  journal(leader.id, 'transport', `${refOf(bdc)} quitte cette expédition`, { follower: id });
  return getSuivi(id);
}

module.exports = {
  init, PHASES, DOC_TYPES, SLA_DEFAULTS, INFO_FIELDS, TYPES,
  getSuivi, listSuivi, cockpitBlock, verifierPrix,
  setTache, addDocument, getDocumentFile, deleteDocument, setInfos, setContacts, valider, archiver,
  appliquerTauxBce, setDevise, migrerDevises,
  grouperTransport, degrouperTransport, genererPlInvoice, genererCartonMarks, supprimerBdc, purger, migrerProductionEnCours, donneesPackingList,
  fournisseurCode, genererReference,
  journalExt: journal, // utilisé par ./mails
};
