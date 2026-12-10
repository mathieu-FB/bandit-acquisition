// ============================================================
// SUIVI DE COMMANDE FOURNISSEUR — pipeline en 7 phases, checklist par phase,
// documents, contacts, journal, prochaine action et points bloquants.
//
// Chaque tâche est d'un type :
//   doc    → cochée quand un document du type attendu est déposé
//   saisie → cochée quand les champs attendus sont renseignés
//   action → case manuelle (avec éventuellement une aide : bouton côté UI)
// Une tâche peut être N/A. Une phase avance quand toutes ses tâches sont
// done ou na ; le statut BDC existant suit (stock projeté, ETA inchangés).
// Validation (phase 1 → 2) et archivage (6 → 7) sont des actions explicites.
// ============================================================

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const cache = require('../cache');
const stockDb = require('./db');
const drive = require('./drive');

const DOC_TYPES = {
  proforma: { label: 'Proforma / facture finale fournisseur' },
  avis_virement_acompte: { label: 'Avis de virement — acompte' },
  packing_list: { label: 'Packing list fournisseur' },
  modele_pl_invoice: { label: 'Modèle packing list + invoice (transitaire)' },
  devis_transitaire: { label: 'Devis transitaire validé' },
  avis_virement_complement: { label: 'Avis de virement — complément' },
  carton_marks: { label: 'Carton marks' },
  photo_carton_marks: { label: 'Photo des carton marks' },
  confirmation_reception: { label: 'Confirmation de réception (entrepôt)' },
  facture_transitaire: { label: 'Facture finale transitaire' },
  facture_stock: { label: 'Facture stock (VS) / distributeur (ELVETIS)' },
  ima: { label: 'IMA (déclaration douane)' },
};

const PHASES = [
  { code: 'validation', label: 'Validation', statut: 'brouillon', taches: [
    { code: 'prix_verifies', label: 'Prix vérifiés avec le référentiel', type: 'action', aide: 'comparatif_prix' },
  ] },
  { code: 'acompte', label: 'Acompte payé', statut: 'confirme', taches: [
    { code: 'proforma', label: 'Proforma stockée', type: 'doc', doc: 'proforma' },
    { code: 'avis_acompte', label: 'Avis de virement de l\'acompte stocké', type: 'doc', doc: 'avis_virement_acompte', champs: ['acompte_montant', 'acompte_date'] },
    { code: 'cmd_distributeur', label: 'Commande distributeur saisie (si applicable)', type: 'action', na_default: b => !b.commande_distributeur_id, auto: b => !!b.commande_distributeur_id, aide: 'commande_distributeur' },
  ] },
  { code: 'production', label: 'Production terminée', statut: 'confirme', taches: [
    { code: 'packing_list', label: 'Packing list fournisseur reçue et stockée', type: 'doc', doc: 'packing_list' },
    { code: 'modele_pl_invoice', label: 'Modèle packing list + invoice pour le transitaire', type: 'doc', doc: 'modele_pl_invoice', aide: 'generer_pl_invoice' },
    { code: 'envoye_transitaire', label: 'Envoyé au transitaire pour devis', type: 'action', aide: 'mail_transitaire', date: 'date_demande_devis' },
  ] },
  { code: 'devis_transit', label: 'Devis transitaire validé', statut: 'confirme', taches: [
    { code: 'devis_transitaire', label: 'Devis transitaire validé stocké', type: 'doc', doc: 'devis_transitaire' },
    { code: 'numero_reception_vs', label: 'Mail copie Arnaud (VS) → numéro de réception obtenu', type: 'saisie', champs: ['numero_reception_vs'], aide: 'mail_arnaud' },
    { code: 'avis_complement', label: 'Complément payé au fournisseur — avis de virement stocké', type: 'doc', doc: 'avis_virement_complement', champs: ['complement_montant', 'complement_date'] },
    { code: 'contacts_transitaire', label: 'Personnes en charge chez le transitaire enregistrées', type: 'saisie', contacts: 'transitaire' },
    { code: 'carton_marks', label: 'Carton marks générés et envoyés au fournisseur', type: 'doc', doc: 'carton_marks', aide: 'carton_marks' },
    { code: 'photo_carton_marks', label: 'Photo des carton marks validée', type: 'action', doc_optionnel: 'photo_carton_marks' },
  ] },
  { code: 'transit', label: 'En transit', statut: 'expedie', taches: [
    { code: 'infos_transport', label: 'Infos de livraison saisies (mode, date théorique de réception)', type: 'saisie', champs: ['mode_transport', 'date_eta'] },
    // L'événement physique qui clôt le transit ; auto-coché par la saisie de réception existante.
    { code: 'arrivee', label: 'Marchandise arrivée (réception physique)', type: 'action', auto: b => !!b.date_reception_reelle, aide: 'receptionner' },
  ] },
  { code: 'reception', label: 'Marchandise reçue', statut: 'receptionne', taches: [
    { code: 'reception_vs', label: 'Réception et quantités confirmées — VS', type: 'action', doc_optionnel: 'confirmation_reception' },
    { code: 'reception_elvetis', label: 'Réception et quantités confirmées — ELVETIS', type: 'action', na_default: b => !b.commande_distributeur_id, doc_optionnel: 'confirmation_reception' },
    { code: 'quantites_recues', label: 'Quantités reçues saisies sur le BDC', type: 'action', auto: b => !!b.date_reception_reelle, aide: 'receptionner' },
    { code: 'facture_transitaire', label: 'Facture transitaire stockée', type: 'doc', doc: 'facture_transitaire' },
    { code: 'solde_fournisseur', label: 'Ajustement final fournisseur mis en paiement (si écart)', type: 'action', na_default: () => true },
    { code: 'facture_stock', label: 'Facture stock (VS) ou distributeur (ELVETIS) créée et stockée', type: 'doc', doc: 'facture_stock' },
    { code: 'ima', label: 'IMA (déclaration douane) stockée', type: 'doc', doc: 'ima' },
  ] },
  { code: 'archive', label: 'Archivée', statut: 'archive', taches: [] },
];
const PHASE_INDEX = Object.fromEntries(PHASES.map((p, i) => [p.code, i]));
const STATUT_TO_PHASE = { brouillon: 'validation', envoye: 'acompte', confirme: 'acompte', expedie: 'transit', receptionne: 'reception', archive: 'archive' };

const SLA_DEFAULTS = {
  suivi_sla_devis_transitaire_j: 5,
  suivi_sla_photo_carton_marks_j: 3,
  suivi_alerte_complement_j: 7,
  suivi_sla_inactivite_j: 10,
  suivi_ecart_prix_pct: 5,
};
const INFO_FIELDS = ['mode_transport', 'transport_infos', 'etd', 'date_eta', 'numero_reception_vs', 'commande_distributeur_id',
  'acompte_montant', 'acompte_date', 'complement_montant', 'complement_date', 'complement_echeance', 'date_demande_devis', 'drive_url', 'notes'];
const DATE_FIELDS = new Set(['etd', 'date_eta', 'acompte_date', 'complement_date', 'complement_echeance', 'date_demande_devis']);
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

  st = {
    bdc: db.prepare(`SELECT * FROM stock_bdc WHERE id = ?`),
    allBdc: db.prepare(`SELECT * FROM stock_bdc WHERE statut != 'annule' ORDER BY created_at DESC`),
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

// Aligne la phase stockée avec le statut (ex. réception saisie par l'écran
// existant → phase "reception") et initialise les BDC antérieurs au suivi.
function syncPhase(bdc) {
  const implied = STATUT_TO_PHASE[bdc.statut] || 'validation';
  const cur = bdc.phase && PHASE_INDEX[bdc.phase] !== undefined ? bdc.phase : null;
  if (!cur || PHASE_INDEX[implied] > PHASE_INDEX[cur]) {
    updateBdc(bdc.id, { phase: implied, phase_since: now() });
    if (cur) journal(bdc.id, 'phase', `Phase « ${PHASES[PHASE_INDEX[implied]].label} » (statut ${bdc.statut})`);
    bdc.phase = implied; bdc.phase_since = now();
  }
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

function tacheEffective(bdc, t, rows, docsByType, contacts) {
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
function verifierPrix(bdc) {
  const seuil = sla('suivi_ecart_prix_pct');
  const lignes = stockDb.getBdcLignes(bdc.id).map(l => {
    const ref = stockDb.getReferentielSku(l.sku) || {};
    const refPrix = ref.pa_vs || ref.pa_dernier || null;
    const ecart = refPrix && l.pa_unitaire != null ? (l.pa_unitaire - refPrix) / refPrix * 100 : null;
    return { ...l, nom_court: ref.nom_court || null, prix_reference: refPrix, source_prix: ref.pa_vs ? 'pa_vs' : (ref.pa_dernier ? 'pa_dernier' : null), ecart_pct: ecart != null ? Number(ecart.toFixed(1)) : null, alerte: ecart != null && Math.abs(ecart) > seuil };
  });
  return { seuil_pct: seuil, lignes, nb_alertes: lignes.filter(l => l.alerte).length, nb_sans_reference: lignes.filter(l => l.prix_reference == null).length };
}

function computeBloquants(bdc, phases, docsByType, lastActivityTs) {
  const b = [];
  const cur = bdc.phase;
  const idx = PHASE_INDEX[cur];
  const tache = (phaseCode, code) => (phases.find(p => p.code === phaseCode) || { taches: [] }).taches.find(t => t.code === code);
  if (idx >= PHASE_INDEX.production && idx <= PHASE_INDEX.devis_transit && bdc.date_demande_devis && !(docsByType.devis_transitaire || []).length) {
    const d = daysSince(bdc.date_demande_devis);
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
  if (cur === 'transit' && bdc.date_eta && !bdc.date_reception_reelle && bdc.date_eta < now() - DAY) {
    const d = daysSince(bdc.date_eta);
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
  const rows = Object.fromEntries(st.taches.all(id).map(r => [r.code, r]));
  const documents = st.docs.all(id);
  const docsByType = {};
  documents.forEach(d => { (docsByType[d.type] = docsByType[d.type] || []).push(d); });
  const contacts = st.contacts.all(id);
  const curIdx = PHASE_INDEX[bdc.phase];
  const phases = PHASES.map((p, i) => ({
    code: p.code, label: p.label,
    etat: i < curIdx ? 'done' : (i === curIdx ? 'current' : 'todo'),
    taches: p.taches.map(t => ({
      code: t.code, label: t.label, type: t.type, doc: t.doc || null, doc_optionnel: t.doc_optionnel || null, champs: t.champs || null, aide: t.aide || null, date_champ: t.date || null,
      ...tacheEffective(bdc, t, rows, docsByType, contacts),
    })),
  }));
  const phaseCur = phases[curIdx];
  const prochaine = phaseCur.taches.find(t => t.statut === 'todo') || null;
  let prochaine_action = null;
  if (bdc.phase === 'validation') prochaine_action = prochaine ? { phase: 'validation', ...prochaine } : { phase: 'validation', code: 'valider', label: 'Valider la commande (acompte payé) → référence + phase 2', type: 'action', aide: 'valider' };
  else if (bdc.phase === 'reception' && !prochaine) prochaine_action = { phase: 'reception', code: 'archiver', label: 'Archiver la commande', type: 'action', aide: 'archiver' };
  else if (bdc.phase === 'archive') prochaine_action = null;
  else prochaine_action = prochaine ? { phase: bdc.phase, ...prochaine } : null;
  const la = st.lastActivity.get(id);
  const bloquants = computeBloquants(bdc, phases, docsByType, la && la.ts ? la.ts : bdc.phase_since);
  const total = phases.reduce((s, p) => s + p.taches.length, 0);
  const done = phases.reduce((s, p) => s + p.taches.filter(t => t.statut !== 'todo').length, 0);
  const prix = verifierPrix(bdc);
  return {
    bdc: { ...bdc, fournisseur_nom: fournisseur ? fournisseur.nom : null, fournisseur_code: fournisseurCode(fournisseur) },
    fournisseur,
    phase: bdc.phase, phase_label: phaseCur.label, jours_dans_phase: daysSince(bdc.phase_since),
    phases, prochaine_action, bloquants,
    progression: { done, total, pct: total ? Math.round(done / total * 100) : 0 },
    documents: documents.map(d => ({ ...d, type_label: (DOC_TYPES[d.type] || {}).label || d.type })),
    doc_types: Object.entries(DOC_TYPES).map(([type, v]) => ({ type, label: v.label, nb: (docsByType[type] || []).length })),
    contacts,
    journal: st.journal.all(id, journalLimit).map(j => ({ ...j, meta: j.meta ? JSON.parse(j.meta) : null })),
    prix,
    dates: { validation: toDay(bdc.date_validation), demande_devis: toDay(bdc.date_demande_devis), etd: toDay(bdc.etd), eta: toDay(bdc.date_eta), reception: toDay(bdc.date_reception_reelle), complement_echeance: toDay(bdc.complement_echeance), archive: toDay(bdc.archived_at) },
    drive: {
      connected: drive.isConnected(), folder_url: bdc.drive_url || null, folder_id: bdc.drive_folder_id || null,
      pending: documents.filter(d => !d.drive_file_id && !d.drive_error).length, errors: documents.filter(d => !d.drive_file_id && d.drive_error).length,
      synced: documents.filter(d => d.drive_file_id).length, folder_name: bdc.reference ? drive.folderNameFor(bdc) : null,
      reason: !drive.isConfigured() ? 'Google Drive non configuré' : !drive.isConnected() ? 'Google Drive non connecté (Stock › Paramètres)' : !bdc.reference ? 'commande non validée : le dossier Drive est créé à la validation' : null,
    },
  };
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
      statut: bdc.statut, phase: bdc.phase, phase_label: s.phase_label, phase_index: PHASE_INDEX[bdc.phase], jours_dans_phase: s.jours_dans_phase,
      prochaine_action: s.prochaine_action ? s.prochaine_action.label : null, prochaine_action_code: s.prochaine_action ? s.prochaine_action.code : null,
      bloquants: s.bloquants, severite: sev, progression: s.progression,
      montant_total: bdc.montant_total, devise: bdc.devise, eta: s.dates.eta, complement_echeance: s.dates.complement_echeance,
      nb_documents: s.documents.length, prix_alertes: s.prix.nb_alertes, has_notes: !!(bdc.notes && bdc.notes.trim()),
    });
  }
  rows.sort((a, b) => b.severite - a.severite || (b.jours_dans_phase || 0) - (a.jours_dans_phase || 0));
  return rows;
}

// Bloc cockpit : commandes en cours + alertes au format des alertes cockpit.
function cockpitBlock() {
  const rows = listSuivi().filter(r => r.phase !== 'validation' || r.statut !== 'brouillon' ? true : false);
  const alerts = [];
  for (const r of rows) {
    for (const b of r.bloquants) alerts.push({ level: b.level, title: `${r.reference || r.numero} (${r.fournisseur_nom || '?'}) : ${b.message}`, detail: `Phase ${r.phase_label} · ${r.prochaine_action || 'rien à faire'}`, action: 'Commande', href: `/stock.html#bdc/${r.id}` });
  }
  const prochaines = [];
  for (const r of rows) {
    if (r.complement_echeance && !r.bloquants.some(b => b.code === 'complement')) prochaines.push({ date: r.complement_echeance, label: `Complément ${r.reference || r.numero}` });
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
    const patch = { phase: next.code, phase_since: now() };
    updateBdc(id, patch);
    if (s.bdc.statut !== next.statut) stockDb.updateBdcMeta(id, { statut: next.statut });
    journal(id, 'phase', `Phase « ${next.label} » atteinte`, { from: cur.code, to: next.code });
  }
}

function setTache(id, code, statut, note) {
  if (!['todo', 'done', 'na'].includes(statut)) throw new Error(`statut tâche invalide: ${statut}`);
  const def = PHASES.flatMap(p => p.taches).find(t => t.code === code);
  if (!def) throw new Error(`tâche inconnue: ${code}`);
  const bdc = loadBdc(id);
  st.setTache.run(id, code, statut, statut === 'done' ? now() : null, note || null);
  if (def.date && statut === 'done' && !bdc[def.date]) updateBdc(id, { [def.date]: now() });
  journal(id, 'tache', `${def.label} → ${statut === 'done' ? 'fait' : statut === 'na' ? 'non applicable' : 'à faire'}${note ? ' — ' + note : ''}`, { code, statut });
  avancerSiComplete(id);
  return getSuivi(id);
}

function addDocument(id, { type, nom, mime, buffer }) {
  if (!DOC_TYPES[type]) throw new Error(`type de document inconnu: ${type}`);
  if (!buffer || !buffer.length) throw new Error('fichier vide');
  if (buffer.length > MAX_DOC_BYTES) throw new Error('fichier > 20 Mo');
  if (mime && !ALLOWED_MIME.test(mime)) throw new Error(`type de fichier refusé: ${mime}`);
  loadBdc(id);
  const safe = String(nom || 'document').replace(/[^A-Za-z0-9._-]+/g, '_').slice(0, 120);
  const dir = path.join(docsDir, String(id));
  fs.mkdirSync(dir, { recursive: true });
  const file = `${now()}-${crypto.randomBytes(4).toString('hex')}-${safe}`;
  fs.writeFileSync(path.join(dir, file), buffer);
  const r = st.insDoc.run(id, type, nom || safe, mime || null, buffer.length, path.join(String(id), file), now());
  journal(id, 'document', `Document déposé : ${DOC_TYPES[type].label} (${nom || safe})`, { doc_id: r.lastInsertRowid, type });
  avancerSiComplete(id);
  drive.syncBdcSoon(id); // pousse le fichier dans le dossier Drive (si connecté et commande validée)
  return getSuivi(id);
}
function getDocumentFile(id, docId) {
  const d = st.doc.get(docId, id);
  if (!d) return null;
  return { ...d, abspath: path.join(docsDir, d.chemin) };
}
function deleteDocument(id, docId) {
  const d = st.doc.get(docId, id);
  if (!d) throw new Error('document introuvable');
  st.delDoc.run(docId, id);
  try { fs.unlinkSync(path.join(docsDir, d.chemin)); } catch { /* déjà absent */ }
  if (d.drive_file_id) drive.trashFileSoon(d.drive_file_id);
  journal(id, 'document', `Document supprimé : ${(DOC_TYPES[d.type] || {}).label || d.type} (${d.nom})`, { doc_id: docId, type: d.type });
  return getSuivi(id);
}

function setInfos(id, patch) {
  const bdc = loadBdc(id);
  const upd = {};
  const changes = [];
  for (const k of INFO_FIELDS) {
    if (!(k in patch)) continue;
    let v = patch[k];
    if (DATE_FIELDS.has(k)) v = toMs(v);
    else if (k === 'mode_transport' && v != null && v !== '' && !['avion', 'mer'].includes(v)) throw new Error('mode_transport : avion ou mer');
    else if (['acompte_montant', 'complement_montant'].includes(k)) v = v === '' || v == null ? null : Number(v);
    else if (k === 'commande_distributeur_id') v = v === '' || v == null ? null : Number(v);
    else v = v === '' ? null : v;
    if (bdc[k] !== v) { upd[k] = v; if (k !== 'notes') changes.push(`${k}=${DATE_FIELDS.has(k) ? toDay(v) : v}`); }
  }
  if (Object.keys(upd).length) {
    updateBdc(id, upd);
    if ('date_eta' in upd) stockDb.updateBdcMeta(id, { date_eta: upd.date_eta }); // garde la cohérence avec l'ETA utilisée par le moteur
    // Les notes (texte libre, sauvegarde automatique) ne sont pas journalisées.
    if (changes.length) { const { notes, ...meta } = upd; journal(id, 'infos', `Infos mises à jour : ${changes.join(', ')}`, meta); }
    avancerSiComplete(id);
  }
  return getSuivi(id);
}

function setContacts(id, contacts) {
  loadBdc(id);
  if (!Array.isArray(contacts)) throw new Error('contacts : tableau attendu');
  const tx = db.transaction(() => {
    st.delContacts.run(id);
    for (const c of contacts) {
      if (!c || !['transitaire', 'fournisseur', 'entrepot'].includes(c.role)) throw new Error('role contact : transitaire | fournisseur | entrepot');
      if (!c.nom && !c.email) continue;
      st.insContact.run(id, c.role, c.nom || null, c.email || null, c.tel || null);
    }
  });
  tx();
  journal(id, 'contacts', `Contacts mis à jour (${contacts.length})`);
  avancerSiComplete(id);
  return getSuivi(id);
}

function valider(id, { force = false } = {}) {
  const s = getSuivi(id, { journalLimit: 1 });
  if (s.phase !== 'validation') throw new Error('commande déjà validée');
  const prix = s.phases[0].taches.find(t => t.code === 'prix_verifies');
  if (!force && prix.statut === 'todo') throw new Error('vérifie les prix avant de valider (ou force:true)');
  if (!stockDb.getBdcLignes(id).length) throw new Error('aucune ligne sur la commande');
  const reference = s.bdc.reference || genererReference(s.bdc);
  updateBdc(id, { reference, date_validation: now(), phase: 'acompte', phase_since: now() });
  stockDb.updateBdcMeta(id, { statut: 'confirme' });
  journal(id, 'validation', `Commande validée — référence ${reference}`, { reference, force });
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

module.exports = {
  init, PHASES, DOC_TYPES, SLA_DEFAULTS, INFO_FIELDS,
  getSuivi, listSuivi, cockpitBlock, verifierPrix,
  setTache, addDocument, getDocumentFile, deleteDocument, setInfos, setContacts, valider, archiver,
  fournisseurCode, genererReference,
};
