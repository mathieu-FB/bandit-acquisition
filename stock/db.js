// ============================================================
// STOCK MODULE — SQLite schema, statements, and typed API.
// Shares the main bandit-cache.db connection via cache.getDb().
// Must be initialised AFTER cache.init(). See init() below.
// ============================================================

const cache = require('../cache');

let db = null;
let stmts = null;

// ------------------------------------------------------------
// Schema — 10 tables, all prefixed `stock_` for isolation.
// ------------------------------------------------------------
const SCHEMA = `
CREATE TABLE IF NOT EXISTS stock_fournisseurs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  nom TEXT NOT NULL UNIQUE,
  email TEXT,
  adresse TEXT,
  contact TEXT,
  devise TEXT DEFAULT 'EUR',
  incoterm TEXT DEFAULT 'EXW',
  conditions_paiement TEXT,
  notes TEXT,
  actif INTEGER DEFAULT 1,
  created_at INTEGER,
  updated_at INTEGER
);

CREATE TABLE IF NOT EXISTS stock_referentiel_sku (
  sku TEXT PRIMARY KEY,
  categorie TEXT,
  famille TEXT,
  animal TEXT,
  cip TEXT,
  ean_13 TEXT,
  ean_12 TEXT,
  nom_court TEXT,
  nom_long TEXT,
  nom_en TEXT,
  motif TEXT,
  taille TEXT,
  url_produit TEXT,
  pa_dernier REAL,
  pa_vs REAL,
  pvc_ttc REAL,
  pays_fabrication TEXT,
  hs_code_10 TEXT,
  hs_code_6 TEXT,
  poids_brut REAL,
  poids_net REAL,
  longueur REAL,
  largeur REAL,
  hauteur REAL,
  fournisseur_defaut_id INTEGER,
  moq INTEGER DEFAULT 1,
  colisage INTEGER DEFAULT 1,
  lead_time_jours INTEGER,
  couverture_visee_jours INTEGER,
  couverture_visee_source TEXT,
  actif INTEGER DEFAULT 1,
  shopify_product_id TEXT,
  shopify_variant_id TEXT,
  shopify_inventory_item_id TEXT,
  shopify_variant_title TEXT,
  image_url TEXT,
  matrice_bg_ref INTEGER,
  matrice_bh_ref REAL,
  seeded_at INTEGER,
  updated_at INTEGER,
  FOREIGN KEY (fournisseur_defaut_id) REFERENCES stock_fournisseurs(id)
);
CREATE INDEX IF NOT EXISTS idx_stock_ref_actif ON stock_referentiel_sku(actif);
CREATE INDEX IF NOT EXISTS idx_stock_ref_famille ON stock_referentiel_sku(famille, animal);
CREATE INDEX IF NOT EXISTS idx_stock_ref_fournisseur ON stock_referentiel_sku(fournisseur_defaut_id);
CREATE INDEX IF NOT EXISTS idx_stock_ref_variant ON stock_referentiel_sku(shopify_variant_id);
CREATE INDEX IF NOT EXISTS idx_stock_ref_inventory_item ON stock_referentiel_sku(shopify_inventory_item_id);

-- shopify_tag_filter permet d'avoir plusieurs entrées pour une même
-- (famille, animal) selon un tag Shopify. Ex : (Colliers, Chien, 'essentielle')
-- pour distinguer les colliers essentielle (B2B tendance forte) du reste.
-- Empty string '' = param par défaut, s'applique aux SKU n'ayant aucun tag
-- override plus spécifique. Le moteur cherche d'abord un match tag exact.
CREATE TABLE IF NOT EXISTS stock_parametres_famille (
  famille TEXT NOT NULL,
  animal TEXT NOT NULL,
  shopify_tag_filter TEXT NOT NULL DEFAULT '',
  couverture_visee_jours INTEGER DEFAULT 90,
  coeff_securite REAL DEFAULT 1.1,
  coeff_saisonnalite_json TEXT,
  coeff_tendance REAL DEFAULT 1.0,
  moq INTEGER,
  colisage INTEGER,
  updated_at INTEGER,
  PRIMARY KEY (famille, animal, shopify_tag_filter)
);

CREATE TABLE IF NOT EXISTS stock_previsions_mensuelles (
  sku TEXT NOT NULL,
  annee INTEGER NOT NULL,
  mois INTEGER NOT NULL,
  ventes_reelles INTEGER DEFAULT 0,
  is_estimated INTEGER DEFAULT 0,
  updated_at INTEGER,
  PRIMARY KEY (sku, annee, mois)
);
CREATE INDEX IF NOT EXISTS idx_stock_prev_sku ON stock_previsions_mensuelles(sku);

CREATE TABLE IF NOT EXISTS stock_actuel (
  sku TEXT PRIMARY KEY,
  stock_dispo INTEGER DEFAULT 0,
  location_id TEXT,
  source TEXT,
  updated_at INTEGER
);

CREATE TABLE IF NOT EXISTS stock_bdc (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  numero TEXT UNIQUE NOT NULL,
  nom TEXT,
  fournisseur_id INTEGER NOT NULL,
  date_creation INTEGER NOT NULL,
  date_envoi INTEGER,
  date_eta INTEGER,
  date_reception_prevue INTEGER,
  date_reception_reelle INTEGER,
  statut TEXT DEFAULT 'brouillon',
  montant_total REAL,
  devise TEXT DEFAULT 'EUR',
  notes TEXT,
  created_at INTEGER,
  updated_at INTEGER,
  FOREIGN KEY (fournisseur_id) REFERENCES stock_fournisseurs(id)
);
CREATE INDEX IF NOT EXISTS idx_stock_bdc_statut ON stock_bdc(statut);
CREATE INDEX IF NOT EXISTS idx_stock_bdc_fournisseur ON stock_bdc(fournisseur_id);
CREATE INDEX IF NOT EXISTS idx_stock_bdc_eta ON stock_bdc(date_eta);

CREATE TABLE IF NOT EXISTS stock_bdc_lignes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  bdc_id INTEGER NOT NULL,
  sku TEXT NOT NULL,
  qte_commandee INTEGER NOT NULL,
  qte_recue INTEGER DEFAULT 0,
  pa_unitaire REAL,
  devise TEXT DEFAULT 'EUR',
  FOREIGN KEY (bdc_id) REFERENCES stock_bdc(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_stock_bdc_lignes_bdc ON stock_bdc_lignes(bdc_id);
CREATE INDEX IF NOT EXISTS idx_stock_bdc_lignes_sku ON stock_bdc_lignes(sku);

-- Commandes distributeur = commandes que Bandit REÇOIT de ses distributeurs B2B
-- (ex: ELVETIS, Zooplus, etc). Ces qtés SORTENT du stock à la date_livraison_prevue
-- → augmentent les besoins en stock (contraire des BDC fournisseur qui les réduisent).
CREATE TABLE IF NOT EXISTS stock_commandes_distributeur (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  numero_interne TEXT UNIQUE,
  distributeur_nom TEXT NOT NULL,
  numero_externe TEXT,
  date_creation INTEGER,
  date_reception_commande INTEGER,
  date_livraison_prevue INTEGER,
  date_livraison_reelle INTEGER,
  statut TEXT DEFAULT 'a_livrer',
  notes TEXT,
  montant_total REAL DEFAULT 0,
  updated_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_stock_cd_statut ON stock_commandes_distributeur(statut);
CREATE INDEX IF NOT EXISTS idx_stock_cd_livraison ON stock_commandes_distributeur(date_livraison_prevue);
CREATE INDEX IF NOT EXISTS idx_stock_cd_distributeur ON stock_commandes_distributeur(distributeur_nom);

CREATE TABLE IF NOT EXISTS stock_commandes_distributeur_lignes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  commande_id INTEGER NOT NULL,
  sku TEXT NOT NULL,
  qte_commandee INTEGER NOT NULL,
  qte_livree INTEGER DEFAULT 0,
  pv_unitaire REAL,
  devise TEXT DEFAULT 'EUR',
  FOREIGN KEY (commande_id) REFERENCES stock_commandes_distributeur(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_stock_cd_lignes_cmd ON stock_commandes_distributeur_lignes(commande_id);
CREATE INDEX IF NOT EXISTS idx_stock_cd_lignes_sku ON stock_commandes_distributeur_lignes(sku);

CREATE TABLE IF NOT EXISTS stock_alertes_etat (
  sku TEXT PRIMARY KEY,
  niveau TEXT,
  niveau_precedent TEXT,
  date_rupture_estimee INTEGER,
  proposition_qte INTEGER,
  proposition_montant REAL,
  message TEXT,
  updated_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_stock_alertes_niveau ON stock_alertes_etat(niveau);

CREATE TABLE IF NOT EXISTS stock_parametres_globaux (
  key TEXT PRIMARY KEY,
  value TEXT,
  updated_at INTEGER
);

CREATE TABLE IF NOT EXISTS stock_sync_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL,
  status TEXT NOT NULL,
  message TEXT,
  duration_ms INTEGER,
  started_at INTEGER NOT NULL,
  finished_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_stock_sync_log_started ON stock_sync_log(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_stock_sync_log_type ON stock_sync_log(type, started_at DESC);

-- Cache persistant des commandes Shopify (source de vérité pour les prévisions).
-- Peuplé par sync incrémental (updated_at_min = watermark - 7j) et full sync (créé_at range).
-- excluded=1 → la commande ne compte pas dans les moyennes/tendances du forecast (ex: implantation B2B).
-- excluded_manual: null = pas d'override, 1 = force exclusion, 0 = force inclusion malgré tag.
CREATE TABLE IF NOT EXISTS stock_shopify_orders (
  shopify_order_id TEXT PRIMARY KEY,
  order_name TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER,
  source_name TEXT,
  financial_status TEXT,
  tags TEXT,
  excluded INTEGER DEFAULT 0,
  exclusion_motif TEXT,
  exclusion_source TEXT,
  excluded_manual INTEGER,
  synced_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_stock_orders_created ON stock_shopify_orders(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_stock_orders_excluded ON stock_shopify_orders(excluded);

CREATE TABLE IF NOT EXISTS stock_shopify_order_lines (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  shopify_order_id TEXT NOT NULL,
  line_item_id TEXT NOT NULL,
  sku TEXT NOT NULL,
  gross_qty INTEGER DEFAULT 0,
  refunded_qty INTEGER DEFAULT 0,
  UNIQUE(shopify_order_id, line_item_id),
  FOREIGN KEY (shopify_order_id) REFERENCES stock_shopify_orders(shopify_order_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_stock_order_lines_sku ON stock_shopify_order_lines(sku);
CREATE INDEX IF NOT EXISTS idx_stock_order_lines_order ON stock_shopify_order_lines(shopify_order_id);

-- Watermark par type de sync pour permettre le mode incrémental (fetch depuis last_incremental_at - safety window).
CREATE TABLE IF NOT EXISTS stock_sync_watermark (
  sync_type TEXT PRIMARY KEY,
  last_incremental_at INTEGER,
  last_full_sync_at INTEGER,
  updated_at INTEGER
);
`;

// ------------------------------------------------------------
// Lifecycle
// ------------------------------------------------------------
function init() {
  db = cache.getDb();
  db.exec(SCHEMA);
  // Additive migrations pour DB existantes créées avant l'ajout des colonnes.
  // SQLite ne supporte pas ADD COLUMN IF NOT EXISTS → on wrappe dans un try/catch.
  const safeAlter = (sql) => { try { db.exec(sql); } catch (e) { /* column exists */ } };
  safeAlter(`ALTER TABLE stock_parametres_famille ADD COLUMN moq INTEGER`);
  safeAlter(`ALTER TABLE stock_parametres_famille ADD COLUMN colisage INTEGER`);
  // bis_disabled : SKU tagué "disable_BIS" dans Shopify (édition limitée non reproduite).
  // Écrasé par sync-shopify?type=variants ; le moteur exclut ces SKU du calcul.
  safeAlter(`ALTER TABLE stock_referentiel_sku ADD COLUMN bis_disabled INTEGER DEFAULT 0`);
  safeAlter(`ALTER TABLE stock_referentiel_sku ADD COLUMN shopify_tags TEXT`);
  // Données carton (packing list transitaire, carton marks) : saisies via les overrides du référentiel.
  safeAlter(`ALTER TABLE stock_referentiel_sku ADD COLUMN carton_poids_brut REAL`);
  safeAlter(`ALTER TABLE stock_referentiel_sku ADD COLUMN carton_longueur REAL`);
  safeAlter(`ALTER TABLE stock_referentiel_sku ADD COLUMN carton_largeur REAL`);
  safeAlter(`ALTER TABLE stock_referentiel_sku ADD COLUMN carton_hauteur REAL`);
  // Override par ligne BDC : date ETA spécifique + qté que le fournisseur ne livrera pas.
  // Permet de gérer les cas où le fournisseur annonce une livraison partielle ou décalée
  // pour certains SKU sans toucher aux autres lignes du même BDC.
  safeAlter(`ALTER TABLE stock_bdc_lignes ADD COLUMN date_eta_ligne INTEGER`);
  safeAlter(`ALTER TABLE stock_bdc_lignes ADD COLUMN qte_annulee_fournisseur INTEGER DEFAULT 0`);
  // BDC nom : label libre saisi par l'utilisateur (distinct du numero auto).
  // Utile pour retrouver la commande dans l'historique ("Réappro Colliers essentielle Aug 2026").
  safeAlter(`ALTER TABLE stock_bdc ADD COLUMN nom TEXT`);
  // type_commande : 'stock' (entre en stock VS) ou 'distributeur' (drop-ship, ne touche pas le stock VS).
  // Déclaré ici car la requête selectBdcLignesForSku le lit (préparée avant l'init du suivi).
  safeAlter(`ALTER TABLE stock_bdc ADD COLUMN type_commande TEXT`);
  // Migration stock_parametres_famille : ajout shopify_tag_filter dans la PK.
  // SQLite ne permet pas ALTER TABLE pour changer la PK → recréation avec copie.
  // Détecte l'absence de la colonne pour n'exécuter qu'une fois.
  const hasTagCol = db.prepare(`SELECT 1 AS ok FROM pragma_table_info('stock_parametres_famille') WHERE name = 'shopify_tag_filter'`).get();
  if (!hasTagCol) {
    console.log('[Stock] Migration: stock_parametres_famille → ajout shopify_tag_filter dans la PK.');
    db.exec(`
      BEGIN;
      CREATE TABLE stock_parametres_famille_v2 (
        famille TEXT NOT NULL,
        animal TEXT NOT NULL,
        shopify_tag_filter TEXT NOT NULL DEFAULT '',
        couverture_visee_jours INTEGER DEFAULT 90,
        coeff_securite REAL DEFAULT 1.1,
        coeff_saisonnalite_json TEXT,
        coeff_tendance REAL DEFAULT 1.0,
        moq INTEGER,
        colisage INTEGER,
        updated_at INTEGER,
        PRIMARY KEY (famille, animal, shopify_tag_filter)
      );
      INSERT INTO stock_parametres_famille_v2
        (famille, animal, shopify_tag_filter, couverture_visee_jours, coeff_securite, coeff_saisonnalite_json, coeff_tendance, moq, colisage, updated_at)
        SELECT famille, animal, '', couverture_visee_jours, coeff_securite, coeff_saisonnalite_json, coeff_tendance, moq, colisage, updated_at
          FROM stock_parametres_famille;
      DROP TABLE stock_parametres_famille;
      ALTER TABLE stock_parametres_famille_v2 RENAME TO stock_parametres_famille;
      COMMIT;
    `);
  }
  prepareStatements();
  seedDefaults();
  // Cleanup des jobs "running" fantômes laissés par un redémarrage / crash du process.
  // Marque comme "crashed" tous ceux started_at > 15 minutes sans finished_at.
  const cutoff = Date.now() - 15 * 60 * 1000;
  const crashedInfo = db.prepare(`
    UPDATE stock_sync_log
       SET status = 'crashed',
           message = 'Marqué crashed au démarrage : job started_at > 15 min sans finished_at (probable redémarrage serveur pendant le sync)',
           finished_at = ?,
           duration_ms = ? - started_at
     WHERE status = 'running' AND started_at < ?
  `).run(Date.now(), Date.now(), cutoff);
  if (crashedInfo.changes > 0) {
    console.warn(`[Stock] Cleanup: ${crashedInfo.changes} sync log(s) marqués crashed (running fantômes après restart).`);
  }
  console.log('[Stock] Schema initialised (10 tables).');
}

function seedDefaults() {
  const now = Date.now();
  const defaults = [
    ['adresse_livraison_nom', 'VETO SANTE (Pour French Bandit)'],
    ['adresse_livraison_ligne1', '13 Rue Pierre Boulanger'],
    ['adresse_livraison_cp', '63370'],
    ['adresse_livraison_ville', 'LEMPDES'],
    ['adresse_livraison_pays', 'France'],
    ['contact_livraison_nom', 'Cédric SECRÉTIN'],
    ['contact_livraison_tel', '+33 6 80 99 29 74'],
    ['shopify_location_id', '82726682960'],
    ['alerte_email_destinataire', 'mathieu@french-bandit.com'],
    ['bdc_prefixe_numero', 'BDC'],
  ];
  const tx = db.transaction((rows) => {
    rows.forEach(([k, v]) => {
      stmts.upsertParametreGlobalIfAbsent.run(k, v, now);
    });
  });
  tx(defaults);

  // Seed familles avec couvertures visées + coeff sécurité par défaut.
  // On utilise INSERT OR IGNORE via l'upsert (avec la clé (famille, animal))
  // pour ne pas écraser des overrides existants.
  const familles = [
    // Fontaine → produit à forte tendance, couverture 60j pour absorber les pics
    { famille: 'Fontaine', animal: 'Chat', couverture_visee_jours: 60, coeff_securite: 1.15, coeff_tendance: 1.0 },
  ];
  familles.forEach(f => {
    const existing = stmts.selectParametreFamille.get(f.famille, f.animal, '');
    if (existing) return;
    stmts.upsertParametreFamille.run({
      famille: f.famille,
      animal: f.animal,
      shopify_tag_filter: '',
      couverture_visee_jours: f.couverture_visee_jours,
      coeff_securite: f.coeff_securite,
      coeff_saisonnalite_json: null,
      coeff_tendance: f.coeff_tendance,
      moq: null,
      colisage: null,
      now,
    });
  });
}

function prepareStatements() {
  stmts = {
    // ---- fournisseurs ----
    insertFournisseur: db.prepare(`
      INSERT INTO stock_fournisseurs (nom, email, adresse, contact, devise, incoterm, conditions_paiement, notes, actif, created_at, updated_at)
      VALUES (@nom, @email, @adresse, @contact, @devise, @incoterm, @conditions_paiement, @notes, 1, @now, @now)
    `),
    updateFournisseur: db.prepare(`
      UPDATE stock_fournisseurs SET
        email = @email,
        adresse = @adresse,
        contact = @contact,
        devise = @devise,
        incoterm = @incoterm,
        conditions_paiement = @conditions_paiement,
        notes = @notes,
        actif = @actif,
        updated_at = @now
      WHERE id = @id
    `),
    selectFournisseurById: db.prepare(`SELECT * FROM stock_fournisseurs WHERE id = ?`),
    selectFournisseurByNom: db.prepare(`SELECT * FROM stock_fournisseurs WHERE nom = ?`),
    selectAllFournisseurs: db.prepare(`SELECT * FROM stock_fournisseurs ORDER BY nom COLLATE NOCASE`),

    // ---- referentiel_sku ----
    upsertReferentielSku: db.prepare(`
      INSERT INTO stock_referentiel_sku (
        sku, categorie, famille, animal, cip, ean_13, ean_12,
        nom_court, nom_long, nom_en, motif, taille, url_produit,
        pa_dernier, pa_vs, pvc_ttc, pays_fabrication, hs_code_10, hs_code_6,
        poids_brut, poids_net, longueur, largeur, hauteur,
        lead_time_jours, couverture_visee_jours, couverture_visee_source,
        matrice_bg_ref, matrice_bh_ref,
        actif, seeded_at, updated_at
      ) VALUES (
        @sku, @categorie, @famille, @animal, @cip, @ean_13, @ean_12,
        @nom_court, @nom_long, @nom_en, @motif, @taille, @url_produit,
        @pa_dernier, @pa_vs, @pvc_ttc, @pays_fabrication, @hs_code_10, @hs_code_6,
        @poids_brut, @poids_net, @longueur, @largeur, @hauteur,
        @lead_time_jours, @couverture_visee_jours, @couverture_visee_source,
        @matrice_bg_ref, @matrice_bh_ref,
        1, @now, @now
      )
      ON CONFLICT(sku) DO UPDATE SET
        categorie = excluded.categorie,
        famille = excluded.famille,
        animal = excluded.animal,
        cip = excluded.cip,
        ean_13 = excluded.ean_13,
        ean_12 = excluded.ean_12,
        nom_court = excluded.nom_court,
        nom_long = excluded.nom_long,
        nom_en = excluded.nom_en,
        motif = excluded.motif,
        taille = excluded.taille,
        url_produit = excluded.url_produit,
        pa_dernier = excluded.pa_dernier,
        pa_vs = excluded.pa_vs,
        pvc_ttc = excluded.pvc_ttc,
        pays_fabrication = excluded.pays_fabrication,
        hs_code_10 = excluded.hs_code_10,
        hs_code_6 = excluded.hs_code_6,
        poids_brut = excluded.poids_brut,
        poids_net = excluded.poids_net,
        longueur = excluded.longueur,
        largeur = excluded.largeur,
        hauteur = excluded.hauteur,
        lead_time_jours = COALESCE(excluded.lead_time_jours, stock_referentiel_sku.lead_time_jours),
        couverture_visee_jours = COALESCE(excluded.couverture_visee_jours, stock_referentiel_sku.couverture_visee_jours),
        couverture_visee_source = COALESCE(excluded.couverture_visee_source, stock_referentiel_sku.couverture_visee_source),
        matrice_bg_ref = excluded.matrice_bg_ref,
        matrice_bh_ref = excluded.matrice_bh_ref,
        seeded_at = excluded.seeded_at,
        updated_at = excluded.updated_at
    `),
    updateReferentielShopify: db.prepare(`
      UPDATE stock_referentiel_sku SET
        shopify_product_id = @shopify_product_id,
        shopify_variant_id = @shopify_variant_id,
        shopify_inventory_item_id = @shopify_inventory_item_id,
        shopify_variant_title = @shopify_variant_title,
        image_url = COALESCE(@image_url, image_url),
        updated_at = @now
      WHERE sku = @sku
    `),
    updateReferentielOverrides: db.prepare(`
      UPDATE stock_referentiel_sku SET
        fournisseur_defaut_id = @fournisseur_defaut_id,
        moq = @moq,
        colisage = @colisage,
        lead_time_jours = @lead_time_jours,
        couverture_visee_jours = @couverture_visee_jours,
        couverture_visee_source = @couverture_visee_source,
        actif = @actif,
        carton_poids_brut = @carton_poids_brut,
        carton_longueur = @carton_longueur,
        carton_largeur = @carton_largeur,
        carton_hauteur = @carton_hauteur,
        updated_at = @now
      WHERE sku = @sku
    `),
    selectReferentielSku: db.prepare(`SELECT * FROM stock_referentiel_sku WHERE sku = ?`),
    selectAllReferentiel: db.prepare(`SELECT * FROM stock_referentiel_sku ORDER BY famille, animal, sku`),
    selectActifReferentiel: db.prepare(`SELECT * FROM stock_referentiel_sku WHERE actif = 1 AND (bis_disabled IS NULL OR bis_disabled = 0) ORDER BY famille, animal, sku`),
    countReferentiel: db.prepare(`SELECT COUNT(*) AS n FROM stock_referentiel_sku`),
    selectByInventoryItemId: db.prepare(`SELECT * FROM stock_referentiel_sku WHERE shopify_inventory_item_id = ?`),

    // ---- parametres_famille (tri-clé : famille, animal, shopify_tag_filter) ----
    // shopify_tag_filter = '' → applique à tous les SKU de la (famille, animal).
    // Sinon match tag exact (lowercase) sur shopify_tags du SKU.
    upsertParametreFamille: db.prepare(`
      INSERT INTO stock_parametres_famille (famille, animal, shopify_tag_filter, couverture_visee_jours, coeff_securite, coeff_saisonnalite_json, coeff_tendance, moq, colisage, updated_at)
      VALUES (@famille, @animal, @shopify_tag_filter, @couverture_visee_jours, @coeff_securite, @coeff_saisonnalite_json, @coeff_tendance, @moq, @colisage, @now)
      ON CONFLICT(famille, animal, shopify_tag_filter) DO UPDATE SET
        couverture_visee_jours = excluded.couverture_visee_jours,
        coeff_securite = excluded.coeff_securite,
        coeff_saisonnalite_json = excluded.coeff_saisonnalite_json,
        coeff_tendance = excluded.coeff_tendance,
        moq = excluded.moq,
        colisage = excluded.colisage,
        updated_at = excluded.updated_at
    `),
    deleteParametreFamille: db.prepare(`DELETE FROM stock_parametres_famille WHERE famille = ? AND animal = ? AND shopify_tag_filter = ?`),
    selectParametreFamille: db.prepare(`SELECT * FROM stock_parametres_famille WHERE famille = ? AND animal = ? AND shopify_tag_filter = ?`),
    selectAllParametresFamille: db.prepare(`SELECT * FROM stock_parametres_famille ORDER BY famille, animal, shopify_tag_filter`),

    // ---- previsions_mensuelles ----
    upsertPrevisionMensuelle: db.prepare(`
      INSERT INTO stock_previsions_mensuelles (sku, annee, mois, ventes_reelles, is_estimated, updated_at)
      VALUES (@sku, @annee, @mois, @ventes_reelles, @is_estimated, @now)
      ON CONFLICT(sku, annee, mois) DO UPDATE SET
        ventes_reelles = excluded.ventes_reelles,
        is_estimated = excluded.is_estimated,
        updated_at = excluded.updated_at
    `),
    selectPrevisionsForSku: db.prepare(`SELECT annee, mois, ventes_reelles, is_estimated FROM stock_previsions_mensuelles WHERE sku = ? ORDER BY annee, mois`),
    selectAllPrevisions: db.prepare(`SELECT sku, annee, mois, ventes_reelles, is_estimated FROM stock_previsions_mensuelles`),
    countPrevisionsForSku: db.prepare(`SELECT COUNT(*) AS n FROM stock_previsions_mensuelles WHERE sku = ?`),

    // ---- stock_actuel ----
    upsertStockActuel: db.prepare(`
      INSERT INTO stock_actuel (sku, stock_dispo, location_id, source, updated_at)
      VALUES (@sku, @stock_dispo, @location_id, @source, @now)
      ON CONFLICT(sku) DO UPDATE SET
        stock_dispo = excluded.stock_dispo,
        location_id = excluded.location_id,
        source = excluded.source,
        updated_at = excluded.updated_at
    `),
    selectStockActuel: db.prepare(`SELECT * FROM stock_actuel WHERE sku = ?`),
    selectAllStockActuel: db.prepare(`SELECT * FROM stock_actuel`),

    // ---- bdc ----
    insertBdc: db.prepare(`
      INSERT INTO stock_bdc (numero, nom, fournisseur_id, date_creation, date_envoi, date_eta, date_reception_prevue, date_reception_reelle, statut, montant_total, devise, notes, created_at, updated_at)
      VALUES (@numero, @nom, @fournisseur_id, @date_creation, @date_envoi, @date_eta, @date_reception_prevue, @date_reception_reelle, @statut, @montant_total, @devise, @notes, @now, @now)
    `),
    updateBdc: db.prepare(`
      UPDATE stock_bdc SET
        nom = @nom,
        fournisseur_id = @fournisseur_id,
        date_envoi = @date_envoi,
        date_eta = @date_eta,
        date_reception_prevue = @date_reception_prevue,
        date_reception_reelle = @date_reception_reelle,
        statut = @statut,
        montant_total = @montant_total,
        devise = @devise,
        notes = @notes,
        updated_at = @now
      WHERE id = @id
    `),
    selectBdcById: db.prepare(`SELECT * FROM stock_bdc WHERE id = ?`),
    selectBdcByNumero: db.prepare(`SELECT * FROM stock_bdc WHERE numero = ?`),
    selectAllBdc: db.prepare(`SELECT * FROM stock_bdc ORDER BY date_creation DESC`),
    selectBdcByStatut: db.prepare(`SELECT * FROM stock_bdc WHERE statut IN (SELECT value FROM json_each(?)) ORDER BY date_creation DESC`),
    selectMaxBdcNumeroForYear: db.prepare(`SELECT MAX(numero) AS max_num FROM stock_bdc WHERE numero LIKE ?`),

    // ---- bdc_lignes ----
    insertBdcLigne: db.prepare(`
      INSERT INTO stock_bdc_lignes (bdc_id, sku, qte_commandee, qte_recue, pa_unitaire, devise)
      VALUES (@bdc_id, @sku, @qte_commandee, @qte_recue, @pa_unitaire, @devise)
    `),
    updateBdcLigne: db.prepare(`
      UPDATE stock_bdc_lignes SET
        qte_commandee = @qte_commandee,
        qte_recue = @qte_recue,
        pa_unitaire = @pa_unitaire,
        devise = @devise
      WHERE id = @id
    `),
    deleteBdcLignesForBdc: db.prepare(`DELETE FROM stock_bdc_lignes WHERE bdc_id = ?`),
    selectBdcLignesForBdc: db.prepare(`SELECT * FROM stock_bdc_lignes WHERE bdc_id = ? ORDER BY id`),
    selectBdcLignesForSku: db.prepare(`
      SELECT l.*, b.numero, b.statut, b.date_envoi, b.date_eta, b.date_reception_prevue, b.date_reception_reelle
      FROM stock_bdc_lignes l
      JOIN stock_bdc b ON b.id = l.bdc_id
      WHERE l.sku = ? AND b.statut IN ('envoye', 'confirme', 'expedie')
        AND COALESCE(b.type_commande, 'stock') != 'distributeur'
      ORDER BY b.date_eta
    `),

    // ---- alertes_etat ----
    upsertAlerteEtat: db.prepare(`
      INSERT INTO stock_alertes_etat (sku, niveau, niveau_precedent, date_rupture_estimee, proposition_qte, proposition_montant, message, updated_at)
      VALUES (@sku, @niveau, @niveau_precedent, @date_rupture_estimee, @proposition_qte, @proposition_montant, @message, @now)
      ON CONFLICT(sku) DO UPDATE SET
        niveau_precedent = stock_alertes_etat.niveau,
        niveau = excluded.niveau,
        date_rupture_estimee = excluded.date_rupture_estimee,
        proposition_qte = excluded.proposition_qte,
        proposition_montant = excluded.proposition_montant,
        message = excluded.message,
        updated_at = excluded.updated_at
    `),
    selectAllAlertes: db.prepare(`SELECT * FROM stock_alertes_etat`),
    selectAlertesByNiveau: db.prepare(`SELECT * FROM stock_alertes_etat WHERE niveau IN (SELECT value FROM json_each(?))`),

    // ---- parametres_globaux ----
    upsertParametreGlobal: db.prepare(`
      INSERT INTO stock_parametres_globaux (key, value, updated_at) VALUES (?, ?, ?)
      ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
    `),
    upsertParametreGlobalIfAbsent: db.prepare(`
      INSERT INTO stock_parametres_globaux (key, value, updated_at) VALUES (?, ?, ?)
      ON CONFLICT(key) DO NOTHING
    `),
    selectParametreGlobal: db.prepare(`SELECT value FROM stock_parametres_globaux WHERE key = ?`),
    selectAllParametresGlobaux: db.prepare(`SELECT key, value, updated_at FROM stock_parametres_globaux ORDER BY key`),

    // ---- sync_log ----
    insertSyncLogStart: db.prepare(`
      INSERT INTO stock_sync_log (type, status, message, started_at) VALUES (?, 'running', NULL, ?)
    `),
    updateSyncLogFinish: db.prepare(`
      UPDATE stock_sync_log SET status = @status, message = @message, duration_ms = @duration_ms, finished_at = @finished_at WHERE id = @id
    `),
    selectRecentSyncLog: db.prepare(`SELECT * FROM stock_sync_log ORDER BY started_at DESC LIMIT ?`),
    selectRecentSyncLogByType: db.prepare(`SELECT * FROM stock_sync_log WHERE type = ? ORDER BY started_at DESC LIMIT ?`),
    selectSyncLogStartedAt: db.prepare(`SELECT started_at FROM stock_sync_log WHERE id = ?`),
  };
}

// ============================================================
// API — grouped by domain
// ============================================================

// ------------------------ Fournisseurs ------------------------
function upsertFournisseur({ nom, email = null, adresse = null, contact = null, devise = 'EUR', incoterm = 'EXW', conditions_paiement = null, notes = null, actif = 1 }) {
  const now = Date.now();
  const existing = stmts.selectFournisseurByNom.get(nom);
  if (existing) {
    stmts.updateFournisseur.run({
      id: existing.id, email, adresse, contact, devise, incoterm, conditions_paiement, notes, actif, now,
    });
    return existing.id;
  }
  const info = stmts.insertFournisseur.run({
    nom, email, adresse, contact, devise, incoterm, conditions_paiement, notes, now,
  });
  return info.lastInsertRowid;
}

function getFournisseurById(id) { return stmts.selectFournisseurById.get(id) || null; }
function getFournisseurByNom(nom) { return stmts.selectFournisseurByNom.get(nom) || null; }
function listFournisseurs() { return stmts.selectAllFournisseurs.all(); }

// ------------------------ Référentiel SKU ------------------------
function upsertReferentielSKUBulk(rows) {
  if (!Array.isArray(rows) || rows.length === 0) return 0;
  const now = Date.now();
  let n = 0;
  const tx = db.transaction((items) => {
    items.forEach(r => {
      stmts.upsertReferentielSku.run({
        sku: r.sku,
        categorie: r.categorie ?? null,
        famille: r.famille ?? null,
        animal: r.animal ?? null,
        cip: r.cip ?? null,
        ean_13: r.ean_13 ?? null,
        ean_12: r.ean_12 ?? null,
        nom_court: r.nom_court ?? null,
        nom_long: r.nom_long ?? null,
        nom_en: r.nom_en ?? null,
        motif: r.motif ?? null,
        taille: r.taille ?? null,
        url_produit: r.url_produit ?? null,
        pa_dernier: r.pa_dernier ?? null,
        pa_vs: r.pa_vs ?? null,
        pvc_ttc: r.pvc_ttc ?? null,
        pays_fabrication: r.pays_fabrication ?? null,
        hs_code_10: r.hs_code_10 ?? null,
        hs_code_6: r.hs_code_6 ?? null,
        poids_brut: r.poids_brut ?? null,
        poids_net: r.poids_net ?? null,
        longueur: r.longueur ?? null,
        largeur: r.largeur ?? null,
        hauteur: r.hauteur ?? null,
        lead_time_jours: r.lead_time_jours ?? null,
        couverture_visee_jours: r.couverture_visee_jours ?? null,
        couverture_visee_source: r.couverture_visee_source ?? null,
        matrice_bg_ref: r.matrice_bg_ref ?? null,
        matrice_bh_ref: r.matrice_bh_ref ?? null,
        now,
      });
      n++;
    });
  });
  tx(rows);
  return n;
}

function updateReferentielShopify(sku, { shopify_product_id = null, shopify_variant_id = null, shopify_inventory_item_id = null, shopify_variant_title = null, image_url = null }) {
  const now = Date.now();
  return stmts.updateReferentielShopify.run({
    sku, shopify_product_id, shopify_variant_id, shopify_inventory_item_id, shopify_variant_title, image_url, now,
  });
}

// Écrit les tags Shopify + calcule bis_disabled (tag "disable_BIS" présent).
// Appelé par syncShopifyVariants pour chaque SKU rencontré.
function updateReferentielShopifyTags(sku, tagsStr) {
  const tags = String(tagsStr || '');
  const bisDisabled = /(^|,)\s*disable_BIS\s*(,|$)/i.test(tags) ? 1 : 0;
  db.prepare(`
    UPDATE stock_referentiel_sku
       SET shopify_tags = ?, bis_disabled = ?, updated_at = ?
     WHERE sku = ?
  `).run(tags, bisDisabled, Date.now(), sku);
  return { bisDisabled };
}

function updateReferentielOverrides(sku, overrides) {
  const cur = stmts.selectReferentielSku.get(sku);
  if (!cur) throw new Error(`SKU inconnu: ${sku}`);
  const now = Date.now();
  // Utilise `key in overrides` pour distinguer "clé absente" (garde valeur) de
  // "clé présente à null" (efface). Nécessaire au moins pour fournisseur_defaut_id
  // qui doit pouvoir être remis à null pour désassigner.
  return stmts.updateReferentielOverrides.run({
    sku,
    fournisseur_defaut_id: 'fournisseur_defaut_id' in overrides ? overrides.fournisseur_defaut_id : cur.fournisseur_defaut_id,
    moq: 'moq' in overrides ? overrides.moq : cur.moq,
    colisage: 'colisage' in overrides ? overrides.colisage : cur.colisage,
    lead_time_jours: 'lead_time_jours' in overrides ? overrides.lead_time_jours : cur.lead_time_jours,
    couverture_visee_jours: 'couverture_visee_jours' in overrides ? overrides.couverture_visee_jours : cur.couverture_visee_jours,
    couverture_visee_source: 'couverture_visee_source' in overrides ? overrides.couverture_visee_source : cur.couverture_visee_source,
    actif: 'actif' in overrides ? overrides.actif : cur.actif,
    carton_poids_brut: 'carton_poids_brut' in overrides ? overrides.carton_poids_brut : cur.carton_poids_brut,
    carton_longueur: 'carton_longueur' in overrides ? overrides.carton_longueur : cur.carton_longueur,
    carton_largeur: 'carton_largeur' in overrides ? overrides.carton_largeur : cur.carton_largeur,
    carton_hauteur: 'carton_hauteur' in overrides ? overrides.carton_hauteur : cur.carton_hauteur,
    now,
  });
}

function getReferentielSku(sku) { return stmts.selectReferentielSku.get(sku) || null; }
function listReferentielAll() { return stmts.selectAllReferentiel.all(); }
function listReferentielActif() { return stmts.selectActifReferentiel.all(); }
function countReferentiel() { return stmts.countReferentiel.get().n; }
function getSkuByInventoryItemId(inventoryItemId) { return stmts.selectByInventoryItemId.get(String(inventoryItemId)) || null; }

// ------------------------ Paramètres famille ------------------------
// shopify_tag_filter : chaîne lowercased comparée aux tags Shopify du SKU.
// '' (default) = param par défaut de la famille, s'applique quand aucun override
// tag ne match. Le moteur cherche d'abord un match tag exact (majorité des cas).
function upsertParametreFamille({ famille, animal, shopify_tag_filter = '', couverture_visee_jours = 90, coeff_securite = 1.15, coeff_saisonnalite = null, coeff_tendance = 1.0, moq = null, colisage = null }) {
  const now = Date.now();
  stmts.upsertParametreFamille.run({
    famille, animal,
    shopify_tag_filter: String(shopify_tag_filter || '').trim().toLowerCase(),
    couverture_visee_jours, coeff_securite,
    coeff_saisonnalite_json: coeff_saisonnalite ? JSON.stringify(coeff_saisonnalite) : null,
    coeff_tendance,
    moq: moq != null && moq > 0 ? Math.round(Number(moq)) : null,
    colisage: colisage != null && colisage > 0 ? Math.round(Number(colisage)) : null,
    now,
  });
}
function deleteParametreFamille(famille, animal, shopify_tag_filter = '') {
  return stmts.deleteParametreFamille.run(famille, animal, String(shopify_tag_filter || '').trim().toLowerCase()).changes;
}
function getParametreFamille(famille, animal, shopify_tag_filter = '') {
  const r = stmts.selectParametreFamille.get(famille, animal, String(shopify_tag_filter || '').trim().toLowerCase());
  if (!r) return null;
  return { ...r, coeff_saisonnalite: r.coeff_saisonnalite_json ? safeJson(r.coeff_saisonnalite_json) : null };
}
function listParametresFamille() {
  return stmts.selectAllParametresFamille.all().map(r => ({
    ...r,
    coeff_saisonnalite: r.coeff_saisonnalite_json ? safeJson(r.coeff_saisonnalite_json) : null,
  }));
}

// ------------------------ Prévisions mensuelles ------------------------
function upsertPrevisionsMensuellesBulk(rows) {
  if (!Array.isArray(rows) || rows.length === 0) return 0;
  const now = Date.now();
  let n = 0;
  const tx = db.transaction((items) => {
    items.forEach(r => {
      stmts.upsertPrevisionMensuelle.run({
        sku: r.sku,
        annee: r.annee,
        mois: r.mois,
        ventes_reelles: r.ventes_reelles || 0,
        is_estimated: r.is_estimated ? 1 : 0,
        now,
      });
      n++;
    });
  });
  tx(rows);
  return n;
}

function getPrevisionsForSku(sku) { return stmts.selectPrevisionsForSku.all(sku); }
function countPrevisionsForSku(sku) { return stmts.countPrevisionsForSku.get(sku).n; }
function listAllPrevisions() { return stmts.selectAllPrevisions.all(); }

// ------------------------ Stock actuel ------------------------
function upsertStockActuelBulk(rows) {
  if (!Array.isArray(rows) || rows.length === 0) return 0;
  const now = Date.now();
  let n = 0;
  const tx = db.transaction((items) => {
    items.forEach(r => {
      stmts.upsertStockActuel.run({
        sku: r.sku,
        stock_dispo: r.stock_dispo || 0,
        location_id: r.location_id || null,
        source: r.source || null,
        now,
      });
      n++;
    });
  });
  tx(rows);
  return n;
}

function getStockActuel(sku) { return stmts.selectStockActuel.get(sku) || null; }
function listStockActuel() { return stmts.selectAllStockActuel.all(); }

// ------------------------ BDC ------------------------
const BDC_STATUTS = ['brouillon', 'envoye', 'confirme', 'expedie', 'receptionne', 'archive', 'annule'];
const BDC_STATUTS_EN_COURS = ['envoye', 'confirme', 'expedie']; // "en-cours utiles" — participent au stock projeté

function nextBdcNumero(prefix = 'BDC', year = new Date().getFullYear()) {
  const like = `${prefix}-${year}-%`;
  const row = stmts.selectMaxBdcNumeroForYear.get(like);
  const max = row && row.max_num ? row.max_num : null;
  let n = 1;
  if (max) {
    const m = max.match(/-(\d+)$/);
    if (m) n = parseInt(m[1], 10) + 1;
  }
  return `${prefix}-${year}-${String(n).padStart(3, '0')}`;
}

function createBdc({ fournisseur_id, nom = null, statut = 'brouillon', date_envoi = null, date_eta = null, date_reception_prevue = null, notes = null, devise = 'EUR', lignes = [] }) {
  const now = Date.now();
  const prefixRow = stmts.selectParametreGlobal.get('bdc_prefixe_numero');
  const prefix = prefixRow && prefixRow.value ? prefixRow.value : 'BDC';
  const numero = nextBdcNumero(prefix);
  const montant_total = lignes.reduce((s, l) => s + (l.qte_commandee || 0) * (l.pa_unitaire || 0), 0);

  let bdcId;
  const tx = db.transaction(() => {
    const info = stmts.insertBdc.run({
      numero,
      nom: nom || null,
      fournisseur_id,
      date_creation: now,
      date_envoi, date_eta, date_reception_prevue,
      date_reception_reelle: null,
      statut, montant_total, devise, notes,
      now,
    });
    bdcId = info.lastInsertRowid;
    lignes.forEach(l => {
      stmts.insertBdcLigne.run({
        bdc_id: bdcId,
        sku: l.sku,
        qte_commandee: l.qte_commandee,
        qte_recue: l.qte_recue || 0,
        pa_unitaire: l.pa_unitaire ?? null,
        devise: l.devise || devise,
      });
    });
  });
  tx();
  return { id: bdcId, numero };
}

function updateBdcMeta(id, patch) {
  const cur = stmts.selectBdcById.get(id);
  if (!cur) throw new Error(`BDC introuvable: ${id}`);
  const now = Date.now();
  stmts.updateBdc.run({
    id,
    nom: 'nom' in patch ? (patch.nom || null) : cur.nom,
    fournisseur_id: patch.fournisseur_id ?? cur.fournisseur_id,
    date_envoi: patch.date_envoi ?? cur.date_envoi,
    date_eta: patch.date_eta ?? cur.date_eta,
    date_reception_prevue: patch.date_reception_prevue ?? cur.date_reception_prevue,
    date_reception_reelle: patch.date_reception_reelle ?? cur.date_reception_reelle,
    statut: patch.statut ?? cur.statut,
    montant_total: patch.montant_total ?? cur.montant_total,
    devise: patch.devise ?? cur.devise,
    notes: patch.notes ?? cur.notes,
    now,
  });
}

function replaceBdcLignes(bdc_id, lignes = []) {
  const cur = stmts.selectBdcById.get(bdc_id);
  if (!cur) throw new Error(`BDC introuvable: ${bdc_id}`);
  const now = Date.now();
  const montant_total = lignes.reduce((s, l) => s + (l.qte_commandee || 0) * (l.pa_unitaire || 0), 0);
  const tx = db.transaction(() => {
    stmts.deleteBdcLignesForBdc.run(bdc_id);
    lignes.forEach(l => {
      stmts.insertBdcLigne.run({
        bdc_id, sku: l.sku,
        qte_commandee: l.qte_commandee,
        qte_recue: l.qte_recue || 0,
        pa_unitaire: l.pa_unitaire ?? null,
        devise: l.devise || cur.devise,
      });
    });
    stmts.updateBdc.run({
      id: bdc_id,
      nom: cur.nom,
      fournisseur_id: cur.fournisseur_id,
      date_envoi: cur.date_envoi,
      date_eta: cur.date_eta,
      date_reception_prevue: cur.date_reception_prevue,
      date_reception_reelle: cur.date_reception_reelle,
      statut: cur.statut,
      montant_total,
      devise: cur.devise,
      notes: cur.notes,
      now,
    });
  });
  tx();
}

function getBdc(id) { return stmts.selectBdcById.get(id) || null; }
function getBdcByNumero(numero) { return stmts.selectBdcByNumero.get(numero) || null; }
function listBdc() { return stmts.selectAllBdc.all(); }
function listBdcByStatut(statuts) { return stmts.selectBdcByStatut.all(JSON.stringify(statuts)); }
function listBdcEnCours() { return listBdcByStatut(BDC_STATUTS_EN_COURS); }

function getBdcLignes(bdc_id) { return stmts.selectBdcLignesForBdc.all(bdc_id); }
function getEnCoursForSku(sku) { return stmts.selectBdcLignesForSku.all(sku); }

// Récupère une ligne BDC par son id (avec info BDC parent pour date fallback).
function getBdcLigne(id) {
  return db.prepare(`
    SELECT l.*, b.numero AS bdc_numero, b.statut AS bdc_statut, b.date_envoi AS bdc_date_envoi, b.date_eta AS bdc_date_eta
    FROM stock_bdc_lignes l
    JOIN stock_bdc b ON b.id = l.bdc_id
    WHERE l.id = ?
  `).get(id) || null;
}

// Update partiel d'une ligne BDC (uniquement les champs d'override).
// `patch` : objet avec les clés à modifier. Utilise `'key' in patch` pour
// distinguer absence (garde valeur) vs présence à null (efface).
// Refuse si BDC en statut receptionne / annule.
function updateBdcLigneOverrides(id, patch) {
  const cur = getBdcLigne(id);
  if (!cur) throw new Error(`Ligne BDC introuvable: ${id}`);
  if (['receptionne', 'annule'].includes(cur.bdc_statut)) {
    throw new Error(`BDC en statut ${cur.bdc_statut} — édition ligne interdite`);
  }
  const nextEta = 'date_eta_ligne' in patch ? (patch.date_eta_ligne ?? null) : cur.date_eta_ligne;
  const nextAnnulee = 'qte_annulee_fournisseur' in patch
    ? Math.max(0, Number(patch.qte_annulee_fournisseur) || 0)
    : (cur.qte_annulee_fournisseur || 0);
  db.prepare(`
    UPDATE stock_bdc_lignes SET
      date_eta_ligne = ?,
      qte_annulee_fournisseur = ?
    WHERE id = ?
  `).run(nextEta, nextAnnulee, id);
  return getBdcLigne(id);
}

// ------------------------ Commandes distributeur ------------------------
// Commandes que Bandit REÇOIT de ses distributeurs B2B (ELVETIS, Zooplus, ...).
// Ces qtés SORTENT du stock à date_livraison_prevue → augmentent les besoins.

const CD_STATUTS = ['a_livrer', 'livree', 'annulee'];
const CD_STATUTS_A_LIVRER = ['a_livrer']; // participent aux sorties futures du moteur

function nextCommandeDistributeurNumero(year = new Date().getFullYear()) {
  const like = `CD-${year}-%`;
  const row = db.prepare(`SELECT MAX(numero_interne) AS max_num FROM stock_commandes_distributeur WHERE numero_interne LIKE ?`).get(like);
  const max = row && row.max_num ? row.max_num : null;
  let n = 1;
  if (max) {
    const m = max.match(/-(\d+)$/);
    if (m) n = parseInt(m[1], 10) + 1;
  }
  return `CD-${year}-${String(n).padStart(3, '0')}`;
}

function createCommandeDistributeur({ distributeur_nom, numero_externe = null, date_reception_commande = null, date_livraison_prevue = null, statut = 'a_livrer', notes = null, lignes = [] }) {
  if (!distributeur_nom) throw new Error('distributeur_nom requis');
  if (!Array.isArray(lignes) || lignes.length === 0) throw new Error('Au moins une ligne requise');
  const now = Date.now();
  const numero_interne = nextCommandeDistributeurNumero();
  const montant_total = lignes.reduce((s, l) => s + (l.qte_commandee || 0) * (l.pv_unitaire || 0), 0);
  let cdId;
  const tx = db.transaction(() => {
    const info = db.prepare(`
      INSERT INTO stock_commandes_distributeur (
        numero_interne, distributeur_nom, numero_externe,
        date_creation, date_reception_commande, date_livraison_prevue, date_livraison_reelle,
        statut, notes, montant_total, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?)
    `).run(numero_interne, distributeur_nom, numero_externe, now, date_reception_commande, date_livraison_prevue, statut, notes, montant_total, now);
    cdId = info.lastInsertRowid;
    const insertLigne = db.prepare(`
      INSERT INTO stock_commandes_distributeur_lignes (commande_id, sku, qte_commandee, qte_livree, pv_unitaire, devise)
      VALUES (?, ?, ?, ?, ?, ?)
    `);
    lignes.forEach(l => insertLigne.run(cdId, l.sku, l.qte_commandee, l.qte_livree || 0, l.pv_unitaire ?? null, l.devise || 'EUR'));
  });
  tx();
  return { id: cdId, numero_interne };
}

function getCommandeDistributeur(id) {
  return db.prepare(`SELECT * FROM stock_commandes_distributeur WHERE id = ?`).get(id) || null;
}
function getCommandeDistributeurLignes(commande_id) {
  return db.prepare(`SELECT * FROM stock_commandes_distributeur_lignes WHERE commande_id = ?`).all(commande_id);
}
function listCommandesDistributeur() {
  return db.prepare(`SELECT * FROM stock_commandes_distributeur ORDER BY COALESCE(date_livraison_prevue, date_creation) DESC`).all();
}
function listCommandesDistributeurByStatut(statuts) {
  const list = Array.isArray(statuts) ? statuts : [statuts];
  const placeholders = list.map(() => '?').join(',');
  return db.prepare(`SELECT * FROM stock_commandes_distributeur WHERE statut IN (${placeholders}) ORDER BY COALESCE(date_livraison_prevue, date_creation) ASC`).all(...list);
}
// Retourne, pour un SKU donné, TOUTES les lignes de commandes distributeur "à livrer".
// Utilisé par le moteur pour calculer les sorties futures et augmenter les besoins.
function getCommandesDistributeurALivrerForSku(sku) {
  return db.prepare(`
    SELECT l.*, c.numero_interne, c.distributeur_nom, c.date_livraison_prevue, c.statut
      FROM stock_commandes_distributeur_lignes l
      JOIN stock_commandes_distributeur c ON c.id = l.commande_id
     WHERE l.sku = ? AND c.statut = 'a_livrer'
  `).all(sku);
}
function updateCommandeDistributeurMeta(id, patch) {
  const cur = getCommandeDistributeur(id);
  if (!cur) throw new Error(`Commande distributeur introuvable: ${id}`);
  const now = Date.now();
  db.prepare(`
    UPDATE stock_commandes_distributeur SET
      distributeur_nom = ?,
      numero_externe = ?,
      date_reception_commande = ?,
      date_livraison_prevue = ?,
      date_livraison_reelle = ?,
      statut = ?,
      notes = ?,
      updated_at = ?
    WHERE id = ?
  `).run(
    patch.distributeur_nom ?? cur.distributeur_nom,
    'numero_externe' in patch ? patch.numero_externe : cur.numero_externe,
    'date_reception_commande' in patch ? patch.date_reception_commande : cur.date_reception_commande,
    'date_livraison_prevue' in patch ? patch.date_livraison_prevue : cur.date_livraison_prevue,
    'date_livraison_reelle' in patch ? patch.date_livraison_reelle : cur.date_livraison_reelle,
    patch.statut ?? cur.statut,
    'notes' in patch ? patch.notes : cur.notes,
    now, id
  );
}
function marquerCommandeDistributeurLivree(id, dateLivraison = null) {
  const cur = getCommandeDistributeur(id);
  if (!cur) throw new Error(`Commande distributeur introuvable: ${id}`);
  const now = Date.now();
  const tx = db.transaction(() => {
    // Set qte_livree = qte_commandee pour toutes les lignes
    db.prepare(`UPDATE stock_commandes_distributeur_lignes SET qte_livree = qte_commandee WHERE commande_id = ?`).run(id);
    db.prepare(`UPDATE stock_commandes_distributeur SET statut = 'livree', date_livraison_reelle = ?, updated_at = ? WHERE id = ?`)
      .run(dateLivraison || now, now, id);
  });
  tx();
}

// ------------------------ Alertes ------------------------
function upsertAlertesEtatBulk(rows) {
  if (!Array.isArray(rows) || rows.length === 0) return 0;
  const now = Date.now();
  let n = 0;
  const tx = db.transaction((items) => {
    items.forEach(r => {
      stmts.upsertAlerteEtat.run({
        sku: r.sku,
        niveau: r.niveau,
        niveau_precedent: r.niveau_precedent ?? null,
        date_rupture_estimee: r.date_rupture_estimee ?? null,
        proposition_qte: r.proposition_qte ?? null,
        proposition_montant: r.proposition_montant ?? null,
        message: r.message ?? null,
        now,
      });
      n++;
    });
  });
  tx(rows);
  return n;
}

function listAllAlertes() { return stmts.selectAllAlertes.all(); }
function listAlertesByNiveau(niveaux) { return stmts.selectAlertesByNiveau.all(JSON.stringify(niveaux)); }

// ------------------------ Paramètres globaux ------------------------
function setParametreGlobal(key, value) {
  stmts.upsertParametreGlobal.run(key, value, Date.now());
}
function getParametreGlobal(key) {
  const r = stmts.selectParametreGlobal.get(key);
  return r ? r.value : null;
}
function listParametresGlobaux() {
  return stmts.selectAllParametresGlobaux.all();
}

// ------------------------ Sync log ------------------------
function startSync(type) {
  const info = stmts.insertSyncLogStart.run(type, Date.now());
  return info.lastInsertRowid;
}
function finishSync(id, { status = 'ok', message = null } = {}) {
  const finished_at = Date.now();
  const row = stmts.selectSyncLogStartedAt.get(id);
  const started_at = row ? row.started_at : finished_at;
  stmts.updateSyncLogFinish.run({
    id, status, message, duration_ms: finished_at - started_at, finished_at,
  });
}
function listRecentSyncLog(limit = 50) { return stmts.selectRecentSyncLog.all(limit); }
function listRecentSyncLogByType(type, limit = 20) { return stmts.selectRecentSyncLogByType.all(type, limit); }
function countRunningSync(type) {
  return db.prepare(`SELECT COUNT(*) AS n FROM stock_sync_log WHERE type = ? AND status = 'running'`).get(type).n;
}
function cleanupStaleSyncLog(maxAgeMinutes = 15) {
  const cutoff = Date.now() - maxAgeMinutes * 60 * 1000;
  const now = Date.now();
  const info = db.prepare(`
    UPDATE stock_sync_log
       SET status = 'crashed',
           message = 'Marqué crashed via cleanup manuel',
           finished_at = ?,
           duration_ms = ? - started_at
     WHERE status = 'running' AND started_at < ?
  `).run(now, now, cutoff);
  return info.changes;
}

// ------------------------ Shopify orders cache ------------------------
// Tags qui déclenchent l'auto-exclusion (case-insensitive, match sur tag exact).
// Étendre ce set si de nouveaux motifs B2B/hors-trend apparaissent.
const AUTO_EXCLUDE_TAGS = new Set(['implantation']);

function hasAutoExcludeTag(tagsStr) {
  if (!tagsStr) return null;
  const tags = String(tagsStr).split(',').map(t => t.trim().toLowerCase()).filter(Boolean);
  for (const t of tags) {
    if (AUTO_EXCLUDE_TAGS.has(t)) return t;
  }
  return null;
}

// Upsert d'un lot de commandes Shopify. Chaque item : { shopify_order_id, order_name,
// created_at (ms), updated_at (ms), source_name, financial_status, tags, lines: [...] }
// Applique automatiquement excluded=1 si tag AUTO_EXCLUDE présent (sauf si excluded_manual=0).
function upsertShopifyOrdersBulk(orders) {
  if (!Array.isArray(orders) || orders.length === 0) return { orders: 0, lines: 0 };
  const now = Date.now();
  let orderCount = 0, lineCount = 0;
  const insertOrder = db.prepare(`
    INSERT INTO stock_shopify_orders (
      shopify_order_id, order_name, created_at, updated_at, source_name, financial_status,
      tags, excluded, exclusion_motif, exclusion_source, excluded_manual, synced_at
    ) VALUES (
      @shopify_order_id, @order_name, @created_at, @updated_at, @source_name, @financial_status,
      @tags, @excluded, @exclusion_motif, @exclusion_source, @excluded_manual, @synced_at
    )
    ON CONFLICT(shopify_order_id) DO UPDATE SET
      order_name = excluded.order_name,
      updated_at = excluded.updated_at,
      source_name = excluded.source_name,
      financial_status = excluded.financial_status,
      tags = excluded.tags,
      excluded = excluded.excluded,
      exclusion_motif = excluded.exclusion_motif,
      exclusion_source = excluded.exclusion_source,
      synced_at = excluded.synced_at
  `);
  const selectManual = db.prepare(`SELECT excluded_manual FROM stock_shopify_orders WHERE shopify_order_id = ?`);
  const deleteLines = db.prepare(`DELETE FROM stock_shopify_order_lines WHERE shopify_order_id = ?`);
  const insertLine = db.prepare(`
    INSERT INTO stock_shopify_order_lines (shopify_order_id, line_item_id, sku, gross_qty, refunded_qty)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(shopify_order_id, line_item_id) DO UPDATE SET
      sku = excluded.sku,
      gross_qty = excluded.gross_qty,
      refunded_qty = excluded.refunded_qty
  `);

  const tx = db.transaction((items) => {
    for (const o of items) {
      // Respect d'un override manuel existant (excluded_manual) : on ne l'écrase pas.
      const existing = selectManual.get(o.shopify_order_id);
      const manual = existing && existing.excluded_manual != null ? existing.excluded_manual : null;
      const autoTag = hasAutoExcludeTag(o.tags);
      let excluded, motif, source;
      if (manual === 1) { excluded = 1; motif = 'manuel'; source = 'manual'; }
      else if (manual === 0) { excluded = 0; motif = null; source = 'manual_include'; }
      else if (autoTag) { excluded = 1; motif = `tag:${autoTag}`; source = 'auto_tag'; }
      else { excluded = 0; motif = null; source = null; }

      insertOrder.run({
        shopify_order_id: o.shopify_order_id,
        order_name: o.order_name || null,
        created_at: o.created_at,
        updated_at: o.updated_at || o.created_at,
        source_name: o.source_name || null,
        financial_status: o.financial_status || null,
        tags: o.tags || null,
        excluded,
        exclusion_motif: motif,
        exclusion_source: source,
        excluded_manual: manual,
        synced_at: now,
      });
      orderCount++;

      // Replace lines pour cet order (Shopify peut avoir refund → refunded_qty change).
      deleteLines.run(o.shopify_order_id);
      for (const l of o.lines || []) {
        if (!l.sku) continue;
        insertLine.run(o.shopify_order_id, String(l.line_item_id), String(l.sku).trim(), l.gross_qty || 0, l.refunded_qty || 0);
        lineCount++;
      }
    }
  });
  tx(orders);
  return { orders: orderCount, lines: lineCount };
}

// Recompute stock_previsions_mensuelles depuis stock_shopify_orders + stock_shopify_order_lines.
// N'inclut que les orders excluded=0 et les SKU du référentiel.
// Écrase toutes les lignes is_estimated=0 pour les (sku, ym) présents dans les orders.
// Retourne { previsionsUpserted, skusMatched, monthsCovered }.
function recomputePrevisionsMensuellesFromOrders() {
  const now = Date.now();
  // Aggregate net_qty par (sku, année, mois) sur orders non exclus.
  const rows = db.prepare(`
    SELECT l.sku,
           CAST(strftime('%Y', datetime(o.created_at/1000, 'unixepoch')) AS INTEGER) AS annee,
           CAST(strftime('%m', datetime(o.created_at/1000, 'unixepoch')) AS INTEGER) AS mois,
           SUM(MAX(0, l.gross_qty - l.refunded_qty)) AS ventes_reelles
      FROM stock_shopify_order_lines l
      JOIN stock_shopify_orders o ON o.shopify_order_id = l.shopify_order_id
     WHERE o.excluded = 0
     GROUP BY l.sku, annee, mois
  `).all();

  let previsionsUpserted = 0, skusMatched = 0, skusUnmatched = 0;
  const monthsCovered = new Set();
  const skusSeen = new Set();
  const upsert = stmts.upsertPrevisionMensuelle;
  const tx = db.transaction((items) => {
    for (const r of items) {
      if (!stmts.selectReferentielSku.get(r.sku)) { skusUnmatched++; continue; }
      if (!skusSeen.has(r.sku)) { skusSeen.add(r.sku); skusMatched++; }
      monthsCovered.add(`${r.annee}-${String(r.mois).padStart(2,'0')}`);
      upsert.run({
        sku: r.sku,
        annee: r.annee,
        mois: r.mois,
        ventes_reelles: r.ventes_reelles || 0,
        is_estimated: 0,
        now,
      });
      previsionsUpserted++;
    }
  });
  tx(rows);
  return { previsionsUpserted, skusMatched, skusUnmatched, monthsCovered: Array.from(monthsCovered).sort() };
}

// Liste les orders (avec lignes) pour un SKU, sur une plage donnée.
// Utilisé par l'UI pour proposer les flags manuels.
function listOrdersForSku(sku, { fromMs = null, toMs = null, limit = 100 } = {}) {
  const wheres = ['l.sku = ?'];
  const params = [sku];
  if (fromMs) { wheres.push('o.created_at >= ?'); params.push(fromMs); }
  if (toMs) { wheres.push('o.created_at <= ?'); params.push(toMs); }
  const rows = db.prepare(`
    SELECT o.shopify_order_id, o.order_name, o.created_at, o.source_name, o.financial_status,
           o.tags, o.excluded, o.exclusion_motif, o.exclusion_source, o.excluded_manual,
           l.gross_qty, l.refunded_qty,
           MAX(0, l.gross_qty - l.refunded_qty) AS net_qty
      FROM stock_shopify_order_lines l
      JOIN stock_shopify_orders o ON o.shopify_order_id = l.shopify_order_id
     WHERE ${wheres.join(' AND ')}
     ORDER BY o.created_at DESC
     LIMIT ?
  `).all(...params, limit);
  return rows;
}

// Force manuellement l'exclusion (excluded_manual=1) ou l'inclusion (=0) d'un order.
// null = retire l'override manuel. Recalcule immédiatement `excluded` en tenant compte du tag.
function setOrderExclusionManual(shopifyOrderId, manual) {
  if (![null, 0, 1].includes(manual)) throw new Error(`manual doit être null, 0 ou 1 (reçu: ${manual})`);
  const cur = db.prepare(`SELECT tags FROM stock_shopify_orders WHERE shopify_order_id = ?`).get(shopifyOrderId);
  if (!cur) throw new Error(`Commande introuvable: ${shopifyOrderId}`);
  const autoTag = hasAutoExcludeTag(cur.tags);
  let excluded, motif, source;
  if (manual === 1) { excluded = 1; motif = 'manuel'; source = 'manual'; }
  else if (manual === 0) { excluded = 0; motif = null; source = 'manual_include'; }
  else if (autoTag) { excluded = 1; motif = `tag:${autoTag}`; source = 'auto_tag'; }
  else { excluded = 0; motif = null; source = null; }
  db.prepare(`
    UPDATE stock_shopify_orders SET
      excluded_manual = ?, excluded = ?, exclusion_motif = ?, exclusion_source = ?
    WHERE shopify_order_id = ?
  `).run(manual, excluded, motif, source, shopifyOrderId);
  return { shopify_order_id: shopifyOrderId, excluded, excluded_manual: manual, exclusion_motif: motif, exclusion_source: source };
}

// Stats globales exclusions (pour affichage & sync log).
function countOrdersExcluded() {
  return db.prepare(`
    SELECT
      COUNT(*) AS total,
      SUM(CASE WHEN excluded = 1 THEN 1 ELSE 0 END) AS excluded,
      SUM(CASE WHEN excluded = 1 AND exclusion_source = 'auto_tag' THEN 1 ELSE 0 END) AS auto_tag,
      SUM(CASE WHEN excluded_manual IS NOT NULL THEN 1 ELSE 0 END) AS manual_overrides
    FROM stock_shopify_orders
  `).get();
}

// ------------------------ Sync watermark ------------------------
function getSyncWatermark(syncType) {
  return db.prepare(`SELECT * FROM stock_sync_watermark WHERE sync_type = ?`).get(syncType) || null;
}
function setSyncWatermark(syncType, { last_incremental_at = null, last_full_sync_at = null } = {}) {
  const now = Date.now();
  const cur = getSyncWatermark(syncType);
  const next = {
    last_incremental_at: last_incremental_at != null ? last_incremental_at : (cur ? cur.last_incremental_at : null),
    last_full_sync_at: last_full_sync_at != null ? last_full_sync_at : (cur ? cur.last_full_sync_at : null),
  };
  db.prepare(`
    INSERT INTO stock_sync_watermark (sync_type, last_incremental_at, last_full_sync_at, updated_at)
    VALUES (?, ?, ?, ?)
    ON CONFLICT(sync_type) DO UPDATE SET
      last_incremental_at = excluded.last_incremental_at,
      last_full_sync_at = excluded.last_full_sync_at,
      updated_at = excluded.updated_at
  `).run(syncType, next.last_incremental_at, next.last_full_sync_at, now);
  return getSyncWatermark(syncType);
}

// ------------------------ Diagnostics ------------------------
function stats() {
  return {
    referentielSku: countReferentiel(),
    fournisseurs: db.prepare(`SELECT COUNT(*) AS n FROM stock_fournisseurs`).get().n,
    parametresFamille: db.prepare(`SELECT COUNT(*) AS n FROM stock_parametres_famille`).get().n,
    previsionsMensuelles: db.prepare(`SELECT COUNT(*) AS n FROM stock_previsions_mensuelles`).get().n,
    stockActuel: db.prepare(`SELECT COUNT(*) AS n FROM stock_actuel`).get().n,
    bdc: db.prepare(`SELECT COUNT(*) AS n FROM stock_bdc`).get().n,
    bdcEnCours: db.prepare(`SELECT COUNT(*) AS n FROM stock_bdc WHERE statut IN ('envoye','confirme','expedie')`).get().n,
    alertes: db.prepare(`SELECT COUNT(*) AS n FROM stock_alertes_etat`).get().n,
    parametresGlobaux: db.prepare(`SELECT COUNT(*) AS n FROM stock_parametres_globaux`).get().n,
    syncLog: db.prepare(`SELECT COUNT(*) AS n FROM stock_sync_log`).get().n,
    shopifyOrders: db.prepare(`SELECT COUNT(*) AS n FROM stock_shopify_orders`).get().n,
    shopifyOrdersExcluded: db.prepare(`SELECT COUNT(*) AS n FROM stock_shopify_orders WHERE excluded = 1`).get().n,
  };
}

// ------------------------ Internals ------------------------
function safeJson(s) {
  try { return JSON.parse(s); } catch { return null; }
}

module.exports = {
  init,
  // fournisseurs
  upsertFournisseur, getFournisseurById, getFournisseurByNom, listFournisseurs,
  // referentiel
  upsertReferentielSKUBulk, updateReferentielShopify, updateReferentielShopifyTags, updateReferentielOverrides,
  getReferentielSku, listReferentielAll, listReferentielActif, countReferentiel, getSkuByInventoryItemId,
  // parametres famille
  upsertParametreFamille, deleteParametreFamille, getParametreFamille, listParametresFamille,
  // previsions
  upsertPrevisionsMensuellesBulk, getPrevisionsForSku, countPrevisionsForSku, listAllPrevisions,
  // stock actuel
  upsertStockActuelBulk, getStockActuel, listStockActuel,
  // bdc
  BDC_STATUTS, BDC_STATUTS_EN_COURS,
  createBdc, updateBdcMeta, replaceBdcLignes, getBdc, getBdcByNumero, listBdc, listBdcByStatut, listBdcEnCours,
  getBdcLignes, getEnCoursForSku, nextBdcNumero, getBdcLigne, updateBdcLigneOverrides,
  // commandes distributeur
  CD_STATUTS, CD_STATUTS_A_LIVRER,
  createCommandeDistributeur, getCommandeDistributeur, getCommandeDistributeurLignes,
  listCommandesDistributeur, listCommandesDistributeurByStatut, getCommandesDistributeurALivrerForSku,
  updateCommandeDistributeurMeta, marquerCommandeDistributeurLivree, nextCommandeDistributeurNumero,
  // alertes
  upsertAlertesEtatBulk, listAllAlertes, listAlertesByNiveau,
  // parametres globaux
  setParametreGlobal, getParametreGlobal, listParametresGlobaux,
  // sync log
  startSync, finishSync, listRecentSyncLog, listRecentSyncLogByType, countRunningSync, cleanupStaleSyncLog,
  // shopify orders cache + exclusions
  AUTO_EXCLUDE_TAGS, hasAutoExcludeTag,
  upsertShopifyOrdersBulk, recomputePrevisionsMensuellesFromOrders,
  listOrdersForSku, setOrderExclusionManual, countOrdersExcluded,
  // sync watermark
  getSyncWatermark, setSyncWatermark,
  // diagnostics
  stats,
};
