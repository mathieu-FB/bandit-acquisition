// ============================================================
// Serveur MCP — pilotage du dashboard depuis Claude.
//
// Monté sur POST /mcp (transport Streamable HTTP, stateless). Chaque tool
// appelle en loopback une route REST existante avec la clé MCP_API_KEY
// (le middleware d'auth la reconnaît comme admin) : les tools font donc
// exactement ce que fait l'UI, sans dupliquer la logique métier.
//
// Garde-fous : dry-run par défaut sur moteur/seed/notifications, `confirm:true`
// obligatoire sur les actions irréversibles, journal des écritures dans
// la table mcp_audit (GET /api/mcp/audit, tool mcp_audit_get).
// ============================================================

// Le transport du SDK appelle le global Web Crypto (crypto.randomUUID) ;
// il n'existe pas sur Node < 19 (ReferenceError « crypto is not defined »).
if (typeof globalThis.crypto === 'undefined') globalThis.crypto = require('crypto').webcrypto;

const { McpServer } = require('@modelcontextprotocol/sdk/server/mcp.js');
const { StreamableHTTPServerTransport } = require('@modelcontextprotocol/sdk/server/streamableHttp.js');
const { SUPPORTED_PROTOCOL_VERSIONS } = require('@modelcontextprotocol/sdk/types.js');
const { z } = require('zod');

const DATE = z.string().regex(/^\d{4}-\d{2}-\d{2}$/, 'format YYYY-MM-DD')
  .refine(s => !Number.isNaN(Date.parse(s)) && new Date(s).toISOString().slice(0, 10) === s, 'date invalide (YYYY-MM-DD)');
const HEAVY_KEYS = ['daily', 'last30', 'streak', 'weekly', 'charts', 'html', 'details', 'sample'];

function register(app, { port, apiKey, db }) {
  console.log(`[MCP] node ${process.version} — webcrypto ${typeof globalThis.crypto !== 'undefined' ? 'ok' : 'ABSENT'}`);
  db.exec(`CREATE TABLE IF NOT EXISTS mcp_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    tool TEXT NOT NULL,
    args TEXT NOT NULL,
    ok INTEGER NOT NULL,
    summary TEXT,
    via TEXT
  )`);
  // Table créée sans `via` par une version antérieure → migration idempotente.
  try { db.exec(`ALTER TABLE mcp_audit ADD COLUMN via TEXT`); } catch { /* colonne déjà présente */ }
  db.exec(`DELETE FROM mcp_audit WHERE id NOT IN (SELECT id FROM mcp_audit ORDER BY id DESC LIMIT 2000)`);
  const stAudit = {
    insert: db.prepare(`INSERT INTO mcp_audit(ts, tool, args, ok, summary, via) VALUES (?, ?, ?, ?, ?, ?)`),
    list: db.prepare(`SELECT id, ts, tool, args, ok, summary, via FROM mcp_audit ORDER BY id DESC LIMIT ?`),
  };
  function audit(tool, args, ok, summary, via) {
    try { stAudit.insert.run(Date.now(), tool, JSON.stringify(args || {}), ok ? 1 : 0, summary || null, via || null); } catch (e) { console.error('[MCP] audit:', e.message); }
  }

  // ---------- loopback ----------
  async function api(method, path, { query, body } = {}) {
    const url = new URL(path, `http://127.0.0.1:${port}`);
    if (query) for (const [k, v] of Object.entries(query)) {
      if (v === undefined || v === null || v === '') continue;
      url.searchParams.set(k, String(v));
    }
    const res = await fetch(url, {
      method,
      headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json', Accept: 'application/json' },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let json;
    try { json = JSON.parse(text); }
    catch { json = { raw: text.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 200) }; }
    if (!res.ok) throw new Error(`HTTP ${res.status} ${method} ${path} — ${json.error || json.raw || 'réponse vide'}`);
    return json;
  }
  const get = (path, query) => api('GET', path, { query });
  const post = (path, body, query) => api('POST', path, { body, query });
  const put = (path, body) => api('PUT', path, { body });
  const del = (path, body) => api('DELETE', path, { body });

  // ---------- helpers ----------
  function strip(obj, keys = HEAVY_KEYS, depth = 0) {
    if (Array.isArray(obj)) return depth > 3 ? obj : obj.map(x => strip(x, keys, depth + 1));
    if (!obj || typeof obj !== 'object') return obj;
    const out = {};
    for (const [k, v] of Object.entries(obj)) {
      if (keys.includes(k)) { out[k] = Array.isArray(v) ? `[${v.length} éléments masqués — verbose:true pour les voir]` : '[masqué — verbose:true]'; continue; }
      out[k] = depth > 3 ? v : strip(v, keys, depth + 1);
    }
    return out;
  }
  const ok = (data) => ({ content: [{ type: 'text', text: JSON.stringify(data) }] });
  const fail = (msg) => ({ isError: true, content: [{ type: 'text', text: msg }] });
  const needConfirm = (args) => args.confirm === true ? null
    : fail('Action irréversible : demande confirmation à l\'utilisateur puis rappelle ce tool avec confirm:true.');
  const compact = (o) => Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined));

  function buildServer(via) {
    const server = new McpServer(
      { name: 'bandit-acquisition', version: '1.0.0' },
      { instructions: [
        'Dashboard Bandit (French Bandit) : e-commerce, Amazon, B2B, SAV, marge et module Stock & Réappro.',
        'Dates au format YYYY-MM-DD, fuseau Europe/Paris. Montants en € HT sauf mention contraire.',
        'Les tools stock_* d\'écriture modifient la base de prod : résume l\'impact à l\'utilisateur avant d\'écrire.',
        'moteur_run / seed_matrice / notifications sont en dry-run par défaut. Les actions irréversibles exigent confirm:true — ne le passe jamais sans accord explicite de l\'utilisateur.',
      ].join(' ') }
    );

    // Enregistre un tool ; les écritures sont journalisées (succès et échecs).
    function tool(name, description, shape, handler, { write = false } = {}) {
      server.registerTool(name, { description, inputSchema: shape }, async (args) => {
        try {
          const r = await handler(args || {});
          if (write) audit(name, args, !r.isError, r.summary || null, via);
          if (r && r.content) { delete r.summary; return r; }
          return ok(r);
        } catch (e) {
          if (write) audit(name, args, false, e.message, via);
          return fail(`Erreur ${name} : ${e.message}`);
        }
      });
    }
    const okw = (data, summary) => ({ ...ok(data), summary });

    // ==================== PILOTAGE — LECTURE ====================
    tool('cockpit_get', 'Vue cockpit : aujourd\'hui, hier, MTD, QTD pour e-commerce / Amazon / B2B, objectifs, alertes, podium produits. verbose:true pour les séries journalières.',
      { verbose: z.boolean().optional() },
      async ({ verbose }) => { const d = await get('/api/cockpit'); return verbose ? d : strip(d); });

    tool('contribution_get', 'Contribution (CA, COGS, frais, marketing, contribution €/%) par moteur ecom/amazon/b2b + total sur une période.',
      { start: DATE, end: DATE, verbose: z.boolean().optional() },
      async ({ start, end, verbose }) => { const d = await get('/api/contribution', { start, end }); return verbose ? d : strip(d); });

    tool('contribution_amazon_detail', 'Détail du coût produit Amazon par ASIN/SKU (unités, CA HT, coût unitaire, ratio) sur une période.',
      { start: DATE, end: DATE },
      ({ start, end }) => get('/api/contribution/amazon/detail', { start, end }));

    tool('dashboard_ecommerce_get', 'Reporting e-commerce : KPIs Shopify (CA, commandes, panier, repeat), spend/ROAS Meta-Google-TikTok, pays. Défaut : 7 derniers jours. comp_start/comp_end pour une période de comparaison.',
      { start: DATE.optional(), end: DATE.optional(), comp_start: DATE.optional(), comp_end: DATE.optional(), verbose: z.boolean().optional() },
      async ({ verbose, ...q }) => { const d = await get('/api/dashboard', q); return verbose ? d : strip(d); });

    tool('amazon_dashboard_get', 'Dashboard Amazon : KPIs ventes, pub, objectifs, top produits. days=0 → mois en cours ; ou start+end.',
      { days: z.number().int().min(0).optional(), start: DATE.optional(), end: DATE.optional() },
      (q) => get('/api/amazon/dashboard', q));

    tool('amazon_health', 'Diagnostic connecteur Amazon (SP API + Ads) : tokens, appels, état du cache, première erreur.', {},
      () => get('/api/amazon/health'));

    tool('b2b_detail', 'B2B Shopify (commandes tag b2b) : CA HT, COGS, marge par client. include_orders:true pour le détail commandes → produits (volumineux).',
      { start: DATE, end: DATE, include_orders: z.boolean().optional() },
      async ({ start, end, include_orders }) => {
        const d = await get('/api/b2b/shopify-detail', { start, end });
        if (include_orders) return d;
        return { ...d, clients: (d.clients || []).map(({ orders, ...c }) => c) };
      });

    tool('sav_costs', 'Coût SAV (draft orders non-b2b) : COGS par produit, split GSS (tag SAV GSS FRANCE) vs Web.',
      { start: DATE, end: DATE },
      ({ start, end }) => get('/api/sav-costs/detail', { start, end }));

    tool('margin_summary', 'Résumé marge e-commerce sur une période (CA, COGS, couverture coûts, shipping, marketing, contribution).',
      { start: DATE, end: DATE, verbose: z.boolean().optional() },
      async ({ start, end, verbose }) => { const d = await get('/api/margin/summary', { start, end }); return verbose ? d : strip(d); });

    tool('margin_products', 'Marge par type de produit et top produits sur une période ; liste des SKU sans coût (missingCost).',
      { start: DATE, end: DATE, limit: z.number().int().min(1).max(100).optional(), verbose: z.boolean().optional() },
      async ({ verbose, ...q }) => { const d = await get('/api/margin/products', q); return verbose ? d : strip(d); });

    tool('params_get', 'Paramètres de marge (cibles de contribution, frais Amazon, B2B, shipping…) avec libellés.', {}, () => get('/api/params'));
    tool('objectives_get', 'Objectifs CA / ratio marketing / TACOS par moteur et période (mois, trimestre).', {}, () => get('/api/objectives/all'));
    tool('status_get', 'Connecteurs configurés (shopify, meta, google, tiktok, amazon).', {}, () => get('/api/status'));

    tool('meta_creatives', 'Performance Meta par créa (spend, achats, CPA, ROAS, CTR) sur une période.',
      { start: DATE, end: DATE, min_spend: z.number().optional(), audience: z.enum(['all', 'acquisition', 'retargeting']).optional() },
      ({ start, end, min_spend, audience }) => get('/api/meta/creatives', { start, end, min_spend, audience }));

    tool('meta_test_monitor', 'Moniteur des campagnes de test créas [TC] : verdicts KILL / GRADUATE / CONTINUE (sans envoi d\'email).', {},
      () => get('/api/meta/test-monitor'));

    tool('events_get', 'Flux live des dernières commandes / abonnements (id, ts, kind, name, amount, country, source, isNew).',
      { since: z.number().int().optional(), limit: z.number().int().min(1).max(200).optional() },
      (q) => get('/api/events', q));

    tool('mcp_audit_get', 'Journal des écritures effectuées via MCP (tool, args, succès, résumé).',
      { limit: z.number().int().min(1).max(500).optional() },
      ({ limit }) => ({ items: stAudit.list.all(limit || 50).map(r => ({ ...r, args: JSON.parse(r.args), ok: !!r.ok })) }));

    // ==================== STOCK — LECTURE ====================
    tool('stock_stats', 'Compteurs du module stock (SKU référentiel, fournisseurs, BDC en cours, alertes, commandes Shopify…).', {}, () => get('/api/stock/stats'));

    tool('stock_referentiel_list', 'Liste paginée du référentiel SKU (recherche sur sku, nom, cip, ean). include_inactive:true pour inclure les inactifs.',
      { search: z.string().optional(), limit: z.number().int().min(1).max(500).optional(), offset: z.number().int().min(0).optional(), include_inactive: z.boolean().optional() },
      ({ search, limit, offset, include_inactive }) => get('/api/stock/referentiel', { search, limit, offset, actif: include_inactive ? '0' : undefined }));

    tool('stock_referentiel_get', 'Fiche complète d\'un SKU : référentiel, stock actuel, prévisions, en-cours de commande, fournisseur.',
      { sku: z.string() }, ({ sku }) => get(`/api/stock/referentiel/${encodeURIComponent(sku)}`));

    tool('stock_completude', 'Contrôle de complétude des données stock (SKU sans fournisseur, sans lead time, sans coût…), filtrable par sévérité.',
      { severite: z.string().optional() }, ({ severite }) => get('/api/stock/completude', { severite }));

    tool('stock_alertes', 'Alertes réappro. enriched:true → groupées par famille/fournisseur avec montants. niveaux : RUPTURE, CRITIQUE, URGENT, A_COMMANDER, DONNEE_MANQUANTE, OK (CSV).',
      { enriched: z.boolean().optional(), niveaux: z.string().optional(), include_ok: z.boolean().optional() },
      ({ enriched, niveaux, include_ok }) => enriched
        ? get('/api/stock/alertes/enriched', { niveaux, includeOk: include_ok ? '1' : undefined })
        : get('/api/stock/alertes', { niveau: niveaux }));

    tool('stock_synthese_familles', 'Synthèse par famille : niveaux d\'alerte, couverture, montants à commander.', {}, () => get('/api/stock/synthese-familles'));

    tool('stock_moteur_preview', 'Simulation du moteur de réappro pour un SKU : prévision, projection de stock, niveau, proposition de commande.',
      { sku: z.string() }, ({ sku }) => get(`/api/stock/moteur/preview/${encodeURIComponent(sku)}`));

    tool('stock_moteur_comparatif', 'Comparatif moteur vs matrice sur les N SKU les plus représentatifs.',
      { n: z.number().int().min(1).max(100).optional() }, ({ n }) => get('/api/stock/moteur/comparatif', { n }));

    tool('stock_parametres_globaux_get', 'Paramètres globaux du moteur de réappro (clé → valeur).', {}, () => get('/api/stock/parametres-globaux'));
    tool('stock_parametres_famille_get', 'Paramètres par famille/animal (couverture visée, coefficients sécurité/saisonnalité/tendance, MOQ, colisage).', {}, () => get('/api/stock/parametres-famille'));

    tool('stock_fournisseurs_list', 'Liste des fournisseurs.', {}, () => get('/api/stock/fournisseurs'));
    tool('stock_fournisseur_get', 'Fiche fournisseur.', { id: z.number().int() }, ({ id }) => get(`/api/stock/fournisseurs/${id}`));

    tool('stock_bdc_list', 'Bons de commande fournisseur (statuts CSV : brouillon, envoye, confirme, expedie, receptionne, annule).',
      { statuts: z.string().optional(), fournisseur_id: z.number().int().optional() },
      (q) => get('/api/stock/bdc', q));
    tool('stock_bdc_get', 'Détail d\'un BDC avec ses lignes (sku, qté commandée/reçue, PA, ETA ligne).', { id: z.number().int() }, ({ id }) => get(`/api/stock/bdc/${id}`));

    tool('stock_commandes_distributeur_list', 'Commandes distributeur (statuts CSV : a_livrer, livree, annulee).',
      { statuts: z.string().optional() }, (q) => get('/api/stock/commandes-distributeur', q));
    tool('stock_commande_distributeur_get', 'Détail d\'une commande distributeur avec ses lignes.', { id: z.number().int() }, ({ id }) => get(`/api/stock/commandes-distributeur/${id}`));

    tool('stock_sync_log', 'Journal des synchronisations (type ex. shopify_sales, shopify_stock, shopify_variants).',
      { type: z.string().optional(), limit: z.number().int().min(1).max(500).optional() }, (q) => get('/api/stock/sync-log', q));

    tool('stock_orders', 'Commandes Shopify ayant vendu un SKU (avec statut d\'exclusion des prévisions).',
      { sku: z.string(), from_ms: z.number().optional(), to_ms: z.number().optional(), limit: z.number().int().min(1).max(500).optional() },
      ({ sku, from_ms, to_ms, limit }) => get('/api/stock/orders', { sku, fromMs: from_ms, toMs: to_ms, limit }));

    // ==================== STOCK — ÉCRITURE ====================
    tool('stock_parametre_global_set', 'Modifie un paramètre global du moteur. Renvoie ancienne et nouvelle valeur.',
      { key: z.string(), value: z.union([z.string(), z.number()]) },
      async ({ key, value }) => {
        const cur = await get('/api/stock/parametres-globaux');
        const before = (cur.items || []).find(i => i.key === key || i.cle === key);
        const r = await put(`/api/stock/parametres-globaux/${encodeURIComponent(key)}`, { value });
        return okw({ key, before: before ? (before.value ?? before.valeur) : null, after: r.value }, `${key}: ${before ? (before.value ?? before.valeur) : '∅'} → ${r.value}`);
      }, { write: true });

    const familleShape = {
      famille: z.string(), animal: z.string(), shopify_tag_filter: z.string().optional(),
      couverture_visee_jours: z.number().optional(), coeff_securite: z.number().optional(),
      coeff_saisonnalite: z.record(z.number()).nullable().optional(), coeff_tendance: z.number().optional(),
      moq: z.number().nullable().optional(), colisage: z.number().nullable().optional(),
    };
    tool('stock_parametre_famille_set', 'Crée ou met à jour les paramètres d\'une famille/animal (fusion avec l\'existant : seuls les champs fournis changent).',
      familleShape,
      async (args) => {
        const cur = await get('/api/stock/parametres-famille');
        const tag = (args.shopify_tag_filter || '').toLowerCase();
        const existing = (cur.items || []).find(i => i.famille === args.famille && i.animal === args.animal && (i.shopify_tag_filter || '').toLowerCase() === tag) || null;
        const merged = { ...(existing || {}), ...compact(args) };
        const r = await post('/api/stock/parametres-famille', merged);
        return okw({ before: existing, after: r.param }, `${args.famille}/${args.animal}${tag ? '#' + tag : ''} ${existing ? 'mis à jour' : 'créé'}`);
      }, { write: true });

    tool('stock_parametre_famille_delete', 'Supprime les paramètres d\'une famille/animal/tag. Irréversible → confirm:true.',
      { famille: z.string(), animal: z.string(), shopify_tag_filter: z.string(), confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await del('/api/stock/parametres-famille', { famille: args.famille, animal: args.animal, shopify_tag_filter: args.shopify_tag_filter }), `delete ${args.famille}/${args.animal}#${args.shopify_tag_filter}`),
      { write: true });

    tool('stock_referentiel_assign_fournisseur', 'Assigne (ou désassigne avec fournisseur_id:null) un fournisseur par défaut à une liste de SKU (max 200).',
      { skus: z.array(z.string()).min(1).max(200), fournisseur_id: z.number().int().nullable() },
      async ({ skus, fournisseur_id }) => okw(await post('/api/stock/referentiel/assign-fournisseur', { skus, fournisseur_id }), `${skus.length} SKU → fournisseur ${fournisseur_id ?? 'aucun'}`),
      { write: true });

    tool('stock_referentiel_override', 'Modifie les overrides d\'un SKU : fournisseur_defaut_id, moq, colisage (pcs par carton), lead_time_jours, couverture_visee_jours, actif, et les données carton utilisées par la packing list transitaire et les carton marks : carton_poids_brut (kg), carton_longueur/carton_largeur/carton_hauteur (cm). null efface la valeur ; champ absent = inchangé.',
      { sku: z.string(), fournisseur_defaut_id: z.number().int().nullable().optional(), moq: z.number().nullable().optional(), colisage: z.number().nullable().optional(),
        lead_time_jours: z.number().nullable().optional(), couverture_visee_jours: z.number().nullable().optional(), actif: z.boolean().optional(),
        carton_poids_brut: z.number().nullable().optional(), carton_longueur: z.number().nullable().optional(), carton_largeur: z.number().nullable().optional(), carton_hauteur: z.number().nullable().optional() },
      async ({ sku, ...overrides }) => {
        const body = compact({ ...overrides, actif: overrides.actif === undefined ? undefined : (overrides.actif ? 1 : 0) });
        return okw(await put(`/api/stock/referentiel/${encodeURIComponent(sku)}/overrides`, body), `${sku}: ${JSON.stringify(body)}`);
      }, { write: true });

    const fournisseurShape = {
      nom: z.string().optional(), email: z.string().optional(), adresse: z.string().optional(), contact: z.string().optional(),
      devise: z.string().optional(), incoterm: z.string().optional(), conditions_paiement: z.string().optional(), notes: z.string().optional(), actif: z.boolean().optional(),
    };
    tool('stock_fournisseur_create', 'Crée un fournisseur (upsert sur le nom).', { ...fournisseurShape, nom: z.string() },
      async (args) => okw(await post('/api/stock/fournisseurs', compact(args)), `fournisseur ${args.nom}`), { write: true });
    tool('stock_fournisseur_update', 'Met à jour un fournisseur (champs absents inchangés).', { id: z.number().int(), ...fournisseurShape },
      async ({ id, ...rest }) => okw(await put(`/api/stock/fournisseurs/${id}`, compact(rest)), `fournisseur #${id} ${Object.keys(compact(rest)).join(',')}`), { write: true });

    const ligneShape = z.object({ sku: z.string(), qte_commandee: z.number().positive(), qte_recue: z.number().optional(), pa_unitaire: z.number().optional(), devise: z.string().optional() });
    tool('stock_bdc_create', 'Crée un bon de commande fournisseur (statut brouillon par défaut). Renvoie aussi l\'ETA suggérée d\'après les lead times.',
      { fournisseur_id: z.number().int(), lignes: z.array(ligneShape).min(1), nom: z.string().optional(), statut: z.string().optional(),
        date_envoi: z.string().optional(), date_eta: z.string().optional(), date_reception_prevue: z.string().optional(), notes: z.string().optional(), devise: z.string().optional() },
      async (args) => {
        let eta = null;
        try { eta = await post('/api/stock/bdc/preview-eta', { lignes: args.lignes.map(l => ({ sku: l.sku })) }); } catch (e) { eta = { error: e.message }; }
        const r = await post('/api/stock/bdc', compact(args));
        return okw({ bdc: r, eta_preview: eta }, `BDC #${r.id} fournisseur ${args.fournisseur_id}, ${args.lignes.length} lignes`);
      }, { write: true });

    tool('stock_bdc_update', 'Met à jour l\'en-tête d\'un BDC : statut (brouillon|envoye|confirme|expedie|receptionne|annule), dates, notes, nom.',
      { id: z.number().int(), statut: z.string().optional(), date_envoi: z.string().nullable().optional(), date_eta: z.string().nullable().optional(),
        date_reception_prevue: z.string().nullable().optional(), notes: z.string().optional(), nom: z.string().optional() },
      async ({ id, ...rest }) => okw(await put(`/api/stock/bdc/${id}`, compact(rest)), `BDC #${id} ${JSON.stringify(compact(rest))}`), { write: true });

    tool('stock_bdc_lignes_replace', 'Remplace TOUTES les lignes d\'un BDC (brouillon/envoye/confirme uniquement).',
      { id: z.number().int(), lignes: z.array(ligneShape).min(1) },
      async ({ id, lignes }) => okw(await put(`/api/stock/bdc/${id}/lignes`, { lignes }), `BDC #${id} lignes remplacées (${lignes.length})`), { write: true });

    tool('stock_bdc_ligne_update', 'Met à jour une ligne de BDC : ETA ligne (YYYY-MM-DD ou null) et/ou quantité annulée par le fournisseur.',
      { ligne_id: z.number().int(), date_eta_ligne: z.string().nullable().optional(), qte_annulee_fournisseur: z.number().optional() },
      async ({ ligne_id, ...rest }) => okw(await put(`/api/stock/bdc/lignes/${ligne_id}`, rest), `ligne #${ligne_id} ${JSON.stringify(rest)}`), { write: true });

    tool('stock_bdc_preview_eta', 'Suggère une ETA (max des lead times) pour un BDC existant (bdc_id) ou une liste de SKU. apply:true l\'écrit sur le BDC.',
      { bdc_id: z.number().int().optional(), apply: z.boolean().optional(), lignes: z.array(z.object({ sku: z.string() })).optional(), date_reference: z.string().optional() },
      async ({ bdc_id, apply, lignes, date_reference }) => {
        const body = bdc_id ? compact({ bdc_id, apply: apply ? 1 : undefined }) : compact({ lignes, date_reference });
        const r = await post('/api/stock/bdc/preview-eta', body);
        return apply ? okw(r, `ETA ${r.suggested_eta} appliquée sur BDC #${bdc_id}`) : r;
      }, { write: true });

    tool('stock_bdc_receptionner', 'Réceptionne un BDC (mouvement de stock). Lignes non listées = reçues en totalité. Irréversible → confirm:true.',
      { id: z.number().int(), lignes: z.array(z.object({ ligne_id: z.number().int(), qte_recue: z.number() })).optional(), date_reception_reelle: z.string().optional(), confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await post(`/api/stock/bdc/${args.id}/receptionner`, compact({ lignes: args.lignes, date_reception_reelle: args.date_reception_reelle })), `BDC #${args.id} réceptionné`),
      { write: true });

    tool('stock_bdc_annuler', 'Annule un BDC. Irréversible → confirm:true.',
      { id: z.number().int(), confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await post(`/api/stock/bdc/${args.id}/annuler`, {}), `BDC #${args.id} annulé`), { write: true });

    tool('stock_commande_distributeur_update', 'Met à jour une commande distributeur (nom, n° externe, dates, statut a_livrer|livree|annulee, notes).',
      { id: z.number().int(), distributeur_nom: z.string().optional(), numero_externe: z.string().optional(), date_reception_commande: z.string().nullable().optional(),
        date_livraison_prevue: z.string().nullable().optional(), date_livraison_reelle: z.string().nullable().optional(), statut: z.string().optional(), notes: z.string().optional() },
      async ({ id, ...rest }) => okw(await put(`/api/stock/commandes-distributeur/${id}`, compact(rest)), `cmd distributeur #${id} ${JSON.stringify(compact(rest))}`), { write: true });

    tool('stock_commande_distributeur_marquer_livree', 'Marque une commande distributeur livrée. Irréversible → confirm:true.',
      { id: z.number().int(), date_livraison_reelle: z.string().optional(), confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await post(`/api/stock/commandes-distributeur/${args.id}/marquer-livree`, compact({ date_livraison_reelle: args.date_livraison_reelle })), `cmd distributeur #${args.id} livrée`),
      { write: true });

    tool('stock_commande_distributeur_annuler', 'Annule une commande distributeur. Irréversible → confirm:true.',
      { id: z.number().int(), confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await post(`/api/stock/commandes-distributeur/${args.id}/annuler`, {}), `cmd distributeur #${args.id} annulée`), { write: true });

    tool('stock_order_exclude', 'Exclut (manual:1) ou réinclut (manual:0) une commande Shopify des prévisions ; manual:null = retour à la règle automatique. Recalcule les prévisions.',
      { order_id: z.union([z.string(), z.number()]), manual: z.union([z.literal(1), z.literal(0)]).nullable() },
      async ({ order_id, manual }) => okw(await post(`/api/stock/orders/${order_id}/exclude`, { manual }), `commande ${order_id} manual=${manual}`), { write: true });

    tool('stock_moteur_run', 'Lance le moteur de réappro sur tous les SKU. dry_run:true (défaut) ne modifie rien ; dry_run:false écrit les alertes/propositions.',
      { dry_run: z.boolean().optional(), truncate: z.boolean().optional() },
      async ({ dry_run = true, truncate = true }) => {
        const r = await post('/api/stock/moteur/run', undefined, { dryRun: dry_run ? undefined : '0', truncate: truncate ? undefined : '0' });
        return okw(truncate ? strip(r, ['details']) : r, `moteur ${dry_run ? 'DRY-RUN' : 'ÉCRIT'} — ${r.totalSkus} SKU`);
      }, { write: true });

    tool('stock_seed_matrice', 'Importe la matrice produits xlsx déjà uploadée sur le serveur. dry_run:true (défaut) = contrôle sans écriture.',
      { dry_run: z.boolean().optional() },
      async ({ dry_run = true }) => { const r = await post('/api/stock/seed-matrice', undefined, { dryRun: dry_run ? undefined : '0' }); return okw(r, `seed ${dry_run ? 'DRY-RUN' : 'APPLIQUÉ'} — ${r.stats && r.stats.referentielUpserts} SKU`); },
      { write: true });

    tool('stock_sync_shopify', 'Synchronise depuis Shopify : variants, stock, ou sales (ventes mensuelles ; mode full exige from_ym/to_ym, incremental sinon). sales répond 202 → suivre via stock_sync_log.',
      { type: z.enum(['variants', 'stock', 'sales']), force: z.boolean().optional(), mode: z.enum(['full', 'incremental']).optional(), from_ym: z.string().optional(), to_ym: z.string().optional() },
      async ({ type, force, mode, from_ym, to_ym }) => okw(await post('/api/stock/sync-shopify', undefined, { type, force: force ? '1' : undefined, mode, fromYM: from_ym, toYM: to_ym }), `sync shopify ${type}${mode ? ' ' + mode : ''}`),
      { write: true });

    tool('stock_notifications_daily', 'Alertes stock quotidiennes : send:false (défaut) renvoie le sujet et les diffs sans envoyer ; send:true envoie l\'email.',
      { send: z.boolean().optional() },
      async ({ send }) => { const r = await post('/api/stock/notifications/daily', undefined, { send: send ? '1' : undefined }); return okw(strip(r, ['html']), send ? 'email alertes envoyé' : 'dry-run alertes'); },
      { write: true });

    // ==================== STOCK — SUIVI DE COMMANDE FOURNISSEUR ====================
    tool('stock_bdc_suivi_list', 'Suivi des commandes fournisseurs : phase, prochaine action, jours dans la phase, points bloquants, ETA, progression. Triées par urgence. include_archived:true pour les archivées.',
      { include_archived: z.boolean().optional() },
      ({ include_archived }) => get('/api/stock/bdc/suivi', { archived: include_archived ? '1' : undefined }));

    tool('stock_bdc_suivi_get', 'Dossier complet d\'une commande : 7 phases et leurs tâches (todo/done/na), documents, contacts, journal, prochaine action, bloquants, vérification des prix vs référentiel.',
      { id: z.number().int(), verbose: z.boolean().optional() },
      async ({ id, verbose }) => { const d = await get(`/api/stock/bdc/${id}/suivi`); return verbose ? d : { ...d, journal: d.journal.slice(0, 10) }; });

    tool('stock_bdc_valider', 'Valide une commande (acompte payé) : génère la référence CODE-AAMM-NN et passe en phase Acompte. Exige la tâche prix_verifies cochée (ou force:true).',
      { id: z.number().int(), force: z.boolean().optional() },
      async ({ id, force }) => { const r = await post(`/api/stock/bdc/${id}/valider`, { force: !!force }); return okw({ reference: r.bdc.reference, phase: r.phase, prochaine_action: r.prochaine_action }, `BDC #${id} validé → ${r.bdc.reference}`); },
      { write: true });

    tool('stock_bdc_tache_set', 'Coche (done), décoche (todo) ou marque non applicable (na) une tâche du suivi. Codes : prix_verifies, proforma, avis_acompte, infos_distributeur (distributeur), date_fin_production, production_terminee, packing_list, modele_pl_invoice, envoye_transitaire, devis_transitaire, numero_reception_vs (stock), avis_complement, contacts_transitaire, carton_marks, photo_carton_marks, infos_transport, arrivee, reception_vs (stock), reception_elvetis (distributeur), quantites_recues, facture_transitaire, solde_fournisseur, facture_stock, ima. Les tâches « doc » se cochent seules au dépôt du document. Les tâches d\'expédition (modele_pl_invoice, envoye_transitaire, devis_transitaire, numero_reception_vs, contacts_transitaire, infos_transport, facture_transitaire, ima) sont partagées par les commandes d\'une même expédition groupée.',
      { id: z.number().int(), code: z.string(), statut: z.enum(['todo', 'done', 'na']).optional(), note: z.string().optional() },
      async ({ id, code, statut = 'done', note }) => { const r = await post(`/api/stock/bdc/${id}/taches/${encodeURIComponent(code)}`, { statut, note }); return okw({ phase: r.phase, prochaine_action: r.prochaine_action, bloquants: r.bloquants }, `BDC #${id} ${code} → ${statut}`); },
      { write: true });

    tool('stock_bdc_infos_set', 'Renseigne les infos de suivi : type_commande (stock = réception VS | distributeur = drop-ship ELVETIS, jamais via VS), distributeur_nom/distributeur_numero/distributeur_date_livraison, mode_transport (avion|mer), transport_infos, etd, date_eta (date théorique de réception), numero_reception_vs, acompte_montant/acompte_date, complement_montant/complement_date, complement_echeance, date_demande_devis, drive_url, notes. Dates YYYY-MM-DD. Les champs transport (etd, date_eta, numero_reception_vs, transport_infos) sont partagés au niveau de l\'expédition groupée si la commande en fait partie.',
      { id: z.number().int(), type_commande: z.enum(['stock', 'distributeur']).optional(), distributeur_nom: z.string().nullable().optional(), distributeur_numero: z.string().nullable().optional(), distributeur_date_livraison: z.string().nullable().optional(),
        date_fin_production_prevue: z.string().nullable().optional().describe('Fin de production annoncée par le fournisseur (phase Production en cours)'),
        taux_change: z.number().nullable().optional().describe('Taux de la commande : nombre d\'€ pour 1 unité de sa devise (ex. 0.93 pour 1 $). Saisi à la main : n\'est plus remplacé par le taux BCE'),
        acompte_montant_eur: z.number().nullable().optional().describe('Montant réellement débité en € pour l\'acompte (commande en $) → taux réel payé'),
        complement_montant_eur: z.number().nullable().optional().describe('Montant réellement débité en € pour le complément (commande en $)'),
        mode_transport: z.enum(['avion', 'mer']).nullable().optional(), transport_infos: z.string().nullable().optional(), etd: z.string().nullable().optional(), date_eta: z.string().nullable().optional(),
        numero_reception_vs: z.string().nullable().optional(), commande_distributeur_id: z.number().int().nullable().optional(), acompte_montant: z.number().nullable().optional(), acompte_date: z.string().nullable().optional(),
        complement_montant: z.number().nullable().optional(), complement_date: z.string().nullable().optional(), complement_echeance: z.string().nullable().optional(), date_demande_devis: z.string().nullable().optional(), drive_url: z.string().nullable().optional(),
        notes: z.string().nullable().optional().describe('Notes libres sur la commande (remplace le texte existant)') },
      async ({ id, ...rest }) => { const body = compact(rest); const r = await put(`/api/stock/bdc/${id}/infos`, body); return okw({ phase: r.phase, dates: r.dates, prochaine_action: r.prochaine_action }, `BDC #${id} infos ${Object.keys(body).join(',')}`); },
      { write: true });

    tool('stock_bdc_devise_set', 'Change la devise d\'une commande NON validée (EUR ou USD). convertir:true convertit les prix des lignes au taux BCE du jour ; sinon les montants sont gardés tels quels (seule l\'unité change). Le taux BCE est posé sur la commande, puis figé à la validation. Les montants (prix, acompte, complément) se saisissent ensuite dans cette devise.',
      { id: z.number().int(), devise: z.enum(['EUR', 'USD']), convertir: z.boolean().optional() },
      async ({ id, devise, convertir }) => { const r = await put(`/api/stock/bdc/${id}/devise`, { devise, convertir: !!convertir }); return okw({ devise: r.devise, montant_total: r.bdc.montant_total, prix: { nb_alertes: r.prix.nb_alertes } }, `BDC #${id} devise → ${devise}${convertir ? ' (prix convertis)' : ''}`); },
      { write: true });

    tool('stock_bdc_taux_bce', 'Applique le taux BCE du jour à une commande en $ (remplace un taux saisi à la main ou figé).',
      { id: z.number().int() },
      async ({ id }) => { const r = await post(`/api/stock/bdc/${id}/taux/bce`, {}); return okw({ devise: r.devise }, `BDC #${id} taux BCE appliqué`); },
      { write: true });

    tool('stock_bdc_contacts_set', 'Remplace les contacts d\'une commande (role transitaire|fournisseur|entrepot).',
      { id: z.number().int(), contacts: z.array(z.object({ role: z.enum(['transitaire', 'fournisseur', 'entrepot']), nom: z.string().optional(), email: z.string().optional(), tel: z.string().optional() })) },
      async ({ id, contacts }) => { const r = await put(`/api/stock/bdc/${id}/contacts`, { contacts }); return okw({ contacts: r.contacts }, `BDC #${id} ${contacts.length} contact(s)`); },
      { write: true });

    tool('stock_bdc_archiver', 'Archive une commande dont toutes les tâches de réception sont faites ou N/A (force:true sinon). Irréversible → confirm:true.',
      { id: z.number().int(), force: z.boolean().optional(), confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await post(`/api/stock/bdc/${args.id}/archiver`, { force: !!args.force }), `BDC #${args.id} archivé`),
      { write: true });

    tool('stock_bdc_transport_grouper', 'Regroupe deux commandes dans une même expédition (transport groupé, fournisseurs différents autorisés) : la commande `id` rejoint l\'expédition de `avec_bdc_id` (ou en forme une nouvelle). Les tâches, documents, contacts et champs transport deviennent partagés, un seul numéro de réception VS par expédition. Interdit entre un BDC stock et un BDC drop-ship.',
      { id: z.number().int(), avec_bdc_id: z.number().int() },
      async ({ id, avec_bdc_id }) => { const r = await post(`/api/stock/bdc/${id}/transport/grouper`, { avec_bdc_id }); return okw({ transport: r.transport, phase: r.phase, prochaine_action: r.prochaine_action }, `BDC #${id} groupé avec #${avec_bdc_id}`); },
      { write: true });

    tool('stock_bdc_transport_degrouper', 'Retire une commande de son expédition groupée : elle retrouve ses propres tâches/documents/champs transport (copie des valeurs partagées au moment du dégroupage).',
      { id: z.number().int() },
      async ({ id }) => { const r = await post(`/api/stock/bdc/${id}/transport/degrouper`, {}); return okw({ transport: r.transport, phase: r.phase, prochaine_action: r.prochaine_action }, `BDC #${id} dégroupé`); },
      { write: true });

    tool('stock_bdc_generer_pl_invoice', 'Remplit le template transitaire (Sparx) : feuilles Packing List + Commercial Invoice, un classeur par fournisseur de l\'expédition (toutes les commandes du groupe), site de livraison LEMPDES (stock VS) ou DOMLOUP (drop-ship). Les classeurs générés précédemment sont remplacés ; stockés comme documents « modele_pl_invoice » (coche la tâche, part sur Drive). Renvoie les SKU aux données manquantes (désignation EN, HS code, origine, colisage, poids brut carton, dimensions carton) à compléter via stock_referentiel_override.',
      { id: z.number().int() },
      async ({ id }) => { const r = await post(`/api/stock/bdc/${id}/documents/generer/pl-invoice`, {}); return okw({ fichiers: r.fichiers, nb_lignes: r.nb_lignes, site: r.site, totaux: r.totaux, commandes: r.commandes, manques: r.manques }, `BDC #${id} PL+invoice : ${r.fichiers.length} classeur(s), ${r.nb_lignes} lignes`); },
      { write: true });

    tool('stock_bdc_packing_list_extraire', 'Lit avec Claude les packing lists fournisseur déposées dans le dossier (PDF, Excel ou image) et renvoie par SKU : cartons, pcs/carton, poids brut/net carton, dimensions, HS code, origine (+ lignes non rapprochées). Résultat en cache par document ; force:true relit. Les champs vides du référentiel sont complétés. Utilisé automatiquement par la génération PL+invoice et carton marks.',
      { id: z.number().int(), force: z.boolean().optional() },
      async ({ id, force }) => okw(await post(`/api/stock/bdc/${id}/packing-list/extraire`, {}, { force: force ? '1' : undefined }), `BDC #${id} packing list lue`),
      { write: true });

    tool('stock_bdc_generer_carton_marks', 'Génère les carton marks depuis le template Word : un document par SKU de la commande, une page par carton (CARTON No. i / N), photo produit Shopify, code-barres EAN-13, CIP, qté par carton, poids net/brut, dimensions carton. Les documents générés précédemment sont remplacés ; stockés comme documents « carton_marks » (coche la tâche). Renvoie les SKU aux données manquantes (colisage, poids, dimensions carton, EAN-13, CIP, photo).',
      { id: z.number().int() },
      async ({ id }) => { const r = await post(`/api/stock/bdc/${id}/documents/generer/carton-marks`, {}); return okw({ fichiers: r.fichiers, nb_documents: r.nb_documents, pages: r.pages, manques: r.manques }, `BDC #${id} carton marks : ${r.nb_documents} document(s), ${r.pages} page(s)`); },
      { write: true });

    tool('stock_mails_status', 'Configuration des mails du suivi de commande : SendGrid configuré ?, expéditeur, reply-to, copie, signature, modèles disponibles.', {},
      () => get('/api/stock/mails/status'));

    tool('stock_bdc_mail_preview', 'Aperçu d\'un mail pré-rempli depuis le dossier : destinataires (contacts du dossier / paramètres), sujet, corps, pièces jointes proposées (documents du dossier), avertissements (contact manquant, document absent, déjà envoyé). Modèles : demande_devis_transitaire, relance_devis_transitaire, numero_reception_vs (stock), carton_marks_fournisseur, relance_photo_carton_marks, avis_livraison_distributeur (drop-ship), libre.',
      { id: z.number().int(), template: z.string() },
      ({ id, template }) => get(`/api/stock/bdc/${id}/mails/preview`, { template }));

    tool('stock_bdc_mail_send', 'Envoie un mail (SendGrid) depuis le dossier de commande, pièces jointes = documents du dossier (doc_ids). Les champs omis (to, cc, subject, body, doc_ids) sont repris de l\'aperçu du modèle. Un mail part réellement vers un tiers → confirm:true obligatoire après validation du contenu par l\'utilisateur. Les mails d\'expédition sont rattachés à la commande porteuse ; demande_devis_transitaire coche « envoyé au transitaire ».',
      { id: z.number().int(), template: z.string(), to: z.array(z.string()).optional(), cc: z.array(z.string()).optional(), subject: z.string().optional(), body: z.string().optional(), doc_ids: z.array(z.number().int()).optional(), confirm: z.boolean().optional() },
      async (args) => {
        const nc = needConfirm(args); if (nc) return nc;
        let { id, template, to, cc, subject, body, doc_ids } = args;
        if (!to || !subject || !body || !doc_ids) {
          const pv = await get(`/api/stock/bdc/${id}/mails/preview`, { template });
          to = to || pv.to; cc = cc || pv.cc; subject = subject || pv.subject; body = body || pv.body;
          doc_ids = doc_ids || pv.attachments.filter(a => a.selected).map(a => a.doc_id);
        }
        const r = await post(`/api/stock/bdc/${id}/mails/send`, { template, to, cc, subject, body, doc_ids });
        return okw({ mail: r.mail, phase: r.suivi.phase, prochaine_action: r.suivi.prochaine_action }, `BDC #${id} mail ${template} → ${r.mail.to.join(', ')}`);
      },
      { write: true });

    tool('stock_bdc_digest', 'Digest des points bloquants sur les commandes fournisseurs en cours (envoyé automatiquement chaque matin s\'il y en a) : send:false (défaut) renvoie le sujet et les commandes concernées sans envoyer ; send:true envoie l\'email au destinataire des alertes.',
      { send: z.boolean().optional() },
      async ({ send }) => { const r = await post('/api/stock/suivi/digest', undefined, { send: send ? '1' : undefined }); return okw(strip(r, ['html']), send ? 'digest envoyé' : 'dry-run digest'); },
      { write: true });

    tool('stock_b2b_drafts_status', 'Sorties B2B depuis Shopify : drafts B2B ouverts synchronisés en commandes distributeur « à livrer » (lues par le moteur de réappro), délai de livraison paramétré (b2b_draft_delai_j), dernière synchro, commandes manuelles restantes.', {},
      () => get('/api/stock/b2b-drafts/status'));

    tool('stock_b2b_drafts_sync', 'Synchronise les drafts Shopify B2B ouverts (tag b2b sur le draft ou le client) avec les commandes distributeur : création / mise à jour des lignes, draft complété → livrée, draft supprimé → annulée. dry_run:true (défaut) ne modifie rien et renvoie ce qui changerait.',
      { dry_run: z.boolean().optional() },
      async ({ dry_run = true }) => { const r = await post('/api/stock/b2b-drafts/sync', undefined, { dry: dry_run ? '1' : undefined }); return okw(r, r.ok ? `drafts B2B ${dry_run ? '(dry-run) ' : ''}+${r.created} ~${r.updated} livrées ${r.livrees} annulées ${r.annulees}` : r.reason); },
      { write: true });

    tool('stock_bdc_purge', 'Supprime DÉFINITIVEMENT toutes les commandes fournisseurs sauf celles listées dans keep (références ou numéros) : lignes, tâches, documents, contacts, journal, mails. Sans confirm:true → aperçu seulement (liste des commandes gardées / supprimées). Les dossiers Drive ne sont pas touchés.',
      { keep: z.array(z.string()).min(1), confirm: z.boolean().optional() },
      async ({ keep, confirm }) => {
        const apercu = await get('/api/stock/bdc-purge', { keep: keep.join(',') });
        if (!confirm) return { ...apercu, note: `Aperçu : ${apercu.nb} commande(s) seraient supprimée(s). Demande confirmation à l'utilisateur puis rappelle avec confirm:true.` };
        return okw(await post('/api/stock/bdc-purge', { keep, confirm: true }), `purge : ${apercu.nb} commande(s) supprimée(s), gardées ${keep.join(', ')}`);
      },
      { write: true });

    tool('drive_status', 'État de la connexion Google Drive (synchro des dossiers de commande) : configuré, connecté, compte, dossier racine, dernière erreur.', {},
      () => get('/api/drive/status'));

    tool('stock_bdc_drive_sync', 'Force la synchronisation Drive d\'une commande validée : crée le dossier FOURNISSEUR/COMMANDES/AAAA-MM-DD - REF si besoin et envoie les documents non encore synchronisés.',
      { id: z.number().int() },
      async ({ id }) => { const r = await post(`/api/stock/bdc/${id}/drive/sync`, {}); return okw({ folder_url: r.folder_url, uploaded: r.uploaded, errors: r.errors, skipped: r.skipped }, `BDC #${id} drive sync : ${r.uploaded || 0} envoyé(s), ${r.errors || 0} erreur(s)`); },
      { write: true });

    // ==================== HORS STOCK — ÉCRITURE ====================
    tool('params_set', 'Modifie des paramètres de marge (clés : ecom_target_pct, amazon_target_pct, amazon_fee_pct, amazon_ship_per_unit, b2b_target_pct, b2b_ship_pct, shipping_surcharge_pct, packaging_per_order, marketing_includes_freelance, cost_fallback_default…). Renvoie le diff.',
      { params: z.record(z.number()) },
      async ({ params }) => {
        const before = (await get('/api/params')).params || {};
        const r = await put('/api/params', params);
        const diff = Object.fromEntries(Object.keys(params).map(k => [k, { before: before[k], after: r.params[k] }]));
        return okw({ diff, params: r.params }, Object.entries(diff).map(([k, v]) => `${k}: ${v.before} → ${v.after}`).join(', '));
      }, { write: true });

    tool('objectives_set', 'Crée/met à jour des objectifs (upsert, rien n\'est supprimé). scope ecom|amazon|b2b, period YYYY-MM ou YYYY-Qn, metric ca|ratio|tacos.',
      { objectives: z.array(z.object({ scope: z.enum(['ecom', 'amazon', 'b2b']), period: z.string(), metric: z.enum(['ca', 'ratio', 'tacos']), target: z.number() })).min(1) },
      async ({ objectives }) => okw(await put('/api/objectives/all', { objectives }), objectives.map(o => `${o.scope} ${o.period} ${o.metric}=${o.target}`).join(', ')),
      { write: true });

    tool('cache_purge_range', 'Purge le cache journalier du reporting sur une plage (forcera un re-fetch Shopify/Meta/Google/TikTok). confirm:true requis.',
      { start: DATE, end: DATE, confirm: z.boolean().optional() },
      async (args) => needConfirm(args) || okw(await get('/api/cache/purge-range', { start: args.start, end: args.end }), `purge ${args.start}→${args.end}`),
      { write: true });

    return server;
  }

  // ---------- transport (stateless : un serveur + un transport par requête) ----------
  // Trace par requête (une ligne) : indispensable pour diagnostiquer un client
  // distant (claude.ai) dont on ne voit pas les requêtes.
  function traceRequest(req, res) {
    const via = req.authVia || (req.viaApiKey ? 'apikey' : 'none');
    const body = req.body && typeof req.body === 'object' ? req.body : {};
    const rpc = Array.isArray(body) ? body.map(b => b.method).join('+') : (body.method || '-');
    const t0 = Date.now();
    res.on('finish', () => console.log(`[MCP] ${req.method} /mcp via=${via} rpc=${rpc} accept="${req.headers.accept || ''}" ct="${req.headers['content-type'] || ''}" session=${req.headers['mcp-session-id'] || '-'} → ${res.statusCode} (${Date.now() - t0}ms)`));
  }

  // Le schéma JSON-RPC du SDK est strict : un champ de premier niveau inconnu
  // (ex. ajouté par un client comme claude.ai) → 400 "Invalid JSON-RPC message".
  // On ne garde que les champs du standard et on journalise ce qu'on retire.
  const RPC_KEYS = new Set(['jsonrpc', 'id', 'method', 'params', 'result', 'error']);
  const unsupportedPvSeen = new Set();
  function sanitizeRpc(body) {
    const one = (m) => {
      if (!m || typeof m !== 'object' || Array.isArray(m)) return m;
      const extra = Object.keys(m).filter(k => !RPC_KEYS.has(k));
      if (!extra.length && m.jsonrpc === '2.0') return m;
      if (extra.length) console.warn(`[MCP] champs JSON-RPC inconnus retirés (${m.method || 'réponse'}): ${extra.join(', ')}`);
      const out = {};
      for (const k of RPC_KEYS) if (k in m) out[k] = m[k];
      if (out.jsonrpc !== '2.0') { console.warn(`[MCP] jsonrpc="${m.jsonrpc}" forcé à "2.0"`); out.jsonrpc = '2.0'; }
      return out;
    };
    return Array.isArray(body) ? body.map(one) : one(body);
  }

  app.post('/mcp', async (req, res) => {
    traceRequest(req, res);
    if (req.body && typeof req.body === 'object') req.body = sanitizeRpc(req.body);
    // Un client peut annoncer une révision de protocole plus récente que le SDK
    // (claude.ai : 2026-07-28) ; le SDK répondrait 400. Sans en-tête, il
    // retombe sur la version négociée à l'initialize — on retire l'en-tête.
    const pv = req.headers['mcp-protocol-version'];
    if (pv && !SUPPORTED_PROTOCOL_VERSIONS.includes(pv)) {
      if (!unsupportedPvSeen.has(pv)) { unsupportedPvSeen.add(pv); console.warn(`[MCP] MCP-Protocol-Version ${pv} non supporté par le SDK — en-tête ignoré (négocié: ${SUPPORTED_PROTOCOL_VERSIONS[0]})`); }
      delete req.headers['mcp-protocol-version'];
      // L'adaptateur Node du SDK (@hono/node-server) reconstruit les en-têtes
      // depuis req.rawHeaders : il faut retirer la paire là aussi.
      if (Array.isArray(req.rawHeaders)) {
        const kept = [];
        for (let i = 0; i < req.rawHeaders.length; i += 2) {
          if (String(req.rawHeaders[i]).toLowerCase() !== 'mcp-protocol-version') kept.push(req.rawHeaders[i], req.rawHeaders[i + 1]);
        }
        req.rawHeaders = kept;
      }
    }
    // Le SDK exige Accept: application/json ET text/event-stream (406 sinon) ;
    // on complète un Accept incomplet plutôt que de refuser le client.
    const accept = String(req.headers.accept || '');
    if (!accept.includes('application/json') || !accept.includes('text/event-stream')) req.headers.accept = 'application/json, text/event-stream';
    const server = buildServer(req.authVia || (req.viaApiKey ? 'apikey' : 'unknown'));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    // Le SDK signale par onerror la raison exacte de chaque 4xx qu'il produit.
    transport.onerror = (e) => console.error('[MCP] transport:', e && e.message);
    // Capture du corps des réponses d'erreur (claude.ai ne nous le montre pas).
    const chunks = [];
    const origWrite = res.write.bind(res), origEnd = res.end.bind(res);
    res.write = (c, ...a) => { if (res.statusCode >= 400 && c) chunks.push(Buffer.from(c)); return origWrite(c, ...a); };
    res.end = (c, ...a) => { if (res.statusCode >= 400 && c && typeof c !== 'function') chunks.push(Buffer.from(c)); if (res.statusCode >= 400) console.error(`[MCP] réponse ${res.statusCode}:`, Buffer.concat(chunks).toString('utf8').slice(0, 300)); return origEnd(c, ...a); };
    res.on('close', () => { transport.close().catch(() => {}); server.close().catch(() => {}); });
    try {
      await server.connect(transport);
      await transport.handleRequest(req, res, req.body);
    } catch (e) {
      console.error('[MCP] request error:', e.message);
      if (!res.headersSent) res.status(500).json({ jsonrpc: '2.0', error: { code: -32603, message: 'Internal error' }, id: null });
    }
  });
  const notAllowed = (req, res) => { traceRequest(req, res); res.status(405).json({ jsonrpc: '2.0', error: { code: -32000, message: 'Method not allowed (stateless MCP)' }, id: null }); };
  // GET /mcp : flux SSE inerte (keep-alive) plutôt que 405. Sans session, le
  // serveur n'a rien à pousser, mais certains clients distants ouvrent ce
  // flux après l'initialize et traitent un 405 comme une panne.
  app.get('/mcp', (req, res) => {
    traceRequest(req, res);
    res.status(200).set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.flushHeaders();
    res.write(': ok\n\n');
    const ka = setInterval(() => { try { res.write(': keepalive\n\n'); } catch { /* fermé */ } }, 25000);
    req.on('close', () => clearInterval(ka));
  });
  app.delete('/mcp', notAllowed);

  app.get('/api/mcp/audit', (req, res) => {
    if (req.userRole !== 'admin') return res.status(403).json({ error: 'Accès admin requis' });
    const limit = Math.min(500, Math.max(1, parseInt(req.query.limit, 10) || 50));
    res.json({ items: stAudit.list.all(limit).map(r => ({ ...r, args: JSON.parse(r.args), ok: !!r.ok })) });
  });
}

module.exports = { register };
