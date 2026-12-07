// ============================================================
// MARGIN MODULE — coût produit, lignes de commande, transport estimé,
// contribution par moteur, paramètres et objectifs en base, flux d'événements.
// Partage la connexion SQLite de cache.js (init APRÈS cache.init()).
// ============================================================
const path = require('path');
const cache = require('./cache');

const TARIFFS = require('./config/shipping-tariffs.json');

let db = null;
let st = null;

const SCHEMA = `
CREATE TABLE IF NOT EXISTS margin_product_costs (
  variant_id TEXT PRIMARY KEY,
  product_id TEXT,
  sku TEXT,
  product_type TEXT,
  product_title TEXT,
  variant_title TEXT,
  unit_cost REAL,
  source TEXT,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mpc_sku ON margin_product_costs(sku);
CREATE INDEX IF NOT EXISTS idx_mpc_product ON margin_product_costs(product_id);

CREATE TABLE IF NOT EXISTS margin_orders (
  order_id TEXT PRIMARY KEY,
  day TEXT NOT NULL,
  name TEXT,
  created_at TEXT,
  source TEXT,
  country TEXT,
  carrier TEXT,
  carrier_title TEXT,
  weight_g INTEGER,
  financial_status TEXT,
  net_sales_ht REAL NOT NULL DEFAULT 0,
  shipping_charged_ht REAL NOT NULL DEFAULT 0,
  shipping_cost REAL NOT NULL DEFAULT 0,
  cogs REAL NOT NULL DEFAULT 0,
  units INTEGER NOT NULL DEFAULT 0,
  units_costed INTEGER NOT NULL DEFAULT 0,
  customer_id TEXT,
  is_new INTEGER,
  landing_site TEXT,
  referring_site TEXT,
  utm_source TEXT,
  utm_medium TEXT,
  utm_campaign TEXT,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mo_day ON margin_orders(day);

CREATE TABLE IF NOT EXISTS margin_order_lines (
  line_id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  day TEXT NOT NULL,
  sku TEXT,
  variant_id TEXT,
  product_id TEXT,
  product_type TEXT,
  title TEXT,
  variant_title TEXT,
  qty INTEGER NOT NULL DEFAULT 0,
  qty_refunded INTEGER NOT NULL DEFAULT 0,
  net_ht REAL NOT NULL DEFAULT 0,
  unit_cost REAL,
  cost_source TEXT
);
CREATE INDEX IF NOT EXISTS idx_mol_day ON margin_order_lines(day);
CREATE INDEX IF NOT EXISTS idx_mol_type ON margin_order_lines(product_type);
CREATE INDEX IF NOT EXISTS idx_mol_order ON margin_order_lines(order_id);

CREATE TABLE IF NOT EXISTS margin_params (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS margin_objectives (
  scope TEXT NOT NULL,
  period TEXT NOT NULL,
  metric TEXT NOT NULL,
  target REAL NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (scope, period, metric)
);

CREATE TABLE IF NOT EXISTS margin_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  kind TEXT NOT NULL,
  ref TEXT UNIQUE,
  payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mev_ts ON margin_events(ts);
`;

// ------------------------------------------------------------
// Paramètres (valeurs par défaut = règles données par Mathieu)
// ------------------------------------------------------------
const PARAM_DEFAULTS = {
  ecom_target_pct: 19,          // il doit rester 19 % du CA e-commerce
  amazon_target_pct: 14,        // 14 % du CA Amazon
  amazon_fee_pct: 18.6,         // frais Amazon (commission) en % du CA
  amazon_ship_per_unit: 4.5,    // frais d'expédition Amazon par unité (à caler)
  b2b_target_pct: 28,           // 28 % du CA B2B
  b2b_cost_factor: 1.09 / 1.18, // coût produit × 1,09 / 1,18
  b2b_ship_pct: 12,             // expédition B2B ≈ 12 % du facturé (palettes)
  b2b_cogs_ratio: 0,            // 0 = ratio coût produit / CA observé sur l'e-commerce
  shipping_surcharge_pct: 0,    // surcharge carburant éventuelle
  packaging_per_order: 0,       // coût emballage par colis (optionnel)
  marketing_includes_freelance: 1,
  cost_fallback_default: 0,     // coût par défaut (€) quand aucun coût connu, 0 = ignoré
};
const PARAM_LABELS = {
  ecom_target_pct: 'E-commerce · contribution cible (% du CA)',
  amazon_target_pct: 'Amazon · contribution cible (% du CA)',
  amazon_fee_pct: 'Amazon · frais plateforme (% du CA)',
  amazon_ship_per_unit: 'Amazon · frais d\'expédition par unité (€)',
  b2b_target_pct: 'B2B · contribution cible (% du CA)',
  b2b_cost_factor: 'B2B · coefficient sur le coût produit (1,09 / 1,18)',
  b2b_ship_pct: 'B2B · expédition (% du facturé)',
  b2b_cogs_ratio: 'B2B · coût produit (% du CA, 0 = ratio e-commerce)',
  shipping_surcharge_pct: 'Transport · surcharge (%)',
  packaging_per_order: 'Transport · emballage par colis (€)',
  marketing_includes_freelance: 'Marketing · inclure le freelance (1/0)',
  cost_fallback_default: 'Coût produit par défaut si inconnu (€)',
};

function init() {
  db = cache.getDb();
  db.exec(SCHEMA);
  try { db.exec(`ALTER TABLE margin_product_costs ADD COLUMN image_url TEXT`); } catch (e) { /* colonne déjà présente */ }
  st = {
    getParam: db.prepare(`SELECT value FROM margin_params WHERE key = ?`),
    setParam: db.prepare(`INSERT INTO margin_params(key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`),
    allParams: db.prepare(`SELECT key, value FROM margin_params`),
    upsertCost: db.prepare(`INSERT INTO margin_product_costs(variant_id, product_id, sku, product_type, product_title, variant_title, unit_cost, source, updated_at, image_url)
      VALUES (@variant_id, @product_id, @sku, @product_type, @product_title, @variant_title, @unit_cost, @source, @updated_at, @image_url)
      ON CONFLICT(variant_id) DO UPDATE SET product_id = excluded.product_id, sku = excluded.sku, product_type = excluded.product_type, product_title = excluded.product_title,
        variant_title = excluded.variant_title, unit_cost = excluded.unit_cost, source = excluded.source, updated_at = excluded.updated_at, image_url = excluded.image_url`),
    imageByProduct: db.prepare(`SELECT image_url FROM margin_product_costs WHERE product_id = ? AND image_url IS NOT NULL LIMIT 1`),
    imageCount: db.prepare(`SELECT COUNT(*) AS n FROM margin_product_costs WHERE image_url IS NOT NULL`),
    costByVariant: db.prepare(`SELECT unit_cost, source, product_type, sku FROM margin_product_costs WHERE variant_id = ?`),
    costBySku: db.prepare(`SELECT unit_cost, source, product_type FROM margin_product_costs WHERE sku = ? AND unit_cost > 0 ORDER BY updated_at DESC LIMIT 1`),
    typeByProduct: db.prepare(`SELECT product_type FROM margin_product_costs WHERE product_id = ? AND product_type IS NOT NULL LIMIT 1`),
    costStats: db.prepare(`SELECT COUNT(*) AS n, SUM(CASE WHEN unit_cost > 0 THEN 1 ELSE 0 END) AS with_cost, MAX(updated_at) AS last FROM margin_product_costs`),
    hasOrder: db.prepare(`SELECT order_id FROM margin_orders WHERE order_id = ?`),
    earlierOrder: db.prepare(`SELECT 1 FROM margin_orders WHERE customer_id = ? AND created_at < ? AND order_id != ? LIMIT 1`),
    upsertOrder: db.prepare(`INSERT INTO margin_orders(order_id, day, name, created_at, source, country, carrier, carrier_title, weight_g, financial_status, net_sales_ht, shipping_charged_ht, shipping_cost, cogs, units, units_costed, customer_id, is_new, landing_site, referring_site, utm_source, utm_medium, utm_campaign, updated_at)
      VALUES (@order_id, @day, @name, @created_at, @source, @country, @carrier, @carrier_title, @weight_g, @financial_status, @net_sales_ht, @shipping_charged_ht, @shipping_cost, @cogs, @units, @units_costed, @customer_id, @is_new, @landing_site, @referring_site, @utm_source, @utm_medium, @utm_campaign, @updated_at)
      ON CONFLICT(order_id) DO UPDATE SET day = excluded.day, name = excluded.name, created_at = excluded.created_at, source = excluded.source, country = excluded.country, carrier = excluded.carrier, carrier_title = excluded.carrier_title,
        weight_g = excluded.weight_g, financial_status = excluded.financial_status, net_sales_ht = excluded.net_sales_ht, shipping_charged_ht = excluded.shipping_charged_ht, shipping_cost = excluded.shipping_cost, cogs = excluded.cogs,
        units = excluded.units, units_costed = excluded.units_costed, customer_id = excluded.customer_id, is_new = excluded.is_new, landing_site = excluded.landing_site, referring_site = excluded.referring_site,
        utm_source = excluded.utm_source, utm_medium = excluded.utm_medium, utm_campaign = excluded.utm_campaign, updated_at = excluded.updated_at`),
    deleteLines: db.prepare(`DELETE FROM margin_order_lines WHERE order_id = ?`),
    insertLine: db.prepare(`INSERT OR REPLACE INTO margin_order_lines(line_id, order_id, day, sku, variant_id, product_id, product_type, title, variant_title, qty, qty_refunded, net_ht, unit_cost, cost_source)
      VALUES (@line_id, @order_id, @day, @sku, @variant_id, @product_id, @product_type, @title, @variant_title, @qty, @qty_refunded, @net_ht, @unit_cost, @cost_source)`),
    daily: db.prepare(`SELECT day, COUNT(*) AS orders, SUM(net_sales_ht) AS ca, SUM(shipping_charged_ht) AS ship_rev, SUM(shipping_cost) AS ship_cost, SUM(cogs) AS cogs, SUM(units) AS units, SUM(units_costed) AS units_costed,
        SUM(CASE WHEN is_new = 1 THEN 1 ELSE 0 END) AS new_customers
      FROM margin_orders WHERE day BETWEEN ? AND ? AND financial_status != 'voided' GROUP BY day ORDER BY day`),
    byType: db.prepare(`SELECT COALESCE(NULLIF(product_type,''), 'Non défini') AS type, SUM(qty - qty_refunded) AS units, SUM(net_ht) AS ca,
        SUM(CASE WHEN unit_cost IS NOT NULL THEN (qty - qty_refunded) * unit_cost ELSE 0 END) AS cogs,
        SUM(CASE WHEN unit_cost IS NOT NULL THEN qty - qty_refunded ELSE 0 END) AS units_costed
      FROM margin_order_lines WHERE day BETWEEN ? AND ? GROUP BY type ORDER BY ca DESC`),
    byProduct: db.prepare(`SELECT product_id, MAX(title) AS title, COALESCE(NULLIF(product_type,''), 'Non défini') AS type, SUM(qty - qty_refunded) AS units, SUM(net_ht) AS ca,
        SUM(CASE WHEN unit_cost IS NOT NULL THEN (qty - qty_refunded) * unit_cost ELSE 0 END) AS cogs,
        SUM(CASE WHEN unit_cost IS NOT NULL THEN qty - qty_refunded ELSE 0 END) AS units_costed
      FROM margin_order_lines WHERE day BETWEEN ? AND ? GROUP BY product_id ORDER BY (SUM(net_ht) - SUM(CASE WHEN unit_cost IS NOT NULL THEN (qty - qty_refunded) * unit_cost ELSE 0 END)) DESC LIMIT ?`),
    bySku: db.prepare(`SELECT sku, MAX(title) AS title, MAX(variant_title) AS variant_title, COALESCE(NULLIF(product_type,''), 'Non défini') AS type, SUM(qty - qty_refunded) AS units, SUM(net_ht) AS ca,
        SUM(CASE WHEN unit_cost IS NOT NULL THEN (qty - qty_refunded) * unit_cost ELSE 0 END) AS cogs, MAX(unit_cost) AS unit_cost, MAX(cost_source) AS cost_source
      FROM margin_order_lines WHERE day BETWEEN ? AND ? GROUP BY sku ORDER BY ca DESC LIMIT ?`),
    weeklyByType: db.prepare(`SELECT COALESCE(NULLIF(product_type,''), 'Non défini') AS type, day, SUM(net_ht) AS ca,
        SUM(CASE WHEN unit_cost IS NOT NULL THEN (qty - qty_refunded) * unit_cost ELSE 0 END) AS cogs, SUM(qty - qty_refunded) AS units
      FROM margin_order_lines WHERE day BETWEEN ? AND ? GROUP BY type, day`),
    missingCost: db.prepare(`SELECT sku, MAX(title) AS title, MAX(variant_title) AS variant_title, SUM(qty) AS units, SUM(net_ht) AS ca
      FROM margin_order_lines WHERE day BETWEEN ? AND ? AND (unit_cost IS NULL OR unit_cost <= 0) GROUP BY sku ORDER BY ca DESC LIMIT ?`),
    recentOrders: db.prepare(`SELECT order_id, day, name, created_at, source, country, net_sales_ht, cogs, shipping_cost, units, is_new FROM margin_orders ORDER BY created_at DESC LIMIT ?`),
    linesForOrder: db.prepare(`SELECT title, variant_title, qty FROM margin_order_lines WHERE order_id = ?`),
    addEvent: db.prepare(`INSERT OR IGNORE INTO margin_events(ts, kind, ref, payload) VALUES (?, ?, ?, ?)`),
    eventsSince: db.prepare(`SELECT id, ts, kind, payload FROM margin_events WHERE id > ? ORDER BY id DESC LIMIT ?`),
    lastEvents: db.prepare(`SELECT id, ts, kind, payload FROM margin_events ORDER BY id DESC LIMIT ?`),
    pruneEvents: db.prepare(`DELETE FROM margin_events WHERE ts < ?`),
    setObjective: db.prepare(`INSERT INTO margin_objectives(scope, period, metric, target, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(scope, period, metric) DO UPDATE SET target = excluded.target, updated_at = excluded.updated_at`),
    allObjectives: db.prepare(`SELECT scope, period, metric, target FROM margin_objectives ORDER BY scope, period, metric`),
    countObjectives: db.prepare(`SELECT COUNT(*) AS n FROM margin_objectives`),
  };
  // valeurs par défaut des paramètres
  const now = Date.now();
  for (const [k, v] of Object.entries(PARAM_DEFAULTS)) {
    if (!st.getParam.get(k)) st.setParam.run(k, String(v), now);
  }
  console.log('[Margin] Initialized (tables margin_*)');
}

// ------------------------------------------------------------
// Paramètres
// ------------------------------------------------------------
function getParams() {
  const out = { ...PARAM_DEFAULTS };
  for (const r of st.allParams.all()) out[r.key] = parseFloat(r.value);
  return out;
}
function setParams(obj) {
  const now = Date.now();
  for (const [k, v] of Object.entries(obj || {})) {
    if (!(k in PARAM_DEFAULTS)) continue;
    const n = parseFloat(v);
    if (Number.isFinite(n)) st.setParam.run(k, String(n), now);
  }
  return getParams();
}

// ------------------------------------------------------------
// Objectifs en base (seed depuis les constantes du serveur)
// ------------------------------------------------------------
function seedObjectives({ OBJECTIVES, AMAZON_OBJECTIVES, B2B_OBJECTIVES }) {
  if (st.countObjectives.get().n > 0) return;
  const now = Date.now();
  const tx = db.transaction(() => {
    for (const [year, qs] of Object.entries(OBJECTIVES || {})) {
      for (const [q, obj] of Object.entries(qs)) {
        st.setObjective.run('ecom', `${year}-${q}`, 'ca', obj.ca, now);
        st.setObjective.run('ecom', `${year}-${q}`, 'ratio', obj.ratio, now);
        for (const [m, mo] of Object.entries(obj.months || {})) {
          const p = `${year}-${String(m).padStart(2, '0')}`;
          st.setObjective.run('ecom', p, 'ca', mo.ca, now);
          st.setObjective.run('ecom', p, 'ratio', mo.ratio, now);
        }
      }
    }
    for (const [year, qs] of Object.entries(AMAZON_OBJECTIVES || {})) {
      for (const [q, obj] of Object.entries(qs)) {
        st.setObjective.run('amazon', `${year}-${q}`, 'ca', obj.ca, now);
        st.setObjective.run('amazon', `${year}-${q}`, 'tacos', obj.tacos, now);
        for (const [m, mo] of Object.entries(obj.months || {})) {
          const p = `${year}-${String(m).padStart(2, '0')}`;
          st.setObjective.run('amazon', p, 'ca', mo.ca, now);
          st.setObjective.run('amazon', p, 'tacos', mo.tacos, now);
        }
      }
    }
    for (const [p, v] of Object.entries((B2B_OBJECTIVES || {}).monthly || {})) st.setObjective.run('b2b', p, 'ca', v, now);
    for (const [p, v] of Object.entries((B2B_OBJECTIVES || {}).quarterly || {})) st.setObjective.run('b2b', p, 'ca', v, now);
    for (const [p, v] of Object.entries((B2B_OBJECTIVES || {}).annual || {})) st.setObjective.run('b2b', p, 'ca', v, now);
  });
  tx();
  console.log('[Margin] Objectives seeded from server constants');
}
function getObjectives() { return st.allObjectives.all(); }
function setObjectives(list) {
  const now = Date.now();
  const tx = db.transaction(() => {
    for (const o of list || []) {
      if (!o.scope || !o.period || !o.metric) continue;
      const t = parseFloat(o.target);
      if (Number.isFinite(t)) st.setObjective.run(o.scope, o.period, o.metric, t, now);
    }
  });
  tx();
  return getObjectives();
}
// Réinjecte les objectifs de la base dans les constantes du serveur (mutation en place).
function applyObjectivesTo({ OBJECTIVES, AMAZON_OBJECTIVES, B2B_OBJECTIVES }) {
  for (const o of getObjectives()) {
    const [year, rest] = [o.period.slice(0, 4), o.period.slice(5)];
    if (o.scope === 'ecom' || o.scope === 'amazon') {
      const root = o.scope === 'ecom' ? OBJECTIVES : AMAZON_OBJECTIVES;
      if (!root[year]) root[year] = {};
      if (/^Q\d$/.test(rest)) {
        if (!root[year][rest]) root[year][rest] = { months: {} };
        root[year][rest][o.metric] = o.target;
      } else {
        const m = parseInt(rest, 10);
        const q = 'Q' + Math.ceil(m / 3);
        if (!root[year][q]) root[year][q] = { months: {} };
        if (!root[year][q].months) root[year][q].months = {};
        if (!root[year][q].months[m]) root[year][q].months[m] = {};
        root[year][q].months[m][o.metric] = o.target;
      }
    } else if (o.scope === 'b2b' && o.metric === 'ca') {
      if (/^\d{4}-Q\d$/.test(o.period)) B2B_OBJECTIVES.quarterly[o.period] = o.target;
      else if (/^\d{4}$/.test(o.period)) B2B_OBJECTIVES.annual[o.period] = o.target;
      else B2B_OBJECTIVES.monthly[o.period] = o.target;
    }
  }
}

// ------------------------------------------------------------
// Transport estimé
// ------------------------------------------------------------
function zoneForCountry(cc) {
  const map = TARIFFS.chronopost_zone_by_country;
  for (const z of TARIFFS.chronopost_export.zones) {
    const list = map[z] || [];
    if (list.includes(cc)) return z;
  }
  return 'Z7';
}
function pickGrid(grid, kg) {
  for (const row of grid) if (kg <= row[0]) return row;
  return grid[grid.length - 1];
}
function estimateShipping({ country, carrierTitle, weightG, params }) {
  const kg = Math.max(0.1, (weightG || 1000) / 1000);
  const sup = TARIFFS.supplements || {};
  const surcharge = 1 + ((params && params.shipping_surcharge_pct) || 0) / 100;
  const packaging = (params && params.packaging_per_order) || 0;
  const cc = (country || 'FR').toUpperCase();
  if (cc === 'FR' || cc === 'MC') {
    const relay = /relais|pickup|point retrait|point relais|bureau de poste/i.test(carrierTitle || '');
    const grid = relay ? TARIFFS.colissimo_fr.point_retrait : TARIFFS.colissimo_fr.domicile_sans_signature;
    const base = pickGrid(grid, kg)[1] + (sup.colissimo_transition_ecologique || 0) + (sup.colissimo_surete || 0);
    return { cost: base * surcharge + packaging, carrier: relay ? 'colissimo_relais' : 'colissimo_domicile' };
  }
  const zone = zoneForCountry(cc);
  const idx = TARIFFS.chronopost_export.zones.indexOf(zone);
  const row = pickGrid(TARIFFS.chronopost_export.grid, kg);
  const base = row[idx + 1] + (sup.participation_eco_chronopost || 0) + (sup.surete_chronopost || 0);
  return { cost: base * surcharge + packaging, carrier: `chronopost_${zone}` };
}

// ------------------------------------------------------------
// Coût produit : Shopify (unitCost via GraphQL) + secours référentiel stock
// ------------------------------------------------------------
async function syncProductCosts() {
  const store = process.env.SHOPIFY_STORE_URL;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  if (!store || !token) return { error: 'Shopify non configuré' };
  const url = `https://${store}/admin/api/2024-01/graphql.json`;
  let cursor = null, total = 0, withCost = 0;
  const now = Date.now();
  const rows = [];
  for (let i = 0; i < 60; i++) {
    const q = `{ productVariants(first: 250${cursor ? `, after: "${cursor}"` : ''}) { pageInfo { hasNextPage endCursor }
      nodes { id sku title image { url(transform: {maxWidth: 480}) } product { id title productType featuredImage { url(transform: {maxWidth: 480}) } } inventoryItem { unitCost { amount } } } } }`;
    const res = await fetch(url, { method: 'POST', headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' }, body: JSON.stringify({ query: q }) });
    if (!res.ok) return { error: `Shopify GraphQL ${res.status}` };
    const j = await res.json();
    if (j.errors) return { error: JSON.stringify(j.errors).slice(0, 300) };
    const d = j.data.productVariants;
    for (const v of d.nodes) {
      total++;
      const cost = v.inventoryItem && v.inventoryItem.unitCost ? parseFloat(v.inventoryItem.unitCost.amount) : null;
      if (cost && cost > 0) withCost++;
      rows.push({
        variant_id: String(v.id).split('/').pop(), product_id: String(v.product.id).split('/').pop(), sku: v.sku || null,
        product_type: v.product.productType || null, product_title: v.product.title || null, variant_title: v.title || null,
        unit_cost: cost && cost > 0 ? cost : null, source: cost && cost > 0 ? 'shopify' : null, updated_at: now,
        image_url: (v.image && v.image.url) || (v.product.featuredImage && v.product.featuredImage.url) || null,
      });
    }
    if (!d.pageInfo.hasNextPage) break;
    cursor = d.pageInfo.endCursor;
  }
  // Secours : prix d'achat du référentiel stock (pa_vs puis pa_dernier) pour les variants sans coût
  let fromStock = 0;
  try {
    const paBySku = {};
    for (const r of db.prepare(`SELECT sku, pa_vs, pa_dernier FROM stock_referentiel_sku`).all()) {
      const pa = r.pa_vs != null && r.pa_vs > 0 ? r.pa_vs : (r.pa_dernier != null && r.pa_dernier > 0 ? r.pa_dernier : null);
      if (pa) paBySku[r.sku] = pa;
    }
    for (const r of rows) {
      if (!r.unit_cost && r.sku && paBySku[r.sku]) { r.unit_cost = paBySku[r.sku]; r.source = 'stock'; fromStock++; }
    }
  } catch (e) { /* module stock absent : ignoré */ }
  const tx = db.transaction((list) => { for (const r of list) st.upsertCost.run(r); });
  tx(rows);
  // Les lignes déjà stockées sans coût récupèrent le coût désormais connu
  const fixed = db.prepare(`UPDATE margin_order_lines SET unit_cost = (SELECT unit_cost FROM margin_product_costs c WHERE c.variant_id = margin_order_lines.variant_id),
      cost_source = (SELECT source FROM margin_product_costs c WHERE c.variant_id = margin_order_lines.variant_id)
    WHERE (unit_cost IS NULL OR unit_cost <= 0) AND variant_id IN (SELECT variant_id FROM margin_product_costs WHERE unit_cost > 0)`).run().changes;
  if (fixed > 0) recomputeOrderTotals();
  console.log(`[Margin] Coûts produit : ${total} variants, ${withCost} avec coût Shopify, ${fromStock} via référentiel stock, ${fixed} lignes corrigées`);
  return { total, withCost, fromStock, linesFixed: fixed };
}
function countOrders() { return db.prepare('SELECT COUNT(*) AS n FROM margin_orders').get().n; }
function costStats() {
  const s = st.costStats.get();
  return { variants: s.n || 0, withCost: s.with_cost || 0, lastSync: s.last || null, images: st.imageCount.get().n || 0 };
}
function resolveCost(variantId, sku, productId) {
  if (variantId) {
    const r = st.costByVariant.get(String(variantId));
    if (r && r.unit_cost > 0) return { cost: r.unit_cost, source: r.source, type: r.product_type };
    if (r) return { cost: null, source: null, type: r.product_type };
  }
  if (sku) {
    const r = st.costBySku.get(sku);
    if (r) return { cost: r.unit_cost, source: r.source, type: r.product_type };
  }
  const t = productId ? st.typeByProduct.get(String(productId)) : null;
  return { cost: null, source: null, type: t ? t.product_type : null };
}
// Résolution tolérante pour les SKU Amazon : exact, puis normalisé (majuscules, sans séparateurs, sans suffixe FBA/AMZ)
let skuIndex = null, skuIndexAt = 0;
function normSku(sku) { return String(sku || '').toUpperCase().replace(/[^A-Z0-9]/g, '').replace(/(FBA|FBM|AMZ|AMAZON)(BIS)?$/,''); }
function resolveCostLoose(sku) {
  if (!sku) return { cost: null, source: null, match: 'none' };
  const exact = resolveCost(null, sku, null);
  if (exact.cost) return { ...exact, match: 'exact' };
  if (!skuIndex || Date.now() - skuIndexAt > 3600000) {
    skuIndex = new Map();
    for (const r of db.prepare(`SELECT sku, unit_cost, source, product_type FROM margin_product_costs WHERE unit_cost > 0 AND sku IS NOT NULL AND sku != '' ORDER BY updated_at`).all()) skuIndex.set(normSku(r.sku), r);
    skuIndexAt = Date.now();
  }
  const r = skuIndex.get(normSku(sku));
  if (r) return { cost: r.unit_cost, source: r.source, type: r.product_type, match: 'normalisé (' + r.sku + ')' };
  return { cost: null, source: null, match: 'none' };
}
function recomputeOrderTotals() {
  db.prepare(`UPDATE margin_orders SET cogs = COALESCE((SELECT SUM((qty - qty_refunded) * unit_cost) FROM margin_order_lines l WHERE l.order_id = margin_orders.order_id AND unit_cost IS NOT NULL), 0),
    units_costed = COALESCE((SELECT SUM(qty - qty_refunded) FROM margin_order_lines l WHERE l.order_id = margin_orders.order_id AND unit_cost IS NOT NULL), 0)`).run();
}

// ------------------------------------------------------------
// Commandes + lignes (appelé à chaque remplissage du cache journalier)
// ------------------------------------------------------------
const money = (set, fallback) => (set && set.shop_money ? parseFloat(set.shop_money.amount || 0) : parseFloat(fallback || 0));
function parseUtm(landing) {
  try {
    if (!landing) return {};
    const u = new URL(landing, 'https://x');
    return { utm_source: u.searchParams.get('utm_source'), utm_medium: u.searchParams.get('utm_medium'), utm_campaign: u.searchParams.get('utm_campaign') };
  } catch { return {}; }
}
function upsertOrders(orders, helpers) {
  if (!orders || !orders.length) return { upserted: 0, events: 0 };
  const params = getParams();
  const now = Date.now();
  const { toParisDate, orderNetSalesHT, orderShippingHT } = helpers;
  let events = 0;
  const tx = db.transaction(() => {
    for (const o of orders) {
      const day = toParisDate(o.created_at);
      const isNew = !st.hasOrder.get(String(o.id));
      // remboursements par ligne
      const refundQty = {}, refundAmt = {};
      (o.refunds || []).forEach(r => (r.refund_line_items || []).forEach(rli => {
        refundQty[rli.line_item_id] = (refundQty[rli.line_item_id] || 0) + (rli.quantity || 0);
        refundAmt[rli.line_item_id] = (refundAmt[rli.line_item_id] || 0) + money(rli.subtotal_set, rli.subtotal);
      }));
      const fullyRefunded = o.financial_status === 'refunded';
      let cogs = 0, units = 0, unitsCosted = 0, linesWeight = 0;
      st.deleteLines.run(String(o.id));
      for (const li of (o.line_items || [])) {
        const qty = li.quantity || 0;
        const qRef = Math.min(qty, refundQty[li.id] || 0);
        const gross = money(li.price_set, li.price) * qty;
        const disc = money(li.total_discount_set, li.total_discount);
        const tax = (li.tax_lines || []).reduce((s, t) => s + money(t.price_set, t.price), 0);
        let net = Math.max(0, gross - disc - tax);
        if (fullyRefunded) net = 0; else net = Math.max(0, net - (refundAmt[li.id] || 0));
        const c = resolveCost(li.variant_id, li.sku, li.product_id);
        const cost = c.cost || (params.cost_fallback_default > 0 ? params.cost_fallback_default : null);
        const effQty = Math.max(0, qty - qRef);
        if (cost) { cogs += effQty * cost; unitsCosted += effQty; }
        units += effQty;
        linesWeight += (li.grams || 0) * qty;
        st.insertLine.run({
          line_id: String(li.id), order_id: String(o.id), day, sku: li.sku || null, variant_id: li.variant_id ? String(li.variant_id) : null,
          product_id: li.product_id ? String(li.product_id) : null, product_type: c.type || null, title: li.title || null, variant_title: li.variant_title || null,
          qty, qty_refunded: qRef, net_ht: net, unit_cost: cost, cost_source: cost ? (c.cost ? c.source : 'default') : null,
        });
      }
      const country = (o.shipping_address && o.shipping_address.country_code) || 'FR';
      const sl = (o.shipping_lines || [])[0] || {};
      const weight = o.total_weight || linesWeight || 0;
      const requiresShipping = (o.line_items || []).some(li => li.requires_shipping !== false);
      const ship = (fullyRefunded || o.financial_status === 'voided' || !requiresShipping) ? { cost: 0, carrier: 'none' } : estimateShipping({ country, carrierTitle: sl.title || sl.code || '', weightG: weight, params });
      const utm = parseUtm(o.landing_site);
      const row = {
        order_id: String(o.id), day, name: o.name || `#${o.order_number || o.id}`, created_at: o.created_at, source: o.source_name || null, country,
        carrier: ship.carrier, carrier_title: sl.title || null, weight_g: Math.round(weight), financial_status: o.financial_status || null,
        net_sales_ht: orderNetSalesHT(o), shipping_charged_ht: orderShippingHT(o), shipping_cost: ship.cost, cogs, units, units_costed: unitsCosted,
        customer_id: o.customer && o.customer.id ? String(o.customer.id) : null,
        is_new: o.customer && o.customer.id
          ? (o.customer.orders_count ? (o.customer.orders_count <= 1 ? 1 : 0) : (st.earlierOrder.get(String(o.customer.id), o.created_at, String(o.id)) ? 0 : 1))
          : null,
        landing_site: o.landing_site || null, referring_site: o.referring_site || null, utm_source: utm.utm_source || null, utm_medium: utm.utm_medium || null, utm_campaign: utm.utm_campaign || null,
        updated_at: now,
      };
      st.upsertOrder.run(row);
      // événement « nouvelle commande » (48 h max, une seule fois)
      if (isNew && o.created_at && (now - new Date(o.created_at).getTime()) < 48 * 3600 * 1000 && o.financial_status !== 'voided') {
        const items = (o.line_items || []).slice(0, 3).map(li => li.title + (li.variant_title ? ' ' + li.variant_title : ''));
        const r = st.addEvent.run(new Date(o.created_at).getTime(), o.source_name === 'subscription_contract_checkout_one' ? 'subscription' : 'order', `order:${o.id}`,
          JSON.stringify({ name: row.name, amount: row.net_sales_ht + row.shipping_charged_ht, country, items, source: o.source_name || 'web', isNew: row.is_new === 1 }));
        if (r.changes > 0) events++;
      }
    }
  });
  tx(orders);
  return { upserted: orders.length, events };
}

// ------------------------------------------------------------
// Agrégations e-commerce
// ------------------------------------------------------------
function summary(start, end) {
  const rows = st.daily.all(start, end);
  const t = { orders: 0, ca: 0, ship_rev: 0, ship_cost: 0, cogs: 0, units: 0, units_costed: 0, new_customers: 0 };
  for (const r of rows) for (const k of Object.keys(t)) t[k] += r[k] || 0;
  const coverage = t.units > 0 ? t.units_costed / t.units : 0;
  // extrapolation du coût sur les unités sans coût (au ratio observé) pour ne pas sous-estimer
  const cogsAdj = coverage > 0 && coverage < 1 ? t.cogs / coverage : t.cogs;
  return { ...t, coverage, cogs_adjusted: cogsAdj, daily: rows };
}
function productBreakdown(start, end, limit = 12) {
  const types = st.byType.all(start, end).map(r => ({ ...r, margin: r.ca - r.cogs, margin_pct: r.ca > 0 ? (r.ca - r.cogs) / r.ca * 100 : 0, coverage: r.units > 0 ? r.units_costed / r.units : 0 }));
  const products = st.byProduct.all(start, end, limit).map(r => { const img = r.product_id ? st.imageByProduct.get(String(r.product_id)) : null; return { ...r, image: img ? img.image_url : null, margin: r.ca - r.cogs, margin_pct: r.ca > 0 ? (r.ca - r.cogs) / r.ca * 100 : 0, coverage: r.units > 0 ? r.units_costed / r.units : 0 }; });
  const skus = st.bySku.all(start, end, 200).map(r => ({ ...r, margin: r.ca - r.cogs, margin_pct: r.ca > 0 ? (r.ca - r.cogs) / r.ca * 100 : 0 }));
  // semaines (lundi) × type
  const weekly = {};
  for (const r of st.weeklyByType.all(start, end)) {
    const d = new Date(r.day + 'T12:00:00'); const dow = (d.getDay() + 6) % 7; d.setDate(d.getDate() - dow);
    const wk = d.toISOString().slice(0, 10);
    if (!weekly[r.type]) weekly[r.type] = {};
    if (!weekly[r.type][wk]) weekly[r.type][wk] = { ca: 0, cogs: 0, units: 0 };
    weekly[r.type][wk].ca += r.ca; weekly[r.type][wk].cogs += r.cogs; weekly[r.type][wk].units += r.units;
  }
  const missing = st.missingCost.all(start, end, 30);
  return { types, products, skus, weekly, missingCost: missing };
}
function recentOrders(limit = 20) {
  return st.recentOrders.all(limit).map(o => ({ ...o, items: st.linesForOrder.all(o.order_id) }));
}

// ------------------------------------------------------------
// Événements (flux live)
// ------------------------------------------------------------
function addEvent(kind, ref, payload, ts) {
  return st.addEvent.run(ts || Date.now(), kind, ref || null, JSON.stringify(payload || {})).changes;
}
function events(sinceId, limit = 40) {
  const rows = sinceId > 0 ? st.eventsSince.all(sinceId, limit) : st.lastEvents.all(limit);
  return rows.map(r => ({ id: r.id, ts: r.ts, kind: r.kind, ...JSON.parse(r.payload) }));
}
function pruneEvents(days = 14) { return st.pruneEvents.run(Date.now() - days * 86400000).changes; }

module.exports = {
  init, PARAM_DEFAULTS, PARAM_LABELS, getParams, setParams,
  seedObjectives, getObjectives, setObjectives, applyObjectivesTo,
  estimateShipping, syncProductCosts, costStats, countOrders, resolveCostLoose, resolveCost, upsertOrders, recomputeOrderTotals,
  summary, productBreakdown, recentOrders, addEvent, events, pruneEvents, TARIFFS,
};
