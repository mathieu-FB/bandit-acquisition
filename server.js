require('dotenv').config();
const express = require('express');
const fetch = require('node-fetch');
const path = require('path');
const fs = require('fs');
const zlib = require('zlib');
const cron = process.env.DISABLE_CRON === '1' ? { schedule: () => console.log('[Cron] désactivé (DISABLE_CRON=1)') } : require('node-cron');
const multer = require('multer');
const { GoogleAdsApi, fromMicros } = require('google-ads-api');
const { sendReport } = require('./daily-report');
const cache = require('./cache');
const metaSync = require('./meta-sync');
const testMonitor = require('./test-monitor');
const stockDb = require('./stock/db');
const margin = require('./margin');
const subscribers = require('./subscribers');
const stockSeed = require('./stock/seed-matrice');
const stockSync = require('./stock/sync-shopify');
const stockCompletude = require('./stock/completude');
const stockMoteur = require('./stock/moteur');
const stockNotifications = require('./stock/notifications');

const crypto = require('crypto');

const app = express();
const PORT = process.env.PORT || 3001;

// Initialize SQLite-backed cache early (before any endpoint registration)
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
cache.init({ dataDir: DATA_DIR });
stockDb.init();
const stockSuivi = require('./stock/suivi');
stockSuivi.init({ docsDir: path.join(DATA_DIR, 'bdc-docs') });
const stockDrive = require('./stock/drive');
const stockMails = require('./stock/mails');
const stockB2bDrafts = require('./stock/b2b-drafts');
const stockFx = require('./stock/fx'); // devises € / $ des commandes fournisseurs, taux BCE
setTimeout(() => stockSuivi.migrerDevises().then(n => n && console.log(`[Devise] taux BCE posé sur ${n} commande(s) en $`)).catch(e => console.error('[Devise] migration:', e.message)), 15 * 1000);
stockB2bDrafts.init(); // sorties B2B depuis les drafts Shopify (colonnes source sur les commandes distributeur)
stockDrive.init({
  db: cache.getDb(), publicUrl: process.env.PUBLIC_URL || '', authSecret: process.env.AUTH_SECRET || 'bandit',
  clientId: process.env.GOOGLE_CLIENT_ID || '', clientSecret: process.env.GOOGLE_CLIENT_SECRET || '', rootFolderId: process.env.DRIVE_ROOT_FOLDER_ID || '',
});
console.log(`[Drive] ${stockDrive.isConfigured() ? (stockDrive.isConnected() ? 'connecté' : 'configuré, non connecté (Stock › Paramètres › Connecter)') : 'non configuré (' + stockDrive.status().missing.join(', ') + ')'}`);
margin.init();
subscribers.init();

// 1 seul proxy devant l'app (Railway) : req.ip = vrai client, non spoofable via X-Forwarded-For.
app.set('trust proxy', 1);
app.use(express.json());

// ============================================================
// AUTH — Admin login + share tokens
// ============================================================

const AUTH_SECRET = process.env.AUTH_SECRET || crypto.randomBytes(32).toString('hex');
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
// Clé API du serveur MCP (/mcp) — absente = MCP désactivé.
const MCP_API_KEY = process.env.MCP_API_KEY || '';

function safeEqual(a, b) {
  const ba = Buffer.from(String(a)), bb = Buffer.from(String(b));
  return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
}

// SHARE_TOKENS format: "label:token:tabs,tabs;label2:token2:tabs"
// e.g. "equipe:abc123:ecommerce,amazon;freelance:def456:ecommerce"
function parseShareTokens() {
  const raw = process.env.SHARE_TOKENS || '';
  if (!raw) return {};
  const tokens = {};
  raw.split(';').forEach(entry => {
    const [label, token, tabs] = entry.split(':');
    if (token && tabs) {
      tokens[token.trim()] = {
        label: label.trim(),
        tabs: tabs.split(',').map(t => t.trim()),
      };
    }
  });
  return tokens;
}

function makeAuthCookie(role, tabs) {
  const payload = JSON.stringify({ role, tabs, ts: Date.now() });
  const hmac = crypto.createHmac('sha256', AUTH_SECRET).update(payload).digest('hex');
  return Buffer.from(payload).toString('base64') + '.' + hmac;
}

function verifyAuthCookie(cookie) {
  if (!cookie) return null;
  const [b64, hmac] = cookie.split('.');
  if (!b64 || !hmac) return null;
  const payload = Buffer.from(b64, 'base64').toString('utf-8');
  const expected = crypto.createHmac('sha256', AUTH_SECRET).update(payload).digest('hex');
  if (hmac !== expected) return null;
  try { return JSON.parse(payload); } catch { return null; }
}

function parseCookies(req) {
  const raw = req.headers.cookie || '';
  const cookies = {};
  raw.split(';').forEach(c => {
    const [k, ...v] = c.split('=');
    if (k) cookies[k.trim()] = decodeURIComponent(v.join('=').trim());
  });
  return cookies;
}

// Login endpoint
app.post('/api/auth/login', (req, res) => {
  const { password } = req.body;
  if (!ADMIN_PASSWORD) return res.status(500).json({ error: 'ADMIN_PASSWORD not configured' });
  if (password !== ADMIN_PASSWORD) return res.status(401).json({ error: 'Mot de passe incorrect' });

  const cookie = makeAuthCookie('admin', ['all']);
  res.setHeader('Set-Cookie', `bandit_auth=${cookie}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${60 * 60 * 24 * 30}`);
  res.json({ ok: true, role: 'admin' });
});

app.post('/api/auth/logout', (req, res) => {
  res.setHeader('Set-Cookie', 'bandit_auth=; Path=/; HttpOnly; Max-Age=0');
  res.json({ ok: true });
});

// Auth check endpoint (used by frontend)
app.get('/api/auth/me', (req, res) => {
  const cookies = parseCookies(req);
  const auth = verifyAuthCookie(cookies.bandit_auth);
  if (auth && auth.role === 'admin') {
    return res.json({ role: 'admin', tabs: ['all'] });
  }

  // Check share token in query
  const token = req.query.token;
  if (token) {
    const shareTokens = parseShareTokens();
    const share = shareTokens[token];
    if (share) return res.json({ role: 'viewer', label: share.label, tabs: share.tabs });
  }

  return res.json({ role: null });
});

// Basic Auth middleware SAV (htpasswd-style via env vars).
// Utilisé pour les routes /sav-* et /api/sav/* (page dashboard SAV
// dédiée pour opérateurs, sans le cookie admin habituel).
function savBasicAuth(req, res, next) {
  const savUser = process.env.SAV_USER;
  const savPassword = process.env.SAV_PASSWORD;
  if (!savUser || !savPassword) {
    return res.status(500).json({ error: 'SAV auth non configurée — set SAV_USER + SAV_PASSWORD env vars sur Railway.' });
  }
  const authHeader = req.headers.authorization || '';
  if (!authHeader.startsWith('Basic ')) {
    res.setHeader('WWW-Authenticate', 'Basic realm="SAV Bandit", charset="UTF-8"');
    return res.status(401).send('Authentification requise');
  }
  const [user, pass] = Buffer.from(authHeader.slice(6), 'base64').toString('utf8').split(':');
  if (user !== savUser || pass !== savPassword) {
    res.setHeader('WWW-Authenticate', 'Basic realm="SAV Bandit", charset="UTF-8"');
    return res.status(401).send('Identifiants invalides');
  }
  req.userRole = 'sav';
  return next();
}

// OAuth 2.1 pour /mcp (claude.ai web/mobile/Desktop via connecteurs).
// Monté AVANT le middleware d'auth : /.well-known/*, /register, /authorize,
// /oauth/login, /token, /revoke sont publics par construction.
// Nécessite PUBLIC_URL (issuer) + ADMIN_PASSWORD (page de login).
const PUBLIC_URL = process.env.PUBLIC_URL || '';
let mcpOAuth = null;
if (MCP_API_KEY && PUBLIC_URL && ADMIN_PASSWORD) {
  try {
    mcpOAuth = require('./mcp-oauth').install(app, { db: cache.getDb(), publicUrl: PUBLIC_URL, resourcePath: '/mcp', adminPassword: ADMIN_PASSWORD, authSecret: AUTH_SECRET });
  } catch (e) { console.error('[MCP OAuth] installation échouée:', e.message); }
} else if (MCP_API_KEY) {
  console.log('[MCP OAuth] désactivé — PUBLIC_URL ou ADMIN_PASSWORD manquant (clé API seule)');
}

// Auth middleware — protects all pages and API
app.use((req, res, next) => {
  // Allow auth endpoints
  if (req.path.startsWith('/api/auth/')) return next();
  // Découverte OAuth non servie plus haut → 404 JSON, jamais une redirection HTML
  // (un client MCP qui reçoit du HTML ici conclut à un serveur cassé).
  if (req.path.startsWith('/.well-known/')) return res.status(404).json({ error: 'not found' });
  // Allow login page assets
  if (req.path === '/login.html') return next();
  // Routes SAV : basic auth htpasswd via env vars, indépendant du cookie admin.
  if (req.path.startsWith('/sav-') || req.path.startsWith('/api/sav/')) {
    return savBasicAuth(req, res, next);
  }

  // Clé API (serveur MCP + appels loopback des tools) : équivaut à admin.
  const bearer = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  if (MCP_API_KEY && bearer && safeEqual(bearer, MCP_API_KEY)) {
    req.userRole = 'admin';
    req.userTabs = ['all'];
    req.viaApiKey = true;
    req.authVia = 'apikey';
    return next();
  }
  // /mcp sans clé : access token OAuth (401 + WWW-Authenticate sinon — jamais de redirect login).
  if (req.path === '/mcp' || req.path.startsWith('/mcp/')) {
    // Trace des refus (la route /mcp ne voit jamais ces requêtes).
    res.on('finish', () => { if (res.statusCode === 401 || res.statusCode === 403) console.log(`[MCP] ${req.method} ${req.path} refusé ${res.statusCode} — auth="${bearer ? 'bearer ' + bearer.slice(0, 6) + '…' : 'aucune'}" accept="${req.headers.accept || ''}"`); });
    if (!mcpOAuth) return res.status(401).json({ error: 'Non autorisé' });
    return mcpOAuth.bearer(req, res, () => {
      req.userRole = 'admin';
      req.userTabs = ['all'];
      req.authVia = 'oauth';
      next();
    });
  }

  const cookies = parseCookies(req);
  const auth = verifyAuthCookie(cookies.bandit_auth);

  // Admin — full access
  if (auth && auth.role === 'admin') {
    req.userRole = 'admin';
    req.userTabs = ['all'];
    return next();
  }

  // Share token — check URL param
  const token = req.query.token || (req.headers.referer && new URL(req.headers.referer, `http://${req.headers.host}`).searchParams.get('token'));
  if (token) {
    const shareTokens = parseShareTokens();
    const share = shareTokens[token];
    if (share) {
      req.userRole = 'viewer';
      req.userTabs = share.tabs;
      return next();
    }
  }

  // No auth — if requesting index.html or /, redirect to login
  if (req.path === '/' || req.path === '/index.html') {
    return res.redirect('/login.html');
  }

  // API calls without auth
  if (req.path.startsWith('/api/')) {
    return res.status(401).json({ error: 'Non autorisé' });
  }

  // Static assets (CSS, JS) — allow for login page to work
  if (req.path.match(/\.(css|js|png|svg|ico|woff2?)$/)) return next();

  return res.redirect('/login.html');
});

app.use(express.static(path.join(__dirname, 'public')));

// ============================================================
// HELPERS
// ============================================================

function formatDate(d) {
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${day}`;
}

// Split a date range into chunks of at most maxDays each (inclusive bounds).
function chunkDateRange(start, end, maxDays) {
  const chunks = [];
  let s = new Date(start + 'T12:00:00');
  const e = new Date(end + 'T12:00:00');
  while (s <= e) {
    const chunkEnd = new Date(Math.min(e.getTime(), s.getTime() + (maxDays - 1) * 86400000));
    chunks.push([formatDate(s), formatDate(chunkEnd)]);
    s = new Date(chunkEnd.getTime() + 86400000);
  }
  return chunks;
}

// Convert a UTC date string to Paris local date (YYYY-MM-DD)
function toParisDate(utcStr) {
  return new Date(utcStr).toLocaleDateString('en-CA', { timeZone: 'Europe/Paris' });
}

// Get Paris UTC offset string for a given date (handles DST: +01:00 or +02:00)
function getParisOffset(date) {
  const formatter = new Intl.DateTimeFormat('en-US', { timeZone: 'Europe/Paris', timeZoneName: 'longOffset' });
  const parts = formatter.formatToParts(date);
  const tz = parts.find(p => p.type === 'timeZoneName');
  // Returns something like "GMT+01:00" or "GMT+02:00"
  return tz ? tz.value.replace('GMT', '') : '+01:00';
}

// Fixed monthly freelance cost (ads management)
const FREELANCE_MONTHLY_COST = 1280;

function getFreelanceCostForRange(startStr, endStr) {
  // Pro-rata the monthly cost across the date range
  let total = 0;
  const start = new Date(startStr);
  const end = new Date(endStr);
  const d = new Date(start);
  while (d <= end) {
    const daysInMonth = new Date(d.getFullYear(), d.getMonth() + 1, 0).getDate();
    total += FREELANCE_MONTHLY_COST / daysInMonth;
    d.setDate(d.getDate() + 1);
  }
  return Math.round(total * 100) / 100;
}

// Notoriety campaigns config + helpers shared with daily-report.js
const { getNotorietyAdjustment, getNotorietyDailyDeduction } = require('./notoriety');

function buildDateRange(query) {
  const now = new Date();
  let start, end, compStart, compEnd;

  if (query.start && query.end) {
    start = new Date(query.start);
    end = new Date(query.end);
  } else {
    // Default: last 7 days
    end = new Date(now);
    end.setDate(end.getDate() - 1); // yesterday
    start = new Date(end);
    start.setDate(start.getDate() - 6);
  }

  if (query.comp_start && query.comp_end) {
    compStart = new Date(query.comp_start);
    compEnd = new Date(query.comp_end);
  } else {
    // Default comparison: previous equivalent period
    const daysDiff = Math.round((end - start) / (1000 * 60 * 60 * 24)) + 1;
    compEnd = new Date(start);
    compEnd.setDate(compEnd.getDate() - 1);
    compStart = new Date(compEnd);
    compStart.setDate(compStart.getDate() - daysDiff + 1);
  }

  return {
    start: formatDate(start),
    end: formatDate(end),
    compStart: formatDate(compStart),
    compEnd: formatDate(compEnd),
    startDate: start,
    endDate: end,
    compStartDate: compStart,
    compEndDate: compEnd,
  };
}

// ============================================================
// SHOPIFY API
// ============================================================

async function shopifyRequest(endpoint, params = {}) {
  const store = process.env.SHOPIFY_STORE_URL;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  if (!store || !token) return null;

  const qs = new URLSearchParams(params).toString();
  const url = `https://${store}/admin/api/2024-01/${endpoint}.json${qs ? '?' + qs : ''}`;
  const res = await fetch(url, {
    headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' },
  });
  if (!res.ok) {
    console.error(`Shopify error ${res.status}: ${await res.text()}`);
    return null;
  }
  return res.json();
}

// Only include DTC sales channels (exclude Amazon, Faire, draft orders, etc.)
const ALLOWED_SOURCES = new Set([
  'web',                                  // Online Store
  'JUST',                                 // JUST
  '295841693697',                         // Bandit x JUST
  'subscription_contract',                // Subscriptions
  'subscription_contract_checkout_one',   // Recharge Subscriptions
  'tiktok',                               // TikTok Shop
  'Zooplus SE',                           // Zooplus
  'Choose',                               // Choose
]);

// Commandes B2B — calculées depuis Shopify (CA + COGS précis via unit_cost).
// Exclusif de ALLOWED_SOURCES : les commandes B2B ne doivent pas être
// comptées dans le CA e-commerce.
const B2B_SOURCES = new Set([
  'shopify_draft_order',
  'faire',
  '211278528513',
  '184460',
]);

// Commandes SAV : uniquement draft orders, sans le tag b2b. Deux groupes :
// GSS (tag SAV GSS FRANCE) et Web (tout le reste des draft orders non-b2b).
const SAV_SOURCES = new Set(['shopify_draft_order']);

async function fetchAllShopifyOrders(start, end) {
  const orders = [];
  // Use Europe/Paris timezone offsets so date boundaries match Shopify Analytics
  const startOffset = getParisOffset(new Date(`${start}T00:00:00`));
  const endOffset = getParisOffset(new Date(`${end}T23:59:59`));
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/orders.json?` +
    new URLSearchParams({
      created_at_min: `${start}T00:00:00${startOffset}`,
      created_at_max: `${end}T23:59:59${endOffset}`,
      status: 'any',
      limit: '250',
      fields: 'id,name,order_number,created_at,total_price,subtotal_price,total_discounts,total_tax,source_name,customer,financial_status,refunds,shipping_address,line_items,total_weight,shipping_lines,landing_site,referring_site,cancelled_at',
    }).toString();

  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  while (url) {
    const res = await fetch(url, {
      headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' },
    });
    if (!res.ok) break;
    const data = await res.json();
    // Filter by allowed sales channels
    const filtered = (data.orders || []).filter(o => ALLOWED_SOURCES.has(o.source_name));
    orders.push(...filtered);

    // Pagination via Link header
    const link = res.headers.get('link');
    if (link && link.includes('rel="next"')) {
      const match = link.match(/<([^>]+)>;\s*rel="next"/);
      url = match ? match[1] : null;
    } else {
      url = null;
    }
  }
  return orders;
}

// Teste si un ordre Shopify porte un tag (match case-insensitive exact).
function hasTag(tagsStr, needle) {
  if (!tagsStr) return false;
  const nl = needle.toLowerCase();
  return tagsStr.split(',').some(t => t.trim().toLowerCase() === nl);
}

// Fetch toutes les commandes Shopify filtrées par un set de source_name donné.
// Inclut line_items pour permettre le calcul COGS via margin.resolveCost.
// Utilisé par b2bContribution (sources B2B exclusives de ALLOWED_SOURCES).
// ------------------------------------------------------------
// Cache par jour des commandes Shopify des canaux B2B / SAV.
// Le cockpit lisait ces commandes en direct (~30 s pour un trimestre, 4 périodes par
// ouverture). Chaque jour est stocké une fois ; les jours récents (J-2 → aujourd'hui) sont
// rafraîchis toutes les 15 min, les plus anciens toutes les 36 h (remboursements).
// Une récupération incomplète (erreur Shopify) n'est jamais mise en cache.
// ------------------------------------------------------------
const SRC_CACHE_SOURCES = () => new Set([...B2B_SOURCES, ...SAV_SOURCES]);
const SRC_TTL_RECENT = 15 * 60 * 1000;
const SRC_TTL_OLD = 36 * 3600 * 1000;
let srcCacheReady = false;
function srcCacheDb() {
  const db = cache.getDb();
  if (!srcCacheReady) { db.exec(`CREATE TABLE IF NOT EXISTS shopify_src_orders_cache (day TEXT PRIMARY KEY, fetched_at INTEGER NOT NULL, json TEXT NOT NULL)`); srcCacheReady = true; }
  return db;
}
const parisToday = () => new Date().toLocaleDateString('en-CA', { timeZone: 'Europe/Paris' });
function eachDay(start, end) { const out = []; for (let d = new Date(start + 'T12:00:00Z'); d.toISOString().slice(0, 10) <= end; d.setUTCDate(d.getUTCDate() + 1)) out.push(d.toISOString().slice(0, 10)); return out; }
// Comme fetchShopifyOrdersBySource, mais échoue au lieu de renvoyer une liste partielle (429 : une nouvelle tentative).
async function fetchShopifyOrdersBySourceStrict(start, end, sources) {
  const startOffset = getParisOffset(new Date(`${start}T00:00:00`));
  const endOffset = getParisOffset(new Date(`${end}T23:59:59`));
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/orders.json?` + new URLSearchParams({
    created_at_min: `${start}T00:00:00${startOffset}`, created_at_max: `${end}T23:59:59${endOffset}`, status: 'any', limit: '250',
    fields: 'id,name,created_at,subtotal_price,total_tax,source_name,financial_status,refunds,line_items,total_shipping_price_set,tags,billing_address,customer',
  }).toString();
  const out = [];
  while (url) {
    let r = await fetch(url, { headers: { 'X-Shopify-Access-Token': process.env.SHOPIFY_ACCESS_TOKEN, 'Content-Type': 'application/json' } });
    if (r.status === 429) { await new Promise(ok => setTimeout(ok, (Number(r.headers.get('retry-after')) || 2) * 1000)); r = await fetch(url, { headers: { 'X-Shopify-Access-Token': process.env.SHOPIFY_ACCESS_TOKEN, 'Content-Type': 'application/json' } }); }
    if (!r.ok) throw new Error(`Shopify ${r.status} (commandes ${start} → ${end})`);
    const data = await r.json();
    out.push(...(data.orders || []).filter(o => sources.has(o.source_name)));
    const link = r.headers.get('link');
    const m = link && link.includes('rel="next"') ? link.match(/<([^>]+)>;\s*rel="next"/) : null;
    url = m ? m[1] : null;
  }
  return out;
}
let srcQueue = Promise.resolve(); // rafraîchissements sérialisés : les 4 périodes du cockpit ne téléchargent pas 4 fois
async function refreshSourceOrders(start, end, { force = false } = {}) {
  const run = async () => {
    const db = srcCacheDb();
    const today = parisToday();
    const recentFrom = formatDate(new Date(new Date(today + 'T12:00:00').getTime() - 2 * 86400000));
    const rows = new Map(db.prepare(`SELECT day, fetched_at FROM shopify_src_orders_cache WHERE day BETWEEN ? AND ?`).all(start, end).map(r => [r.day, r.fetched_at]));
    const nowMs = Date.now();
    const stale = eachDay(start, end > today ? today : end).filter(d => force || !rows.has(d) || nowMs - rows.get(d) > (d >= recentFrom ? SRC_TTL_RECENT : SRC_TTL_OLD));
    if (!stale.length) return { fetched: 0 };
    const a = stale[0], b = stale[stale.length - 1];
    const t0 = Date.now();
    const orders = await fetchShopifyOrdersBySourceStrict(a, b, SRC_CACHE_SOURCES());
    const byDay = {};
    for (const o of orders) { const d = toParisDate(o.created_at); (byDay[d] = byDay[d] || []).push(o); }
    const put = db.prepare(`INSERT OR REPLACE INTO shopify_src_orders_cache (day, fetched_at, json) VALUES (?, ?, ?)`);
    db.transaction(() => { for (const d of eachDay(a, b)) put.run(d, Date.now(), JSON.stringify(byDay[d] || [])); })();
    console.log(`[ShopifyCache] commandes B2B/SAV ${a} → ${b} : ${orders.length} commande(s) en ${((Date.now() - t0) / 1000).toFixed(1)} s`);
    return { fetched: orders.length, from: a, to: b };
  };
  const p = srcQueue.then(run, run);
  srcQueue = p.catch(() => {});
  return p;
}
// Lecture : met à jour les jours périmés puis renvoie les commandes des sources demandées.
async function fetchShopifyOrdersBySourceCached(start, end, sources, opts = {}) {
  if (!process.env.SHOPIFY_STORE_URL || !process.env.SHOPIFY_ACCESS_TOKEN) return fetchShopifyOrdersBySource(start, end, sources);
  await refreshSourceOrders(start, end, opts);
  const rows = srcCacheDb().prepare(`SELECT json FROM shopify_src_orders_cache WHERE day BETWEEN ? AND ? ORDER BY day`).all(start, end);
  return rows.flatMap(r => JSON.parse(r.json)).filter(o => sources.has(o.source_name));
}

async function fetchShopifyOrdersBySource(start, end, sources) {
  const startOffset = getParisOffset(new Date(`${start}T00:00:00`));
  const endOffset = getParisOffset(new Date(`${end}T23:59:59`));
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/orders.json?` +
    new URLSearchParams({
      created_at_min: `${start}T00:00:00${startOffset}`,
      created_at_max: `${end}T23:59:59${endOffset}`,
      status: 'any',
      limit: '250',
      fields: 'id,name,created_at,subtotal_price,total_tax,source_name,financial_status,refunds,line_items,total_shipping_price_set,tags,billing_address,customer',
    }).toString();
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  const out = [];
  while (url) {
    const r = await fetch(url, { headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' } });
    if (!r.ok) break;
    const data = await r.json();
    out.push(...(data.orders || []).filter(o => sources.has(o.source_name)));
    const link = r.headers.get('link');
    if (link && link.includes('rel="next"')) {
      const m = link.match(/<([^>]+)>;\s*rel="next"/);
      url = m ? m[1] : null;
    } else url = null;
  }
  return out;
}

// Get refund amount in shop currency (EUR) — handles multi-currency orders
function getRefundLineItemSubtotal(rli) {
  // Prefer subtotal_set.shop_money for multi-currency accuracy
  if (rli.subtotal_set && rli.subtotal_set.shop_money) {
    return parseFloat(rli.subtotal_set.shop_money.amount || 0);
  }
  return parseFloat(rli.subtotal || 0);
}

function getAdjustmentAmount(adj) {
  if (adj.amount_set && adj.amount_set.shop_money) {
    return parseFloat(adj.amount_set.shop_money.amount || 0);
  }
  return parseFloat(adj.amount || 0);
}

// Compute HT (excl. tax) net sales for an order, minus refunds
function orderNetSalesHT(order) {
  // In tax-inclusive stores (France), subtotal_price INCLUDES tax
  // True HT = subtotal_price - total_tax
  const subtotalTTC = parseFloat(order.subtotal_price || 0);
  const tax = parseFloat(order.total_tax || 0);
  const grossHT = subtotalTTC - tax;

  // For fully refunded orders, net = 0
  if (order.financial_status === 'refunded') return 0;

  // Subtract only refund_line_items (product refunds) in shop currency.
  // order_adjustments (shipping_refund, refund_discrepancy) are NOT subtracted here:
  // - shipping is handled separately in orderShippingHT
  // - refund_discrepancy duplicates the line item totals
  let refundedHT = 0;
  if (order.refunds && order.refunds.length > 0) {
    order.refunds.forEach(refund => {
      if (refund.refund_line_items) {
        refund.refund_line_items.forEach(rli => { refundedHT += getRefundLineItemSubtotal(rli); });
      }
    });
  }

  return grossHT - refundedHT;
}

// Compute shipping HT for an order
function orderShippingHT(order) {
  if (order.financial_status === 'refunded' || order.financial_status === 'voided') return 0;
  // shipping_TTC = total_price - subtotal_price (both TTC in tax-inclusive stores)
  const totalTTC = parseFloat(order.total_price || 0);
  const subtotalTTC = parseFloat(order.subtotal_price || 0);
  const shippingTTC = Math.max(0, totalTTC - subtotalTTC);
  // French VAT on shipping = 20%
  return shippingTTC / 1.20;
}

function computeShopifyMetrics(orders) {
  // Exclude fully refunded and voided orders
  const validOrders = orders.filter(o =>
    o.financial_status !== 'voided'
  );

  // Exclude fully refunded from order count, but keep partially_refunded
  const countableOrders = validOrders.filter(o => o.financial_status !== 'refunded');
  const totalOrders = countableOrders.length;

  // Net sales HT = subtotal (HT) minus refunds (HT) for all non-voided orders
  const netSales = validOrders.reduce((sum, o) => sum + orderNetSalesHT(o), 0);
  const shippingHT = validOrders.reduce((sum, o) => sum + orderShippingHT(o), 0);
  const totalDiscounts = validOrders.reduce((sum, o) => sum + parseFloat(o.total_discounts || 0), 0);
  const aov = totalOrders > 0 ? netSales / totalOrders : 0;

  // Repeat customers
  const customerOrders = {};
  countableOrders.forEach(o => {
    if (o.customer && o.customer.id) {
      if (!customerOrders[o.customer.id]) customerOrders[o.customer.id] = [];
      customerOrders[o.customer.id].push(o);
    }
  });

  let repeatCustomerCount = 0;
  let repeatNetSales = 0;
  Object.values(customerOrders).forEach(custOrders => {
    const isRepeat = custOrders.length > 1 ||
      (custOrders[0]?.customer?.orders_count && custOrders[0].customer.orders_count > 1);
    if (isRepeat) {
      repeatCustomerCount++;
      repeatNetSales += custOrders.reduce((s, o) => s + orderNetSalesHT(o), 0);
    }
  });

  const uniqueCustomers = Object.keys(customerOrders).length;
  const repeatRate = uniqueCustomers > 0 ? (repeatCustomerCount / uniqueCustomers) * 100 : 0;

  return { totalOrders, netSales, shippingHT, totalDiscounts, aov, repeatRate, repeatNetSales };
}

// Compute daily breakdown for charts (HT, minus refunds)
function computeDailyShopifyMetrics(orders) {
  const daily = {};
  const validOrders = orders.filter(o => o.financial_status !== 'voided');
  validOrders.forEach(o => {
    const day = toParisDate(o.created_at);
    if (!daily[day]) daily[day] = { sales: 0, orders: 0 };
    daily[day].sales += orderNetSalesHT(o);
    if (o.financial_status !== 'refunded') {
      daily[day].orders += 1;
    }
  });
  return daily;
}

// ============================================================
// META (FACEBOOK) ADS API
// ============================================================

async function fetchMetaAdsData(start, end) {
  const token = process.env.META_ACCESS_TOKEN;
  const accountId = process.env.META_AD_ACCOUNT_ID;
  if (!token || !accountId) return null;

  const fields = 'spend,impressions,clicks,cpm,cpc,ctr,actions,action_values,reach,frequency';
  const url = `https://graph.facebook.com/v19.0/${accountId}/insights?` +
    new URLSearchParams({
      access_token: token,
      fields,
      time_range: JSON.stringify({ since: start, until: end }),
      time_increment: 1,
      level: 'account',
      limit: '500',
    }).toString();

  const res = await fetch(url);
  if (!res.ok) {
    console.error(`Meta Ads error ${res.status}: ${await res.text()}`);
    return null;
  }

  const json = await res.json();
  const rows = json.data || [];
  const totalSpend = rows.reduce((s, r) => s + parseFloat(r.spend || 0), 0);
  console.log(`[Meta] fetched ${rows.length} rows ${start}→${end} total_spend=${totalSpend.toFixed(2)}`);
  return rows;
}

function aggregateMetaData(dailyData) {
  if (!dailyData || !dailyData.length) {
    return { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0, daily: {} };
  }

  let totalSpend = 0, totalImpressions = 0, totalClicks = 0, totalPurchases = 0, totalRevenue = 0;
  const daily = {};

  dailyData.forEach(row => {
    const spend = parseFloat(row.spend || 0);
    const impressions = parseInt(row.impressions || 0);
    const clicks = parseInt(row.clicks || 0);

    let purchases = 0, revenue = 0;
    if (row.actions) {
      const purchaseAction = row.actions.find(a => a.action_type === 'purchase' || a.action_type === 'omni_purchase');
      if (purchaseAction) purchases = parseInt(purchaseAction.value || 0);
    }
    if (row.action_values) {
      const revenueAction = row.action_values.find(a => a.action_type === 'purchase' || a.action_type === 'omni_purchase');
      if (revenueAction) revenue = parseFloat(revenueAction.value || 0);
    }

    totalSpend += spend;
    totalImpressions += impressions;
    totalClicks += clicks;
    totalPurchases += purchases;
    totalRevenue += revenue;

    const day = row.date_start;
    daily[day] = { spend, impressions, clicks, purchases, revenue };
  });

  return {
    spend: totalSpend,
    impressions: totalImpressions,
    clicks: totalClicks,
    purchases: totalPurchases,
    revenue: totalRevenue,
    cpm: totalImpressions > 0 ? (totalSpend / totalImpressions) * 1000 : 0,
    roas: totalSpend > 0 ? totalRevenue / totalSpend : 0,
    daily,
  };
}

// ============================================================
// GOOGLE ADS API (gRPC via google-ads-api library)
// ============================================================

function getGoogleAdsCustomer(overrideCustomerId) {
  const clientId = process.env.GOOGLE_ADS_CLIENT_ID;
  const clientSecret = process.env.GOOGLE_ADS_CLIENT_SECRET;
  const devToken = process.env.GOOGLE_ADS_DEVELOPER_TOKEN;
  const refreshToken = process.env.GOOGLE_ADS_REFRESH_TOKEN;
  const customerId = (process.env.GOOGLE_ADS_CUSTOMER_ID || '').replace(/-/g, '');
  const loginCustomerId = (process.env.GOOGLE_ADS_LOGIN_CUSTOMER_ID || customerId).replace(/-/g, '');
  const targetId = overrideCustomerId || (process.env.GOOGLE_ADS_CLIENT_ACCOUNT_ID || '').replace(/-/g, '') || customerId;
  if (!clientId || !clientSecret || !devToken || !refreshToken || !targetId) return null;

  const client = new GoogleAdsApi({
    client_id: clientId,
    client_secret: clientSecret,
    developer_token: devToken,
  });

  return client.Customer({
    customer_id: targetId,
    login_customer_id: loginCustomerId,
    refresh_token: refreshToken,
  });
}

async function fetchGoogleAdsData(start, end) {
  const customer = getGoogleAdsCustomer();
  if (!customer) return null;

  try {
    const results = await customer.query(`
      SELECT
        segments.date,
        metrics.cost_micros,
        metrics.impressions,
        metrics.clicks,
        metrics.conversions,
        metrics.conversions_value
      FROM campaign
      WHERE segments.date BETWEEN '${start}' AND '${end}'
      ORDER BY segments.date
    `);
    return results;
  } catch (err) {
    console.error('Google Ads error:', err.errors?.[0]?.message || err.message);
    return null;
  }
}

function aggregateGoogleData(rawData) {
  if (!rawData || !rawData.length) {
    return { spend: 0, impressions: 0, clicks: 0, conversions: 0, revenue: 0, daily: {} };
  }

  let totalSpend = 0, totalImpressions = 0, totalClicks = 0, totalConversions = 0, totalRevenue = 0;
  const daily = {};

  rawData.forEach(row => {
    const date = row.segments?.date;
    const spend = fromMicros(row.metrics?.cost_micros || 0);
    const impressions = parseInt(row.metrics?.impressions || 0);
    const clicks = parseInt(row.metrics?.clicks || 0);
    const conversions = parseFloat(row.metrics?.conversions || 0);
    const revenue = parseFloat(row.metrics?.conversions_value || 0);

    totalSpend += spend;
    totalImpressions += impressions;
    totalClicks += clicks;
    totalConversions += conversions;
    totalRevenue += revenue;

    if (date) {
      if (!daily[date]) daily[date] = { spend: 0, impressions: 0, clicks: 0, conversions: 0, revenue: 0 };
      daily[date].spend += spend;
      daily[date].impressions += impressions;
      daily[date].clicks += clicks;
      daily[date].conversions += conversions;
      daily[date].revenue += revenue;
    }
  });

  return {
    spend: totalSpend,
    impressions: totalImpressions,
    clicks: totalClicks,
    conversions: totalConversions,
    revenue: totalRevenue,
    cpm: totalImpressions > 0 ? (totalSpend / totalImpressions) * 1000 : 0,
    roas: totalSpend > 0 ? totalRevenue / totalSpend : 0,
    daily,
  };
}

// Debug endpoint for Google Ads
app.get('/api/google-ads/debug', async (req, res) => {
  try {
    const customer = getGoogleAdsCustomer();
    if (!customer) return res.json({ error: 'Google Ads not configured' });

    // List client accounts under this manager
    const clients = await customer.query(`
      SELECT
        customer_client.id,
        customer_client.descriptive_name,
        customer_client.manager,
        customer_client.status
      FROM customer_client
      WHERE customer_client.manager = false
    `);

    const accounts = clients.map(r => ({
      id: r.customer_client?.id,
      name: r.customer_client?.descriptive_name,
      status: r.customer_client?.status,
    }));

    res.json({ managerAccount: process.env.GOOGLE_ADS_CUSTOMER_ID, clientAccounts: accounts });
  } catch (err) {
    res.json({ error: err.message, details: err.errors?.[0] || null });
  }
});

// ============================================================
// TIKTOK ADS API
// ============================================================

async function fetchTikTokAdvertiserData(start, end, advertiserId) {
  // TikTok limite à 30 jours avec stat_time_day → chunk séquentiellement.
  const chunks = chunkDateRange(start, end, 30);
  const all = [];
  let anyNull = false;
  for (const [s, e] of chunks) {
    const rows = await fetchTikTokAdvertiserDataChunk(s, e, advertiserId);
    if (rows === null) { anyNull = true; continue; }
    all.push(...rows);
  }
  if (anyNull && all.length === 0) return null;
  return all;
}

async function fetchTikTokAdvertiserDataChunk(start, end, advertiserId) {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  if (!token || !advertiserId) return null;

  const url = 'https://business-api.tiktok.com/open_api/v1.3/report/integrated/get/';
  const params = new URLSearchParams({
    advertiser_id: advertiserId,
    report_type: 'BASIC',
    data_level: 'AUCTION_ADVERTISER',
    dimensions: JSON.stringify(['stat_time_day']),
    metrics: JSON.stringify([
      'spend', 'impressions', 'clicks', 'cpm', 'cpc', 'ctr',
      'complete_payment', 'total_complete_payment_rate',
      'complete_payment_roas', 'value_per_complete_payment'
    ]),
    start_date: start,
    end_date: end,
    page: '1',
    page_size: '100',
  });

  const res = await fetch(`${url}?${params.toString()}`, {
    headers: { 'Access-Token': token },
  });

  if (!res.ok) {
    console.error(`TikTok Ads error ${res.status} (adv ${advertiserId}): ${await res.text()}`);
    return null;
  }

  const json = await res.json();
  if (json.code !== 0) {
    console.error(`TikTok API error (adv ${advertiserId}):`, json.message);
    return null;
  }

  const rows = json.data?.list || [];
  const totalSpend = rows.reduce((s, r) => s + parseFloat(r.metrics?.spend || 0), 0);
  console.log(`[TikTok classic] fetched ${rows.length} rows ${start}→${end} (adv ${advertiserId}) total_spend=${totalSpend.toFixed(2)}`);
  return rows;
}

// GMV Max — campagnes TikTok Shop (endpoint dédié, metrics distincts).
// Liste les stores attachés à l'advertiser puis fetch le report par jour.
// Converti au format `report/integrated/get` pour que aggregateTikTokData l'ingère.
async function fetchTikTokGmvMaxData(start, end) {
  // Même contrainte 30 jours max que report/integrated/get.
  const chunks = chunkDateRange(start, end, 30);
  const all = [];
  for (const [s, e] of chunks) {
    const rows = await fetchTikTokGmvMaxDataChunk(s, e);
    if (rows?.length) all.push(...rows);
  }
  return all;
}

async function fetchTikTokGmvMaxDataChunk(start, end) {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return [];

  const storesRes = await fetch(
    `https://business-api.tiktok.com/open_api/v1.3/gmv_max/store/list/?advertiser_id=${advertiserId}`,
    { headers: { 'Access-Token': token } }
  );
  const storesJson = await storesRes.json();
  if (storesJson.code !== 0) {
    console.error('TikTok GMV Max stores error:', storesJson.message);
    return [];
  }
  const storeIds = (storesJson.data?.store_list || []).map(s => s.store_id).filter(Boolean);
  if (!storeIds.length) return [];

  // L'API GMV Max exige 1-3 dimensions "principales" (hors stat_time_day).
  // On ajoute campaign_id; aggregateTikTokData regroupe ensuite par stat_time_day.
  const params = new URLSearchParams({
    advertiser_id: advertiserId,
    store_ids: JSON.stringify(storeIds),
    dimensions: JSON.stringify(['campaign_id', 'stat_time_day']),
    metrics: JSON.stringify(['cost', 'gross_revenue', 'orders']),
    start_date: start, end_date: end,
    page: '1', page_size: '1000',
  });
  const r = await fetch(
    `https://business-api.tiktok.com/open_api/v1.3/gmv_max/report/get/?${params.toString()}`,
    { headers: { 'Access-Token': token } }
  );
  const j = await r.json();
  if (j.code !== 0) {
    console.error('TikTok GMV Max report error:', j.message);
    return [];
  }

  const converted = (j.data?.list || []).map(row => {
    const orders = parseFloat(row.metrics?.orders || 0);
    const gross = parseFloat(row.metrics?.gross_revenue || 0);
    return {
      dimensions: { stat_time_day: row.dimensions?.stat_time_day },
      metrics: {
        spend: row.metrics?.cost || '0',
        impressions: 0,
        clicks: 0,
        complete_payment: orders,
        value_per_complete_payment: orders > 0 ? gross / orders : 0,
      },
    };
  });
  const totalCost = converted.reduce((s, r) => s + parseFloat(r.metrics?.spend || 0), 0);
  console.log(`[TikTok GMV Max] fetched ${converted.length} rows ${start}→${end} total_cost=${totalCost.toFixed(2)}`);
  return converted;
}

async function fetchTikTokAdsData(start, end) {
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!advertiserId) return null;
  const [classic, gmvMax] = await Promise.all([
    fetchTikTokAdvertiserData(start, end, advertiserId),
    fetchTikTokGmvMaxData(start, end),
  ]);
  const merged = [];
  if (classic) merged.push(...classic);
  if (gmvMax?.length) merged.push(...gmvMax);
  return merged;
}

function aggregateTikTokData(rawData) {
  if (!rawData || !rawData.length) {
    return { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0, daily: {} };
  }

  let totalSpend = 0, totalImpressions = 0, totalClicks = 0, totalPurchases = 0, totalRevenue = 0;
  const daily = {};

  rawData.forEach(row => {
    const metrics = row.metrics || {};
    const dims = row.dimensions || {};
    const spend = parseFloat(metrics.spend || 0);
    const impressions = parseInt(metrics.impressions || 0);
    const clicks = parseInt(metrics.clicks || 0);
    const purchases = parseInt(metrics.complete_payment || 0);
    // Revenue = purchases * value_per_purchase or from ROAS
    const valuePerPurchase = parseFloat(metrics.value_per_complete_payment || 0);
    const revenue = purchases * valuePerPurchase;

    totalSpend += spend;
    totalImpressions += impressions;
    totalClicks += clicks;
    totalPurchases += purchases;
    totalRevenue += revenue;

    // TikTok returns "2026-04-16 00:00:00" — normalize to "2026-04-16"
    const day = (dims.stat_time_day || '').split(' ')[0];
    if (day) {
      const prev = daily[day] || { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0 };
      daily[day] = {
        spend: prev.spend + spend,
        impressions: prev.impressions + impressions,
        clicks: prev.clicks + clicks,
        purchases: prev.purchases + purchases,
        revenue: prev.revenue + revenue,
      };
    }
  });

  return {
    spend: totalSpend,
    impressions: totalImpressions,
    clicks: totalClicks,
    purchases: totalPurchases,
    revenue: totalRevenue,
    cpm: totalImpressions > 0 ? (totalSpend / totalImpressions) * 1000 : 0,
    roas: totalSpend > 0 ? totalRevenue / totalSpend : 0,
    daily,
  };
}

// ============================================================
// DAILY CACHE — stores per-day data to avoid re-fetching
// ============================================================

// Daily metrics cache — backed by cache.js (SQLite + RAM)
// Refresh policy:
//   - today + yesterday (Europe/Paris): refetch if >10 min stale OR absent
//   - J-2 and older: read-only if cached (frozen); fetch only if missing
const FRESH_DAY_STALE_MS = 10 * 60 * 1000;

async function ensureCached(startStr, endStr) {
  const fresh = new Set(cache.getFreshDays()); // [today, yesterday] in Europe/Paris
  const now = Date.now();

  const uncached = [];
  const d = new Date(startStr + 'T12:00:00');
  const end = new Date(endStr + 'T12:00:00');

  while (d <= end) {
    const day = formatDate(d);
    const row = cache.getDailyRow(day);
    if (!row) {
      uncached.push(day);
    } else if (fresh.has(day) && (now - (row._fetchedAt || 0) > FRESH_DAY_STALE_MS)) {
      uncached.push(day);
    }
    // J-2 and older with row in cache → SKIP (frozen, refresh only via manual purge)
    d.setDate(d.getDate() + 1);
  }

  if (uncached.length === 0) return;

  const fetchStart = uncached[0];
  const fetchEnd = uncached[uncached.length - 1];
  console.log(`[Cache] Fetching ${uncached.length} days: ${fetchStart} → ${fetchEnd}`);

  const [shopifyOrders, metaRaw, googleRaw, tiktokRaw] = await Promise.all([
    fetchAllShopifyOrders(fetchStart, fetchEnd),
    fetchMetaAdsData(fetchStart, fetchEnd),
    fetchGoogleAdsData(fetchStart, fetchEnd),
    fetchTikTokAdsData(fetchStart, fetchEnd),
  ]);

  // Marge : persiste commandes + lignes (coût produit, transport estimé, attribution)
  try {
    const mr = margin.upsertOrders(shopifyOrders || [], { toParisDate, orderNetSalesHT, orderShippingHT });
    if (mr.upserted) console.log(`[Margin] ${mr.upserted} commandes persistées (${mr.events} événements)`);
  } catch (e) { console.error('[Margin] upsertOrders:', e.message); }

  // Split Shopify orders by day
  const shopifyByDay = {};
  (shopifyOrders || []).forEach(order => {
    const day = toParisDate(order.created_at);
    if (!shopifyByDay[day]) shopifyByDay[day] = [];
    shopifyByDay[day].push(order);
  });

  const metaAgg = aggregateMetaData(metaRaw);
  const googleAgg = aggregateGoogleData(googleRaw);
  const tiktokAgg = aggregateTikTokData(tiktokRaw);

  // Build per-day rows then bulk-upsert (one transaction in SQLite)
  const rowsToUpsert = uncached.map(day => {
    const dayOrders = shopifyByDay[day] || [];
    const valid = dayOrders.filter(o => o.financial_status !== 'voided');
    const countable = valid.filter(o => o.financial_status !== 'refunded');

    const customers = {};
    const countries = {};
    countable.forEach(o => {
      if (o.customer?.id) {
        if (!customers[o.customer.id]) {
          customers[o.customer.id] = { orders: 0, netSales: 0, globalCount: o.customer.orders_count || 1 };
        }
        customers[o.customer.id].orders++;
        customers[o.customer.id].netSales += orderNetSalesHT(o);
      }
      const country = o.shipping_address?.country || 'Inconnu';
      countries[country] = (countries[country] || 0) + 1;
    });

    // Compute refunds total HT for the day + list refunded orders (in shop currency EUR)
    let dayRefundsHT = 0;
    const dayRefundedOrders = [];
    valid.forEach(o => {
      if (o.refunds && o.refunds.length > 0) {
        let orderRefund = 0;
        o.refunds.forEach(refund => {
          if (refund.refund_line_items) {
            refund.refund_line_items.forEach(rli => { orderRefund += getRefundLineItemSubtotal(rli); });
          }
          // order_adjustments excluded: refund_discrepancy duplicates line item totals
        });
        if (orderRefund > 0) {
          dayRefundsHT += orderRefund;
          dayRefundedOrders.push({ name: o.name || `#${o.order_number || o.id}`, amount: orderRefund });
        }
      }
    });

    return {
      day,
      shopify: {
        netSales: valid.reduce((s, o) => s + orderNetSalesHT(o), 0),
        shippingHT: valid.reduce((s, o) => s + orderShippingHT(o), 0),
        orders: countable.length,
        discounts: valid.reduce((s, o) => s + parseFloat(o.total_discounts || 0), 0),
        refundsHT: dayRefundsHT,
        refundedOrders: dayRefundedOrders,
        customers,
        countries,
      },
      meta: metaAgg.daily[day] || { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0 },
      google: googleAgg.daily[day] || { spend: 0, impressions: 0, clicks: 0, conversions: 0, revenue: 0 },
      tiktok: tiktokAgg.daily[day] || { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0 },
    };
  });

  cache.upsertDailyRowsBulk(rowsToUpsert);
  console.log(`[Cache] Done. ${cache.stats().daysInRam} days cached.`);
}

function aggregateFromCache(startStr, endStr) {
  const allDates = [];
  const d = new Date(startStr + 'T12:00:00');
  const end = new Date(endStr + 'T12:00:00');
  while (d <= end) {
    allDates.push(formatDate(d));
    d.setDate(d.getDate() + 1);
  }

  let netSales = 0, shippingHT = 0, totalOrders = 0, totalDiscounts = 0, totalRefundsHT = 0;
  const allRefundedOrders = [];
  const mergedCustomers = {};
  const mergedCountries = {};

  const metaTotals = { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0 };
  const googleTotals = { spend: 0, impressions: 0, clicks: 0, conversions: 0, revenue: 0 };
  const tiktokTotals = { spend: 0, impressions: 0, clicks: 0, purchases: 0, revenue: 0 };

  const metaDaily = {}, googleDaily = {}, tiktokDaily = {}, shopifyDaily = {};

  allDates.forEach(day => {
    const c = cache.getDailyRow(day);
    if (!c) return;

    netSales += c.shopify.netSales;
    shippingHT += c.shopify.shippingHT || 0;
    totalOrders += c.shopify.orders;
    totalDiscounts += c.shopify.discounts;
    totalRefundsHT += c.shopify.refundsHT || 0;
    if (c.shopify.refundedOrders) allRefundedOrders.push(...c.shopify.refundedOrders);
    shopifyDaily[day] = { sales: c.shopify.netSales, orders: c.shopify.orders };

    if (c.shopify.customers) {
      Object.entries(c.shopify.customers).forEach(([id, data]) => {
        if (!mergedCustomers[id]) mergedCustomers[id] = { orders: 0, netSales: 0, globalCount: data.globalCount };
        mergedCustomers[id].orders += data.orders;
        mergedCustomers[id].netSales += data.netSales;
      });
    }
    if (c.shopify.countries) {
      Object.entries(c.shopify.countries).forEach(([country, count]) => {
        mergedCountries[country] = (mergedCountries[country] || 0) + count;
      });
    }

    ['spend', 'impressions', 'clicks', 'purchases', 'revenue'].forEach(k => { metaTotals[k] += c.meta[k] || 0; });
    ['spend', 'impressions', 'clicks', 'conversions', 'revenue'].forEach(k => { googleTotals[k] += c.google[k] || 0; });
    ['spend', 'impressions', 'clicks', 'purchases', 'revenue'].forEach(k => { tiktokTotals[k] += c.tiktok[k] || 0; });

    metaDaily[day] = c.meta;
    googleDaily[day] = c.google;
    tiktokDaily[day] = c.tiktok;
  });

  // Repeat rate
  let repeatCount = 0, repeatNetSales = 0;
  const unique = Object.keys(mergedCustomers).length;
  Object.values(mergedCustomers).forEach(cust => {
    if (cust.orders > 1 || cust.globalCount > 1) {
      repeatCount++;
      repeatNetSales += cust.netSales;
    }
  });

  const aov = totalOrders > 0 ? (netSales + shippingHT) / totalOrders : 0;
  const repeatRate = unique > 0 ? (repeatCount / unique) * 100 : 0;

  const metaCpm = metaTotals.impressions > 0 ? (metaTotals.spend / metaTotals.impressions) * 1000 : 0;
  const metaRoas = metaTotals.spend > 0 ? metaTotals.revenue / metaTotals.spend : 0;
  const googleCpm = googleTotals.impressions > 0 ? (googleTotals.spend / googleTotals.impressions) * 1000 : 0;
  const googleRoas = googleTotals.spend > 0 ? googleTotals.revenue / googleTotals.spend : 0;
  const tiktokCpm = tiktokTotals.impressions > 0 ? (tiktokTotals.spend / tiktokTotals.impressions) * 1000 : 0;
  const tiktokRoas = tiktokTotals.spend > 0 ? tiktokTotals.revenue / tiktokTotals.spend : 0;

  return {
    shopify: { netSales, shippingHT, totalOrders, totalDiscounts, totalRefundsHT, refundedOrders: allRefundedOrders, aov, repeatRate, repeatNetSales, countries: mergedCountries },
    meta: { ...metaTotals, cpm: metaCpm, roas: metaRoas, daily: metaDaily },
    google: { ...googleTotals, cpm: googleCpm, roas: googleRoas, daily: googleDaily },
    tiktok: { ...tiktokTotals, cpm: tiktokCpm, roas: tiktokRoas, daily: tiktokDaily },
    shopifyDaily,
    allDates,
  };
}

// ============================================================
// CACHE PURGE ENDPOINT
// ============================================================

app.post('/api/cache/purge', (req, res) => {
  const { dates } = req.body; // array of "YYYY-MM-DD" strings
  if (!dates || !Array.isArray(dates) || dates.length === 0) {
    return res.status(400).json({ error: 'Provide a "dates" array of YYYY-MM-DD strings' });
  }
  const purged = dates.filter(d => cache.hasDailyRow(d));
  cache.deleteDailyRows(purged);
  console.log(`[Cache] Purged ${purged.length} days: ${purged.join(', ')}`);
  res.json({ purged, remaining: cache.stats().daysInRam });
});

// GET version: /api/cache/purge?dates=2026-04-15,2026-04-16
app.get('/api/cache/purge', (req, res) => {
  const datesParam = req.query.dates;
  if (!datesParam) {
    return res.status(400).json({ error: 'Provide ?dates=YYYY-MM-DD,YYYY-MM-DD,...' });
  }
  const dates = datesParam.split(',').map(d => d.trim());
  const purged = dates.filter(d => cache.hasDailyRow(d));
  cache.deleteDailyRows(purged);
  console.log(`[Cache] Purged ${purged.length} days: ${purged.join(', ')}`);
  res.json({ purged, remaining: cache.stats().daysInRam });
});

// Purge a date range (used by the dashboard refresh button)
app.get('/api/cache/purge-range', (req, res) => {
  const { start, end } = req.query;
  if (!start || !end) return res.status(400).json({ error: 'Provide ?start=YYYY-MM-DD&end=YYYY-MM-DD' });
  const days = [];
  const d = new Date(start + 'T12:00:00');
  const e = new Date(end + 'T12:00:00');
  while (d <= e) { days.push(formatDate(d)); d.setDate(d.getDate() + 1); }
  const purged = days.filter(x => cache.hasDailyRow(x));
  cache.deleteDailyRows(purged);
  console.log(`[Cache] Purged range ${start} → ${end}: ${purged.length} days`);
  res.json({ purged, remaining: cache.stats().daysInRam });
});

// Purge ALL cached days
app.get('/api/cache/purge-all', (req, res) => {
  const all = cache.listAllDays();
  cache.deleteDailyRows(all);
  console.log(`[Cache] Purged ALL ${all.length} days`);
  res.json({ purged: all.length });
});

// Purge Pipedrive deals cache — triggered by the B2B tab refresh button.
// Force la prochaine requête B2B à re-fetcher Pipedrive (au lieu d'attendre TTL 1h).
app.post('/api/cache/purge-pipedrive-deals', (req, res) => {
  cache.purgePipedriveDeals();
  console.log('[Cache] Purged Pipedrive deals');
  res.json({ status: 'ok' });
});

// SQLite cache status (PR1 — observability before refactor)
app.get('/api/cache/db-status', (req, res) => {
  res.json(cache.stats());
});

// Reset Amazon product data (forces re-fetch with SellerSKU)
app.get('/api/amazon/reset-products', (req, res) => {
  cache.resetAmazonProducts();
  console.log('[Amazon] Product data reset — will re-fetch on next dashboard load');
  res.json({ status: 'ok', message: 'Amazon product data reset' });
});

// Debug: show Amazon product data (SellerSKUs)
app.get('/api/amazon/debug-products', (req, res) => {
  const months = cache.getAllAmazonMonths();
  const result = {};
  const lastFetch = {};
  months.forEach(mk => {
    const products = Object.values(cache.getAmazonMonth(mk));
    result[mk] = products.map(p => ({ asin: p.asin, sku: p.sku || '(none)', name: p.name, units: p.units }))
      .sort((a, b) => b.units - a.units).slice(0, 20);
    const wm = cache.getAmazonFetchWatermark(mk);
    if (wm) lastFetch[mk] = wm;
  });
  res.json({ months: result, lastFetch });
});

// Debug: show SKUs from line items for export troubleshooting
app.get('/api/shopify/debug-skus', async (req, res) => {
  try {
    const start = req.query.start || formatDate(new Date());
    const end = req.query.end || start;
    const orders = await fetchOrdersWithLineItems(start, end);
    const skus = {};
    orders.forEach(o => {
      (o.line_items || []).forEach(li => {
        const sku = li.sku || '(empty)';
        if (!skus[sku]) skus[sku] = { sku, title: li.title, variant: li.variant_title, count: 0, inList: isFDSku(sku) };
        skus[sku].count += li.quantity;
      });
    });
    res.json({ period: { start, end }, orderCount: orders.length, skus: Object.values(skus).sort((a, b) => b.count - a.count) });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/shopify/debug-refunds', async (req, res) => {
  try {
    const start = req.query.start || formatDate(new Date());
    const end = req.query.end || start;
    const orders = await fetchAllShopifyOrders(start, end);
    const refunded = orders.filter(o => o.refunds && o.refunds.length > 0);
    const details = refunded.map(o => ({
      name: o.name,
      financial_status: o.financial_status,
      currency: o.currency,
      subtotal_price: o.subtotal_price,
      total_price: o.total_price,
      total_tax: o.total_tax,
      refunds: o.refunds.map(r => ({
        id: r.id,
        refund_line_items: (r.refund_line_items || []).map(rli => ({
          subtotal: rli.subtotal,
          total_tax: rli.total_tax,
          subtotal_set: rli.subtotal_set,
          quantity: rli.quantity,
        })),
        order_adjustments: (r.order_adjustments || []).map(adj => ({
          kind: adj.kind,
          amount: adj.amount,
          amount_set: adj.amount_set,
          tax_amount: adj.tax_amount,
        })),
      })),
      computed: {
        lineItemsTotal: o.refunds.reduce((s, r) => s + (r.refund_line_items || []).reduce((s2, rli) => s2 + getRefundLineItemSubtotal(rli), 0), 0),
        adjustmentsTotal: o.refunds.reduce((s, r) => s + (r.order_adjustments || []).reduce((s2, adj) => s2 + getAdjustmentAmount(adj), 0), 0),
        orderNetSalesHT: orderNetSalesHT(o),
      },
    }));
    res.json({ count: details.length, orders: details });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// ============================================================
// MAIN DASHBOARD ENDPOINT
// ============================================================

app.get('/api/dashboard', async (req, res) => {
  try {
    const dates = buildDateRange(req.query);

    // Ensure both periods are cached, then aggregate from cache
    await Promise.all([
      ensureCached(dates.start, dates.end),
      ensureCached(dates.compStart, dates.compEnd),
    ]);

    const current = aggregateFromCache(dates.start, dates.end);
    const comp = aggregateFromCache(dates.compStart, dates.compEnd);

    const { shopify, meta, google, tiktok, shopifyDaily, allDates } = current;
    const shopifyPrev = comp.shopify;

    // ===== Notoriety campaign deduction =====
    // Subtract the configured flat daily amount from Meta + Google for any
    // day the dashboard range overlaps a notoriety campaign. Daily series
    // are also reduced so charts and per-channel KPIs reflect acquisition
    // spend only. Derived metrics (ROAS, CPM) are recomputed below.
    const notoriety = getNotorietyAdjustment(dates.start, dates.end);
    const notorietyPrev = getNotorietyAdjustment(dates.compStart, dates.compEnd);

    if (notoriety.days > 0) {
      meta.spend = Math.max(0, meta.spend - notoriety.metaTotal);
      google.spend = Math.max(0, google.spend - notoriety.googleTotal);
      meta.roas = meta.spend > 0 ? meta.revenue / meta.spend : 0;
      google.roas = google.spend > 0 ? google.revenue / google.spend : 0;
      meta.cpm = meta.impressions > 0 ? (meta.spend / meta.impressions) * 1000 : 0;
      google.cpm = google.impressions > 0 ? (google.spend / google.impressions) * 1000 : 0;

      allDates.forEach(day => {
        const ded = getNotorietyDailyDeduction(day);
        if (ded.meta > 0 && meta.daily[day]) {
          meta.daily[day] = { ...meta.daily[day], spend: Math.max(0, meta.daily[day].spend - ded.meta) };
        }
        if (ded.google > 0 && google.daily[day]) {
          google.daily[day] = { ...google.daily[day], spend: Math.max(0, google.daily[day].spend - ded.google) };
        }
      });
    }

    if (notorietyPrev.days > 0) {
      comp.meta.spend = Math.max(0, comp.meta.spend - notorietyPrev.metaTotal);
      comp.google.spend = Math.max(0, comp.google.spend - notorietyPrev.googleTotal);
      comp.meta.roas = comp.meta.spend > 0 ? comp.meta.revenue / comp.meta.spend : 0;
      comp.google.roas = comp.google.spend > 0 ? comp.google.revenue / comp.google.spend : 0;
    }

    const freelanceCost = getFreelanceCostForRange(dates.start, dates.end);
    const freelanceCostPrev = getFreelanceCostForRange(dates.compStart, dates.compEnd);
    const totalSpend = meta.spend + google.spend + tiktok.spend + freelanceCost;
    const totalSpendPrev = comp.meta.spend + comp.google.spend + comp.tiktok.spend + freelanceCostPrev;

    // Total CA HT = net sales + transport
    const totalCA = shopify.netSales + (shopify.shippingHT || 0);
    const totalCAPrev = shopifyPrev.netSales + (shopifyPrev.shippingHT || 0);

    const percentMarketing = totalCA > 0 ? (totalSpend / totalCA) * 100 : 0;
    const percentMarketingPrev = totalCAPrev > 0 ? (totalSpendPrev / totalCAPrev) * 100 : 0;
    const blendedCac = shopify.totalOrders > 0 ? totalSpend / shopify.totalOrders : 0;
    const blendedCacPrev = shopifyPrev.totalOrders > 0 ? totalSpendPrev / shopifyPrev.totalOrders : 0;
    const blendedRoas = totalSpend > 0 ? totalCA / totalSpend : 0;
    const blendedRoasPrev = totalSpendPrev > 0 ? totalCAPrev / totalSpendPrev : 0;

    // Build daily chart series
    const dailySpendByChannel = allDates.map(day => ({
      date: day, meta: meta.daily[day]?.spend || 0, google: google.daily[day]?.spend || 0, tiktok: tiktok.daily[day]?.spend || 0,
    }));

    const dailyRoasByChannel = allDates.map(day => {
      const ms = meta.daily[day]?.spend || 0, mr = meta.daily[day]?.revenue || 0;
      const gs = google.daily[day]?.spend || 0, gr = google.daily[day]?.revenue || 0;
      const ts = tiktok.daily[day]?.spend || 0, tr = tiktok.daily[day]?.revenue || 0;
      return { date: day, meta: ms > 0 ? mr / ms : 0, google: gs > 0 ? gr / gs : 0, tiktok: ts > 0 ? tr / ts : 0 };
    });

    const dailyCpmByChannel = allDates.map(day => {
      const mi = meta.daily[day]?.impressions || 0, gi = google.daily[day]?.impressions || 0, ti = tiktok.daily[day]?.impressions || 0;
      return {
        date: day,
        meta: mi > 0 ? ((meta.daily[day]?.spend || 0) / mi) * 1000 : 0,
        google: gi > 0 ? ((google.daily[day]?.spend || 0) / gi) * 1000 : 0,
        tiktok: ti > 0 ? ((tiktok.daily[day]?.spend || 0) / ti) * 1000 : 0,
      };
    });

    const dailySales = allDates.map(day => {
      const c = cache.getDailyRow(day);
      const sales = (c?.shopify?.netSales || 0) + (c?.shopify?.shippingHT || 0);
      return { date: day, sales, orders: shopifyDaily[day]?.orders || 0 };
    });
    const dailyMarketingCosts = allDates.map(day => {
      const daysInMonth = new Date(new Date(day).getFullYear(), new Date(day).getMonth() + 1, 0).getDate();
      const dailyFreelance = FREELANCE_MONTHLY_COST / daysInMonth;
      return { date: day, total: (meta.daily[day]?.spend || 0) + (google.daily[day]?.spend || 0) + (tiktok.daily[day]?.spend || 0) + dailyFreelance };
    });
    const dailyPercentMarketing = allDates.map(day => {
      const c = cache.getDailyRow(day);
      const sales = (c?.shopify?.netSales || 0) + (c?.shopify?.shippingHT || 0);
      const daysInMonth = new Date(new Date(day).getFullYear(), new Date(day).getMonth() + 1, 0).getDate();
      const dailyFreelance = FREELANCE_MONTHLY_COST / daysInMonth;
      const spend = (meta.daily[day]?.spend || 0) + (google.daily[day]?.spend || 0) + (tiktok.daily[day]?.spend || 0) + dailyFreelance;
      return { date: day, percent: sales > 0 ? (spend / sales) * 100 : 0 };
    });

    res.json({
      dates: { start: dates.start, end: dates.end, compStart: dates.compStart, compEnd: dates.compEnd },
      kpis: {
        netSales: { current: totalCA, previous: totalCAPrev },
        marketingCosts: { current: totalSpend, previous: totalSpendPrev },
        percentMarketing: { current: percentMarketing, previous: percentMarketingPrev },
        orders: { current: shopify.totalOrders, previous: shopifyPrev.totalOrders },
        aov: { current: shopify.aov, previous: shopifyPrev.aov },
        discountCodes: { current: shopify.totalDiscounts, previous: shopifyPrev.totalDiscounts },
        refunds: { current: shopify.totalRefundsHT, previous: shopifyPrev.totalRefundsHT, orders: shopify.refundedOrders || [] },
        repeatRate: { current: shopify.repeatRate, previous: shopifyPrev.repeatRate },
        repeatNetSales: { current: shopify.repeatNetSales, previous: shopifyPrev.repeatNetSales },
        blendedCac: { current: blendedCac, previous: blendedCacPrev },
        blendedRoas: { current: blendedRoas, previous: blendedRoasPrev },
        blendedCpm: { current: 0, previous: 0 },
      },
      channels: {
        meta: { spend: meta.spend, roas: meta.roas, cpm: meta.cpm, impressions: meta.impressions, clicks: meta.clicks },
        google: { spend: google.spend, roas: google.roas, cpm: google.cpm, impressions: google.impressions, clicks: google.clicks },
        tiktok: { spend: tiktok.spend, roas: tiktok.roas, cpm: tiktok.cpm, impressions: tiktok.impressions, clicks: tiktok.clicks },
      },
      ordersByCountry: shopify.countries || {},
      charts: { dailySpendByChannel, dailyRoasByChannel, dailyCpmByChannel, dailySales, dailyMarketingCosts, dailyPercentMarketing },
      notorietyAdjustment: notoriety.days > 0 ? notoriety : null,
    });
  } catch (err) {
    console.error('Dashboard error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// OBJECTIVES — Monthly & Quarterly targets
// ============================================================

const OBJECTIVES = {
  2026: {
    Q2: {
      ca: 424000,
      ratio: 29,
      months: {
        4: { ca: 128000, ratio: 29 },
        5: { ca: 144000, ratio: 29 },
        6: { ca: 152000, ratio: 29 },
      },
    },
    Q3: {
      ca: 275000,
      ratio: 29,
      months: {
        7: { ca: 100000, ratio: 29 },
        8: { ca: 80000, ratio: 29 },
        9: { ca: 95000, ratio: 29 },
      },
    },
    Q4: {
      ca: 350000, // 130 + 140 + 80
      ratio: 29,
      months: {
        10: { ca: 130000, ratio: 29 },
        11: { ca: 140000, ratio: 29 },
        12: { ca: 80000, ratio: 29 },
      },
    },
  },
};

const AMAZON_OBJECTIVES = {
  2026: {
    Q2: {
      ca: 120000,
      tacos: 20,
      months: {
        4: { ca: 40000, tacos: 20 },
        5: { ca: 40000, tacos: 20 },
        6: { ca: 40000, tacos: 20 },
      },
    },
    Q3: {
      ca: 110000,
      tacos: 20,
      months: {
        7: { ca: 40000, tacos: 20 },
        8: { ca: 30000, tacos: 20 },
        9: { ca: 40000, tacos: 20 },
      },
    },
    Q4: {
      ca: 175000, // 70 + 50 + 55
      tacos: 20,
      months: {
        10: { ca: 70000, tacos: 20 },
        11: { ca: 50000, tacos: 20 },
        12: { ca: 55000, tacos: 20 },
      },
    },
  },
};

// ============================================================
// PRODUCT CATEGORIES — % of CA objective
// ============================================================

const PRODUCT_CATEGORIES = [
  {
    name: 'Fontaines & Distributeurs',
    pct: 65,
    types: ['Fontaine à eau', 'Distributeur de croquettes', 'Pièce détachée fontaine', 'Consommable'],
    color: '#0984e3',
  },
  {
    name: 'Sellerie',
    pct: 20,
    types: ['Collier pour chien', 'Collier pour chat', 'Bandana pour chien', 'Bandana pour chat', 'Harnais pour chien', 'Harnais pour chat', 'Laisse pour chien', 'Pochettes et sachets ramasse-crottes', 'Kit'],
    color: '#8b5cf6',
  },
  {
    name: 'Box & Jouets',
    pct: 10,
    types: ['Jouet pour chien', 'Box Jouet'],
    color: '#00b894',
  },
  {
    name: 'Litières',
    pct: 5,
    types: ['Bac à litière pour chat'],
    color: '#e17055',
  },
  {
    name: 'Médailles',
    pct: 5,
    types: ['Médaille pour chien', 'Médaille pour chat'],
    color: '#fdcb6e',
  },
];

const FONTAINE_TYPES = new Set(PRODUCT_CATEGORIES[0].types); // Fontaines & Distributeurs

// Product ID → product_type cache (1h TTL, backed by cache.js SQLite)
const PRODUCT_TYPE_TTL = 60 * 60 * 1000;

async function getProductTypeMap() {
  const cached = cache.getProductTypeMap(PRODUCT_TYPE_TTL);
  if (cached) return cached;

  const map = {};
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/products.json?` +
    new URLSearchParams({ limit: '250', fields: 'id,product_type' }).toString();
  const token = process.env.SHOPIFY_ACCESS_TOKEN;

  while (url) {
    const res = await fetch(url, {
      headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' },
    });
    if (!res.ok) break;
    const data = await res.json();
    (data.products || []).forEach(p => { map[p.id] = (p.product_type || '').trim(); });

    const link = res.headers.get('link');
    if (link && link.includes('rel="next"')) {
      const match = link.match(/<([^>]+)>;\s*rel="next"/);
      url = match ? match[1] : null;
    } else {
      url = null;
    }
  }

  cache.setProductTypeMap(map);
  console.log(`[ProductTypeMap] Cached ${Object.keys(map).length} products`);
  return map;
}

// Get all Shopify variant SKUs for Fontaines & Distributeurs products
const FONTAINE_SKUS_TTL = 60 * 60 * 1000; // 1h

// Fetch variant SKUs for Fontaines & Distributeurs in a SINGLE paginated REST pass.
// Replaces the previous N+1 (one /products/{id}.json call per matching product).
async function getFontaineSKUs() {
  const cached = cache.getFontaineSKUs(FONTAINE_SKUS_TTL);
  if (cached) return cached;

  const skuSet = new Set();
  const productIdsBySku = new Map();
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/products.json?` +
    new URLSearchParams({ limit: '250', fields: 'id,product_type,variants' }).toString();
  const token = process.env.SHOPIFY_ACCESS_TOKEN;

  while (url) {
    const res = await fetch(url, {
      headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' },
    });
    if (!res.ok) break;
    const data = await res.json();
    (data.products || []).forEach(p => {
      const type = (p.product_type || '').trim();
      if (!FONTAINE_TYPES.has(type)) return;
      (p.variants || []).forEach(v => {
        if (v.sku) {
          const sku = v.sku.trim();
          skuSet.add(sku);
          productIdsBySku.set(sku, String(p.id));
        }
      });
    });

    const link = res.headers.get('link');
    if (link && link.includes('rel="next"')) {
      const match = link.match(/<([^>]+)>;\s*rel="next"/);
      url = match ? match[1] : null;
    } else {
      url = null;
    }
  }

  cache.setFontaineSKUs(skuSet, productIdsBySku);
  console.log(`[FontaineSKUs] Cached ${skuSet.size} SKUs (single paginated REST pass)`);
  return skuSet;
}

// ============================================================
// SHOPIFY PRODUCT INDEX — tags + product_types for collection comparison
// ============================================================
// Fetches all products in one paginated pass and builds:
//   - allTags:        Set<string>   (unique tag names, for autocomplete)
//   - allProductTypes:Set<string>   (unique product_type names, for autocomplete)
//   - productsByTag:  Map<tag, Set<productId>>
//   - productsByType: Map<type, Set<productId>>
//   - productMeta:    Map<productId, { title, product_type, tags: Set<string> }>
// Cached 1h in RAM (small dataset, no need for SQLite persistence).

let _shopifyProductIndex = null;
let _shopifyProductIndexExpiry = 0;
const PRODUCT_INDEX_TTL = 60 * 60 * 1000; // 1h

async function getShopifyProductIndex() {
  if (_shopifyProductIndex && Date.now() < _shopifyProductIndexExpiry) return _shopifyProductIndex;

  const allTags = new Set();
  const allProductTypes = new Set();
  const productsByTag = new Map();
  const productsByType = new Map();
  const productMeta = new Map();

  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/products.json?` +
    new URLSearchParams({ limit: '250', fields: 'id,title,product_type,tags' }).toString();
  const token = process.env.SHOPIFY_ACCESS_TOKEN;

  while (url) {
    const res = await fetch(url, {
      headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' },
    });
    if (!res.ok) break;
    const data = await res.json();
    (data.products || []).forEach(p => {
      const pid = String(p.id);
      const type = (p.product_type || '').trim();
      const tags = (p.tags || '').split(',').map(t => t.trim()).filter(Boolean);

      productMeta.set(pid, { title: p.title || '', product_type: type, tags: new Set(tags) });

      if (type) {
        allProductTypes.add(type);
        if (!productsByType.has(type)) productsByType.set(type, new Set());
        productsByType.get(type).add(pid);
      }
      tags.forEach(t => {
        allTags.add(t);
        if (!productsByTag.has(t)) productsByTag.set(t, new Set());
        productsByTag.get(t).add(pid);
      });
    });

    const link = res.headers.get('link');
    if (link && link.includes('rel="next"')) {
      const match = link.match(/<([^>]+)>;\s*rel="next"/);
      url = match ? match[1] : null;
    } else {
      url = null;
    }
  }

  _shopifyProductIndex = { allTags, allProductTypes, productsByTag, productsByType, productMeta };
  _shopifyProductIndexExpiry = Date.now() + PRODUCT_INDEX_TTL;
  console.log(`[ShopifyProductIndex] ${productMeta.size} products, ${allTags.size} tags, ${allProductTypes.size} types`);
  return _shopifyProductIndex;
}

// Lightweight endpoint feeding the autocomplete inputs
app.get('/api/shopify/product-index', async (req, res) => {
  try {
    if (!process.env.SHOPIFY_STORE_URL || !process.env.SHOPIFY_ACCESS_TOKEN) {
      return res.json({ configured: false });
    }
    const idx = await getShopifyProductIndex();
    res.json({
      configured: true,
      tags: [...idx.allTags].sort((a, b) => a.localeCompare(b)),
      productTypes: [...idx.allProductTypes].sort((a, b) => a.localeCompare(b)),
      productCount: idx.productMeta.size,
    });
  } catch (err) {
    console.error('[ProductIndex] Error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// COLLECTION COMPARISON — focus tag vs control tag
// ============================================================
// Compares two tag-defined product groups (focus vs control), optionally
// scoped to a product_type. Returns totals, normalized per-product metrics,
// relative deltas, and top-5 products for each group.

app.get('/api/collection-comparison', async (req, res) => {
  try {
    if (!process.env.SHOPIFY_STORE_URL || !process.env.SHOPIFY_ACCESS_TOKEN) {
      return res.json({ configured: false });
    }
    const focusTag = (req.query.focus || '').trim();
    const controlTag = (req.query.control || '').trim();
    const scopeType = (req.query.scope || '').trim(); // optional product_type filter
    if (!focusTag || !controlTag) {
      return res.status(400).json({ error: 'focus et control sont requis' });
    }

    // Resolve period (same shape as /api/product-breakdown)
    const period = req.query.period || 'mtd';
    let periodStart, periodEnd;
    const now = new Date();
    const year = now.getFullYear();
    const month = now.getMonth() + 1;
    if (req.query.start && req.query.end) {
      periodStart = req.query.start; periodEnd = req.query.end;
    } else if (period === 'ytd') {
      periodStart = `${year}-01-01`; periodEnd = formatDate(now);
    } else if (period === 'qtd') {
      const qStart = Math.floor((month - 1) / 3) * 3 + 1;
      periodStart = `${year}-${String(qStart).padStart(2, '0')}-01`; periodEnd = formatDate(now);
    } else {
      periodStart = `${year}-${String(month).padStart(2, '0')}-01`; periodEnd = formatDate(now);
    }
    const daysTotal = Math.round((new Date(periodEnd + 'T12:00:00') - new Date(periodStart + 'T12:00:00')) / 86400000) + 1;

    // Build the two product sets (focus + control), optionally intersected with scope
    const idx = await getShopifyProductIndex();
    const focusSet = new Set(idx.productsByTag.get(focusTag) || []);
    const controlSet = new Set(idx.productsByTag.get(controlTag) || []);

    if (scopeType) {
      const scopeSet = idx.productsByType.get(scopeType) || new Set();
      focusSet.forEach(pid => { if (!scopeSet.has(pid)) focusSet.delete(pid); });
      controlSet.forEach(pid => { if (!scopeSet.has(pid)) controlSet.delete(pid); });
    }

    if (focusSet.size === 0 && controlSet.size === 0) {
      return res.json({
        configured: true,
        period: { start: periodStart, end: periodEnd, daysTotal, label: periodStart === periodEnd ? periodStart : `${periodStart} → ${periodEnd}` },
        filters: { focus: focusTag, control: controlTag, scope: scopeType || null },
        empty: true,
      });
    }

    // Fetch orders with line items on the period
    const orders = await fetchOrdersWithLineItems(periodStart, periodEnd);

    // Build refund map so we subtract refunded qty like everywhere else
    const refundMap = {};
    orders.forEach(order => {
      (order.refunds || []).forEach(refund => {
        (refund.refund_line_items || []).forEach(rli => {
          refundMap[rli.line_item_id] = (refundMap[rli.line_item_id] || 0) + rli.quantity;
        });
      });
    });

    // Aggregate per-product totals within each group
    // We also track order-level participation for AOV (order counts where at least one focus/control product appears)
    const focusProducts = new Map(); // productId -> { title, units, ca }
    const controlProducts = new Map();
    let focusRevenue = 0, controlRevenue = 0;
    let focusUnits = 0, controlUnits = 0;
    const focusOrderIds = new Set();
    const controlOrderIds = new Set();

    orders.forEach(order => {
      if (order.financial_status === 'voided') return;
      (order.line_items || []).forEach(li => {
        if (!li.product_id) return;
        const pid = String(li.product_id);
        const refunded = refundMap[li.id] || 0;
        const netQty = li.quantity - refunded;
        if (netQty <= 0) return;

        // CA HT — divide by 1.20 (French VAT), matching the export logic
        const ca = (parseFloat(li.price || 0) / 1.20) * netQty;

        if (focusSet.has(pid)) {
          if (!focusProducts.has(pid)) focusProducts.set(pid, { productId: pid, title: idx.productMeta.get(pid)?.title || li.title, units: 0, ca: 0 });
          const row = focusProducts.get(pid);
          row.units += netQty;
          row.ca += ca;
          focusRevenue += ca;
          focusUnits += netQty;
          focusOrderIds.add(order.id);
        }
        if (controlSet.has(pid)) {
          if (!controlProducts.has(pid)) controlProducts.set(pid, { productId: pid, title: idx.productMeta.get(pid)?.title || li.title, units: 0, ca: 0 });
          const row = controlProducts.get(pid);
          row.units += netQty;
          row.ca += ca;
          controlRevenue += ca;
          controlUnits += netQty;
          controlOrderIds.add(order.id);
        }
      });
    });

    // Also compute the parent scope revenue for % context (same period, same scope)
    let scopeRevenue = 0;
    if (scopeType) {
      const scopeSet = idx.productsByType.get(scopeType) || new Set();
      orders.forEach(order => {
        if (order.financial_status === 'voided') return;
        (order.line_items || []).forEach(li => {
          if (!li.product_id) return;
          const pid = String(li.product_id);
          if (!scopeSet.has(pid)) return;
          const refunded = refundMap[li.id] || 0;
          const netQty = li.quantity - refunded;
          if (netQty <= 0) return;
          const ca = (parseFloat(li.price || 0) / 1.20) * netQty;
          scopeRevenue += ca;
        });
      });
    }

    // Helper: compute the summary block for one group
    const summarize = (products, revenue, units, orderIds, productCount) => {
      const soldCount = products.size;
      const orderCount = orderIds.size;
      return {
        productCount,          // number of products defined in the tag ∩ scope
        soldProductCount: soldCount, // number that actually had at least one sale
        ca: revenue,
        units,
        orders: orderCount,
        aov: orderCount > 0 ? revenue / orderCount : 0,
        caPerProduct: productCount > 0 ? revenue / productCount : 0,
        unitsPerProduct: productCount > 0 ? units / productCount : 0,
        caPerProductPerDay: (productCount > 0 && daysTotal > 0) ? revenue / productCount / daysTotal : 0,
        pctOfScope: scopeType && scopeRevenue > 0 ? (revenue / scopeRevenue) * 100 : null,
      };
    };

    const focus = summarize(focusProducts, focusRevenue, focusUnits, focusOrderIds, focusSet.size);
    const control = summarize(controlProducts, controlRevenue, controlUnits, controlOrderIds, controlSet.size);

    // Relative deltas (focus vs control), only the 3 normalized ones that matter
    const relDelta = (a, b) => (b > 0 ? ((a - b) / b) * 100 : null);
    const relative = {
      caPerProduct: relDelta(focus.caPerProduct, control.caPerProduct),
      unitsPerProduct: relDelta(focus.unitsPerProduct, control.unitsPerProduct),
      aov: relDelta(focus.aov, control.aov),
    };

    // Top 5 products per group by CA (with fallback title from Shopify order line item)
    const top = (products) => [...products.values()]
      .sort((a, b) => b.ca - a.ca)
      .slice(0, 5)
      .map(p => ({ ...p, ca: Math.round(p.ca * 100) / 100 }));

    res.json({
      configured: true,
      period: { start: periodStart, end: periodEnd, daysTotal, label: periodStart === periodEnd ? periodStart : `${periodStart} → ${periodEnd}` },
      filters: { focus: focusTag, control: controlTag, scope: scopeType || null },
      focus: { tag: focusTag, ...focus, topProducts: top(focusProducts) },
      control: { tag: controlTag, ...control, topProducts: top(controlProducts) },
      scope: scopeType ? { type: scopeType, revenue: scopeRevenue } : null,
      relative,
    });
  } catch (err) {
    console.error('[CollectionComparison] Error:', err);
    res.status(500).json({ error: err.message });
  }
});

async function fetchOrdersWithLineItems(start, end) {
  const orders = [];
  const startOffset = getParisOffset(new Date(`${start}T00:00:00`));
  const endOffset = getParisOffset(new Date(`${end}T23:59:59`));
  let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/orders.json?` +
    new URLSearchParams({
      created_at_min: `${start}T00:00:00${startOffset}`,
      created_at_max: `${end}T23:59:59${endOffset}`,
      status: 'any',
      limit: '250',
      fields: 'id,created_at,financial_status,source_name,line_items,refunds',
    }).toString();
  const token = process.env.SHOPIFY_ACCESS_TOKEN;

  while (url) {
    const res = await fetch(url, {
      headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' },
    });
    if (!res.ok) break;
    const data = await res.json();
    const filtered = (data.orders || []).filter(o => ALLOWED_SOURCES.has(o.source_name));
    orders.push(...filtered);

    const link = res.headers.get('link');
    if (link && link.includes('rel="next"')) {
      const match = link.match(/<([^>]+)>;\s*rel="next"/);
      url = match ? match[1] : null;
    } else {
      url = null;
    }
  }
  return orders;
}

function getObjective(year, month) {
  const yearObj = OBJECTIVES[year];
  if (!yearObj) return null;
  for (const [qKey, q] of Object.entries(yearObj)) {
    if (q.months && q.months[month]) {
      return { quarter: qKey, quarterObj: q, monthObj: q.months[month] };
    }
  }
  return null;
}

// ============================================================
// RECHARGE — Subscription tracking
// ============================================================

// Recharge snapshot — backed by cache.js (SQLite, 1h TTL)
const RECHARGE_CACHE_TTL = 60 * 60 * 1000; // 1 hour

// Extrait le prochain cursor de pagination Recharge. Support des 2 formats :
// - API 2021-11+ : header HTTP `Link` avec rel="next" (comme Shopify)
// - Legacy : `next_cursor` dans le body
function extractRechargeNextCursor(res, json) {
  const link = res.headers.get('link');
  if (link) {
    const m = link.match(/<[^>]*[?&]cursor=([^&>]+)[^>]*>;\s*rel="next"/);
    if (m) return decodeURIComponent(m[1]);
  }
  return json && json.next_cursor ? json.next_cursor : null;
}

async function fetchRechargeSubscriptions() {
  const token = process.env.RECHARGE_API_TOKEN;
  if (!token) return null;

  // Pas de X-Recharge-Version : on garde la version par défaut du store
  // (habituellement legacy qui supporte /subscriptions/count et body next_cursor).
  // Notre extractRechargeNextCursor gère les deux formats de pagination donc
  // on est safe des 2 côtés.
  const headers = { 'X-Recharge-Access-Token': token };
  const baseUrl = 'https://api.rechargeapps.com';

  // 1. Count active subscriptions — tente /count, fallback via pagination
  //    en étape 5. Certaines versions récentes de l'API Recharge ont supprimé
  //    cet endpoint (404 Not Found).
  let activeCount = 0;
  let activeCountFromEndpoint = false;
  try {
    const countRes = await fetch(`${baseUrl}/subscriptions/count?status=active`, { headers });
    if (countRes.ok) {
      activeCount = (await countRes.json()).count || 0;
      activeCountFromEndpoint = true;
    } else {
      console.warn(`[Recharge] /subscriptions/count active retourne ${countRes.status} — fallback via pagination`);
    }
  } catch (err) {
    console.warn('[Recharge] /count active call failed:', err.message);
  }

  // 2. Count cancelled subscriptions — même stratégie
  let cancelledCount = 0;
  try {
    const cancelledRes = await fetch(`${baseUrl}/subscriptions/count?status=cancelled`, { headers });
    if (cancelledRes.ok) {
      cancelledCount = (await cancelledRes.json()).count || 0;
    } else {
      console.warn(`[Recharge] /subscriptions/count cancelled retourne ${cancelledRes.status} — 0 par défaut`);
    }
  } catch (err) {
    console.warn('[Recharge] /count cancelled call failed:', err.message);
  }

  // 3. Get recent subscriptions (last 30 days) for trend
  const thirtyDaysAgo = new Date();
  thirtyDaysAgo.setDate(thirtyDaysAgo.getDate() - 30);
  const createdMin = formatDate(thirtyDaysAgo);

  const dailyCounts = {};
  // Pagination page-based (?page=N) — compatible legacy et cursor si présent.
  // On stoppe dès qu'une page renvoie < limit (dernière page) ou 0 items.
  for (let page = 1; page <= 20; page++) {
    const url = `${baseUrl}/subscriptions?created_at_min=${createdMin}T00:00:00&limit=250&sort_by=created_at-asc&page=${page}`;
    const listRes = await fetch(url, { headers });
    if (!listRes.ok) {
      console.error(`[Recharge] recent subs page ${page} failed: ${listRes.status} ${await listRes.text()}`);
      break;
    }
    const listJson = await listRes.json();
    const subs = listJson.subscriptions || [];
    if (subs.length === 0) break;

    for (const sub of subs) {
      const day = sub.created_at ? sub.created_at.substring(0, 10) : null;
      if (day) {
        if (!dailyCounts[day]) dailyCounts[day] = { created: 0, active: 0, cancelled: 0 };
        dailyCounts[day].created++;
        if (sub.status === 'active') dailyCounts[day].active++;
        if (sub.status === 'cancelled') dailyCounts[day].cancelled++;
      }
    }

    if (subs.length < 250) break; // dernière page
  }

  // 4. Get recent cancellations (last 30 days) — pagination page-based.
  for (let cancelPage = 1; cancelPage <= 20; cancelPage++) {
    const url = `${baseUrl}/subscriptions?status=cancelled&updated_at_min=${createdMin}T00:00:00&limit=250&sort_by=updated_at-asc&page=${cancelPage}`;
    const cancelRes2 = await fetch(url, { headers });
    if (!cancelRes2.ok) {
      console.error(`[Recharge] cancelled subs page ${cancelPage} failed: ${cancelRes2.status} ${await cancelRes2.text()}`);
      break;
    }
    const cancelJson = await cancelRes2.json();
    const subs = cancelJson.subscriptions || [];
    if (subs.length === 0) break;

    for (const sub of subs) {
      const day = sub.cancelled_at ? sub.cancelled_at.substring(0, 10) : (sub.updated_at ? sub.updated_at.substring(0, 10) : null);
      if (day) {
        if (!dailyCounts[day]) dailyCounts[day] = { created: 0, active: 0, cancelled: 0 };
        dailyCounts[day].cancelled++;
      }
    }

    if (subs.length < 250) break;
  }

  // 5. Get ALL active subscriptions for product breakdown — pagination page-based.
  const productCounts = {}; // { productTitle: count }
  let pagesFetched = 0;
  for (let activePage = 1; activePage <= 40; activePage++) {
    const url = `${baseUrl}/subscriptions?status=active&limit=250&page=${activePage}`;
    const activeRes = await fetch(url, { headers });
    if (!activeRes.ok) {
      console.error(`[Recharge] active subs page ${activePage} failed: ${activeRes.status} ${await activeRes.text()}`);
      break;
    }
    const activeJson = await activeRes.json();
    const subs = activeJson.subscriptions || [];
    if (subs.length === 0) break;

    for (const sub of subs) {
      const title = sub.product_title || 'Inconnu';
      productCounts[title] = (productCounts[title] || 0) + 1;
    }
    pagesFetched = activePage;
    if (subs.length < 250) break; // dernière page
  }
  const activeFetched = Object.values(productCounts).reduce((s, v) => s + v, 0);
  // Fallback : si le count endpoint a échoué (activeCountFromEndpoint === false),
  // utilise le total réel des subs parcourues comme activeCount.
  if (!activeCountFromEndpoint) {
    activeCount = activeFetched;
    console.log(`[Recharge] activeCount = ${activeCount} (via pagination fallback, ${pagesFetched} pages)`);
  } else if (activeFetched < activeCount) {
    console.warn(`[Recharge] ⚠ ${activeCount - activeFetched} subs manquants (fetched ${activeFetched}/${activeCount} sur ${pagesFetched} pages)`);
  }

  // Build product breakdown sorted by count
  const byProduct = Object.entries(productCounts)
    .map(([product, count]) => ({ product, count }))
    .sort((a, b) => b.count - a.count);

  // Group by category: Litière vs Box Jouet vs Fontaines & Filtres vs APE vs Autre.
  // Fontaine + Kit de filtration sont regroupés dans la même catégorie car
  // le kit de filtration est proposé en abonnement à l'achat d'une fontaine.
  // APE = antiparasitaires (colliers + pipettes DeBonPoil).
  const byCategory = { 'Litière': 0, 'Box Jouet': 0, 'Fontaines & Filtres': 0, 'APE (antiparasitaires)': 0, 'Autre': 0 };
  for (const { product, count } of byProduct) {
    const lower = product.toLowerCase();
    if (lower.includes('litière') || lower.includes('litiere')) byCategory['Litière'] += count;
    else if (lower.includes('box jouet') || lower.includes('box jouets')) byCategory['Box Jouet'] += count;
    else if (lower.includes('fontaine') || lower.includes('filtration')) byCategory['Fontaines & Filtres'] += count;
    else if (lower.includes('parasit')) byCategory['APE (antiparasitaires)'] += count;
    else byCategory['Autre'] += count;
  }

  // Build sorted daily trend
  const dailyTrend = Object.entries(dailyCounts)
    .map(([date, counts]) => ({ date, ...counts }))
    .sort((a, b) => a.date.localeCompare(b.date));

  return {
    activeSubscriptions: activeCount,
    cancelledSubscriptions: cancelledCount,
    totalSubscriptions: activeCount + cancelledCount,
    newLast30d: dailyTrend.reduce((s, d) => s + d.created, 0),
    dailyTrend,
    byProduct,
    byCategory,
  };
}

app.get('/api/recharge/subscriptions', async (req, res) => {
  try {
    const token = process.env.RECHARGE_API_TOKEN;
    if (!token) return res.status(400).json({ error: 'Recharge non configuré. Ajoutez RECHARGE_API_TOKEN dans les variables d\'environnement.' });

    const forceRefresh = req.query.refresh === '1';
    if (!forceRefresh) {
      const cached = cache.getRechargeSnapshot(RECHARGE_CACHE_TTL);
      if (cached) return res.json(cached);
    }

    const data = await fetchRechargeSubscriptions();
    if (!data) return res.status(500).json({ error: 'Erreur API Recharge (data null)' });

    cache.setRechargeSnapshot(data);
    res.json(data);
  } catch (err) {
    console.error('[Recharge] Error:', err.message);
    return res.status(500).json({ error: err.message || String(err) });
  }
});

// Debug: verify Shopify net sales calculation vs Shopify Analytics
app.get('/api/shopify/verify', async (req, res) => {
  try {
    const start = req.query.start || formatDate(new Date());
    const end = req.query.end || start;
    const orders = await fetchAllShopifyOrders(start, end);
    const metrics = computeShopifyMetrics(orders);

    // Detailed breakdown
    const validOrders = orders.filter(o => o.financial_status !== 'voided');
    const details = validOrders.map(o => {
      const subtotalTTC = parseFloat(o.subtotal_price || 0);
      const tax = parseFloat(o.total_tax || 0);
      const subtotalHT = subtotalTTC - tax;
      const total = parseFloat(o.total_price || 0);
      const discount = parseFloat(o.total_discounts || 0);
      let refundedItems = 0;
      (o.refunds || []).forEach(r => {
        (r.refund_line_items || []).forEach(rli => { refundedItems += getRefundLineItemSubtotal(rli); });
        // order_adjustments excluded: refund_discrepancy duplicates line item totals
      });
      const netHT = o.financial_status === 'refunded' ? 0 : subtotalHT - refundedItems;
      return {
        id: o.id,
        date: toParisDate(o.created_at),
        source: o.source_name,
        status: o.financial_status,
        subtotal_TTC: subtotalTTC,
        subtotal_HT: subtotalHT,
        total_TTC: total,
        tax,
        discount,
        refundedItems,
        refundedAdj,
        net_HT: netHT,
      };
    });

    // Totals
    const sumSubtotalTTC = details.reduce((s, d) => s + d.subtotal_TTC, 0);
    const sumSubtotalHT = details.reduce((s, d) => s + d.subtotal_HT, 0);
    const sumTotal = details.reduce((s, d) => s + d.total_TTC, 0);
    const sumTax = details.reduce((s, d) => s + d.tax, 0);
    const sumRefundItems = details.reduce((s, d) => s + d.refundedItems, 0);
    const sumRefundAdj = details.reduce((s, d) => s + d.refundedAdj, 0);
    const sumRefunds = sumRefundItems + sumRefundAdj;
    const sumNetHT = details.reduce((s, d) => s + d.net_HT, 0);

    res.json({
      period: { start, end },
      timezone: 'Europe/Paris',
      orderCount: details.length,
      countableOrders: metrics.totalOrders,
      totals: {
        subtotal_TTC: Math.round(sumSubtotalTTC * 100) / 100,
        subtotal_HT: Math.round(sumSubtotalHT * 100) / 100,
        total_TTC: Math.round(sumTotal * 100) / 100,
        tax: Math.round(sumTax * 100) / 100,
        refunds_items: Math.round(sumRefundItems * 100) / 100,
        refunds_adjustments: Math.round(sumRefundAdj * 100) / 100,
        refunds_total: Math.round(sumRefunds * 100) / 100,
        netSales_HT: Math.round(sumNetHT * 100) / 100,
      },
      dashboardNetSales: Math.round(metrics.netSales * 100) / 100,
      hint: 'Comparez netSales_HT avec "Ventes nettes" Shopify (les deux sont HT après remboursements).',
      orders: details,
    });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/objectives', async (req, res) => {
  try {
    const now = new Date();
    const year = now.getFullYear();
    const month = now.getMonth() + 1;
    const yesterday = new Date(now);
    yesterday.setDate(yesterday.getDate() - 1);

    const obj = getObjective(year, month);
    if (!obj) return res.json({ configured: false });

    const monthStart = `${year}-${String(month).padStart(2, '0')}-01`;
    const qMonths = Object.keys(obj.quarterObj.months).map(Number).sort((a, b) => a - b);
    const quarterStart = `${year}-${String(qMonths[0]).padStart(2, '0')}-01`;

    const todayStr = formatDate(now);
    const daysInMonth = new Date(year, month, 0).getDate();
    const daysElapsedMonth = now.getDate();
    const quarterStartDate = new Date(`${quarterStart}T00:00:00`);
    const quarterEndDate = new Date(year, qMonths[qMonths.length - 1], 0);
    const totalDaysQuarter = Math.round((quarterEndDate - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
    const daysElapsedQuarter = Math.round((now - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;

    // Use cache for QTD (which includes MTD) + today
    await ensureCached(quarterStart, todayStr);

    // Helper: total CA HT = netSales + shippingHT
    const getCA = (agg) => agg.shopify.netSales + (agg.shopify.shippingHT || 0);
    // Helper: Meta+Google+TikTok spend with notoriety deduction applied
    const adjustedAdSpend = (agg, startStr, endStr) => {
      const adj = getNotorietyAdjustment(startStr, endStr);
      return Math.max(0, agg.meta.spend - adj.metaTotal)
           + Math.max(0, agg.google.spend - adj.googleTotal)
           + agg.tiktok.spend;
    };

    // Daily stats (today)
    const dayData = aggregateFromCache(todayStr, todayStr);
    const dayFreelance = FREELANCE_MONTHLY_COST / daysInMonth;
    const daySpend = adjustedAdSpend(dayData, todayStr, todayStr) + dayFreelance;
    const dayCA = getCA(dayData);
    const dayRatio = dayCA > 0 ? (daySpend / dayCA) * 100 : 0;
    const dailyCATarget = obj.monthObj.ca / daysInMonth;
    const dayProgressCA = dailyCATarget > 0 ? (dayCA / dailyCATarget) * 100 : 0;

    const mtd = aggregateFromCache(monthStart, todayStr);
    const mtdCA = getCA(mtd);
    const freelanceMTD = getFreelanceCostForRange(monthStart, todayStr);
    const spendMTD = adjustedAdSpend(mtd, monthStart, todayStr) + freelanceMTD;
    const ratioMTD = mtdCA > 0 ? (spendMTD / mtdCA) * 100 : 0;
    const projectedCA_month = daysElapsedMonth > 0 ? (mtdCA / daysElapsedMonth) * daysInMonth : 0;
    const projectedSpend_month = daysElapsedMonth > 0 ? (spendMTD / daysElapsedMonth) * daysInMonth : 0;
    const projectedRatio_month = projectedCA_month > 0 ? (projectedSpend_month / projectedCA_month) * 100 : 0;

    const qtd = aggregateFromCache(quarterStart, todayStr);
    const qtdCA = getCA(qtd);
    const freelanceQTD = getFreelanceCostForRange(quarterStart, todayStr);
    const spendQTD = adjustedAdSpend(qtd, quarterStart, todayStr) + freelanceQTD;
    const ratioQTD = qtdCA > 0 ? (spendQTD / qtdCA) * 100 : 0;
    const projectedCA_quarter = daysElapsedQuarter > 0 ? (qtdCA / daysElapsedQuarter) * totalDaysQuarter : 0;
    const projectedSpend_quarter = daysElapsedQuarter > 0 ? (spendQTD / daysElapsedQuarter) * totalDaysQuarter : 0;
    const projectedRatio_quarter = projectedCA_quarter > 0 ? (projectedSpend_quarter / projectedCA_quarter) * 100 : 0;

    const monthNames = ['', 'Janvier', 'Février', 'Mars', 'Avril', 'Mai', 'Juin', 'Juillet', 'Août', 'Septembre', 'Octobre', 'Novembre', 'Décembre'];

    const dayNames = ['Dimanche', 'Lundi', 'Mardi', 'Mercredi', 'Jeudi', 'Vendredi', 'Samedi'];
    const dayLabel = `${dayNames[now.getDay()]} ${now.getDate()} ${monthNames[month]}`;

    res.json({
      configured: true,
      day: {
        label: dayLabel,
        currentCA: dayCA,
        currentSpend: daySpend,
        currentRatio: dayRatio,
        dailyCATarget,
        progressCA: dayProgressCA,
        objectiveRatio: obj.monthObj.ratio,
      },
      month: {
        label: monthNames[month] + ' ' + year,
        objectiveCA: obj.monthObj.ca, objectiveRatio: obj.monthObj.ratio,
        currentCA: mtdCA, currentSpend: spendMTD, currentRatio: ratioMTD,
        projectedCA: projectedCA_month, projectedRatio: projectedRatio_month,
        progressCA: (mtdCA / obj.monthObj.ca) * 100,
        daysElapsed: daysElapsedMonth, daysTotal: daysInMonth,
      },
      quarter: {
        label: obj.quarter + ' ' + year,
        objectiveCA: obj.quarterObj.ca, objectiveRatio: obj.quarterObj.ratio,
        currentCA: qtdCA, currentSpend: spendQTD, currentRatio: ratioQTD,
        projectedCA: projectedCA_quarter, projectedRatio: projectedRatio_quarter,
        progressCA: (qtdCA / obj.quarterObj.ca) * 100,
        daysElapsed: daysElapsedQuarter, daysTotal: totalDaysQuarter,
      },
    });
  } catch (err) {
    console.error('Objectives error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// PRODUCT BREAKDOWN BY CATEGORY
// ============================================================

app.get('/api/product-breakdown', async (req, res) => {
  try {
    if (!process.env.SHOPIFY_STORE_URL || !process.env.SHOPIFY_ACCESS_TOKEN) {
      return res.json({ configured: false });
    }

    const period = req.query.period || 'mtd'; // mtd | qtd | ytd | custom
    const now = new Date();
    const year = now.getFullYear();
    const month = now.getMonth() + 1;
    const todayStr = formatDate(now);
    const daysInMonth = new Date(year, month, 0).getDate();
    const daysElapsedMonth = now.getDate();
    const monthStart = `${year}-${String(month).padStart(2, '0')}-01`;

    const obj = getObjective(year, month);

    // Compute period start, label, days
    let periodStart, periodEnd, periodLabel, daysElapsed, daysTotal;

    if (req.query.start && req.query.end) {
      // Custom date range
      periodStart = req.query.start;
      periodEnd = req.query.end;
      const s = new Date(periodStart + 'T00:00:00');
      const e = new Date(periodEnd + 'T00:00:00');
      daysTotal = Math.round((e - s) / (1000 * 60 * 60 * 24)) + 1;
      daysElapsed = daysTotal;
      periodLabel = `${periodStart} → ${periodEnd}`;
    } else if (period === 'ytd') {
      periodStart = `${year}-01-01`;
      periodEnd = todayStr;
      periodLabel = `Année ${year}`;
      const startDate = new Date(`${periodStart}T00:00:00`);
      const endOfYear = new Date(year, 11, 31);
      daysTotal = Math.round((endOfYear - startDate) / (1000 * 60 * 60 * 24)) + 1;
      daysElapsed = Math.round((now - startDate) / (1000 * 60 * 60 * 24)) + 1;
    } else if (period === 'qtd') {
      periodEnd = todayStr;
      if (obj) {
        const qMonths = Object.keys(obj.quarterObj.months).map(Number).sort((a, b) => a - b);
        periodStart = `${year}-${String(qMonths[0]).padStart(2, '0')}-01`;
        const quarterStartDate = new Date(`${periodStart}T00:00:00`);
        const quarterEndDate = new Date(year, qMonths[qMonths.length - 1], 0);
        daysTotal = Math.round((quarterEndDate - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
        daysElapsed = Math.round((now - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
      } else {
        const qMonth = Math.floor((month - 1) / 3) * 3 + 1;
        periodStart = `${year}-${String(qMonth).padStart(2, '0')}-01`;
        const quarterStartDate = new Date(`${periodStart}T00:00:00`);
        const quarterEndDate = new Date(year, qMonth + 2, 0);
        daysTotal = Math.round((quarterEndDate - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
        daysElapsed = Math.round((now - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
      }
      const qNum = Math.ceil(month / 3);
      periodLabel = `Q${qNum} ${year}`;
    } else {
      // mtd (default)
      periodStart = monthStart;
      periodEnd = todayStr;
      daysElapsed = daysElapsedMonth;
      daysTotal = daysInMonth;
      const monthNames2 = ['', 'Janvier', 'Février', 'Mars', 'Avril', 'Mai', 'Juin', 'Juillet', 'Août', 'Septembre', 'Octobre', 'Novembre', 'Décembre'];
      periodLabel = `${monthNames2[month]} ${year}`;
    }

    const [typeMap, orders] = await Promise.all([
      getProductTypeMap(),
      fetchOrdersWithLineItems(periodStart, periodEnd),
    ]);

    // Build refund map: line_item_id → refunded quantity
    const refundMap = {};
    orders.forEach(order => {
      if (order.refunds) {
        order.refunds.forEach(refund => {
          (refund.refund_line_items || []).forEach(rli => {
            refundMap[rli.line_item_id] = (refundMap[rli.line_item_id] || 0) + rli.quantity;
          });
        });
      }
    });

    // Aggregate by product type + also by SKU inside each type (for the
    // click-to-expand SKU detail view in the frontend table).
    const typeAgg = {}; // { product_type: { units, ca, variants: { sku: {sku,title,variantTitle,units,ca} } } }
    let totalUnits = 0, totalCA = 0;

    orders.forEach(order => {
      if (order.financial_status === 'voided') return;
      (order.line_items || []).forEach(li => {
        const productType = typeMap[li.product_id] || 'Autre';
        const refunded = refundMap[li.id] || 0;
        const netQty = li.quantity - refunded;
        if (netQty <= 0) return;

        // CA HT = price × qty (price is already after discount per item)
        const ca = parseFloat(li.price || 0) * netQty;

        if (!typeAgg[productType]) typeAgg[productType] = { units: 0, ca: 0, variants: {} };
        typeAgg[productType].units += netQty;
        typeAgg[productType].ca += ca;

        // Per-SKU rollup inside the type
        const sku = (li.sku || '').trim() || `PID-${li.product_id}`;
        const vs = typeAgg[productType].variants;
        if (!vs[sku]) {
          vs[sku] = {
            sku,
            title: li.title || '',
            variantTitle: li.variant_title || '',
            units: 0,
            ca: 0,
          };
        }
        vs[sku].units += netQty;
        vs[sku].ca += ca;
        totalUnits += netQty;
        totalCA += ca;
      });
    });

    // Aggregate into categories
    const categories = PRODUCT_CATEGORIES.map(cat => {
      let units = 0, ca = 0;
      cat.types.forEach(t => {
        if (typeAgg[t]) {
          units += typeAgg[t].units;
          ca += typeAgg[t].ca;
        }
      });
      let objectiveCA = 0;
      if (obj) {
        if (period === 'ytd') {
          // Sum all months' objectives for the year
          objectiveCA = obj.monthObj.ca * 12 * (cat.pct / 100); // approximate
        } else if (period === 'qtd') {
          objectiveCA = obj.quarterObj.ca * (cat.pct / 100);
        } else {
          objectiveCA = obj.monthObj.ca * (cat.pct / 100);
        }
      }
      const progressCA = objectiveCA > 0 ? (ca / objectiveCA) * 100 : 0;
      const projectedCA = daysElapsed > 0 ? (ca / daysElapsed) * daysTotal : 0;
      return {
        name: cat.name,
        color: cat.color,
        pct: cat.pct,
        units,
        ca,
        pctOfTotal: totalCA > 0 ? (ca / totalCA) * 100 : 0,
        objectiveCA,
        progressCA,
        projectedCA,
        types: cat.types.slice(), // exposed so the UI can filter the detailed table on category click
      };
    });

    // "Autres" — everything not in a category
    const categorizedTypes = new Set(PRODUCT_CATEGORIES.flatMap(c => c.types));
    let autresUnits = 0, autresCA = 0;
    const autresTypes = [];
    Object.entries(typeAgg).forEach(([type, data]) => {
      if (!categorizedTypes.has(type)) {
        autresUnits += data.units;
        autresCA += data.ca;
        autresTypes.push(type);
      }
    });
    if (autresCA > 0) {
      categories.push({
        name: 'Autres',
        color: '#b2bec3',
        pct: 0,
        units: autresUnits,
        ca: autresCA,
        pctOfTotal: totalCA > 0 ? (autresCA / totalCA) * 100 : 0,
        objectiveCA: 0,
        progressCA: 0,
        projectedCA: 0,
        types: autresTypes,
      });
    }

    // All product types for the detailed breakdown (with SKU-level rows
    // so the UI can expand a row to reveal its variants).
    const allTypes = Object.entries(typeAgg)
      .map(([type, data]) => {
        const variants = Object.values(data.variants || {})
          .sort((a, b) => b.ca - a.ca)
          .map(v => ({
            sku: v.sku,
            title: v.title,
            variantTitle: v.variantTitle,
            units: v.units,
            ca: Math.round(v.ca * 100) / 100,
            pctOfType: data.ca > 0 ? (v.ca / data.ca) * 100 : 0,
          }));
        return {
          type,
          units: data.units,
          ca: data.ca,
          pctOfTotal: totalCA > 0 ? (data.ca / totalCA) * 100 : 0,
          variants,
        };
      })
      .sort((a, b) => b.ca - a.ca);

    res.json({
      configured: true,
      period: {
        label: periodLabel,
        start: periodStart,
        end: periodEnd,
        daysElapsed,
        daysTotal,
      },
      totalUnits,
      totalCA,
      categories,
      allTypes,
    });
  } catch (err) {
    console.error('Product breakdown error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// F+D SKUs for export (Shopify 7-digit SKUs)
const EXPORT_FD_SKUS = [
  '8211742', // Kit de filtration
  '8211653', // Fontaine sans fil, Verte
  '8211660', // Fontaine sans fil, Crème
  '8211676', // Fontaine sans fil, Pêche
  '8229541', // Fontaine sans fil, Mocha
  '8211682', // Fontaine filaire, Verte
  '8211699', // Fontaine filaire, Crème
  '8211707', // Fontaine filaire, Pêche
  '8229558', // Fontaine filaire, Mocha
  '8211713', // Distributeur, Verte
  '8211720', // Distributeur, Crème
  '8211736', // Distributeur, Pêche
  '8229564', // Distributeur, Mocha
  '8211759', // Sachets absorbeurs humidité
];
const EXPORT_FD_SKUS_SET = new Set(EXPORT_FD_SKUS);
// Match SKU exactly or by prefix (Amazon adds suffixes like _FBM, -FBM)
function isFDSku(sku) {
  if (!sku) return false;
  if (EXPORT_FD_SKUS_SET.has(sku)) return true;
  return EXPORT_FD_SKUS.some(s => sku.startsWith(s));
}

// EXPORT PRODUCT VARIANTS — Fontaines & Distributeurs by SKU
// ============================================================

app.get('/api/export/product-variants', async (req, res) => {
  try {
    const source = req.query.source || 'shopify';

    if (source === 'amazon') {
      // Determine period
      const period = req.query.period || 'mtd';
      const now = new Date();
      const year = now.getFullYear();
      const month = now.getMonth() + 1;
      let periodStart, periodEnd;

      if (req.query.start && req.query.end) {
        periodStart = req.query.start;
        periodEnd = req.query.end;
      } else if (period === 'ytd') {
        periodStart = `${year}-01-01`;
        periodEnd = formatDate(now);
      } else if (period === 'qtd') {
        const qStart = Math.floor((month - 1) / 3) * 3 + 1;
        periodStart = `${year}-${String(qStart).padStart(2, '0')}-01`;
        periodEnd = formatDate(now);
      } else {
        periodStart = `${year}-${String(month).padStart(2, '0')}-01`;
        periodEnd = formatDate(now);
      }

      // Check for missing months — trigger background fetch if needed
      const startMonth = periodStart.substring(0, 7);
      const endMonth = periodEnd.substring(0, 7);
      const missingMonths = [];
      const checkD = new Date(startMonth + '-01');
      const checkEndD = new Date(endMonth + '-01');
      while (checkD <= checkEndD) {
        const mk = `${checkD.getFullYear()}-${String(checkD.getMonth() + 1).padStart(2, '0')}`;
        if (Object.keys(cache.getAmazonMonth(mk)).length === 0) {
          missingMonths.push(mk);
        }
        checkD.setMonth(checkD.getMonth() + 1);
      }

      if (missingMonths.length > 0) {
        // Launch fetch in background, return status immediately
        missingMonths.forEach(mk => {
          const mStart = `${mk}-01`;
          const y = parseInt(mk.split('-')[0]), m = parseInt(mk.split('-')[1]);
          const lastDay = new Date(y, m, 0).getDate();
          const mEnd = `${mk}-${String(lastDay).padStart(2, '0')}`;
          console.log(`[Amazon Export] Background fetch for ${mk}...`);
          fetchAmazonTopProducts(mStart, mEnd).then(() => {
            console.log(`[Amazon Export] ${mk} done — ${Object.keys(cache.getAmazonMonth(mk)).length} products`);
          }).catch(err => console.error(`[Amazon Export] ${mk} error:`, err.message));
        });
        return res.json({ source: 'amazon', rows: [], fetching: true, missingMonths });
      }

      // Aggregate across all months in the period, keyed by SellerSKU
      const merged = {}; // keyed by sku
      const d = new Date(startMonth + '-01');
      const endD = new Date(endMonth + '-01');
      while (d <= endD) {
        const mk = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`;
        const monthData = cache.getAmazonMonth(mk);
        Object.values(monthData).forEach(p => {
          const sku = p.sku || '';
          if (!isFDSku(sku)) return; // filter to F+D SKU list
          if (!merged[sku]) merged[sku] = { name: p.name, sku, asin: p.asin, units: 0, ca: 0 };
          merged[sku].units += p.units;
          merged[sku].ca += p.ca;
        });
        d.setMonth(d.getMonth() + 1);
      }

      const products = Object.values(merged);
      let totalVol = 0, totalCA = 0;
      products.forEach(p => { totalVol += p.units; totalCA += p.ca; });

      const rows = products
        .sort((a, b) => b.units - a.units)
        .map(p => ({
          name: p.name,
          sku: p.sku,
          volume: p.units,
          pctVolume: totalVol > 0 ? ((p.units / totalVol) * 100) : 0,
          ca: Math.round(p.ca * 100) / 100,
          pctCA: totalCA > 0 ? ((p.ca / totalCA) * 100) : 0,
        }));

      // Debug: log what months were scanned and what was found
      const monthsScanned = [];
      const dScan = new Date(startMonth + '-01');
      while (dScan <= endD) {
        const mk2 = `${dScan.getFullYear()}-${String(dScan.getMonth() + 1).padStart(2, '0')}`;
        const md = cache.getAmazonMonth(mk2);
        monthsScanned.push({ month: mk2, productCount: Object.keys(md).length });
        dScan.setMonth(dScan.getMonth() + 1);
      }
      console.log('[Amazon Export]', { periodStart, periodEnd, startMonth, endMonth: periodEnd.substring(0, 7), monthsScanned, mergedCount: products.length, totalVol, totalCA });

      return res.json({ source: 'amazon', start: periodStart, end: periodEnd, rows, totalVolume: totalVol, totalCA: Math.round(totalCA * 100) / 100, _debug: { monthsScanned, mergedCount: products.length } });
    }

    // Shopify: aggregate by variant SKU for Fontaines & Distributeurs
    const period = req.query.period || 'mtd';
    let periodStart, periodEnd;
    const now = new Date();
    const year = now.getFullYear();
    const month = now.getMonth() + 1;

    if (req.query.start && req.query.end) {
      periodStart = req.query.start;
      periodEnd = req.query.end;
    } else if (period === 'ytd') {
      periodStart = `${year}-01-01`;
      periodEnd = formatDate(now);
    } else if (period === 'qtd') {
      const qStart = Math.floor((month - 1) / 3) * 3 + 1;
      periodStart = `${year}-${String(qStart).padStart(2, '0')}-01`;
      periodEnd = formatDate(now);
    } else {
      periodStart = `${year}-${String(month).padStart(2, '0')}-01`;
      periodEnd = formatDate(now);
    }

    const orders = await fetchOrdersWithLineItems(periodStart, periodEnd);

    // Build refund map
    const refundMap = {};
    orders.forEach(order => {
      if (order.refunds) {
        order.refunds.forEach(refund => {
          (refund.refund_line_items || []).forEach(rli => {
            refundMap[rli.line_item_id] = (refundMap[rli.line_item_id] || 0) + rli.quantity;
          });
        });
      }
    });

    // Aggregate by SKU, filter by explicit F+D SKU list
    const skuAgg = {};
    let totalVol = 0, totalCA = 0;

    orders.forEach(order => {
      if (order.financial_status === 'voided') return;
      (order.line_items || []).forEach(li => {
        if (!isFDSku(li.sku)) return;

        const refunded = refundMap[li.id] || 0;
        const netQty = li.quantity - refunded;
        if (netQty <= 0) return;

        // CA HT: li.price is TTC in French stores, divide by 1.20 for HT
        const ca = (parseFloat(li.price || 0) / 1.20) * netQty;
        const sku = li.sku || `PID-${li.product_id}`;
        const name = li.variant_title
          ? `${li.title}, ${li.variant_title}`
          : li.title;

        if (!skuAgg[sku]) skuAgg[sku] = { name, sku, volume: 0, ca: 0 };
        skuAgg[sku].volume += netQty;
        skuAgg[sku].ca += ca;
        totalVol += netQty;
        totalCA += ca;
      });
    });

    const rows = Object.values(skuAgg)
      .sort((a, b) => b.volume - a.volume)
      .map(p => ({
        ...p,
        ca: Math.round(p.ca * 100) / 100,
        pctVolume: totalVol > 0 ? ((p.volume / totalVol) * 100) : 0,
        pctCA: totalCA > 0 ? ((p.ca / totalCA) * 100) : 0,
      }));

    res.json({ source: 'shopify', start: periodStart, end: periodEnd, rows, totalVolume: totalVol, totalCA });
  } catch (err) {
    console.error('Export product variants error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// AMAZON SP-API + ADS API
// ============================================================

async function getAmazonAccessToken() {
  const clientId = process.env.AMAZON_SP_CLIENT_ID;
  const clientSecret = process.env.AMAZON_SP_CLIENT_SECRET;
  const refreshToken = process.env.AMAZON_SP_REFRESH_TOKEN;
  if (!clientId || !clientSecret || !refreshToken) return null;

  const res = await fetch('https://api.amazon.com/auth/o2/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'refresh_token',
      refresh_token: refreshToken,
      client_id: clientId,
      client_secret: clientSecret,
    }).toString(),
  });
  if (!res.ok) { console.error('[Amazon] Token error:', await res.text()); return null; }
  const json = await res.json();
  return json.access_token;
}

async function fetchAmazonSalesMetrics(start, end) {
  const token = await getAmazonAccessToken();
  const marketplaceId = process.env.AMAZON_MARKETPLACE_ID || 'A13V1IB3VIYZZH';
  if (!token) return null;

  const url = `https://sellingpartnerapi-eu.amazon.com/sales/v1/orderMetrics?` +
    new URLSearchParams({
      marketplaceIds: marketplaceId,
      interval: `${start}T00:00:00+00:00--${end}T23:59:59+00:00`,
      granularity: 'Day',
    }).toString();

  const res = await fetch(url, {
    headers: { 'x-amz-access-token': token, 'Content-Type': 'application/json' },
  });
  if (!res.ok) { console.error('[Amazon] Sales error:', res.status, await res.text()); return null; }
  const json = await res.json();
  return json.payload || [];
}

// ============================================================
// AMAZON PRODUCT STATS — backed by cache.js (SQLite on Railway volume)
// ============================================================

async function fetchAmazonTopProducts(start, end) {
  const token = await getAmazonAccessToken();
  const marketplaceId = process.env.AMAZON_MARKETPLACE_ID || 'A13V1IB3VIYZZH';
  if (!token) return [];

  // Month key for storage (e.g. "2026-04")
  const monthKey = start.substring(0, 7);

  // Determine where to start fetching from (incremental via watermark)
  const lastFetchTime = cache.getAmazonFetchWatermark(monthKey);
  const createdAfter = lastFetchTime || `${start}T00:00:00Z`;
  const twoMinAgo = new Date(Date.now() - 3 * 60 * 1000).toISOString();
  const createdBefore = `${end}T23:59:59Z` < twoMinAgo ? `${end}T23:59:59Z` : twoMinAgo;

  // Skip if last fetch was less than 10 min ago
  if (lastFetchTime) {
    const lastFetchDate = new Date(lastFetchTime);
    if (Date.now() - lastFetchDate.getTime() < 10 * 60 * 1000) {
      const monthData = cache.getAmazonMonth(monthKey);
      return Object.values(monthData).sort((a, b) => b.ca - a.ca).slice(0, 5);
    }
  }

  // Fetch all new orders since last fetch (paginate)
  const allOrders = [];
  let nextToken = null;
  let page = 0;
  do {
    const params = nextToken
      ? { NextToken: nextToken }
      : {
          MarketplaceIds: marketplaceId,
          CreatedAfter: createdAfter,
          CreatedBefore: createdBefore,
          OrderStatuses: 'Shipped,Unshipped',
          MaxResultsPerPage: '100',
        };
    const url = `https://sellingpartnerapi-eu.amazon.com/orders/v0/orders?` +
      new URLSearchParams(params).toString();
    const res = await fetch(url, {
      headers: { 'x-amz-access-token': token, 'Content-Type': 'application/json' },
    });
    if (!res.ok) { console.error('[Amazon] Orders error:', res.status, await res.text()); break; }
    const json = await res.json();
    allOrders.push(...(json.payload?.Orders || []));
    nextToken = json.payload?.NextToken || null;
    page++;
  } while (nextToken && page < 20); // max 2000 orders per fetch

  console.log(`[Amazon] Incremental fetch: ${allOrders.length} new orders since ${createdAfter}`);

  if (allOrders.length === 0) {
    cache.setAmazonFetchWatermark(monthKey, createdBefore);
    const monthData = cache.getAmazonMonth(monthKey);
    return Object.values(monthData).sort((a, b) => b.ca - a.ca).slice(0, 5);
  }

  // Accumulate on top of the existing month state (shallow copy so cache RAM isn't mutated mid-loop)
  const existing = cache.getAmazonMonth(monthKey);
  const productAgg = { ...existing };
  const newlyProcessedOrderIds = [];

  for (let i = 0; i < allOrders.length; i += 5) {
    const batch = allOrders.slice(i, i + 5).filter(o => !cache.isAmazonOrderProcessed(monthKey, o.AmazonOrderId));
    if (batch.length === 0) continue;

    const results = await Promise.all(batch.map(async (order) => {
      const itemsUrl = `https://sellingpartnerapi-eu.amazon.com/orders/v0/orders/${order.AmazonOrderId}/orderItems`;
      try {
        const itemsRes = await fetch(itemsUrl, {
          headers: { 'x-amz-access-token': token, 'Content-Type': 'application/json' },
        });
        if (itemsRes.status === 429) {
          await new Promise(r => setTimeout(r, 3000));
          const retry = await fetch(itemsUrl, {
            headers: { 'x-amz-access-token': token, 'Content-Type': 'application/json' },
          });
          if (!retry.ok) return { orderId: order.AmazonOrderId, items: null };
          return { orderId: order.AmazonOrderId, items: await retry.json() };
        }
        if (!itemsRes.ok) return { orderId: order.AmazonOrderId, items: null };
        return { orderId: order.AmazonOrderId, items: await itemsRes.json() };
      } catch { return { orderId: order.AmazonOrderId, items: null }; }
    }));

    results.forEach(r => {
      if (!r.items) return;
      newlyProcessedOrderIds.push(r.orderId);
      (r.items.payload?.OrderItems || []).forEach(item => {
        const asin = item.ASIN || 'unknown';
        const name = item.Title || asin;
        const sku = item.SellerSKU || '';
        const qty = parseInt(item.QuantityOrdered || 0);
        const price = parseFloat(item.ItemPrice?.Amount || 0);
        if (!productAgg[asin]) productAgg[asin] = { name, asin, sku, units: 0, ca: 0 };
        if (sku && !productAgg[asin].sku) productAgg[asin].sku = sku;
        productAgg[asin].units += qty;
        productAgg[asin].ca += price;
      });
    });

    // Pause between batches for rate limits
    if (i + 5 < allOrders.length) await new Promise(r => setTimeout(r, 1200));
  }

  // Persist via cache module (write-through to SQLite)
  cache.upsertAmazonProducts(monthKey, productAgg);
  if (newlyProcessedOrderIds.length > 0) {
    cache.markAmazonOrdersProcessedBulk(monthKey, newlyProcessedOrderIds);
  }
  cache.setAmazonFetchWatermark(monthKey, createdBefore);

  console.log(`[Amazon] Saved ${Object.keys(productAgg).length} products, ${newlyProcessedOrderIds.length} new orders processed for ${monthKey}`);

  return Object.values(productAgg).sort((a, b) => b.ca - a.ca).slice(0, 5);
}

async function getAmazonAdsAccessToken() {
  const clientId = process.env.AMAZON_ADS_CLIENT_ID;
  const clientSecret = process.env.AMAZON_ADS_CLIENT_SECRET;
  const refreshToken = process.env.AMAZON_ADS_REFRESH_TOKEN;
  if (!clientId || !clientSecret || !refreshToken) return null;

  const res = await fetch('https://api.amazon.com/auth/o2/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'refresh_token',
      refresh_token: refreshToken,
      client_id: clientId,
      client_secret: clientSecret,
    }).toString(),
  });
  if (!res.ok) return null;
  const json = await res.json();
  return json.access_token;
}

// Amazon Ads spend — persistent state lives in cache module (SQLite via cache.js)
// We keep only runtime flags here; spend + lastUpdate are read/written via cache.*
let amazonAdSpendFetching = false;
let amazonAdSpendPromise = null; // shared promise so callers can await an in-progress refresh

// Request one report, poll, download, return spend total
async function fetchOneAdReport(token, profileId, adProduct, reportTypeId, start, end) {
  const headers = {
    'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
    'Amazon-Advertising-API-Scope': profileId,
    Authorization: `Bearer ${token}`,
  };

  // Step 1: Request report (with retry on 429)
  let reportId;
  for (let retry = 0; retry < 5; retry++) {
    const reportRes = await fetch('https://advertising-api-eu.amazon.com/reporting/reports', {
      method: 'POST',
      headers: { ...headers, 'Content-Type': 'application/vnd.createasyncreportrequest.v3+json' },
      body: JSON.stringify({
        startDate: start,
        endDate: end,
        configuration: {
          adProduct,
          groupBy: ['campaign'],
          columns: [adProduct === 'SPONSORED_PRODUCTS' ? 'spend' : 'cost'],
          reportTypeId,
          timeUnit: 'SUMMARY',
          format: 'GZIP_JSON',
        },
      }),
    });

    if (reportRes.ok) {
      reportId = (await reportRes.json()).reportId;
      break;
    }

    const errBody = await reportRes.text();
    if (reportRes.status === 425) {
      const match = errBody.match(/duplicate of\s*:\s*([a-f0-9-]+)/i);
      if (match) { reportId = match[1]; break; }
      else { console.error(`[Amazon Ads] ${adProduct} 425 no ID:`, errBody); return null; }
    } else if (reportRes.status === 429) {
      const wait = Math.min(10 + retry * 15, 60); // 10s, 25s, 40s, 55s, 60s
      console.log(`[Amazon Ads] ${adProduct} throttled (429), retrying in ${wait}s...`);
      await new Promise(r => setTimeout(r, wait * 1000));
    } else {
      console.error(`[Amazon Ads] ${adProduct} request error:`, reportRes.status, errBody);
      return null;
    }
  }
  if (!reportId) { console.error(`[Amazon Ads] ${adProduct} failed after retries`); return null; }
  console.log(`[Amazon Ads] ${adProduct} report:`, reportId);

  // Step 2: Poll (max 12 min, with backoff on 429) — les rapports SP dépassent parfois 5 min
  let downloadUrl = null;
  for (let attempt = 0; attempt < 72; attempt++) {
    await new Promise(r => setTimeout(r, 10000)); // 10s between polls
    const statusRes = await fetch(`https://advertising-api-eu.amazon.com/reporting/reports/${reportId}`, { headers });
    if (statusRes.status === 429) {
      console.log(`[Amazon Ads] ${adProduct} poll throttled, waiting 20s...`);
      await new Promise(r => setTimeout(r, 20000));
      continue;
    }
    if (!statusRes.ok) continue;
    const statusData = await statusRes.json();
    if (statusData.status === 'COMPLETED') { downloadUrl = statusData.url; break; }
    if (statusData.status === 'FAILURE') { console.error(`[Amazon Ads] ${adProduct} failed:`, statusData.failureReason); return null; }
  }

  if (!downloadUrl) { console.error(`[Amazon Ads] ${adProduct} timed out`); return null; }

  // Step 3: Download + decompress
  const dlRes = await fetch(downloadUrl);
  if (!dlRes.ok) return null;
  const buffer = await dlRes.buffer();

  let reportJson;
  try {
    reportJson = JSON.parse(zlib.gunzipSync(buffer).toString());
  } catch {
    try { reportJson = JSON.parse(buffer.toString()); } catch (e) {
      console.error(`[Amazon Ads] ${adProduct} parse error:`, e.message);
      return null;
    }
  }

  const rows = Array.isArray(reportJson) ? reportJson : [];
  let spend = 0;
  rows.forEach(row => { spend += parseFloat(row.spend || row.cost || 0); });
  console.log(`[Amazon Ads] ${adProduct} spend: ${spend}€ (${rows.length} rows)`);
  return spend;
}

// Dépenses pub Amazon par mois et par type (SP / SB / SD), persistées.
// Les rapports Amazon peuvent mettre très longtemps (parfois plus d'une heure) : on ne bloque plus en attendant.
// 1) on demande les rapports et on mémorise leurs identifiants ; 2) un cron relève leur statut toutes les 2 minutes ;
// 3) un rapport terminé met à jour le montant de son type ; un rapport en échec conserve la dernière valeur connue.
const AMAZON_AD_TYPES = [['SP', 'SPONSORED_PRODUCTS', 'spCampaigns'], ['SB', 'SPONSORED_BRANDS', 'sbCampaigns'], ['SD', 'SPONSORED_DISPLAY', 'sdCampaigns']];
let amazonAdStmts = null;
function amazonAdStore() {
  if (amazonAdStmts) return amazonAdStmts;
  const db = cache.getDb();
  db.exec(`CREATE TABLE IF NOT EXISTS amazon_ad_spend_types (month TEXT NOT NULL, type TEXT NOT NULL, spend REAL NOT NULL, period_end TEXT, updated_at INTEGER NOT NULL, PRIMARY KEY (month, type));
    CREATE TABLE IF NOT EXISTS amazon_ad_reports (report_id TEXT PRIMARY KEY, month TEXT NOT NULL, type TEXT NOT NULL, period_start TEXT, period_end TEXT, status TEXT NOT NULL, requested_at INTEGER NOT NULL, checked_at INTEGER, completed_at INTEGER, spend REAL, error TEXT)`);
  amazonAdStmts = {
    set: db.prepare(`INSERT INTO amazon_ad_spend_types(month, type, spend, period_end, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(month, type) DO UPDATE SET spend = excluded.spend, period_end = excluded.period_end, updated_at = excluded.updated_at`),
    month: db.prepare(`SELECT type, spend, period_end, updated_at FROM amazon_ad_spend_types WHERE month = ?`),
    addReport: db.prepare(`INSERT OR IGNORE INTO amazon_ad_reports(report_id, month, type, period_start, period_end, status, requested_at) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)`),
    pending: db.prepare(`SELECT * FROM amazon_ad_reports WHERE status IN ('PENDING','PROCESSING') ORDER BY requested_at`),
    pendingFor: db.prepare(`SELECT COUNT(*) AS n FROM amazon_ad_reports WHERE month = ? AND type = ? AND status IN ('PENDING','PROCESSING') AND requested_at > ?`),
    setStatus: db.prepare(`UPDATE amazon_ad_reports SET status = ?, checked_at = ?, completed_at = COALESCE(?, completed_at), spend = COALESCE(?, spend), error = ? WHERE report_id = ?`),
    recent: db.prepare(`SELECT * FROM amazon_ad_reports WHERE month = ? ORDER BY requested_at DESC LIMIT 12`),
  };
  return amazonAdStmts;
}
function amazonAdsHeaders(token, profileId) {
  return { 'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID, 'Amazon-Advertising-API-Scope': profileId, Authorization: `Bearer ${token}` };
}
function getAmazonAdSpendMonth(monthKey) {
  const st = amazonAdStore();
  const rows = st.month.all(monthKey);
  const byType = {}; let total = 0, asOf = null, periodEnd = null;
  for (const r of rows) { byType[r.type] = { spend: r.spend, period_end: r.period_end, updated_at: r.updated_at }; total += r.spend; asOf = asOf == null ? r.updated_at : Math.min(asOf, r.updated_at); periodEnd = periodEnd == null ? r.period_end : (r.period_end < periodEnd ? r.period_end : periodEnd); }
  const pending = st.pending.all().filter(r => r.month === monthKey).map(r => ({ type: r.type, status: r.status, requested_at: r.requested_at, period_end: r.period_end }));
  return { month: monthKey, total, byType, as_of: asOf, period_end: periodEnd, complete: AMAZON_AD_TYPES.every(([k]) => byType[k]), pending };
}
function amazonAdMonthRange(monthKey) {
  const [y, m] = monthKey.split('-').map(Number);
  const start = `${monthKey}-01`;
  const lastDay = formatDate(new Date(y, m, 0));
  const yesterday = formatDate(new Date(Date.now() - 86400000));
  return { start, end: lastDay < yesterday ? lastDay : yesterday };
}
// Demande les 3 rapports d'un mois (sans attendre). Un rapport déjà en attente depuis moins de 3 h n'est pas redemandé.
async function requestAmazonAdReports(monthKey, { force } = {}) {
  const token = await getAmazonAdsAccessToken();
  const profileId = process.env.AMAZON_ADS_PROFILE_ID;
  if (!token || !profileId) { console.error('[Amazon Ads] Missing token or profileId'); return []; }
  const { start, end } = amazonAdMonthRange(monthKey);
  if (end < start) return [];
  const st = amazonAdStore(); const out = [];
  for (const [key, adProduct, reportTypeId] of AMAZON_AD_TYPES) {
    if (!force && st.pendingFor.get(monthKey, key, Date.now() - 3 * 3600000).n > 0) { out.push({ type: key, status: 'already_pending' }); continue; }
    const cur = getAmazonAdSpendMonth(monthKey).byType[key];
    if (!force && cur && cur.period_end === end && Date.now() - cur.updated_at < 90 * 60000) { out.push({ type: key, status: 'fresh' }); continue; }
    let reportId = null;
    for (let retry = 0; retry < 3 && !reportId; retry++) {
      const res = await fetch('https://advertising-api-eu.amazon.com/reporting/reports', {
        method: 'POST', headers: { ...amazonAdsHeaders(token, profileId), 'Content-Type': 'application/vnd.createasyncreportrequest.v3+json' },
        body: JSON.stringify({ startDate: start, endDate: end, configuration: { adProduct, groupBy: ['campaign'], columns: [adProduct === 'SPONSORED_PRODUCTS' ? 'spend' : 'cost'], reportTypeId, timeUnit: 'SUMMARY', format: 'GZIP_JSON' } }),
      });
      if (res.ok) { reportId = (await res.json()).reportId; break; }
      const body = await res.text();
      if (res.status === 425) { const m = body.match(/duplicate of\s*:\s*([a-f0-9-]+)/i); if (m) { reportId = m[1]; break; } console.error(`[Amazon Ads] ${key} 425 sans identifiant:`, body.slice(0, 200)); break; }
      if (res.status === 429) { await new Promise(r => setTimeout(r, 15000 * (retry + 1))); continue; }
      console.error(`[Amazon Ads] ${key} demande refusée:`, res.status, body.slice(0, 200)); break;
    }
    if (reportId) { st.addReport.run(reportId, monthKey, key, start, end, Date.now()); out.push({ type: key, status: 'requested', report_id: reportId }); console.log(`[Amazon Ads] ${key} ${start} → ${end} : rapport ${reportId} demandé`); }
    else out.push({ type: key, status: 'request_failed' });
  }
  return out;
}
let amazonAdPolling = false;
// Relève les rapports en attente ; appelé par cron toutes les 2 minutes
async function pollAmazonAdReports() {
  if (amazonAdPolling || !isAmazonAdsConfigured()) return;
  amazonAdPolling = true;
  try {
    const st = amazonAdStore();
    const pending = st.pending.all();
    if (!pending.length) return;
    const token = await getAmazonAdsAccessToken();
    const profileId = process.env.AMAZON_ADS_PROFILE_ID;
    if (!token || !profileId) return;
    const headers = amazonAdsHeaders(token, profileId);
    for (const r of pending) {
      const now = Date.now();
      if (now - r.requested_at > 24 * 3600000) { st.setStatus.run('EXPIRED', now, null, null, 'plus de 24 h', r.report_id); continue; }
      const res = await fetch(`https://advertising-api-eu.amazon.com/reporting/reports/${r.report_id}`, { headers });
      if (res.status === 429) { console.log('[Amazon Ads] relevé limité (429), nouvel essai au prochain cycle'); break; }
      if (!res.ok) { st.setStatus.run(r.status, now, null, null, `HTTP ${res.status}`, r.report_id); continue; }
      const d = await res.json();
      if (d.status === 'COMPLETED') {
        let spend = null;
        try {
          const dl = await fetch(d.url); const buf = await dl.buffer();
          let json; try { json = JSON.parse(zlib.gunzipSync(buf).toString()); } catch { json = JSON.parse(buf.toString()); }
          spend = (Array.isArray(json) ? json : []).reduce((a, row) => a + parseFloat(row.spend || row.cost || 0), 0);
        } catch (e) { st.setStatus.run('FAILED', now, now, null, 'téléchargement : ' + e.message, r.report_id); continue; }
        st.setStatus.run('DONE', now, now, spend, null, r.report_id);
        st.set.run(r.month, r.type, spend, r.period_end, now);
        const m = getAmazonAdSpendMonth(r.month);
        if (r.month === formatDate(new Date()).slice(0, 7)) cache.setAmazonAdSpend(m.total);
        console.log(`[Amazon Ads] ${r.type} ${r.month} : ${spend.toFixed(2)}€ (rapport ${r.report_id}) → total ${m.total.toFixed(2)}€${m.complete ? '' : ' (incomplet)'}`);
      } else if (d.status === 'FAILURE') {
        st.setStatus.run('FAILED', now, now, null, d.failureReason || 'FAILURE', r.report_id);
        console.error(`[Amazon Ads] ${r.type} ${r.month} : rapport ${r.report_id} en échec (${d.failureReason || '?'}), dernière valeur conservée`);
      } else {
        st.setStatus.run(d.status === 'PROCESSING' ? 'PROCESSING' : 'PENDING', now, null, null, null, r.report_id);
      }
    }
  } catch (e) { console.error('[Amazon Ads] relevé:', e.message); }
  finally { amazonAdPolling = false; }
}
async function refreshAmazonAdSpendMonth(monthKey, opts) { await requestAmazonAdReports(monthKey, opts); return getAmazonAdSpendMonth(monthKey); }
// Mois courant : demande les rapports manquants ou périmés (non bloquant)
async function refreshAmazonAdSpend(opts) {
  if (amazonAdSpendFetching) return amazonAdSpendPromise;
  amazonAdSpendFetching = true;
  amazonAdSpendPromise = (async () => {
    try { return await refreshAmazonAdSpendMonth(formatDate(new Date()).slice(0, 7), opts); }
    catch (err) { console.error('[Amazon Ads] Refresh error:', err.message); return null; }
    finally { amazonAdSpendFetching = false; amazonAdSpendPromise = null; }
  })();
  return amazonAdSpendPromise;
}

// Returns cached spend immediately, triggers background refresh if stale (>30 min)
function fetchAmazonAdSpend() {
  if (isAmazonAdsConfigured()) {
    const ad = cache.getAmazonAdSpend();
    const stale = Date.now() - ad.lastUpdate > 30 * 60 * 1000;
    if (stale && !amazonAdSpendFetching) {
      refreshAmazonAdSpend(); // fire and forget
    }
  }
  return cache.getAmazonAdSpend().spend || 0;
}

function isAmazonConfigured() {
  return !!(process.env.AMAZON_SP_CLIENT_ID && process.env.AMAZON_SP_CLIENT_SECRET && process.env.AMAZON_SP_REFRESH_TOKEN);
}

function isAmazonAdsConfigured() {
  return !!(process.env.AMAZON_ADS_CLIENT_ID && process.env.AMAZON_ADS_REFRESH_TOKEN && process.env.AMAZON_ADS_PROFILE_ID);
}

// Amazon objectives helper
function getAmazonObjective(year, month) {
  const yearObj = AMAZON_OBJECTIVES[year];
  if (!yearObj) return null;
  for (const [qKey, q] of Object.entries(yearObj)) {
    if (q.months && q.months[month]) {
      return { quarter: qKey, quarterObj: q, monthObj: q.months[month] };
    }
  }
  return null;
}

app.get('/api/amazon/dashboard', async (req, res) => {
  try {
    if (!isAmazonConfigured()) {
      return res.json({ configured: false });
    }

    const now = new Date();
    const year = now.getFullYear();
    const month = now.getMonth() + 1;
    const todayStr = formatDate(now);
    const daysInMonth = new Date(year, month, 0).getDate();
    const daysElapsedMonth = now.getDate();

    const obj = getAmazonObjective(year, month);
    const monthStart = `${year}-${String(month).padStart(2, '0')}-01`;

    // Quarter dates
    let quarterStart = monthStart;
    let totalDaysQuarter = daysInMonth;
    let daysElapsedQuarter = daysElapsedMonth;
    let qMonths = [month];

    if (obj) {
      qMonths = Object.keys(obj.quarterObj.months).map(Number).sort((a, b) => a - b);
      quarterStart = `${year}-${String(qMonths[0]).padStart(2, '0')}-01`;
      const quarterStartDate = new Date(`${quarterStart}T00:00:00`);
      const quarterEndDate = new Date(year, qMonths[qMonths.length - 1], 0);
      totalDaysQuarter = Math.round((quarterEndDate - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
      daysElapsedQuarter = Math.round((now - quarterStartDate) / (1000 * 60 * 60 * 24)) + 1;
    }

    // KPI period (15J / 30J selector, or custom start/end)
    const kpiDays = parseInt(req.query.days) || 0;
    const customStart = req.query.start;
    const customEnd = req.query.end;

    // Fetch sales data + get cached ad spend
    let fetchStart, fetchEnd;
    if (customStart && customEnd) {
      // For custom dates, fetch exactly that range (plus quarter for objectives)
      fetchStart = customStart < quarterStart ? customStart : quarterStart;
      fetchEnd = customEnd > todayStr ? todayStr : customEnd;
    } else if (kpiDays > 0) {
      fetchStart = formatDate(new Date(Math.min(new Date(quarterStart).getTime(), Date.now() - kpiDays * 86400000)));
      fetchEnd = todayStr;
    } else {
      fetchStart = quarterStart;
      fetchEnd = todayStr;
    }
    const salesQTD = await fetchAmazonSalesMetrics(fetchStart, fetchEnd);

    // Get ad spend — use cache immediately, trigger background refresh if stale
    let adSpend = 0;
    if (isAmazonAdsConfigured()) {
      const ad = cache.getAmazonAdSpend();
      const cachedSpend = ad.spend;
      const stale = Date.now() - ad.lastUpdate > 30 * 60 * 1000;
      adSpend = cachedSpend || 0;
      if ((cachedSpend === null || stale) && !amazonAdSpendFetching) {
        refreshAmazonAdSpend(); // fire and forget — don't block dashboard
      }
    }

    // Aggregate sales by day
    let totalCA = 0, totalOrders = 0;
    let mtdCA = 0, mtdOrders = 0;
    let todayCA = 0, todayOrders = 0;
    const dailyCA = {};

    const AMAZON_TVA_RATE = 0.20; // 20% French VAT
    if (salesQTD && Array.isArray(salesQTD)) {
      salesQTD.forEach(day => {
        const date = (day.interval || '').split('T')[0] || (day.date || '');
        const amountTTC = parseFloat(day.totalSales?.amount || day.orderItemCount || 0);
        const amount = amountTTC / (1 + AMAZON_TVA_RATE); // Convert TTC → HT
        const orders = parseInt(day.orderCount || day.unitCount || 0);
        dailyCA[date] = { ca: amount, orders };
        totalCA += amount;
        totalOrders += orders;

        if (date >= monthStart) { mtdCA += amount; mtdOrders += orders; }
        if (date === todayStr) { todayCA = amount; todayOrders = orders; }
      });
    }

    // KPI period aggregation (after sales data is loaded)
    let kpiCA = mtdCA, kpiOrders = mtdOrders;
    let kpiLabel = '';
    if (customStart && customEnd) {
      kpiCA = 0; kpiOrders = 0;
      Object.entries(dailyCA).forEach(([date, d]) => {
        if (date >= customStart && date <= customEnd) { kpiCA += d.ca; kpiOrders += d.orders; }
      });
      kpiLabel = `${customStart} → ${customEnd}`;
    } else if (kpiDays > 0) {
      kpiCA = 0; kpiOrders = 0;
      const kpiStart = formatDate(new Date(Date.now() - kpiDays * 86400000));
      Object.entries(dailyCA).forEach(([date, d]) => {
        if (date >= kpiStart) { kpiCA += d.ca; kpiOrders += d.orders; }
      });
      kpiLabel = `${kpiDays} derniers jours`;
    }

    // Ad spend total (fetchAmazonAdSpend now returns a number)
    const totalAdSpend = adSpend || 0;

    const tacosMTD = mtdCA > 0 ? (totalAdSpend / mtdCA) * 100 : 0;
    const tacosQTD = totalCA > 0 ? (totalAdSpend / totalCA) * 100 : 0;
    const tacosDay = tacosMTD; // Daily ad spend not available, show MTD TACOS
    const tacosKpi = kpiCA > 0 ? (totalAdSpend / kpiCA) * 100 : 0;

    // Projections
    const projectedCA_month = daysElapsedMonth > 0 ? (mtdCA / daysElapsedMonth) * daysInMonth : 0;
    const projectedCA_quarter = daysElapsedQuarter > 0 ? (totalCA / daysElapsedQuarter) * totalDaysQuarter : 0;

    // Top 5 products by CA
    const topProducts = await fetchAmazonTopProducts(monthStart, todayStr);

    const monthNames = ['', 'Janvier', 'Février', 'Mars', 'Avril', 'Mai', 'Juin', 'Juillet', 'Août', 'Septembre', 'Octobre', 'Novembre', 'Décembre'];
    const dayNames = ['Dimanche', 'Lundi', 'Mardi', 'Mercredi', 'Jeudi', 'Vendredi', 'Samedi'];

    res.json({
      configured: true,
      adsConfigured: isAmazonAdsConfigured(),
      objectives: obj ? {
        day: {
          label: `${dayNames[now.getDay()]} ${now.getDate()} ${monthNames[month]}`,
          currentCA: todayCA,
          dailyCATarget: obj.monthObj.ca / daysInMonth,
          progressCA: (todayCA / (obj.monthObj.ca / daysInMonth)) * 100,
          tacos: tacosDay,
          tacosTarget: obj.monthObj.tacos,
        },
        month: {
          label: `${monthNames[month]} ${year}`,
          objectiveCA: obj.monthObj.ca,
          currentCA: mtdCA,
          progressCA: (mtdCA / obj.monthObj.ca) * 100,
          projectedCA: projectedCA_month,
          tacos: tacosMTD,
          tacosTarget: obj.monthObj.tacos,
          projectedTacos: tacosMTD, // linear approx
          daysElapsed: daysElapsedMonth,
          daysTotal: daysInMonth,
        },
        quarter: {
          label: `${obj.quarter} ${year}`,
          objectiveCA: obj.quarterObj.ca,
          currentCA: totalCA,
          progressCA: (totalCA / obj.quarterObj.ca) * 100,
          projectedCA: projectedCA_quarter,
          tacos: tacosQTD,
          tacosTarget: obj.quarterObj.tacos,
          projectedTacos: tacosQTD,
          daysElapsed: daysElapsedQuarter,
          daysTotal: totalDaysQuarter,
        },
      } : null,
      kpis: {
        ca: (kpiDays > 0 || customStart) ? kpiCA : mtdCA,
        orders: (kpiDays > 0 || customStart) ? kpiOrders : mtdOrders,
        tacos: (kpiDays > 0 || customStart) ? tacosKpi : tacosMTD,
        label: kpiLabel,
      },
      topProducts,
    });
  } catch (err) {
    console.error('Amazon dashboard error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// META ANALYSIS — Deep ad & adset analysis with Claude
// ============================================================

const Anthropic = require('@anthropic-ai/sdk').default;

async function fetchMetaAdInsights(start, end) {
  const token = process.env.META_ACCESS_TOKEN;
  const accountId = process.env.META_AD_ACCOUNT_ID;
  if (!token || !accountId) return [];

  // Fetch in smaller batches — first get spend + actions (light query)
  const url = `https://graph.facebook.com/v19.0/${accountId}/insights?` +
    new URLSearchParams({
      access_token: token,
      fields: 'ad_id,ad_name,adset_name,campaign_name,spend,impressions,clicks,actions,action_values,reach,frequency,video_thruplay_watched_actions,video_p25_watched_actions',
      time_range: JSON.stringify({ since: start, until: end }),
      level: 'ad',
      limit: '100',
      filtering: JSON.stringify([{ field: 'spend', operator: 'GREATER_THAN', value: '5' }]),
    }).toString();

  const res = await fetch(url);
  if (!res.ok) { console.error('Meta ad insights error:', await res.text()); return []; }
  const json = await res.json();
  return json.data || [];
}

async function fetchMetaAdsetInsights(start, end) {
  const token = process.env.META_ACCESS_TOKEN;
  const accountId = process.env.META_AD_ACCOUNT_ID;
  if (!token || !accountId) return [];

  const url = `https://graph.facebook.com/v19.0/${accountId}/insights?` +
    new URLSearchParams({
      access_token: token,
      fields: 'adset_id,adset_name,campaign_name,spend,impressions,clicks,cpm,cpc,ctr,actions,action_values,reach,frequency',
      time_range: JSON.stringify({ since: start, until: end }),
      level: 'adset',
      limit: '50',
    }).toString();

  const res = await fetch(url);
  if (!res.ok) { console.error('Meta adset insights error:', await res.text()); return []; }
  const json = await res.json();
  return json.data || [];
}

async function fetchAdCreative(adId) {
  const token = process.env.META_ACCESS_TOKEN;
  try {
    // First call: get creative ID + object_story_spec for direct image sources
    const url = `https://graph.facebook.com/v19.0/${adId}?fields=creative{id,title,body,image_url,object_story_spec},preview_shareable_link&access_token=${token}`;
    const res = await fetch(url);
    if (!res.ok) { console.error(`[Meta] Ad creative ${adId}: ${res.status}`); return null; }
    const json = await res.json();
    const creative = json.creative || {};
    const spec = creative.object_story_spec || {};
    let imageUrl = null;

    // 1. object_story_spec images (good quality)
    if (spec.video_data?.image_url) imageUrl = spec.video_data.image_url;
    if (!imageUrl && spec.link_data?.picture) imageUrl = spec.link_data.picture;

    // 2. Creative-level image_url
    if (!imageUrl) imageUrl = creative.image_url || null;

    // 3. Request thumbnail at 600px from the creative endpoint
    if (!imageUrl && creative.id) {
      try {
        const thumbUrl = `https://graph.facebook.com/v19.0/${creative.id}?fields=thumbnail_url&thumbnail_width=600&thumbnail_height=600&access_token=${token}`;
        const thumbRes = await fetch(thumbUrl);
        if (thumbRes.ok) {
          const thumbJson = await thumbRes.json();
          if (thumbJson.thumbnail_url) imageUrl = thumbJson.thumbnail_url;
        }
      } catch (e) { /* ignore */ }
    }

    return {
      thumbnail_url: imageUrl,
      image_url: imageUrl,
      title: creative.title || '',
      body: creative.body || '',
      previewLink: json.preview_shareable_link || null,
    };
  } catch (e) { console.error(`[Meta] Creative error ${adId}:`, e.message); return null; }
}

function parseMetaInsightRow(row) {
  const spend = parseFloat(row.spend || 0);
  const impressions = parseInt(row.impressions || 0);
  const clicks = parseInt(row.clicks || 0);
  const cpm = row.cpm ? parseFloat(row.cpm) : (impressions > 0 ? (spend / impressions) * 1000 : 0);
  const cpc = row.cpc ? parseFloat(row.cpc) : (clicks > 0 ? spend / clicks : 0);
  const ctr = row.ctr ? parseFloat(row.ctr) : (impressions > 0 ? (clicks / impressions) * 100 : 0);
  const reach = parseInt(row.reach || 0);
  const frequency = parseFloat(row.frequency || 0);
  let purchases = 0, revenue = 0, linkClicks = 0, videoViews3s = 0, thruPlays = 0;
  if (row.actions) {
    const pa = row.actions.find(a => a.action_type === 'purchase' || a.action_type === 'omni_purchase');
    if (pa) purchases = parseInt(pa.value || 0);
    const lc = row.actions.find(a => a.action_type === 'link_click');
    if (lc) linkClicks = parseInt(lc.value || 0);
    const vv = row.actions.find(a => a.action_type === 'video_view');
    if (vv) videoViews3s = parseInt(vv.value || 0);
  }
  if (row.action_values) {
    const ra = row.action_values.find(a => a.action_type === 'purchase' || a.action_type === 'omni_purchase');
    if (ra) revenue = parseFloat(ra.value || 0);
  }
  // ThruPlays from dedicated field
  if (row.video_thruplay_watched_actions) {
    const tp = row.video_thruplay_watched_actions.find(a => a.action_type === 'video_view');
    if (tp) thruPlays = parseInt(tp.value || 0);
  }
  const roas = spend > 0 ? revenue / spend : 0;
  const cpa = purchases > 0 ? spend / purchases : 0;
  const ctrLink = impressions > 0 ? (linkClicks / impressions) * 100 : 0;
  const cpcLink = linkClicks > 0 ? spend / linkClicks : 0;
  const hookRate = impressions > 0 && videoViews3s > 0 ? (videoViews3s / impressions) * 100 : null;
  const holdRate = videoViews3s > 0 && thruPlays > 0 ? (thruPlays / videoViews3s) * 100 : null;
  return { spend, impressions, clicks, cpm, cpc, ctr, reach, frequency, purchases, revenue, roas, cpa, linkClicks, ctrLink, cpcLink, hookRate, holdRate, videoViews3s, thruPlays };
}

// Fetch daily account-level insights from Meta for CPA trend chart
async function fetchMetaDailyInsights(start, end) {
  const token = process.env.META_ACCESS_TOKEN;
  const accountId = process.env.META_AD_ACCOUNT_ID;
  if (!token || !accountId) return [];

  const url = `https://graph.facebook.com/v19.0/${accountId}/insights?` +
    new URLSearchParams({
      access_token: token,
      fields: 'spend,impressions,clicks,actions,action_values',
      time_range: JSON.stringify({ since: start, until: end }),
      time_increment: '1',
      level: 'account',
      limit: '100',
    }).toString();

  const res = await fetch(url);
  if (!res.ok) { console.error('Meta daily insights error:', await res.text()); return []; }
  const json = await res.json();
  return json.data || [];
}

// Fetch campaign-level spend breakdown
async function fetchMetaCampaignInsights(start, end) {
  const token = process.env.META_ACCESS_TOKEN;
  const accountId = process.env.META_AD_ACCOUNT_ID;
  if (!token || !accountId) return [];

  const url = `https://graph.facebook.com/v19.0/${accountId}/insights?` +
    new URLSearchParams({
      access_token: token,
      fields: 'campaign_name,spend,actions,action_values',
      time_range: JSON.stringify({ since: start, until: end }),
      level: 'campaign',
      limit: '50',
    }).toString();

  const res = await fetch(url);
  if (!res.ok) { console.error('Meta campaign insights error:', await res.text()); return []; }
  const json = await res.json();
  return json.data || [];
}

// Meta analysis cache — backed by cache.js (SQLite, 30min TTL)
const META_CACHE_TTL = 30 * 60 * 1000;

// ============================================================
// META AD-LEVEL SYNC — backfill endpoint (admin-protégé)
//
// Long-running : fire-and-forget quand ?async=1, sinon await.
// Body / query : start, end (YYYY-MM-DD). N'écrase pas — les upserts
// sont idempotents via PK (day, ad_id).
// ============================================================
async function handleMetaBackfill(req, res) {
  if (!requireAdmin(req, res)) return;
  const start = String(req.query.start || (req.body && req.body.start) || '').trim();
  const end = String(req.query.end || (req.body && req.body.end) || '').trim();
  if (!start || !end) {
    return res.status(400).json({ error: 'start et end requis (format YYYY-MM-DD)' });
  }
  if (!/^\d{4}-\d{2}-\d{2}$/.test(start) || !/^\d{4}-\d{2}-\d{2}$/.test(end)) {
    return res.status(400).json({ error: 'format attendu YYYY-MM-DD' });
  }
  const runAsync = req.query.async === '1';
  if (runAsync) {
    setImmediate(async () => {
      try {
        const stats = await metaSync.backfill(start, end);
        console.log(`[Meta backfill async] ${start}→${end} — ${stats.daysDone}/${stats.daysAttempted} jours (${stats.totalAds} ads).`);
      } catch (e) {
        console.error(`[Meta backfill async] failed: ${e.message}`);
      }
    });
    return res.status(202).json({ accepted: true, message: `Backfill ${start} → ${end} démarré en arrière-plan.` });
  }
  try {
    const stats = await metaSync.backfill(start, end);
    res.json({ ok: true, ...stats });
  } catch (err) {
    console.error('[Meta backfill] failed:', err.message);
    res.status(500).json({ error: err.message });
  }
}
app.post('/api/meta/sync/backfill', express.json(), handleMetaBackfill);
app.get('/api/meta/sync/backfill', handleMetaBackfill);

// ============================================================
// GET /api/meta/creatives
//
// Agrège meta_ad_daily par creative_id sur la période [start, end],
// join avec meta_creative pour les métadonnées visuelles, et sépare
// audience (acquisition / retargeting) via la regex campaignType
// existante (server.js:3314).
//
// Query :
//   start, end  : YYYY-MM-DD (requis)
//   min_spend   : filtre spend total >= N € (défaut 0)
//   audience    : "acquisition" | "retargeting" | "all" (défaut "all")
//
// Response :
//   {
//     period: { start, end },
//     total: N,
//     items: [{ creative_id, creative: {...}, campaignType,
//               spend, purchases, revenue, roas, cpa, ctr,
//               hookRate, holdRate, adIds: [] }, ...]
//   }
// ============================================================
app.get('/api/meta/creatives', (req, res) => {
  try {
    const start = String(req.query.start || '').trim();
    const end = String(req.query.end || '').trim();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(start) || !/^\d{4}-\d{2}-\d{2}$/.test(end)) {
      return res.status(400).json({ error: 'start et end (YYYY-MM-DD) requis' });
    }
    const minSpend = Number(req.query.min_spend || 0);
    const audienceFilter = String(req.query.audience || 'all').toLowerCase();
    if (!['all', 'acquisition', 'retargeting'].includes(audienceFilter)) {
      return res.status(400).json({ error: 'audience invalide (all | acquisition | retargeting)' });
    }

    // Classifieur — même regex que /api/meta/analysis (cf. server.js:3314)
    function classifyCampaign(campaignName) {
      const n = (campaignName || '').toLowerCase();
      if (/retarget|remarketing|rtg|rlsa|remarket|retarg|recibl/i.test(n)) return 'retargeting';
      return 'acquisition';
    }

    const rows = cache.getMetaAdDailyRange(start, end);

    // Agrège par creative_id. Les rows sans creative_id sont groupées sous
    // creative_id = null (rare — ads sans creative accessible ou fetch échoué).
    const agg = new Map();
    for (const r of rows) {
      const key = r.creative_id || `__no_creative__${r.ad_id}`;
      if (!agg.has(key)) {
        agg.set(key, {
          creative_id: r.creative_id || null,
          campaignTypes: new Set(),
          spend: 0, impressions: 0, clicks: 0, link_clicks: 0,
          purchases: 0, revenue: 0, reach: 0,
          video_views_3s: 0, thruplays: 0, video_p25: 0,
          adIds: new Set(),
          firstSeen: r.day, lastSeen: r.day,
        });
      }
      const a = agg.get(key);
      a.spend += Number(r.spend || 0);
      a.impressions += Number(r.impressions || 0);
      a.clicks += Number(r.clicks || 0);
      a.link_clicks += Number(r.link_clicks || 0);
      a.purchases += Number(r.purchases || 0);
      a.revenue += Number(r.revenue || 0);
      a.reach += Number(r.reach || 0);
      a.video_views_3s += Number(r.video_views_3s || 0);
      a.thruplays += Number(r.thruplays || 0);
      a.video_p25 += Number(r.video_p25 || 0);
      a.adIds.add(String(r.ad_id));
      a.campaignTypes.add(classifyCampaign(r.campaign_name));
      if (r.day < a.firstSeen) a.firstSeen = r.day;
      if (r.day > a.lastSeen) a.lastSeen = r.day;
    }

    // Batch récupère les métadonnées créa (une requête pour tous les IDs valides)
    const creativeIds = Array.from(agg.keys()).filter(k => !k.startsWith('__no_creative__'));
    const creativesById = {};
    if (creativeIds.length > 0) {
      const creatives = cache.getMetaCreativesByIds(creativeIds);
      for (const c of creatives) creativesById[c.creative_id] = c;
    }

    // Applique filtres + calcule métriques dérivées
    const items = [];
    for (const [key, a] of agg) {
      if (a.spend < minSpend) continue;
      // audience :
      //  - "acquisition" : au moins une campagne acquisition, aucune retargeting
      //  - "retargeting" : au moins une retargeting
      //  - mixte : classée "mixed" (renvoyée uniquement en "all")
      let campaignType;
      if (a.campaignTypes.has('retargeting') && a.campaignTypes.has('acquisition')) {
        campaignType = 'mixed';
      } else if (a.campaignTypes.has('retargeting')) {
        campaignType = 'retargeting';
      } else {
        campaignType = 'acquisition';
      }
      if (audienceFilter !== 'all' && campaignType !== audienceFilter) continue;

      const spend = a.spend;
      const impressions = a.impressions;
      const revenue = a.revenue;
      const purchases = a.purchases;
      const clicks = a.clicks;
      const roas = spend > 0 ? revenue / spend : 0;
      const cpa = purchases > 0 ? spend / purchases : 0;
      const ctr = impressions > 0 ? (clicks / impressions) * 100 : 0;
      const cpm = impressions > 0 ? (spend / impressions) * 1000 : 0;
      const hookRate = (impressions > 0 && a.video_views_3s > 0)
        ? (a.video_views_3s / impressions) * 100 : null;
      const holdRate = (a.video_views_3s > 0 && a.thruplays > 0)
        ? (a.thruplays / a.video_views_3s) * 100 : null;

      items.push({
        creative_id: a.creative_id,
        creative: a.creative_id ? (creativesById[a.creative_id] || null) : null,
        campaignType,
        spend: Number(spend.toFixed(2)),
        impressions,
        clicks,
        link_clicks: a.link_clicks,
        purchases,
        revenue: Number(revenue.toFixed(2)),
        reach: a.reach,
        video_views_3s: a.video_views_3s,
        thruplays: a.thruplays,
        video_p25: a.video_p25,
        roas: Number(roas.toFixed(3)),
        cpa: Number(cpa.toFixed(2)),
        ctr: Number(ctr.toFixed(3)),
        cpm: Number(cpm.toFixed(2)),
        hookRate: hookRate != null ? Number(hookRate.toFixed(3)) : null,
        holdRate: holdRate != null ? Number(holdRate.toFixed(3)) : null,
        firstSeen: a.firstSeen,
        lastSeen: a.lastSeen,
        adIds: Array.from(a.adIds).sort(),
      });
    }

    // Tri : spend desc
    items.sort((a, b) => b.spend - a.spend);

    res.json({
      period: { start, end },
      total: items.length,
      audience: audienceFilter,
      minSpend,
      items,
    });
  } catch (err) {
    console.error('[/api/meta/creatives] failed:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// GET /api/meta/test-monitor
//
// Renvoie le JSON complet du moniteur de la campagne test créas.
// Config lue depuis data/test_rules.json à chaque appel — les
// changements de seuils sont pris en compte sans redéploiement.
//
// ?send=1 : trigger l'envoi email en même temps (idempotent, envoie
// uniquement si actionableCount > 0). Utile pour tester l'email
// manuellement en dehors du cron 8h15.
// ============================================================
app.get('/api/meta/test-monitor', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const dryRun = req.query.send !== '1';
    const result = await testMonitor.runDailyEmail({ dryRun });
    res.json({
      generatedAt: result.report.generatedAt,
      rules: result.report.rules,
      total: result.report.total,
      byVerdict: result.report.byVerdict,
      items: result.report.items,
      email: {
        sent: result.sent,
        reason: result.reason || null,
        subject: result.subject || null,
      },
    });
  } catch (err) {
    console.error('[/api/meta/test-monitor] failed:', err);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/meta/analysis', async (req, res) => {
  try {
    const token = process.env.META_ACCESS_TOKEN;
    const apiKey = process.env.ANTHROPIC_API_KEY;
    if (!token) return res.status(400).json({ error: 'Meta non configuré' });

    const forceRefresh = req.query.refresh === '1';

    // Support explicit start/end dates or days shortcut
    let startStr, endStr;
    if (req.query.start && req.query.end) {
      startStr = req.query.start;
      endStr = req.query.end;
    } else {
      const days = parseInt(req.query.days) || 15;
      const end = new Date();
      end.setDate(end.getDate() - 1);
      const start = new Date(end);
      start.setDate(start.getDate() - days + 1);
      startStr = formatDate(start);
      endStr = formatDate(end);
    }

    const cacheKey = `meta_${startStr}_${endStr}`;

    // Return cached data if fresh enough
    if (!forceRefresh) {
      const cached = cache.getMetaAnalysis(cacheKey, META_CACHE_TTL);
      if (cached) {
        console.log(`[Meta Cache] Serving cached analysis (${startStr}→${endStr})`);
        return res.json(cached);
      }
    }

    const start = new Date(startStr + 'T00:00:00');
    const end = new Date(endStr + 'T00:00:00');
    const days = Math.round((end - start) / (1000 * 60 * 60 * 24)) + 1;

    // Comparison period (same duration ending before start)
    const compEnd = new Date(start);
    compEnd.setDate(compEnd.getDate() - 1);
    const compStart = new Date(compEnd);
    compStart.setDate(compStart.getDate() - days + 1);
    const compStartStr = formatDate(compStart);
    const compEndStr = formatDate(compEnd);

    // Fetch all data in parallel
    const [topAdsRaw, adsetRaw, dailyRaw, campaignRaw, compAdsRaw] = await Promise.all([
      fetchMetaAdInsights(startStr, endStr),
      fetchMetaAdsetInsights(startStr, endStr),
      fetchMetaDailyInsights(startStr, endStr),
      fetchMetaCampaignInsights(startStr, endStr),
      fetchMetaAdInsights(compStartStr, compEndStr),
    ]);

    // Classify campaign as retargeting or acquisition based on name
    function classifyCampaign(campaignName) {
      const n = (campaignName || '').toLowerCase();
      if (/retarget|remarketing|rtg|rlsa|remarket|retarg|recibl/i.test(n)) return 'retargeting';
      return 'acquisition';
    }

    // Parse all ads, mark as video/static, sort by ROAS
    const allAds = topAdsRaw.map(row => {
      const parsed = parseMetaInsightRow(row);
      return {
        id: row.ad_id,
        name: row.ad_name,
        adsetName: row.adset_name,
        campaignName: row.campaign_name,
        campaignType: classifyCampaign(row.campaign_name),
        isVideo: parsed.hookRate !== null,
        ...parsed,
      };
    }).filter(a => a.spend >= 5);

    // Sort by ROAS — take top 75 to leave headroom for frontend filtering
    // (type: video/static/acquisition/retargeting + min spend). UI shows 50 max.
    const sortedAds = [...allAds].sort((a, b) => b.roas - a.roas);
    const topAds = sortedAds.slice(0, 75);

    // Fetch creatives for top ads (with higher quality images)
    const creatives = await Promise.all(topAds.map(ad => fetchAdCreative(ad.id)));
    const accountId = (process.env.META_AD_ACCOUNT_ID || '').replace('act_', '');
    topAds.forEach((ad, i) => {
      const c = creatives[i];
      ad.thumbnailUrl = c?.thumbnail_url || null;
      ad.imageUrl = c?.image_url || null;
      ad.creativeTitle = c?.title || '';
      ad.creativeBody = c?.body || '';
      ad.previewLink = c?.previewLink || null;
      ad.adsManagerUrl = `https://adsmanager.facebook.com/adsmanager/manage/ads?act=${accountId}&selected_ad_ids=${ad.id}`;
    });

    // Parse adsets
    const allAdsets = adsetRaw.map(row => ({
      id: row.adset_id,
      name: row.adset_name,
      campaignName: row.campaign_name,
      ...parseMetaInsightRow(row),
    })).filter(a => a.spend >= 5);

    const topAdsets = [...allAdsets].sort((a, b) => b.roas - a.roas).slice(0, 5);
    const worstAdsets = [...allAdsets].sort((a, b) => a.roas - b.roas).slice(0, 5);

    // Account-level summary
    const accountTotals = {
      spend: allAds.reduce((s, a) => s + a.spend, 0),
      revenue: allAds.reduce((s, a) => s + a.revenue, 0),
      purchases: allAds.reduce((s, a) => s + a.purchases, 0),
      impressions: allAds.reduce((s, a) => s + a.impressions, 0),
      clicks: allAds.reduce((s, a) => s + a.clicks, 0),
      reach: allAdsets.reduce((s, a) => s + a.reach, 0),
    };
    accountTotals.roas = accountTotals.spend > 0 ? accountTotals.revenue / accountTotals.spend : 0;
    accountTotals.cpa = accountTotals.purchases > 0 ? accountTotals.spend / accountTotals.purchases : 0;
    accountTotals.cpm = accountTotals.impressions > 0 ? (accountTotals.spend / accountTotals.impressions) * 1000 : 0;
    accountTotals.ctr = accountTotals.impressions > 0 ? (accountTotals.clicks / accountTotals.impressions) * 100 : 0;

    // Comparison period totals
    const compAds = compAdsRaw.map(row => parseMetaInsightRow(row)).filter(a => a.spend >= 5);
    const compTotals = {
      spend: compAds.reduce((s, a) => s + a.spend, 0),
      revenue: compAds.reduce((s, a) => s + a.revenue, 0),
      purchases: compAds.reduce((s, a) => s + a.purchases, 0),
      impressions: compAds.reduce((s, a) => s + a.impressions, 0),
      clicks: compAds.reduce((s, a) => s + a.clicks, 0),
    };
    compTotals.roas = compTotals.spend > 0 ? compTotals.revenue / compTotals.spend : 0;
    compTotals.cpa = compTotals.purchases > 0 ? compTotals.spend / compTotals.purchases : 0;
    compTotals.cpm = compTotals.impressions > 0 ? (compTotals.spend / compTotals.impressions) * 1000 : 0;

    // Daily CPA trend (with CPM + CTR Link)
    const dailyTrend = dailyRaw.map(row => {
      const d = parseMetaInsightRow(row);
      return { date: row.date_start, spend: d.spend, revenue: d.revenue, purchases: d.purchases, cpa: d.cpa, roas: d.roas, cpm: d.cpm, ctrLink: d.ctrLink };
    });

    // Campaign spend breakdown
    const campaignBreakdown = campaignRaw.map(row => {
      const d = parseMetaInsightRow(row);
      return { name: row.campaign_name, spend: d.spend, revenue: d.revenue, purchases: d.purchases, roas: d.roas };
    }).sort((a, b) => b.spend - a.spend);

    // Claude analysis
    let analysis = { topAdsAnalysis: '', newAdsProposals: '', scalingAnalysis: '', globalAnalysis: '' };
    if (apiKey) {
      const anthropic = new Anthropic({ apiKey });

      const fmtAd = (ad, i) => `#${i+1} "${ad.name}" — Spend: ${ad.spend.toFixed(0)}€, Revenue: ${ad.revenue.toFixed(0)}€, ROAS: ${ad.roas.toFixed(2)}, CPA: ${ad.cpa.toFixed(0)}€, CPM: ${ad.cpm.toFixed(1)}€, CTR: ${ad.ctr.toFixed(2)}%, Purchases: ${ad.purchases}, Impressions: ${ad.impressions}, Reach: ${ad.reach}, Frequency: ${ad.frequency.toFixed(1)}`;
      const fmtAdset = (as, i) => `#${i+1} "${as.name}" (${as.campaignName}) — Spend: ${as.spend.toFixed(0)}€, Revenue: ${as.revenue.toFixed(0)}€, ROAS: ${as.roas.toFixed(2)}, CPA: ${as.cpa.toFixed(0)}€, CPM: ${as.cpm.toFixed(1)}€, CTR: ${as.ctr.toFixed(2)}%, Purchases: ${as.purchases}, Reach: ${as.reach}, Frequency: ${as.frequency.toFixed(1)}`;

      const prompt = `Tu es un senior data analyst / growth strategist spécialisé Meta Ads pour des marques DTC e-commerce. Tu analyses le compte Meta de French Bandit (accessoires premium pour chiens).

Période : ${startStr} → ${endStr} (14 derniers jours)

=== DONNÉES COMPTE ===
Spend total: ${accountTotals.spend.toFixed(0)}€ | Revenue: ${accountTotals.revenue.toFixed(0)}€ | ROAS: ${accountTotals.roas.toFixed(2)} | CPA: ${accountTotals.cpa.toFixed(0)}€ | CPM: ${accountTotals.cpm.toFixed(1)}€ | CTR: ${accountTotals.ctr.toFixed(2)}% | Purchases: ${accountTotals.purchases} | Reach: ${accountTotals.reach}

=== TOP 5 ADS (par ROAS) ===
${topAds.map(fmtAd).join('\n')}

=== TOP 5 ADSETS (par ROAS) ===
${topAdsets.map(fmtAdset).join('\n')}

=== WORST 5 ADSETS (pire ROAS) ===
${worstAdsets.map(fmtAdset).join('\n')}

=== INSTRUCTIONS ===
Réponds en JSON strict avec ces 4 champs (valeurs = strings avec du Markdown) :

{
  "topAdsAnalysis": "Analyse détaillée de chaque top ad. Pour chaque ad : pourquoi elle performe, quels signaux regarder (CTR vs CPM, fréquence, saturation). Identifie les patterns communs aux top performers. Donne des recommandations actionnables pour chaque ad (augmenter budget, dupliquer, tester variantes).",

  "newAdsProposals": "Propose 3 nouvelles publicités basées sur les patterns des top performers. Pour chaque proposition donne :\\n- Concept et angle\\n- Hook (première phrase / accroche)\\n- Body text complet\\n- Format recommandé (vidéo/image/carrousel)\\n- Audience suggérée\\n- Budget test recommandé",

  "scalingAnalysis": "Pour chaque top adset, donne un plan de scaling précis : augmentation de budget recommandée (%), fréquence actuelle vs seuil de saturation, stratégie de duplication, audiences lookalike à tester, signaux de fatigue à surveiller. Sois très concret avec des chiffres.",

  "globalAnalysis": "Analyse macro du compte : santé globale, tendances, répartition du budget, efficacité par campagne, risques identifiés (dépendance à un seul ad, saturation audience, CPM en hausse...). Donne 3 quick wins et 3 recommandations stratégiques à moyen terme."
}

IMPORTANT: Réponds UNIQUEMENT avec le JSON, pas de texte avant/après. Le contenu doit être en français. Utilise du Markdown (## pour les titres, **gras**, - pour les listes). Sois précis, factuel, avec des chiffres.`;

      try {
        const response = await anthropic.messages.create({
          model: 'claude-sonnet-4-6',
          max_tokens: 4000,
          messages: [{ role: 'user', content: prompt }],
        });
        const text = response.content[0].text.trim();
        // Parse JSON (might be wrapped in ```json```)
        const jsonStr = text.replace(/^```json\s*/i, '').replace(/\s*```$/, '');
        analysis = JSON.parse(jsonStr);
      } catch (e) {
        console.error('Claude analysis error:', e.message);
        analysis.globalAnalysis = 'Erreur lors de la génération de l\'analyse.';
      }
    }

    const result = {
      period: { start: startStr, end: endStr, compStart: compStartStr, compEnd: compEndStr },
      topAds,
      topAdsets,
      worstAdsets,
      accountTotals,
      compTotals,
      dailyTrend,
      campaignBreakdown,
      analysis,
    };

    // Store in cache (SQLite write-through)
    cache.setMetaAnalysis(cacheKey, result);
    console.log(`[Meta Cache] Stored analysis (${startStr}→${endStr})`);

    res.json(result);
  } catch (err) {
    console.error('Meta analysis error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// TIKTOK ANALYSIS
// ============================================================

async function fetchTikTokAdInsights(start, end) {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return [];

  const url = 'https://business-api.tiktok.com/open_api/v1.3/report/integrated/get/';
  const params = new URLSearchParams({
    advertiser_id: advertiserId,
    report_type: 'BASIC',
    data_level: 'AUCTION_AD',
    dimensions: JSON.stringify(['ad_id']),
    metrics: JSON.stringify([
      'ad_name', 'campaign_name', 'adgroup_name',
      'spend', 'impressions', 'clicks', 'cpm', 'cpc', 'ctr',
      'reach', 'frequency',
      'complete_payment', 'total_complete_payment_rate',
      'complete_payment_roas', 'value_per_complete_payment'
    ]),
    start_date: start,
    end_date: end,
    page: '1',
    page_size: '100',
    filtering: JSON.stringify([{ field_name: 'spend', filter_type: 'GREATER_THAN', filter_value: '5' }]),
  });

  const res = await fetch(`${url}?${params.toString()}`, { headers: { 'Access-Token': token } });
  if (!res.ok) { console.error(`TikTok Ad insights error ${res.status}:`, await res.text()); return []; }
  const json = await res.json();
  if (json.code !== 0) { console.error('TikTok Ad insights API error:', json.message); return []; }
  return json.data?.list || [];
}

async function fetchTikTokAdgroupInsights(start, end) {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return [];

  const url = 'https://business-api.tiktok.com/open_api/v1.3/report/integrated/get/';
  const params = new URLSearchParams({
    advertiser_id: advertiserId,
    report_type: 'BASIC',
    data_level: 'AUCTION_ADGROUP',
    dimensions: JSON.stringify(['adgroup_id']),
    metrics: JSON.stringify([
      'adgroup_name', 'campaign_name',
      'spend', 'impressions', 'clicks', 'cpm', 'cpc', 'ctr',
      'reach', 'frequency',
      'complete_payment', 'total_complete_payment_rate',
      'complete_payment_roas', 'value_per_complete_payment'
    ]),
    start_date: start,
    end_date: end,
    page: '1',
    page_size: '50',
  });

  const res = await fetch(`${url}?${params.toString()}`, { headers: { 'Access-Token': token } });
  if (!res.ok) { console.error(`TikTok Adgroup insights error ${res.status}:`, await res.text()); return []; }
  const json = await res.json();
  if (json.code !== 0) { console.error('TikTok Adgroup insights API error:', json.message); return []; }
  return json.data?.list || [];
}

function parseTikTokInsightRow(row) {
  const m = row.metrics || {};
  const spend = parseFloat(m.spend || 0);
  const impressions = parseInt(m.impressions || 0);
  const clicks = parseInt(m.clicks || 0);
  const cpm = parseFloat(m.cpm || 0);
  const cpc = parseFloat(m.cpc || 0);
  const ctr = parseFloat(m.ctr || 0);
  const reach = parseInt(m.reach || 0);
  const frequency = parseFloat(m.frequency || 0);
  const purchases = parseInt(m.complete_payment || 0);
  const valuePerPurchase = parseFloat(m.value_per_complete_payment || 0);
  const revenue = purchases * valuePerPurchase;
  const roas = spend > 0 ? revenue / spend : 0;
  const cpa = purchases > 0 ? spend / purchases : 0;
  return { spend, impressions, clicks, cpm, cpc, ctr, reach, frequency, purchases, revenue, roas, cpa };
}

// Fetch adgroup details (budget, status) from TikTok management API
async function fetchTikTokAdgroupDetails(adgroupIds) {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId || !adgroupIds.length) return {};

  const url = 'https://business-api.tiktok.com/open_api/v1.3/adgroup/get/';
  const params = new URLSearchParams({
    advertiser_id: advertiserId,
    filtering: JSON.stringify({ adgroup_ids: adgroupIds.map(String) }),
    page: '1',
    page_size: '50',
  });

  try {
    const res = await fetch(`${url}?${params.toString()}`, { headers: { 'Access-Token': token } });
    if (!res.ok) { console.error('[TikTok] Adgroup details error:', res.status); return {}; }
    const json = await res.json();
    if (json.code !== 0) { console.error('[TikTok] Adgroup details API error:', json.message); return {}; }

    const details = {};
    (json.data?.list || []).forEach(ag => {
      details[ag.adgroup_id] = {
        budget: parseFloat(ag.budget || 0),
        budgetMode: ag.budget_mode,
        status: ag.operation_status || ag.secondary_status,
        bidPrice: parseFloat(ag.bid_price || 0),
      };
    });
    return details;
  } catch (e) { console.error('[TikTok] Adgroup details error:', e.message); return {}; }
}

// Update TikTok adgroup budget
app.post('/api/tiktok/update-budget', async (req, res) => {
  try {
    const token = process.env.TIKTOK_ACCESS_TOKEN;
    const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
    if (!token || !advertiserId) return res.status(400).json({ error: 'TikTok non configuré' });

    const { adgroupId, budget, action } = req.body;
    if (!adgroupId) return res.status(400).json({ error: 'adgroupId requis' });

    // If action is 'pause' or 'enable', update status
    if (action === 'pause' || action === 'enable') {
      const statusRes = await fetch('https://business-api.tiktok.com/open_api/v1.3/adgroup/status/update/', {
        method: 'POST',
        headers: { 'Access-Token': token, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          advertiser_id: advertiserId,
          adgroup_ids: [String(adgroupId)],
          opt_status: action === 'pause' ? 'DISABLE' : 'ENABLE',
        }),
      });
      const statusJson = await statusRes.json();
      if (statusJson.code !== 0) return res.status(400).json({ error: statusJson.message });
      return res.json({ success: true, action, adgroupId });
    }

    // Update budget
    if (!budget || budget <= 0) return res.status(400).json({ error: 'Budget invalide' });

    const updateRes = await fetch('https://business-api.tiktok.com/open_api/v1.3/adgroup/update/', {
      method: 'POST',
      headers: { 'Access-Token': token, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        advertiser_id: advertiserId,
        adgroup_id: String(adgroupId),
        budget: budget.toFixed(2),
      }),
    });
    const updateJson = await updateRes.json();
    if (updateJson.code !== 0) return res.status(400).json({ error: updateJson.message });

    res.json({ success: true, adgroupId, newBudget: budget });
  } catch (err) {
    console.error('[TikTok] Budget update error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/tiktok/analysis', async (req, res) => {
  try {
    const token = process.env.TIKTOK_ACCESS_TOKEN;
    const apiKey = process.env.ANTHROPIC_API_KEY;
    if (!token) return res.status(400).json({ error: 'TikTok non configuré' });

    const days = parseInt(req.query.days) || 15;
    const end = new Date();
    end.setDate(end.getDate() - 1);
    const start = new Date(end);
    start.setDate(start.getDate() - days + 1);
    const startStr = formatDate(start);
    const endStr = formatDate(end);

    const [adsRaw, adgroupsRaw] = await Promise.all([
      fetchTikTokAdInsights(startStr, endStr),
      fetchTikTokAdgroupInsights(startStr, endStr),
    ]);

    // Parse ads
    const allAds = adsRaw.map(row => ({
      id: row.dimensions?.ad_id || '',
      name: row.metrics?.ad_name || 'Sans nom',
      adgroupName: row.metrics?.adgroup_name || '',
      campaignName: row.metrics?.campaign_name || '',
      ...parseTikTokInsightRow(row),
    })).filter(a => a.spend >= 5);

    const topAds = [...allAds].sort((a, b) => b.roas - a.roas).slice(0, 5);

    // Parse adgroups
    const allAdgroups = adgroupsRaw.map(row => ({
      id: row.dimensions?.adgroup_id || '',
      name: row.metrics?.adgroup_name || 'Sans nom',
      campaignName: row.metrics?.campaign_name || '',
      ...parseTikTokInsightRow(row),
    })).filter(a => a.spend >= 5);

    const topAdgroups = [...allAdgroups].sort((a, b) => b.roas - a.roas).slice(0, 5);
    const worstAdgroups = [...allAdgroups].sort((a, b) => a.roas - b.roas).slice(0, 5);

    // Fetch budget details for top + worst adgroups
    const allAdgroupIds = [...new Set([...topAdgroups, ...worstAdgroups].map(a => a.id).filter(Boolean))];
    const budgetDetails = await fetchTikTokAdgroupDetails(allAdgroupIds);
    [...topAdgroups, ...worstAdgroups].forEach(ag => {
      const detail = budgetDetails[ag.id];
      if (detail) {
        ag.dailyBudget = detail.budget;
        ag.budgetMode = detail.budgetMode;
        ag.status = detail.status;
      }
    });

    // Account totals
    const accountTotals = {
      spend: allAds.reduce((s, a) => s + a.spend, 0),
      revenue: allAds.reduce((s, a) => s + a.revenue, 0),
      purchases: allAds.reduce((s, a) => s + a.purchases, 0),
      impressions: allAds.reduce((s, a) => s + a.impressions, 0),
      clicks: allAds.reduce((s, a) => s + a.clicks, 0),
      reach: allAdgroups.reduce((s, a) => s + a.reach, 0),
    };
    accountTotals.roas = accountTotals.spend > 0 ? accountTotals.revenue / accountTotals.spend : 0;
    accountTotals.cpa = accountTotals.purchases > 0 ? accountTotals.spend / accountTotals.purchases : 0;
    accountTotals.cpm = accountTotals.impressions > 0 ? (accountTotals.spend / accountTotals.impressions) * 1000 : 0;
    accountTotals.ctr = accountTotals.impressions > 0 ? (accountTotals.clicks / accountTotals.impressions) * 100 : 0;

    // Claude analysis
    let analysis = { topAdsAnalysis: '', newAdsProposals: '', scalingAnalysis: '', globalAnalysis: '' };
    if (apiKey) {
      const anthropic = new Anthropic({ apiKey });

      const fmtAd = (ad, i) => `#${i+1} "${ad.name}" (${ad.campaignName}) — Spend: ${ad.spend.toFixed(0)}€, Revenue: ${ad.revenue.toFixed(0)}€, ROAS: ${ad.roas.toFixed(2)}, CPA: ${ad.cpa.toFixed(0)}€, CPM: ${ad.cpm.toFixed(1)}€, CTR: ${ad.ctr.toFixed(2)}%, Purchases: ${ad.purchases}, Impressions: ${ad.impressions}, Reach: ${ad.reach}, Frequency: ${ad.frequency.toFixed(1)}`;
      const fmtAdgroup = (ag, i) => `#${i+1} "${ag.name}" (${ag.campaignName}) — Spend: ${ag.spend.toFixed(0)}€, Revenue: ${ag.revenue.toFixed(0)}€, ROAS: ${ag.roas.toFixed(2)}, CPA: ${ag.cpa.toFixed(0)}€, CPM: ${ag.cpm.toFixed(1)}€, CTR: ${ag.ctr.toFixed(2)}%, Purchases: ${ag.purchases}, Reach: ${ag.reach}, Frequency: ${ag.frequency.toFixed(1)}`;

      const prompt = `Tu es un senior data analyst / growth strategist spécialisé TikTok Ads pour des marques DTC e-commerce. Tu analyses le compte TikTok Ads de French Bandit (accessoires premium pour chiens et chats).

Période : ${startStr} → ${endStr} (${days} derniers jours)

=== DONNÉES COMPTE ===
Spend total: ${accountTotals.spend.toFixed(0)}€ | Revenue: ${accountTotals.revenue.toFixed(0)}€ | ROAS: ${accountTotals.roas.toFixed(2)} | CPA: ${accountTotals.cpa.toFixed(0)}€ | CPM: ${accountTotals.cpm.toFixed(1)}€ | CTR: ${accountTotals.ctr.toFixed(2)}% | Purchases: ${accountTotals.purchases} | Reach: ${accountTotals.reach}

=== TOP 5 ADS (par ROAS) ===
${topAds.map(fmtAd).join('\n')}

=== TOP 5 ADGROUPS (par ROAS) ===
${topAdgroups.map(fmtAdgroup).join('\n')}

=== WORST 5 ADGROUPS (pire ROAS) ===
${worstAdgroups.map(fmtAdgroup).join('\n')}

=== INSTRUCTIONS ===
Réponds en JSON strict avec ces 4 champs (valeurs = strings avec du Markdown) :

{
  "topAdsAnalysis": "Analyse détaillée de chaque top ad TikTok. Pour chaque ad : pourquoi elle performe, hook analysis, format (UGC/brand/mashup), signaux de saturation (fréquence, CTR decay). Identifie les patterns communs. Donne des recommandations actionnables (dupliquer, itérer le hook, tester nouvelles audiences).",

  "newAdsProposals": "Propose 3 nouvelles publicités TikTok basées sur les patterns des top performers. Pour chaque proposition donne :\\n- Concept et angle créatif\\n- Hook (3 premières secondes — crucial sur TikTok)\\n- Script/storyboard résumé\\n- Format recommandé (UGC, brand content, spark ad, mashup)\\n- Son/musique suggéré\\n- Audience suggérée\\n- Budget test recommandé",

  "scalingAnalysis": "Pour chaque top adgroup, plan de scaling précis : augmentation de budget recommandée (%), stratégie de duplication, audiences lookalike/custom à tester, signaux de fatigue à surveiller (fréquence, CPM, CTR), seuils d'alerte. Spécificités TikTok : pixel events, smart audience, spark ads. Sois concret avec des chiffres.",

  "globalAnalysis": "Analyse macro du compte TikTok : santé globale, tendances, funnel (CTR → conversion), répartition du budget, efficacité par campagne, risques (dépendance à un seul ad, fatigue créative, CPM en hausse...). Compare les métriques aux benchmarks e-commerce TikTok. Donne 3 quick wins et 3 recommandations stratégiques à moyen terme."
}

IMPORTANT: Réponds UNIQUEMENT avec le JSON, pas de texte avant/après. Le contenu doit être en français. Utilise du Markdown (## pour les titres, **gras**, - pour les listes). Sois précis, factuel, avec des chiffres.`;

      try {
        const response = await anthropic.messages.create({
          model: 'claude-sonnet-4-6',
          max_tokens: 4000,
          messages: [{ role: 'user', content: prompt }],
        });
        const text = response.content[0].text.trim();
        const jsonStr = text.replace(/^```json\s*/i, '').replace(/\s*```$/, '');
        analysis = JSON.parse(jsonStr);
      } catch (e) {
        console.error('Claude TikTok analysis error:', e.message);
        analysis.globalAnalysis = 'Erreur lors de la génération de l\'analyse.';
      }
    }

    res.json({
      period: { start: startStr, end: endStr },
      topAds,
      topAdgroups,
      worstAdgroups,
      accountTotals,
      analysis,
    });
  } catch (err) {
    console.error('TikTok analysis error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// TIKTOK SPARK ADS — CAMPAIGN CREATION
// ============================================================

// Check TikTok token permissions
app.get('/api/tiktok/check-permissions', async (req, res) => {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return res.json({ error: 'TikTok non configuré' });

  const checks = {};

  // 1. Check identity list (needed for Spark Ads)
  try {
    const idRes = await fetch(`https://business-api.tiktok.com/open_api/v1.3/identity/get/?advertiser_id=${advertiserId}&identity_type=CUSTOMIZED_USER`, {
      headers: { 'Access-Token': token },
    });
    const idJson = await idRes.json();
    checks.identity = { status: idRes.status, code: idJson.code, message: idJson.message, count: idJson.data?.list?.length || 0 };
  } catch (e) { checks.identity = { error: e.message }; }

  // 2. Check if we can list campaigns (campaign read permission)
  try {
    const campRes = await fetch(`https://business-api.tiktok.com/open_api/v1.3/campaign/get/?advertiser_id=${advertiserId}&page_size=1`, {
      headers: { 'Access-Token': token },
    });
    const campJson = await campRes.json();
    checks.campaignRead = { status: campRes.status, code: campJson.code, message: campJson.message, totalCampaigns: campJson.data?.page_info?.total_number || 0 };
  } catch (e) { checks.campaignRead = { error: e.message }; }

  // 3. Check if we can search videos (for Spark Ads posts)
  try {
    const vidRes = await fetch(`https://business-api.tiktok.com/open_api/v1.3/creative/video/list/?advertiser_id=${advertiserId}&page_size=1`, {
      headers: { 'Access-Token': token },
    });
    const vidJson = await vidRes.json();
    checks.videoList = { status: vidRes.status, code: vidJson.code, message: vidJson.message };
  } catch (e) { checks.videoList = { error: e.message }; }

  // 4. Check authorized Spark Ads posts
  try {
    const sparkRes = await fetch(`https://business-api.tiktok.com/open_api/v1.3/tt_video/list/?advertiser_id=${advertiserId}&page_size=5`, {
      headers: { 'Access-Token': token },
    });
    const sparkJson = await sparkRes.json();
    checks.sparkAdsPosts = { status: sparkRes.status, code: sparkJson.code, message: sparkJson.message, count: sparkJson.data?.videos?.length || sparkJson.data?.list?.length || 0 };
  } catch (e) { checks.sparkAdsPosts = { error: e.message }; }

  res.json({ advertiserId, checks });
});

// Debug: chasse les campagnes TikTok Shop (GMV Max) invisibles du rapport standard.
// Teste plusieurs angles en parallèle et retourne tout pour qu'on voie où elles vivent.
app.get('/api/tiktok/debug-campaigns', async (req, res) => {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return res.status(400).json({ error: 'TikTok non configuré' });

  const yesterday = new Date(Date.now() - 86400000).toISOString().slice(0, 10);
  const date = (req.query.date || yesterday).toString();
  const reportUrl = 'https://business-api.tiktok.com/open_api/v1.3/report/integrated/get/';
  const campaignGetUrl = 'https://business-api.tiktok.com/open_api/v1.3/campaign/get/';

  const headers = { 'Access-Token': token };

  const commonMetrics = JSON.stringify(['spend', 'impressions', 'clicks', 'campaign_name', 'objective_type']);

  // 1) Report AUCTION_ADVERTISER (notre fetch actuel)
  const advertiserParams = new URLSearchParams({
    advertiser_id: advertiserId,
    report_type: 'BASIC',
    data_level: 'AUCTION_ADVERTISER',
    dimensions: JSON.stringify(['stat_time_day']),
    metrics: JSON.stringify(['spend', 'impressions', 'clicks']),
    start_date: date, end_date: date, page: '1', page_size: '100',
  });

  // 2) Report AUCTION_CAMPAIGN sans filter
  const campaignParams = new URLSearchParams({
    advertiser_id: advertiserId,
    report_type: 'BASIC',
    data_level: 'AUCTION_CAMPAIGN',
    dimensions: JSON.stringify(['campaign_id']),
    metrics: commonMetrics,
    start_date: date, end_date: date, page: '1', page_size: '1000',
  });

  // 3) Report AUCTION_CAMPAIGN avec filter promotion_type=SHOP
  const shopFilteredParams = new URLSearchParams({
    advertiser_id: advertiserId,
    report_type: 'BASIC',
    data_level: 'AUCTION_CAMPAIGN',
    dimensions: JSON.stringify(['campaign_id']),
    metrics: commonMetrics,
    start_date: date, end_date: date, page: '1', page_size: '1000',
    filtering: JSON.stringify([{ field_name: 'promotion_type', filter_type: 'IN', filter_value: JSON.stringify(['SHOP', 'TIKTOK_SHOP_PRODUCT', 'LIVE_ROOM']) }]),
  });

  // 4) Campaign list — récupère toutes les campagnes de l'advertiser (actives + archivées)
  const campaignListParams = new URLSearchParams({
    advertiser_id: advertiserId,
    page: '1',
    page_size: '100',
    fields: JSON.stringify(['campaign_id', 'campaign_name', 'objective_type', 'operation_status', 'campaign_type', 'create_time']),
  });

  async function fetchJson(url, params) {
    try {
      const r = await fetch(`${url}?${params.toString()}`, { headers });
      const j = await r.json();
      return { ok: j.code === 0, code: j.code, message: j.message, data: j.data };
    } catch (e) { return { ok: false, error: e.message }; }
  }

  try {
    const [a, c, sf, cl] = await Promise.all([
      fetchJson(reportUrl, advertiserParams),
      fetchJson(reportUrl, campaignParams),
      fetchJson(reportUrl, shopFilteredParams),
      fetchJson(campaignGetUrl, campaignListParams),
    ]);

    const parseCampaigns = (data) => (data?.list || []).map(row => ({
      campaign_id: row.dimensions?.campaign_id,
      campaign_name: row.metrics?.campaign_name,
      objective_type: row.metrics?.objective_type,
      spend: parseFloat(row.metrics?.spend || 0),
      impressions: parseInt(row.metrics?.impressions || 0),
      clicks: parseInt(row.metrics?.clicks || 0),
    })).sort((x, y) => y.spend - x.spend);

    const advertiserTotal = (a.data?.list || []).reduce((s, row) => s + parseFloat(row.metrics?.spend || 0), 0);
    const campaigns = parseCampaigns(c.data);
    const shopFilteredCampaigns = parseCampaigns(sf.data);
    const campaignListRaw = (cl.data?.list || []).map(c => ({
      campaign_id: c.campaign_id,
      campaign_name: c.campaign_name,
      objective_type: c.objective_type,
      operation_status: c.operation_status,
      campaign_type: c.campaign_type,
      create_time: c.create_time,
    }));

    // Repère les campagnes listées mais absentes des reports standards
    const reportedIds = new Set(campaigns.map(c => c.campaign_id));
    const missingFromReport = campaignListRaw.filter(c => !reportedIds.has(c.campaign_id));

    // 5) GMV Max — endpoint dédié /gmv_max/store/list/ puis /gmv_max/report/get/
    const storeListUrl = 'https://business-api.tiktok.com/open_api/v1.3/gmv_max/store/list/';
    const gmvMaxReportUrl = 'https://business-api.tiktok.com/open_api/v1.3/gmv_max/report/get/';
    const storeListParams = new URLSearchParams({ advertiser_id: advertiserId });
    const stores = await fetchJson(storeListUrl, storeListParams);
    const storeList = stores.data?.store_list || stores.data?.list || stores.data?.stores || [];
    const storeIds = storeList.map(s => s.store_id).filter(Boolean);

    let gmvMaxReport = null;
    let gmvMaxTotalSpend = 0;
    if (storeIds.length) {
      const gmvParams = new URLSearchParams({
        advertiser_id: advertiserId,
        store_ids: JSON.stringify(storeIds),
        dimensions: JSON.stringify(['campaign_id']),
        metrics: JSON.stringify(['cost', 'net_cost', 'gross_revenue', 'orders']),
        start_date: date, end_date: date,
        page: '1', page_size: '100',
      });
      gmvMaxReport = await fetchJson(gmvMaxReportUrl, gmvParams);
      const rows = gmvMaxReport.data?.list || [];
      gmvMaxTotalSpend = rows.reduce((s, r) => s + parseFloat(r.metrics?.cost || 0), 0);
    }

    res.json({
      date,
      advertiser_id: advertiserId,
      advertiser_total_spend: Number(advertiserTotal.toFixed(2)),
      campaign_total_spend: Number(campaigns.reduce((s, c) => s + c.spend, 0).toFixed(2)),
      shop_filtered_spend: Number(shopFilteredCampaigns.reduce((s, c) => s + c.spend, 0).toFixed(2)),
      gmv_max_total_spend: Number(gmvMaxTotalSpend.toFixed(2)),
      gmv_max_store_ids: storeIds,
      gmv_max_report: gmvMaxReport ? { ok: gmvMaxReport.ok, code: gmvMaxReport.code, message: gmvMaxReport.message, rows: gmvMaxReport.data?.list || [] } : null,
      gmv_max_store_list_raw: stores,
      campaigns_count: campaigns.length,
      campaigns_list_total: campaignListRaw.length,
      missing_from_report_count: missingFromReport.length,
      api_errors: {
        advertiser: a.ok ? null : { code: a.code, message: a.message, error: a.error },
        campaign: c.ok ? null : { code: c.code, message: c.message, error: c.error },
        shopFiltered: sf.ok ? null : { code: sf.code, message: sf.message, error: sf.error },
        campaignList: cl.ok ? null : { code: cl.code, message: cl.message, error: cl.error },
        storeList: stores.ok ? null : { code: stores.code, message: stores.message, error: stores.error },
      },
      shop_filtered_campaigns: shopFilteredCampaigns,
      missing_from_report: missingFromReport,
      all_campaigns_in_list: campaignListRaw,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});


// Search authorized Spark Ads posts by keywords
app.get('/api/tiktok/spark-posts', async (req, res) => {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return res.json({ error: 'TikTok non configuré' });

  try {
    // Fetch all authorized TikTok posts (Spark Ads eligible)
    let allPosts = [];
    let page = 1;
    let hasMore = true;

    while (hasMore && page <= 10) {
      const sparkRes = await fetch(`https://business-api.tiktok.com/open_api/v1.3/tt_video/list/?advertiser_id=${advertiserId}&page=${page}&page_size=50`, {
        headers: { 'Access-Token': token },
      });
      const sparkJson = await sparkRes.json();

      if (sparkJson.code !== 0) {
        // Fallback: try /tt_video/info/search/ endpoint
        if (page === 1) {
          return res.json({ error: sparkJson.message, code: sparkJson.code, hint: 'Le token n\'a peut-être pas les droits Spark Ads' });
        }
        break;
      }

      const posts = sparkJson.data?.videos || sparkJson.data?.list || [];
      allPosts = allPosts.concat(posts);
      hasMore = posts.length === 50;
      page++;
    }

    // Log sample post structure for debugging
    if (allPosts.length > 0) {
      console.log('[TikTok] Sample post keys:', JSON.stringify(Object.keys(allPosts[0])));
      console.log('[TikTok] Sample post:', JSON.stringify(allPosts[0]).substring(0, 500));
    }

    // Build searchable text from all possible fields
    const getPostText = post => {
      const parts = [
        post.item_info?.text,
        post.user_info?.tiktok_name,
      ];
      return parts.filter(Boolean).join(' ').toLowerCase();
    };

    // Filter by keywords if provided (empty keywords = show all)
    const keywords = (req.query.keywords || '').toLowerCase().split(',').map(k => k.trim()).filter(Boolean);
    let filtered = allPosts;
    if (keywords.length > 0) {
      filtered = allPosts.filter(post => {
        const text = getPostText(post);
        return keywords.some(kw => text.includes(kw));
      });
    }

    // Return posts with useful info (mapped from actual TikTok API structure)
    const results = filtered.map(post => ({
      itemId: post.item_info?.item_id || '',
      authCode: post.item_info?.auth_code || '',
      caption: post.item_info?.text || '',
      coverUrl: post.video_info?.poster_url || '',
      previewUrl: post.video_info?.preview_url || '',
      duration: post.video_info?.duration || 0,
      width: post.video_info?.width || 0,
      height: post.video_info?.height || 0,
      identityId: post.user_info?.identity_id || '',
      identityName: post.user_info?.tiktok_name || '',
      authStatus: post.auth_info?.ad_auth_status || '',
      authEnd: post.auth_info?.auth_end_time || '',
    }));

    res.json({ total: allPosts.length, filtered: results.length, keywords, posts: results });
  } catch (err) {
    console.error('[TikTok] Spark posts error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Create a full Spark Ads campaign (campaign + adgroup + ads)
app.post('/api/tiktok/create-spark-campaign', async (req, res) => {
  const token = process.env.TIKTOK_ACCESS_TOKEN;
  const advertiserId = process.env.TIKTOK_ADVERTISER_ID;
  if (!token || !advertiserId) return res.status(400).json({ error: 'TikTok non configuré' });

  const { campaignName, dailyBudget, posts, targeting } = req.body;
  if (!campaignName || !dailyBudget || !posts?.length) {
    return res.status(400).json({ error: 'Champs requis: campaignName, dailyBudget, posts[]' });
  }

  try {
    // Step 1: Create campaign
    const campRes = await fetch('https://business-api.tiktok.com/open_api/v1.3/campaign/create/', {
      method: 'POST',
      headers: { 'Access-Token': token, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        advertiser_id: advertiserId,
        campaign_name: campaignName,
        objective_type: 'PRODUCT_SALES',
        budget_mode: 'BUDGET_MODE_DAY',
        budget: dailyBudget.toFixed(2),
      }),
    });
    const campJson = await campRes.json();
    if (campJson.code !== 0) return res.status(400).json({ error: campJson.message, step: 'campaign' });
    const campaignId = campJson.data.campaign_id;

    // Step 2: Create adgroup
    const agBody = {
      advertiser_id: advertiserId,
      campaign_id: campaignId,
      adgroup_name: `${campaignName} — Adgroup`,
      promotion_type: 'WEBSITE',
      placement_type: 'PLACEMENT_TYPE_AUTOMATIC',
      budget_mode: 'BUDGET_MODE_DAY',
      budget: dailyBudget.toFixed(2),
      bid_type: 'BID_TYPE_NO_BID',
      optimization_goal: 'CONVERT',
      billing_event: 'OCPM',
      schedule_type: 'SCHEDULE_FROM_NOW',
      pacing: 'PACING_MODE_SMOOTH',
    };

    // Apply targeting if provided, default to France
    agBody.location_ids = ['6250000']; // France
    if (targeting) {
      if (targeting.age) agBody.age_groups = targeting.age;
      if (targeting.gender) agBody.gender = targeting.gender;
      if (targeting.locations) agBody.location_ids = targeting.locations;
      if (targeting.languages) agBody.languages = targeting.languages;
      if (targeting.pixelId) agBody.pixel_id = targeting.pixelId;
    }

    const agRes = await fetch('https://business-api.tiktok.com/open_api/v1.3/adgroup/create/', {
      method: 'POST',
      headers: { 'Access-Token': token, 'Content-Type': 'application/json' },
      body: JSON.stringify(agBody),
    });
    const agJson = await agRes.json();
    if (agJson.code !== 0) return res.status(400).json({ error: agJson.message, step: 'adgroup', campaignId });
    const adgroupId = agJson.data.adgroup_id;

    // Step 3: Create one ad per selected post (Spark Ad)
    const adResults = [];
    for (let i = 0; i < posts.length; i++) {
      const post = posts[i];
      const adRes = await fetch('https://business-api.tiktok.com/open_api/v1.3/ad/create/', {
        method: 'POST',
        headers: { 'Access-Token': token, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          advertiser_id: advertiserId,
          adgroup_id: adgroupId,
          ad_name: `Spark — ${post.caption?.substring(0, 40) || `Post ${i + 1}`}`,
          creative_type: 'SPARK_ADS',
          tiktok_item_id: post.itemId,
          identity_id: post.identityId || undefined,
          identity_type: 'CUSTOMIZED_USER',
          ad_format: 'SINGLE_VIDEO',
        }),
      });
      const adJson = await adRes.json();
      adResults.push({
        itemId: post.itemId,
        success: adJson.code === 0,
        adId: adJson.data?.ad_id,
        error: adJson.code !== 0 ? adJson.message : null,
      });
    }

    res.json({
      success: true,
      campaignId,
      adgroupId,
      campaignName,
      dailyBudget,
      ads: adResults,
    });
  } catch (err) {
    console.error('[TikTok] Campaign creation error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// STATUS / HEALTH CHECK
// ============================================================

// Check status of an existing report by ID, or poll a report to completion
app.get('/api/amazon/check-report', async (req, res) => {
  try {
    const token = await getAmazonAdsAccessToken();
    const profileId = process.env.AMAZON_ADS_PROFILE_ID;
    const reportId = req.query.id;
    if (!token || !profileId || !reportId) return res.json({ error: 'Need ?id=reportId', hasToken: !!token, profileId });

    // Poll up to 5 min
    let downloadUrl = null;
    let pollData = null;
    for (let attempt = 0; attempt < 60; attempt++) {
      const statusRes = await fetch(`https://advertising-api-eu.amazon.com/reporting/reports/${reportId}`, {
        headers: {
          'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
          'Amazon-Advertising-API-Scope': profileId,
          Authorization: `Bearer ${token}`,
        },
      });
      pollData = await statusRes.json();
      if (pollData.status === 'COMPLETED') { downloadUrl = pollData.url; break; }
      if (pollData.status === 'FAILURE') return res.json({ reportId, step: 'FAILURE', pollData });
      if (attempt === 0 && pollData.status !== 'PENDING' && pollData.status !== 'PROCESSING') {
        return res.json({ reportId, step: 'UNKNOWN_STATUS', pollData });
      }
      await new Promise(r => setTimeout(r, 5000));
    }

    if (!downloadUrl) return res.json({ reportId, step: 'TIMEOUT', pollData });

    const dlRes = await fetch(downloadUrl);
    if (!dlRes.ok) return res.json({ reportId, step: 'DOWNLOAD_FAIL', status: dlRes.status });

    const buffer = await dlRes.buffer();
    let reportJson;
    try { reportJson = JSON.parse(zlib.gunzipSync(buffer).toString()); } catch {
      try { reportJson = JSON.parse(buffer.toString()); } catch (e) {
        return res.json({ reportId, step: 'PARSE_FAIL', error: e.message, rawPreview: buffer.toString().substring(0, 500) });
      }
    }

    const rows = Array.isArray(reportJson) ? reportJson : [];
    let spend = 0;
    rows.forEach(row => { spend += parseFloat(row.spend || row.cost || 0); });
    res.json({ reportId, step: 'COMPLETE', totalRows: rows.length, computedSpend: spend, sampleRows: rows.slice(0, 10), rawKeys: rows.length > 0 ? Object.keys(rows[0]) : [] });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// Test a specific ad product type: ?type=sp|sb|sd (default: sp)
// Returns immediately with report ID — use /api/amazon/check-report?id=... to poll
app.get('/api/amazon/test-ads', async (req, res) => {
  try {
    const token = await getAmazonAdsAccessToken();
    const profileId = process.env.AMAZON_ADS_PROFILE_ID;
    if (!token || !profileId) return res.json({ error: 'Not configured', hasToken: !!token, profileId });

    const typeMap = {
      sp: { adProduct: 'SPONSORED_PRODUCTS', reportTypeId: 'spCampaigns', col: 'spend' },
      sb: { adProduct: 'SPONSORED_BRANDS', reportTypeId: 'sbCampaigns', col: 'cost' },
      sd: { adProduct: 'SPONSORED_DISPLAY', reportTypeId: 'sdCampaigns', col: 'cost' },
    };
    const t = typeMap[req.query.type] || typeMap.sp;

    const now = new Date();
    const start = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-01`;
    const yesterday = formatDate(new Date(Date.now() - 86400000));

    // Create report and return immediately (no polling — use /check-report?id= after)
    const reportRes = await fetch('https://advertising-api-eu.amazon.com/reporting/reports', {
      method: 'POST',
      headers: {
        'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
        'Amazon-Advertising-API-Scope': profileId,
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/vnd.createasyncreportrequest.v3+json',
      },
      body: JSON.stringify({
        startDate: start, endDate: yesterday,
        configuration: { adProduct: t.adProduct, groupBy: ['campaign'], columns: [t.col], reportTypeId: t.reportTypeId, timeUnit: 'SUMMARY', format: 'GZIP_JSON' },
      }),
    });

    const createStatus = reportRes.status;
    const createBody = await reportRes.text();
    let reportId = null;

    if (createStatus === 200) {
      reportId = JSON.parse(createBody).reportId;
    } else if (createStatus === 425) {
      const match = createBody.match(/duplicate of\s*:\s*([a-f0-9-]+)/i);
      if (match) reportId = match[1];
    }

    res.json({
      type: t.adProduct,
      profileId, start, end: yesterday,
      createStatus, reportId,
      createBody: createStatus !== 200 && createStatus !== 425 ? createBody.substring(0, 1000) : undefined,
      nextStep: reportId ? `/api/amazon/check-report?id=${reportId}` : null,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/amazon/ads-status', (req, res) => {
  const ad = cache.getAmazonAdSpend();
  res.json({
    configured: isAmazonAdsConfigured(),
    profileId: process.env.AMAZON_ADS_PROFILE_ID || 'NOT SET',
    cache: {
      spend: ad.spend,
      lastUpdate: ad.lastUpdate ? new Date(ad.lastUpdate).toISOString() : null,
      fetching: amazonAdSpendFetching,
      ageMinutes: ad.lastUpdate ? Math.round((Date.now() - ad.lastUpdate) / 60000) : null,
    },
  });
});

// ============================================================
// /api/amazon/health — diagnostic détaillé brique par brique
//
// Teste indépendamment chaque étage de la chaîne Amazon et retourne
// un rapport JSON avec le premier maillon qui casse. Volontairement
// SANS lancer de rapport Ads (long, 2-5 min) — on vérifie juste la
// connectivité et la validité des tokens.
//
// Checks :
//   1. env vars SP + Ads présentes ?
//   2. SP token (OAuth refresh)
//   3. SP sales API (/sales/v1/orderMetrics sur J-2 → J-1)
//   4. SP orders API (/orders/v0/orders, limit 1)
//   5. Ads token (OAuth refresh)
//   6. Ads profiles API (/v2/profiles — valide clientId + token)
//   7. État cache SQLite (ad spend lastUpdate, nb mois amazon_products)
//
// Chaque check : { status: 'ok' | 'fail' | 'skipped', detail, ms, httpStatus? }.
// ============================================================
app.get('/api/amazon/health', async (req, res) => {
  const started = Date.now();
  const report = {
    generatedAt: new Date().toISOString(),
    checks: {},
    firstFailure: null,
  };

  async function timed(name, fn) {
    const t0 = Date.now();
    try {
      const result = await fn();
      report.checks[name] = { ms: Date.now() - t0, ...result };
    } catch (err) {
      report.checks[name] = { ms: Date.now() - t0, status: 'fail', detail: 'exception: ' + err.message };
    }
    if (!report.firstFailure && report.checks[name].status === 'fail') {
      report.firstFailure = name;
    }
  }

  // 1. env vars present
  await timed('env_vars', () => {
    const sp = {
      AMAZON_SP_CLIENT_ID: !!process.env.AMAZON_SP_CLIENT_ID,
      AMAZON_SP_CLIENT_SECRET: !!process.env.AMAZON_SP_CLIENT_SECRET,
      AMAZON_SP_REFRESH_TOKEN: !!process.env.AMAZON_SP_REFRESH_TOKEN,
      AMAZON_MARKETPLACE_ID: process.env.AMAZON_MARKETPLACE_ID || 'A13V1IB3VIYZZH (default FR)',
    };
    const ads = {
      AMAZON_ADS_CLIENT_ID: !!process.env.AMAZON_ADS_CLIENT_ID,
      AMAZON_ADS_CLIENT_SECRET: !!process.env.AMAZON_ADS_CLIENT_SECRET,
      AMAZON_ADS_REFRESH_TOKEN: !!process.env.AMAZON_ADS_REFRESH_TOKEN,
      AMAZON_ADS_PROFILE_ID: process.env.AMAZON_ADS_PROFILE_ID || null,
    };
    const spOk = sp.AMAZON_SP_CLIENT_ID && sp.AMAZON_SP_CLIENT_SECRET && sp.AMAZON_SP_REFRESH_TOKEN;
    const adsOk = ads.AMAZON_ADS_CLIENT_ID && ads.AMAZON_ADS_CLIENT_SECRET && ads.AMAZON_ADS_REFRESH_TOKEN && ads.AMAZON_ADS_PROFILE_ID;
    return {
      status: (spOk && adsOk) ? 'ok' : (spOk || adsOk ? 'partial' : 'fail'),
      detail: `SP ${spOk ? 'OK' : 'manque'} · Ads ${adsOk ? 'OK' : 'manque'}`,
      sp, ads,
    };
  });

  // 2. SP OAuth token (refresh)
  let spToken = null;
  await timed('sp_token', async () => {
    if (!process.env.AMAZON_SP_REFRESH_TOKEN) return { status: 'skipped', detail: 'env absent' };
    const r = await fetch('https://api.amazon.com/auth/o2/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'refresh_token',
        refresh_token: process.env.AMAZON_SP_REFRESH_TOKEN,
        client_id: process.env.AMAZON_SP_CLIENT_ID,
        client_secret: process.env.AMAZON_SP_CLIENT_SECRET,
      }).toString(),
    });
    const body = await r.text();
    if (!r.ok) {
      // body typique : {"error":"invalid_grant","error_description":"..."}
      return { status: 'fail', httpStatus: r.status, detail: body.slice(0, 300) };
    }
    try {
      const j = JSON.parse(body);
      spToken = j.access_token;
      return { status: 'ok', detail: `access_token obtenu (expire dans ${j.expires_in}s)` };
    } catch {
      return { status: 'fail', httpStatus: r.status, detail: 'body non-JSON: ' + body.slice(0, 200) };
    }
  });

  // 3. SP sales API (orderMetrics) — fenêtre courte J-2 → J-1
  await timed('sp_sales_api', async () => {
    if (!spToken) return { status: 'skipped', detail: 'pas de SP token' };
    const d = new Date();
    const jm2 = new Date(d); jm2.setDate(jm2.getDate() - 2);
    const jm1 = new Date(d); jm1.setDate(jm1.getDate() - 1);
    const ymd = (x) => x.toISOString().slice(0, 10);
    const marketplaceId = process.env.AMAZON_MARKETPLACE_ID || 'A13V1IB3VIYZZH';
    const url = `https://sellingpartnerapi-eu.amazon.com/sales/v1/orderMetrics?` +
      new URLSearchParams({
        marketplaceIds: marketplaceId,
        interval: `${ymd(jm2)}T00:00:00+00:00--${ymd(jm1)}T23:59:59+00:00`,
        granularity: 'Day',
      }).toString();
    const r = await fetch(url, { headers: { 'x-amz-access-token': spToken } });
    const txt = await r.text();
    if (!r.ok) return { status: 'fail', httpStatus: r.status, detail: txt.slice(0, 300) };
    try {
      const j = JSON.parse(txt);
      const buckets = (j.payload || []).length;
      return { status: 'ok', detail: `${buckets} buckets daily sur ${ymd(jm2)} → ${ymd(jm1)}` };
    } catch {
      return { status: 'fail', httpStatus: r.status, detail: 'body non-JSON' };
    }
  });

  // 4. SP orders API (list, limit 1) — valide le scope orders et le marketplace
  await timed('sp_orders_api', async () => {
    if (!spToken) return { status: 'skipped', detail: 'pas de SP token' };
    const marketplaceId = process.env.AMAZON_MARKETPLACE_ID || 'A13V1IB3VIYZZH';
    const d = new Date(Date.now() - 7 * 24 * 3600 * 1000);
    const url = `https://sellingpartnerapi-eu.amazon.com/orders/v0/orders?` +
      new URLSearchParams({
        MarketplaceIds: marketplaceId,
        CreatedAfter: d.toISOString(),
        OrderStatuses: 'Shipped,Unshipped',
        MaxResultsPerPage: '1',
      }).toString();
    const r = await fetch(url, { headers: { 'x-amz-access-token': spToken } });
    const txt = await r.text();
    if (!r.ok) return { status: 'fail', httpStatus: r.status, detail: txt.slice(0, 300) };
    try {
      const j = JSON.parse(txt);
      const n = (j.payload && j.payload.Orders) ? j.payload.Orders.length : 0;
      return { status: 'ok', detail: `${n} ordre(s) sample retourné(s) sur les 7 derniers jours` };
    } catch {
      return { status: 'fail', httpStatus: r.status, detail: 'body non-JSON' };
    }
  });

  // 5. Ads OAuth token
  let adsToken = null;
  await timed('ads_token', async () => {
    if (!process.env.AMAZON_ADS_REFRESH_TOKEN) return { status: 'skipped', detail: 'env absent' };
    const r = await fetch('https://api.amazon.com/auth/o2/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'refresh_token',
        refresh_token: process.env.AMAZON_ADS_REFRESH_TOKEN,
        client_id: process.env.AMAZON_ADS_CLIENT_ID,
        client_secret: process.env.AMAZON_ADS_CLIENT_SECRET,
      }).toString(),
    });
    const body = await r.text();
    if (!r.ok) return { status: 'fail', httpStatus: r.status, detail: body.slice(0, 300) };
    try {
      const j = JSON.parse(body);
      adsToken = j.access_token;
      return { status: 'ok', detail: `access_token obtenu (expire dans ${j.expires_in}s)` };
    } catch {
      return { status: 'fail', httpStatus: r.status, detail: 'body non-JSON' };
    }
  });

  // 6. Ads profiles API — valide le trio clientId + token + profile_id
  await timed('ads_profiles', async () => {
    if (!adsToken) return { status: 'skipped', detail: 'pas de Ads token' };
    const r = await fetch('https://advertising-api-eu.amazon.com/v2/profiles', {
      headers: {
        'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
        Authorization: `Bearer ${adsToken}`,
      },
    });
    const txt = await r.text();
    if (!r.ok) return { status: 'fail', httpStatus: r.status, detail: txt.slice(0, 300) };
    try {
      const profiles = JSON.parse(txt);
      const configuredId = process.env.AMAZON_ADS_PROFILE_ID;
      const match = profiles.find(p => String(p.profileId) === String(configuredId));
      return {
        status: match ? 'ok' : 'fail',
        detail: match
          ? `${profiles.length} profil(s) accessible(s). Profile configuré ${configuredId} = ${match.accountInfo && match.accountInfo.marketplaceStringId} (${match.countryCode})`
          : `${profiles.length} profil(s) accessible(s) mais AMAZON_ADS_PROFILE_ID=${configuredId} ne correspond à AUCUN. IDs dispo : ${profiles.map(p => p.profileId).join(', ')}`,
        availableProfiles: profiles.map(p => ({ profileId: p.profileId, country: p.countryCode, name: p.accountInfo && p.accountInfo.name })),
      };
    } catch {
      return { status: 'fail', httpStatus: r.status, detail: 'body non-JSON' };
    }
  });

  // 7. État cache SQLite
  await timed('cache_state', () => {
    const ad = cache.getAmazonAdSpend();
    const months = cache.getAllAmazonMonths();
    const adAgeMin = ad.lastUpdate ? Math.round((Date.now() - ad.lastUpdate) / 60000) : null;
    const monthsDetail = {};
    for (const m of months) {
      const products = cache.getAmazonMonth(m);
      monthsDetail[m] = Object.keys(products).length;
    }
    return {
      status: 'ok',
      detail: `ad_spend=${ad.spend != null ? ad.spend + '€' : '—'} lastUpdate=${adAgeMin != null ? adAgeMin + ' min' : '—'} ago · ${months.length} mois en cache`,
      ad_spend: { value: ad.spend, lastUpdate: ad.lastUpdate ? new Date(ad.lastUpdate).toISOString() : null, ageMinutes: adAgeMin },
      amazon_months: monthsDetail,
    };
  });

  report.totalMs = Date.now() - started;
  report.summary = report.firstFailure
    ? `❌ Première défaillance : ${report.firstFailure}`
    : '✅ Toutes les briques Amazon OK';
  res.json(report);
});

// Demande les rapports pub (non bloquant) et renvoie l'état ; ?month=YYYY-MM pour un mois passé, ?force=1 pour redemander
app.get('/api/amazon/force-refresh-ads', async (req, res) => {
  try {
    const month = /^\d{4}-\d{2}$/.test(req.query.month || '') ? req.query.month : formatDate(new Date()).slice(0, 7);
    const requested = await requestAmazonAdReports(month, { force: req.query.force === '1' });
    res.json({ status: 'ok', requested, ...getAmazonAdSpendMonth(month) });
  } catch (err) { res.status(500).json({ error: err.message }); }
});
// État des rapports pub d'un mois (?month=YYYY-MM) + relevé immédiat avec ?poll=1
app.get('/api/amazon/ads-reports', async (req, res) => {
  try {
    const month = /^\d{4}-\d{2}$/.test(req.query.month || '') ? req.query.month : formatDate(new Date()).slice(0, 7);
    if (req.query.poll === '1') await pollAmazonAdReports();
    res.json({ ...getAmazonAdSpendMonth(month), reports: amazonAdStore().recent.all(month) });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/amazon/debug-ads', async (req, res) => {
  try {
    const token = await getAmazonAdsAccessToken();
    if (!token) return res.json({ error: 'Failed to get Ads access token', hasClientId: !!process.env.AMAZON_ADS_CLIENT_ID, hasSecret: !!process.env.AMAZON_ADS_CLIENT_SECRET, hasRefresh: !!process.env.AMAZON_ADS_REFRESH_TOKEN });

    const profileId = process.env.AMAZON_ADS_PROFILE_ID;

    // Test: list profiles
    const profilesRes = await fetch('https://advertising-api-eu.amazon.com/v2/profiles', {
      headers: {
        Authorization: `Bearer ${token}`,
        'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
      },
    });
    const profiles = await profilesRes.json();

    // Test: request a report
    const now = new Date();
    const start = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-01`;
    const end = formatDate(new Date(now.getTime() - 86400000)); // yesterday

    const reportRes = await fetch('https://advertising-api-eu.amazon.com/reporting/reports', {
      method: 'POST',
      headers: {
        'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
        'Amazon-Advertising-API-Scope': profileId,
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/vnd.createasyncreportrequest.v3+json',
      },
      body: JSON.stringify({
        startDate: start,
        endDate: end,
        configuration: {
          adProduct: 'SPONSORED_PRODUCTS',
          groupBy: ['campaign'],
          columns: ['spend'],
          reportTypeId: 'spCampaigns',
          timeUnit: 'SUMMARY',
          format: 'GZIP_JSON',
        },
      }),
    });
    const reportStatus = reportRes.status;
    const reportBody = await reportRes.text();

    res.json({ tokenOk: true, profileId, profilesCount: profiles.length, profiles: profiles.map(p => ({ id: p.profileId, name: p.accountInfo?.name, marketplace: p.accountInfo?.marketplaceStringId })), reportStatus, reportBody: reportBody.substring(0, 1000) });
  } catch (err) {
    res.json({ error: err.message });
  }
});

// Debug: try creating a report with a specific profile ID
app.get('/api/amazon/debug-report', async (req, res) => {
  try {
    const token = await getAmazonAdsAccessToken();
    if (!token) return res.json({ error: 'No token' });

    const profileId = req.query.profile || process.env.AMAZON_ADS_PROFILE_ID;
    const now = new Date();
    const start = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-01`;
    const yesterday = formatDate(new Date(Date.now() - 86400000));

    // Try to create report
    const reportRes = await fetch('https://advertising-api-eu.amazon.com/reporting/reports', {
      method: 'POST',
      headers: {
        'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
        'Amazon-Advertising-API-Scope': profileId,
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/vnd.createasyncreportrequest.v3+json',
      },
      body: JSON.stringify({
        startDate: start,
        endDate: yesterday,
        configuration: {
          adProduct: 'SPONSORED_PRODUCTS',
          groupBy: ['campaign'],
          columns: ['spend'],
          reportTypeId: 'spCampaigns',
          timeUnit: 'SUMMARY',
          format: 'GZIP_JSON',
        },
      }),
    });

    const status = reportRes.status;
    const body = await reportRes.text();

    let reportId = null;
    if (status === 200) {
      reportId = JSON.parse(body).reportId;
    } else if (status === 425) {
      const match = body.match(/duplicate of\s*:\s*([a-f0-9-]+)/i);
      if (match) reportId = match[1];
    }

    // If we got a reportId, poll it (max 5 min)
    let reportStatus = null, reportData = null;
    if (reportId) {
      for (let i = 0; i < 60; i++) {
        await new Promise(r => setTimeout(r, 5000));
        const sRes = await fetch(`https://advertising-api-eu.amazon.com/reporting/reports/${reportId}`, {
          headers: {
            'Amazon-Advertising-API-ClientId': process.env.AMAZON_ADS_CLIENT_ID,
            'Amazon-Advertising-API-Scope': profileId,
            Authorization: `Bearer ${token}`,
          },
        });
        const sData = await sRes.json();
        reportStatus = sData.status;
        if (sData.status === 'COMPLETED' && sData.url) {
          const dlRes = await fetch(sData.url);
          const buffer = await dlRes.buffer();
          try {
            reportData = JSON.parse(zlib.gunzipSync(buffer).toString());
          } catch {
            try { reportData = JSON.parse(buffer.toString()); } catch { reportData = 'parse error'; }
          }
          break;
        }
        if (sData.status === 'FAILURE') { reportStatus = 'FAILURE: ' + sData.failureReason; break; }
      }
    }

    res.json({ profileId, createStatus: status, createBody: body.substring(0, 500), reportId, reportStatus, reportData: reportData ? JSON.stringify(reportData).substring(0, 2000) : null });
  } catch (err) {
    res.json({ error: err.message });
  }
});

// Debug endpoint — temporary
app.get('/api/amazon/debug', async (req, res) => {
  try {
    const token = await getAmazonAccessToken();
    if (!token) return res.json({ error: 'Failed to get access token' });

    const marketplaceId = process.env.AMAZON_MARKETPLACE_ID || 'A13V1IB3VIYZZH';
    const now = new Date();
    const todayStr = formatDate(now);
    const start = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-01`;

    // Test orders list
    const twoMinAgo = new Date(Date.now() - 3 * 60 * 1000).toISOString();
    const ordersUrl = `https://sellingpartnerapi-eu.amazon.com/orders/v0/orders?` +
      new URLSearchParams({
        MarketplaceIds: marketplaceId,
        CreatedAfter: `${start}T00:00:00Z`,
        CreatedBefore: twoMinAgo,
        OrderStatuses: 'Shipped,Unshipped',
        MaxResultsPerPage: '5',
      }).toString();

    const ordersRes = await fetch(ordersUrl, {
      headers: { 'x-amz-access-token': token, 'Content-Type': 'application/json' },
    });
    const ordersStatus = ordersRes.status;
    const ordersBody = await ordersRes.text();

    // If orders work, test order items for first order
    let itemsTest = null;
    if (ordersStatus === 200) {
      const ordersData = JSON.parse(ordersBody);
      const firstOrder = ordersData.payload?.Orders?.[0];
      if (firstOrder) {
        const itemsUrl = `https://sellingpartnerapi-eu.amazon.com/orders/v0/orders/${firstOrder.AmazonOrderId}/orderItems`;
        const itemsRes = await fetch(itemsUrl, {
          headers: { 'x-amz-access-token': token, 'Content-Type': 'application/json' },
        });
        itemsTest = { status: itemsRes.status, body: (await itemsRes.text()).substring(0, 1000) };
      }
    }

    res.json({ tokenOk: true, ordersStatus, ordersBody: ordersBody.substring(0, 500), itemsTest });
  } catch (err) {
    res.json({ error: err.message });
  }
});

app.get('/api/status', (req, res) => {
  const configured = {
    shopify: !!(process.env.SHOPIFY_STORE_URL && process.env.SHOPIFY_ACCESS_TOKEN),
    meta: !!(process.env.META_ACCESS_TOKEN && process.env.META_AD_ACCOUNT_ID),
    google: !!(process.env.GOOGLE_ADS_CLIENT_ID && process.env.GOOGLE_ADS_DEVELOPER_TOKEN && process.env.GOOGLE_ADS_CUSTOMER_ID && process.env.GOOGLE_ADS_REFRESH_TOKEN),
    tiktok: !!(process.env.TIKTOK_ACCESS_TOKEN && process.env.TIKTOK_ADVERTISER_ID),
    amazon: isAmazonConfigured(),
  };
  res.json({ configured });
});

// ============================================================
// TIKTOK OAUTH CALLBACK
// ============================================================

app.get('/api/tiktok/auth', (req, res) => {
  const appId = process.env.TIKTOK_APP_ID;
  if (!appId) return res.status(500).send('TIKTOK_APP_ID not configured');
  const redirectUri = `${req.protocol}://${req.get('host')}/api/tiktok/callback`;
  const authUrl = `https://business-api.tiktok.com/portal/auth?app_id=${appId}&redirect_uri=${encodeURIComponent(redirectUri)}&state=bandit`;
  res.redirect(authUrl);
});

app.get('/api/tiktok/callback', async (req, res) => {
  const authCode = req.query.auth_code || req.query.code;
  if (!authCode) return res.send('<h2>Erreur</h2><p>Pas de code reçu.</p><a href="/">Retour</a>');

  const appId = process.env.TIKTOK_APP_ID;
  const appSecret = process.env.TIKTOK_APP_SECRET;

  try {
    const tokenRes = await fetch('https://business-api.tiktok.com/open_api/v1.3/oauth2/access_token/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ app_id: appId, secret: appSecret, auth_code: authCode }),
    });
    const data = await tokenRes.json();

    if (data.code === 0 && data.data) {
      const token = data.data.access_token;
      const advIds = data.data.advertiser_ids || [];
      console.log(`[TikTok] New token obtained. Advertiser IDs: ${advIds.join(', ')}`);

      res.send(`<html><body style="font-family:sans-serif;max-width:600px;margin:40px auto;padding:20px;">
        <h2>TikTok autorisé !</h2>
        <p>Mets à jour ces variables sur Railway :</p>
        <div style="background:#f5f5f5;padding:16px;border-radius:8px;font-family:monospace;font-size:13px;word-break:break-all;">
          <strong>TIKTOK_ACCESS_TOKEN</strong>=<br>${token}<br><br>
          ${advIds.length ? `<strong>TIKTOK_ADVERTISER_ID</strong>=${advIds[0]}` : ''}
        </div>
        <p style="margin-top:16px;color:#666;font-size:13px;">Copie le token ci-dessus, colle-le dans Railway > Variables, puis redéploie.</p>
        <a href="/" style="color:#1a1a1a;font-weight:bold;">Retour au dashboard</a>
      </body></html>`);
    } else {
      res.send(`<h2>Erreur TikTok</h2><pre>${JSON.stringify(data, null, 2)}</pre><a href="/">Retour</a>`);
    }
  } catch (err) {
    res.status(500).send(`<h2>Erreur</h2><pre>${err.message}</pre><a href="/">Retour</a>`);
  }
});

// Amazon Ads OAuth callback — exchanges code for refresh token
app.get('/api/amazon/callback', async (req, res) => {
  const code = req.query.code;
  if (!code) return res.send('<h2>Erreur</h2><p>Pas de code reçu.</p>');

  const clientId = process.env.AMAZON_ADS_CLIENT_ID;
  const clientSecret = process.env.AMAZON_ADS_CLIENT_SECRET;

  if (!clientId || !clientSecret) {
    return res.send(`<h2>Amazon Ads Auth Code</h2><p>Code reçu : <code>${code}</code></p><p>Configure AMAZON_ADS_CLIENT_ID et AMAZON_ADS_CLIENT_SECRET dans Railway, puis relance le flow OAuth.</p>`);
  }

  try {
    const tokenRes = await fetch('https://api.amazon.com/auth/o2/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'authorization_code',
        code,
        redirect_uri: 'https://web-production-1b6dc.up.railway.app/api/amazon/callback',
        client_id: clientId,
        client_secret: clientSecret,
      }).toString(),
    });
    const tokenData = await tokenRes.json();

    if (tokenData.refresh_token) {
      // Also fetch profile ID
      let profileInfo = '';
      try {
        const profileRes = await fetch('https://advertising-api-eu.amazon.com/v2/profiles', {
          headers: {
            'Authorization': `Bearer ${tokenData.access_token}`,
            'Amazon-Advertising-API-ClientId': clientId,
          },
        });
        const profiles = await profileRes.json();
        profileInfo = '<h3>Profiles trouvés :</h3><ul>' +
          profiles.map(p => `<li><strong>${p.accountInfo?.name || p.profileId}</strong> — Profile ID: <code>${p.profileId}</code> (${p.accountInfo?.marketplaceStringId || ''})</li>`).join('') +
          '</ul>';
      } catch (e) { profileInfo = `<p>Erreur profiles: ${e.message}</p>`; }

      res.send(`<h2>Amazon Ads — Authentification réussie</h2>
        <p><strong>Refresh Token :</strong></p><pre style="background:#f0f0f0;padding:12px;border-radius:8px;word-break:break-all;">${tokenData.refresh_token}</pre>
        <p>Ajoute ce refresh token dans Railway comme <code>AMAZON_ADS_REFRESH_TOKEN</code></p>
        ${profileInfo}
        <p>Ajoute le Profile ID souhaité dans Railway comme <code>AMAZON_ADS_PROFILE_ID</code></p>`);
    } else {
      res.send(`<h2>Erreur token</h2><pre>${JSON.stringify(tokenData, null, 2)}</pre>`);
    }
  } catch (err) {
    res.send(`<h2>Erreur</h2><pre>${err.message}</pre>`);
  }
});

// ============================================================
// DAILY REPORT — manual trigger + preview
// ============================================================

app.get('/api/report/send', async (req, res) => {
  try {
    const result = await sendReport();
    res.json({ success: true, analysis: result.analysis });
  } catch (err) {
    console.error('Report send error:', err);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/report/preview', async (req, res) => {
  try {
    const result = await sendReport();
    res.setHeader('Content-Type', 'text/html');
    res.send(result.html);
  } catch (err) {
    console.error('Report preview error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// CRON — Daily report at 00:01
// ============================================================

cron.schedule('1 0 * * *', async () => {
  console.log('[Cron] Triggering daily report...');
  try {
    await sendReport();
    console.log('[Cron] Daily report sent successfully.');
  } catch (err) {
    console.error('[Cron] Daily report failed:', err);
  }
}, { timezone: 'Europe/Paris' });

// ============================================================
// CRON — Meta ad-level daily sync (05:00 Europe/Paris)
//
// Rejoue J-1 puis J-2 : les conversions Meta bougent encore à J-1
// (attribution window 7d_click). Le second passage capte donc les
// retards de reporting sur J-2. Coût réseau : 2 jours × ~3-5 pages
// insights + N creative endpoints (skippés si déjà en cache).
// ============================================================

function formatDateParis(d) {
  const parisStr = d.toLocaleString('en-US', { timeZone: 'Europe/Paris' });
  const p = new Date(parisStr);
  const yyyy = p.getFullYear();
  const mm = String(p.getMonth() + 1).padStart(2, '0');
  const dd = String(p.getDate()).padStart(2, '0');
  return `${yyyy}-${mm}-${dd}`;
}

cron.schedule('0 5 * * *', async () => {
  console.log('[Cron] Triggering Meta ad-level sync (J-1 puis J-2)...');
  try {
    if (!process.env.META_ACCESS_TOKEN || !process.env.META_AD_ACCOUNT_ID) {
      console.log('[Cron] Meta ad-level sync skipped — META_ACCESS_TOKEN/AD_ACCOUNT_ID non configurés.');
      return;
    }
    const now = new Date();
    const jm1 = new Date(now); jm1.setDate(jm1.getDate() - 1);
    const jm2 = new Date(now); jm2.setDate(jm2.getDate() - 2);
    const dJm1 = formatDateParis(jm1);
    const dJm2 = formatDateParis(jm2);
    const s1 = await metaSync.syncDay(dJm1);
    console.log(`[Cron] Meta syncDay(J-1=${dJm1}) — ${s1.adsUpserted} ads, ${s1.creativesFetched} new creatives`);
    const s2 = await metaSync.syncDay(dJm2);
    console.log(`[Cron] Meta syncDay(J-2=${dJm2}) — ${s2.adsUpserted} ads, ${s2.creativesFetched} new creatives`);
  } catch (err) {
    console.error('[Cron] Meta ad-level sync failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// ============================================================
// CRON — Test créas monitor (08:15 Europe/Paris)
//
// 3h15 après le sync Meta → laisse tomber les données finales J-1/J-2.
// Envoie un email UNIQUEMENT s'il y a ≥ 1 KILL, KILL_EXTENDED ou
// GRADUATE. Aucun email si tout est en CONTINUE (bruit réduit).
// Aucune action d'écriture sur Meta — le mail recommande.
// ============================================================
cron.schedule('15 8 * * *', async () => {
  console.log('[Cron] Triggering test créas monitor...');
  try {
    const result = await testMonitor.runDailyEmail({ dryRun: false });
    if (result.sent) {
      const bv = result.report.byVerdict;
      console.log(`[Cron] Test créas mail sent: ${bv.KILL} KILL · ${bv.KILL_EXTENDED} KILL_EXTENDED · ${bv.GRADUATE} GRADUATE.`);
    } else {
      console.log(`[Cron] Test créas: pas d'email envoyé (${result.reason}).`);
    }
  } catch (err) {
    console.error('[Cron] Test créas monitor failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// ============================================================
// CRON — Stock & Réappro alerts
// Daily 8h Europe/Paris lun-sam : envoie uniquement les aggravations
//   depuis la dernière exécution (pas d'email si rien de nouveau).
// Weekly 7h30 lundi Europe/Paris : récap complet (synthèse familles +
//   top 30 SKU actionnables).
// ============================================================

// Sync stock quotidien à 7h00 Paris (juste avant les alertes 8h)
// → garantit que le moteur travaille avec le stock du matin.
cron.schedule('0 7 * * *', async () => {
  console.log('[Cron] Triggering stock sync (Shopify inventory)...');
  try {
    // Skip si un sync stock est déjà en cours (protection anti-double)
    if (stockDb.countRunningSync('shopify_stock') > 0) {
      console.log('[Cron] Stock sync skipped — already running.');
      return;
    }
    const stats = await stockSync.syncShopifyStock();
    console.log(`[Cron] Stock sync done: ${stats.updated} SKU updated (${stats.itemsWithoutInventoryLevel || 0} sans record location).`);
  } catch (err) {
    console.error('[Cron] Stock sync failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// Sync variants hebdomadaire dimanche 6h00 Paris — capte les nouveaux SKU,
// les changements de tag Shopify (dont disable_BIS), les updates d'image/title.
cron.schedule('0 6 * * 0', async () => {
  console.log('[Cron] Triggering weekly variants sync...');
  try {
    if (stockDb.countRunningSync('shopify_variants') > 0) {
      console.log('[Cron] Variants sync skipped — already running.');
      return;
    }
    const stats = await stockSync.syncShopifyVariants();
    console.log(`[Cron] Variants sync done: ${stats.updated} variants mapped, ${stats.bisDisabledCount || 0} tagués disable_BIS.`);
  } catch (err) {
    console.error('[Cron] Variants sync failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// Sync sales INCRÉMENTAL quotidien à 6h30 Paris.
// mode=incremental : fetch les orders updated_at ≥ watermark - 7j (fenêtre
// safety pour rattraper refunds/edits tardifs). Rapide (typiquement < 30 sec)
// grâce au cache persistant stock_shopify_orders. Recompute automatiquement
// stock_previsions_mensuelles depuis les orders non exclus.
// Si aucun watermark : skip (le premier run doit être un full sync manuel).
cron.schedule('30 6 * * *', async () => {
  console.log('[Cron] Triggering incremental sales sync (7d rolling)...');
  try {
    if (stockDb.countRunningSync('shopify_sales') > 0) {
      console.log('[Cron] Sales sync skipped — already running.');
      return;
    }
    const wm = stockDb.getSyncWatermark('shopify_sales');
    if (!wm || !wm.last_incremental_at) {
      console.log('[Cron] Incremental sales skipped — no watermark yet. Run a full sync first via /api/stock/sync-shopify?type=sales&mode=full&fromYM=YYYY-MM&toYM=YYYY-MM');
      return;
    }
    const stats = await stockSync.syncShopifyMonthlySales({ mode: 'incremental' });
    console.log(`[Cron] Incremental sales done: ${stats.ordersKept} orders · ${stats.previsionsRecompute.previsionsUpserted} previsions recomputed · ${stats.exclusionStats.excluded} orders excluded (${stats.exclusionStats.auto_tag} auto-tag).`);
  } catch (err) {
    console.error('[Cron] Incremental sales sync failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// Sync sales FULL hebdo dimanche 4h00 Paris (24 mois).
// Rafraîchit tout l'historique — catch refunds hors fenêtre 7j et sécurise
// la cohérence des ventes historiques. Job plus long (quelques min).
cron.schedule('0 4 * * 0', async () => {
  console.log('[Cron] Triggering full sales sync (24 months)...');
  try {
    if (stockDb.countRunningSync('shopify_sales') > 0) {
      console.log('[Cron] Full sales sync skipped — already running.');
      return;
    }
    const now = new Date();
    const from = new Date(now.getFullYear() - 2, now.getMonth() + 1, 1);
    const fromYM = `${from.getFullYear()}-${String(from.getMonth() + 1).padStart(2, '0')}`;
    const toYM = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;
    const stats = await stockSync.syncShopifyMonthlySales({ mode: 'full', fromYearMonth: fromYM, toYearMonth: toYM });
    console.log(`[Cron] Full sales done: ${fromYM}→${toYM} · ${stats.ordersKept} orders · ${stats.previsionsRecompute.previsionsUpserted} previsions · ${stats.exclusionStats.excluded} excluded.`);
  } catch (err) {
    console.error('[Cron] Full sales sync failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

cron.schedule('0 8 * * 1-6', async () => {
  console.log('[Cron] Triggering stock daily alerts...');
  try {
    const result = await stockNotifications.runDailyAlerts({ dryRun: false });
    if (result.sent) {
      console.log(`[Cron] Stock daily alerts email sent (${result.diffsCount} aggravations).`);
    } else {
      console.log(`[Cron] Stock daily alerts: ${result.reason || 'skipped'}`);
    }
  } catch (err) {
    console.error('[Cron] Stock daily alerts failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// Cache B2B/SAV Shopify : trimestre en cours préchauffé au démarrage puis toutes les 15 min (le cockpit ne télécharge plus rien).
function warmSourceOrders() {
  if (!process.env.SHOPIFY_STORE_URL || !process.env.SHOPIFY_ACCESS_TOKEN) return;
  const t = parisToday(); const [y, m] = t.split('-').map(Number);
  const qStart = `${y}-${String(Math.floor((m - 1) / 3) * 3 + 1).padStart(2, '0')}-01`;
  const from = qStart < `${t.slice(0, 7)}-01` ? qStart : formatDate(new Date(new Date(qStart + 'T12:00:00').getTime() - 31 * 86400000)); // début de trimestre : inclut le mois précédent
  refreshSourceOrders(from, t).catch(e => console.error('[ShopifyCache] préchauffage:', e.message));
}
setTimeout(warmSourceOrders, 20 * 1000);
cron.schedule('*/15 * * * *', warmSourceOrders, { timezone: 'Europe/Paris' });

// Sorties B2B : synchro des drafts Shopify B2B ouverts toutes les 2 h (le moteur lit les commandes distributeur).
cron.schedule('25 */2 * * *', async () => {
  try {
    const r = await stockB2bDrafts.sync();
    console.log(`[Cron] Drafts B2B Shopify : ${r.ok ? `${r.b2b} B2B / ${r.fetched} ouverts — +${r.created} ~${r.updated} livrées ${r.livrees} annulées ${r.annulees}` : r.reason}`);
  } catch (err) { console.error('[Cron] Drafts B2B Shopify:', err.message); }
}, { timezone: 'Europe/Paris' });

// Digest des points bloquants sur les commandes fournisseurs (seulement s'il y en a).
cron.schedule('45 7 * * 1-6', async () => {
  try {
    const r = await stockMails.digest({ dryRun: false, publicUrl: PUBLIC_URL });
    console.log(`[Cron] Digest commandes fournisseurs : ${r.sent ? `envoyé (${r.count} point(s))` : r.reason}`);
  } catch (err) { console.error('[Cron] Digest commandes fournisseurs:', err.message); }
}, { timezone: 'Europe/Paris' });

cron.schedule('30 7 * * 1', async () => {
  console.log('[Cron] Triggering stock weekly recap...');
  try {
    const result = await stockNotifications.runWeeklyRecap({ dryRun: false });
    if (result.sent) {
      console.log(`[Cron] Stock weekly recap sent (${result.actionableCount} actionable SKUs).`);
    } else {
      console.log(`[Cron] Stock weekly recap: ${result.reason || 'skipped'}`);
    }
  } catch (err) {
    console.error('[Cron] Stock weekly recap failed:', err.message);
  }
}, { timezone: 'Europe/Paris' });

// ============================================================
// PIPEDRIVE — B2B Reporting
// ============================================================

function isPipedriveConfigured() {
  return !!process.env.PIPEDRIVE_API_TOKEN;
}

function pipedriveBase() {
  const domain = process.env.PIPEDRIVE_DOMAIN || 'api';
  return domain.includes('.') ? `https://${domain}` : `https://${domain}.pipedrive.com`;
}

// Use v1 API — returns org_name, person_name directly (no extra calls needed)
async function fetchPipedriveDealsV1(status, start) {
  const token = process.env.PIPEDRIVE_API_TOKEN;
  const base = pipedriveBase();
  const params = new URLSearchParams({ status, limit: '500', start: String(start), api_token: token });
  const url = `${base}/api/v1/deals?${params}`;
  const res = await fetch(url);
  if (!res.ok) {
    const txt = await res.text();
    throw new Error(`Pipedrive v1 deals ${res.status}: ${txt}`);
  }
  return res.json();
}

async function fetchAllWonDeals() {
  const deals = [];
  let start = 0;
  let more = true;
  while (more) {
    const resp = await fetchPipedriveDealsV1('won', start);
    if (resp.data) deals.push(...resp.data);
    more = resp.additional_data?.pagination?.more_items_in_collection || false;
    start += 500;
  }
  return deals;
}

// Cached wrapper: SQLite-backed with TTL 1h. Bouton refresh manuel dans l'UI
// (POST /api/cache/purge-pipedrive-deals) force un rafraîchissement immédiat.
const PIPEDRIVE_DEALS_TTL = 60 * 60 * 1000;

async function fetchAllWonDealsCached() {
  const cached = cache.getPipedriveDeals(PIPEDRIVE_DEALS_TTL);
  if (cached) {
    console.log(`[Pipedrive] Cache HIT: ${cached.length} won deals (TTL 1h)`);
    return cached;
  }
  const deals = await fetchAllWonDeals();
  cache.setPipedriveDeals(deals);
  console.log(`[Pipedrive] Cache MISS: fetched + stored ${deals.length} won deals`);
  return deals;
}

// Pipedrive deal fields — backed by cache.js (SQLite, 24h TTL)
const PIPEDRIVE_FIELDS_TTL = 24 * 60 * 60 * 1000;

async function fetchPipedriveDealFields() {
  const cached = cache.getPipedriveFields(PIPEDRIVE_FIELDS_TTL);
  if (cached) return cached;

  const token = process.env.PIPEDRIVE_API_TOKEN;
  const base = pipedriveBase();
  const fields = [];
  let start = 0;
  let more = true;
  while (more) {
    const url = `${base}/api/v1/dealFields?start=${start}&limit=500&api_token=${token}`;
    const res = await fetch(url);
    if (!res.ok) break;
    const data = await res.json();
    if (data.data) fields.push(...data.data);
    more = data.additional_data?.pagination?.more_items_in_collection || false;
    start += 500;
  }
  cache.setPipedriveFields(fields);
  console.log(`[Pipedrive] Cached ${fields.length} deal fields`);
  return fields;
}

// Find a custom field by name, return { key, options: { id → label } }
async function findPipedriveField(fieldName) {
  const fields = await fetchPipedriveDealFields();
  const field = fields.find(f => f.name && f.name.toLowerCase() === fieldName.toLowerCase());
  if (!field) return null;
  const optionMap = {};
  if (field.options) {
    for (const opt of field.options) {
      optionMap[String(opt.id)] = opt.label;
    }
  }
  return { key: field.key, options: optionMap };
}

// B2B Objectives
const B2B_EXCLUDED_CLIENTS = ['VETO SANTE'];
const B2B_OBJECTIVES = {
  monthly: {
    '2026-04': 296000,
    '2026-05': 55000,
    '2026-06': 30000,
    '2026-07': 70000,
    '2026-08': 10000,
    '2026-09': 10000,
    '2026-10': 10000,
    '2026-11': 10000,
    '2026-12': 10000,
  },
  quarterly: {
    '2026-Q2': 381000,
    '2026-Q3': 90000, // 70k + 10k + 10k
    '2026-Q4': 30000, // 10k + 10k + 10k
  },
  annual: {
    '2026': 626000,
  },
  avgOrdersPerClientYear: 3,
};

app.get('/api/pipedrive/b2b-report', async (req, res) => {
  if (!isPipedriveConfigured()) {
    return res.json({ error: 'Pipedrive not configured' });
  }
  try {
    const { start, end } = req.query;
    const sourceFilter = (req.query.source || '').trim(); // optional
    if (!start || !end) return res.json({ error: 'start and end required' });

    console.log(`[Pipedrive] Fetching B2B report ${start} → ${end}${sourceFilter ? ` [source=${sourceFilter}]` : ''}`);

    const allDeals = await fetchAllWonDealsCached();
    console.log(`[Pipedrive] Total won deals fetched: ${allDeals.length}`);

    // Log date range of all deals for debugging
    if (allDeals.length > 0) {
      const wonDates = allDeals.map(d => d.won_time).filter(Boolean).sort();
      console.log(`[Pipedrive] Won dates range: ${wonDates[0]} → ${wonDates[wonDates.length - 1]}`);
    }

    // Filter by won_time within date range + exclude specific clients
    const startDate = new Date(start + 'T00:00:00Z');
    const endDate = new Date(end + 'T23:59:59Z');
    const filtered = allDeals.filter(d => {
      const wt = d.won_time ? new Date(d.won_time) : null;
      if (!wt || wt < startDate || wt > endDate) return false;
      const name = d.org_id?.name || d.org_name || '';
      return !B2B_EXCLUDED_CLIENTS.some(ex => name.toUpperCase().includes(ex.toUpperCase()));
    });

    console.log(`[Pipedrive] Deals in range ${start} → ${end}: ${filtered.length} (excl. ${B2B_EXCLUDED_CLIENTS.join(', ')})`);

    // v1 helper: org_id / person_id are objects in v1, extract .value for IDs
    const getOrgId = d => d.org_id?.value || d.org_id || null;
    const getPersonId = d => d.person_id?.value || d.person_id || null;
    const getClientKey = d => getOrgId(d) || getPersonId(d) || 'unknown';
    const getClientName = d => d.org_id?.name || d.org_name || d.person_id?.name || d.person_name || `Client #${getClientKey(d)}`;

    // Origin labels (Pipedrive internal values → display names)
    const ORIGIN_LABELS = {
      ManuallyCreated: 'Création manuelle',
      Import: 'Import',
      API: 'API',
      Leadbooster: 'Leadbooster',
      WebForms: 'Formulaire web',
      Messaging: 'Messagerie',
      LeadIn: 'Lead entrant',
      Prospector: 'Prospector',
      Marketplace: 'Marketplace',
      CallLog: 'Appel',
      EmailSync: 'Email',
      Dealbot: 'Dealbot',
    };

    // Resolve "Canal d'Origine" custom field once, then annotate every deal
    // with its computed source label. Used both for filtering and breakdowns.
    const canalField = await findPipedriveField("Canal d'Origine");
    const sourceOf = (d) => {
      if (canalField) {
        const raw = d[canalField.key];
        if (raw != null && raw !== '') {
          return canalField.options[String(raw)] || String(raw);
        }
        return 'Non défini';
      }
      const rawOrigin = d.origin || 'Non défini';
      return ORIGIN_LABELS[rawOrigin] || rawOrigin;
    };

    // sourcesAvailable : liste TOUTES les sources présentes dans la période
    // (avant filter). Sert à peupler le dropdown côté UI même quand un filter
    // est actif — sinon l'utilisateur ne pourrait plus changer de source.
    const sourcesAvailable = Array.from(new Set(filtered.map(sourceOf))).sort();

    // Vue restreinte si un filter source est appliqué. Sinon = filtered.
    const viewDeals = sourceFilter
      ? filtered.filter(d => sourceOf(d) === sourceFilter)
      : filtered;

    // CA total (sur la vue filtrée)
    const ca = viewDeals.reduce((s, d) => s + (d.value || 0), 0);

    // Unique clients (sur la vue filtrée)
    const clientSet = new Set(viewDeals.map(d => getClientKey(d)).filter(v => v !== 'unknown'));
    const nbClients = clientSet.size;

    // Panier moyen (sur la vue filtrée)
    const panierMoyen = viewDeals.length > 0 ? ca / viewDeals.length : 0;

    // Revenue by source — TOUJOURS calculé sur `filtered` (pas viewDeals) pour
    // conserver l'affichage complet du pie chart même quand un filter est actif.
    const bySource = {};
    const sourcesDetail = {}; // { src: [ { id, title, value, wonTime, orgId, orgName, personId, personName } ] }
    for (const d of filtered) {
      const src = sourceOf(d);
      bySource[src] = (bySource[src] || 0) + (d.value || 0);
      if (!sourcesDetail[src]) sourcesDetail[src] = [];
      sourcesDetail[src].push({
        id: d.id,
        title: d.title || '',
        value: d.value || 0,
        wonTime: d.won_time || null,
        orgId: getOrgId(d),
        orgName: d.org_id?.name || d.org_name || null,
        personId: getPersonId(d),
        personName: d.person_id?.name || d.person_name || null,
      });
    }
    // Tri des deals par valeur desc à l'intérieur de chaque source
    for (const src of Object.keys(sourcesDetail)) {
      sourcesDetail[src].sort((a, b) => (b.value || 0) - (a.value || 0));
    }

    // Top 5 clients — sur la vue filtrée (respecte le filter source)
    const clientDeals = {};
    for (const d of viewDeals) {
      const key = getClientKey(d);
      if (!clientDeals[key]) {
        clientDeals[key] = {
          key,
          name: getClientName(d),
          orgId: getOrgId(d),
          personId: getPersonId(d),
          total: 0,
          count: 0,
        };
      }
      clientDeals[key].total += (d.value || 0);
      clientDeals[key].count++;
    }
    const top5 = Object.values(clientDeals)
      .sort((a, b) => b.total - a.total)
      .slice(0, 5)
      .map(c => ({
        name: c.name,
        orgId: c.orgId,
        personId: c.personId,
        ca: c.total,
        commandes: c.count,
        panierMoyen: c.count > 0 ? c.total / c.count : 0,
      }));

    // Source breakdown for pie chart (toutes sources, indépendant du filter)
    const sources = Object.entries(bySource)
      .map(([name, value]) => ({ name, value }))
      .sort((a, b) => b.value - a.value);

    // Objectives — always computed from "now", independent of selected period
    const isExcluded = d => {
      const name = d.org_id?.name || d.org_name || '';
      return B2B_EXCLUDED_CLIENTS.some(ex => name.toUpperCase().includes(ex.toUpperCase()));
    };
    const now = new Date();
    const currentYear = now.getUTCFullYear();
    const currentMonth = now.getUTCMonth(); // 0-indexed
    const currentQ = Math.floor(currentMonth / 3) + 1;

    // Helper: sum CA from won deals (excl. excluded clients) in a date range
    const sumCA = (from, to) => allDeals.filter(d => {
      const wt = d.won_time ? new Date(d.won_time) : null;
      return wt && wt >= from && wt <= to && !isExcluded(d);
    }).reduce((s, d) => s + (d.value || 0), 0);

    const objectives = {};

    // Monthly objective (current month)
    const monthKey = `${currentYear}-${String(currentMonth + 1).padStart(2, '0')}`;
    if (B2B_OBJECTIVES.monthly[monthKey]) {
      const mtdFrom = new Date(`${currentYear}-${String(currentMonth + 1).padStart(2, '0')}-01T00:00:00Z`);
      const mtdTo = now;
      objectives.monthly = { label: monthKey, target: B2B_OBJECTIVES.monthly[monthKey], ca: sumCA(mtdFrom, mtdTo) };
    }

    // Quarterly objective (current quarter)
    const qKey = `${currentYear}-Q${currentQ}`;
    if (B2B_OBJECTIVES.quarterly[qKey]) {
      const qStartMonth = (currentQ - 1) * 3;
      const qtdFrom = new Date(`${currentYear}-${String(qStartMonth + 1).padStart(2, '0')}-01T00:00:00Z`);
      objectives.quarterly = { label: qKey, target: B2B_OBJECTIVES.quarterly[qKey], ca: sumCA(qtdFrom, now) };
    }

    // Annual objective
    const yKey = String(currentYear);
    if (B2B_OBJECTIVES.annual[yKey]) {
      const ytdFrom = new Date(`${currentYear}-01-01T00:00:00Z`);
      objectives.annual = { label: yKey, target: B2B_OBJECTIVES.annual[yKey], ca: sumCA(ytdFrom, now) };
    }

    // Avg orders per client (YTD scope)
    const ytdStart = new Date(`${currentYear}-01-01T00:00:00Z`);
    const ytdDeals = allDeals.filter(d => {
      const wt = d.won_time ? new Date(d.won_time) : null;
      return wt && wt >= ytdStart && wt <= now && !isExcluded(d);
    });
    const ytdClientDeals = {};
    for (const d of ytdDeals) {
      const key = (d.org_id?.value || d.org_id) || (d.person_id?.value || d.person_id) || 'unknown';
      ytdClientDeals[key] = (ytdClientDeals[key] || 0) + 1;
    }
    const ytdClientCount = Object.keys(ytdClientDeals).filter(k => k !== 'unknown').length;
    const avgOrdersPerClient = ytdClientCount > 0 ? ytdDeals.length / ytdClientCount : 0;

    objectives.avgOrders = {
      current: avgOrdersPerClient,
      target: B2B_OBJECTIVES.avgOrdersPerClientYear,
    };

    res.json({
      ca,
      nbClients,
      nbDeals: viewDeals.length,
      panierMoyen,
      sources,          // pie chart data — toutes les sources de la période
      sourcesDetail,    // { srcName: [ {id, title, value, wonTime, orgId, orgName, personId, personName} ] }
      sourcesAvailable, // liste triée pour le dropdown filter
      top5,             // avec orgId + personId pour permettre les liens Pipedrive
      totalWonDeals: allDeals.length,
      objectives,
      pipedriveBase: pipedriveBase(),
      filterApplied: sourceFilter || null,
    });
  } catch (err) {
    console.error('[Pipedrive] B2B report error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// LINKEDIN — Knowledge Base + AI Post Generation
// ============================================================

const LINKEDIN_KB_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const LINKEDIN_KB_PATH = path.join(LINKEDIN_KB_DIR, 'linkedin-posts.json');
const linkedinUpload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 5 * 1024 * 1024 } });

function loadLinkedinPosts() {
  try {
    if (fs.existsSync(LINKEDIN_KB_PATH)) {
      return JSON.parse(fs.readFileSync(LINKEDIN_KB_PATH, 'utf-8'));
    }
  } catch (e) { console.error('[LinkedIn] Error loading KB:', e.message); }
  return [];
}

function saveLinkedinPosts(posts) {
  if (!fs.existsSync(LINKEDIN_KB_DIR)) fs.mkdirSync(LINKEDIN_KB_DIR, { recursive: true });
  fs.writeFileSync(LINKEDIN_KB_PATH, JSON.stringify(posts, null, 2));
}

// CRUD — knowledge base
app.get('/api/linkedin/posts', (req, res) => {
  res.json(loadLinkedinPosts());
});

app.post('/api/linkedin/posts', express.json(), (req, res) => {
  const { content, date } = req.body;
  if (!content || !content.trim()) return res.status(400).json({ error: 'content required' });
  const posts = loadLinkedinPosts();
  const post = { id: Date.now().toString(), content: content.trim(), date: date || new Date().toISOString().split('T')[0], addedAt: new Date().toISOString() };
  posts.push(post);
  saveLinkedinPosts(posts);
  res.json(post);
});

app.delete('/api/linkedin/posts/:id', (req, res) => {
  let posts = loadLinkedinPosts();
  posts = posts.filter(p => p.id !== req.params.id);
  saveLinkedinPosts(posts);
  res.json({ ok: true });
});

// LinkedIn OAuth + Import
const LINKEDIN_TOKEN_PATH = path.join(__dirname, 'linkedin-token.json');

function getLinkedinToken() {
  try {
    if (fs.existsSync(LINKEDIN_TOKEN_PATH)) {
      return JSON.parse(fs.readFileSync(LINKEDIN_TOKEN_PATH, 'utf-8'));
    }
  } catch (e) {}
  return null;
}

function saveLinkedinToken(data) {
  fs.writeFileSync(LINKEDIN_TOKEN_PATH, JSON.stringify(data, null, 2));
}

function isLinkedinConfigured() {
  return !!(process.env.LINKEDIN_CLIENT_ID && process.env.LINKEDIN_CLIENT_SECRET);
}

// OAuth step 1: redirect to LinkedIn
app.get('/api/linkedin/auth', (req, res) => {
  if (!isLinkedinConfigured()) return res.status(500).json({ error: 'LINKEDIN_CLIENT_ID and LINKEDIN_CLIENT_SECRET not configured' });

  const redirectUri = `${req.protocol}://${req.get('host')}/api/linkedin/auth/callback`;
  const state = Math.random().toString(36).substring(2);
  const scopes = process.env.LINKEDIN_SCOPES || 'w_member_social';

  const url = `https://www.linkedin.com/oauth/v2/authorization?` +
    `response_type=code&client_id=${process.env.LINKEDIN_CLIENT_ID}` +
    `&redirect_uri=${encodeURIComponent(redirectUri)}` +
    `&state=${state}&scope=${encodeURIComponent(scopes)}`;

  res.redirect(url);
});

// OAuth step 2: callback
app.get('/api/linkedin/auth/callback', async (req, res) => {
  const { code, error } = req.query;
  if (error || !code) return res.send(`<h2>Erreur LinkedIn</h2><p>${error || 'Code manquant'}</p><a href="/">Retour</a>`);

  const redirectUri = `${req.protocol}://${req.get('host')}/api/linkedin/auth/callback`;

  try {
    // Exchange code for access token
    const tokenRes = await fetch('https://www.linkedin.com/oauth/v2/accessToken', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'authorization_code',
        code,
        client_id: process.env.LINKEDIN_CLIENT_ID,
        client_secret: process.env.LINKEDIN_CLIENT_SECRET,
        redirect_uri: redirectUri,
      }).toString(),
    });
    const tokenData = await tokenRes.json();
    if (!tokenData.access_token) throw new Error(JSON.stringify(tokenData));

    // Get member profile via /v2/me (works with w_member_social scope)
    const profileRes = await fetch('https://api.linkedin.com/v2/me', {
      headers: { Authorization: `Bearer ${tokenData.access_token}` },
    });
    const profile = await profileRes.json();
    const memberName = [profile.localizedFirstName, profile.localizedLastName].filter(Boolean).join(' ') || 'Utilisateur';
    const memberId = profile.id;

    saveLinkedinToken({
      accessToken: tokenData.access_token,
      expiresIn: tokenData.expires_in,
      savedAt: new Date().toISOString(),
      memberId,
      name: memberName,
    });

    console.log(`[LinkedIn] OAuth success for ${memberName} (${memberId})`);
    res.send(`<html><body style="font-family:sans-serif;text-align:center;padding:60px;">
      <h2>LinkedIn connecté !</h2>
      <p>Bienvenue ${memberName}. Vous pouvez maintenant importer vos posts.</p>
      <a href="/" style="color:#1a1a1a;font-weight:bold;">Retour au dashboard</a>
    </body></html>`);
  } catch (err) {
    console.error('[LinkedIn] OAuth error:', err);
    res.status(500).send(`<h2>Erreur OAuth</h2><pre>${err.message}</pre><a href="/">Retour</a>`);
  }
});

// Status — is LinkedIn connected?
app.get('/api/linkedin/auth/status', (req, res) => {
  const token = getLinkedinToken();
  if (!token) return res.json({ connected: false, configured: isLinkedinConfigured() });
  res.json({ connected: true, name: token.name, memberId: token.memberId });
});

// Import posts from LinkedIn data export (CSV file upload)
app.post('/api/linkedin/import-file', linkedinUpload.single('file'), async (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'Fichier requis' });

  try {
    const content = req.file.buffer.toString('utf-8');
    const existingPosts = loadLinkedinPosts();
    const existingContents = new Set(existingPosts.map(p => p.content.substring(0, 100)));
    let imported = 0;

    // Try to parse as CSV (LinkedIn export format)
    const firstLine = content.split('\n')[0]?.toLowerCase() || '';

    if (firstLine.includes('shareco') || firstLine.includes('date') || firstLine.includes('commentary') || firstLine.includes('media') || req.file.originalname.endsWith('.csv')) {
      // Full CSV parsing with multiline field support
      const rows = parseCSV(content);
      if (rows.length < 2) {
        return res.status(400).json({ error: 'Fichier CSV vide ou invalide' });
      }

      const cols = rows[0];
      // Support various LinkedIn export formats: Shares.csv, Rich_Media.csv, etc.
      const textIdx = cols.findIndex(c => /share.*comment|commentary|content|texte|post|media\s*description|description/i.test(c));
      const dateIdx = cols.findIndex(c => /date|created|time/i.test(c));

      if (textIdx === -1) {
        return res.status(400).json({ error: `Colonnes trouvées: ${cols.join(', ')}. Impossible de trouver la colonne de contenu des posts.` });
      }

      for (let i = 1; i < rows.length; i++) {
        const row = rows[i];
        const text = row[textIdx]?.trim();
        if (!text || text.length < 10 || text === '-') continue;
        if (existingContents.has(text.substring(0, 100))) continue;

        existingPosts.push({
          id: Date.now().toString() + '_' + imported,
          content: text,
          date: row[dateIdx]?.trim() || '',
          addedAt: new Date().toISOString(),
          source: 'file-import',
        });
        existingContents.add(text.substring(0, 100));
        imported++;
      }
    } else {
      // Plain text — split by double newlines (each block = one post)
      const blocks = content.split(/\n\s*\n\s*\n/).map(b => b.trim()).filter(b => b.length > 10);
      for (const block of blocks) {
        if (existingContents.has(block.substring(0, 100))) continue;
        existingPosts.push({
          id: Date.now().toString() + '_' + imported,
          content: block,
          date: '',
          addedAt: new Date().toISOString(),
          source: 'file-import',
        });
        existingContents.add(block.substring(0, 100));
        imported++;
      }
    }

    saveLinkedinPosts(existingPosts);
    console.log(`[LinkedIn] File import: ${imported} posts imported (${existingPosts.length} total)`);
    res.json({ imported, total: existingPosts.length });
  } catch (err) {
    console.error('[LinkedIn] File import error:', err);
    res.status(500).json({ error: err.message });
  }
});

// Full CSV parser that handles multiline quoted fields
function parseCSV(content) {
  const rows = [];
  let current = '';
  let inQuotes = false;
  const row = [];

  for (let i = 0; i < content.length; i++) {
    const ch = content[i];
    if (ch === '"') {
      if (inQuotes && content[i + 1] === '"') { current += '"'; i++; }
      else inQuotes = !inQuotes;
    } else if (ch === ',' && !inQuotes) {
      row.push(current);
      current = '';
    } else if ((ch === '\n' || ch === '\r') && !inQuotes) {
      if (ch === '\r' && content[i + 1] === '\n') i++; // skip \r\n
      row.push(current);
      current = '';
      if (row.some(c => c.trim())) rows.push([...row]);
      row.length = 0;
    } else {
      current += ch;
    }
  }
  row.push(current);
  if (row.some(c => c.trim())) rows.push(row);
  return rows;
}

// Simple CSV line parser (handles quoted fields, single line)
function parseCSVLine(line) {
  const result = [];
  let current = '';
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (ch === '"') {
      if (inQuotes && line[i + 1] === '"') { current += '"'; i++; }
      else inQuotes = !inQuotes;
    } else if (ch === ',' && !inQuotes) {
      result.push(current);
      current = '';
    } else {
      current += ch;
    }
  }
  result.push(current);
  return result;
}

// Import posts from LinkedIn API (requires r_member_social — Community Management API)
app.post('/api/linkedin/import', async (req, res) => {
  const tokenData = getLinkedinToken();
  if (!tokenData) return res.status(401).json({ error: 'LinkedIn non connecté' });

  const { accessToken, memberId } = tokenData;
  const urn = `urn:li:person:${memberId}`;

  try {
    console.log(`[LinkedIn] Importing posts for ${urn}...`);
    const allPosts = [];
    let start = 0;
    const count = 50;
    let hasMore = true;

    // Try v2 ugcPosts endpoint (works with w_member_social)
    while (hasMore) {
      const url = `https://api.linkedin.com/v2/ugcPosts?q=authors&authors=List(${encodeURIComponent(urn)})&count=${count}&start=${start}`;
      console.log(`[LinkedIn] Fetching ugcPosts start=${start}...`);
      const r = await fetch(url, {
        headers: {
          Authorization: `Bearer ${accessToken}`,
          'X-Restli-Protocol-Version': '2.0.0',
        },
      });

      if (!r.ok) {
        const errText = await r.text();
        console.error(`[LinkedIn] ugcPosts API ${r.status}:`, errText);

        // If v2 fails, try REST /rest/posts as fallback
        if (r.status === 403 || r.status === 401) {
          console.log('[LinkedIn] ugcPosts failed, trying /rest/posts...');
          const r2 = await fetch(`https://api.linkedin.com/rest/posts?author=${encodeURIComponent(urn)}&q=author&count=${count}&start=0`, {
            headers: {
              Authorization: `Bearer ${accessToken}`,
              'LinkedIn-Version': '202604',
              'X-Restli-Protocol-Version': '2.0.0',
            },
          });
          const err2 = await r2.text();
          console.error(`[LinkedIn] REST posts API ${r2.status}:`, err2);
          return res.status(r.status).json({
            error: `LinkedIn refuse l'accès aux posts (${r.status}). Assurez-vous que le produit "Share on LinkedIn" est bien activé et que vous avez ré-autorisé l'app après l'ajout du produit.`,
            details_ugc: errText,
            details_rest: err2,
            tip: 'Essayez de vous déconnecter et reconnecter LinkedIn pour rafraîchir les permissions.',
          });
        }
        throw new Error(`LinkedIn API ${r.status}: ${errText}`);
      }

      const data = await r.json();
      const posts = data.elements || [];
      allPosts.push(...posts);
      hasMore = posts.length === count;
      start += count;
    }

    console.log(`[LinkedIn] Fetched ${allPosts.length} ugcPosts total`);

    // Parse posts — extract text content
    const existingPosts = loadLinkedinPosts();
    const existingIds = new Set(existingPosts.map(p => p.linkedinId));
    let imported = 0;

    for (const post of allPosts) {
      // Skip if already imported
      const postId = post.id || post.urn;
      if (existingIds.has(postId)) continue;

      // Extract text — ugcPosts use specificContent.com.linkedin.ugc.ShareContent
      let text = '';
      if (post.specificContent) {
        const share = post.specificContent['com.linkedin.ugc.ShareContent'];
        text = share?.shareCommentary?.text || '';
      } else if (post.commentary) {
        text = post.commentary;
      }
      if (!text.trim()) continue;

      // ugcPosts use created.time (epoch ms), REST posts use createdAt
      const ts = post.created?.time || post.createdAt;
      const createdAt = ts ? new Date(ts).toISOString().split('T')[0] : '';

      existingPosts.push({
        id: Date.now().toString() + '_' + imported,
        linkedinId: postId,
        content: text.trim(),
        date: createdAt,
        addedAt: new Date().toISOString(),
        source: 'linkedin-import',
      });
      imported++;
    }

    saveLinkedinPosts(existingPosts);
    console.log(`[LinkedIn] Imported ${imported} new posts (${existingPosts.length} total in KB)`);

    res.json({ imported, total: existingPosts.length, fetched: allPosts.length });
  } catch (err) {
    console.error('[LinkedIn] Import error:', err);
    res.status(500).json({ error: err.message });
  }
});

// Generate 3 post ideas
app.get('/api/linkedin/ideas', async (req, res) => {
  const apiKey = process.env.ANTHROPIC_API_KEY;
  if (!apiKey) return res.status(500).json({ error: 'ANTHROPIC_API_KEY not configured' });

  const posts = loadLinkedinPosts();
  if (posts.length === 0) return res.json({ ideas: [], error: 'no_posts', message: 'Ajoutez des posts à la base de connaissances pour générer des idées.' });

  const Anthropic = require('@anthropic-ai/sdk').default;
  const anthropic = new Anthropic({ apiKey });

  const postsSample = posts.slice(-20).map((p, i) => `--- Post ${i + 1} (${p.date}) ---\n${p.content}`).join('\n\n');

  try {
    const response = await anthropic.messages.create({
      model: 'claude-sonnet-4-6',
      max_tokens: 1000,
      messages: [{ role: 'user', content: `Tu es un expert LinkedIn et ghostwriter. Tu analyses les posts LinkedIn suivants écrits par Mathieu, CEO de French Bandit (marque premium d'accessoires pour chiens et chats).

Voici ses posts précédents :
${postsSample}

Génère exactement 3 idées de posts LinkedIn que Mathieu devrait publier prochainement. Chaque idée doit :
- Être cohérente avec son style, sa tonalité et ses thématiques habituelles
- Être formulée en 2 phrases max (un titre accrocheur + une phrase qui décrit l'angle)
- Être variée (pas toutes sur le même thème)
- Tenir compte de l'actualité business / entrepreneuriat / e-commerce

Réponds UNIQUEMENT en JSON valide, sans markdown :
[{"title":"...","description":"..."},{"title":"...","description":"..."},{"title":"...","description":"..."}]` }],
    });

    const text = response.content[0].text.trim();
    const jsonStr = text.replace(/^```json\s*/i, '').replace(/\s*```$/, '');
    const ideas = JSON.parse(jsonStr);
    res.json({ ideas });
  } catch (err) {
    console.error('[LinkedIn] Ideas error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Generate a full post
app.post('/api/linkedin/generate', linkedinUpload.array('files', 5), async (req, res) => {
  const apiKey = process.env.ANTHROPIC_API_KEY;
  if (!apiKey) return res.status(500).json({ error: 'ANTHROPIC_API_KEY not configured' });

  const { idea, context, urls } = req.body;
  if (!idea && !context) return res.status(400).json({ error: 'idea or context required' });

  const Anthropic = require('@anthropic-ai/sdk').default;
  const anthropic = new Anthropic({ apiKey });

  const posts = loadLinkedinPosts();
  const postsSample = posts.slice(-15).map((p, i) => `--- Post ${i + 1} ---\n${p.content}`).join('\n\n');

  // Build context from files
  let filesContext = '';
  if (req.files && req.files.length > 0) {
    for (const file of req.files) {
      const text = file.buffer.toString('utf-8');
      filesContext += `\n--- Fichier: ${file.originalname} ---\n${text.substring(0, 3000)}\n`;
    }
  }

  // Build context from URLs
  let urlsContext = '';
  if (urls) {
    const urlList = typeof urls === 'string' ? urls.split(',').map(u => u.trim()).filter(Boolean) : [];
    for (const url of urlList.slice(0, 3)) {
      try {
        const r = await fetch(url, { timeout: 10000, headers: { 'User-Agent': 'Mozilla/5.0' } });
        if (r.ok) {
          const html = await r.text();
          // Extract text content roughly
          const textContent = html.replace(/<script[\s\S]*?<\/script>/gi, '').replace(/<style[\s\S]*?<\/style>/gi, '').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().substring(0, 3000);
          urlsContext += `\n--- URL: ${url} ---\n${textContent}\n`;
        }
      } catch (e) { urlsContext += `\n--- URL: ${url} — erreur de chargement ---\n`; }
    }
  }

  const prompt = `Tu es un ghostwriter LinkedIn expert. Tu écris un post LinkedIn pour Mathieu, CEO de French Bandit (marque premium d'accessoires pour chiens et chats, vendue en DTC et B2B).

STYLE À REPRODUIRE — voici ses posts précédents :
${postsSample || '(aucun post de référence)'}

CONSIGNES :
- Reproduis fidèlement le style, la tonalité, la structure et le rythme de ses posts
- Format LinkedIn : phrases courtes, retours à la ligne fréquents, emojis si Mathieu en utilise habituellement
- Hook puissant en première ligne
- Storytelling authentique
- Call-to-action ou question ouverte en fin de post
- Longueur : 800-1500 caractères (format LinkedIn optimal)
- Ne mets PAS de hashtags sauf si Mathieu en utilise habituellement

SUJET DU POST :
${idea ? `Idée : ${idea}` : ''}
${context ? `Contexte / brief : ${context}` : ''}
${urlsContext ? `\nContenu des URLs fournies :${urlsContext}` : ''}
${filesContext ? `\nContenu des fichiers fournis :${filesContext}` : ''}

Écris UNIQUEMENT le post LinkedIn, prêt à copier-coller. Pas d'explication, pas de commentaire.`;

  try {
    const response = await anthropic.messages.create({
      model: 'claude-sonnet-4-6',
      max_tokens: 2000,
      messages: [{ role: 'user', content: prompt }],
    });

    const post = response.content[0].text.trim();
    res.json({ post });
  } catch (err) {
    console.error('[LinkedIn] Generate error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/linkedin/refine', async (req, res) => {
  const apiKey = process.env.ANTHROPIC_API_KEY;
  if (!apiKey) return res.status(500).json({ error: 'ANTHROPIC_API_KEY not configured' });

  const { post, feedback } = req.body;
  if (!post || !feedback) return res.status(400).json({ error: 'post and feedback required' });

  const Anthropic = require('@anthropic-ai/sdk').default;
  const anthropic = new Anthropic({ apiKey });

  const posts = loadLinkedinPosts();
  const postsSample = posts.slice(-10).map((p, i) => `--- Post ${i + 1} ---\n${p.content}`).join('\n\n');

  try {
    const response = await anthropic.messages.create({
      model: 'claude-sonnet-4-6',
      max_tokens: 2000,
      messages: [
        { role: 'user', content: `Tu es un ghostwriter LinkedIn expert pour Mathieu, CEO de French Bandit (marque premium d'accessoires pour chiens et chats).

Voici des exemples de ses posts pour le style de référence :
${postsSample || '(aucun)'}

Voici le post actuel :
---
${post}
---

Applique cette modification demandée par Mathieu : "${feedback}"

Règles :
- Garde le même sujet et les informations clés du post original
- Applique UNIQUEMENT les modifications demandées
- Conserve le format LinkedIn (phrases courtes, retours à la ligne, emojis si présents)
- Écris UNIQUEMENT le post modifié, sans explication ni commentaire.` },
      ],
    });

    const refined = response.content[0].text.trim();
    res.json({ post: refined });
  } catch (err) {
    console.error('[LinkedIn] Refine error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// STOCK & RÉAPPRO — endpoints
// All routes are admin-only (share tokens have no business here).
// ============================================================

function requireAdmin(req, res) {
  if (req.userRole !== 'admin') {
    res.status(403).json({ error: 'Accès admin requis' });
    return false;
  }
  return true;
}

// 10 MB is well over the 641 KB matrice + headroom for future spreadsheets.
const stockUpload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 10 * 1024 * 1024 } });

// Upload the matrice xlsx and save it to <DATA_DIR>/seed/. Overwrites any
// existing file. Does NOT run the seed — call /api/stock/seed-matrice next.
app.post('/api/stock/upload-matrice', stockUpload.single('xlsx'), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    if (!req.file) return res.status(400).json({ error: 'Fichier xlsx manquant (champ multipart: xlsx)' });
    const seedDir = path.join(DATA_DIR, 'seed');
    if (!fs.existsSync(seedDir)) fs.mkdirSync(seedDir, { recursive: true });
    // Force the canonical filename so seed-matrice picks it up by default.
    const target = path.join(seedDir, 'Matrice produits v2026-01.xlsx');
    fs.writeFileSync(target, req.file.buffer);
    res.json({
      ok: true,
      savedAt: target,
      sizeBytes: req.file.size,
      originalName: req.file.originalname,
      nextStep: 'GET /api/stock/seed-matrice?dryRun=1 pour dry-run, dryRun=0 pour appliquer',
    });
  } catch (err) {
    console.error('[Stock] upload matrice error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Stats globales
app.get('/api/stock/stats', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    res.json(stockDb.stats());
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Référentiel — liste paginée + search
app.get('/api/stock/referentiel', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const search = (req.query.search || '').toString().trim().toLowerCase();
    const limit = Math.max(1, Math.min(500, parseInt(req.query.limit || '100', 10)));
    const offset = Math.max(0, parseInt(req.query.offset || '0', 10));
    const onlyActif = req.query.actif !== '0';
    let rows = onlyActif ? stockDb.listReferentielActif() : stockDb.listReferentielAll();
    if (search) {
      rows = rows.filter(r =>
        (r.sku || '').toLowerCase().includes(search) ||
        (r.nom_court || '').toLowerCase().includes(search) ||
        (r.nom_long || '').toLowerCase().includes(search) ||
        (r.cip || '').toLowerCase().includes(search) ||
        (r.ean_13 || '').toLowerCase().includes(search)
      );
    }
    const total = rows.length;
    const items = rows.slice(offset, offset + limit);
    res.json({ total, offset, limit, items });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Référentiel — assignation en masse à un fournisseur
// Body: { skus: string[], fournisseur_id: number | null }
// Si fournisseur_id est null → désassigne le fournisseur_defaut_id pour ces SKU.
app.post('/api/stock/referentiel/assign-fournisseur', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const body = req.body || {};
    const skus = Array.isArray(body.skus) ? body.skus : null;
    if (!skus || skus.length === 0) return res.status(400).json({ error: 'skus[] requis' });
    if (skus.length > 1000) return res.status(400).json({ error: 'Trop de SKU en une seule requête (max 1000)' });
    const fournisseurId = body.fournisseur_id != null ? Number(body.fournisseur_id) : null;
    if (fournisseurId != null && !stockDb.getFournisseurById(fournisseurId)) {
      return res.status(400).json({ error: `Fournisseur ${fournisseurId} introuvable` });
    }
    let updated = 0;
    const skipped = [];
    for (const sku of skus) {
      const cleanSku = String(sku).trim();
      if (!cleanSku) continue;
      const existing = stockDb.getReferentielSku(cleanSku);
      if (!existing) { skipped.push(cleanSku); continue; }
      stockDb.updateReferentielOverrides(cleanSku, { fournisseur_defaut_id: fournisseurId });
      updated++;
    }
    res.json({ ok: true, updated, skipped, fournisseur_id: fournisseurId });
  } catch (err) {
    console.error('[Stock] assign-fournisseur error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Référentiel — détail d'un SKU (avec stock, prévisions récentes, en-cours)
// ============================================================
// SUIVI DE COMMANDE FOURNISSEUR — phases, checklist, documents, journal
// ============================================================
const suiviUpload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 20 * 1024 * 1024 } });
const suiviErr = (res, err) => res.status(/introuvable|inconnu/.test(err.message) ? 404 : 400).json({ error: err.message });

app.get('/api/stock/bdc/suivi', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json({ items: stockSuivi.listSuivi({ includeArchived: req.query.archived === '1' }), phases: stockSuivi.PHASES.map(p => ({ code: p.code, label: p.label })) }); }
  catch (err) { res.status(500).json({ error: err.message }); }
});
app.get('/api/stock/bdc/:id/suivi', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.getSuivi(Number(req.params.id))); } catch (err) { suiviErr(res, err); }
});
app.post('/api/stock/bdc/:id/valider', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    await stockSuivi.appliquerTauxBce(Number(req.params.id)); // taux du jour (sauf taux saisi à la main), figé par valider()
    res.json(stockSuivi.valider(Number(req.params.id), { force: !!(req.body && req.body.force) }));
  } catch (err) { suiviErr(res, err); }
});
// Devise de la commande (avant validation) : { devise: 'EUR'|'USD', convertir: bool }
app.put('/api/stock/bdc/:id/devise', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockSuivi.setDevise(Number(req.params.id), req.body && req.body.devise, { convertir: !!(req.body && req.body.convertir) })); } catch (err) { suiviErr(res, err); }
});
// Taux BCE du jour appliqué à la commande (remplace un taux saisi à la main ou figé : action explicite)
app.post('/api/stock/bdc/:id/taux/bce', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockSuivi.appliquerTauxBce(Number(req.params.id), { force: true })); } catch (err) { suiviErr(res, err); }
});
// Taux BCE du jour pour une devise (formulaire de nouvelle commande)
app.get('/api/stock/fx', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  const devise = stockFx.normDevise(req.query.devise || 'USD');
  if (!devise) return res.status(400).json({ error: 'devise : EUR ou USD' });
  const t = await stockFx.tauxBce(devise);
  if (!t) return res.status(502).json({ error: `taux BCE ${devise} indisponible` });
  res.json({ devise, ...t, symbole: stockFx.DEVISES[devise].symbole });
});
app.post('/api/stock/bdc/:id/archiver', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.archiver(Number(req.params.id), { force: !!(req.body && req.body.force) })); } catch (err) { suiviErr(res, err); }
});
app.post('/api/stock/bdc/:id/taches/:code', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const b = req.body || {};
  try { res.json(stockSuivi.setTache(Number(req.params.id), req.params.code, b.statut || 'done', b.note)); } catch (err) { suiviErr(res, err); }
});
app.put('/api/stock/bdc/:id/infos', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.setInfos(Number(req.params.id), req.body || {})); } catch (err) { suiviErr(res, err); }
});
app.post('/api/stock/bdc/:id/transport/grouper', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const avec = req.body && req.body.avec_bdc_id;
  if (!avec) return res.status(400).json({ error: 'avec_bdc_id requis' });
  try { res.json(stockSuivi.grouperTransport(Number(req.params.id), Number(avec))); } catch (err) { suiviErr(res, err); }
});
app.post('/api/stock/bdc/:id/transport/degrouper', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.degrouperTransport(Number(req.params.id))); } catch (err) { suiviErr(res, err); }
});
app.put('/api/stock/bdc/:id/contacts', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.setContacts(Number(req.params.id), (req.body && req.body.contacts) || [])); } catch (err) { suiviErr(res, err); }
});
// Génération du modèle packing list + invoice (XLSX) : stocké comme document du dossier, coche la tâche.
app.post('/api/stock/bdc/:id/documents/generer/pl-invoice', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockSuivi.genererPlInvoice(Number(req.params.id))); } catch (err) { suiviErr(res, err); }
});
// Lecture IA des packing lists fournisseur de la commande (cache par document ; force=1 pour relire).
app.post('/api/stock/bdc/:id/packing-list/extraire', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockSuivi.donneesPackingList(Number(req.params.id), { force: req.query.force === '1' })); } catch (err) { suiviErr(res, err); }
});
// Carton marks (template Word) : un document par SKU, une page par carton ; photo produit depuis Shopify.
app.post('/api/stock/bdc/:id/documents/generer/carton-marks', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockSuivi.genererCartonMarks(Number(req.params.id))); } catch (err) { suiviErr(res, err); }
});
// Mails depuis le dossier : aperçu pré-rempli puis envoi (SendGrid, pièces jointes = documents du dossier).
app.get('/api/stock/mails/status', (req, res) => {
  if (!requireAdmin(req, res)) return;
  res.json(stockMails.status());
});
app.get('/api/stock/bdc/:id/mails/preview', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockMails.preview(Number(req.params.id), String(req.query.template || ''))); } catch (err) { suiviErr(res, err); }
});
app.post('/api/stock/bdc/:id/mails/send', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockMails.send(Number(req.params.id), req.body || {})); }
  catch (err) { res.status(/introuvable|inconnu/.test(err.message) ? 404 : /SendGrid|destinataire|vide/.test(err.message) ? 400 : 502).json({ error: err.message }); }
});
// Purge définitive des commandes fournisseurs sauf celles à garder : GET = aperçu (keep=REF1,REF2), POST {keep:[…], confirm:true}.
app.get('/api/stock/bdc-purge', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.purger({ keep: String(req.query.keep || '').split(','), dryRun: true })); } catch (err) { res.status(400).json({ error: err.message }); }
});
app.post('/api/stock/bdc-purge', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const b = req.body || {};
  if (b.confirm !== true) return res.status(400).json({ error: 'confirm:true requis (suppression définitive)' });
  try { res.json(stockSuivi.purger({ keep: b.keep || [], dryRun: false })); } catch (err) { res.status(400).json({ error: err.message }); }
});
// Sorties B2B : drafts Shopify B2B ouverts → commandes distributeur « à livrer » (lues par le moteur)
app.get('/api/stock/b2b-drafts/status', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockB2bDrafts.status()); } catch (err) { res.status(500).json({ error: err.message }); }
});
app.post('/api/stock/b2b-drafts/sync', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockB2bDrafts.sync({ dryRun: req.query.dry === '1' })); } catch (err) { res.status(502).json({ error: err.message }); }
});
// Digest des points bloquants (dry-run par défaut ; send=1 pour envoyer)
app.post('/api/stock/suivi/digest', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(await stockMails.digest({ dryRun: req.query.send !== '1', publicUrl: PUBLIC_URL })); } catch (err) { res.status(500).json({ error: err.message }); }
});
app.post('/api/stock/bdc/:id/documents', suiviUpload.single('file'), (req, res) => {
  if (!requireAdmin(req, res)) return;
  if (!req.file) return res.status(400).json({ error: 'fichier manquant (champ "file")' });
  try { res.json(stockSuivi.addDocument(Number(req.params.id), { type: req.body.type, nom: req.file.originalname, mime: req.file.mimetype, buffer: req.file.buffer })); }
  catch (err) { suiviErr(res, err); }
});
app.get('/api/stock/bdc/:id/documents/:docId', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const d = stockSuivi.getDocumentFile(Number(req.params.id), Number(req.params.docId));
  if (!d) return res.status(404).json({ error: 'document introuvable' });
  if (d.mime) res.type(d.mime);
  res.setHeader('Content-Disposition', `${req.query.download === '1' ? 'attachment' : 'inline'}; filename="${encodeURIComponent(d.nom)}"`);
  res.sendFile(d.abspath);
});
app.delete('/api/stock/bdc/:id/documents/:docId', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { res.json(stockSuivi.deleteDocument(Number(req.params.id), Number(req.params.docId))); } catch (err) { suiviErr(res, err); }
});

// ---------- Google Drive (synchro des dossiers de commande) ----------
app.get('/api/drive/status', (req, res) => {
  if (!requireAdmin(req, res)) return;
  res.json(stockDrive.status());
});
app.get('/api/drive/auth', (req, res) => {
  if (!requireAdmin(req, res)) return;
  if (!stockDrive.isConfigured()) return res.status(400).json({ error: `Drive non configuré : ${stockDrive.status().missing.join(', ')}` });
  res.redirect(stockDrive.authUrl());
});
// Retour Google : le navigateur porte le cookie admin, le state signé protège du CSRF.
app.get('/api/drive/callback', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  if (req.query.error) return res.status(400).send(`Connexion Google refusée : ${String(req.query.error)}`);
  try {
    const r = await stockDrive.handleCallback({ code: String(req.query.code || ''), state: String(req.query.state || '') });
    stockDrive.syncPending().catch(e => console.error('[Drive] syncPending après connexion:', e.message));
    res.redirect(`/stock.html#parametres?drive=ok${r.email ? '&email=' + encodeURIComponent(r.email) : ''}`);
  } catch (e) {
    console.error('[Drive] callback:', e.message);
    res.status(400).send(`Connexion Google impossible : ${e.message}`);
  }
});
app.post('/api/drive/disconnect', (req, res) => {
  if (!requireAdmin(req, res)) return;
  stockDrive.disconnect();
  res.json({ ok: true });
});
// Fusionne les dossiers homonymes sous la racine (doublons créés par des synchros parallèles).
app.post('/api/drive/dedupe', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try { const r = await stockDrive.dedupe(); console.log(`[Drive] dédoublonnage : ${r.merged} fusion(s), ${r.moved} déplacement(s)`); res.json(r); }
  catch (err) { res.status(502).json({ error: err.message }); }
});
app.post('/api/stock/bdc/:id/drive/sync', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  if (!stockDrive.isConnected()) return res.status(400).json({ error: 'Google Drive non connecté (Stock › Paramètres)' });
  try { const r = await stockDrive.syncBdc(Number(req.params.id)); res.json({ ...r, suivi: stockSuivi.getSuivi(Number(req.params.id)) }); }
  catch (err) { res.status(/introuvable/.test(err.message) ? 404 : 502).json({ error: err.message }); }
});

// Overrides d'un SKU (fournisseur par défaut, MOQ, colisage, lead time, couverture, actif).
// Clé absente = inchangée ; clé à null = effacée (sémantique de updateReferentielOverrides).
app.put('/api/stock/referentiel/:sku/overrides', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const ALLOWED = ['fournisseur_defaut_id', 'moq', 'colisage', 'lead_time_jours', 'couverture_visee_jours', 'couverture_visee_source', 'actif', 'carton_poids_brut', 'carton_longueur', 'carton_largeur', 'carton_hauteur'];
  const body = req.body || {};
  const overrides = {};
  for (const k of ALLOWED) if (k in body) overrides[k] = body[k];
  if (!Object.keys(overrides).length) return res.status(400).json({ error: `Aucun champ override fourni (${ALLOWED.join(', ')})` });
  const sku = String(req.params.sku || '').trim();
  if (!stockDb.getReferentielSku(sku)) return res.status(404).json({ error: `SKU inconnu: ${sku}` });
  try {
    stockDb.updateReferentielOverrides(sku, overrides);
    res.json({ ok: true, sku, overrides, referentiel: stockDb.getReferentielSku(sku) });
  } catch (err) {
    console.error('[Stock] overrides error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/stock/referentiel/:sku', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const sku = req.params.sku;
    const ref = stockDb.getReferentielSku(sku);
    if (!ref) return res.status(404).json({ error: 'SKU introuvable' });
    const stockActuel = stockDb.getStockActuel(sku);
    const previsions = stockDb.getPrevisionsForSku(sku);
    const enCours = stockDb.getEnCoursForSku(sku);
    const fournisseur = ref.fournisseur_defaut_id ? stockDb.getFournisseurById(ref.fournisseur_defaut_id) : null;
    res.json({ referentiel: ref, stockActuel, previsions, enCours, fournisseur });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Seed matrice xlsx (GET alias accepted for browser triggering — action is idempotent)
function handleSeedMatrice(req, res) {
  if (!requireAdmin(req, res)) return;
  try {
    const dryRun = req.query.dryRun !== '0';
    const xlsxPath = req.query.xlsxPath ? String(req.query.xlsxPath) : null;
    const report = stockSeed.runSeed({ dryRun, xlsxPath });
    res.json(report);
  } catch (err) {
    console.error('[Stock] seed error:', err.message);
    res.status(500).json({ error: err.message, report: err.report || null });
  }
}
app.post('/api/stock/seed-matrice', handleSeedMatrice);
app.get('/api/stock/seed-matrice', handleSeedMatrice);

// Sync Shopify — types: 'variants' | 'stock' | 'sales' (GET alias for browser)
async function handleSyncShopify(req, res) {
  if (!requireAdmin(req, res)) return;
  const type = String(req.query.type || '').toLowerCase();
  const syncTypeKey = { variants: 'shopify_variants', stock: 'shopify_stock', sales: 'shopify_sales' }[type];
  // Empêche un second run concurrent du même sync (protection contre les
  // clics multiples ou les redémarrages qui laissent des jobs fantômes).
  const force = req.query.force === '1';
  if (syncTypeKey && !force && stockDb.countRunningSync(syncTypeKey) > 0) {
    return res.status(409).json({
      error: `Un sync ${type} est déjà en cours. Utilise ?force=1 pour ignorer, ou GET /api/stock/sync-log/cleanup-stale pour purger les jobs fantômes.`,
    });
  }
  try {
    if (type === 'variants') {
      const stats = await stockSync.syncShopifyVariants();
      return res.json({ type, ...stats });
    }
    if (type === 'stock') {
      const stats = await stockSync.syncShopifyStock();
      return res.json({ type, ...stats });
    }
    if (type === 'sales') {
      // mode = 'full' (défaut, avec fromYM/toYM) ou 'incremental' (updated_at ≥ watermark - 7j)
      const mode = String(req.query.mode || 'full').toLowerCase();
      if (mode !== 'full' && mode !== 'incremental') {
        return res.status(400).json({ error: 'mode invalide (attendu: full | incremental)' });
      }
      const fromYearMonth = String(req.query.fromYM || '');
      const toYearMonth = String(req.query.toYM || '');
      if (mode === 'full' && (!fromYearMonth || !toYearMonth)) {
        return res.status(400).json({ error: 'fromYM et toYM requis pour mode=full (format YYYY-MM)' });
      }
      // Long-running: fire-and-forget, client polls /api/stock/sync-log
      setImmediate(async () => {
        try {
          await stockSync.syncShopifyMonthlySales({ mode, fromYearMonth, toYearMonth });
        } catch (err) {
          console.error(`[Stock] sales sync (${mode}) error:`, err.message);
        }
      });
      return res.status(202).json({
        accepted: true,
        mode,
        message: mode === 'incremental'
          ? `Sync ventes incrémental démarré (7j rolling depuis watermark). Poll /api/stock/sync-log?type=shopify_sales`
          : `Sync ventes full ${fromYearMonth} → ${toYearMonth} démarré. Poll /api/stock/sync-log?type=shopify_sales`,
      });
    }
    return res.status(400).json({ error: 'type invalide (attendu: variants | stock | sales)' });
  } catch (err) {
    console.error(`[Stock] sync ${type} error:`, err.message);
    res.status(500).json({ error: err.message });
  }
}
app.post('/api/stock/sync-shopify', handleSyncShopify);
app.get('/api/stock/sync-shopify', handleSyncShopify);

// Cleanup manuel des jobs sync fantômes (running > 15 min sans finished_at).
// Utile après un crash / redéploy Railway qui a tué le process pendant un sync.
function handleCleanupStale(req, res) {
  if (!requireAdmin(req, res)) return;
  try {
    const maxAgeMinutes = req.query.maxAgeMinutes ? Number(req.query.maxAgeMinutes) : 15;
    const changed = stockDb.cleanupStaleSyncLog(maxAgeMinutes);
    res.json({ ok: true, cleanedUp: changed, maxAgeMinutes });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
}
app.post('/api/stock/sync-log/cleanup-stale', handleCleanupStale);
app.get('/api/stock/sync-log/cleanup-stale', handleCleanupStale);

// ---- Commandes Shopify (orders cache) : list par SKU + gestion exclusions manuelles ----
//
// GET /api/stock/orders?sku=X&fromMs=...&toMs=...&limit=100
//   → liste les orders (persistés) pour un SKU, avec flag excluded + motif.
// POST /api/stock/orders/:orderId/exclude   { manual: 1 | 0 | null }
//   → force l'exclusion (1) ou l'inclusion (0), ou retire l'override (null).
// GET /api/stock/orders/watermark  → statut du watermark shopify_sales.

app.get('/api/stock/orders', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const sku = String(req.query.sku || '').trim();
    if (!sku) return res.status(400).json({ error: 'sku requis' });
    const fromMs = req.query.fromMs ? Number(req.query.fromMs) : null;
    const toMs = req.query.toMs ? Number(req.query.toMs) : null;
    const limit = Math.max(1, Math.min(500, parseInt(req.query.limit || '100', 10)));
    const items = stockDb.listOrdersForSku(sku, { fromMs, toMs, limit });
    res.json({ sku, total: items.length, items });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/stock/orders/:orderId/exclude', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const orderId = String(req.params.orderId);
    const raw = req.body && 'manual' in req.body ? req.body.manual : undefined;
    let manual;
    if (raw === null || raw === 'null') manual = null;
    else if (raw === 1 || raw === '1' || raw === true) manual = 1;
    else if (raw === 0 || raw === '0' || raw === false) manual = 0;
    else return res.status(400).json({ error: 'manual doit être 1, 0 ou null' });
    const result = stockDb.setOrderExclusionManual(orderId, manual);
    // Recompute previsions immédiatement (exclusion / réinclusion) pour que
    // le forecast reflète le changement sans attendre le prochain sync.
    const recompute = stockDb.recomputePrevisionsMensuellesFromOrders();
    res.json({ ok: true, ...result, recompute });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

app.get('/api/stock/orders/watermark', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const wm = stockDb.getSyncWatermark('shopify_sales');
    const stats = stockDb.countOrdersExcluded();
    res.json({ watermark: wm, orders: stats, autoExcludeTags: Array.from(stockDb.AUTO_EXCLUDE_TAGS) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// File complétude
app.get('/api/stock/completude', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const level = req.query.severite ? String(req.query.severite) : null;
    const report = stockCompletude.run();
    if (level) {
      report.findings = report.findings.filter(f => f.severite === level);
    }
    res.json(report);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Sync log — historique récent
app.get('/api/stock/sync-log', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const type = req.query.type ? String(req.query.type) : null;
    const limit = Math.max(1, Math.min(500, parseInt(req.query.limit || '50', 10)));
    const items = type
      ? stockDb.listRecentSyncLogByType(type, limit)
      : stockDb.listRecentSyncLog(limit);
    res.json({ total: items.length, items });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Paramètres globaux (adresse livraison, contact, location, etc.)
app.get('/api/stock/parametres-globaux', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    res.json({ items: stockDb.listParametresGlobaux() });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.put('/api/stock/parametres-globaux/:key', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const key = req.params.key;
    const value = req.body && req.body.value != null ? String(req.body.value) : null;
    if (value == null) return res.status(400).json({ error: 'Corps requis: { value: "..." }' });
    stockDb.setParametreGlobal(key, value);
    res.json({ key, value });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Moteur — preview d'un SKU (audit trail complet)
app.get('/api/stock/moteur/preview/:sku', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const result = stockMoteur.previewSku(req.params.sku);
    if (result.error) return res.status(404).json(result);
    res.json(result);
  } catch (err) {
    console.error('[Stock] moteur preview error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Moteur — run global (GET alias for browser)
function handleMoteurRun(req, res) {
  if (!requireAdmin(req, res)) return;
  try {
    const dryRun = req.query.dryRun !== '0';
    const truncate = req.query.truncate !== '0';
    const report = stockMoteur.runAll({ dryRun });
    // Client-side default: truncate the details array to 100 entries to keep the response small.
    if (truncate && report.details.length > 100) {
      report.detailsTruncated = report.details.length;
      report.details = report.details.slice(0, 100);
    }
    res.json(report);
  } catch (err) {
    console.error('[Stock] moteur run error:', err.message);
    res.status(500).json({ error: err.message });
  }
}
app.post('/api/stock/moteur/run', handleMoteurRun);
app.get('/api/stock/moteur/run', handleMoteurRun);

// Moteur — comparatif propositions vs colonnes Matrice BG/BH (étape 2.5).
// Retourne les N SKU représentatifs (par défaut Top 10 par matrice_bh_ref).
app.get('/api/stock/moteur/comparatif', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const n = Math.max(1, Math.min(100, parseInt(req.query.n || '10', 10)));
    const report = stockMoteur.runAll({ dryRun: true });
    // Filtre : SKU avec matrice_bg_ref > 0 ou matrice_bh_ref > 0 (matrice a proposé quelque chose)
    const withMatrice = report.details.filter(d => (d.matrice_bg_ref || 0) > 0 || (d.matrice_bh_ref || 0) > 0);
    withMatrice.sort((a, b) => (b.matrice_bh_ref || 0) - (a.matrice_bh_ref || 0));
    const sample = withMatrice.slice(0, n).map(d => {
      const bg = d.matrice_bg_ref || 0;
      const bh = d.matrice_bh_ref || 0;
      const qteMoteur = d.proposition_qte || 0;
      const montMoteur = d.proposition_montant || 0;
      const ecartQte = qteMoteur - bg;
      const ecartPct = bg > 0 ? ((qteMoteur - bg) / bg) * 100 : null;
      return {
        sku: d.sku,
        famille: d.famille,
        animal: d.animal,
        niveau_moteur: d.niveau,
        dateRuptureEstimee: d.dateRuptureEstimee,
        stockActuel: d.stockActuel,
        leadTimeJours: d.leadTimeJours,
        couvertureViseeJours: d.couvertureViseeJours,
        matrice_qte: bg,
        matrice_montant: Number(bh.toFixed(2)),
        moteur_qte: qteMoteur,
        moteur_montant: Number(montMoteur.toFixed(2)),
        ecart_qte: ecartQte,
        ecart_pct: ecartPct != null ? Number(ecartPct.toFixed(1)) : null,
      };
    });
    // Récap agrégé — total matrice vs total moteur sur tous les SKU (pas juste le sample)
    const totals = {
      totalSkuAnalyses: report.totalSkus,
      totalSkuAvecMatriceBG: withMatrice.length,
      total_matrice_qte: withMatrice.reduce((s, d) => s + (d.matrice_bg_ref || 0), 0),
      total_matrice_montant: Number(withMatrice.reduce((s, d) => s + (d.matrice_bh_ref || 0), 0).toFixed(2)),
      total_moteur_qte: withMatrice.reduce((s, d) => s + (d.proposition_qte || 0), 0),
      total_moteur_montant: Number(withMatrice.reduce((s, d) => s + (d.proposition_montant || 0), 0).toFixed(2)),
    };
    totals.ecart_qte = totals.total_moteur_qte - totals.total_matrice_qte;
    totals.ecart_montant = Number((totals.total_moteur_montant - totals.total_matrice_montant).toFixed(2));
    totals.ecart_pct = totals.total_matrice_qte > 0
      ? Number((((totals.total_moteur_qte - totals.total_matrice_qte) / totals.total_matrice_qte) * 100).toFixed(1))
      : null;
    res.json({
      today: report.today,
      byNiveau: report.byNiveau,
      totals,
      sample,
      notes: [
        'Comparatif : moteur (calcul dynamique jour) vs Matrice (colonne BG/BH figée dans le xlsx).',
        'Un écart important n\'est pas nécessairement une erreur : le moteur intègre les BDC en-cours, la saisonnalité récente, la tendance 3 mois, et la couverture visée en jours ; la matrice est un snapshot à la date du xlsx.',
        'Les SKU avec niveau DONNEE_MANQUANTE ne génèrent PAS de proposition côté moteur (0), même si la matrice affiche une valeur.',
      ],
    });
  } catch (err) {
    console.error('[Stock] comparatif error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Paramètres famille — liste + upsert (couverture, coeff sécurité/tendance, saisonnalité)
app.get('/api/stock/parametres-famille', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    res.json({ items: stockDb.listParametresFamille() });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/stock/parametres-famille', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const body = req.body || {};
    if (!body.famille || !body.animal) {
      return res.status(400).json({ error: 'Champs requis: famille, animal' });
    }
    // shopify_tag_filter est optionnel — vide = param par défaut famille.
    // Sinon, override qui s'applique aux SKU ayant ce tag Shopify (exact, case-insensitive).
    const tag = String(body.shopify_tag_filter || '').trim().toLowerCase();
    stockDb.upsertParametreFamille({
      famille: String(body.famille),
      animal: String(body.animal),
      shopify_tag_filter: tag,
      couverture_visee_jours: body.couverture_visee_jours != null ? Number(body.couverture_visee_jours) : 90,
      coeff_securite: body.coeff_securite != null ? Number(body.coeff_securite) : 1.15,
      coeff_saisonnalite: body.coeff_saisonnalite || null,
      coeff_tendance: body.coeff_tendance != null ? Number(body.coeff_tendance) : 1.0,
      moq: body.moq != null ? Number(body.moq) : null,
      colisage: body.colisage != null ? Number(body.colisage) : null,
    });
    res.json({ ok: true, param: stockDb.getParametreFamille(body.famille, body.animal, tag) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// DELETE : retire un override tag (utile pour revenir au comportement défaut famille).
// Body : { famille, animal, shopify_tag_filter } — tag_filter obligatoire non vide
// (on refuse la suppression du param par défaut famille via cet endpoint pour éviter
// une bavure — passe par upsert avec valeurs par défaut si vraiment souhaité).
app.delete('/api/stock/parametres-famille', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const { famille, animal, shopify_tag_filter } = req.body || {};
    if (!famille || !animal) return res.status(400).json({ error: 'Champs requis: famille, animal' });
    const tag = String(shopify_tag_filter || '').trim().toLowerCase();
    if (!tag) return res.status(400).json({ error: 'shopify_tag_filter requis (non vide) — pour supprimer un override tag uniquement' });
    const changes = stockDb.deleteParametreFamille(famille, animal, tag);
    res.json({ ok: true, deleted: changes });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET alias for browser triggering with query params: ?famille=Fontaine&animal=Chat&couverture_visee_jours=60&coeff_securite=1.15&moq=100&colisage=10
app.get('/api/stock/parametres-famille/set', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const { famille, animal } = req.query;
    if (!famille || !animal) return res.status(400).json({ error: 'Query requise: famille=&animal=' });
    const tag = String(req.query.shopify_tag_filter || '').trim().toLowerCase();
    stockDb.upsertParametreFamille({
      famille: String(famille),
      animal: String(animal),
      shopify_tag_filter: tag,
      couverture_visee_jours: req.query.couverture_visee_jours != null ? Number(req.query.couverture_visee_jours) : 90,
      coeff_securite: req.query.coeff_securite != null ? Number(req.query.coeff_securite) : 1.15,
      coeff_tendance: req.query.coeff_tendance != null ? Number(req.query.coeff_tendance) : 1.0,
      moq: req.query.moq != null ? Number(req.query.moq) : null,
      colisage: req.query.colisage != null ? Number(req.query.colisage) : null,
      coeff_saisonnalite: null,
    });
    res.json({ ok: true, param: stockDb.getParametreFamille(String(famille), String(animal), tag) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Debug Shopify inventory pour un SKU précis (voir toutes les locations, comparer stock DB vs Shopify).
app.get('/api/stock/debug/inventory-check', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const sku = String(req.query.sku || '').trim();
    if (!sku) return res.status(400).json({ error: 'Param requis: ?sku=<SKU>' });
    const result = await stockSync.debugInventoryForSku(sku);
    res.json(result);
  } catch (err) {
    console.error('[Stock] debug inventory error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Détail B2B par client → commandes → line_items (prix HT + coût produit + marge).
// Utilise les sources B2B et calcule tout depuis Shopify (pas de ratio).
app.get('/api/b2b/shopify-detail', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const today = new Date().toLocaleDateString('en-CA', { timeZone: 'Europe/Paris' });
    const start = (req.query.start || today).toString();
    const end = (req.query.end || today).toString();
    const TAX_RATE = 1.2;

    const orders = await fetchShopifyOrdersBySourceCached(start, end, B2B_SOURCES, { force: req.query.force === '1' });
    const voided = orders.filter(o => o.financial_status === 'voided').length;
    const outOfRange = orders.filter(o => toParisDate(o.created_at) < start || toParisDate(o.created_at) > end).length;
    const withoutB2bTag = orders.filter(o => !hasTag(o.tags, 'b2b')).length;
    const valid = orders.filter(o =>
      o.financial_status !== 'voided' &&
      toParisDate(o.created_at) >= start &&
      toParisDate(o.created_at) <= end &&
      hasTag(o.tags, 'b2b')
    );
    console.log(`[B2B detail] ${start}→${end} fetched=${orders.length} voided=${voided} outOfRange=${outOfRange} noB2bTag=${withoutB2bTag} valid=${valid.length}`);

    const clientName = (o) => {
      const c = o.billing_address && o.billing_address.company;
      if (c && c.trim()) return c.trim();
      const cu = o.customer;
      if (cu && (cu.first_name || cu.last_name)) return `${cu.first_name || ''} ${cu.last_name || ''}`.trim();
      return o.source_name || 'Inconnu';
    };

    const clients = {};
    for (const o of valid) {
      const name = clientName(o);
      if (!clients[name]) clients[name] = { name, orders_count: 0, ca: 0, cogs: 0, units: 0, units_costed: 0, orders: [] };
      const client = clients[name];

      const orderDetail = {
        order_id: o.id,
        order_name: o.name,
        created_at: o.created_at,
        financial_status: o.financial_status,
        source_name: o.source_name,
        ca: 0, cogs: 0, line_items: [],
      };

      for (const li of o.line_items || []) {
        const qty = li.quantity || 0;
        const refundedQty = (o.refunds || [])
          .flatMap(r => r.refund_line_items || [])
          .filter(rli => rli.line_item_id === li.id)
          .reduce((s, rli) => s + (rli.quantity || 0), 0);
        const effective = qty - refundedQty;
        if (effective <= 0) continue;

        const discount = (li.discount_allocations || []).reduce((s, d) => s + parseFloat(d.amount || 0), 0);
        const linePriceTtc = parseFloat(li.price || 0) * effective - discount * (effective / (qty || 1));
        const linePriceHt = linePriceTtc / TAX_RATE;
        const unitPriceHt = effective > 0 ? linePriceHt / effective : 0;

        const resolved = margin.resolveCost(li.variant_id, li.sku, li.product_id);
        const unitCost = resolved.cost || 0;
        const lineCogs = unitCost * effective;
        const lineMargin = linePriceHt - lineCogs;

        orderDetail.line_items.push({
          sku: li.sku || '',
          title: li.title || li.name || '',
          variant_title: li.variant_title || '',
          qty: effective,
          unit_price_ht: Number(unitPriceHt.toFixed(2)),
          unit_cost: resolved.cost ? Number(unitCost.toFixed(2)) : null,
          line_price_ht: Number(linePriceHt.toFixed(2)),
          line_cogs: Number(lineCogs.toFixed(2)),
          margin: Number(lineMargin.toFixed(2)),
          margin_pct: linePriceHt > 0 ? Number((lineMargin / linePriceHt * 100).toFixed(1)) : null,
          cost_match: resolved.cost ? 'ok' : 'none',
        });

        orderDetail.ca += linePriceHt;
        orderDetail.cogs += lineCogs;
        client.units += effective;
        if (resolved.cost) client.units_costed += effective;
      }

      orderDetail.ca = Number(orderDetail.ca.toFixed(2));
      orderDetail.cogs = Number(orderDetail.cogs.toFixed(2));
      orderDetail.margin = Number((orderDetail.ca - orderDetail.cogs).toFixed(2));
      orderDetail.margin_pct = orderDetail.ca > 0 ? Number(((orderDetail.ca - orderDetail.cogs) / orderDetail.ca * 100).toFixed(1)) : null;

      // Skip les commandes à 0€ (samples / cadeaux / drafts avortés).
      if (orderDetail.ca <= 0) continue;

      client.orders.push(orderDetail);
      client.orders_count++;
      client.ca += orderDetail.ca;
      client.cogs += orderDetail.cogs;
    }

    // Supprime les clients qui n'ont plus aucune commande après filtrage.
    for (const name of Object.keys(clients)) {
      if (clients[name].orders_count === 0) delete clients[name];
    }

    const clientsArr = Object.values(clients).map(c => ({
      ...c,
      ca: Number(c.ca.toFixed(2)),
      cogs: Number(c.cogs.toFixed(2)),
      margin: Number((c.ca - c.cogs).toFixed(2)),
      margin_pct: c.ca > 0 ? Number(((c.ca - c.cogs) / c.ca * 100).toFixed(1)) : null,
      coverage: c.units > 0 ? Number((c.units_costed / c.units).toFixed(3)) : 0,
      orders: c.orders.sort((a, b) => b.ca - a.ca),
    })).sort((a, b) => b.margin - a.margin);

    const totals = clientsArr.reduce((acc, c) => ({
      ca: acc.ca + c.ca, cogs: acc.cogs + c.cogs, orders: acc.orders + c.orders_count, clients: acc.clients + 1,
    }), { ca: 0, cogs: 0, orders: 0, clients: 0 });
    totals.ca = Number(totals.ca.toFixed(2));
    totals.cogs = Number(totals.cogs.toFixed(2));
    totals.margin = Number((totals.ca - totals.cogs).toFixed(2));
    totals.margin_pct = totals.ca > 0 ? Number((totals.margin / totals.ca * 100).toFixed(1)) : null;

    res.json({
      start, end, totals, clients: clientsArr,
      debug: { fetched: orders.length, voided, outOfRange, withoutB2bTag, valid: valid.length },
    });
  } catch (err) {
    console.error('[B2B] shopify-detail:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Détail SAV — draft orders Shopify sans le tag b2b, agrégés par produit (SKU).
// Split en 2 groupes : GSS (tag "SAV GSS FRANCE") et Web (le reste).
// Retourne pour chaque groupe un tableau trié par COGS desc.
app.get('/api/sav-costs/detail', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const today = new Date().toLocaleDateString('en-CA', { timeZone: 'Europe/Paris' });
    const start = (req.query.start || today).toString();
    const end = (req.query.end || today).toString();

    const orders = await fetchShopifyOrdersBySourceCached(start, end, SAV_SOURCES, { force: req.query.force === '1' });
    const valid = orders.filter(o =>
      o.financial_status !== 'voided' &&
      toParisDate(o.created_at) >= start &&
      toParisDate(o.created_at) <= end &&
      !hasTag(o.tags, 'b2b')
    );

    const groups = {
      gss: { label: 'GSS', orders_count: 0, units: 0, cogs: 0, bySku: {} },
      web: { label: 'Web', orders_count: 0, units: 0, cogs: 0, bySku: {} },
    };

    for (const o of valid) {
      const g = hasTag(o.tags, 'SAV GSS FRANCE') ? groups.gss : groups.web;
      g.orders_count++;
      for (const li of o.line_items || []) {
        const qty = li.quantity || 0;
        const refundedQty = (o.refunds || [])
          .flatMap(r => r.refund_line_items || [])
          .filter(rli => rli.line_item_id === li.id)
          .reduce((s, rli) => s + (rli.quantity || 0), 0);
        const effective = qty - refundedQty;
        if (effective <= 0) continue;
        const resolved = margin.resolveCost(li.variant_id, li.sku, li.product_id);
        const unitCost = resolved.cost || 0;
        const key = li.sku || `(no-sku)-${li.product_id || li.variant_id || li.title}`;
        if (!g.bySku[key]) g.bySku[key] = { sku: li.sku || '', title: li.title || li.name || '', variant_title: li.variant_title || '', qty: 0, unit_cost: resolved.cost || null, cogs: 0, cost_match: resolved.cost ? 'ok' : 'none' };
        g.bySku[key].qty += effective;
        g.bySku[key].cogs += unitCost * effective;
        g.units += effective;
        g.cogs += unitCost * effective;
      }
    }

    const toProducts = (g) => Object.values(g.bySku).map(p => ({
      ...p,
      unit_cost: p.unit_cost != null ? Number(p.unit_cost.toFixed(2)) : null,
      cogs: Number(p.cogs.toFixed(2)),
    })).sort((a, b) => b.cogs - a.cogs);

    const result = {
      start, end,
      gss: {
        label: groups.gss.label,
        orders_count: groups.gss.orders_count,
        units: groups.gss.units,
        cogs: Number(groups.gss.cogs.toFixed(2)),
        products: toProducts(groups.gss),
      },
      web: {
        label: groups.web.label,
        orders_count: groups.web.orders_count,
        units: groups.web.units,
        cogs: Number(groups.web.cogs.toFixed(2)),
        products: toProducts(groups.web),
      },
    };
    result.total = {
      orders_count: result.gss.orders_count + result.web.orders_count,
      units: result.gss.units + result.web.units,
      cogs: Number((result.gss.cogs + result.web.cogs).toFixed(2)),
    };
    res.json(result);
  } catch (err) {
    console.error('[SAV] detail:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Debug — liste 100% des commandes Shopify sur une plage, groupées par source_name.
// Sans filtre ALLOWED_SOURCES, pour détecter les canaux non comptabilisés.
// Accepte ?date=YYYY-MM-DD (un seul jour) ou ?start=YYYY-MM-DD&end=YYYY-MM-DD.
app.get('/api/reporting/debug/sources', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const today = new Date().toLocaleDateString('en-CA', { timeZone: 'Europe/Paris' });
    const start = (req.query.start || req.query.date || today).toString();
    const end = (req.query.end || req.query.date || today).toString();

    // Même logique que fetchAllShopifyOrders mais SANS le filter ALLOWED_SOURCES.
    const startOffset = getParisOffset(new Date(`${start}T00:00:00`));
    const endOffset = getParisOffset(new Date(`${end}T23:59:59`));
    let url = `https://${process.env.SHOPIFY_STORE_URL}/admin/api/2024-01/orders.json?` +
      new URLSearchParams({
        created_at_min: `${start}T00:00:00${startOffset}`,
        created_at_max: `${end}T23:59:59${endOffset}`,
        status: 'any',
        limit: '250',
        fields: 'id,name,created_at,subtotal_price,total_tax,source_name,financial_status,refunds',
      }).toString();

    const token = process.env.SHOPIFY_ACCESS_TOKEN;
    const all = [];
    while (url) {
      const r = await fetch(url, { headers: { 'X-Shopify-Access-Token': token } });
      if (!r.ok) break;
      const data = await r.json();
      all.push(...(data.orders || []));
      const link = r.headers.get('link');
      if (link && link.includes('rel="next"')) {
        const m = link.match(/<([^>]+)>;\s*rel="next"/);
        url = m ? m[1] : null;
      } else url = null;
    }

    // Group by source_name
    const bySource = {};
    for (const o of all) {
      const src = o.source_name || '(null)';
      if (!bySource[src]) bySource[src] = { count: 0, voided: 0, refunded: 0, net_sales_ht: 0, in_ca: ALLOWED_SOURCES.has(src), sample_order_name: o.name };
      bySource[src].count++;
      if (o.financial_status === 'voided') bySource[src].voided++;
      if (o.financial_status === 'refunded') bySource[src].refunded++;
      if (o.financial_status !== 'voided') bySource[src].net_sales_ht += orderNetSalesHT(o);
    }
    const sources = Object.entries(bySource)
      .map(([source_name, v]) => ({ source_name, ...v, net_sales_ht: Number(v.net_sales_ht.toFixed(2)) }))
      .sort((a, b) => b.net_sales_ht - a.net_sales_ht);

    const captured = sources.filter(s => s.in_ca);
    const missed = sources.filter(s => !s.in_ca);
    res.json({
      range: { start, end },
      total_orders: all.length,
      captured_in_ca: {
        orders: captured.reduce((s, x) => s + x.count, 0),
        net_sales_ht: Number(captured.reduce((s, x) => s + x.net_sales_ht, 0).toFixed(2)),
      },
      missed_from_ca: {
        orders: missed.reduce((s, x) => s + x.count, 0),
        net_sales_ht: Number(missed.reduce((s, x) => s + x.net_sales_ht, 0).toFixed(2)),
      },
      sources,
      allowed_sources_config: [...ALLOWED_SOURCES],
    });
  } catch (err) {
    console.error('[Reporting] debug sources error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Debug — liste les sales channels du store Shopify pour identifier
// les source_name numériques (ex: 211278528513, 295841693697).
app.get('/api/stock/debug/sales-channels', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const result = await stockSync.debugSalesChannels();
    res.json(result);
  } catch (err) {
    console.error('[Stock] debug sales-channels error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Debug ventes d'un SKU par source Shopify (toutes sources, filtre courant marqué).
app.get('/api/stock/debug/sources-check', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const sku = String(req.query.sku || '').trim();
    if (!sku) return res.status(400).json({ error: 'Param requis: ?sku=<SKU>' });
    const fromYearMonth = req.query.fromYM ? String(req.query.fromYM) : null;
    const toYearMonth = req.query.toYM ? String(req.query.toYM) : null;
    const result = await stockSync.debugSourcesForSku({ sku, fromYearMonth, toYearMonth });
    res.json(result);
  } catch (err) {
    console.error('[Stock] debug sources error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Notifications — daily / weekly (dry-run par défaut, ?send=1 pour envoyer l'email pour de vrai)
async function handleNotifDaily(req, res) {
  if (!requireAdmin(req, res)) return;
  try {
    const dryRun = req.query.send !== '1';
    const result = await stockNotifications.runDailyAlerts({ dryRun });
    if (dryRun) {
      // Retourne le HTML brut pour prévisualiser dans le navigateur
      if (req.query.preview === 'html' && result.html) {
        res.setHeader('Content-Type', 'text/html');
        return res.send(result.html);
      }
    }
    res.json(result);
  } catch (err) {
    console.error('[Stock] daily notification error:', err.message);
    res.status(500).json({ error: err.message });
  }
}
app.post('/api/stock/notifications/daily', handleNotifDaily);
app.get('/api/stock/notifications/daily', handleNotifDaily);

async function handleNotifWeekly(req, res) {
  if (!requireAdmin(req, res)) return;
  try {
    const dryRun = req.query.send !== '1';
    const result = await stockNotifications.runWeeklyRecap({ dryRun });
    if (dryRun) {
      if (req.query.preview === 'html' && result.html) {
        res.setHeader('Content-Type', 'text/html');
        return res.send(result.html);
      }
    }
    res.json(result);
  } catch (err) {
    console.error('[Stock] weekly notification error:', err.message);
    res.status(500).json({ error: err.message });
  }
}
app.post('/api/stock/notifications/weekly', handleNotifWeekly);
app.get('/api/stock/notifications/weekly', handleNotifWeekly);

// Alertes — liste
app.get('/api/stock/alertes', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const niveaux = req.query.niveau
      ? String(req.query.niveau).split(',').map(s => s.trim()).filter(Boolean)
      : null;
    const items = niveaux ? stockDb.listAlertesByNiveau(niveaux) : stockDb.listAllAlertes();
    res.json({ total: items.length, items });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// Fournisseurs — CRUD
// ============================================================

app.get('/api/stock/fournisseurs', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    res.json({ items: stockDb.listFournisseurs() });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/stock/fournisseurs/:id', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const f = stockDb.getFournisseurById(Number(req.params.id));
    if (!f) return res.status(404).json({ error: 'Fournisseur introuvable' });
    res.json(f);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/stock/fournisseurs', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const body = req.body || {};
    if (!body.nom || !String(body.nom).trim()) {
      return res.status(400).json({ error: 'Le nom du fournisseur est requis' });
    }
    const id = stockDb.upsertFournisseur({
      nom: String(body.nom).trim(),
      email: body.email || null,
      adresse: body.adresse || null,
      contact: body.contact || null,
      devise: body.devise || 'EUR',
      incoterm: body.incoterm || 'EXW',
      conditions_paiement: body.conditions_paiement || null,
      notes: body.notes || null,
      actif: body.actif != null ? (body.actif ? 1 : 0) : 1,
    });
    res.json({ ok: true, id, fournisseur: stockDb.getFournisseurById(id) });
  } catch (err) {
    console.error('[Stock] fournisseur upsert error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.put('/api/stock/fournisseurs/:id', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const existing = stockDb.getFournisseurById(id);
    if (!existing) return res.status(404).json({ error: 'Fournisseur introuvable' });
    const body = req.body || {};
    stockDb.upsertFournisseur({
      nom: body.nom ? String(body.nom).trim() : existing.nom,
      email: body.email !== undefined ? body.email : existing.email,
      adresse: body.adresse !== undefined ? body.adresse : existing.adresse,
      contact: body.contact !== undefined ? body.contact : existing.contact,
      devise: body.devise || existing.devise,
      incoterm: body.incoterm || existing.incoterm,
      conditions_paiement: body.conditions_paiement !== undefined ? body.conditions_paiement : existing.conditions_paiement,
      notes: body.notes !== undefined ? body.notes : existing.notes,
      actif: body.actif != null ? (body.actif ? 1 : 0) : existing.actif,
    });
    res.json({ ok: true, fournisseur: stockDb.getFournisseurById(id) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// BDC — CRUD + réception + annulation
// ============================================================

// Enrichit un BDC avec ses lignes + les infos ref/fournisseur (pour l'UI).
function enrichBdc(bdc) {
  if (!bdc) return null;
  const fournisseur = stockDb.getFournisseurById(bdc.fournisseur_id) || null;
  const lignes = stockDb.getBdcLignes(bdc.id).map(l => {
    const ref = stockDb.getReferentielSku(l.sku);
    return {
      ...l,
      nom_court: ref ? ref.nom_court : null,
      nom_long: ref ? ref.nom_long : null,
      ean_13: ref ? ref.ean_13 : null,
      shopify_variant_title: ref ? ref.shopify_variant_title : null,
      image_url: ref ? ref.image_url : null,
      moq: ref ? ref.moq : null,
      colisage: ref ? ref.colisage : null,
    };
  });
  return {
    ...bdc,
    fournisseur,
    lignes,
    nb_lignes: lignes.length,
    total_qte_commandee: lignes.reduce((s, l) => s + (l.qte_commandee || 0), 0),
    total_qte_recue: lignes.reduce((s, l) => s + (l.qte_recue || 0), 0),
  };
}

// Liste des BDC — filtres par statuts (CSV) et/ou fournisseur_id
app.get('/api/stock/bdc', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const statuts = req.query.statuts
      ? String(req.query.statuts).split(',').map(s => s.trim()).filter(Boolean)
      : null;
    const fournisseurId = req.query.fournisseur_id ? Number(req.query.fournisseur_id) : null;
    let items = statuts ? stockDb.listBdcByStatut(statuts) : stockDb.listBdc();
    if (fournisseurId) items = items.filter(b => b.fournisseur_id === fournisseurId);
    // Enrichit avec fournisseur nom + nb lignes + total qte (sans charger toutes les lignes)
    const enriched = items.map(b => {
      const f = stockDb.getFournisseurById(b.fournisseur_id);
      const lignes = stockDb.getBdcLignes(b.id);
      return {
        ...b,
        fournisseur_nom: f ? f.nom : null,
        nb_lignes: lignes.length,
        total_qte_commandee: lignes.reduce((s, l) => s + (l.qte_commandee || 0), 0),
        total_qte_recue: lignes.reduce((s, l) => s + (l.qte_recue || 0), 0),
      };
    });
    res.json({ total: enriched.length, items: enriched });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// IMPORTANT: la route GET /api/stock/bdc/:id (à paramètre id) doit être
// déclarée APRÈS toutes les routes GET /api/stock/bdc/<segment-statique>
// (template-xlsx, propositions-xlsx) sinon Express matche :id = "template-xlsx"
// et renvoie 404 BDC. Cette route est déplacée plus bas dans le fichier.

// Création — { fournisseur_id, statut?, date_eta?, notes?, lignes: [{sku, qte_commandee, pa_unitaire?, devise?}] }
app.post('/api/stock/bdc', express.json(), async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const body = req.body || {};
    if (!body.fournisseur_id) return res.status(400).json({ error: 'fournisseur_id requis' });
    const fournisseur = stockDb.getFournisseurById(Number(body.fournisseur_id));
    if (!fournisseur) return res.status(400).json({ error: 'Fournisseur introuvable' });
    // Devise de la commande (€ ou $) : choisie dans le formulaire, sinon celle du fournisseur. Toutes les lignes la suivent.
    if (body.devise && !stockFx.normDevise(body.devise)) return res.status(400).json({ error: 'devise : EUR ou USD' });
    const devise = stockFx.normDevise(body.devise) || stockFx.normDevise(fournisseur.devise) || 'EUR';
    const tauxSaisi = Number(body.taux_change) > 0 ? Number(body.taux_change) : null;
    const tBce = devise === 'EUR' ? { taux: 1 } : (tauxSaisi ? null : await stockFx.tauxBce(devise));
    const taux = devise === 'EUR' ? 1 : (tauxSaisi || (tBce && tBce.taux) || null);
    if (!Array.isArray(body.lignes) || body.lignes.length === 0) {
      return res.status(400).json({ error: 'Au moins une ligne est requise' });
    }
    // Validation des lignes : SKU doit exister dans le référentiel
    const lignes = [];
    for (const l of body.lignes) {
      const sku = l.sku ? String(l.sku).trim() : null;
      if (!sku) return res.status(400).json({ error: 'Ligne sans SKU' });
      const ref = stockDb.getReferentielSku(sku);
      if (!ref) return res.status(400).json({ error: `SKU inconnu: ${sku}` });
      const qte = Number(l.qte_commandee);
      if (!Number.isFinite(qte) || qte <= 0) return res.status(400).json({ error: `Qté invalide pour ${sku}` });
      lignes.push({
        sku,
        qte_commandee: qte,
        qte_recue: 0,
        // Prix absent : prix de référence (€) converti dans la devise de la commande
        pa_unitaire: l.pa_unitaire != null ? Number(l.pa_unitaire) : stockFx.depuisEur(ref.pa_vs, taux),
        devise,
      });
    }
    const created = stockDb.createBdc({
      fournisseur_id: fournisseur.id,
      nom: body.nom ? String(body.nom).trim() : null,
      statut: body.statut || 'brouillon',
      date_envoi: body.date_envoi ? new Date(body.date_envoi).getTime() : null,
      date_eta: body.date_eta ? new Date(body.date_eta).getTime() : null,
      date_reception_prevue: body.date_reception_prevue ? new Date(body.date_reception_prevue).getTime() : null,
      notes: body.notes || null,
      devise,
      lignes,
    });
    if (devise !== 'EUR') {
      if (tauxSaisi) stockSuivi.setInfos(created.id, { taux_change: tauxSaisi });
      else await stockSuivi.appliquerTauxBce(created.id);
    }
    res.json({ ok: true, ...created, bdc: enrichBdc(stockDb.getBdc(created.id)) });
  } catch (err) {
    console.error('[Stock] BDC create error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Mise à jour meta (statut, dates, notes)
app.put('/api/stock/bdc/:id', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const existing = stockDb.getBdc(id);
    if (!existing) return res.status(404).json({ error: 'BDC introuvable' });
    const body = req.body || {};
    const validStatuts = new Set(stockDb.BDC_STATUTS);
    if (body.statut && !validStatuts.has(body.statut)) {
      return res.status(400).json({ error: `Statut invalide: ${body.statut}` });
    }
    stockDb.updateBdcMeta(id, {
      statut: body.statut ?? existing.statut,
      date_envoi: body.date_envoi != null ? (body.date_envoi ? new Date(body.date_envoi).getTime() : null) : existing.date_envoi,
      date_eta: body.date_eta != null ? (body.date_eta ? new Date(body.date_eta).getTime() : null) : existing.date_eta,
      date_reception_prevue: body.date_reception_prevue != null ? (body.date_reception_prevue ? new Date(body.date_reception_prevue).getTime() : null) : existing.date_reception_prevue,
      notes: body.notes !== undefined ? body.notes : existing.notes,
      ...(body.nom !== undefined && { nom: body.nom ? String(body.nom).trim() : null }),
    });
    res.json({ ok: true, bdc: enrichBdc(stockDb.getBdc(id)) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Remplacer entièrement les lignes d'un BDC (uniquement possible tant que statut brouillon ou envoye)
app.put('/api/stock/bdc/:id/lignes', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const existing = stockDb.getBdc(id);
    if (!existing) return res.status(404).json({ error: 'BDC introuvable' });
    if (!['brouillon', 'envoye', 'confirme'].includes(existing.statut)) {
      return res.status(400).json({ error: `Impossible d'éditer les lignes d'un BDC en statut "${existing.statut}"` });
    }
    const lignes = req.body && Array.isArray(req.body.lignes) ? req.body.lignes : null;
    if (!lignes) return res.status(400).json({ error: 'Corps requis: { lignes: [...] }' });
    const cleaned = [];
    for (const l of lignes) {
      const sku = l.sku ? String(l.sku).trim() : null;
      if (!sku) return res.status(400).json({ error: 'Ligne sans SKU' });
      const ref = stockDb.getReferentielSku(sku);
      if (!ref) return res.status(400).json({ error: `SKU inconnu: ${sku}` });
      const qte = Number(l.qte_commandee);
      if (!Number.isFinite(qte) || qte <= 0) return res.status(400).json({ error: `Qté invalide pour ${sku}` });
      cleaned.push({
        sku,
        qte_commandee: qte,
        qte_recue: Number(l.qte_recue) || 0,
        pa_unitaire: l.pa_unitaire != null ? Number(l.pa_unitaire) : stockFx.depuisEur(ref.pa_vs, (existing.devise || 'EUR') === 'EUR' ? 1 : existing.taux_change),
        devise: existing.devise || 'EUR',
      });
    }
    stockDb.replaceBdcLignes(id, cleaned);
    res.json({ ok: true, bdc: enrichBdc(stockDb.getBdc(id)) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Calcule une ETA suggérée pour un BDC = date_reference + max(lead_time_jours) des SKU.
// Deux modes d'appel :
// - Body { lignes: [{sku, ...}], date_reference?: ISO }  → preview côté "Nouvelle commande"
// - Body { bdc_id: N, apply?: 1 }                        → preview + option d'appliquer sur un BDC existant
app.post('/api/stock/bdc/preview-eta', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const body = req.body || {};
    let lignes = [];
    let dateReference = body.date_reference ? new Date(body.date_reference).getTime() : Date.now();
    let bdc = null;

    if (body.bdc_id) {
      bdc = stockDb.getBdc(Number(body.bdc_id));
      if (!bdc) return res.status(404).json({ error: 'BDC introuvable' });
      lignes = stockDb.getBdcLignes(bdc.id);
      // Priorité pour date_reference : date_envoi si envoyée, sinon date_creation
      dateReference = bdc.date_envoi || bdc.date_creation || Date.now();
    } else if (Array.isArray(body.lignes)) {
      lignes = body.lignes;
    } else {
      return res.status(400).json({ error: 'Body requis : { bdc_id } ou { lignes: [...] }' });
    }

    if (lignes.length === 0) {
      return res.json({ suggested_eta: null, max_lead_time_days: null, per_sku: [], reason: 'aucune ligne' });
    }

    const perSku = [];
    let maxLead = 0;
    for (const l of lignes) {
      const sku = String(l.sku || '').trim();
      if (!sku) continue;
      const ref = stockDb.getReferentielSku(sku);
      if (!ref) { perSku.push({ sku, lead_time_jours: null, source: 'sku_inconnu' }); continue; }
      // Priorité : ref.lead_time_jours (matrice) — sinon défaut moteur 60j.
      const lead = ref.lead_time_jours != null ? ref.lead_time_jours : 60;
      perSku.push({ sku, lead_time_jours: lead, source: ref.lead_time_jours != null ? 'matrice' : 'defaut_60j' });
      if (lead > maxLead) maxLead = lead;
    }

    const suggestedEtaMs = dateReference + maxLead * 86400 * 1000;
    let applied = false;
    if (bdc && body.apply === 1) {
      stockDb.updateBdcMeta(bdc.id, { date_eta: suggestedEtaMs });
      applied = true;
    }

    res.json({
      suggested_eta: new Date(suggestedEtaMs).toISOString(),
      suggested_eta_ms: suggestedEtaMs,
      date_reference: new Date(dateReference).toISOString(),
      date_reference_source: bdc ? (bdc.date_envoi ? 'bdc.date_envoi' : 'bdc.date_creation') : (body.date_reference ? 'body.date_reference' : 'now'),
      max_lead_time_days: maxLead,
      per_sku: perSku,
      applied,
    });
  } catch (err) {
    console.error('[Stock] preview-eta error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ---- Documents joints aux BDC : BL xlsx (global) + carton marks .doc (par ligne) ----
const stockBdcDocs = require('./stock/bdc-documents');

app.get('/api/stock/bdc/:id/bl-xlsx', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const { buffer, filename } = stockBdcDocs.generateBlXlsx(Number(req.params.id));
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.send(buffer);
  } catch (err) {
    console.error('[Stock] BL xlsx error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/stock/bdc/lignes/:id/carton-marks-doc', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const { html, filename } = stockBdcDocs.generateCartonMarksDoc(Number(req.params.id));
    // Content-Type application/msword pour ouverture native dans Word/LibreOffice.
    res.setHeader('Content-Type', 'application/msword');
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.send(html);
  } catch (err) {
    console.error('[Stock] Carton marks error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Édition d'une ligne BDC — override date_eta ou qte non livrable par le fournisseur.
// Body: { date_eta_ligne?: 'YYYY-MM-DD' | null, qte_annulee_fournisseur?: number }
app.put('/api/stock/bdc/lignes/:id', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const body = req.body || {};
    const patch = {};
    if ('date_eta_ligne' in body) {
      patch.date_eta_ligne = body.date_eta_ligne ? new Date(body.date_eta_ligne).getTime() : null;
    }
    if ('qte_annulee_fournisseur' in body) {
      patch.qte_annulee_fournisseur = Number(body.qte_annulee_fournisseur) || 0;
    }
    const updated = stockDb.updateBdcLigneOverrides(id, patch);
    res.json({ ok: true, ligne: updated });
  } catch (err) {
    console.error('[Stock] update BDC ligne error:', err.message);
    res.status(400).json({ error: err.message });
  }
});

// Réception — { lignes: [{ligne_id, qte_recue}], date_reception_reelle? }
app.post('/api/stock/bdc/:id/receptionner', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const existing = stockDb.getBdc(id);
    if (!existing) return res.status(404).json({ error: 'BDC introuvable' });
    if (['receptionne', 'annule'].includes(existing.statut)) {
      return res.status(400).json({ error: `Le BDC est déjà ${existing.statut}` });
    }
    const body = req.body || {};
    const lignesInput = Array.isArray(body.lignes) ? body.lignes : [];
    const lignesById = new Map(stockDb.getBdcLignes(id).map(l => [l.id, l]));
    // Reçoit chaque ligne : par défaut qte_recue = qte_commandee, sauf spécifié
    const receivedLignes = [];
    for (const l of lignesById.values()) {
      const override = lignesInput.find(x => Number(x.ligne_id) === l.id);
      const qteRecue = override && Number.isFinite(Number(override.qte_recue))
        ? Math.max(0, Number(override.qte_recue))
        : l.qte_commandee;
      receivedLignes.push({
        sku: l.sku,
        qte_commandee: l.qte_commandee,
        qte_recue: qteRecue,
        pa_unitaire: l.pa_unitaire,
        devise: l.devise,
      });
    }
    stockDb.replaceBdcLignes(id, receivedLignes);
    stockDb.updateBdcMeta(id, {
      statut: 'receptionne',
      date_reception_reelle: body.date_reception_reelle ? new Date(body.date_reception_reelle).getTime() : Date.now(),
    });
    res.json({ ok: true, bdc: enrichBdc(stockDb.getBdc(id)) });
  } catch (err) {
    console.error('[Stock] BDC receptionner error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// BDC — Export / Import xlsx
// ============================================================

const stockXlsxIo = require('./stock/xlsx-io');

const BDC_XLSX_HEADERS = [
  { key: 'sku', label: 'SKU' },
  { key: 'ean_13', label: 'EAN 13' },
  { key: 'nom_court', label: 'Nom du produit' },
  { key: 'shopify_variant_title', label: 'Nom de la variante' },
  { key: 'qte_commandee', label: 'Qté à commander' },
  { key: 'pa_unitaire', label: 'PA unitaire (€)' }, // libellé remplacé par la devise de la commande à l'export d'un BDC
];

// Template vide (colonnes uniquement + une ligne d'exemple commentée en gris ?)
app.get('/api/stock/bdc/template-xlsx', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const buffer = stockXlsxIo.rowsToBuffer('Commande fournisseur', BDC_XLSX_HEADERS, []);
    const filename = `bandit-commande-template-${new Date().toISOString().slice(0, 10)}.xlsx`;
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.send(buffer);
  } catch (err) {
    console.error('[Stock] template xlsx error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Propositions moteur exportées en xlsx — soit toutes (unassigned), soit pour un fournisseur
// ?fournisseur_id=X pour filtrer, ?niveaux=RUPTURE,CRITIQUE pour restreindre
app.get('/api/stock/bdc/propositions-xlsx', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const fournisseurId = req.query.fournisseur_id ? Number(req.query.fournisseur_id) : null;
    const niveauxFilter = req.query.niveaux
      ? new Set(String(req.query.niveaux).split(',').map(s => s.trim()).filter(Boolean))
      : new Set(['RUPTURE', 'CRITIQUE', 'URGENT', 'A_COMMANDER']);
    const report = stockMoteur.runAll({ dryRun: true });
    const rows = [];
    for (const d of report.details) {
      if (!niveauxFilter.has(d.niveau)) continue;
      if (!(d.proposition_qte > 0)) continue;
      const ref = stockDb.getReferentielSku(d.sku);
      if (!ref) continue;
      if (fournisseurId != null && ref.fournisseur_defaut_id !== fournisseurId) continue;
      if (fournisseurId == null && ref.fournisseur_defaut_id != null) continue; // "sans fournisseur" seul
      rows.push({
        sku: d.sku,
        ean_13: ref.ean_13,
        nom_court: ref.nom_court,
        shopify_variant_title: ref.shopify_variant_title,
        qte_commandee: d.proposition_qte,
        pa_unitaire: ref.pa_vs != null ? ref.pa_vs : ref.pa_dernier,
      });
    }
    const suffix = fournisseurId
      ? `fournisseur-${fournisseurId}`
      : 'sans-fournisseur';
    const filename = `bandit-propositions-${suffix}-${new Date().toISOString().slice(0, 10)}.xlsx`;
    const buffer = stockXlsxIo.rowsToBuffer('Propositions moteur', BDC_XLSX_HEADERS, rows);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.send(buffer);
  } catch (err) {
    console.error('[Stock] propositions xlsx error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Route déplacée depuis plus haut : DOIT être après les routes statiques
// (template-xlsx, propositions-xlsx) pour ne pas capturer leurs segments comme :id.
app.get('/api/stock/bdc/:id', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const bdc = stockDb.getBdc(Number(req.params.id));
    if (!bdc) return res.status(404).json({ error: 'BDC introuvable' });
    res.json(enrichBdc(bdc));
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Export xlsx d'un BDC existant (pour envoi manuel au fournisseur)
app.get('/api/stock/bdc/:id/export-xlsx', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const bdc = stockDb.getBdc(id);
    if (!bdc) return res.status(404).json({ error: 'BDC introuvable' });
    const enriched = enrichBdc(bdc);
    const rows = enriched.lignes.map(l => ({
      sku: l.sku,
      ean_13: l.ean_13,
      nom_court: l.nom_court,
      shopify_variant_title: l.shopify_variant_title,
      qte_commandee: l.qte_commandee,
      pa_unitaire: l.pa_unitaire,
    }));
    const devBdc = stockFx.normDevise(bdc.devise) || 'EUR';
    const headers = BDC_XLSX_HEADERS.map(h => (h.key === 'pa_unitaire' ? { ...h, label: `PA unitaire (${stockFx.DEVISES[devBdc].symbole} ${devBdc})` } : h));
    const buffer = stockXlsxIo.rowsToBuffer(bdc.numero, headers, rows);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${bdc.numero}.xlsx"`);
    res.send(buffer);
  } catch (err) {
    console.error('[Stock] BDC export xlsx error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ---- CSV fournisseur (format ELVETIS et similaires) ----
const stockCsvImport = require('./stock/csv-import-fournisseur');

// Étape 1 : preview — parse le CSV et retourne le résultat sans rien créer.
app.post('/api/stock/bdc/parse-csv-fournisseur', stockUpload.single('csv'), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    if (!req.file) return res.status(400).json({ error: 'Fichier CSV manquant (champ multipart: csv)' });
    // Détecte encodage : utf-8 par défaut, tente latin1 en fallback si accents cassés.
    let text = req.file.buffer.toString('utf-8');
    if (text.includes('�')) text = req.file.buffer.toString('latin1');
    const parsed = stockCsvImport.parseFournisseurCsv(text);
    // Enrichit chaque ligne avec les infos nécessaires à l'affichage :
    // stock_actuel (couverture immédiate), fournisseur_defaut (pour créer un BDC
    // fournisseur intégral), et pa_vs (valorisation).
    const fournisseursById = {};
    for (const f of stockDb.listFournisseurs()) fournisseursById[f.id] = f;
    let coverageQte = 0, totalQte = 0, coverageVal = 0, totalVal = 0;
    for (const r of parsed.rows || []) {
      if (!r.in_referentiel) continue;
      const ref = stockDb.getReferentielSku(r.sku);
      if (!ref) continue;
      const stock = (stockDb.getStockActuel(r.sku) || {}).stock_dispo || 0;
      const pa = ref.pa_vs != null ? ref.pa_vs : (ref.pa_dernier != null ? ref.pa_dernier : null);
      const fournisseur = ref.fournisseur_defaut_id ? fournisseursById[ref.fournisseur_defaut_id] : null;
      const qteCouv = Math.min(stock, r.qte_commandee);
      r.stock_actuel = stock;
      r.pa_vs = pa;
      r.fournisseur_defaut_id = ref.fournisseur_defaut_id || null;
      r.fournisseur_defaut_nom = fournisseur ? fournisseur.nom : null;
      r.stock_couverture_qte = qteCouv;
      r.stock_couverture_pct = r.qte_commandee > 0 ? Math.round((qteCouv / r.qte_commandee) * 100) : 0;
      totalQte += r.qte_commandee;
      coverageQte += qteCouv;
      if (pa != null) {
        totalVal += r.qte_commandee * pa;
        coverageVal += qteCouv * pa;
      }
    }
    parsed.stock_coverage = {
      total_qte: totalQte,
      couvert_qte: coverageQte,
      pct_qte: totalQte > 0 ? Math.round((coverageQte / totalQte) * 100) : 0,
      total_val: Number(totalVal.toFixed(2)),
      couvert_val: Number(coverageVal.toFixed(2)),
      pct_val: totalVal > 0 ? Math.round((coverageVal / totalVal) * 100) : 0,
    };
    res.json(parsed);
  } catch (err) {
    console.error('[Stock] parse CSV fournisseur error:', err.message);
    res.status(400).json({ error: err.message });
  }
});

// Étape 2 : confirm — crée une COMMANDE DISTRIBUTEUR (statut a_livrer).
// Une commande distributeur = commande QUE Bandit REÇOIT d'un distributeur B2B
// (ex: ELVETIS). La qté SORT du stock à date_livraison_prevue → AUGMENTE les
// besoins en stock (contraire d'un BDC fournisseur).
// Body: { distributeur_nom, numero_externe?, date_reception_commande?, date_livraison_prevue?, notes?, lignes: [{sku, qte_commandee, pv_unitaire?}] }
app.post('/api/stock/commandes-distributeur/create-from-csv', express.json({ limit: '2mb' }), async (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const body = req.body || {};
    const distributeurNom = body.distributeur_nom ? String(body.distributeur_nom).trim() : '';
    if (!distributeurNom) return res.status(400).json({ error: 'distributeur_nom requis' });
    if (!Array.isArray(body.lignes) || body.lignes.length === 0) {
      return res.status(400).json({ error: 'Au moins une ligne requise' });
    }
    const lignesValides = [];
    const rejetes = [];
    for (const l of body.lignes) {
      const sku = l.sku ? String(l.sku).trim() : '';
      if (!sku) continue;
      const ref = stockDb.getReferentielSku(sku);
      if (!ref) { rejetes.push(sku); continue; }
      const qte = Number(l.qte_commandee);
      if (!Number.isFinite(qte) || qte <= 0) { rejetes.push(sku + ' (qté invalide)'); continue; }
      lignesValides.push({
        sku,
        qte_commandee: qte,
        qte_livree: 0,
        pv_unitaire: l.pv_unitaire != null ? Number(l.pv_unitaire) : null,
        devise: body.devise || 'EUR',
      });
    }
    if (lignesValides.length === 0) {
      return res.status(400).json({ error: 'Aucune ligne valide après filtrage', rejetes });
    }
    const created = stockDb.createCommandeDistributeur({
      distributeur_nom: distributeurNom,
      numero_externe: body.numero_externe || null,
      date_reception_commande: body.date_reception_commande ? new Date(body.date_reception_commande).getTime() : Date.now(),
      date_livraison_prevue: body.date_livraison_prevue ? new Date(body.date_livraison_prevue).getTime() : null,
      statut: 'a_livrer',
      notes: body.notes || (body.numero_externe ? `Import CSV — n° distributeur : ${body.numero_externe}` : 'Import CSV distributeur'),
      lignes: lignesValides,
    });
    res.json({
      ok: true,
      commande_id: created.id,
      numero_interne: created.numero_interne,
      distributeur_nom: distributeurNom,
      lignes_creees: lignesValides.length,
      lignes_rejetees: rejetes,
    });
  } catch (err) {
    console.error('[Stock] create commande distributeur from CSV error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ---- Commandes distributeur CRUD ----

// Liste (filtres statut optionnels)
app.get('/api/stock/commandes-distributeur', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const statuts = req.query.statuts ? String(req.query.statuts).split(',').map(s => s.trim()).filter(Boolean) : null;
    const items = statuts ? stockDb.listCommandesDistributeurByStatut(statuts) : stockDb.listCommandesDistributeur();
    const enriched = items.map(c => {
      const lignes = stockDb.getCommandeDistributeurLignes(c.id);
      return {
        ...c,
        nb_lignes: lignes.length,
        total_qte_commandee: lignes.reduce((s, l) => s + (l.qte_commandee || 0), 0),
        total_qte_livree: lignes.reduce((s, l) => s + (l.qte_livree || 0), 0),
      };
    });
    res.json({ total: enriched.length, items: enriched });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Détail enrichi (avec lignes + info référentiel)
app.get('/api/stock/commandes-distributeur/:id', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const cmd = stockDb.getCommandeDistributeur(Number(req.params.id));
    if (!cmd) return res.status(404).json({ error: 'Commande introuvable' });
    const lignes = stockDb.getCommandeDistributeurLignes(cmd.id).map(l => {
      const ref = stockDb.getReferentielSku(l.sku);
      return {
        ...l,
        nom_court: ref ? ref.nom_court : null,
        ean_13: ref ? ref.ean_13 : null,
        image_url: ref ? ref.image_url : null,
      };
    });
    res.json({
      ...cmd,
      lignes,
      nb_lignes: lignes.length,
      total_qte_commandee: lignes.reduce((s, l) => s + (l.qte_commandee || 0), 0),
      total_qte_livree: lignes.reduce((s, l) => s + (l.qte_livree || 0), 0),
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Update meta (statut, dates, notes)
app.put('/api/stock/commandes-distributeur/:id', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const cur = stockDb.getCommandeDistributeur(id);
    if (!cur) return res.status(404).json({ error: 'Commande introuvable' });
    const body = req.body || {};
    const patch = {};
    if (body.distributeur_nom !== undefined) patch.distributeur_nom = String(body.distributeur_nom).trim();
    if (body.numero_externe !== undefined) patch.numero_externe = body.numero_externe;
    if (body.date_reception_commande !== undefined) patch.date_reception_commande = body.date_reception_commande ? new Date(body.date_reception_commande).getTime() : null;
    if (body.date_livraison_prevue !== undefined) patch.date_livraison_prevue = body.date_livraison_prevue ? new Date(body.date_livraison_prevue).getTime() : null;
    if (body.date_livraison_reelle !== undefined) patch.date_livraison_reelle = body.date_livraison_reelle ? new Date(body.date_livraison_reelle).getTime() : null;
    if (body.statut !== undefined) {
      if (!stockDb.CD_STATUTS.includes(body.statut)) return res.status(400).json({ error: `Statut invalide: ${body.statut}` });
      patch.statut = body.statut;
    }
    if (body.notes !== undefined) patch.notes = body.notes;
    stockDb.updateCommandeDistributeurMeta(id, patch);
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Marquer comme livrée (statut -> livree, qte_livree = qte_commandee sur toutes les lignes)
app.post('/api/stock/commandes-distributeur/:id/marquer-livree', express.json(), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const dateLiv = req.body && req.body.date_livraison_reelle ? new Date(req.body.date_livraison_reelle).getTime() : null;
    stockDb.marquerCommandeDistributeurLivree(id, dateLiv);
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Annuler
app.post('/api/stock/commandes-distributeur/:id/annuler', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    stockDb.updateCommandeDistributeurMeta(Number(req.params.id), { statut: 'annulee' });
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Parse un xlsx uploadé et retourne les lignes détectées (aperçu avant création de BDC)
// Multipart: field 'xlsx'. Retourne { rows: [{sku, qte, pa, ...}], warnings: [...] }
app.post('/api/stock/bdc/parse-xlsx', stockUpload.single('xlsx'), (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    if (!req.file) return res.status(400).json({ error: 'Fichier xlsx manquant (champ multipart: xlsx)' });
    const parsed = stockXlsxIo.readBufferSheetRaw(req.file.buffer);
    const rawRows = parsed.rows || [];
    if (rawRows.length < 2) return res.status(400).json({ error: 'Fichier vide ou sans données' });

    // Détecte les colonnes par nom (header row = rawRows[0]) — cherche des matches insensibles à la casse.
    const header = rawRows[0].map(h => (h == null ? '' : String(h).trim().toLowerCase()));
    const findCol = (patterns) => {
      for (let i = 0; i < header.length; i++) {
        if (patterns.some(p => header[i].includes(p))) return i;
      }
      return -1;
    };
    const colSku = findCol(['sku', 'code']);
    const colEan = findCol(['ean']);
    const colNom = findCol(['nom du produit', 'nom produit', 'désignation', 'designation']);
    const colVariante = findCol(['variante']);
    const colQte = findCol(['qté', 'qte', 'quantité', 'quantite']);
    const colPa = findCol(['pa unitaire', 'pa', 'prix']);

    if (colSku === -1) {
      return res.status(400).json({
        error: 'Colonne SKU introuvable dans le xlsx. Assure-toi que la première ligne contient les en-têtes: SKU, EAN, Nom, Variante, Qté, PA.',
        availableSheets: parsed.availableSheets,
        detectedHeader: header,
      });
    }
    if (colQte === -1) {
      return res.status(400).json({
        error: 'Colonne "Qté à commander" introuvable dans le xlsx.',
        detectedHeader: header,
      });
    }

    const rows = [];
    const warnings = [];
    for (let i = 1; i < rawRows.length; i++) {
      const r = rawRows[i];
      if (!r) continue;
      const sku = stockXlsxIo.toStr(r[colSku]);
      if (!sku) continue;
      const qte = stockXlsxIo.toInt(r[colQte]);
      if (qte == null || qte <= 0) {
        warnings.push(`Ligne ${i + 1} SKU ${sku}: qté invalide ou nulle, ignorée`);
        continue;
      }
      const ref = stockDb.getReferentielSku(sku);
      const pa = colPa >= 0 ? stockXlsxIo.toNumber(r[colPa]) : null;
      rows.push({
        sku,
        qte_commandee: qte,
        pa_unitaire: pa != null ? pa : (ref ? (ref.pa_vs != null ? ref.pa_vs : ref.pa_dernier) : null),
        pa_depuis_referentiel: pa == null && !!ref, // prix de référence en € (à convertir si la commande est en $)
        ean_13: colEan >= 0 ? stockXlsxIo.toStr(r[colEan]) : (ref ? ref.ean_13 : null),
        nom_court: colNom >= 0 ? stockXlsxIo.toStr(r[colNom]) : (ref ? ref.nom_court : null),
        shopify_variant_title: colVariante >= 0 ? stockXlsxIo.toStr(r[colVariante]) : (ref ? ref.shopify_variant_title : null),
        in_referentiel: !!ref,
      });
      if (!ref) warnings.push(`Ligne ${i + 1} SKU ${sku}: SKU inconnu du référentiel, sera rejeté à la création du BDC`);
    }

    res.json({
      sheetName: parsed.sheetName,
      availableSheets: parsed.availableSheets,
      rowsCount: rows.length,
      warnings,
      rows,
    });
  } catch (err) {
    console.error('[Stock] BDC parse xlsx error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Annulation
app.post('/api/stock/bdc/:id/annuler', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const id = Number(req.params.id);
    const existing = stockDb.getBdc(id);
    if (!existing) return res.status(404).json({ error: 'BDC introuvable' });
    if (existing.statut === 'receptionne') return res.status(400).json({ error: 'Impossible d\'annuler un BDC déjà réceptionné' });
    stockDb.updateBdcMeta(id, { statut: 'annule' });
    res.json({ ok: true, bdc: enrichBdc(stockDb.getBdc(id)) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Synthèse par famille × animal : nb SKU, stock, ventes, alertes, propositions.
// Utilisé par la vue Prévisionnel pour un overview compact.
app.get('/api/stock/synthese-familles', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const report = stockMoteur.runAll({ dryRun: true });
    // Index refs by SKU for stock + PA
    const refs = stockDb.listReferentielActif();
    const refBySku = {};
    refs.forEach(r => { refBySku[r.sku] = r; });
    // Stock actuel
    const stockBySku = {};
    stockDb.listStockActuel().forEach(s => { stockBySku[s.sku] = s.stock_dispo || 0; });
    // Ventes 3 derniers mois complets — depuis stock_previsions_mensuelles
    const now = new Date();
    const currentY = now.getUTCFullYear(), currentM = now.getUTCMonth() + 1;
    const recentYms = new Set();
    for (let i = 1; i <= 3; i++) {
      let y = currentY, m = currentM - i;
      while (m <= 0) { m += 12; y -= 1; }
      recentYms.add(`${y}-${String(m).padStart(2, '0')}`);
    }
    const salesLastQuarterBySku = {};
    for (const p of stockDb.listAllPrevisions()) {
      const ym = `${p.annee}-${String(p.mois).padStart(2, '0')}`;
      if (!recentYms.has(ym)) continue;
      salesLastQuarterBySku[p.sku] = (salesLastQuarterBySku[p.sku] || 0) + (p.ventes_reelles || 0);
    }
    // Params famille (pour afficher les overrides)
    const paramByFam = {};
    stockDb.listParametresFamille().forEach(f => {
      paramByFam[`${f.famille}|${f.animal}`] = f;
    });
    // Group by famille × animal
    const groups = {};
    for (const ref of refs) {
      const key = `${ref.famille || '(sans)'}|${ref.animal || '(sans)'}`;
      if (!groups[key]) {
        groups[key] = {
          famille: ref.famille || '(sans)',
          animal: ref.animal || '(sans)',
          nb_sku: 0,
          stock_total: 0,
          stock_valeur: 0,
          ventes_3m_total: 0,
          alertes: { RUPTURE: 0, CRITIQUE: 0, URGENT: 0, A_COMMANDER: 0, DONNEE_MANQUANTE: 0, OK: 0 },
          proposition_qte: 0,
          proposition_montant: 0,
          param: paramByFam[key] || null,
        };
      }
      const g = groups[key];
      g.nb_sku++;
      const stk = stockBySku[ref.sku] || 0;
      g.stock_total += stk;
      const pa = ref.pa_vs != null ? ref.pa_vs : ref.pa_dernier;
      if (pa != null) g.stock_valeur += stk * pa;
      g.ventes_3m_total += salesLastQuarterBySku[ref.sku] || 0;
    }
    // Overlay avec les alertes du moteur
    for (const d of report.details) {
      const key = `${d.famille || '(sans)'}|${d.animal || '(sans)'}`;
      const g = groups[key];
      if (!g) continue;
      g.alertes[d.niveau] = (g.alertes[d.niveau] || 0) + 1;
      if (d.proposition_qte > 0) {
        g.proposition_qte += d.proposition_qte;
        g.proposition_montant += d.proposition_montant || 0;
      }
    }
    // Convert to array + calcul agrégat ventes mensuelles moyennes
    const items = Object.values(groups).map(g => ({
      ...g,
      ventes_mensuelles_moyennes: Math.round(g.ventes_3m_total / 3),
      stock_valeur: Number(g.stock_valeur.toFixed(2)),
      proposition_montant: Number(g.proposition_montant.toFixed(2)),
    })).sort((a, b) => b.proposition_montant - a.proposition_montant);
    res.json({
      today: report.today,
      byNiveau: report.byNiveau,
      familles: items,
    });
  } catch (err) {
    console.error('[Stock] synthese-familles error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Alertes enrichies — moteur.runAll + join ref + fournisseur, groupé par fournisseur.
// Utilisé par la vue Alertes UI (/stock.html).
// ?includeOk=1 pour inclure les SKU OK (par défaut exclus).
// ?niveaux=RUPTURE,CRITIQUE pour filtrer.
// ============================================================
// SAV — Dashboard restock (auth Basic via htpasswd env vars)
// Expose la liste des SKU actifs avec info restock à venir pour
// permettre aux opérateurs SAV de répondre "quand est-ce que le
// produit revient en stock ?".
// ============================================================
app.get('/api/sav/restock', (req, res) => {
  // Middleware savBasicAuth déjà appliqué en amont
  try {
    const now = Date.now();
    const in60days = now + 60 * 86400 * 1000;
    const refs = stockDb.listReferentielActif();
    const stockBySku = {};
    stockDb.listStockActuel().forEach(s => { stockBySku[s.sku] = s.stock_dispo || 0; });
    const items = [];
    for (const ref of refs) {
      const stock = stockBySku[ref.sku] || 0;
      const bdcLignes = stockDb.getEnCoursForSku(ref.sku);
      // Filtre les lignes utiles (qte_utile > 0) et calcule ETA effective
      const utileLignes = bdcLignes.map(l => {
        const utile = Math.max(0, (l.qte_commandee || 0) - (l.qte_annulee_fournisseur || 0) - (l.qte_recue || 0));
        const etaRaw = l.date_eta_ligne || l.date_eta;
        const etaMs = etaRaw ? new Date(etaRaw).getTime() : null;
        return { bdc: l.numero, statut: l.statut, qte_utile: utile, eta: etaMs };
      }).filter(l => l.qte_utile > 0 && l.eta != null);
      // Prochain restock = ETA la plus proche (utile > 0)
      utileLignes.sort((a, b) => a.eta - b.eta);
      const prochain = utileLignes[0] || null;
      // Total restock à 60j = somme des qte_utile dont ETA ≤ today + 60j
      const total60j = utileLignes.filter(l => l.eta <= in60days).reduce((s, l) => s + l.qte_utile, 0);
      items.push({
        sku: ref.sku,
        nom: ref.nom_court || ref.nom_long || '',
        ean_13: ref.ean_13 || null,
        famille: ref.famille || null,
        animal: ref.animal || null,
        image_url: ref.image_url || null,
        stock_actuel: stock,
        prochain_restock: prochain ? {
          date: new Date(prochain.eta).toISOString(),
          qte: prochain.qte_utile,
          bdc: prochain.bdc,
        } : null,
        restock_total_60j: total60j,
        bdc_en_cours_count: utileLignes.length,
      });
    }
    // Tri : rupture d'abord (stock 0), puis stock faible, puis alphabétique
    items.sort((a, b) => {
      if (a.stock_actuel === 0 && b.stock_actuel > 0) return -1;
      if (b.stock_actuel === 0 && a.stock_actuel > 0) return 1;
      if (a.stock_actuel !== b.stock_actuel) return a.stock_actuel - b.stock_actuel;
      return (a.sku || '').localeCompare(b.sku || '');
    });
    res.json({
      today: new Date(now).toISOString(),
      total: items.length,
      en_rupture: items.filter(i => i.stock_actuel === 0).length,
      avec_restock: items.filter(i => i.restock_total_60j > 0).length,
      items,
    });
  } catch (err) {
    console.error('[SAV] restock endpoint error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/stock/alertes/enriched', (req, res) => {
  if (!requireAdmin(req, res)) return;
  try {
    const report = stockMoteur.runAll({ dryRun: true });
    const includeOk = req.query.includeOk === '1';
    const niveauxFilter = req.query.niveaux
      ? new Set(String(req.query.niveaux).split(',').map(s => s.trim()).filter(Boolean))
      : null;

    // Enrichit chaque detail avec ref data + fournisseur
    const fournisseursById = {};
    for (const f of stockDb.listFournisseurs()) fournisseursById[f.id] = f;

    const enriched = [];
    for (const d of report.details) {
      if (!includeOk && d.niveau === 'OK') continue;
      if (niveauxFilter && !niveauxFilter.has(d.niveau)) continue;
      const ref = stockDb.getReferentielSku(d.sku);
      if (!ref) continue;
      const fournisseur = ref.fournisseur_defaut_id ? (fournisseursById[ref.fournisseur_defaut_id] || null) : null;
      // Résumé BDC en cours : total qté utile + ETA la plus proche.
      const bdcLignes = stockDb.getEnCoursForSku(d.sku);
      let bdcQteUtile = 0, bdcEtaMin = null;
      const bdcNumeros = new Set();
      for (const l of bdcLignes) {
        const utile = Math.max(0, (l.qte_commandee || 0) - (l.qte_annulee_fournisseur || 0) - (l.qte_recue || 0));
        if (utile <= 0) continue;
        bdcQteUtile += utile;
        const etaRaw = l.date_eta_ligne || l.date_eta;
        if (etaRaw) {
          const etaMs = new Date(etaRaw).getTime();
          if (bdcEtaMin == null || etaMs < bdcEtaMin) bdcEtaMin = etaMs;
        }
        if (l.numero) bdcNumeros.add(l.numero);
      }
      enriched.push({
        sku: d.sku,
        nom_court: ref.nom_court,
        nom_long: ref.nom_long,
        famille: d.famille,
        animal: d.animal,
        ean_13: ref.ean_13,
        image_url: ref.image_url,
        url_produit: ref.url_produit,
        pa_vs: ref.pa_vs,
        moq: ref.moq,
        colisage: ref.colisage,
        stockActuel: d.stockActuel,
        leadTimeJours: d.leadTimeJours,
        couvertureViseeJours: d.couvertureViseeJours,
        niveau: d.niveau,
        dateRuptureEstimee: d.dateRuptureEstimee,
        proposition_qte: d.proposition_qte,
        proposition_montant: d.proposition_montant,
        // Décomposition — utile pour "Pré-remplir depuis propositions" (web/distrib/2)
        demandeFenetre: d.demandeFenetre,
        sortiesDistribFenetre: d.sortiesDistribFenetre,
        enCoursUtiles: d.enCoursUtiles,
        colisage_effectif: d.colisage,
        moq_effectif: d.moq,
        pa_unitaire: d.pa_unitaire,
        matrice_bg_ref: ref.matrice_bg_ref,
        matrice_bh_ref: ref.matrice_bh_ref,
        fournisseur_id: ref.fournisseur_defaut_id,
        fournisseur_nom: fournisseur ? fournisseur.nom : null,
        // Info BDC en cours : utile pour afficher "🚚 X u arrivée le JJ/MM"
        bdcEnCoursQte: bdcQteUtile,
        bdcEnCoursEta: bdcEtaMin,
        bdcEnCoursNumeros: Array.from(bdcNumeros),
      });
    }

    // Group by fournisseur
    const groups = {};
    for (const item of enriched) {
      const key = item.fournisseur_id ? `f_${item.fournisseur_id}` : 'unassigned';
      if (!groups[key]) {
        groups[key] = {
          fournisseur_id: item.fournisseur_id,
          fournisseur_nom: item.fournisseur_nom || '— Sans fournisseur —',
          items: [],
          totalSkus: 0,
          totalQte: 0,
          totalMontant: 0,
        };
      }
      groups[key].items.push(item);
      groups[key].totalSkus += 1;
      groups[key].totalQte += item.proposition_qte || 0;
      groups[key].totalMontant += item.proposition_montant || 0;
    }
    // Sort groups: assigned first (alpha), unassigned last
    const grouped = Object.values(groups).sort((a, b) => {
      if (!a.fournisseur_id && b.fournisseur_id) return 1;
      if (a.fournisseur_id && !b.fournisseur_id) return -1;
      return (a.fournisseur_nom || '').localeCompare(b.fournisseur_nom || '');
    });
    // Sort items within each group by niveau severity then by rupture date asc
    const NIVEAU_ORDER = { RUPTURE: 0, CRITIQUE: 1, URGENT: 2, A_COMMANDER: 3, DONNEE_MANQUANTE: 4, OK: 5 };
    for (const g of grouped) {
      g.items.sort((a, b) => {
        const na = NIVEAU_ORDER[a.niveau] ?? 99;
        const nb = NIVEAU_ORDER[b.niveau] ?? 99;
        if (na !== nb) return na - nb;
        const da = a.dateRuptureEstimee ? new Date(a.dateRuptureEstimee).getTime() : Infinity;
        const db = b.dateRuptureEstimee ? new Date(b.dateRuptureEstimee).getTime() : Infinity;
        return da - db;
      });
      g.totalMontant = Number(g.totalMontant.toFixed(2));
    }

    // Familles + fournisseurs pour les dropdowns filtres
    const familles = Array.from(new Set(enriched.map(x => x.famille).filter(Boolean))).sort();
    const fournisseurs = Array.from(new Set(grouped.map(g => g.fournisseur_nom))).sort();

    res.json({
      today: report.today,
      byNiveau: report.byNiveau,
      totalActionable: enriched.length,
      totalMontant: Number(enriched.reduce((s, x) => s + (x.proposition_montant || 0), 0).toFixed(2)),
      grouped,
      familles,
      fournisseurs,
    });
  } catch (err) {
    console.error('[Stock] alertes enriched error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
// START
// ============================================================

// ===== Marge / contribution : objectifs en base + routes =====
const objectiveStores = { OBJECTIVES, AMAZON_OBJECTIVES, B2B_OBJECTIVES };
margin.seedObjectives(objectiveStores);
margin.applyObjectivesTo(objectiveStores);
const marginApi = require('./margin-routes').register(app, {
  ensureCached, deleteDailyRows: (days) => cache.deleteDailyRows(days), getNotorietyDailyDeduction, FREELANCE_MONTHLY_COST, formatDate, objectiveStores,
});
require('./engines-routes').register(app, {
  ...marginApi, ensureCached, fetchAmazonSalesMetrics, isAmazonConfigured, fetchAllWonDealsCached, B2B_EXCLUDED_CLIENTS, formatDate, objectiveStores,
  getAmazonAdSpendMonth, fetchAmazonAdSpend, isAmazonAdsConfigured,
  B2B_SOURCES, fetchShopifyOrdersBySource: fetchShopifyOrdersBySourceCached, toParisDate, orderNetSalesHT, hasTag,
});
subscribers.register(app);
// Serveur MCP (pilotage depuis Claude) — actif seulement si MCP_API_KEY est définie.
if (MCP_API_KEY) {
  require('./mcp-server').register(app, { port: PORT, apiKey: MCP_API_KEY, db: cache.getDb() });
  if (mcpOAuth) mcpOAuth.registerAdminRoutes(app); // après le middleware d'auth (req.userRole)
  console.log('[MCP] Serveur MCP actif sur POST /mcp');
} else {
  console.log('[MCP] MCP_API_KEY absente — /mcp désactivé');
}
// Abonnés : synchro incrémentale toutes les 2 h
cron.schedule('17 */2 * * *', () => subscribers.sync().catch(e => console.error('[Subscribers] sync:', e.message)));
// Coûts produit : synchro quotidienne 4h20 (+ au démarrage si jamais fait)
cron.schedule('20 4 * * *', () => margin.syncProductCosts().catch(e => console.error('[Margin] sync coûts:', e.message)));
if (!margin.costStats().lastSync || !margin.costStats().images) setTimeout(() => margin.syncProductCosts().catch(e => console.error('[Margin] sync coûts:', e.message)), 5000);
// Premier démarrage (prod) : les jours déjà en cache n'ont pas de lignes de marge → re-téléchargement des 60 derniers jours
if (margin.countOrders() === 0) setTimeout(async () => {
  try {
    const end = new Date(); const start = new Date(); start.setDate(start.getDate() - 59);
    const days = marginApi.daysBetween(formatDate(start), formatDate(end));
    console.log(`[Margin] Backfill initial de ${days.length} jours…`);
    cache.deleteDailyRows(days); await ensureCached(formatDate(start), formatDate(end));
    console.log(`[Margin] Backfill terminé : ${margin.countOrders()} commandes`);
  } catch (e) { console.error('[Margin] backfill initial:', e.message); }
}, 20000);
// Pub Amazon : relevé des rapports en attente toutes les 2 min, demande pour le mois courant toutes les 2 h, clôture du mois précédent le 2 et le 5
cron.schedule('*/2 * * * *', () => pollAmazonAdReports());
// Drive : retente les dossiers/documents non synchronisés toutes les 10 min
cron.schedule('*/10 * * * *', () => stockDrive.syncPending().catch(e => console.error('[Drive] syncPending:', e.message)));
cron.schedule('40 */2 * * *', () => { if (isAmazonAdsConfigured()) refreshAmazonAdSpend(); });
cron.schedule('50 5 2,5 * *', () => { if (!isAmazonAdsConfigured()) return; const d = new Date(); d.setDate(0); refreshAmazonAdSpendMonth(formatDate(d).slice(0, 7)).catch(e => console.error('[Amazon Ads] mois précédent:', e.message)); });
// Flux live : rafraîchit les 2 derniers jours toutes les 3 minutes (nouvelles commandes → événements)
cron.schedule('*/3 * * * *', async () => {
  try { const today = formatDate(new Date()); const y = new Date(); y.setDate(y.getDate() - 1); cache.deleteDailyRows([formatDate(y), today]); await ensureCached(formatDate(y), today); margin.pruneEvents(14); }
  catch (e) { console.error('[Margin] refresh live:', e.message); }
});

app.listen(PORT, () => {
  console.log(`Bandit Acquisition Dashboard running on http://localhost:${PORT}`);
  console.log(`Daily report scheduled at 00:01 (Europe/Paris)`);

  // Preload SQLite cache into RAM (last 90 days + Amazon data + ancillary caches)
  try {
    const loaded = cache.preload({ days: 90 });
    console.log(`[Cache] Preloaded ${loaded.days} days, ${loaded.amazonMonths} Amazon months in ${loaded.elapsedMs}ms`);
  } catch (err) {
    console.error('[Cache] Preload error (non-fatal):', err.message);
  }

  // Refresh Amazon Ad spend on startup (background)
  if (isAmazonAdsConfigured()) {
    console.log('[Amazon Ads] Starting initial ad spend refresh...');
    refreshAmazonAdSpend();
  }

  // Check Meta token health (background, non-fatal). Log un warning explicite
  // si le token est invalide/expiré (code 190) et affiche l'expiration réelle
  // via /debug_token. Voir META_BACKFILL_VALIDATION.md > Token.
  if (process.env.META_ACCESS_TOKEN) {
    metaSync.checkTokenHealth().catch(err => {
      console.warn('[meta-sync] Token health check failed non-fatally:', err.message);
    });
  }
});
