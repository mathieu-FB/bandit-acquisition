// ============================================================
// ABONNÉS — synchro complète Recharge (abonnements + charges) et métriques :
// MRR, churn mensuel, cohortes de rétention, paiements en échec.
// ============================================================
const cache = require('./cache');

let db = null, st = null;
const BASE = 'https://api.rechargeapps.com';
const SCHEMA = `
CREATE TABLE IF NOT EXISTS margin_recharge_subs (
  id TEXT PRIMARY KEY, customer_id TEXT, status TEXT, created_at TEXT, cancelled_at TEXT, product_title TEXT, sku TEXT,
  price REAL, quantity INTEGER, interval_unit TEXT, interval_freq INTEGER, charge_freq INTEGER, cancellation_reason TEXT, updated_at TEXT, synced_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_mrs_status ON margin_recharge_subs(status);
CREATE INDEX IF NOT EXISTS idx_mrs_created ON margin_recharge_subs(created_at);
CREATE TABLE IF NOT EXISTS margin_recharge_charges (
  id TEXT PRIMARY KEY, customer_id TEXT, status TEXT, scheduled_at TEXT, processed_at TEXT, total REAL, error TEXT, subscription_ids TEXT, synced_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_mrc_status ON margin_recharge_charges(status);
CREATE TABLE IF NOT EXISTS margin_recharge_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
`;

function init() {
  db = cache.getDb(); db.exec(SCHEMA);
  st = {
    upsertSub: db.prepare(`INSERT INTO margin_recharge_subs(id, customer_id, status, created_at, cancelled_at, product_title, sku, price, quantity, interval_unit, interval_freq, charge_freq, cancellation_reason, updated_at, synced_at)
      VALUES (@id, @customer_id, @status, @created_at, @cancelled_at, @product_title, @sku, @price, @quantity, @interval_unit, @interval_freq, @charge_freq, @cancellation_reason, @updated_at, @synced_at)
      ON CONFLICT(id) DO UPDATE SET customer_id = excluded.customer_id, status = excluded.status, created_at = excluded.created_at, cancelled_at = excluded.cancelled_at, product_title = excluded.product_title, sku = excluded.sku,
        price = excluded.price, quantity = excluded.quantity, interval_unit = excluded.interval_unit, interval_freq = excluded.interval_freq, charge_freq = excluded.charge_freq, cancellation_reason = excluded.cancellation_reason, updated_at = excluded.updated_at, synced_at = excluded.synced_at`),
    upsertCharge: db.prepare(`INSERT INTO margin_recharge_charges(id, customer_id, status, scheduled_at, processed_at, total, error, subscription_ids, synced_at)
      VALUES (@id, @customer_id, @status, @scheduled_at, @processed_at, @total, @error, @subscription_ids, @synced_at)
      ON CONFLICT(id) DO UPDATE SET status = excluded.status, scheduled_at = excluded.scheduled_at, processed_at = excluded.processed_at, total = excluded.total, error = excluded.error, subscription_ids = excluded.subscription_ids, synced_at = excluded.synced_at`),
    allSubs: db.prepare(`SELECT * FROM margin_recharge_subs`),
    meta: db.prepare(`SELECT value FROM margin_recharge_meta WHERE key = ?`),
    setMeta: db.prepare(`INSERT INTO margin_recharge_meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`),
    failed: db.prepare(`SELECT c.*, (SELECT product_title FROM margin_recharge_subs s WHERE instr(c.subscription_ids, s.id) > 0 LIMIT 1) AS product_title FROM margin_recharge_charges c WHERE status IN ('error','ERROR','failed') ORDER BY scheduled_at DESC LIMIT 100`),
    countSubs: db.prepare(`SELECT COUNT(*) AS n, SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END) AS active FROM margin_recharge_subs`),
  };
  console.log('[Subscribers] Initialized');
}

function headers() { return { 'X-Recharge-Access-Token': process.env.RECHARGE_API_TOKEN, 'X-Recharge-Version': '2021-11', 'Content-Type': 'application/json' }; }
function nextCursor(res, json) {
  const link = res.headers.get('link');
  if (link) { const m = link.match(/<[^>]*[?&]cursor=([^&>]+)[^>]*>;\s*rel="next"/); if (m) return decodeURIComponent(m[1]); }
  return json && json.next_cursor ? json.next_cursor : null;
}
async function pageAll(resource, params, key, maxPages = 80) {
  const out = []; let cursor = null;
  for (let i = 0; i < maxPages; i++) {
    const qs = new URLSearchParams(cursor ? { limit: '250', cursor } : { limit: '250', ...params });
    const res = await fetch(`${BASE}/${resource}?${qs}`, { headers: headers() });
    if (res.status === 429) { await new Promise(r => setTimeout(r, 2000)); i--; continue; }
    if (!res.ok) throw new Error(`Recharge ${resource} ${res.status}: ${(await res.text()).slice(0, 200)}`);
    const json = await res.json();
    const items = json[key] || [];
    out.push(...items);
    cursor = nextCursor(res, json);
    if (!cursor || items.length === 0) break;
  }
  return out;
}
const sd = v => (v ? String(v).replace(' ', 'T').slice(0, 19) : null);

async function sync({ full } = {}) {
  if (!process.env.RECHARGE_API_TOKEN) return { error: 'Recharge non configuré' };
  const now = Date.now();
  const lastRow = st.meta.get('last_sync'); const last = lastRow ? lastRow.value : null;
  const params = full || !last ? {} : { updated_at_min: last.slice(0, 19) };
  const subs = await pageAll('subscriptions', params, 'subscriptions');
  const tx = db.transaction(list => { for (const s of list) st.upsertSub.run({
    id: String(s.id), customer_id: s.customer_id != null ? String(s.customer_id) : null, status: (s.status || '').toLowerCase(), created_at: sd(s.created_at), cancelled_at: sd(s.cancelled_at),
    product_title: s.product_title || null, sku: s.sku || null, price: parseFloat(s.price || 0), quantity: parseInt(s.quantity || 1), interval_unit: s.order_interval_unit || null,
    interval_freq: parseInt(s.order_interval_frequency || 1), charge_freq: parseInt(s.charge_interval_frequency || s.order_interval_frequency || 1), cancellation_reason: s.cancellation_reason || null, updated_at: sd(s.updated_at), synced_at: now,
  }); });
  tx(subs);
  // charges en échec + charges à venir (30 j) + charges réussies récentes (90 j) pour le revenu réel
  let charges = [];
  try {
    const since = new Date(Date.now() - 90 * 86400000).toISOString().slice(0, 10);
    const [err, ok] = await Promise.all([pageAll('charges', { status: 'error' }, 'charges', 20), pageAll('charges', { status: 'success', processed_at_min: since }, 'charges', 60)]);
    charges = [...err, ...ok];
    const tx2 = db.transaction(list => { for (const c of list) st.upsertCharge.run({
      id: String(c.id), customer_id: c.customer_id != null ? String(c.customer_id) : null, status: (c.status || '').toLowerCase(), scheduled_at: sd(c.scheduled_at), processed_at: sd(c.processed_at),
      total: parseFloat(c.total_price || c.total || 0), error: c.error || (c.error_type || null), subscription_ids: (c.line_items || []).map(li => li.subscription_id).filter(Boolean).join(','), synced_at: now,
    }); });
    tx2(charges);
  } catch (e) { console.warn('[Subscribers] charges:', e.message); }
  st.setMeta.run('last_sync', new Date(now).toISOString());
  console.log(`[Subscribers] ${subs.length} abonnements, ${charges.length} charges synchronisés (${full || !last ? 'complet' : 'incrémental'})`);
  return { subscriptions: subs.length, charges: charges.length, mode: full || !last ? 'full' : 'incremental' };
}

function categoryOf(title) {
  const l = (title || '').toLowerCase();
  if (l.includes('litière') || l.includes('litiere') || l.includes('sacs') || l.includes('cartouche')) return 'Litière';
  if (l.includes('box jouet')) return 'Box Jouet';
  if (l.includes('fontaine') || l.includes('filtr')) return 'Fontaines & Filtres';
  if (l.includes('parasit')) return 'APE (antiparasitaires)';
  if (l.includes('croquette')) return 'Croquettes';
  return 'Autre';
}
function monthlyValue(s) {
  const unit = (s.interval_unit || 'month').toLowerCase(); const f = Math.max(1, s.charge_freq || s.interval_freq || 1);
  const days = unit.startsWith('day') ? f : unit.startsWith('week') ? 7 * f : 30.4 * f;
  return (s.price || 0) * (s.quantity || 1) * (30.4 / days) / 1.2; // HT
}

function metrics() {
  const subs = st.allSubs.all();
  const active = subs.filter(s => s.status === 'active');
  const nowD = new Date(); const ym = d => d.slice(0, 7);
  const curMonth = nowD.toISOString().slice(0, 7);
  const months = []; for (let i = 11; i >= 0; i--) { const d = new Date(nowD.getFullYear(), nowD.getMonth() - i, 1); months.push(d.toISOString().slice(0, 7)); }
  // MRR et répartition
  const mrr = active.reduce((s, x) => s + monthlyValue(x), 0);
  const byCat = {}, byProduct = {};
  for (const s of active) { const c = categoryOf(s.product_title); byCat[c] = byCat[c] || { count: 0, mrr: 0 }; byCat[c].count++; byCat[c].mrr += monthlyValue(s); byProduct[s.product_title || 'Inconnu'] = (byProduct[s.product_title || 'Inconnu'] || 0) + 1; }
  // flux mensuel : nouveaux / résiliés / actifs fin de mois, churn
  const monthly = months.map(mk => {
    const created = subs.filter(s => s.created_at && ym(s.created_at) === mk).length;
    const cancelled = subs.filter(s => s.cancelled_at && ym(s.cancelled_at) === mk).length;
    const endOf = `${mk}-31`;
    const activeEnd = subs.filter(s => s.created_at && s.created_at.slice(0, 10) <= endOf && (!s.cancelled_at || s.cancelled_at.slice(0, 10) > endOf) && s.status !== 'expired').length;
    const activeStart = activeEnd - created + cancelled;
    return { month: mk, created, cancelled, active_end: activeEnd, churn_pct: activeStart > 0 ? cancelled / activeStart * 100 : 0, net: created - cancelled };
  });
  // cohortes (mois de création) : rétention M1..M6 = encore actif k mois après
  const cohorts = months.slice(-9, -1).map(mk => {
    const members = subs.filter(s => s.created_at && ym(s.created_at) === mk);
    const start = new Date(mk + '-01T00:00:00');
    const ret = [];
    for (let k = 0; k <= 6; k++) {
      const at = new Date(start.getFullYear(), start.getMonth() + k + 1, 0); // fin du mois k
      if (at > nowD) { ret.push(null); continue; }
      const iso = at.toISOString().slice(0, 10);
      const alive = members.filter(s => !s.cancelled_at || s.cancelled_at.slice(0, 10) > iso).length;
      ret.push(members.length ? Math.round(alive / members.length * 1000) / 10 : null);
    }
    return { month: mk, size: members.length, retention: ret };
  });
  const byCatCohort = {};
  for (const cat of Object.keys(byCat)) {
    const members = subs.filter(s => categoryOf(s.product_title) === cat && s.created_at && s.created_at.slice(0, 7) >= months[0] && s.created_at.slice(0, 7) <= months[months.length - 7]);
    const at6 = (s) => { const d = new Date(s.created_at); d.setMonth(d.getMonth() + 6); return d; };
    const eligible = members.filter(s => at6(s) <= nowD);
    const alive = eligible.filter(s => !s.cancelled_at || new Date(s.cancelled_at) > at6(s)).length;
    byCatCohort[cat] = eligible.length ? Math.round(alive / eligible.length * 100) : null;
  }
  const failed = st.failed.all().map(c => ({ id: c.id, customer_id: c.customer_id, scheduled_at: c.scheduled_at, total: c.total, error: c.error, product_title: c.product_title }));
  const reasons = {};
  subs.filter(s => s.cancelled_at && s.cancelled_at.slice(0, 7) >= months[months.length - 3]).forEach(s => { const r = s.cancellation_reason || 'Non renseigné'; reasons[r] = (reasons[r] || 0) + 1; });
  const cnt = st.countSubs.get();
  return {
    synced: subs.length > 0, last_sync: (st.meta.get('last_sync') || {}).value || null, active: active.length, total: cnt.n || 0, mrr, arr: mrr * 12,
    byCategory: byCat, byProduct: Object.entries(byProduct).map(([product, count]) => ({ product, count })).sort((a, b) => b.count - a.count).slice(0, 12),
    monthly, cohorts, retention6ByCategory: byCatCohort, failed, failed_mrr: failed.reduce((s, f) => s + (f.total || 0), 0) / 1.2,
    reasons: Object.entries(reasons).map(([reason, count]) => ({ reason, count })).sort((a, b) => b.count - a.count).slice(0, 8), current_month: curMonth,
  };
}

function register(app) {
  app.get('/api/subscribers', async (req, res) => {
    try {
      if (req.query.refresh === '1' || req.query.full === '1') await sync({ full: req.query.full === '1' });
      else { const cnt = st.countSubs.get(); if (!cnt.n) await sync({ full: true }); }
      res.json(metrics());
    } catch (e) { res.status(500).json({ error: e.message, ...(st.countSubs.get().n ? metrics() : {}) }); }
  });
}

module.exports = { init, sync, metrics, register, monthlyValue, categoryOf };
