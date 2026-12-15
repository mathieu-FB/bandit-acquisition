// ============================================================
// Contribution Amazon / B2B, vue consolidée et endpoint Cockpit.
// ============================================================
const margin = require('./margin');
const cache = require('./cache');

function register(app, h) {
  const { ecomContribution, marketingForDay, daysBetween, fetchAmazonSalesMetrics, isAmazonConfigured, fetchAllWonDealsCached, B2B_EXCLUDED_CLIENTS, formatDate, objectiveStores, getAmazonAdSpendMonth, fetchAmazonAdSpend, isAmazonAdsConfigured, B2B_SOURCES, fetchShopifyOrdersBySource, toParisDate, orderNetSalesHT, hasTag } = h;
  const db = cache.getDb();
  db.exec(`CREATE TABLE IF NOT EXISTS margin_amazon_adspend (month TEXT PRIMARY KEY, spend REAL NOT NULL, updated_at INTEGER NOT NULL)`);
  const stAd = {
    set: db.prepare(`INSERT INTO margin_amazon_adspend(month, spend, updated_at) VALUES (?, ?, ?) ON CONFLICT(month) DO UPDATE SET spend = excluded.spend, updated_at = excluded.updated_at`),
    get: db.prepare(`SELECT spend FROM margin_amazon_adspend WHERE month = ?`),
  };
  const monthKeyOf = d => d.slice(0, 7);
  const today = () => formatDate(new Date());
  const monthsBetween = (start, end) => { const out = []; let m = monthKeyOf(start); while (m <= monthKeyOf(end)) { out.push(m); const [y, mm] = m.split('-').map(Number); m = `${mm === 12 ? y + 1 : y}-${String(mm === 12 ? 1 : mm + 1).padStart(2, '0')}`; } return out; };

  // ---------- Amazon ----------
  // Détail par référence : unités et CA (HT) du mois par ASIN, coût unitaire apparié par SKU.
  // Le ratio coût/CA est calculé sur les références appariées uniquement, puis appliqué au CA total.
  function amazonCogsDetail(start, end) {
    const rows = [];
    for (const mk of monthsBetween(start, end)) {
      const prods = cache.getAmazonMonth(mk) || {};
      for (const p of Object.values(prods)) {
        const u = p.units || 0; const caHt = (p.ca || 0) / 1.2;
        const c = margin.resolveCostLoose(p.sku);
        rows.push({ month: mk, asin: p.asin, sku: p.sku || '', name: p.name || '', units: u, ca_ht: caHt, cost: c.cost || null, source: c.source || null, match: c.match, cogs: c.cost ? u * c.cost : 0, ratio_pct: c.cost && caHt > 0 ? u * c.cost / caHt * 100 : null });
      }
    }
    const t = rows.reduce((a, r) => { a.units += r.units; a.caProducts += r.ca_ht; if (r.cost) { a.unitsCosted += r.units; a.caMatched += r.ca_ht; a.cogs += r.cogs; } return a; }, { units: 0, unitsCosted: 0, caProducts: 0, caMatched: 0, cogs: 0 });
    const coverage = t.units > 0 ? t.unitsCosted / t.units : 0;
    const cogsRatio = t.caMatched > 0 ? t.cogs / t.caMatched : 0;
    rows.sort((a, b) => b.ca_ht - a.ca_ht);
    return { ...t, coverage, cogsRatio, rows };
  }

  app.get('/api/contribution/amazon/detail', async (req, res) => {
    try {
      const { start, end } = req.query;
      if (!start || !end) return res.status(400).json({ error: 'start et end requis' });
      const c = await amazonContribution(start, end);
      const d = amazonCogsDetail(start, end);
      res.json({ start, end, period: { ca: c.ca, cogs: c.cogs, fees: c.fees, ship_cost: c.ship_cost, ads: c.ads, contribution: c.contribution, contribution_pct: c.contribution_pct }, totals: { units: d.units, units_costed: d.unitsCosted, coverage: d.coverage, ca_products: d.caProducts, ca_matched: d.caMatched, cogs_matched: d.cogs, cogs_ratio: d.cogsRatio }, rows: d.rows });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  async function amazonContribution(start, end) {
    const params = margin.getParams();
    const empty = { scope: 'amazon', start, end, configured: false, ca: 0, units: 0, cogs: 0, fees: 0, ship_cost: 0, ads: 0, contribution: 0, contribution_pct: 0, gross_margin: 0, gross_margin_pct: 0, coverage: 0, target_pct: params.amazon_target_pct, daily: [] };
    if (!isAmazonConfigured()) return empty;
    let sales = null;
    try { sales = await fetchAmazonSalesMetrics(start, end); } catch (e) { console.error('[Amazon] sales:', e.message); }
    const daily = [];
    let ca = 0, orders = 0;
    (Array.isArray(sales) ? sales : []).forEach(d => {
      const date = (d.interval || '').split('T')[0] || d.date || '';
      if (!date || date < start || date > end) return;
      const amount = parseFloat(d.totalSales?.amount || 0) / 1.2;
      const n = parseInt(d.orderCount || d.unitCount || 0);
      ca += amount; orders += n; daily.push({ day: date, ca: amount, orders: n });
    });
    // coût produit via unités par SKU (agrégat mensuel) → ratio coût/CA des références appariées, appliqué au CA de la période
    const det = amazonCogsDetail(start, end);
    const { units, coverage, cogsRatio, caProducts } = det;
    const cogsPeriod = ca * cogsRatio;
    const unitsPeriod = caProducts > 0 ? units * (ca / caProducts) : units;
    // dépenses pub : par mois et par type (SP/SB/SD) depuis le store ; déclenche un rafraîchissement du mois courant si périmé
    let ads = 0; const adsDetail = []; let adsComplete = true, adsAsOf = null, adsPeriodEnd = null;
    const cur = monthKeyOf(today());
    if (isAmazonAdsConfigured && isAmazonAdsConfigured() && fetchAmazonAdSpend) fetchAmazonAdSpend();
    for (const mk of monthsBetween(start, end)) {
      const m = getAmazonAdSpendMonth ? getAmazonAdSpendMonth(mk) : null;
      let total = m ? m.total : 0;
      if ((!m || !Object.keys(m.byType).length) && mk === cur) { const a = cache.getAmazonAdSpend(); total = a && a.spend ? a.spend : 0; }
      if ((!m || !Object.keys(m.byType).length) && mk !== cur) { const r = stAd.get.get(mk); total = r ? r.spend : 0; }
      if (m && Object.keys(m.byType).length) { if (!m.complete) adsComplete = false; if (m.as_of) adsAsOf = adsAsOf == null ? m.as_of : Math.min(adsAsOf, m.as_of); if (m.period_end) adsPeriodEnd = m.period_end; }
      adsDetail.push({ month: mk, total, byType: m ? m.byType : {}, complete: m ? m.complete : false, pending: m ? m.pending : [] });
      ads += total;
    }
    // pro rata si la période ne couvre pas tout le(s) mois : on répartit les ads au prorata du CA
    const fees = ca * params.amazon_fee_pct / 100;
    const ship = unitsPeriod * params.amazon_ship_per_unit;
    const contribution = ca - cogsPeriod - fees - ship - ads;
    return {
      scope: 'amazon', start, end, configured: true, ca, orders, units: Math.round(unitsPeriod), cogs: cogsPeriod, coverage, fees, fee_pct: params.amazon_fee_pct, ship_cost: ship, ship_per_unit: params.amazon_ship_per_unit, ads,
      gross_margin: ca - cogsPeriod, gross_margin_pct: ca > 0 ? (ca - cogsPeriod) / ca * 100 : 0,
      contribution, contribution_pct: ca > 0 ? contribution / ca * 100 : 0, target_pct: params.amazon_target_pct, daily,
      ads_detail: adsDetail, ads_complete: adsComplete, ads_as_of: adsAsOf, ads_period_end: adsPeriodEnd,
    };
  }

  // ---------- B2B ----------
  // Calculé depuis Shopify (sources B2B exclusives de ALLOWED_SOURCES).
  // CA = subtotal HT - refunds ; COGS = Σ line_items × unit_cost (margin.resolveCost).
  async function b2bContribution(start, end) {
    const params = margin.getParams();
    let orders = [];
    try { orders = await fetchShopifyOrdersBySource(start, end, B2B_SOURCES); } catch (e) { console.error('[B2B] shopify fetch:', e.message); }
    const valid = orders.filter(o => o.financial_status !== 'voided' && hasTag(o.tags, 'b2b'));
    let ca = 0, cogs = 0, units = 0, unitsCosted = 0;
    const daily = {};
    const excluded = [];
    let nbOrders = 0;
    for (const o of valid) {
      const day = toParisDate(o.created_at);
      if (day < start || day > end) continue;
      const net = orderNetSalesHT(o);
      // Commandes à 0 € (transferts de stock vers Amazon, gratuités Faire…) : pas une vente B2B → ni CA ni coût produit
      // (même règle que l'onglet B2B / détail Shopify).
      if (net <= 0) { excluded.push({ name: o.name, client: (o.billing_address && o.billing_address.company) || null, units: (o.line_items || []).reduce((s, l) => s + (l.quantity || 0), 0) }); continue; }
      ca += net; nbOrders++;
      daily[day] = (daily[day] || 0) + net;
      for (const li of o.line_items || []) {
        const qty = li.quantity || 0;
        const refundedQty = (o.refunds || [])
          .flatMap(r => r.refund_line_items || [])
          .filter(rli => rli.line_item_id === li.id)
          .reduce((s, rli) => s + (rli.quantity || 0), 0);
        const effective = qty - refundedQty;
        if (effective <= 0) continue;
        units += effective;
        const resolved = margin.resolveCost(li.variant_id, li.sku, li.product_id);
        if (resolved.cost) { cogs += effective * resolved.cost; unitsCosted += effective; }
      }
    }
    const coverage = units > 0 ? unitsCosted / units : 0;
    const cogsRatio = ca > 0 ? cogs / ca : 0;
    const ship = ca * params.b2b_ship_pct / 100;
    const contribution = ca - cogs - ship;
    return {
      scope: 'b2b', start, end, ca, deals: nbOrders, excluded_zero: excluded, cogs, cogs_ratio: cogsRatio, coverage,
      ship_cost: ship, ship_pct: params.b2b_ship_pct,
      gross_margin: ca - cogs, gross_margin_pct: ca > 0 ? (ca - cogs) / ca * 100 : 0,
      contribution, contribution_pct: ca > 0 ? contribution / ca * 100 : 0, target_pct: params.b2b_target_pct,
      daily: Object.entries(daily).sort().map(([day, v]) => ({ day, ca: v })),
    };
  }

  async function contributionAll(start, end) {
    const ecom = ecomContribution(start, end);
    const [amazon, b2b] = await Promise.all([amazonContribution(start, end), b2bContribution(start, end)]);
    const total = { ca: ecom.ca + amazon.ca + b2b.ca, contribution: ecom.contribution + amazon.contribution + b2b.contribution };
    total.contribution_pct = total.ca > 0 ? total.contribution / total.ca * 100 : 0;
    return { start, end, ecom, amazon, b2b, total };
  }

  app.get('/api/contribution', async (req, res) => {
    try {
      const { start, end } = req.query;
      if (!start || !end) return res.status(400).json({ error: 'start et end requis' });
      await h.ensureCached(start, end);
      res.json(await contributionAll(start, end));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // ---------- Objectifs du mois / trimestre ----------
  function objectiveFor(scope, period, metric) {
    const row = margin.getObjectives().find(o => o.scope === scope && o.period === period && o.metric === metric);
    return row ? row.target : null;
  }

  // ---------- Rythme du jour : part cumulée du CA par heure (28 derniers jours) ----------
  function intradayProfile() {
    const since = new Date(); since.setDate(since.getDate() - 28);
    const rows = db.prepare(`SELECT created_at, net_sales_ht + shipping_charged_ht AS ca FROM margin_orders WHERE created_at >= ? AND financial_status != 'voided'`).all(since.toISOString());
    const byHour = new Array(24).fill(0);
    let total = 0;
    for (const r of rows) {
      const hParis = parseInt(new Date(r.created_at).toLocaleString('en-GB', { timeZone: 'Europe/Paris', hour: '2-digit', hour12: false }), 10) % 24;
      byHour[hParis] += r.ca; total += r.ca;
    }
    const cum = []; let acc = 0;
    for (let i = 0; i < 24; i++) { acc += byHour[i]; cum.push(total > 0 ? acc / total : (i + 1) / 24); }
    return cum;
  }

  // ---------- Alertes ----------
  function buildAlerts({ ecomMtd, amazonMtd, products, costs, todayEcom }) {
    const alerts = [];
    const days = daysBetween(formatDate(new Date(Date.now() - 16 * 86400000)), formatDate(new Date(Date.now() - 86400000)));
    const cpa = days.map(day => { const c = cache.getDailyRow(day); if (!c || !c.meta) return null; const p = c.meta.purchases || 0; return p > 0 ? (c.meta.spend || 0) / p : null; }).filter(v => v != null);
    if (cpa.length >= 10) {
      const last3 = cpa.slice(-3).reduce((a, b) => a + b, 0) / 3; const ref = cpa.slice(0, -3).reduce((a, b) => a + b, 0) / (cpa.length - 3);
      if (ref > 0 && last3 > ref * 1.3) alerts.push({ level: 'crit', title: `CPA Meta +${Math.round((last3 / ref - 1) * 100)} % sur 3 jours`, detail: `${last3.toFixed(0)} € contre ${ref.toFixed(0)} € sur les 2 semaines précédentes`, action: 'Acquisition Meta', href: '#ecommerce/acquisition' });
      else if (ref > 0 && last3 < ref * 0.8) alerts.push({ level: 'good', title: `CPA Meta −${Math.round((1 - last3 / ref) * 100)} % sur 3 jours`, detail: `${last3.toFixed(0)} € contre ${ref.toFixed(0)} €`, action: 'Voir', href: '#ecommerce/acquisition' });
    }
    if (ecomMtd.coverage < 0.9) alerts.push({ level: 'warn', title: `Coût produit manquant sur ${Math.round((1 - ecomMtd.coverage) * 100)} % des unités vendues`, detail: 'La marge est extrapolée. Renseigner le coût dans Shopify ou le référentiel stock.', action: 'Produits sans coût', href: '#ecommerce/data-produits' });
    if (ecomMtd.ca > 0 && ecomMtd.contribution_pct < ecomMtd.target_pct) alerts.push({ level: 'crit', title: `Contribution e-commerce ${ecomMtd.contribution_pct.toFixed(1)} % du CA (cible ${ecomMtd.target_pct} %)`, detail: `Marketing ${Math.round(ecomMtd.marketing / Math.max(1, ecomMtd.ca) * 100)} % · transport ${Math.round(ecomMtd.ship_cost / Math.max(1, ecomMtd.ca) * 100)} % · coût produit ${Math.round(ecomMtd.cogs / Math.max(1, ecomMtd.ca) * 100)} %`, action: 'Reporting', href: '#ecommerce/reporting' });
    if (amazonMtd.configured && amazonMtd.ca > 0 && amazonMtd.contribution_pct < amazonMtd.target_pct) alerts.push({ level: 'warn', title: `Contribution Amazon ${amazonMtd.contribution_pct.toFixed(1)} % (cible ${amazonMtd.target_pct} %)`, detail: `Pub ${Math.round(amazonMtd.ads / Math.max(1, amazonMtd.ca) * 100)} % du CA`, action: 'Amazon', href: '#amazon' });
    // ruptures sur les meilleurs produits (module stock)
    try {
      const top = products.skus.slice(0, 40).map(s => s.sku).filter(Boolean);
      if (top.length) {
        const q = db.prepare(`SELECT a.sku, a.niveau, a.date_rupture_estimee, r.nom_court FROM stock_alertes_etat a LEFT JOIN stock_referentiel_sku r ON r.sku = a.sku WHERE a.sku IN (${top.map(() => '?').join(',')}) AND a.niveau IN ('RUPTURE','CRITIQUE','URGENT')`).all(...top);
        q.slice(0, 3).forEach(r => alerts.push({ level: r.niveau === 'RUPTURE' ? 'crit' : 'warn', title: `${r.nom_court || r.sku} : ${r.niveau.toLowerCase()}${r.date_rupture_estimee ? ' · rupture estimée le ' + new Date(r.date_rupture_estimee).toLocaleDateString('fr-FR') : ''}`, detail: 'Produit dans le top 40 des ventes du mois', action: 'Stock', href: '/stock.html' }));
      }
    } catch (e) { /* module stock absent */ }
    if (todayEcom.pace != null && todayEcom.pace < 0.8 && new Date().getHours() >= 11) alerts.push({ level: 'warn', title: `Journée e-commerce à ${Math.round(todayEcom.pace * 100)} % du rythme attendu`, detail: `${Math.round(todayEcom.ca)} € à cette heure contre ${Math.round(todayEcom.expected_now)} € attendus`, action: 'Reporting', href: '#ecommerce/reporting' });
    return alerts;
  }

  // ---------- Cockpit ----------
  app.get('/api/cockpit', async (req, res) => {
    try {
      const now = new Date();
      const tday = today();
      const [y, m] = tday.split('-').map(Number);
      const monthStart = `${y}-${String(m).padStart(2, '0')}-01`;
      const q = Math.ceil(m / 3); const qStart = `${y}-${String((q - 1) * 3 + 1).padStart(2, '0')}-01`;
      const daysInMonth = new Date(y, m, 0).getDate();
      const qEnd = new Date(y, q * 3, 0); const qDays = Math.round((qEnd - new Date(qStart + 'T00:00:00')) / 86400000) + 1;
      const qElapsed = Math.round((new Date(tday + 'T00:00:00') - new Date(qStart + 'T00:00:00')) / 86400000) + 1;
      await h.ensureCached(qStart, tday);
      const yesterday = formatDate(new Date(Date.now() - 86400000));
      const [mtd, qtd, todayAll, yest] = await Promise.all([contributionAll(monthStart, tday), contributionAll(qStart, tday), contributionAll(tday, tday), contributionAll(yesterday, yesterday)]);
      // rythme du jour
      const prof = intradayProfile();
      const hParis = parseInt(now.toLocaleString('en-GB', { timeZone: 'Europe/Paris', hour: '2-digit', hour12: false }), 10) % 24;
      const minute = now.getMinutes();
      const share = (prof[hParis - 1] || 0) + ((prof[hParis] || 0) - (prof[hParis - 1] || 0)) * (minute / 60);
      const period = `${y}-${String(m).padStart(2, '0')}`;
      const targets = {
        ecom: { ca: objectiveFor('ecom', period, 'ca'), ratio: objectiveFor('ecom', period, 'ratio'), caQ: objectiveFor('ecom', `${y}-Q${q}`, 'ca') },
        amazon: { ca: objectiveFor('amazon', period, 'ca'), tacos: objectiveFor('amazon', period, 'tacos'), caQ: objectiveFor('amazon', `${y}-Q${q}`, 'ca') },
        b2b: { ca: objectiveFor('b2b', period, 'ca'), caQ: objectiveFor('b2b', `${y}-Q${q}`, 'ca') },
      };
      const dailyTarget = targets.ecom.ca ? targets.ecom.ca / daysInMonth : null;
      const expectedNow = dailyTarget ? dailyTarget * share : null;
      const todayEcom = { ...todayAll.ecom, expected_now: expectedNow, daily_target: dailyTarget, pace: expectedNow ? todayAll.ecom.ca / expectedNow : null, share_of_day: share };
      // 7 derniers jours (sparklines) + série de jours au-dessus de la cible
      const last30 = ecomContribution(formatDate(new Date(Date.now() - 29 * 86400000)), yesterday).daily;
      const streak = last30.map(d => ({ day: d.day, hit: dailyTarget ? d.ca >= dailyTarget : false, ca: d.ca, contribution: d.contribution }));
      let streakLen = 0; for (let i = streak.length - 1; i >= 0; i--) { if (streak[i].hit) streakLen++; else break; }
      // produits
      const products = margin.productBreakdown(formatDate(new Date(Date.now() - 55 * 86400000)), tday, 6);
      const productsMtd = margin.productBreakdown(monthStart, tday, 6);
      // mouvements : semaine en cours vs précédente par type
      const wkStart = new Date(now); wkStart.setDate(wkStart.getDate() - ((wkStart.getDay() + 6) % 7)); const thisWk = formatDate(wkStart);
      const prevWk = formatDate(new Date(wkStart.getTime() - 7 * 86400000));
      const moves = products.types.map(t => { const w = products.weekly[t.type] || {}; const a = (w[thisWk] || {}).ca || 0; const b = (w[prevWk] || {}).ca || 0; return { type: t.type, this_week: a, last_week: b, delta_pct: b > 0 ? (a / b - 1) * 100 : null }; }).filter(x => x.last_week > 200 || x.this_week > 200);
      // abonnés (snapshot existant)
      let subs = null; try { subs = cache.getRechargeSnapshot(24 * 3600 * 1000); } catch (e) { /* no-op */ }
      const alerts = buildAlerts({ ecomMtd: mtd.ecom, amazonMtd: mtd.amazon, products: productsMtd, costs: margin.costStats(), todayEcom });
      // Commandes fournisseurs : points bloquants + prochaines dates (suivi BDC)
      let commandes = { commandes: [], alerts: [], prochaines_dates: [] };
      try { commandes = require('./stock/suivi').cockpitBlock(); alerts.push(...commandes.alerts); } catch (e) { console.error('[Cockpit] suivi commandes:', e.message); }
      res.json({
        generated_at: Date.now(), today: tday, month: { period, daysElapsed: now.getDate(), daysInMonth }, quarter: { label: `Q${q} ${y}`, daysElapsed: qElapsed, daysTotal: qDays },
        targets, todayEcom, todayAmazon: todayAll.amazon, todayB2b: todayAll.b2b, yesterday: yest, mtd, qtd,
        last30, streak, streakLen, products: { types: productsMtd.types, podium: productsMtd.products.slice(0, 3), weekly: products.weekly, moves, missingCost: productsMtd.missingCost.slice(0, 5) },
        subscribers: subs, alerts, events: margin.events(0, 12), costs: margin.costStats(), params: margin.getParams(),
        commandes: { items: commandes.commandes, prochaines_dates: commandes.prochaines_dates },
      });
    } catch (e) { console.error('[Cockpit]', e); res.status(500).json({ error: e.message }); }
  });

  return { amazonContribution, b2bContribution, contributionAll };
}

module.exports = { register };
