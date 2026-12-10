// ============================================================
// Routes marge / contribution / paramètres / objectifs / événements.
// Enregistrées depuis server.js (après la définition des helpers).
// ============================================================
const margin = require('./margin');
const cache = require('./cache');

function register(app, h) {
  const { ensureCached, deleteDailyRows, getNotorietyDailyDeduction, FREELANCE_MONTHLY_COST, formatDate } = h;

  // Marketing par jour (ads après déduction notoriété + freelance pro rata)
  function marketingForDay(day) {
    const c = cache.getDailyRow(day);
    const ded = getNotorietyDailyDeduction(day);
    const params = margin.getParams();
    let ads = 0;
    if (c) ads = Math.max(0, (c.meta.spend || 0) - (ded.meta || 0)) + Math.max(0, (c.google.spend || 0) - (ded.google || 0)) + (c.tiktok.spend || 0);
    const d = new Date(day + 'T12:00:00');
    const dim = new Date(d.getFullYear(), d.getMonth() + 1, 0).getDate();
    const freelance = params.marketing_includes_freelance ? FREELANCE_MONTHLY_COST / dim : 0;
    return { ads, freelance, total: ads + freelance };
  }

  function daysBetween(start, end) {
    const out = []; const d = new Date(start + 'T12:00:00'); const e = new Date(end + 'T12:00:00');
    while (d <= e) { out.push(formatDate(d)); d.setDate(d.getDate() + 1); }
    return out;
  }

  // Contribution e-commerce sur une période (données déjà en cache)
  function ecomContribution(start, end) {
    const s = margin.summary(start, end);
    const params = margin.getParams();
    const byDay = {};
    for (const r of s.daily) byDay[r.day] = r;
    let marketing = 0, ads = 0, freelance = 0;
    const daily = daysBetween(start, end).map(day => {
      const m = marketingForDay(day);
      marketing += m.total; ads += m.ads; freelance += m.freelance;
      const r = byDay[day] || { orders: 0, ca: 0, ship_rev: 0, ship_cost: 0, cogs: 0, units: 0, units_costed: 0 };
      const cov = r.units > 0 ? r.units_costed / r.units : 0;
      const cogsAdj = cov > 0 && cov < 1 ? r.cogs / cov : r.cogs;
      const ca = r.ca + r.ship_rev;
      const contribution = ca - cogsAdj - r.ship_cost - m.total;
      return { day, orders: r.orders, ca, product_sales: r.ca, ship_rev: r.ship_rev, cogs: cogsAdj, ship_cost: r.ship_cost, marketing: m.total, contribution, contribution_pct: ca > 0 ? contribution / ca * 100 : 0 };
    });
    const ca = s.ca + s.ship_rev;
    const contribution = ca - s.cogs_adjusted - s.ship_cost - marketing;
    return {
      scope: 'ecom', start, end, orders: s.orders, units: s.units, ca, product_sales: s.ca, ship_rev: s.ship_rev,
      cogs: s.cogs_adjusted, cogs_raw: s.cogs, coverage: s.coverage, ship_cost: s.ship_cost, marketing, ads, freelance,
      gross_margin: ca - s.cogs_adjusted, gross_margin_pct: ca > 0 ? (ca - s.cogs_adjusted) / ca * 100 : 0,
      contribution, contribution_pct: ca > 0 ? contribution / ca * 100 : 0, target_pct: params.ecom_target_pct,
      new_customers: s.new_customers, daily,
    };
  }

  app.get('/api/margin/summary', async (req, res) => {
    try {
      const { start, end } = req.query;
      if (!start || !end) return res.status(400).json({ error: 'start et end requis' });
      await ensureCached(start, end);
      res.json({ ...ecomContribution(start, end), costs: margin.costStats() });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get('/api/margin/products', async (req, res) => {
    try {
      const { start, end } = req.query;
      if (!start || !end) return res.status(400).json({ error: 'start et end requis' });
      await ensureCached(start, end);
      res.json({ start, end, ...margin.productBreakdown(start, end, parseInt(req.query.limit) || 12) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Les mutations (params, objectifs, sync coûts, backfill) sont réservées à
  // l'admin : un viewer (share token) ne doit pas pouvoir les déclencher.
  const adminOnly = (req, res, next) => (req.userRole === 'admin' ? next() : res.status(403).json({ error: 'Accès admin requis' }));

  const syncCosts = async (req, res) => {
    try { res.json(await margin.syncProductCosts()); } catch (e) { res.status(500).json({ error: e.message }); }
  };
  app.get('/api/margin/costs/sync', adminOnly, syncCosts);
  app.post('/api/margin/costs/sync', adminOnly, syncCosts);
  app.get('/api/margin/costs/stats', (req, res) => res.json(margin.costStats()));

  // Re-télécharge une plage de jours (lignes de commande incluses)
  const backfill = async (req, res) => {
    try {
      const { start, end } = req.query;
      if (!start || !end) return res.status(400).json({ error: 'start et end requis' });
      const days = daysBetween(start, end);
      if (days.length > 120) return res.status(400).json({ error: '120 jours maximum par appel' });
      deleteDailyRows(days);
      await ensureCached(start, end);
      res.json({ ok: true, days: days.length, ...ecomContribution(start, end) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  };
  app.get('/api/margin/backfill', adminOnly, backfill);
  app.post('/api/margin/backfill', adminOnly, backfill);

  app.get('/api/params', (req, res) => res.json({ params: margin.getParams(), labels: margin.PARAM_LABELS }));
  app.put('/api/params', adminOnly, (req, res) => {
    try { res.json({ params: margin.setParams(req.body || {}), labels: margin.PARAM_LABELS }); } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get('/api/objectives/all', (req, res) => res.json({ objectives: margin.getObjectives() }));
  app.put('/api/objectives/all', adminOnly, (req, res) => {
    try {
      const list = margin.setObjectives((req.body && req.body.objectives) || []);
      margin.applyObjectivesTo(h.objectiveStores);
      res.json({ objectives: list });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get('/api/events', (req, res) => {
    const since = parseInt(req.query.since) || 0;
    res.json({ events: margin.events(since, parseInt(req.query.limit) || 40), now: Date.now() });
  });

  app.get('/api/margin/recent-orders', (req, res) => res.json({ orders: margin.recentOrders(parseInt(req.query.limit) || 20) }));

  return { ecomContribution, marketingForDay, daysBetween };
}

module.exports = { register };
