// ============================================================
// BANDIT ACQUISITION DASHBOARD — Frontend Logic
// ============================================================

const CHANNEL_COLORS = {
  meta: '#1877f2',
  google: '#ea4335',
  tiktok: '#1C1C1C',
};

// Charte Bandit : police et couleurs neutres des graphiques
if (window.Chart) {
  Chart.defaults.font.family = "'Lato', Arial, sans-serif";
  Chart.defaults.color = '#7A7A7A';
}
const BRAND = { charbon: '#1C1C1C', jaune: '#FADB7F', jauneFonce: '#E8B93A', rose: '#FCDDF3', green: '#1E8E5A', red: '#E32C2B' };
const CHANNEL_LABELS = { meta: 'Meta', google: 'Google', tiktok: 'TikTok' };

let chartInstances = {};

// ============================================================
// DATE HELPERS
// ============================================================

function formatDateISO(d) {
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${day}`;
}

function setDefaultDates() {
  // Default: today
  const now = new Date();
  const start = new Date(now);
  const end = new Date(now);

  document.getElementById('dateStart').value = formatDateISO(start);
  document.getElementById('dateEnd').value = formatDateISO(end);

  // Comparison: yesterday
  const compEnd = new Date(now);
  compEnd.setDate(compEnd.getDate() - 1);
  const compStart = new Date(compEnd);

  document.getElementById('compStart').value = formatDateISO(compStart);
  document.getElementById('compEnd').value = formatDateISO(compEnd);
}

function getSelectedDates() {
  return {
    start: document.getElementById('dateStart').value,
    end: document.getElementById('dateEnd').value,
    comp_start: document.getElementById('compStart').value,
    comp_end: document.getElementById('compEnd').value,
  };
}

function setQuickRange(range) {
  const now = new Date();
  const end = new Date(now); // today

  let start;
  if (range === 'yesterday') {
    end.setDate(end.getDate() - 1);
    start = new Date(end);
  } else if (range === 'mtd') {
    start = new Date(now.getFullYear(), now.getMonth(), 1);
  } else if (range === 'qtd') {
    const qMonth = Math.floor(now.getMonth() / 3) * 3;
    start = new Date(now.getFullYear(), qMonth, 1);
  } else if (range === 'ytd') {
    start = new Date(now.getFullYear(), 0, 1);
  } else {
    // numeric days (e.g. 7)
    const days = parseInt(range);
    start = new Date(end);
    start.setDate(start.getDate() - days + 1);
  }

  document.getElementById('dateStart').value = formatDateISO(start);
  document.getElementById('dateEnd').value = formatDateISO(end);

  // Comparison: same duration ending the day before start
  const duration = Math.round((end - start) / (1000 * 60 * 60 * 24)) + 1;
  const compEnd = new Date(start);
  compEnd.setDate(compEnd.getDate() - 1);
  const compStart = new Date(compEnd);
  compStart.setDate(compStart.getDate() - duration + 1);

  document.getElementById('compStart').value = formatDateISO(compStart);
  document.getElementById('compEnd').value = formatDateISO(compEnd);

  // Highlight active button
  document.querySelectorAll('.quick-ranges .btn').forEach(b => b.classList.remove('active'));
  const btn = document.querySelector(`.quick-ranges .btn[data-range="${range}"]`);
  if (btn) btn.classList.add('active');

  loadDashboard();
}

// ============================================================
// FORMATTING
// ============================================================

function fmtCurrency(val) {
  return new Intl.NumberFormat('fr-FR', {
    style: 'currency',
    currency: 'EUR',
    minimumFractionDigits: 0,
    maximumFractionDigits: val >= 100 ? 0 : 2,
  }).format(val);
}

function fmtNumber(val) {
  return new Intl.NumberFormat('fr-FR', {
    minimumFractionDigits: 0,
    maximumFractionDigits: 0,
  }).format(val);
}

function fmtPercent(val) {
  return val.toFixed(val >= 10 ? 0 : 1) + '%';
}

function fmtMultiplier(val) {
  return val.toFixed(1) + 'X';
}

function computeChange(current, previous) {
  if (previous === 0 && current === 0) return 0;
  if (previous === 0) return current > 0 ? 100 : -100;
  return ((current - previous) / Math.abs(previous)) * 100;
}

// ============================================================
// SHARED TOOLTIP CONFIG
// ============================================================

const TOOLTIP_CONFIG = {
  backgroundColor: '#1C1C1C',
  titleFont: { size: 12, family: 'Poppins', weight: '800' },
  bodyFont: { size: 11, family: 'Lato' },
  padding: 12,
  cornerRadius: 0,
  displayColors: true,
  boxPadding: 4,
};

// ============================================================
// RENDER KPI CARD
// ============================================================

function renderKPI(id, current, previous, formatter, invertColors) {
  const valEl = document.getElementById(`val-${id}`);
  const compEl = document.getElementById(`comp-${id}`);

  if (valEl) valEl.textContent = formatter(current);

  if (compEl) {
    const change = computeChange(current, previous);
    const isPositive = invertColors ? change <= 0 : change >= 0;
    const arrow = change >= 0 ? '\u2191' : '\u2193';
    const sign = change >= 0 ? '+' : '';

    compEl.innerHTML = `
      <span class="comp-previous">vs ${formatter(previous)}</span>
      <span class="comp-change ${isPositive ? 'positive' : 'negative'}">
        <span class="arrow">${arrow}</span>
        ${sign}${change.toFixed(2)}%
      </span>
    `;
  }
}

// ============================================================
// MINI SPARKLINE CHARTS (with tooltip on hover)
// ============================================================

function createSparkline(canvasId, dailyData, color, formatter) {
  const ctx = document.getElementById(canvasId);
  if (!ctx) return;

  if (chartInstances[canvasId]) chartInstances[canvasId].destroy();

  const labels = dailyData.map(d => {
    const date = new Date(d.date);
    return date.toLocaleDateString('fr-FR', { weekday: 'short', day: 'numeric', month: 'short' });
  });
  const values = dailyData.map(d => d.value);

  chartInstances[canvasId] = new Chart(ctx, {
    type: 'line',
    data: {
      labels,
      datasets: [{
        data: values,
        borderColor: color || '#1C1C1C',
        borderWidth: 2,
        fill: {
          target: 'origin',
          above: (color || '#1C1C1C') + '15',
        },
        tension: 0.4,
        pointRadius: 0,
        pointHoverRadius: 4,
        pointHoverBackgroundColor: color || '#1C1C1C',
        pointHitRadius: 20,
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: { display: false },
        tooltip: {
          ...TOOLTIP_CONFIG,
          displayColors: false,
          callbacks: {
            label: function(ctx) {
              return formatter ? formatter(ctx.parsed.y) : ctx.parsed.y;
            },
          },
        },
      },
      scales: {
        x: { display: false },
        y: { display: false },
      },
      animation: { duration: 600 },
    },
  });
}

// ============================================================
// LINE CHARTS (MULTI-CHANNEL) — always show all channels
// ============================================================

function createChannelLineChart(canvasId, legendId, dailyData, channelTotals, formatter, showPercent) {
  const ctx = document.getElementById(canvasId);
  if (!ctx) return;

  if (chartInstances[canvasId]) chartInstances[canvasId].destroy();

  const labels = dailyData.map(d => {
    const date = new Date(d.date);
    return date.toLocaleDateString('fr-FR', { weekday: 'short', day: 'numeric', month: 'short' });
  });

  // Always create a dataset for each channel (even if 0)
  const datasets = [];
  Object.entries(CHANNEL_COLORS).forEach(([channel, color]) => {
    const data = dailyData.map(d => d[channel] || 0);
    datasets.push({
      label: CHANNEL_LABELS[channel],
      data,
      borderColor: color,
      backgroundColor: color + '20',
      borderWidth: 2.5,
      tension: 0.3,
      pointRadius: dailyData.length === 1 ? 5 : 3,
      pointHoverRadius: 6,
      pointBackgroundColor: color,
      pointBorderColor: '#fff',
      pointBorderWidth: 1,
    });
  });

  chartInstances[canvasId] = new Chart(ctx, {
    type: 'line',
    data: { labels, datasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: {
        mode: 'index',
        intersect: false,
      },
      plugins: {
        legend: { display: false },
        tooltip: {
          ...TOOLTIP_CONFIG,
          callbacks: {
            title: function(items) { return items[0]?.label || ''; },
            label: function(ctx) {
              return ` ${ctx.dataset.label}: ${formatter(ctx.parsed.y)}`;
            },
          },
        },
      },
      scales: {
        x: {
          grid: { display: false },
          ticks: { font: { size: 10, family: 'Lato' }, color: '#7A7A7A', maxTicksLimit: 7 },
        },
        y: {
          grid: { color: 'rgba(28,28,28,.08)' },
          ticks: {
            font: { size: 10, family: 'Lato' },
            color: '#7A7A7A',
            callback: function(val) { return formatter(val); },
            maxTicksLimit: 5,
          },
        },
      },
      animation: { duration: 800 },
    },
  });

  // Legend with totals (+ optional %)
  const legendEl = document.getElementById(legendId);
  if (legendEl && channelTotals) {
    const grandTotal = showPercent ? Object.values(channelTotals).reduce((s, v) => s + (v || 0), 0) : 0;
    legendEl.innerHTML = Object.entries(CHANNEL_COLORS)
      .map(([ch, color]) => {
        const val = channelTotals[ch] || 0;
        const pct = showPercent && grandTotal > 0 ? ` (${(val / grandTotal * 100).toFixed(0)}%)` : '';
        return `
          <div class="legend-item">
            <div class="legend-dot" style="background:${color}"></div>
            <span class="legend-label">${CHANNEL_LABELS[ch]}</span>
            <span class="legend-value">${formatter(val)}${pct}</span>
          </div>
        `;
      }).join('');
  }
}

// ============================================================
// BAR CHART (Marketing costs daily) — scale adapts to data
// ============================================================

function createBarChart(canvasId, dailyData, color) {
  const ctx = document.getElementById(canvasId);
  if (!ctx) return;

  if (chartInstances[canvasId]) chartInstances[canvasId].destroy();

  const labels = dailyData.map(d => {
    const date = new Date(d.date);
    return date.toLocaleDateString('fr-FR', { weekday: 'short', day: 'numeric', month: 'short' });
  });

  const values = dailyData.map(d => d.total);
  const maxVal = Math.max(...values);
  const minVal = Math.min(...values);
  // Give 10% padding below min so bars aren't squished
  const suggestedMin = minVal > 0 ? Math.floor(minVal * 0.85) : 0;

  chartInstances[canvasId] = new Chart(ctx, {
    type: 'bar',
    data: {
      labels,
      datasets: [{
        data: values,
        backgroundColor: color || '#1C1C1C',
        borderRadius: 0,
        borderSkipped: false,
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: { display: false },
        tooltip: {
          ...TOOLTIP_CONFIG,
          displayColors: false,
          callbacks: {
            label: function(ctx) { return fmtCurrency(ctx.parsed.y); },
          },
        },
      },
      scales: {
        x: {
          grid: { display: false },
          ticks: { font: { size: 10, family: 'Lato' }, color: '#7A7A7A', maxTicksLimit: 7 },
        },
        y: {
          grid: { color: 'rgba(28,28,28,.08)' },
          suggestedMin: suggestedMin,
          ticks: {
            font: { size: 10, family: 'Lato' },
            color: '#7A7A7A',
            callback: function(val) { return fmtCurrency(val); },
            maxTicksLimit: 5,
          },
        },
      },
      animation: { duration: 800 },
    },
  });
}

function createCountryPieChart(canvasId, legendId, countryData) {
  const ctx = document.getElementById(canvasId);
  if (!ctx) return;
  if (chartInstances[canvasId]) chartInstances[canvasId].destroy();

  // Sort by count descending, group small countries into "Autres"
  const entries = Object.entries(countryData).sort((a, b) => b[1] - a[1]);
  const total = entries.reduce((s, e) => s + e[1], 0);
  const labels = [], values = [];
  let autresCount = 0;
  entries.forEach(([country, count]) => {
    if (count / total < 0.02 && entries.length > 6) {
      autresCount += count;
    } else {
      labels.push(country);
      values.push(count);
    }
  });
  if (autresCount > 0) { labels.push('Autres'); values.push(autresCount); }

  const colors = ['#1C1C1C', '#FADB7F', '#A2D2E4', '#FBD4DC', '#D0BCE7', '#C4E8E6', '#E8B93A', '#7EB7CC', '#B45309', '#1E8E5A', '#9ca3af'];

  chartInstances[canvasId] = new Chart(ctx, {
    type: 'doughnut',
    data: {
      labels,
      datasets: [{
        data: values,
        backgroundColor: colors.slice(0, labels.length),
        borderWidth: 2,
        borderColor: '#fff',
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: true,
      plugins: {
        legend: { display: false },
        tooltip: {
          ...TOOLTIP_CONFIG,
          callbacks: {
            label: function(ctx) {
              const pct = total > 0 ? ((ctx.parsed / total) * 100).toFixed(1) : 0;
              return `${ctx.label}: ${ctx.parsed} commandes (${pct}%)`;
            },
          },
        },
      },
      animation: { duration: 800 },
    },
  });

  // Custom legend
  const legendEl = document.getElementById(legendId);
  if (legendEl) {
    legendEl.innerHTML = labels.map((label, i) => {
      const pct = total > 0 ? ((values[i] / total) * 100).toFixed(1) : 0;
      return `<span style="display:inline-flex;align-items:center;gap:4px;margin-right:12px;font-size:12px;">
        <span style="width:10px;height:10px;border-radius:50%;background:${colors[i]};display:inline-block;"></span>
        ${label} ${pct}%
      </span>`;
    }).join('');
  }
}

// ============================================================
// OBJECTIVES
// ============================================================

function fmtK(val) {
  if (val >= 1000) return (val / 1000).toFixed(val >= 10000 ? 0 : 1) + 'K €';
  return fmtCurrency(val);
}

function renderObjectivePeriod(prefix, data) {
  document.getElementById(`obj-${prefix}-label`).textContent = data.label;
  const timePct = Math.round((data.daysElapsed / data.daysTotal) * 100);
  document.getElementById(`obj-${prefix}-days`).textContent = `J${data.daysElapsed}/${data.daysTotal} (${timePct}%)`;

  // CA progress
  document.getElementById(`obj-${prefix}-ca`).textContent = fmtK(data.currentCA);
  document.getElementById(`obj-${prefix}-ca-target`).textContent = fmtK(data.objectiveCA);
  const pctCA = Math.min(data.progressCA, 100);
  document.getElementById(`obj-${prefix}-ca-bar`).style.width = pctCA + '%';

  // % badge
  const pctBadge = document.getElementById(`obj-${prefix}-ca-pct`);
  pctBadge.textContent = data.progressCA.toFixed(0) + '%';
  pctBadge.style.color = data.progressCA >= 100 ? BRAND.green : data.progressCA >= (data.daysElapsed / data.daysTotal * 100) * 0.85 ? 'var(--text-secondary)' : BRAND.red;

  const projPct = Math.min((data.projectedCA / data.objectiveCA) * 100, 100);
  const projBar = document.getElementById(`obj-${prefix}-ca-proj`);
  projBar.style.width = projPct + '%';
  projBar.style.opacity = '0.25';

  const projEl = document.getElementById(`obj-${prefix}-ca-proj-val`);
  projEl.textContent = fmtK(data.projectedCA);
  projEl.style.color = data.projectedCA >= data.objectiveCA ? BRAND.green : BRAND.red;

  // Ratio
  document.getElementById(`obj-${prefix}-ratio`).textContent = data.currentRatio.toFixed(1) + '%';
  document.getElementById(`obj-${prefix}-ratio-target`).textContent = data.objectiveRatio + '%';

  const ratioIndicator = document.getElementById(`obj-${prefix}-ratio-indicator`);
  const ratioPct = Math.min((data.currentRatio / 50) * 100, 100); // scale 0-50%
  ratioIndicator.style.left = ratioPct + '%';
  ratioIndicator.style.borderColor = data.currentRatio <= data.objectiveRatio ? BRAND.green : BRAND.red;

  const ratioLine = document.getElementById(`obj-${prefix}-ratio-line`);
  ratioLine.style.left = (data.objectiveRatio / 50 * 100) + '%';

  const projRatioEl = document.getElementById(`obj-${prefix}-ratio-proj-val`);
  projRatioEl.textContent = data.projectedRatio.toFixed(1) + '%';
  projRatioEl.style.color = data.projectedRatio <= data.objectiveRatio ? BRAND.green : BRAND.red;
}

async function loadObjectives() {
  try {
    const res = await fetch('/api/objectives');
    const data = await res.json();
    const section = document.getElementById('objectivesSection');

    if (!data.configured) {
      section.style.display = 'none';
      return;
    }

    section.style.display = 'block';

    // Day card
    if (data.day) {
      const d = data.day;
      document.getElementById('obj-day-label').textContent = d.label;
      const nowH = new Date();
      const hours = nowH.getHours();
      const mins = String(nowH.getMinutes()).padStart(2, '0');
      const dayTimePct = Math.round(((hours * 60 + nowH.getMinutes()) / 1440) * 100);
      document.getElementById('obj-day-time').textContent = `${hours}h${mins} (${dayTimePct}%)`;
      document.getElementById('obj-day-ca').textContent = fmtK(d.currentCA);
      document.getElementById('obj-day-ca-target').textContent = fmtK(d.dailyCATarget);
      const dayPct = Math.min(d.progressCA, 100);
      document.getElementById('obj-day-ca-bar').style.width = dayPct + '%';
      const dayBadge = document.getElementById('obj-day-ca-pct');
      dayBadge.textContent = d.progressCA.toFixed(0) + '%';
      dayBadge.style.color = d.progressCA >= 100 ? BRAND.green : BRAND.red;

      document.getElementById('obj-day-ratio').textContent = d.currentRatio.toFixed(1) + '%';
      document.getElementById('obj-day-ratio-target').textContent = d.objectiveRatio + '%';
      const dayRatioIndicator = document.getElementById('obj-day-ratio-indicator');
      const dayRatioPct = Math.min((d.currentRatio / 50) * 100, 100);
      dayRatioIndicator.style.left = dayRatioPct + '%';
      dayRatioIndicator.style.borderColor = d.currentRatio <= d.objectiveRatio ? BRAND.green : BRAND.red;
      document.getElementById('obj-day-ratio-line').style.left = (d.objectiveRatio / 50 * 100) + '%';
    }

    renderObjectivePeriod('month', data.month);
    renderObjectivePeriod('quarter', data.quarter);
  } catch (e) {
    console.error('Objectives load failed:', e);
  }
}

// ============================================================
// STATUS DOTS
// ============================================================

async function loadStatus() {
  try {
    const res = await fetch('/api/status');
    const data = await res.json();
    const container = document.getElementById('statusDots');
    container.innerHTML = '';

    const sources = [
      { key: 'shopify', label: 'Shopify' },
      { key: 'meta', label: 'Meta' },
      { key: 'google', label: 'Google' },
      { key: 'tiktok', label: 'TikTok' },
      { key: 'amazon', label: 'Amazon' },
    ];

    sources.forEach(s => {
      const active = data.configured[s.key];
      const dot = document.createElement('div');
      dot.className = `status-dot ${active ? 'active' : ''}`;
      dot.innerHTML = `<span class="dot"></span>${s.label}`;
      container.appendChild(dot);
    });
  } catch (e) {
    console.error('Status check failed:', e);
  }
}

// ============================================================
// LOAD DASHBOARD
// ============================================================

async function loadDashboard() {
  const overlay = document.getElementById('loadingOverlay');
  overlay.classList.remove('hidden');

  const dates = getSelectedDates();
  const qs = new URLSearchParams(dates).toString();

  try {
    const res = await fetch(`/api/dashboard?${qs}`);
    const data = await res.json();

    if (data.error) {
      console.error('Dashboard error:', data.error);
      overlay.classList.add('hidden');
      return;
    }

    const { kpis, channels, charts } = data;

    // Notoriety adjustment banner
    const banner = document.getElementById('notorietyBanner');
    const bannerDetail = document.getElementById('notorietyBannerDetail');
    if (banner && bannerDetail) {
      if (data.notorietyAdjustment && data.notorietyAdjustment.days > 0) {
        const adj = data.notorietyAdjustment;
        const fmtDateFR = (s) => { const [y, m, d] = s.split('-'); return `${d}/${m}`; };
        const lines = adj.campaigns.map(c =>
          `${c.label} du ${fmtDateFR(c.overlapStart)} au ${fmtDateFR(c.overlapEnd)} (${c.days} jour${c.days > 1 ? 's' : ''}) — Meta −${fmtCurrency(c.meta)}, Google −${fmtCurrency(c.google)}`
        );
        bannerDetail.innerHTML = lines.join('<br>');
        banner.style.display = 'flex';
      } else {
        banner.style.display = 'none';
      }
    }

    // Render KPIs
    renderKPI('netSales', kpis.netSales.current, kpis.netSales.previous, fmtCurrency, false);
    renderKPI('marketingCosts', kpis.marketingCosts.current, kpis.marketingCosts.previous, fmtCurrency, true);
    renderKPI('percentMarketing', kpis.percentMarketing.current, kpis.percentMarketing.previous, fmtPercent, true);
    // Append blended ROAS inside the % Marketing card
    if (kpis.blendedRoas) {
      const roasEl = document.getElementById('val-percentMarketing');
      if (roasEl) {
        roasEl.innerHTML += `<span class="kpi-roas-inline">ROAS ${kpis.blendedRoas.current.toFixed(2)}x</span>`;
      }
    }
    renderKPI('orders', kpis.orders.current, kpis.orders.previous, fmtNumber, false);
    renderKPI('aov', kpis.aov.current, kpis.aov.previous, fmtCurrency, false);
    renderKPI('discountCodes', kpis.discountCodes.current, kpis.discountCodes.previous, fmtCurrency, false);
    renderKPI('refunds', kpis.refunds.current, kpis.refunds.previous, fmtCurrency, true);
    // Show refunded order numbers
    const refundListEl = document.getElementById('refunds-orders-list');
    if (refundListEl) {
      if (kpis.refunds.orders && kpis.refunds.orders.length > 0) {
        refundListEl.innerHTML = kpis.refunds.orders
          .map(o => `<span class="refund-order">${o.name} <small>${fmtCurrency(o.amount)}</small></span>`)
          .join('');
      } else {
        refundListEl.innerHTML = '';
      }
    }
    renderKPI('repeatRate', kpis.repeatRate.current, kpis.repeatRate.previous, fmtPercent, false);
    renderKPI('repeatNetSales', kpis.repeatNetSales.current, kpis.repeatNetSales.previous, fmtCurrency, false);
    renderKPI('blendedCac', kpis.blendedCac.current, kpis.blendedCac.previous, fmtCurrency, true);

    // Sparklines (with date + value for tooltips)
    const salesData = charts.dailySales.map(d => ({ date: d.date, value: d.sales }));
    const costData = charts.dailyMarketingCosts.map(d => ({ date: d.date, value: d.total }));
    const pctData = charts.dailyPercentMarketing.map(d => ({ date: d.date, value: d.percent }));

    createSparkline('chart-netSales', salesData, BRAND.charbon, fmtCurrency);
    createBarChart('chart-marketingCosts', charts.dailyMarketingCosts, BRAND.jauneFonce);
    createSparkline('chart-percentMarketing', pctData, BRAND.charbon, fmtPercent);

    // Channel charts — always show all 3 channels
    createChannelLineChart(
      'chart-spendByChannel', 'legend-spend',
      charts.dailySpendByChannel,
      { meta: channels.meta.spend, google: channels.google.spend, tiktok: channels.tiktok.spend },
      fmtCurrency,
      true
    );

    createChannelLineChart(
      'chart-roasByChannel', 'legend-roas',
      charts.dailyRoasByChannel,
      { meta: channels.meta.roas, google: channels.google.roas, tiktok: channels.tiktok.roas },
      fmtMultiplier
    );

    createChannelLineChart(
      'chart-cpmByChannel', 'legend-cpm',
      charts.dailyCpmByChannel,
      { meta: channels.meta.cpm, google: channels.google.cpm, tiktok: channels.tiktok.cpm },
      fmtCurrency
    );

    // Country pie chart
    if (data.ordersByCountry && Object.keys(data.ordersByCountry).length > 0) {
      createCountryPieChart('chart-ordersByCountry', 'legend-countries', data.ordersByCountry);
    }

    // Load Recharge data (non-blocking)
    loadRechargeData();
    if (window.Cockpit) Cockpit.loadEcomContribution();

  } catch (err) {
    console.error('Failed to load dashboard:', err);
  } finally {
    overlay.classList.add('hidden');
  }
}

// ============================================================
// RECHARGE — Subscription tracking
// ============================================================

async function loadRechargeData() {
  try {
    const res = await fetch('/api/recharge/subscriptions');
    if (!res.ok) return; // Recharge not configured — hide section silently
    const data = await res.json();
    if (data.error) return;

    // Show sections
    document.getElementById('section-recharge').style.display = '';
    document.getElementById('section-recharge-chart').style.display = '';

    // KPI values
    document.getElementById('val-rechargeActive').textContent = data.activeSubscriptions.toLocaleString('fr-FR');
    document.getElementById('val-rechargeNew').textContent = `+${data.newLast30d}`;
    document.getElementById('val-rechargeCancelled').textContent = data.cancelledSubscriptions.toLocaleString('fr-FR');

    // Charts
    renderRechargeTrendChart(data.dailyTrend);
    if (data.byProduct) renderRechargeByProductChart(data.byProduct);
    if (data.byCategory) renderRechargeByCategoryChart(data.byCategory);
  } catch (e) {
    console.error('[Recharge] Load error:', e);
  }
}

function renderRechargeTrendChart(dailyTrend) {
  const ctx = document.getElementById('chart-rechargetrend');
  if (!ctx || !dailyTrend?.length) return;
  if (chartInstances['chart-rechargetrend']) chartInstances['chart-rechargetrend'].destroy();

  const labels = dailyTrend.map(d => {
    const date = new Date(d.date);
    return date.toLocaleDateString('fr-FR', { day: 'numeric', month: 'short' });
  });

  chartInstances['chart-rechargetrend'] = new Chart(ctx, {
    type: 'bar',
    data: {
      labels,
      datasets: [
        {
          label: 'Nouveaux',
          data: dailyTrend.map(d => d.created),
          backgroundColor: '#1C1C1C',
          borderRadius: 0,
        },
        {
          label: 'Résiliés',
          data: dailyTrend.map(d => -d.cancelled),
          backgroundColor: '#E32C2B',
          borderRadius: 0,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: { display: true, position: 'top', labels: { font: { size: 11 }, usePointStyle: true } },
        tooltip: {
          callbacks: {
            label: (ctx) => `${ctx.dataset.label}: ${Math.abs(ctx.raw)}`,
          },
        },
      },
      scales: {
        x: { stacked: true, grid: { display: false }, ticks: { font: { size: 10 }, maxTicksLimit: 15 } },
        y: { stacked: true, grid: { color: 'rgba(28,28,28,.08)' }, ticks: { font: { size: 10 } } },
      },
    },
  });
}

function renderRechargeByProductChart(byProduct) {
  const ctx = document.getElementById('chart-rechargeByProduct');
  if (!ctx || !byProduct?.length) return;
  if (chartInstances['chart-rechargeByProduct']) chartInstances['chart-rechargeByProduct'].destroy();

  const colors = ['#1C1C1C', '#FADB7F', '#A2D2E4', '#FBD4DC', '#D0BCE7', '#C4E8E6', '#E8B93A', '#7EB7CC', '#9ca3af', '#1E8E5A'];

  chartInstances['chart-rechargeByProduct'] = new Chart(ctx, {
    type: 'doughnut',
    data: {
      labels: byProduct.map(p => p.product),
      datasets: [{
        data: byProduct.map(p => p.count),
        backgroundColor: byProduct.map((_, i) => colors[i % colors.length]),
        borderWidth: 2,
        borderColor: '#fff',
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: true, position: 'bottom', labels: { font: { size: 10 }, padding: 8, boxWidth: 12 } },
        tooltip: {
          callbacks: {
            label: (ctx) => {
              const total = ctx.dataset.data.reduce((a, b) => a + b, 0);
              const pct = total > 0 ? ((ctx.raw / total) * 100).toFixed(1) : 0;
              return `${ctx.label}: ${ctx.raw} (${pct}%)`;
            },
          },
        },
      },
    },
  });
}

function renderRechargeByCategoryChart(byCategory) {
  const ctx = document.getElementById('chart-rechargeByCategory');
  if (!ctx) return;
  if (chartInstances['chart-rechargeByCategory']) chartInstances['chart-rechargeByCategory'].destroy();

  const entries = Object.entries(byCategory).filter(([, v]) => v > 0);
  if (!entries.length) return;

  const catColors = { 'Litière': '#1C1C1C', 'Box Jouet': '#FADB7F', 'Fontaines & Filtres': '#A2D2E4', 'APE (antiparasitaires)': '#D0BCE7', 'Autre': '#9ca3af' };

  chartInstances['chart-rechargeByCategory'] = new Chart(ctx, {
    type: 'doughnut',
    data: {
      labels: entries.map(([k]) => k),
      datasets: [{
        data: entries.map(([, v]) => v),
        backgroundColor: entries.map(([k]) => catColors[k] || '#6b7280'),
        borderWidth: 2,
        borderColor: '#fff',
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: true, position: 'bottom', labels: { font: { size: 11 }, padding: 10, boxWidth: 14 } },
        tooltip: {
          callbacks: {
            label: (ctx) => {
              const total = ctx.dataset.data.reduce((a, b) => a + b, 0);
              const pct = total > 0 ? ((ctx.raw / total) * 100).toFixed(1) : 0;
              return `${ctx.label}: ${ctx.raw} (${pct}%)`;
            },
          },
        },
      },
    },
  });
}

// ============================================================
// PRODUCT BREAKDOWN
// ============================================================

let productPeriod = 'mtd';
let productDateRange = null; // { start, end } for custom range
let _productData = null;             // last product-breakdown response (categories + allTypes)
let _productSelectedCategory = null; // name of category filtering the detailed table, or null

let _productExpandedTypes = new Set(); // type names currently expanded in the detail table

function escapeHtml(s) {
  return String(s == null ? '' : s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

function renderProductTypesTable() {
  const tableEl = document.getElementById('productTypesTable');
  const titleEl = document.getElementById('productTableTitle');
  const resetBtn = document.getElementById('productTableResetBtn');
  if (!tableEl || !_productData) return;

  // Build the list of allowed types based on selected category
  let rows = _productData.allTypes;
  if (_productSelectedCategory) {
    const cat = _productData.categories.find(c => c.name === _productSelectedCategory);
    if (cat && Array.isArray(cat.types)) {
      const allowed = new Set(cat.types);
      rows = _productData.allTypes.filter(t => allowed.has(t.type));
    }
  }

  if (titleEl) {
    titleEl.textContent = _productSelectedCategory
      ? `Détail — ${_productSelectedCategory}`
      : 'Détail par type de produit';
  }
  if (resetBtn) resetBtn.style.display = _productSelectedCategory ? '' : 'none';

  const renderRow = (t) => {
    const isExpanded = _productExpandedTypes.has(t.type);
    const variants = t.variants || [];
    const chevron = isExpanded ? '▾' : '▸';
    const typeAttr = escapeHtml(t.type || '');
    const mainRow = `
      <tr class="product-type-row ${isExpanded ? 'expanded' : ''}" data-type="${typeAttr}" role="button" tabindex="0">
        <td class="product-name">
          <span class="product-type-chevron">${chevron}</span>
          ${escapeHtml(t.type || 'Non défini')}
          <span class="product-type-variants-count">${variants.length} SKU${variants.length > 1 ? 's' : ''}</span>
        </td>
        <td>${fmtNumber(t.units)}</td>
        <td>${fmtCurrency(t.ca)}</td>
        <td>${t.pctOfTotal.toFixed(1)}%</td>
      </tr>
    `;
    if (!isExpanded) return mainRow;

    const subRows = variants.length === 0
      ? `<tr class="product-type-variant-row"><td colspan="4" style="padding:10px 16px 10px 40px;color:var(--text-muted);font-style:italic;">Aucun SKU trouvé.</td></tr>`
      : variants.map(v => `
        <tr class="product-type-variant-row">
          <td class="product-variant-name">
            <span class="product-variant-sku">${escapeHtml(v.sku || '—')}</span>
            <span class="product-variant-title">${escapeHtml(v.title)}${v.variantTitle ? ` <span class="product-variant-title-mod">— ${escapeHtml(v.variantTitle)}</span>` : ''}</span>
          </td>
          <td>${fmtNumber(v.units)}</td>
          <td>${fmtCurrency(v.ca)}</td>
          <td>${v.pctOfType.toFixed(1)}% du type</td>
        </tr>
      `).join('');

    return mainRow + subRows;
  };

  tableEl.innerHTML = `
    <table>
      <thead>
        <tr>
          <th>Type de produit</th>
          <th>Unités</th>
          <th>CA</th>
          <th>% du total</th>
        </tr>
      </thead>
      <tbody>
        ${rows.length === 0 ? `
          <tr><td colspan="4" style="text-align:center;padding:20px;color:var(--text-muted);">Aucun produit vendu pour cette catégorie sur la période.</td></tr>
        ` : rows.map(renderRow).join('')}
      </tbody>
    </table>
  `;

  // Row click → toggle expansion
  tableEl.querySelectorAll('.product-type-row').forEach(row => {
    const toggle = () => {
      const type = row.getAttribute('data-type');
      if (_productExpandedTypes.has(type)) _productExpandedTypes.delete(type);
      else _productExpandedTypes.add(type);
      renderProductTypesTable();
    };
    row.addEventListener('click', toggle);
    row.addEventListener('keydown', e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(); } });
  });
}

// ============================================================
// FOCUS COLLECTION — compare a focus tag vs a control tag
// ============================================================
let _shopifyIndexLoaded = false;

async function loadShopifyProductIndex() {
  if (_shopifyIndexLoaded) return;
  try {
    const res = await fetch('/api/shopify/product-index');
    const data = await res.json();
    if (!data.configured) return;
    const tagsList = document.getElementById('shopifyTagsList');
    const typesList = document.getElementById('shopifyProductTypesList');
    if (tagsList) tagsList.innerHTML = (data.tags || []).map(t => `<option value="${t.replace(/"/g, '&quot;')}">`).join('');
    if (typesList) typesList.innerHTML = (data.productTypes || []).map(t => `<option value="${t.replace(/"/g, '&quot;')}">`).join('');
    _shopifyIndexLoaded = true;
  } catch (err) {
    console.error('[FocusCollection] Failed to load Shopify index:', err);
  }
}

function fmtDeltaPct(v) {
  if (v === null || v === undefined || !Number.isFinite(v)) return { text: '—', cls: 'delta-neutral' };
  const sign = v >= 0 ? '+' : '';
  const cls = v > 2 ? 'delta-up' : v < -2 ? 'delta-down' : 'delta-neutral';
  return { text: `${sign}${v.toFixed(0)}%`, cls };
}

function renderFocusTopList(products) {
  if (!products || products.length === 0) return '<div class="focus-top-empty">Aucune vente sur la période.</div>';
  return products.map((p, i) => `
    <div class="focus-top-row">
      <span class="focus-top-rank">${i + 1}</span>
      <span class="focus-top-name">${p.title || p.productId}</span>
      <span class="focus-top-metric">${fmtCurrency(p.ca)}</span>
      <span class="focus-top-metric focus-top-metric-units">${p.units} u.</span>
    </div>
  `).join('');
}

async function runFocusComparison() {
  const focusTag = document.getElementById('focusTagInput').value.trim();
  const controlTag = document.getElementById('controlTagInput').value.trim();
  const scope = document.getElementById('focusScopeInput').value.trim();
  const results = document.getElementById('focusCollectionResults');
  const empty = document.getElementById('focusCollectionEmpty');
  const btn = document.getElementById('focusCompareBtn');

  if (!focusTag || !controlTag) {
    alert('Renseigne un tag Focus et un tag Témoin.');
    return;
  }

  const origLabel = btn.textContent;
  btn.disabled = true;
  btn.textContent = '⏳ Chargement...';
  results.style.display = 'none';
  empty.style.display = 'none';

  try {
    // Same period as the Data Produits tab
    const qs = new URLSearchParams();
    qs.set('focus', focusTag);
    qs.set('control', controlTag);
    if (scope) qs.set('scope', scope);
    if (productDateRange) {
      qs.set('start', productDateRange.start);
      qs.set('end', productDateRange.end);
    } else {
      qs.set('period', productPeriod);
    }

    const res = await fetch('/api/collection-comparison?' + qs.toString());
    const data = await res.json();

    if (data.error) { alert('Erreur : ' + data.error); return; }
    if (data.empty) { empty.style.display = 'block'; return; }

    // Card labels
    document.getElementById('focusCardTagLabel').textContent = data.focus.tag;
    document.getElementById('controlCardTagLabel').textContent = data.control.tag + ' (témoin)';
    document.getElementById('focusCardMeta').textContent = `${data.focus.productCount} produits (${data.focus.soldProductCount} vendus)`;
    document.getElementById('controlCardMeta').textContent = `${data.control.productCount} produits (${data.control.soldProductCount} vendus)`;

    // Primary metrics
    const setText = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v; };
    setText('focusCardCA', fmtCurrency(data.focus.ca));
    setText('focusCardUnits', fmtNumber(data.focus.units));
    setText('focusCardAOV', fmtCurrency(data.focus.aov));
    setText('controlCardCA', fmtCurrency(data.control.ca));
    setText('controlCardUnits', fmtNumber(data.control.units));
    setText('controlCardAOV', fmtCurrency(data.control.aov));

    // Normalized metrics
    setText('focusCardCAPerProduct', fmtCurrency(data.focus.caPerProduct));
    setText('focusCardUnitsPerProduct', data.focus.unitsPerProduct.toFixed(1));
    setText('focusCardPctScope', data.focus.pctOfScope !== null ? data.focus.pctOfScope.toFixed(1) + '%' : '—');
    setText('controlCardCAPerProduct', fmtCurrency(data.control.caPerProduct));
    setText('controlCardUnitsPerProduct', data.control.unitsPerProduct.toFixed(1));
    setText('controlCardPctScope', data.control.pctOfScope !== null ? data.control.pctOfScope.toFixed(1) + '%' : '—');

    // Relative deltas
    const applyDelta = (id, delta) => {
      const el = document.getElementById(id);
      if (!el) return;
      const fmt = fmtDeltaPct(delta);
      el.textContent = fmt.text;
      el.className = 'focus-relative-val ' + fmt.cls;
    };
    applyDelta('focusRelCAPerProduct', data.relative.caPerProduct);
    applyDelta('focusRelUnitsPerProduct', data.relative.unitsPerProduct);
    applyDelta('focusRelAOV', data.relative.aov);

    // Top products
    document.getElementById('focusTopTitle').textContent = `Top 5 produits — ${data.focus.tag}`;
    document.getElementById('controlTopTitle').textContent = `Top 5 produits — ${data.control.tag}`;
    document.getElementById('focusTopList').innerHTML = renderFocusTopList(data.focus.topProducts);
    document.getElementById('controlTopList').innerHTML = renderFocusTopList(data.control.topProducts);

    results.style.display = 'block';
  } catch (err) {
    console.error('[FocusCollection] Comparison failed:', err);
    alert('Erreur lors de la comparaison.');
  } finally {
    btn.disabled = false;
    btn.textContent = origLabel;
  }
}

async function loadProductBreakdown(period) {
  if (period) { productPeriod = period; productDateRange = null; }

  // Show loader overlay
  const page = document.querySelector('.product-page');
  let loader = document.getElementById('productLoader');
  if (!loader) {
    loader = document.createElement('div');
    loader.id = 'productLoader';
    loader.className = 'product-loading-overlay';
    loader.innerHTML = '<div class="spinner"></div><p>Chargement des données produits...</p>';
    page.appendChild(loader);
  }
  loader.style.display = 'flex';

  try {
    const qs = productDateRange
      ? `start=${productDateRange.start}&end=${productDateRange.end}`
      : `period=${productPeriod}`;
    const res = await fetch(`/api/product-breakdown?${qs}`);
    const data = await res.json();
    const section = document.getElementById('productBreakdownSection');

    if (!data.configured || !data.categories || data.categories.length === 0) {
      section.style.display = 'none';
      loader.style.display = 'none';
      return;
    }

    section.style.display = 'block';
    document.getElementById('productPeriodLabel').textContent = `${data.period.label} — J${data.period.daysElapsed}/${data.period.daysTotal}`;
    document.getElementById('productDateStart').value = data.period.start;
    document.getElementById('productDateEnd').value = data.period.end;

    // Doughnut chart
    const ctx = document.getElementById('chart-productBreakdown');
    if (ctx) {
      if (chartInstances['chart-productBreakdown']) chartInstances['chart-productBreakdown'].destroy();

      chartInstances['chart-productBreakdown'] = new Chart(ctx, {
        type: 'doughnut',
        data: {
          labels: data.categories.map(c => c.name),
          datasets: [{
            data: data.categories.map(c => c.ca),
            backgroundColor: data.categories.map(c => c.color),
            borderWidth: 2,
            borderColor: '#fff',
          }],
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          cutout: '60%',
          plugins: {
            legend: { display: false },
            tooltip: {
              ...TOOLTIP_CONFIG,
              callbacks: {
                label: function(ctx) {
                  return ` ${ctx.label}: ${fmtCurrency(ctx.parsed)} (${data.categories[ctx.dataIndex].pctOfTotal.toFixed(1)}%)`;
                },
              },
            },
          },
          animation: { duration: 800 },
        },
      });
    }

    // Legend
    const legendEl = document.getElementById('legend-productBreakdown');
    legendEl.innerHTML = data.categories.map(c => `
      <div class="legend-item">
        <div class="legend-dot" style="background:${c.color}"></div>
        <span class="legend-label">${c.name}</span>
        <span class="legend-value">${fmtCurrency(c.ca)} (${c.pctOfTotal.toFixed(0)}%)</span>
      </div>
    `).join('');

    // Store data + filter state for click-to-filter interaction
    _productData = data;
    _productSelectedCategory = null;
    _productExpandedTypes = new Set();

    // Category cards with objectives
    const listEl = document.getElementById('productCategoriesList');
    listEl.innerHTML = data.categories.map(c => {
      const hasObj = c.objectiveCA > 0;
      const pct = Math.min(c.progressCA, 100);
      const timePct = data.period.daysElapsed / data.period.daysTotal * 100;
      const onTrack = c.progressCA >= timePct * 0.85;
      const projPct = hasObj ? Math.min((c.projectedCA / c.objectiveCA) * 100, 100) : 0;

      return `
        <div class="product-cat-card" data-cat-name="${c.name}" role="button" tabindex="0">
          <div class="product-cat-header">
            <div class="product-cat-dot" style="background:${c.color}"></div>
            <h4>${c.name}</h4>
            ${hasObj ? `<span class="product-cat-obj-pct">obj ${c.pct}% du total</span>` : ''}
          </div>
          <div class="product-cat-metrics">
            <div class="product-cat-metric">
              <span class="product-cat-val">${fmtCurrency(c.ca)}</span>
              <span class="product-cat-label">CA</span>
            </div>
            <div class="product-cat-metric">
              <span class="product-cat-val">${fmtNumber(c.units)}</span>
              <span class="product-cat-label">Unités</span>
            </div>
            <div class="product-cat-metric">
              <span class="product-cat-val">${c.pctOfTotal.toFixed(1)}%</span>
              <span class="product-cat-label">% du CA</span>
            </div>
          </div>
          ${hasObj ? `
            <div class="product-cat-progress">
              <div class="obj-progress-row">
                <div class="obj-progress-bar">
                  <div class="obj-progress-fill" style="width:${pct}%"></div>
                  <div class="obj-progress-projected" style="width:${projPct}%;opacity:0.25"></div>
                </div>
                <span class="obj-pct" style="color:${c.progressCA >= 100 ? BRAND.green : onTrack ? 'var(--text-secondary)' : BRAND.red}">${c.progressCA.toFixed(0)}%</span>
              </div>
              <div class="product-cat-obj-details">
                <span>Objectif : ${fmtK(c.objectiveCA)}</span>
                <span>Projection : <strong style="color:${c.projectedCA >= c.objectiveCA ? BRAND.green : BRAND.red}">${fmtK(c.projectedCA)}</strong></span>
              </div>
            </div>
          ` : ''}
        </div>
      `;
    }).join('');

    // Detailed types table (initial render: all types, no filter)
    renderProductTypesTable();
    if (window.Cockpit) Cockpit.loadMarginProducts();

    // Category card click → filter the detailed table on that category
    document.querySelectorAll('#productCategoriesList .product-cat-card').forEach(card => {
      const handler = () => {
        const name = card.getAttribute('data-cat-name');
        // Toggle: re-clicking the active one clears the filter
        _productSelectedCategory = (_productSelectedCategory === name) ? null : name;
        document.querySelectorAll('#productCategoriesList .product-cat-card').forEach(c => c.classList.remove('active'));
        if (_productSelectedCategory) card.classList.add('active');
        renderProductTypesTable();
      };
      card.addEventListener('click', handler);
      card.addEventListener('keydown', e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handler(); } });
    });

  } catch (err) {
    console.error('Product breakdown error:', err);
  } finally {
    const loader = document.getElementById('productLoader');
    if (loader) loader.style.display = 'none';
  }
}

// ============================================================
// META ANALYSIS
// ============================================================

let metaAnalysisDays = 15;
let metaAnalysisLoadedDays = null;
let metaAnalysisDateRange = null; // { start: 'YYYY-MM-DD', end: 'YYYY-MM-DD' } for custom range
let metaAnalysisLoadedRange = null;

function renderMetaKpiChange(current, previous, invert) {
  if (!previous || previous === 0) return '';
  const pct = ((current - previous) / Math.abs(previous)) * 100;
  const isGood = invert ? pct < 0 : pct > 0;
  const color = isGood ? 'var(--green)' : 'var(--red)';
  const arrow = pct > 0 ? '&#9650;' : '&#9660;';
  return `<div class="meta-kpi-comp" style="color:${color}">${arrow} ${Math.abs(pct).toFixed(1)}%</div>`;
}

function renderMetaCpaTrendChart(dailyTrend) {
  const ctx = document.getElementById('chart-metaCpaTrend');
  if (!ctx || !dailyTrend?.length) return;
  if (chartInstances['chart-metaCpaTrend']) chartInstances['chart-metaCpaTrend'].destroy();

  const labels = dailyTrend.map(d => {
    const date = new Date(d.date);
    return date.toLocaleDateString('fr-FR', { day: 'numeric', month: 'short' });
  });

  chartInstances['chart-metaCpaTrend'] = new Chart(ctx, {
    type: 'line',
    data: {
      labels,
      datasets: [
        { label: 'CPA (€)', data: dailyTrend.map(d => d.cpa), borderColor: '#E32C2B', backgroundColor: 'rgba(227,44,43,0.08)', fill: true, tension: 0.3, pointRadius: 3, yAxisID: 'y' },
        { label: 'CPM (€)', data: dailyTrend.map(d => d.cpm), borderColor: '#E8B93A', borderDash: [4, 3], fill: false, tension: 0.3, pointRadius: 2, yAxisID: 'y' },
        { label: 'ROAS', data: dailyTrend.map(d => d.roas), borderColor: '#1C1C1C', fill: false, tension: 0.3, pointRadius: 3, yAxisID: 'y1' },
        { label: 'CTR Link (%)', data: dailyTrend.map(d => d.ctrLink), borderColor: '#1E8E5A', borderDash: [6, 3], fill: false, tension: 0.3, pointRadius: 2, yAxisID: 'y2' },
      ],
    },
    options: {
      responsive: true, maintainAspectRatio: false,
      interaction: { mode: 'index', intersect: false },
      plugins: { legend: { display: true, position: 'top', labels: { font: { size: 11 }, usePointStyle: true } }, tooltip: { ...TOOLTIP_CONFIG } },
      scales: {
        x: { grid: { display: false }, ticks: { font: { size: 10 }, maxTicksLimit: 10 } },
        y: { position: 'left', grid: { color: 'rgba(28,28,28,.08)' }, title: { display: true, text: 'CPA / CPM (€)', font: { size: 10 } }, ticks: { font: { size: 10 }, callback: v => v.toFixed(0) + '€' } },
        y1: { position: 'right', grid: { display: false }, title: { display: true, text: 'ROAS', font: { size: 10 } }, ticks: { font: { size: 10 }, callback: v => v.toFixed(1) + 'x' } },
        y2: { position: 'right', grid: { display: false }, title: { display: true, text: 'CTR Link', font: { size: 10 } }, ticks: { font: { size: 10 }, callback: v => v.toFixed(1) + '%' } },
      },
    },
  });
}

function renderMetaCampaignPieChart(campaigns) {
  const ctx = document.getElementById('chart-metaCampaignSpend');
  if (!ctx || !campaigns?.length) return;
  if (chartInstances['chart-metaCampaignSpend']) chartInstances['chart-metaCampaignSpend'].destroy();

  const colors = ['#1C1C1C', '#FADB7F', '#A2D2E4', '#FBD4DC', '#D0BCE7', '#C4E8E6', '#E8B93A', '#7EB7CC', '#B45309', '#1E8E5A'];
  const total = campaigns.reduce((s, c) => s + c.spend, 0);
  // Group small campaigns into "Autres"
  const labels = [], values = [];
  let autresSpend = 0;
  campaigns.forEach(c => {
    if (c.spend / total < 0.03 && campaigns.length > 6) { autresSpend += c.spend; }
    else { labels.push(c.name.length > 25 ? c.name.substring(0, 25) + '...' : c.name); values.push(c.spend); }
  });
  if (autresSpend > 0) { labels.push('Autres'); values.push(autresSpend); }

  chartInstances['chart-metaCampaignSpend'] = new Chart(ctx, {
    type: 'doughnut',
    data: { labels, datasets: [{ data: values, backgroundColor: colors.slice(0, labels.length), borderWidth: 2, borderColor: '#fff' }] },
    options: {
      responsive: true, maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
        tooltip: { ...TOOLTIP_CONFIG, callbacks: { label: ctx => `${ctx.label}: ${ctx.parsed.toFixed(0)}€ (${(ctx.parsed / total * 100).toFixed(1)}%)` } },
      },
    },
  });

  const legendEl = document.getElementById('legend-metaCampaigns');
  if (legendEl) {
    legendEl.innerHTML = labels.map((l, i) => {
      const pct = (values[i] / total * 100).toFixed(1);
      return `<span style="display:inline-flex;align-items:center;gap:4px;margin-right:10px;margin-bottom:4px;font-size:11px;">
        <span style="width:8px;height:8px;border-radius:50%;background:${colors[i]};display:inline-block;"></span>
        ${l} ${pct}%
      </span>`;
    }).join('');
  }
}

let _metaAllTopAds = [];

function renderMetaAdCards(ads) {
  return ads.map(ad => `
    <div class="meta-ad-card">
      <div class="meta-ad-visual">
        ${ad.thumbnailUrl || ad.imageUrl
          ? `<img src="${ad.imageUrl || ad.thumbnailUrl}" alt="${ad.name}" />`
          : `<div class="meta-ad-no-img">Pas de visuel</div>`}
      </div>
      <div class="meta-ad-info">
        <h4 class="meta-ad-name">${ad.name}</h4>
        <div class="meta-ad-campaign">${ad.campaignName}${ad.isVideo ? ' <span class="meta-ad-tag">VIDEO</span>' : ''}</div>
        <a class="meta-ad-link" href="${ad.adsManagerUrl || '#'}" target="_blank" rel="noopener">Voir dans Ads Manager &#8599;</a>
        <div class="meta-ad-metrics">
          <div class="meta-metric"><span class="meta-metric-val">${ad.roas.toFixed(2)}x</span><span class="meta-metric-label">ROAS</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.spend.toFixed(0)}€</span><span class="meta-metric-label">Spend</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.revenue.toFixed(0)}€</span><span class="meta-metric-label">Revenue</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.purchases}</span><span class="meta-metric-label">Achats</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.cpa.toFixed(0)}€</span><span class="meta-metric-label">CPA</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.hookRate !== null ? ad.hookRate.toFixed(1) + '%' : '—'}</span><span class="meta-metric-label">Hook Rate</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.holdRate !== null ? ad.holdRate.toFixed(1) + '%' : '—'}</span><span class="meta-metric-label">Hold Rate</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.ctrLink.toFixed(2)}%</span><span class="meta-metric-label">CTR Link</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.cpcLink.toFixed(2)}€</span><span class="meta-metric-label">CPC Link</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.cpm.toFixed(1)}€</span><span class="meta-metric-label">CPM</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.frequency.toFixed(1)}</span><span class="meta-metric-label">Freq.</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ad.ctr.toFixed(2)}%</span><span class="meta-metric-label">CTR All</span></div>
        </div>
      </div>
    </div>
  `).join('');
}

let _metaCurrentAdFilter = 'all';
let _metaMinSpend = parseFloat(localStorage.getItem('metaMinSpend') || '0') || 0;

function filterMetaAds(type) {
  if (type) _metaCurrentAdFilter = type;
  let filtered = _metaAllTopAds;
  if (_metaCurrentAdFilter === 'video') filtered = filtered.filter(a => a.isVideo);
  else if (_metaCurrentAdFilter === 'static') filtered = filtered.filter(a => !a.isVideo);
  else if (_metaCurrentAdFilter === 'acquisition') filtered = filtered.filter(a => a.campaignType === 'acquisition');
  else if (_metaCurrentAdFilter === 'retargeting') filtered = filtered.filter(a => a.campaignType === 'retargeting');
  if (_metaMinSpend > 0) filtered = filtered.filter(a => (a.spend || 0) >= _metaMinSpend);
  document.getElementById('metaTopAds').innerHTML = renderMetaAdCards(filtered.slice(0, 50));
}

// ============================================================
// Test créas monitor — loader + renderer
// ============================================================
async function loadTestMonitor(triggerSend) {
  const container = document.getElementById('testMonitorContent');
  if (!container) return;
  container.innerHTML = '<div style="color:#7A7A7A;padding:12px;font-size:12px;">Chargement…</div>';
  const url = triggerSend ? '/api/meta/test-monitor?send=1' : '/api/meta/test-monitor';
  try {
    const res = await fetch(url, { credentials: 'same-origin' });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const data = await res.json();
    // Met à jour le sous-titre avec le nom-de-match effectif (peut avoir changé dans test_rules.json)
    const matchEl = document.getElementById('testMonitorMatch');
    if (matchEl && data.rules && data.rules.campaign_name_match) {
      matchEl.textContent = data.rules.campaign_name_match;
    }
    renderTestMonitor(data);
    if (triggerSend) {
      // Feedback discret sur l'envoi
      const msg = data.email && data.email.sent
        ? `✓ Email envoyé (${data.email.subject || 'sujet non retourné'})`
        : `Email non envoyé — ${data.email && data.email.reason ? data.email.reason : 'raison inconnue'}`;
      alert(msg);
    }
  } catch (err) {
    container.innerHTML = `<div style="color:#E32C2B;padding:12px;font-size:12px;">Erreur : ${err.message}</div>`;
  }
}

function renderTestMonitor(data) {
  const container = document.getElementById('testMonitorContent');
  if (!container) return;
  if (!data || !data.items || data.items.length === 0) {
    container.innerHTML = `<div style="color:#7A7A7A;padding:14px;font-size:12px;background:#F4F4F0;border:1px dashed #1C1C1C;">Aucun ad de test trouvé (campagnes contenant "${data && data.rules ? data.rules.campaign_name_match : 'TEST'}"). Vérifie que meta_ad_daily est bien peuplé et que les campagnes de test portent ce mot-clé dans leur nom.</div>`;
    return;
  }
  const bv = data.byVerdict;
  const kpiCards = [
    { label: 'KILL', value: bv.KILL, bg: '#FDE7E7', fg: '#E32C2B' },
    { label: 'KILL_EXTENDED', value: bv.KILL_EXTENDED, bg: '#FEF3C7', fg: '#B45309' },
    { label: 'GRADUATE', value: bv.GRADUATE, bg: '#E3F4EA', fg: '#1E8E5A' },
    { label: 'CONTINUE', value: bv.CONTINUE, bg: '#F4F4F0', fg: '#1C1C1C' },
  ];
  const kpisHtml = kpiCards.map(k => `
    <div style="background:${k.bg};padding:10px 12px;flex:1;min-width:110px;">
      <div style="font-size:10px;text-transform:uppercase;font-weight:600;color:${k.fg};letter-spacing:0.05em;">${k.label}</div>
      <div style="font-size:22px;font-weight:700;color:${k.fg};">${k.value}</div>
    </div>
  `).join('');

  const verdictColors = {
    KILL: { bg: '#FDE7E7', fg: '#E32C2B' },
    KILL_EXTENDED: { bg: '#FEF3C7', fg: '#B45309' },
    GRADUATE: { bg: '#E3F4EA', fg: '#1E8E5A' },
    CONTINUE: { bg: '#F4F4F0', fg: '#1C1C1C' },
  };
  const order = { KILL: 0, KILL_EXTENDED: 1, GRADUATE: 2, CONTINUE: 3 };
  const sorted = [...data.items].sort((a, b) => (order[a.verdict] - order[b.verdict]) || (b.spend - a.spend));

  const fmtEur = v => new Intl.NumberFormat('fr-FR', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 }).format(v || 0);
  const fmtPct = (v, d = 2) => v == null ? '—' : `${(v * 100).toFixed(d)}%`;
  const escapeHtml = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  const rows = sorted.map(i => {
    const c = verdictColors[i.verdict] || verdictColors.CONTINUE;
    return `
      <tr style="border-bottom:1px solid rgba(28,28,28,.14);">
        <td style="padding:6px 8px;"><span style="display:inline-block;padding:2px 8px;background:${c.bg};color:${c.fg};font-weight:600;font-size:10px;letter-spacing:0.03em;">${i.verdict}</span></td>
        <td style="padding:6px 8px;font-family:monospace;font-size:11px;max-width:280px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${escapeHtml(i.ad_name || '')}">${escapeHtml(i.ad_name || i.ad_id)}</td>
        <td style="padding:6px 8px;font-size:11px;color:#7A7A7A;max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${escapeHtml(i.adset_name || '')}">${escapeHtml(i.adset_name || '')}</td>
        <td style="padding:6px 8px;text-align:right;font-variant-numeric:tabular-nums;font-size:11px;">${i.days_active}j</td>
        <td style="padding:6px 8px;text-align:right;font-variant-numeric:tabular-nums;font-size:11px;">${fmtEur(i.spend)}</td>
        <td style="padding:6px 8px;text-align:right;font-variant-numeric:tabular-nums;font-size:11px;">${i.purchases}</td>
        <td style="padding:6px 8px;text-align:right;font-variant-numeric:tabular-nums;font-size:11px;">${i.purchases > 0 ? fmtEur(i.cpa) : '—'}</td>
        <td style="padding:6px 8px;text-align:right;font-variant-numeric:tabular-nums;font-size:11px;">${fmtPct(i.ctr_link)}</td>
        <td style="padding:6px 8px;text-align:right;font-variant-numeric:tabular-nums;font-size:11px;">${i.is_video ? fmtPct(i.hook_rate) : '—'}</td>
        <td style="padding:6px 8px;font-size:10px;color:${c.fg};">${escapeHtml(i.reason)}</td>
      </tr>
    `;
  }).join('');

  container.innerHTML = `
    <div style="display:flex;gap:10px;margin-bottom:12px;flex-wrap:wrap;">${kpisHtml}</div>
    <div style="font-size:11px;color:#7A7A7A;margin-bottom:8px;">${data.total} ads évalués · règles chargées depuis <code>data/test_rules.json</code> · kill_spend ${data.rules.kill_spend} € · extend_spend ${data.rules.extend_spend} € · graduate ≥ ${data.rules.graduate_min_purchases} achats à CPA ≤ ${data.rules.graduate_cpa_max} €</div>
    <div style="overflow-x:auto;">
      <table style="width:100%;border-collapse:collapse;font-size:12px;">
        <thead>
          <tr style="text-align:left;">
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;">Verdict</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;">Ad</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;">Adset</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;text-align:right;">Jours</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;text-align:right;">Spend</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;text-align:right;">Achats</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;text-align:right;">CPA</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;text-align:right;">CTR link</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;text-align:right;">Hook</th>
            <th style="padding:8px;font-size:10px;text-transform:uppercase;color:#7A7A7A;">Raison</th>
          </tr>
        </thead>
        <tbody>${rows}</tbody>
      </table>
    </div>`;
}

async function loadMetaAnalysis(forceDays, forceRefresh) {
  const range = metaAnalysisDateRange;
  const days = forceDays || metaAnalysisDays;

  // Cache check: skip if already loaded with same params
  if (!forceRefresh) {
    if (range && metaAnalysisLoadedRange &&
        metaAnalysisLoadedRange.start === range.start && metaAnalysisLoadedRange.end === range.end) return;
    if (!range && metaAnalysisLoadedDays === days) return;
  }

  const loading = document.getElementById('metaLoading');
  const results = document.getElementById('metaResults');
  loading.style.display = 'flex';
  loading.innerHTML = '<div class="spinner"></div><p>Analyse Meta en cours... (peut prendre 30s)</p>';
  results.style.display = 'none';

  try {
    let qs = range ? `start=${range.start}&end=${range.end}` : `days=${days}`;
    if (forceRefresh) qs += '&refresh=1';
    const res = await fetch(`/api/meta/analysis?${qs}`);
    const data = await res.json();

    if (data.error) {
      loading.innerHTML = `<p style="color:var(--red)">Erreur: ${data.error}</p>`;
      return;
    }

    const t = data.accountTotals;
    const c = data.compTotals || {};

    // 0. KPI Summary Cards
    document.getElementById('metaKpiGrid').innerHTML = [
      { label: 'Spend', val: `${t.spend.toFixed(0)}€`, comp: renderMetaKpiChange(t.spend, c.spend, true) },
      { label: 'Revenue', val: `${t.revenue.toFixed(0)}€`, comp: renderMetaKpiChange(t.revenue, c.revenue, false) },
      { label: 'ROAS', val: `${t.roas.toFixed(2)}x`, comp: renderMetaKpiChange(t.roas, c.roas, false) },
      { label: 'CPA', val: `${t.cpa.toFixed(0)}€`, comp: renderMetaKpiChange(t.cpa, c.cpa, true) },
      { label: 'Achats', val: `${t.purchases}`, comp: renderMetaKpiChange(t.purchases, c.purchases, false) },
      { label: 'CPM', val: `${t.cpm.toFixed(1)}€`, comp: renderMetaKpiChange(t.cpm, c.cpm, true) },
    ].map(kpi => `
      <div class="meta-kpi-card">
        <div class="meta-kpi-label">${kpi.label}</div>
        <div class="meta-kpi-val">${kpi.val}</div>
        ${kpi.comp}
      </div>
    `).join('');

    // 1. Charts
    renderMetaCpaTrendChart(data.dailyTrend);
    renderMetaCampaignPieChart(data.campaignBreakdown);

    // 2. Top Ads (with filter support)
    _metaAllTopAds = data.topAds;
    filterMetaAds('all');

    // Analysis for top ads (bug corrigé : topAdsEl n'était pas défini ici → "Erreur de chargement")
    if (data.analysis.topAdsAnalysis) {
      const topAdsEl = document.getElementById('metaTopAds');
      const existingAnalysis = topAdsEl.nextElementSibling;
      if (existingAnalysis && existingAnalysis.classList.contains('meta-analysis-content') && !existingAnalysis.id) {
        existingAnalysis.remove();
      }
      const analysisDiv = document.createElement('div');
      analysisDiv.className = 'meta-analysis-content';
      analysisDiv.innerHTML = renderMarkdown(data.analysis.topAdsAnalysis);
      topAdsEl.after(analysisDiv);
    }

    // 3. New Ads Proposals
    document.getElementById('metaNewAdsProposals').innerHTML = renderMarkdown(data.analysis.newAdsProposals || 'Analyse non disponible.');

    // 4. Top Adsets
    document.getElementById('metaTopAdsets').innerHTML = renderAdsetCards(data.topAdsets);
    document.getElementById('metaScalingAnalysis').innerHTML = renderMarkdown(data.analysis.scalingAnalysis || 'Analyse non disponible.');

    // 5. Worst Adsets
    document.getElementById('metaWorstAdsets').innerHTML = renderAdsetCards(data.worstAdsets);

    // 6. Global Analysis
    document.getElementById('metaGlobalAnalysis').innerHTML = renderMarkdown(data.analysis.globalAnalysis || 'Analyse non disponible.');

    // Show period
    document.getElementById('metaPeriodLabel').textContent = `${data.period.start} → ${data.period.end}`;

    // Update date picker to reflect loaded period
    document.getElementById('metaDateStart').value = data.period.start;
    document.getElementById('metaDateEnd').value = data.period.end;

    loading.style.display = 'none';
    results.style.display = 'block';
    metaAnalysisLoadedDays = range ? null : days;
    metaAnalysisLoadedRange = range ? { ...range } : null;

  } catch (err) {
    console.error('Meta analysis error:', err);
    loading.innerHTML = `<p style="color:var(--red)">Erreur de chargement</p>`;
  }
}

function renderAdsetCards(adsets) {
  return adsets.map(as => `
    <div class="meta-adset-card">
      <div class="meta-adset-header">
        <h4>${as.name}</h4>
        <span class="meta-adset-campaign">${as.campaignName}</span>
      </div>
      <div class="meta-ad-metrics">
        <div class="meta-metric"><span class="meta-metric-val">${as.roas.toFixed(2)}x</span><span class="meta-metric-label">ROAS</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.spend.toFixed(0)}€</span><span class="meta-metric-label">Spend</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.revenue.toFixed(0)}€</span><span class="meta-metric-label">Revenue</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.purchases}</span><span class="meta-metric-label">Achats</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.cpa.toFixed(0)}€</span><span class="meta-metric-label">CPA</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.ctr.toFixed(2)}%</span><span class="meta-metric-label">CTR</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.cpm.toFixed(1)}€</span><span class="meta-metric-label">CPM</span></div>
        <div class="meta-metric"><span class="meta-metric-val">${as.frequency.toFixed(1)}</span><span class="meta-metric-label">Freq.</span></div>
      </div>
    </div>
  `).join('');
}

function renderMarkdown(md) {
  if (!md) return '';
  return md
    .replace(/## (.*)/g, '<h3>$1</h3>')
    .replace(/### (.*)/g, '<h4>$1</h4>')
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/\n- /g, '\n<li>')
    .replace(/<li>([^<]*?)(?=\n|$)/g, '<li>$1</li>')
    .replace(/(<li>.*<\/li>)/gs, '<ul>$1</ul>')
    .replace(/<\/ul>\s*<ul>/g, '')
    .replace(/\n{2,}/g, '</p><p>')
    .replace(/\n/g, '<br>')
    .replace(/^/, '<p>').replace(/$/, '</p>')
    .replace(/<p><h/g, '<h').replace(/<\/h([34])><\/p>/g, '</h$1>')
    .replace(/<p><ul>/g, '<ul>').replace(/<\/ul><\/p>/g, '</ul>');
}

function renderTiktokAdgroupCards(adgroups, type) {
  return adgroups.map(ag => {
    const budgetDisplay = ag.dailyBudget ? `${parseFloat(ag.dailyBudget).toFixed(0)}€/j` : '—';
    const statusBadge = ag.status ? `<span class="budget-status budget-status-${ag.status === 'ENABLE' ? 'active' : 'paused'}">${ag.status === 'ENABLE' ? 'Actif' : ag.status}</span>` : '';

    let actionBtns = '';
    if (type === 'top' && ag.id) {
      const b = parseFloat(ag.dailyBudget || 0);
      actionBtns = `
        <div class="budget-actions" data-adgroup-id="${ag.id}" data-current-budget="${b}">
          <button class="btn-budget btn-budget-up" onclick="applyTiktokBudget('${ag.id}', ${(b * 1.2).toFixed(2)}, this)" title="+20%">+20%</button>
          <button class="btn-budget btn-budget-up" onclick="applyTiktokBudget('${ag.id}', ${(b * 1.5).toFixed(2)}, this)" title="+50%">+50%</button>
          <button class="btn-budget btn-budget-up" onclick="applyTiktokBudget('${ag.id}', ${(b * 2).toFixed(2)}, this)" title="x2">x2</button>
        </div>`;
    } else if (type === 'worst' && ag.id) {
      const b = parseFloat(ag.dailyBudget || 0);
      actionBtns = `
        <div class="budget-actions" data-adgroup-id="${ag.id}" data-current-budget="${b}">
          <button class="btn-budget btn-budget-down" onclick="applyTiktokBudget('${ag.id}', ${(b * 0.5).toFixed(2)}, this)" title="-50%">-50%</button>
          <button class="btn-budget btn-budget-pause" onclick="applyTiktokAction('${ag.id}', 'pause', this)" title="Pause">Pause</button>
        </div>`;
    }

    return `
      <div class="meta-adset-card">
        <div class="meta-adset-header">
          <h4>${ag.name}</h4>
          <span class="meta-adset-campaign">${ag.campaignName}</span>
        </div>
        <div class="meta-ad-metrics">
          <div class="meta-metric"><span class="meta-metric-val">${ag.roas.toFixed(2)}x</span><span class="meta-metric-label">ROAS</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ag.spend.toFixed(0)}€</span><span class="meta-metric-label">Spend</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ag.revenue.toFixed(0)}€</span><span class="meta-metric-label">Revenue</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ag.purchases}</span><span class="meta-metric-label">Achats</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ag.cpa.toFixed(0)}€</span><span class="meta-metric-label">CPA</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ag.ctr.toFixed(2)}%</span><span class="meta-metric-label">CTR</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${ag.cpm.toFixed(1)}€</span><span class="meta-metric-label">CPM</span></div>
          <div class="meta-metric"><span class="meta-metric-val">${budgetDisplay}</span><span class="meta-metric-label">Budget ${statusBadge}</span></div>
        </div>
        ${actionBtns}
      </div>`;
  }).join('');
}

async function applyTiktokBudget(adgroupId, newBudget, btnEl) {
  if (!confirm(`Modifier le budget à ${newBudget.toFixed(0)}€/jour ?`)) return;
  const card = btnEl.closest('.meta-adset-card');
  const actions = card.querySelector('.budget-actions');
  const originalHtml = actions.innerHTML;
  actions.innerHTML = '<span class="budget-loading">Mise à jour...</span>';

  try {
    const res = await fetch('/api/tiktok/update-budget', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ adgroupId, budget: newBudget }),
    });
    const data = await res.json();
    if (data.success) {
      actions.innerHTML = `<span class="budget-success">Budget mis à jour : ${newBudget.toFixed(0)}€/j</span>`;
      // Update the budget display in the metrics
      const metrics = card.querySelectorAll('.meta-metric');
      const budgetMetric = metrics[metrics.length - 1];
      budgetMetric.querySelector('.meta-metric-val').textContent = `${newBudget.toFixed(0)}€/j`;
    } else {
      actions.innerHTML = `<span class="budget-error">Erreur: ${data.error}</span>`;
      setTimeout(() => { actions.innerHTML = originalHtml; }, 3000);
    }
  } catch (err) {
    actions.innerHTML = `<span class="budget-error">Erreur réseau</span>`;
    setTimeout(() => { actions.innerHTML = originalHtml; }, 3000);
  }
}

async function applyTiktokAction(adgroupId, action, btnEl) {
  const label = action === 'pause' ? 'Mettre en pause' : 'Activer';
  if (!confirm(`${label} cet adgroup ?`)) return;
  const card = btnEl.closest('.meta-adset-card');
  const actions = card.querySelector('.budget-actions');
  const originalHtml = actions.innerHTML;
  actions.innerHTML = '<span class="budget-loading">Mise à jour...</span>';

  try {
    const res = await fetch('/api/tiktok/update-budget', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ adgroupId, action }),
    });
    const data = await res.json();
    if (data.success) {
      actions.innerHTML = `<span class="budget-success">${action === 'pause' ? 'Mis en pause' : 'Activé'}</span>`;
    } else {
      actions.innerHTML = `<span class="budget-error">Erreur: ${data.error}</span>`;
      setTimeout(() => { actions.innerHTML = originalHtml; }, 3000);
    }
  } catch (err) {
    actions.innerHTML = `<span class="budget-error">Erreur réseau</span>`;
    setTimeout(() => { actions.innerHTML = originalHtml; }, 3000);
  }
}

// ============================================================
// TIKTOK ANALYSIS
// ============================================================

let tiktokAnalysisDays = 15;
let tiktokAnalysisLoadedDays = null;

async function loadTiktokAnalysis(forceDays) {
  const days = forceDays || tiktokAnalysisDays;
  if (tiktokAnalysisLoadedDays === days) return;

  const loading = document.getElementById('tiktokLoading');
  const results = document.getElementById('tiktokResults');
  loading.style.display = 'flex';
  loading.innerHTML = '<div class="spinner"></div><p>Analyse TikTok en cours... (peut prendre 30s)</p>';
  results.style.display = 'none';

  try {
    const res = await fetch(`/api/tiktok/analysis?days=${days}`);
    const data = await res.json();

    if (data.error) {
      loading.innerHTML = `<p style="color:var(--red)">Erreur: ${data.error}</p>`;
      return;
    }

    // 1. Top 5 Ads (TikTok — no thumbnails, use placeholder)
    const topAdsEl = document.getElementById('tiktokTopAds');
    topAdsEl.innerHTML = data.topAds.map(ad => `
      <div class="meta-ad-card">
        <div class="meta-ad-visual">
          <div class="meta-ad-no-img" style="font-size:24px;">🎵</div>
        </div>
        <div class="meta-ad-info">
          <h4 class="meta-ad-name">${ad.name}</h4>
          <div class="meta-ad-campaign">${ad.campaignName}</div>
          <div class="meta-ad-metrics">
            <div class="meta-metric"><span class="meta-metric-val">${ad.roas.toFixed(2)}x</span><span class="meta-metric-label">ROAS</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.spend.toFixed(0)}€</span><span class="meta-metric-label">Spend</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.revenue.toFixed(0)}€</span><span class="meta-metric-label">Revenue</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.purchases}</span><span class="meta-metric-label">Achats</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.cpa.toFixed(0)}€</span><span class="meta-metric-label">CPA</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.ctr.toFixed(2)}%</span><span class="meta-metric-label">CTR</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.cpm.toFixed(1)}€</span><span class="meta-metric-label">CPM</span></div>
            <div class="meta-metric"><span class="meta-metric-val">${ad.frequency.toFixed(1)}</span><span class="meta-metric-label">Freq.</span></div>
          </div>
        </div>
      </div>
    `).join('');

    // Analysis for top ads
    if (data.analysis.topAdsAnalysis) {
      // Remove any previously injected analysis
      const existingAnalysis = topAdsEl.nextElementSibling;
      if (existingAnalysis && existingAnalysis.classList.contains('meta-analysis-content') && !existingAnalysis.id) {
        existingAnalysis.remove();
      }
      const analysisDiv = document.createElement('div');
      analysisDiv.className = 'meta-analysis-content';
      analysisDiv.innerHTML = renderMarkdown(data.analysis.topAdsAnalysis);
      topAdsEl.after(analysisDiv);
    }

    // 2. New Ads Proposals
    document.getElementById('tiktokNewAdsProposals').innerHTML = renderMarkdown(data.analysis.newAdsProposals || 'Analyse non disponible.');

    // 3. Top Adgroups (with budget actions)
    document.getElementById('tiktokTopAdgroups').innerHTML = renderTiktokAdgroupCards(data.topAdgroups, 'top');
    document.getElementById('tiktokScalingAnalysis').innerHTML = renderMarkdown(data.analysis.scalingAnalysis || 'Analyse non disponible.');

    // 4. Worst Adgroups (with pause/reduce actions)
    document.getElementById('tiktokWorstAdgroups').innerHTML = renderTiktokAdgroupCards(data.worstAdgroups, 'worst');

    // 5. Global Analysis
    document.getElementById('tiktokGlobalAnalysis').innerHTML = renderMarkdown(data.analysis.globalAnalysis || 'Analyse non disponible.');

    // Show period
    document.getElementById('tiktokPeriodLabel').textContent = `${data.period.start} → ${data.period.end}`;

    loading.style.display = 'none';
    results.style.display = 'block';
    tiktokAnalysisLoadedDays = days;

  } catch (err) {
    console.error('TikTok analysis error:', err);
    loading.innerHTML = `<p style="color:var(--red)">Erreur de chargement</p>`;
  }
}

// ============================================================
// TIKTOK SPARK ADS CREATOR
// ============================================================

let sparkSelectedPosts = [];

async function searchSparkPosts(showAll) {
  const keywords = showAll ? '' : document.getElementById('sparkKeywords').value.trim();

  const status = document.getElementById('sparkSearchStatus');
  const grid = document.getElementById('sparkPostsGrid');
  const selBar = document.getElementById('sparkSelectionBar');

  status.style.display = 'flex';
  status.innerHTML = '<div class="spinner" style="width:20px;height:20px;"></div><span style="margin-left:8px;">Chargement des posts...</span>';
  grid.style.display = 'none';
  selBar.style.display = 'none';
  sparkSelectedPosts = [];

  try {
    const url = keywords
      ? `/api/tiktok/spark-posts?keywords=${encodeURIComponent(keywords)}`
      : `/api/tiktok/spark-posts`;
    const res = await fetch(url);
    const data = await res.json();

    if (data.error) {
      status.innerHTML = `<p style="color:var(--red)">Erreur: ${data.error}</p>`;
      return;
    }

    if (data.posts.length === 0) {
      status.innerHTML = `<p style="color:var(--text-muted)">Aucun post trouvé${keywords ? ` pour "${keywords}"` : ''} (${data.total} posts autorisés au total)</p>`;
      return;
    }

    status.innerHTML = keywords
      ? `<span style="color:var(--text-secondary)">${data.filtered} post(s) trouvé(s) sur ${data.total} autorisés</span>`
      : `<span style="color:var(--text-secondary)">${data.total} posts autorisés</span>`;

    grid.innerHTML = data.posts.map(post => {
      const durationStr = post.duration ? `${Math.floor(post.duration)}s` : '';
      const captionShort = (post.caption || '').replace(/"/g, '&quot;').substring(0, 60);
      return `
      <label class="spark-post-card" data-item-id="${post.itemId}">
        <input type="checkbox" class="spark-post-check" value="${post.itemId}"
          data-caption="${captionShort}"
          data-identity-id="${post.identityId || ''}"
          data-auth-code="${post.authCode || ''}"
          data-cover="${post.coverUrl || ''}"
          onchange="updateSparkSelection()" />
        <div class="spark-post-visual">
          ${post.coverUrl ? `<img src="${post.coverUrl}" alt="" />` : '<div class="meta-ad-no-img">Pas de cover</div>'}
        </div>
        <div class="spark-post-info">
          <p class="spark-post-caption">${post.caption || 'Sans caption'}</p>
          <div class="spark-post-stats">
            ${durationStr ? `<span>${durationStr}</span>` : ''}
            ${post.authStatus === 'AUTHORIZED' ? '<span style="color:var(--green)">Autorisé</span>' : ''}
          </div>
          <div class="spark-post-bottom">
            ${post.identityName ? `<span class="spark-post-author">${post.identityName}</span>` : ''}
            <a href="https://www.tiktok.com/@/video/${post.itemId}" target="_blank" rel="noopener" class="spark-post-link" onclick="event.stopPropagation()" title="Voir sur TikTok">
              <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>
            </a>
          </div>
        </div>
        <div class="spark-post-check-icon"></div>
      </label>
    `;}).join('');

    grid.style.display = 'grid';
    selBar.style.display = 'flex';
    updateSparkSelection();

  } catch (err) {
    status.innerHTML = `<p style="color:var(--red)">Erreur réseau</p>`;
  }
}

function formatNumber(n) {
  if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M';
  if (n >= 1000) return (n / 1000).toFixed(1) + 'K';
  return n;
}

function updateSparkSelection() {
  const checks = document.querySelectorAll('.spark-post-check:checked');
  sparkSelectedPosts = Array.from(checks).map(cb => ({
    itemId: cb.value,
    caption: cb.dataset.caption,
    identityId: cb.dataset.identityId,
    coverUrl: cb.dataset.cover,
  }));
  document.getElementById('sparkSelectedCount').textContent = `${sparkSelectedPosts.length} post(s) sélectionné(s)`;

  // Toggle card styling
  document.querySelectorAll('.spark-post-card').forEach(card => {
    card.classList.toggle('selected', card.querySelector('.spark-post-check').checked);
  });
}

function goToSparkStep2() {
  if (sparkSelectedPosts.length === 0) return;
  document.getElementById('sparkStep1').style.display = 'none';
  document.getElementById('sparkStep2').style.display = 'block';

  // Show selected posts summary
  document.getElementById('sparkSelectedPosts').innerHTML = `
    <h4>${sparkSelectedPosts.length} post(s) sélectionné(s)</h4>
    <div class="spark-selected-grid">
      ${sparkSelectedPosts.map(p => `
        <div class="spark-selected-thumb">
          ${p.coverUrl ? `<img src="${p.coverUrl}" alt="" />` : ''}
          <span>${p.caption || 'Post'}</span>
        </div>
      `).join('')}
    </div>`;
}

function backToSparkStep1() {
  document.getElementById('sparkStep2').style.display = 'none';
  document.getElementById('sparkStep1').style.display = 'block';
}

async function createSparkCampaign() {
  const name = document.getElementById('sparkCampName').value.trim();
  const budget = parseFloat(document.getElementById('sparkBudget').value);
  if (!name) return alert('Nom de campagne requis');
  if (!budget || budget < 5) return alert('Budget minimum : 5€/jour');
  if (!confirm(`Créer la campagne "${name}" avec ${sparkSelectedPosts.length} post(s) et un budget de ${budget}€/jour ?`)) return;

  const btn = document.getElementById('sparkCreateBtn');
  btn.disabled = true;
  btn.textContent = 'Création en cours...';

  try {
    const res = await fetch('/api/tiktok/create-spark-campaign', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        campaignName: name,
        dailyBudget: budget,
        posts: sparkSelectedPosts,
      }),
    });
    const data = await res.json();

    document.getElementById('sparkStep2').style.display = 'none';
    document.getElementById('sparkStep3').style.display = 'block';

    if (data.success) {
      const adsOk = data.ads.filter(a => a.success).length;
      const adsFail = data.ads.filter(a => !a.success).length;
      document.getElementById('sparkResult').innerHTML = `
        <div class="spark-result-success">
          <h4>Campagne créée avec succès</h4>
          <div class="spark-result-details">
            <p><strong>Campagne :</strong> ${data.campaignName} (ID: ${data.campaignId})</p>
            <p><strong>Budget :</strong> ${data.dailyBudget}€/jour</p>
            <p><strong>Ads créées :</strong> ${adsOk}/${data.ads.length}</p>
            ${adsFail > 0 ? `<p style="color:var(--red)"><strong>${adsFail} ad(s) en erreur :</strong></p>
              <ul>${data.ads.filter(a => !a.success).map(a => `<li>${a.error}</li>`).join('')}</ul>` : ''}
          </div>
          <button class="btn btn-primary" onclick="resetSparkCreator()" style="margin-top:16px;">Créer une autre campagne</button>
        </div>`;
    } else {
      document.getElementById('sparkResult').innerHTML = `
        <div class="spark-result-error">
          <h4>Erreur lors de la création</h4>
          <p>${data.error}</p>
          <p>Étape : ${data.step || 'inconnue'}</p>
          <button class="btn btn-ghost" onclick="resetSparkCreator()" style="margin-top:16px;">Réessayer</button>
        </div>`;
    }
  } catch (err) {
    document.getElementById('sparkResult').innerHTML = `<div class="spark-result-error"><h4>Erreur réseau</h4><p>${err.message}</p></div>`;
  } finally {
    btn.disabled = false;
    btn.textContent = 'Lancer la campagne';
  }
}

function resetSparkCreator() {
  document.getElementById('sparkStep1').style.display = 'block';
  document.getElementById('sparkStep2').style.display = 'none';
  document.getElementById('sparkStep3').style.display = 'none';
  sparkSelectedPosts = [];
  document.querySelectorAll('.spark-post-check').forEach(cb => { cb.checked = false; });
  updateSparkSelection();
}

// ============================================================
// AMAZON DASHBOARD
// ============================================================

let amazonLoaded = false;
let amazonKpiDays = 0; // 0 = MTD, 15, 30
let amazonDateRange = null; // { start, end } for custom range

async function loadAmazonDashboard(force, days) {
  if (days !== undefined) { amazonKpiDays = days; amazonDateRange = null; }
  if (amazonLoaded && !force && days === undefined && !amazonDateRange) return;

  const loading = document.getElementById('amazonLoading');
  const results = document.getElementById('amazonResults');
  const notConfigured = document.getElementById('amazonNotConfigured');

  loading.style.display = 'flex';
  results.style.display = 'none';
  notConfigured.style.display = 'none';

  try {
    let amzQs = '';
    if (amazonDateRange) {
      amzQs = `?start=${amazonDateRange.start}&end=${amazonDateRange.end}`;
    } else if (amazonKpiDays > 0) {
      amzQs = `?days=${amazonKpiDays}`;
    }
    const res = await fetch(`/api/amazon/dashboard${amzQs}`);
    const data = await res.json();

    if (!data.configured) {
      loading.style.display = 'none';
      notConfigured.style.display = 'block';
      amazonLoaded = true;
      return;
    }

    // Objectives
    if (data.objectives) {
      const obj = data.objectives;

      // Day card
      if (obj.day) {
        const d = obj.day;
        document.getElementById('amz-obj-day-label').textContent = d.label;
        const nowH = new Date();
        const hours = nowH.getHours();
        const mins = String(nowH.getMinutes()).padStart(2, '0');
        const dayTimePct = Math.round(((hours * 60 + nowH.getMinutes()) / 1440) * 100);
        document.getElementById('amz-obj-day-time').textContent = `${hours}h${mins} (${dayTimePct}%)`;
        document.getElementById('amz-obj-day-ca').textContent = fmtK(d.currentCA);
        document.getElementById('amz-obj-day-ca-target').textContent = fmtK(d.dailyCATarget);
        const dayPct = Math.min(d.progressCA, 100);
        document.getElementById('amz-obj-day-ca-bar').style.width = dayPct + '%';
        const dayBadge = document.getElementById('amz-obj-day-ca-pct');
        dayBadge.textContent = d.progressCA.toFixed(0) + '%';
        dayBadge.style.color = d.progressCA >= 100 ? BRAND.green : BRAND.red;

        document.getElementById('amz-obj-day-tacos').textContent = d.tacos.toFixed(1) + '%';
        document.getElementById('amz-obj-day-tacos-target').textContent = d.tacosTarget + '%';
        const dayTacosIndicator = document.getElementById('amz-obj-day-tacos-indicator');
        const dayTacosPct = Math.min((d.tacos / 50) * 100, 100);
        dayTacosIndicator.style.left = dayTacosPct + '%';
        dayTacosIndicator.style.borderColor = d.tacos <= d.tacosTarget ? BRAND.green : BRAND.red;
        document.getElementById('amz-obj-day-tacos-line').style.left = (d.tacosTarget / 50 * 100) + '%';
      }

      // Month card
      if (obj.month) {
        renderAmzObjectivePeriod('month', obj.month);
      }

      // Quarter card
      if (obj.quarter) {
        renderAmzObjectivePeriod('quarter', obj.quarter);
      }
    }

    // KPIs
    document.getElementById('amz-val-ca').textContent = fmtCurrency(data.kpis.ca);
    document.getElementById('amz-val-orders').textContent = fmtNumber(data.kpis.orders);
    document.getElementById('amz-val-tacos').textContent = data.kpis.tacos.toFixed(1) + '%';

    // KPI period label
    const amzPeriodLabel = document.getElementById('amzKpiPeriodLabel');
    if (amzPeriodLabel) amzPeriodLabel.textContent = data.kpis.label || '';

    // Top Products
    const productsEl = document.getElementById('amzTopProducts');
    if (data.topProducts && data.topProducts.length > 0) {
      const totalCA = data.topProducts.reduce((s, p) => s + (p.ca || 0), 0);
      productsEl.innerHTML = `
        <table>
          <thead>
            <tr>
              <th>Produit</th>
              <th>Units sold</th>
              <th>CA</th>
              <th>% du total</th>
            </tr>
          </thead>
          <tbody>
            ${data.topProducts.map(p => `
              <tr>
                <td class="product-name">${p.name || p.asin || '—'}</td>
                <td>${fmtNumber(p.units || 0)}</td>
                <td>${fmtCurrency(p.ca || 0)}</td>
                <td>${totalCA > 0 ? ((p.ca / totalCA) * 100).toFixed(1) : '0'}%</td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      `;
    } else {
      productsEl.innerHTML = '<div class="card" style="text-align:center;padding:24px;color:var(--text-muted);">Données produits non disponibles</div>';
    }

    loading.style.display = 'none';
    results.style.display = 'block';
    amazonLoaded = true;
    if (window.Cockpit) Cockpit.loadAmazonContribution();

  } catch (err) {
    console.error('Amazon dashboard error:', err);
    loading.style.display = 'none';
    notConfigured.style.display = 'block';
  }
}

function renderAmzObjectivePeriod(prefix, data) {
  document.getElementById(`amz-obj-${prefix}-label`).textContent = data.label;
  const timePct = Math.round((data.daysElapsed / data.daysTotal) * 100);
  document.getElementById(`amz-obj-${prefix}-days`).textContent = `J${data.daysElapsed}/${data.daysTotal} (${timePct}%)`;

  // CA
  document.getElementById(`amz-obj-${prefix}-ca`).textContent = fmtK(data.currentCA);
  document.getElementById(`amz-obj-${prefix}-ca-target`).textContent = fmtK(data.objectiveCA);
  const pctCA = Math.min(data.progressCA, 100);
  document.getElementById(`amz-obj-${prefix}-ca-bar`).style.width = pctCA + '%';

  const pctBadge = document.getElementById(`amz-obj-${prefix}-ca-pct`);
  pctBadge.textContent = data.progressCA.toFixed(0) + '%';
  pctBadge.style.color = data.progressCA >= 100 ? BRAND.green : data.progressCA >= (data.daysElapsed / data.daysTotal * 100) * 0.85 ? 'var(--text-secondary)' : BRAND.red;

  const projPct = Math.min((data.projectedCA / data.objectiveCA) * 100, 100);
  const projBar = document.getElementById(`amz-obj-${prefix}-ca-proj`);
  projBar.style.width = projPct + '%';
  projBar.style.opacity = '0.25';

  const projEl = document.getElementById(`amz-obj-${prefix}-ca-proj-val`);
  projEl.textContent = fmtK(data.projectedCA);
  projEl.style.color = data.projectedCA >= data.objectiveCA ? BRAND.green : BRAND.red;

  // TACOS
  document.getElementById(`amz-obj-${prefix}-tacos`).textContent = data.tacos.toFixed(1) + '%';
  document.getElementById(`amz-obj-${prefix}-tacos-target`).textContent = data.tacosTarget + '%';

  const tacosIndicator = document.getElementById(`amz-obj-${prefix}-tacos-indicator`);
  const tacosPct = Math.min((data.tacos / 50) * 100, 100);
  tacosIndicator.style.left = tacosPct + '%';
  tacosIndicator.style.borderColor = data.tacos <= data.tacosTarget ? BRAND.green : BRAND.red;

  const tacosLine = document.getElementById(`amz-obj-${prefix}-tacos-line`);
  tacosLine.style.left = (data.tacosTarget / 50 * 100) + '%';

  const projTacosEl = document.getElementById(`amz-obj-${prefix}-tacos-proj-val`);
  projTacosEl.textContent = data.projectedTacos.toFixed(1) + '%';
  projTacosEl.style.color = data.projectedTacos <= data.tacosTarget ? BRAND.green : BRAND.red;
}

// ============================================================
// B2B — Pipedrive Reporting
// ============================================================

let b2bSourceChart = null;
let b2bLoaded = false;
let b2bLastData = null; // dernière réponse /api/pipedrive/b2b-report — cache local pour le click chart

function getB2BDateRange(range) {
  const now = new Date();
  const end = new Date(now);
  end.setDate(end.getDate() - 1); // yesterday
  let start;

  switch (range) {
    case '7d':
      start = new Date(end);
      start.setDate(start.getDate() - 6);
      break;
    case 'mtd':
      start = new Date(end.getFullYear(), end.getMonth(), 1);
      break;
    case 'qtd': {
      const qMonth = Math.floor(end.getMonth() / 3) * 3;
      start = new Date(end.getFullYear(), qMonth, 1);
      break;
    }
    case 'ytd':
      start = new Date(end.getFullYear(), 0, 1);
      break;
    default:
      start = new Date(end.getFullYear(), end.getMonth(), 1);
  }

  return {
    start: start.toISOString().split('T')[0],
    end: end.toISOString().split('T')[0],
  };
}

function fmtB2BCurrency(v) {
  return v.toLocaleString('fr-FR', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 });
}

async function loadB2BReport(range) {
  const loading = document.getElementById('b2bLoading');
  const kpis = document.getElementById('b2bKpis');

  loading.style.display = 'block';
  kpis.style.opacity = '0.3';

  let start, end;
  if (range) {
    const dates = getB2BDateRange(range);
    start = dates.start;
    end = dates.end;
    document.getElementById('b2bDateStart').value = start;
    document.getElementById('b2bDateEnd').value = end;
  } else {
    start = document.getElementById('b2bDateStart').value;
    end = document.getElementById('b2bDateEnd').value;
  }

  // Récupère le filter source courant (dropdown en haut). Vide = pas de filter.
  const sourceFilter = (document.getElementById('b2bSourceFilter')?.value || '').trim();
  const params = new URLSearchParams({ start, end });
  if (sourceFilter) params.append('source', sourceFilter);

  try {
    const res = await fetch(`/api/pipedrive/b2b-report?${params}`);
    const data = await res.json();

    if (data.error) {
      loading.style.display = 'none';
      kpis.style.opacity = '1';
      document.getElementById('b2b-ca').textContent = 'Erreur';
      console.error('[B2B]', data.error);
      return;
    }

    b2bLastData = data;
    console.log(`[B2B] ${data.nbDeals} deals dans la période (${data.totalWonDeals} won deals au total)${data.filterApplied ? ` [filter=${data.filterApplied}]` : ''}`);

    // KPI cards
    document.getElementById('b2b-ca').textContent = fmtB2BCurrency(data.ca);
    document.getElementById('b2b-clients').textContent = data.nbClients;
    document.getElementById('b2b-deals').textContent = data.nbDeals;
    document.getElementById('b2b-panier').textContent = fmtB2BCurrency(data.panierMoyen);

    // Peupler le dropdown source (sans écraser la sélection courante)
    populateB2BSourceFilter(data.sourcesAvailable || []);

    // Objectives
    renderB2BObjectives(data.ca, data.objectives);

    // Pie chart — CA par source (clickable)
    renderB2BSourceChart(data.sources, data);

    // Top 5 clients (liens Pipedrive)
    renderB2BTopClients(data.top5, data.pipedriveBase);

    // Table détail : hidden au reload
    document.getElementById('b2bDetailWrap').style.display = 'none';

    loading.style.display = 'none';
    kpis.style.opacity = '1';
    b2bLoaded = true;
    if (window.Cockpit) Cockpit.loadB2BContribution();
    loadB2BShopifyDetail(start, end);
  } catch (err) {
    console.error('[B2B] Load error:', err);
    loading.style.display = 'none';
    kpis.style.opacity = '1';
  }
}

// Détail Shopify B2B : client → commandes → line_items, pliable
async function loadB2BShopifyDetail(start, end) {
  const wrap = document.getElementById('b2bShopifyDetailWrap');
  if (!wrap) return;
  const loading = document.getElementById('b2bShopifyLoading');
  const totalsEl = document.getElementById('b2bShopifyTotals');
  const clientsEl = document.getElementById('b2bShopifyClients');
  loading.style.display = 'block';
  clientsEl.innerHTML = '';
  totalsEl.textContent = '';
  try {
    const res = await fetch(`/api/b2b/shopify-detail?start=${start}&end=${end}`);
    const data = await res.json();
    if (data.error) { totalsEl.textContent = 'Erreur : ' + data.error; return; }
    const t = data.totals;
    totalsEl.innerHTML = `${t.clients} clients · ${t.orders} commandes · CA HT <b>${fmtB2BCurrency(t.ca)}</b> · COGS <b>${fmtB2BCurrency(t.cogs)}</b> · Marge <b>${fmtB2BCurrency(t.margin)}</b> (${t.margin_pct ?? '—'}%)`;
    clientsEl.innerHTML = data.clients.map((c, i) => renderB2BShopifyClient(c, i)).join('');
    // Click handlers pour déplier/replier
    clientsEl.querySelectorAll('[data-b2b-toggle]').forEach(el => {
      el.addEventListener('click', e => {
        const target = document.getElementById(el.dataset.b2bToggle);
        if (target) target.style.display = target.style.display === 'none' ? 'block' : 'none';
      });
    });
  } catch (err) {
    totalsEl.textContent = 'Erreur de chargement';
    console.error('[B2B Shopify detail]', err);
  } finally {
    loading.style.display = 'none';
  }
}

function renderB2BShopifyClient(c, idx) {
  const cid = `b2bc-${idx}`;
  const orders = c.orders.map((o, j) => renderB2BShopifyOrder(cid, o, j)).join('');
  return `
    <div class="b2b-shopify-client" style="border:1px solid #e5e7eb;border-radius:8px;margin-bottom:10px;padding:12px;background:#fff">
      <div data-b2b-toggle="${cid}-orders" style="cursor:pointer;display:flex;justify-content:space-between;align-items:center">
        <div><b>${escapeHtml(c.name)}</b> <span class="muted">· ${c.orders_count} commandes</span></div>
        <div style="text-align:right">
          <div>CA <b>${fmtB2BCurrency(c.ca)}</b> · COGS ${fmtB2BCurrency(c.cogs)} · Marge <b>${fmtB2BCurrency(c.margin)}</b> (${c.margin_pct ?? '—'}%)</div>
          <div class="muted" style="font-size:11px">coverage ${(c.coverage * 100).toFixed(0)}% · cliquer pour déplier ▾</div>
        </div>
      </div>
      <div id="${cid}-orders" style="display:none;margin-top:12px">${orders}</div>
    </div>`;
}

function renderB2BShopifyOrder(cid, o, j) {
  const oid = `${cid}-o${j}`;
  const items = o.line_items.map(li => `
    <tr>
      <td>${escapeHtml(li.title)}${li.variant_title ? ' <span class="muted">· ' + escapeHtml(li.variant_title) + '</span>' : ''}</td>
      <td>${escapeHtml(li.sku || '—')}</td>
      <td class="num">${li.qty}</td>
      <td class="num">${fmtB2BCurrency(li.unit_price_ht)}</td>
      <td class="num">${li.unit_cost != null ? fmtB2BCurrency(li.unit_cost) : '<span class="muted">—</span>'}</td>
      <td class="num">${fmtB2BCurrency(li.line_price_ht)}</td>
      <td class="num">${fmtB2BCurrency(li.line_cogs)}</td>
      <td class="num"><b>${fmtB2BCurrency(li.margin)}</b></td>
      <td class="num">${li.margin_pct != null ? li.margin_pct + '%' : '—'}</td>
    </tr>`).join('');
  return `
    <div style="border-left:3px solid #d1d5db;padding:8px 12px;margin-bottom:8px">
      <div data-b2b-toggle="${oid}-items" style="cursor:pointer;display:flex;justify-content:space-between">
        <div><b>${escapeHtml(o.order_name || '')}</b> · ${o.created_at.slice(0, 10)} <span class="muted">· ${escapeHtml(o.source_name || '')} · ${escapeHtml(o.financial_status || '')}</span></div>
        <div style="text-align:right">CA ${fmtB2BCurrency(o.ca)} · Marge <b>${fmtB2BCurrency(o.margin)}</b> (${o.margin_pct ?? '—'}%) <span class="muted">▾</span></div>
      </div>
      <div id="${oid}-items" style="display:none;margin-top:8px;overflow-x:auto">
        <table class="b2b-clients-table" style="width:100%;font-size:12px">
          <thead><tr><th>Produit</th><th>SKU</th><th class="num">Qty</th><th class="num">Prix HT u.</th><th class="num">Coût u.</th><th class="num">CA HT</th><th class="num">COGS</th><th class="num">Marge</th><th class="num">%</th></tr></thead>
          <tbody>${items}</tbody>
        </table>
      </div>
    </div>`;
}

// Peupler le dropdown filter source depuis la liste retournée par l'API.
// Préserve la sélection courante si elle est encore présente ; sinon reset à "".
function populateB2BSourceFilter(sourcesAvailable) {
  const sel = document.getElementById('b2bSourceFilter');
  if (!sel) return;
  const currentValue = sel.value;
  const options = ['<option value="">Toutes les sources</option>'];
  for (const s of sourcesAvailable) {
    const selected = s === currentValue ? ' selected' : '';
    options.push(`<option value="${s.replace(/"/g, '&quot;')}"${selected}>${s}</option>`);
  }
  sel.innerHTML = options.join('');
  // Si la sélection courante n'est plus dans la liste (source vide sur la
  // nouvelle période), reset silencieusement à "toutes".
  if (currentValue && !sourcesAvailable.includes(currentValue)) sel.value = '';
}

function renderB2BObjectives(ca, objectives) {
  const container = document.getElementById('b2bObjectives');
  if (!objectives) { container.innerHTML = ''; return; }

  const cards = [];

  const MONTH_NAMES = { '01': 'Janvier', '02': 'Février', '03': 'Mars', '04': 'Avril', '05': 'Mai', '06': 'Juin', '07': 'Juillet', '08': 'Août', '09': 'Septembre', '10': 'Octobre', '11': 'Novembre', '12': 'Décembre' };

  const makeCard = (label, current, target) => {
    const pct = target > 0 ? (current / target) * 100 : 0;
    const barWidth = Math.min(pct, 100);
    const status = pct >= 80 ? 'on-track' : 'behind';
    return `<div class="b2b-obj-card">
      <div class="b2b-obj-header">
        <span class="b2b-obj-label">${label}</span>
        <span class="b2b-obj-pct ${status}">${pct.toFixed(0)}%</span>
      </div>
      <div class="b2b-obj-values">
        <span class="b2b-obj-current">${fmtB2BCurrency(current)}</span>
        <span class="b2b-obj-target">/ ${fmtB2BCurrency(target)}</span>
      </div>
      <div class="b2b-obj-bar-bg">
        <div class="b2b-obj-bar ${status}" style="width:${barWidth}%"></div>
      </div>
    </div>`;
  };

  // Each objective uses its own CA (MTD, QTD, YTD), not the selected period CA
  if (objectives.monthly) {
    const m = objectives.monthly.label.split('-')[1];
    cards.push(makeCard(`Objectif ${MONTH_NAMES[m] || m}`, objectives.monthly.ca, objectives.monthly.target));
  }
  if (objectives.quarterly) {
    cards.push(makeCard(`Objectif ${objectives.quarterly.label}`, objectives.quarterly.ca, objectives.quarterly.target));
  }
  if (objectives.annual) {
    cards.push(makeCard(`Objectif ${objectives.annual.label}`, objectives.annual.ca, objectives.annual.target));
  }

  // Avg orders per client
  if (objectives.avgOrders) {
    const avg = objectives.avgOrders;
    const pct = avg.target > 0 ? (avg.current / avg.target) * 100 : 0;
    const barWidth = Math.min(pct, 100);
    const status = pct >= 80 ? 'on-track' : 'behind';
    cards.push(`<div class="b2b-obj-card">
      <div class="b2b-obj-header">
        <span class="b2b-obj-label">Commandes / client (YTD)</span>
        <span class="b2b-obj-pct ${status}">${pct.toFixed(0)}%</span>
      </div>
      <div class="b2b-obj-values">
        <span class="b2b-obj-current">${avg.current.toFixed(1)}</span>
        <span class="b2b-obj-target">/ ${avg.target} objectif</span>
      </div>
      <div class="b2b-obj-bar-bg">
        <div class="b2b-obj-bar ${status}" style="width:${barWidth}%"></div>
      </div>
    </div>`);
  }

  container.innerHTML = cards.join('');
}

const B2B_COLORS = ['#1C1C1C', '#FADB7F', '#A2D2E4', '#FBD4DC', '#D0BCE7', '#C4E8E6', '#E8B93A', '#7EB7CC', '#7A7A7A'];

function renderB2BSourceChart(sources, fullData) {
  const ctx = document.getElementById('b2bSourceChart').getContext('2d');

  if (b2bSourceChart) b2bSourceChart.destroy();

  const labels = sources.map(s => s.name);
  const values = sources.map(s => s.value);
  const colors = sources.map((_, i) => B2B_COLORS[i % B2B_COLORS.length]);

  b2bSourceChart = new Chart(ctx, {
    type: 'doughnut',
    data: {
      labels,
      datasets: [{
        data: values,
        backgroundColor: colors,
        borderWidth: 2,
        borderColor: '#ffffff',
      }],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      cutout: '55%',
      onClick: (evt, elements) => {
        if (!elements || !elements.length) return;
        const idx = elements[0].index;
        const sourceName = labels[idx];
        openB2BDetailForSource(sourceName);
      },
      onHover: (evt, elements) => {
        evt.native.target.style.cursor = elements && elements.length ? 'pointer' : 'default';
      },
      plugins: {
        legend: { display: false },
        tooltip: {
          callbacks: {
            label: ctx => {
              const val = ctx.parsed;
              const total = ctx.dataset.data.reduce((a, b) => a + b, 0);
              const pct = total > 0 ? ((val / total) * 100).toFixed(1) : 0;
              return `${ctx.label}: ${fmtB2BCurrency(val)} (${pct}%) — clic pour détail`;
            },
          },
        },
      },
    },
  });

  // Custom legend (clickable for the same effect)
  const legendEl = document.getElementById('b2bSourceLegend');
  const total = values.reduce((a, b) => a + b, 0);
  legendEl.innerHTML = sources.map((s, i) => {
    const pct = total > 0 ? ((s.value / total) * 100).toFixed(1) : 0;
    return `<div class="b2b-legend-item" data-src="${s.name.replace(/"/g, '&quot;')}" style="cursor:pointer;">
      <span class="b2b-legend-dot" style="background:${colors[i]}"></span>
      ${s.name} — ${pct}%
    </div>`;
  }).join('');
  legendEl.querySelectorAll('.b2b-legend-item').forEach(el => {
    el.addEventListener('click', () => openB2BDetailForSource(el.dataset.src));
  });
}

// Formatage FR de la date (YYYY-MM-DD ou ISO) → JJ/MM/AAAA
function fmtB2BDate(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso;
  return d.toLocaleDateString('fr-FR', { day: '2-digit', month: '2-digit', year: 'numeric' });
}

// Ouvre la table détail sous les grid en listant les deals de la source
// cliquée, avec liens directs vers Pipedrive (deal + client).
function openB2BDetailForSource(sourceName) {
  if (!b2bLastData || !b2bLastData.sourcesDetail) return;
  const deals = b2bLastData.sourcesDetail[sourceName] || [];
  const base = b2bLastData.pipedriveBase || '';
  const wrap = document.getElementById('b2bDetailWrap');
  const srcEl = document.getElementById('b2bDetailSource');
  const body = document.getElementById('b2bDetailBody');

  srcEl.textContent = `${sourceName} · ${deals.length} deal(s) · ${fmtB2BCurrency(deals.reduce((s, d) => s + (d.value || 0), 0))}`;
  if (!deals.length) {
    body.innerHTML = '<tr><td colspan="4" style="text-align:center;color:var(--text-muted);padding:24px;">Aucun deal pour cette source.</td></tr>';
  } else {
    body.innerHTML = deals.map(d => {
      const dealUrl   = d.id     && base ? `${base}/deal/${d.id}`         : null;
      const clientUrl = d.orgId  && base ? `${base}/organization/${d.orgId}` : (d.personId && base ? `${base}/person/${d.personId}` : null);
      const clientName = d.orgName || d.personName || '—';
      const title = d.title || `Deal #${d.id}`;
      return `
        <tr>
          <td>${fmtB2BDate(d.wonTime)}</td>
          <td>${clientUrl ? `<a href="${clientUrl}" target="_blank" rel="noopener" style="color:inherit;text-decoration:underline;">${clientName}</a>` : clientName}</td>
          <td>${dealUrl   ? `<a href="${dealUrl}"   target="_blank" rel="noopener" style="color:inherit;text-decoration:underline;">${title}</a>` : title}</td>
          <td style="text-align:right;font-weight:600;">${fmtB2BCurrency(d.value || 0)}</td>
        </tr>`;
    }).join('');
  }
  wrap.style.display = '';
  wrap.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
}

function renderB2BTopClients(top5, pipedriveBase) {
  const tbody = document.getElementById('b2bTopClients');
  if (!top5 || !top5.length) {
    tbody.innerHTML = '<tr><td colspan="4" style="text-align:center;color:var(--text-muted);padding:24px;">Aucun client sur cette période</td></tr>';
    return;
  }
  const base = pipedriveBase || '';
  tbody.innerHTML = top5.map((c, i) => {
    const url = c.orgId && base ? `${base}/organization/${c.orgId}` : (c.personId && base ? `${base}/person/${c.personId}` : null);
    const nameCell = url
      ? `<a href="${url}" target="_blank" rel="noopener" style="color:inherit;text-decoration:underline;">${c.name}</a>`
      : c.name;
    return `
    <tr>
      <td><span class="client-rank">${i + 1}</span><span class="client-name">${nameCell}</span></td>
      <td>${fmtB2BCurrency(c.ca)}</td>
      <td>${c.commandes}</td>
      <td>${fmtB2BCurrency(c.panierMoyen)}</td>
    </tr>`;
  }).join('');
}

// ============================================================
// LINKEDIN — Knowledge Base + AI Post Generation
// ============================================================

let linkedinLoaded = false;
let linkedinIdeasLoaded = false;

// --- Knowledge Base ---

async function loadLinkedinKB() {
  try {
    const res = await fetch('/api/linkedin/posts');
    const posts = await res.json();
    renderKBList(posts);
    document.getElementById('liKbCount').textContent = `${posts.length} post${posts.length !== 1 ? 's' : ''}`;
    return posts;
  } catch (err) {
    console.error('[LinkedIn] KB load error:', err);
    return [];
  }
}

function renderKBList(posts) {
  const list = document.getElementById('liKbList');
  if (!posts.length) {
    list.innerHTML = '<div style="text-align:center;padding:16px;color:var(--text-muted);font-size:13px;">Aucun post enregistré</div>';
    return;
  }
  list.innerHTML = posts.slice().reverse().map(p => `
    <div class="li-kb-item">
      <div class="li-kb-item-content">${escapeHtml(p.content)}</div>
      <span class="li-kb-item-date">${p.date || ''}</span>
      <button class="li-kb-item-del" onclick="deleteLinkedinPost('${p.id}')" title="Supprimer">&times;</button>
    </div>
  `).join('');
}

function escapeHtml(str) {
  return str.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

async function addLinkedinPost() {
  const textarea = document.getElementById('liNewPost');
  const dateInput = document.getElementById('liPostDate');
  const content = textarea.value.trim();
  if (!content) return;

  try {
    await fetch('/api/linkedin/posts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content, date: dateInput.value || undefined }),
    });
    textarea.value = '';
    dateInput.value = '';
    await loadLinkedinKB();
    // Reset ideas since KB changed
    linkedinIdeasLoaded = false;
  } catch (err) {
    console.error('[LinkedIn] Add post error:', err);
  }
}

async function deleteLinkedinPost(id) {
  try {
    await fetch(`/api/linkedin/posts/${id}`, { method: 'DELETE' });
    await loadLinkedinKB();
    linkedinIdeasLoaded = false;
  } catch (err) {
    console.error('[LinkedIn] Delete error:', err);
  }
}

// --- Ideas ---

async function loadLinkedinIdeas() {
  const grid = document.getElementById('liIdeasGrid');
  const loading = document.getElementById('liIdeasLoading');
  const empty = document.getElementById('liIdeasEmpty');

  grid.innerHTML = '';
  empty.style.display = 'none';
  loading.style.display = 'block';

  try {
    const res = await fetch('/api/linkedin/ideas');
    const data = await res.json();
    loading.style.display = 'none';

    if (data.error === 'no_posts' || !data.ideas || data.ideas.length === 0) {
      empty.style.display = 'block';
      return;
    }

    grid.innerHTML = data.ideas.map((idea, i) => `
      <div class="li-idea-card" onclick="openIdeaCompose(${i})">
        <div class="li-idea-title">${escapeHtml(idea.title)}</div>
        <div class="li-idea-desc">${escapeHtml(idea.description)}</div>
      </div>
    `).join('');

    window._linkedinIdeas = data.ideas;
    linkedinIdeasLoaded = true;
  } catch (err) {
    loading.style.display = 'none';
    console.error('[LinkedIn] Ideas error:', err);
  }
}

// --- Compose from idea ---

function openIdeaCompose(index) {
  const idea = window._linkedinIdeas[index];
  if (!idea) return;

  document.getElementById('liComposeIdeaTitle').textContent = idea.title;
  document.getElementById('liComposeIdeaDesc').textContent = idea.description;
  document.getElementById('liIdeaContext').value = '';
  document.getElementById('liIdeaUrls').value = '';
  document.getElementById('liIdeaFiles').value = '';
  document.getElementById('liIdeaFileNames').textContent = '';
  document.getElementById('liIdeaResult').style.display = 'none';
  document.getElementById('liComposeFromIdea').style.display = 'block';
  document.getElementById('liComposeFromIdea').scrollIntoView({ behavior: 'smooth' });
}

function closeIdeaCompose() {
  document.getElementById('liComposeFromIdea').style.display = 'none';
}

async function generateFromIdea() {
  const idea = document.getElementById('liComposeIdeaTitle').textContent + ' — ' + document.getElementById('liComposeIdeaDesc').textContent;
  const context = document.getElementById('liIdeaContext').value;
  const urls = document.getElementById('liIdeaUrls').value;
  const files = document.getElementById('liIdeaFiles').files;

  const resultDiv = document.getElementById('liIdeaResult');
  const resultPost = document.getElementById('liIdeaResultPost');
  resultDiv.style.display = 'none';

  const btn = document.querySelector('#liComposeFromIdea .li-generate-btn');
  btn.disabled = true;
  btn.textContent = 'Génération en cours...';

  try {
    const formData = new FormData();
    formData.append('idea', idea);
    if (context) formData.append('context', context);
    if (urls) formData.append('urls', urls);
    for (const f of files) formData.append('files', f);

    const res = await fetch('/api/linkedin/generate', { method: 'POST', body: formData });
    const data = await res.json();

    if (data.error) throw new Error(data.error);

    resultPost.textContent = data.post;
    resultDiv.style.display = 'block';
    resultDiv.scrollIntoView({ behavior: 'smooth' });
  } catch (err) {
    console.error('[LinkedIn] Generate error:', err);
    resultPost.textContent = 'Erreur : ' + err.message;
    resultDiv.style.display = 'block';
  } finally {
    btn.disabled = false;
    btn.textContent = 'Générer le post';
  }
}

// --- Free-form post ---

async function generateFreePost() {
  const context = document.getElementById('liFreeContext').value.trim();
  const urls = document.getElementById('liFreeUrls').value;
  const files = document.getElementById('liFreeFiles').files;

  if (!context && files.length === 0) return;

  const loading = document.getElementById('liFreeLoading');
  const resultDiv = document.getElementById('liFreeResult');
  const resultPost = document.getElementById('liFreeResultPost');
  resultDiv.style.display = 'none';
  loading.style.display = 'block';

  try {
    const formData = new FormData();
    if (context) formData.append('context', context);
    if (urls) formData.append('urls', urls);
    for (const f of files) formData.append('files', f);

    const res = await fetch('/api/linkedin/generate', { method: 'POST', body: formData });
    const data = await res.json();

    loading.style.display = 'none';
    if (data.error) throw new Error(data.error);

    resultPost.textContent = data.post;
    resultDiv.style.display = 'block';
    resultDiv.scrollIntoView({ behavior: 'smooth' });
  } catch (err) {
    loading.style.display = 'none';
    console.error('[LinkedIn] Free generate error:', err);
    resultPost.textContent = 'Erreur : ' + err.message;
    resultDiv.style.display = 'block';
  }
}

// --- Refine post ---

async function refinePost(type) {
  const prefix = type === 'idea' ? 'liIdea' : 'liFree';
  const postEl = document.getElementById(`${prefix}ResultPost`);
  const inputEl = document.getElementById(`${prefix}RefineInput`);
  const btn = inputEl.parentElement.querySelector('.li-refine-btn');

  const currentPost = postEl.textContent.trim();
  const feedback = inputEl.value.trim();
  if (!feedback) return;

  btn.disabled = true;
  btn.textContent = 'Modification...';

  try {
    const res = await fetch('/api/linkedin/refine', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ post: currentPost, feedback }),
    });
    const data = await res.json();
    if (data.error) throw new Error(data.error);

    postEl.textContent = data.post;
    inputEl.value = '';
  } catch (err) {
    console.error('[LinkedIn] Refine error:', err);
    alert('Erreur : ' + err.message);
  } finally {
    btn.disabled = false;
    btn.textContent = 'Modifier';
  }
}

// --- Copy post ---

function copyPost(elementId) {
  const el = document.getElementById(elementId);
  const text = el.textContent;
  navigator.clipboard.writeText(text).then(() => {
    const btn = el.parentElement.querySelector('.btn');
    const orig = btn.textContent;
    btn.textContent = 'Copié !';
    setTimeout(() => btn.textContent = orig, 2000);
  });
}

// --- LinkedIn File Import ---

async function importLinkedinFile() {
  const fileInput = document.getElementById('liImportFile');
  const btn = document.getElementById('liImportBtn');
  const resultEl = document.getElementById('liImportResult');

  if (!fileInput.files.length) return;

  btn.disabled = true;
  btn.textContent = 'Import en cours...';
  resultEl.textContent = '';

  try {
    const formData = new FormData();
    formData.append('file', fileInput.files[0]);

    const res = await fetch('/api/linkedin/import-file', { method: 'POST', body: formData });
    const data = await res.json();

    if (data.error) {
      resultEl.textContent = data.error;
      resultEl.style.color = 'var(--red)';
    } else {
      resultEl.textContent = `${data.imported} posts importés (${data.total} au total)`;
      resultEl.style.color = 'var(--green)';
      await loadLinkedinKB();
      linkedinIdeasLoaded = false;
      if (data.total > 0) loadLinkedinIdeas();
    }
  } catch (err) {
    resultEl.textContent = 'Erreur: ' + err.message;
    resultEl.style.color = 'var(--red)';
  } finally {
    btn.disabled = false;
    btn.textContent = 'Importer';
    fileInput.value = '';
  }
}

// --- Init LinkedIn tab ---

function initLinkedinTab() {
  if (linkedinLoaded) return;
  linkedinLoaded = true;

  loadLinkedinKB().then(posts => {
    if (posts.length > 0 && !linkedinIdeasLoaded) {
      loadLinkedinIdeas();
    } else if (posts.length === 0) {
      document.getElementById('liIdeasEmpty').style.display = 'block';
    }
  });

  // KB toggle
  const toggle = document.getElementById('liKbToggle');
  const body = document.getElementById('liKbBody');
  toggle.addEventListener('click', () => {
    const open = body.style.display !== 'none';
    body.style.display = open ? 'none' : 'block';
    toggle.classList.toggle('open', !open);
  });

  // Import file input — show import button when file selected
  document.getElementById('liImportFile').addEventListener('change', function() {
    const btn = document.getElementById('liImportBtn');
    btn.style.display = this.files.length ? 'inline-flex' : 'none';
  });

  // File input display names
  document.getElementById('liIdeaFiles').addEventListener('change', function() {
    document.getElementById('liIdeaFileNames').textContent = Array.from(this.files).map(f => f.name).join(', ');
  });
  document.getElementById('liFreeFiles').addEventListener('change', function() {
    document.getElementById('liFreeFileNames').textContent = Array.from(this.files).map(f => f.name).join(', ');
  });
}

// ============================================================
// TABS + SUB-TABS
// ============================================================

function switchTab(tabId) {
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));

  document.querySelector(`.tab-btn[data-tab="${tabId}"]`).classList.add('active');
  document.getElementById(`tab-${tabId}`).classList.add('active');

  if (tabId === 'cockpit' && window.Cockpit) Cockpit.start();
  if (tabId === 'amazon') loadAmazonDashboard();
  if (tabId === 'b2b' && !b2bLoaded) loadB2BReport('mtd');
  if (tabId === 'sav' && !savLoaded) initSavTab();
  if (tabId === 'abonnes' && window.Cockpit && !Cockpit.isSubsLoaded()) Cockpit.loadSubscribers();
  if (tabId === 'linkedin') initLinkedinTab();

  // Show/hide toolbar based on context
  updateToolbarVisibility();
}

function switchSubTab(subtabId) {
  document.querySelectorAll('.subtab-btn').forEach(b => b.classList.remove('active'));
  document.querySelectorAll('.subtab-content').forEach(c => c.classList.remove('active'));

  document.querySelector(`.subtab-btn[data-subtab="${subtabId}"]`).classList.add('active');
  document.getElementById(`subtab-${subtabId}`).classList.add('active');

  if (subtabId === 'data-produits') { loadProductBreakdown(); loadShopifyProductIndex(); }
  if (subtabId === 'acquisition') loadMetaAnalysis();

  updateToolbarVisibility();
}

function switchAcqTab(acqId) {
  document.querySelectorAll('.subsubtab-btn').forEach(b => b.classList.remove('active'));
  document.querySelectorAll('.acq-content').forEach(c => c.classList.remove('active'));

  document.querySelector(`.subsubtab-btn[data-acq-tab="${acqId}"]`).classList.add('active');
  document.getElementById(`acq-${acqId}`).classList.add('active');

  if (acqId === 'meta') loadMetaAnalysis();
  if (acqId === 'tiktok') loadTiktokAnalysis();
}

function updateToolbarVisibility() {
  const toolbar = document.querySelector('.toolbar');
  const activeTab = document.querySelector('.tab-btn.active');
  const activeSubTab = document.querySelector('.subtab-btn.active');

  if (activeTab && activeTab.dataset.tab === 'ecommerce' && activeSubTab && activeSubTab.dataset.subtab === 'reporting') {
    toolbar.style.display = 'flex';
  } else {
    toolbar.style.display = 'none';
  }
}

// ============================================================
// EVENT LISTENERS
// ============================================================

// ============================================================
// AUTH — Tab restrictions
// ============================================================

let currentUserRole = null;
let allowedTabs = ['all'];

async function checkAuth() {
  try {
    const params = new URLSearchParams(window.location.search);
    const token = params.get('token');
    const url = token ? `/api/auth/me?token=${token}` : '/api/auth/me';
    const res = await fetch(url);
    const data = await res.json();

    if (!data.role) {
      window.location.href = '/login.html';
      return false;
    }

    currentUserRole = data.role;
    allowedTabs = data.tabs || [];

    applyTabRestrictions();
    return true;
  } catch (err) {
    console.error('Auth check failed:', err);
    return true; // fail open if auth endpoint is down
  }
}

function applyTabRestrictions() {
  if (allowedTabs.includes('all')) return;

  // Hide unauthorized tabs
  document.querySelectorAll('.tab-btn').forEach(btn => {
    const tab = btn.dataset.tab;
    if (!allowedTabs.includes(tab)) {
      btn.style.display = 'none';
      const content = document.getElementById(`tab-${tab}`);
      if (content) content.style.display = 'none';
    }
  });

  // Switch to first allowed tab if current is hidden
  const activeTab = document.querySelector('.tab-btn.active');
  if (activeTab && !allowedTabs.includes(activeTab.dataset.tab)) {
    const firstAllowed = document.querySelector(`.tab-btn[data-tab="${allowedTabs[0]}"]`);
    if (firstAllowed) switchTab(allowedTabs[0]);
  }

  // Hide logout for viewers, show for admin
  const logoutBtn = document.getElementById('btnLogout');
  if (logoutBtn) {
    logoutBtn.style.display = currentUserRole === 'admin' ? 'inline-flex' : 'none';
  }
}

async function logout() {
  await fetch('/api/auth/logout', { method: 'POST' });
  window.location.href = '/login.html';
}

document.addEventListener('DOMContentLoaded', async () => {
  const authed = await checkAuth();
  if (!authed) return;

  setDefaultDates();
  loadStatus();
  loadObjectives();
  loadDashboard();
  if (window.Cockpit && document.querySelector('.tab-btn.active')?.dataset.tab === 'cockpit') Cockpit.start();

  // Auto-refresh dashboard every 5 minutes
  setInterval(() => {
    const onEcommerce = document.querySelector('.tab-btn[data-tab="ecommerce"]').classList.contains('active');
    const onReporting = document.querySelector('.subtab-btn[data-subtab="reporting"]')?.classList.contains('active');
    if (onEcommerce && onReporting) {
      loadObjectives();
      loadDashboard();
    }
  }, 5 * 60 * 1000);

  document.getElementById('btnApply').addEventListener('click', () => {
    document.querySelectorAll('.quick-ranges .btn').forEach(b => b.classList.remove('active'));
    loadDashboard();
  });

  document.getElementById('btnRefresh').addEventListener('click', () => {
    const activeTab = document.querySelector('.tab-btn.active')?.dataset.tab;
    const activeSubTab = document.querySelector('.subtab-btn.active')?.dataset.subtab;

    if (activeTab === 'cockpit') {
      if (window.Cockpit) Cockpit.load(true);
    } else if (activeTab === 'abonnes') {
      if (window.Cockpit) Cockpit.loadSubscribers('refresh');
    } else if (activeTab === 'amazon') {
      amazonLoaded = false;
      loadAmazonDashboard(true);
    } else if (activeTab === 'ecommerce') {
      if (activeSubTab === 'acquisition') {
        metaAnalysisLoadedDays = null;
        metaAnalysisLoadedRange = null;
        loadMetaAnalysis(null, true);
      } else if (activeSubTab === 'data-produits') {
        loadProductBreakdown();
      } else {
        // Purge the selected range + comparison range, then reload
        const dates = getSelectedDates();
        const purges = [
          fetch(`/api/cache/purge-range?start=${dates.start}&end=${dates.end}`),
        ];
        if (dates.comp_start && dates.comp_end) {
          purges.push(fetch(`/api/cache/purge-range?start=${dates.comp_start}&end=${dates.comp_end}`));
        }
        Promise.all(purges).then(() => loadDashboard());
        return;
      }
    }
  });

  document.querySelectorAll('.quick-ranges .btn').forEach(btn => {
    btn.addEventListener('click', () => {
      setQuickRange(btn.dataset.range);
    });
  });

  // Rank 1 tabs
  document.querySelectorAll('.tab-btn').forEach(btn => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });

  // E-commerce sub-tabs
  document.querySelectorAll('.subtab-btn').forEach(btn => {
    btn.addEventListener('click', () => switchSubTab(btn.dataset.subtab));
  });

  // Acquisition sub-sub-tabs (META / TIKTOK)
  document.querySelectorAll('.subsubtab-btn').forEach(btn => {
    btn.addEventListener('click', () => switchAcqTab(btn.dataset.acqTab));
  });

  // Helper: clear all product period button active states
  function clearProductPeriodBtns() {
    document.querySelectorAll('[data-product-period], [data-product-quick]').forEach(b => b.classList.remove('active'));
  }

  // Product period buttons (MTD / QTD / YTD)
  document.querySelectorAll('[data-product-period]').forEach(btn => {
    btn.addEventListener('click', () => {
      clearProductPeriodBtns();
      btn.classList.add('active');
      loadProductBreakdown(btn.dataset.productPeriod);
    });
  });

  // Product quick buttons (Aujourd'hui / Hier / 7J)
  document.querySelectorAll('[data-product-quick]').forEach(btn => {
    btn.addEventListener('click', () => {
      const quick = btn.dataset.productQuick;
      const today = new Date();
      const fmt = d => d.toISOString().split('T')[0];
      let start, end;
      if (quick === 'today') {
        start = end = fmt(today);
      } else if (quick === 'yesterday') {
        const y = new Date(today); y.setDate(y.getDate() - 1);
        start = end = fmt(y);
      } else {
        const days = parseInt(quick);
        end = fmt(new Date(today.getTime() - 86400000));
        const s = new Date(today); s.setDate(s.getDate() - days);
        start = fmt(s);
      }
      productDateRange = { start, end };
      clearProductPeriodBtns();
      btn.classList.add('active');
      loadProductBreakdown();
    });
  });

  // Product custom date picker
  document.getElementById('productDateApply').addEventListener('click', () => {
    const start = document.getElementById('productDateStart').value;
    const end = document.getElementById('productDateEnd').value;
    if (!start || !end) return;
    productDateRange = { start, end };
    clearProductPeriodBtns();
    loadProductBreakdown();
  });

  // Product detail table reset button (clears the category filter)
  const productTableResetBtn = document.getElementById('productTableResetBtn');
  if (productTableResetBtn) {
    productTableResetBtn.addEventListener('click', () => {
      _productSelectedCategory = null;
      document.querySelectorAll('#productCategoriesList .product-cat-card').forEach(c => c.classList.remove('active'));
      renderProductTypesTable();
    });
  }

  // Focus collection: click "Comparer" or press Enter in any field
  const focusCompareBtn = document.getElementById('focusCompareBtn');
  if (focusCompareBtn) {
    focusCompareBtn.addEventListener('click', runFocusComparison);
    ['focusTagInput', 'controlTagInput', 'focusScopeInput'].forEach(id => {
      const el = document.getElementById(id);
      if (el) el.addEventListener('keydown', e => { if (e.key === 'Enter') { e.preventDefault(); runFocusComparison(); } });
    });
  }

  // Export Fontaines & Distributeurs — builds CSV from /api/export/product-variants
  async function exportProductVariants(source, dateRange, period, btn) {
    let qs;
    if (dateRange) {
      qs = `source=${source}&start=${dateRange.start}&end=${dateRange.end}`;
    } else {
      qs = `source=${source}&period=${period || 'mtd'}`;
    }

    // Show loader on button
    const origText = btn.textContent;
    btn.disabled = true;
    btn.textContent = '⏳ Chargement...';

    try {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 300000); // 5 min timeout
      const res = await fetch(`/api/export/product-variants?${qs}`, { signal: controller.signal });
      clearTimeout(timeout);
      const data = await res.json();

      if (data.fetching) {
        alert('Récupération des données Amazon en cours pour : ' + (data.missingMonths || []).join(', ') + '\n\nPatientez 1-2 minutes puis réessayez.');
        return;
      }
      if (!data.rows || data.rows.length === 0) { alert('Aucune donnée pour cette période'); return; }

      const sep = ';';
      const header = ['Produit', 'SKU', 'Vol', 'Poids Vol', 'CA €', 'Poids CA'];
      const lines = [header.join(sep)];
      data.rows.forEach(r => {
        lines.push([
          `"${r.name}"`,
          r.sku,
          r.volume,
          (r.pctVolume).toFixed(0) + '%',
          r.ca.toFixed(0),
          (r.pctCA).toFixed(0) + '%',
        ].join(sep));
      });
      lines.push(['TOTAL', '', data.totalVolume, '100%', Math.round(data.totalCA), '100%'].join(sep));

      const bom = '\uFEFF';
      const blob = new Blob([bom + lines.join('\n')], { type: 'text/csv;charset=utf-8;' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      const srcLabel = source === 'amazon' ? 'Amazon' : 'Site';
      a.download = `Export_FD_${srcLabel}_${data.start}_${data.end}.csv`;
      a.click();
      URL.revokeObjectURL(url);
    } catch (err) {
      console.error('Export error:', err);
      if (err.name === 'AbortError') {
        alert('Le chargement a pris trop de temps. Réessayez — les données sont peut-être en cours de récupération côté Amazon.');
      } else {
        alert('Erreur lors de l\'export');
      }
    } finally {
      btn.disabled = false;
      btn.textContent = origText;
    }
  }

  // Export Site — uses product tab period
  document.getElementById('exportSiteBtn').addEventListener('click', (e) => {
    exportProductVariants('shopify', productDateRange, productPeriod, e.currentTarget);
  });

  // Export Amazon — uses amazon tab period
  document.getElementById('exportAmazonBtn').addEventListener('click', (e) => {
    exportProductVariants('amazon', amazonDateRange, 'mtd', e.currentTarget);
  });

  // Helper: clear all amazon period button active states
  function clearAmzPeriodBtns() {
    document.querySelectorAll('[data-amz-days], [data-amz-quick]').forEach(b => b.classList.remove('active'));
  }

  // Amazon quick date buttons (Aujourd'hui / Hier / 7J)
  document.querySelectorAll('[data-amz-quick]').forEach(btn => {
    btn.addEventListener('click', () => {
      const val = btn.dataset.amzQuick;
      const fmt = d => d.toISOString().split('T')[0];
      let start, end = fmt(new Date());
      if (val === 'today') {
        start = end;
      } else if (val === 'yesterday') {
        const y = new Date(); y.setDate(y.getDate() - 1);
        start = fmt(y); end = start;
      } else {
        const s = new Date(); s.setDate(s.getDate() - parseInt(val));
        start = fmt(s);
      }
      amazonDateRange = { start, end };
      amazonKpiDays = 0;
      clearAmzPeriodBtns();
      btn.classList.add('active');
      loadAmazonDashboard(true);
    });
  });

  // Amazon KPI period buttons (MTD / 15J / 30J)
  document.querySelectorAll('[data-amz-days]').forEach(btn => {
    btn.addEventListener('click', () => {
      clearAmzPeriodBtns();
      btn.classList.add('active');
      amazonDateRange = null;
      loadAmazonDashboard(true, parseInt(btn.dataset.amzDays));
    });
  });

  // Amazon custom date apply
  document.getElementById('amzDateApply').addEventListener('click', () => {
    const start = document.getElementById('amzDateStart').value;
    const end = document.getElementById('amzDateEnd').value;
    if (!start || !end) return;
    amazonDateRange = { start, end };
    amazonKpiDays = 0;
    clearAmzPeriodBtns();
    loadAmazonDashboard(true);
  });

  // Helper: clear all meta period button active states
  function clearMetaPeriodBtns() {
    document.querySelectorAll('[data-meta-days], [data-meta-quick]').forEach(b => b.classList.remove('active'));
  }

  // Meta period buttons (15J / 30J)
  document.querySelectorAll('[data-meta-days]').forEach(btn => {
    btn.addEventListener('click', () => {
      const days = parseInt(btn.dataset.metaDays);
      metaAnalysisDays = days;
      metaAnalysisDateRange = null;
      metaAnalysisLoadedDays = null;
      clearMetaPeriodBtns();
      btn.classList.add('active');
      loadMetaAnalysis(days);
    });
  });

  // Meta quick buttons (Aujourd'hui / Hier / 7J)
  document.querySelectorAll('[data-meta-quick]').forEach(btn => {
    btn.addEventListener('click', () => {
      const quick = btn.dataset.metaQuick;
      const today = new Date();
      const fmt = d => d.toISOString().split('T')[0];
      let start, end;
      if (quick === 'today') {
        start = end = fmt(today);
      } else if (quick === 'yesterday') {
        const y = new Date(today); y.setDate(y.getDate() - 1);
        start = end = fmt(y);
      } else {
        const days = parseInt(quick);
        end = fmt(new Date(today.getTime() - 86400000));
        const s = new Date(today); s.setDate(s.getDate() - days);
        start = fmt(s);
      }
      metaAnalysisDateRange = { start, end };
      metaAnalysisLoadedRange = null;
      clearMetaPeriodBtns();
      btn.classList.add('active');
      loadMetaAnalysis();
    });
  });

  // Meta custom date picker
  document.getElementById('metaDateApply').addEventListener('click', () => {
    const start = document.getElementById('metaDateStart').value;
    const end = document.getElementById('metaDateEnd').value;
    if (!start || !end) return;
    metaAnalysisDateRange = { start, end };
    metaAnalysisLoadedRange = null;
    clearMetaPeriodBtns();
    loadMetaAnalysis();
  });

  // Meta refresh button (bypass server cache)
  document.getElementById('metaRefreshBtn').addEventListener('click', () => {
    metaAnalysisLoadedDays = null;
    metaAnalysisLoadedRange = null;
    loadMetaAnalysis(null, true);
  });

  // ============================================================
  // Test créas monitor — section indépendante de la période
  // ============================================================
  const testMonitorRefresh = document.getElementById('testMonitorRefreshBtn');
  const testMonitorSend = document.getElementById('testMonitorSendBtn');
  if (testMonitorRefresh) testMonitorRefresh.addEventListener('click', () => loadTestMonitor(false));
  if (testMonitorSend) testMonitorSend.addEventListener('click', () => {
    if (!confirm('Envoyer l\'email de verdicts test créas maintenant ?\n(idempotent — n\'envoie que s\'il y a au moins un KILL / KILL_EXTENDED / GRADUATE)')) return;
    loadTestMonitor(true);
  });
  // Chargement initial (à l'ouverture de l'onglet Acquisition)
  loadTestMonitor(false);

  // Meta ad filter buttons (Tout / Videos / Static / Acquisition / Retargeting)
  document.querySelectorAll('[data-ad-filter]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-ad-filter]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      filterMetaAds(btn.dataset.adFilter);
    });
  });

  // Meta min spend filter — combines with the active type filter
  const metaMinSpendInput = document.getElementById('metaMinSpend');
  if (metaMinSpendInput) {
    // Restore last saved value
    if (_metaMinSpend > 0) metaMinSpendInput.value = String(_metaMinSpend);
    let debounceTimer = null;
    metaMinSpendInput.addEventListener('input', () => {
      clearTimeout(debounceTimer);
      debounceTimer = setTimeout(() => {
        const v = parseFloat(metaMinSpendInput.value);
        _metaMinSpend = Number.isFinite(v) && v > 0 ? v : 0;
        localStorage.setItem('metaMinSpend', String(_metaMinSpend));
        filterMetaAds();
      }, 250);
    });
  }

  // TikTok period buttons (15j / 30j)
  document.querySelectorAll('[data-tiktok-days]').forEach(btn => {
    btn.addEventListener('click', () => {
      const days = parseInt(btn.dataset.tiktokDays);
      tiktokAnalysisDays = days;
      tiktokAnalysisLoadedDays = null;
      document.querySelectorAll('[data-tiktok-days]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      loadTiktokAnalysis(days);
    });
  });

  // B2B quick range buttons
  document.querySelectorAll('[data-b2b-range]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-b2b-range]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      b2bLoaded = false;
      loadB2BReport(btn.dataset.b2bRange);
    });
  });

  // B2B custom date change
  const b2bStart = document.getElementById('b2bDateStart');
  const b2bEnd = document.getElementById('b2bDateEnd');
  if (b2bStart && b2bEnd) {
    const onB2BDateChange = () => {
      if (b2bStart.value && b2bEnd.value) {
        document.querySelectorAll('[data-b2b-range]').forEach(b => b.classList.remove('active'));
        b2bLoaded = false;
        loadB2BReport();
      }
    };
    b2bStart.addEventListener('change', onB2BDateChange);
    b2bEnd.addEventListener('change', onB2BDateChange);
  }

  // B2B source filter dropdown — chaque changement re-fetch avec ?source=
  const b2bSourceFilter = document.getElementById('b2bSourceFilter');
  if (b2bSourceFilter) {
    b2bSourceFilter.addEventListener('change', () => {
      b2bLoaded = false;
      loadB2BReport();
    });
  }

  // B2B refresh button — purge le cache SQLite Pipedrive puis reload
  const b2bRefreshBtn = document.getElementById('b2bRefreshBtn');
  if (b2bRefreshBtn) {
    b2bRefreshBtn.addEventListener('click', async () => {
      const originalLabel = b2bRefreshBtn.textContent;
      b2bRefreshBtn.disabled = true;
      b2bRefreshBtn.textContent = '↻ Rafraîchissement…';
      try {
        await fetch('/api/cache/purge-pipedrive-deals', { method: 'POST' });
        b2bLoaded = false;
        await loadB2BReport();
      } catch (err) {
        console.error('[B2B] Refresh error:', err);
      } finally {
        b2bRefreshBtn.disabled = false;
        b2bRefreshBtn.textContent = originalLabel;
      }
    });
  }

  // B2B detail table close button
  const b2bDetailClose = document.getElementById('b2bDetailClose');
  if (b2bDetailClose) {
    b2bDetailClose.addEventListener('click', () => {
      document.getElementById('b2bDetailWrap').style.display = 'none';
    });
  }

  document.querySelectorAll('.date-input').forEach(input => {
    input.addEventListener('click', function() { this.showPicker(); });
  });
});

// ============================================================
// TAB SAV — coût des draft orders non-B2B (GSS vs Web)
// ============================================================
let savLoaded = false;

function savDateRange(range) {
  const now = new Date();
  const y = now.getFullYear(), m = now.getMonth();
  const fmt = d => d.toISOString().slice(0, 10);
  const today = fmt(now);
  if (range === 'mtd') return { start: fmt(new Date(y, m, 1)), end: today };
  if (range === '7d') { const s = new Date(now); s.setDate(s.getDate() - 6); return { start: fmt(s), end: today }; }
  if (range === '30d') { const s = new Date(now); s.setDate(s.getDate() - 29); return { start: fmt(s), end: today }; }
  if (range === 'qtd') { const q = Math.floor(m / 3); return { start: fmt(new Date(y, q * 3, 1)), end: today }; }
  return { start: today, end: today };
}

function initSavTab() {
  const { start, end } = savDateRange('mtd');
  document.getElementById('savDateStart').value = start;
  document.getElementById('savDateEnd').value = end;
  loadSavDetail(start, end);
  document.querySelectorAll('[data-sav-range]').forEach(btn => {
    btn.addEventListener('click', () => {
      const { start, end } = savDateRange(btn.dataset.savRange);
      document.getElementById('savDateStart').value = start;
      document.getElementById('savDateEnd').value = end;
      loadSavDetail(start, end);
    });
  });
  document.getElementById('savApply').addEventListener('click', () => {
    const s = document.getElementById('savDateStart').value;
    const e = document.getElementById('savDateEnd').value;
    if (s && e) loadSavDetail(s, e);
  });
  savLoaded = true;
}

async function loadSavDetail(start, end) {
  const loading = document.getElementById('savLoading');
  loading.style.display = 'block';
  try {
    const res = await fetch(`/api/sav-costs/detail?start=${start}&end=${end}`);
    const data = await res.json();
    if (data.error) {
      document.getElementById('savGssProducts').innerHTML = `<div class="muted">Erreur : ${escapeHtml(data.error)}</div>`;
      return;
    }
    const eur = n => (n || 0).toLocaleString('fr-FR', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 });
    document.getElementById('sav-total-cogs').textContent = eur(data.total.cogs);
    document.getElementById('sav-total-sub').textContent = `${data.total.orders_count} commandes · ${data.total.units} unités`;
    document.getElementById('sav-gss-cogs').textContent = eur(data.gss.cogs);
    document.getElementById('sav-gss-sub').textContent = `${data.gss.orders_count} commandes · ${data.gss.units} unités`;
    document.getElementById('sav-web-cogs').textContent = eur(data.web.cogs);
    document.getElementById('sav-web-sub').textContent = `${data.web.orders_count} commandes · ${data.web.units} unités`;
    document.getElementById('savGssProducts').innerHTML = renderSavProducts(data.gss.products);
    document.getElementById('savWebProducts').innerHTML = renderSavProducts(data.web.products);
  } catch (err) {
    console.error('[SAV]', err);
  } finally {
    loading.style.display = 'none';
  }
}

function renderSavProducts(products) {
  if (!products.length) return '<div class="muted" style="padding:16px 0">Aucune commande sur la période.</div>';
  const rows = products.map(p => `
    <tr>
      <td>${escapeHtml(p.title)}${p.variant_title ? ' <span class="muted">· ' + escapeHtml(p.variant_title) + '</span>' : ''}</td>
      <td>${escapeHtml(p.sku || '—')}</td>
      <td class="num">${p.qty}</td>
      <td class="num">${p.unit_cost != null ? p.unit_cost.toFixed(2) + '€' : '<span class="muted">—</span>'}</td>
      <td class="num"><b>${p.cogs.toFixed(2)}€</b></td>
    </tr>`).join('');
  return `
    <table class="b2b-clients-table" style="width:100%;font-size:13px">
      <thead><tr><th>Produit</th><th>SKU</th><th class="num">Qty</th><th class="num">Coût u.</th><th class="num">COGS total</th></tr></thead>
      <tbody>${rows}</tbody>
    </table>`;
}
