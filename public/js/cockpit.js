// ============================================================
// COCKPIT · CONTRIBUTION · MARGE PRODUITS · ABONNÉS · PARAMÈTRES
// S'appuie sur app.js (fmt*, getSelectedDates, BRAND) et Chart.js.
// ============================================================
(function () {
  'use strict';

  const CK = { palette: ['#1C1C1C', '#FADB7F', '#FCDDF3', '#7A7A7A', '#E8B93A', '#A2D2E4', '#D0BCE7', '#C4E8E6'] };
  const eur = v => new Intl.NumberFormat('fr-FR', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 }).format(v || 0);
  const eurK = v => Math.abs(v) >= 10000 ? (v / 1000).toLocaleString('fr-FR', { maximumFractionDigits: 1 }) + ' k€' : eur(v);
  const pct = (v, d) => (v == null || !isFinite(v)) ? '—' : v.toLocaleString('fr-FR', { maximumFractionDigits: d == null ? 1 : d }) + ' %';
  const num = v => new Intl.NumberFormat('fr-FR', { maximumFractionDigits: 0 }).format(v || 0);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const $ = id => document.getElementById(id);
  const charts = {};
  function chart(id, cfg) { if (charts[id]) charts[id].destroy(); const el = $(id); if (!el) return null; charts[id] = new Chart(el, cfg); return charts[id]; }
  const api = async (url, opts) => { const r = await fetch(url, opts); const j = await r.json(); if (!r.ok || j.error) throw new Error(j.error || r.statusText); return j; };

  // Compteur animé (odomètre)
  const tweens = new WeakMap();
  function tween(el, to, fmt, ms) {
    if (!el) return;
    const from = tweens.get(el) || 0; let t0 = null; ms = ms || 900; let done = false;
    tweens.set(el, to);
    const step = now => { if (done) return; if (t0 === null) t0 = now; const k = Math.max(0, Math.min(1, (now - t0) / ms)); const e = 1 - Math.pow(1 - k, 3); el.textContent = fmt(from + (to - from) * e); if (k < 1) requestAnimationFrame(step); else done = true; };
    requestAnimationFrame(step);
    setTimeout(() => { if (!done) { done = true; el.textContent = fmt(to); } }, ms + 150); // filet de sécurité si rAF ne tourne pas
  }

  // ------------------------------------------------------------
  // Cascade de contribution (réutilisable)
  // ------------------------------------------------------------
  const SEGS = {
    ecom: [['cogs', 'Coût produit'], ['ship_cost', 'Transport'], ['marketing', 'Marketing']],
    amazon: [['cogs', 'Coût produit'], ['fees', 'Frais Amazon'], ['ship_cost', 'Expédition'], ['ads', 'Pub Amazon']],
    b2b: [['cogs', 'Coût produit × coef.'], ['ship_cost', 'Expédition']],
  };
  const SW = { cogs: '#1C1C1C', ship_cost: '#7A7A7A', marketing: '#FCDDF3', fees: '#B8B8B8', ads: '#FCDDF3', contribution: '#FADB7F' };
  function renderContribution(container, c, scope, opts) {
    if (!container) return;
    opts = opts || {};
    const segs = SEGS[scope] || SEGS.ecom;
    const ca = c.ca || 0;
    if (!ca) { container.innerHTML = `<div class="contrib"><div class="contrib-title"><h4>${esc(opts.title || 'Contribution')}</h4><b>—</b></div><p class="contrib-note">Pas de chiffre d'affaires sur la période.</p></div>`; return; }
    const good = c.contribution_pct >= c.target_pct;
    const w = v => Math.max(0, Math.min(100, v / ca * 100));
    const segHtml = segs.map(([k]) => `<div class="contrib-seg ${k}" style="width:${w(c[k] || 0)}%" title="${esc(k)} ${eur(c[k] || 0)}"></div>`).join('');
    const contribW = c.contribution > 0 ? w(c.contribution) : Math.min(8, 100);
    const target = Math.max(0, Math.min(100, 100 - (c.target_pct || 0)));
    const legend = segs.map(([k, label]) => `<div><span style="--sw:${SW[k]}">${esc(label)}</span><b>${eur(c[k] || 0)}</b><small>${pct((c[k] || 0) / ca * 100, 0)} du CA</small></div>`).join('') +
      `<div><span style="--sw:${SW.contribution}">Contribution</span><b class="${good ? 'good' : 'bad'}">${eur(c.contribution)}</b><small>cible ${pct(c.target_pct, 0)}</small></div>`;
    const notes = [];
    if (scope === 'ecom' && c.coverage != null && c.coverage < 0.98) notes.push(`coût produit connu sur ${Math.round(c.coverage * 100)} % des unités, le reste est extrapolé`);
    if (scope === 'ecom' && c.freelance) notes.push(`marketing = pub ${eur(c.ads)} + freelance ${eur(c.freelance)}`);
    if (scope === 'amazon') {
      const types = (c.ads_detail || []).reduce((a, m) => { for (const [k, v] of Object.entries(m.byType || {})) a[k] = (a[k] || 0) + v.spend; return a; }, {});
      const tl = Object.keys(types).length ? ' (' + Object.entries(types).map(([k, v]) => `${k} ${eur(v)}`).join(' · ') + ')' : '';
      notes.push(`frais ${pct(c.fee_pct, 1)} du CA · expédition ${(c.ship_per_unit || 0).toLocaleString('fr-FR')} €/unité · pub ${eur(c.ads)}${tl}${c.ads_period_end ? ' jusqu\'au ' + new Date(c.ads_period_end + 'T12:00:00').toLocaleDateString('fr-FR', { day: 'numeric', month: 'short' }) : ''}${c.ads_complete === false ? ' · ATTENTION : un rapport pub manque, montant partiel' : ''}${(c.ads_detail || []).some(m => (m.pending || []).length) ? ' · rapports Amazon en cours : ' + (c.ads_detail || []).flatMap(m => (m.pending || []).map(p => p.type + ' depuis ' + new Date(p.requested_at).toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' }))).join(', ') : ''}`);
    }
    if (scope === 'b2b') notes.push(`coût produit = ${pct((c.cogs_ratio || 0) * 100, 0)} du CA × ${(c.cost_factor || 0).toLocaleString('fr-FR', { maximumFractionDigits: 3 })} · expédition ${pct(c.ship_pct, 0)} du facturé`);
    container.innerHTML = `<div class="contrib">
      <div class="contrib-title"><h4>${esc(opts.title || 'Contribution')} · CA ${eur(ca)}</h4><b class="${good ? 'good' : 'bad'}">${pct(c.contribution_pct, 1)}</b></div>
      <div class="contrib-bar">${segHtml}<div class="contrib-seg contribution ${c.contribution < 0 ? 'neg' : ''}" style="width:${contribW}%"></div><div class="contrib-target" style="left:${target}%" data-label="${pct(c.target_pct, 0)}"></div></div>
      <div class="contrib-legend">${legend}</div>
      ${notes.length ? `<p class="contrib-note">${esc(notes.join(' · '))}</p>` : ''}
    </div>`;
  }

  // ------------------------------------------------------------
  // COCKPIT
  // ------------------------------------------------------------
  let ckData = null, ckTimer = null, feedTimer = null, clockTimer = null, lastEventId = 0, ckLoading = false;

  function ckLoadingState(on) { const l = $('ckLoading'); if (l) l.style.display = on ? 'flex' : 'none'; }

  async function loadCockpit(force) {
    if (ckLoading) return;
    ckLoading = true;
    if (!ckData) ckLoadingState(true);
    try {
      const d = await api('/api/cockpit' + (force ? '?force=1' : ''));
      ckData = d; renderCockpit(d);
      const err = $('ckError'); if (err) err.style.display = 'none';
    } catch (e) {
      console.error('[Cockpit]', e);
      const err = $('ckError'); if (err) { err.style.display = 'block'; err.textContent = 'Cockpit indisponible : ' + e.message; }
    } finally { ckLoading = false; ckLoadingState(false); }
  }

  function ringSet(actualPct) {
    const C = 2 * Math.PI * 84;
    const a = $('ckRingActual');
    if (a) { a.setAttribute('stroke-dasharray', C); a.setAttribute('stroke-dashoffset', C * (1 - Math.max(0, Math.min(1, actualPct)))); a.classList.toggle('over', actualPct >= 1); }
  }

  function engineCard(id, label, mtd, todayC, target, period, streakHtml) {
    const el = $(id); if (!el) return;
    const ca = mtd.ca || 0; const t = target.ca || 0;
    const prog = t ? ca / t * 100 : 0;
    const proj = t && period.daysElapsed ? ca / period.daysElapsed * period.daysInMonth / t * 100 : 0;
    const good = mtd.ca > 0 && mtd.contribution_pct >= mtd.target_pct;
    const badge = !mtd.ca ? (id === 'ckEngineAmazon' && mtd.configured === false ? ['warn', 'non configuré'] : ['', 'pas de données']) : good ? ['on-track', `contribution ${pct(mtd.contribution_pct, 0)}`] : ['off-track', `contribution ${pct(mtd.contribution_pct, 0)}`];
    el.innerHTML = `
      <div class="ck-engine-head"><h3>${esc(label)}</h3><span class="ck-badge ${badge[0]}">${esc(badge[1])}</span></div>
      <div class="ck-engine-ca"><b data-ck-ca>${eur(0)}</b><span>objectif ${t ? eurK(t) : '—'}<br>${t ? `${pct(prog, 0)} du mois · projection ${pct(proj, 0)}` : 'définir dans Paramètres'}</span></div>
      <div class="ck-bar"><i class="proj" style="width:${Math.min(100, proj)}%"></i><i style="width:${Math.min(100, prog)}%"></i><em style="left:${Math.min(100, period.daysElapsed / period.daysInMonth * 100)}%" data-label="J${period.daysElapsed}"></em></div>
      <div class="ck-engine-meta"><span>aujourd'hui <b>${eur(todayC.ca || 0)}</b></span><span>${id === 'ckEngineB2b' ? `${mtd.deals || 0} deals` : `${num(mtd.orders || 0)} commandes`}</span></div>
      <div data-ck-contrib></div>
      ${streakHtml || ''}`;
    tween(el.querySelector('[data-ck-ca]'), ca, eur);
    renderContribution(el.querySelector('[data-ck-contrib]'), mtd, id === 'ckEngineAmazon' ? 'amazon' : id === 'ckEngineB2b' ? 'b2b' : 'ecom', { title: 'Mois en cours' });
  }

  function renderCockpit(d) {
    const page = $('cockpitPage'); if (!page) return;
    // période
    $('ckPeriodMonth').innerHTML = `Mois<b>J${d.month.daysElapsed} / ${d.month.daysInMonth}</b>`;
    $('ckPeriodQuarter').innerHTML = `${esc(d.quarter.label)}<b>J${d.quarter.daysElapsed} / ${d.quarter.daysTotal}</b>`;
    // héros
    const t = d.todayEcom;
    tween($('ckTodayCa'), t.ca || 0, eur, 1200);
    $('ckTodayOrders').textContent = num(t.orders || 0);
    $('ckTodayContrib').textContent = pct(t.contribution_pct, 0);
    $('ckTodayContrib').style.color = t.ca > 0 && t.contribution_pct < t.target_pct ? 'var(--red)' : '';
    $('ckTodayAov').textContent = t.orders ? eur(t.ca / t.orders) : '—';
    const mktPct = t.ca > 0 ? (t.marketing || 0) / t.ca * 100 : null; const mktTarget = d.targets.ecom.ratio;
    $('ckTodayMkt').textContent = mktPct != null ? pct(mktPct, 1) : '—';
    $('ckTodayMkt').style.color = mktPct != null && mktTarget && mktPct > mktTarget ? 'var(--red)' : '';
    $('ckTodayMktLbl').textContent = mktTarget ? `% marketing · obj ${pct(mktTarget, 0)}` : '% marketing';
    $('ckTodayMkt').title = `Pub (Meta, Google, TikTok après déduction notoriété) + freelance au prorata : ${eur(t.marketing || 0)} sur ${eur(t.ca || 0)} de CA HT`;
    $('ckTodayNew').textContent = t.orders ? pct((t.new_customers || 0) / t.orders * 100, 0) : '—';
    const dayTarget = t.daily_target || 0;
    const actualPct = dayTarget ? t.ca / dayTarget : 0; const expectPct = t.share_of_day || 0;
    ringSet(actualPct);
    $('ckRingPct').textContent = dayTarget ? Math.round(actualPct * 100) + ' %' : '—';
    const paceTag = $('ckPaceTag');
    if (t.pace != null && dayTarget) { paceTag.textContent = `rythme ×${t.pace.toFixed(2)}`; paceTag.className = 'pace-tag ' + (t.pace >= 1 ? 'good' : t.pace < 0.8 ? 'bad' : ''); paceTag.style.display = ''; }
    else { paceTag.style.display = 'none'; }
    $('ckRingHint').textContent = dayTarget ? `de l'objectif du jour (${eurK(dayTarget)}) · attendu à cette heure ${eurK(t.expected_now || 0)}` : 'Objectif mensuel non défini';
    const y = d.yesterday.ecom;
    const delta = y.ca > 0 ? (t.ca / y.ca - 1) * 100 : null;
    $('ckHeroFoot').innerHTML = `Hier, journée complète : <b>${eur(y.ca)}</b>${delta != null ? ` · aujourd'hui <b class="${delta >= 0 ? 'up' : 'down'}">${delta >= 0 ? '+' : ''}${delta.toFixed(0)} %</b> par rapport à hier` : ''}${d.streakLen ? ` · <b>${d.streakLen} jour${d.streakLen > 1 ? 's' : ''}</b> d'affilée au-dessus de l'objectif` : ''}`;
    // sparkline 30 jours
    const last = d.last30 || [];
    chart('ckHeroSpark', { type: 'bar', data: { labels: last.map(x => x.day.slice(5)), datasets: [{ data: last.map(x => x.ca), backgroundColor: last.map(x => dayTarget && x.ca >= dayTarget ? '#1C1C1C' : 'rgba(28,28,28,.35)'), borderWidth: 0, barPercentage: .8, categoryPercentage: .9 }] },
      options: { responsive: true, maintainAspectRatio: false, animation: { duration: 700 }, plugins: { legend: { display: false }, tooltip: { callbacks: { label: c => eur(c.raw) } } }, scales: { x: { display: false }, y: { display: false, beginAtZero: true } } } });
    // flux
    renderFeed(d.events || [], true);
    // moteurs
    const streak = (d.streak || []).slice(-21);
    const streakHtml = `<div class="ck-engine-meta"><span>21 derniers jours vs objectif journalier</span><span><b>${streak.filter(s => s.hit).length}</b>/${streak.length} jours</span></div><div class="ck-streak">${streak.map(s => `<i class="${s.hit ? 'hit' : ''}" title="${s.day} · ${eur(s.ca)}"></i>`).join('')}<i class="today" title="aujourd'hui"></i></div>`;
    engineCard('ckEngineEcom', 'E-commerce', d.mtd.ecom, d.todayEcom, d.targets.ecom, d.month, streakHtml);
    engineCard('ckEngineAmazon', 'Amazon', d.mtd.amazon, d.todayAmazon, d.targets.amazon, d.month);
    engineCard('ckEngineB2b', 'B2B', d.mtd.b2b, d.todayB2b, d.targets.b2b, d.month);
    // vue consolidée : contribution vs objectif (mois et trimestre)
    const consol = (block, label, days) => {
      const rows = [['ecom', 'E-commerce'], ['amazon', 'Amazon'], ['b2b', 'B2B']].map(([k, name]) => { const c = block[k]; return { name, ca: c.ca || 0, contribution: c.contribution || 0, pct: c.ca > 0 ? c.contribution_pct : null, target_pct: c.target_pct, target_val: (c.ca || 0) * (c.target_pct || 0) / 100 }; });
      const tot = rows.reduce((a, r) => { a.ca += r.ca; a.contribution += r.contribution; a.target_val += r.target_val; return a; }, { name: 'Total', ca: 0, contribution: 0, target_val: 0 });
      tot.pct = tot.ca > 0 ? tot.contribution / tot.ca * 100 : null; tot.target_pct = tot.ca > 0 ? tot.target_val / tot.ca * 100 : null;
      const line = (r, isTot) => { const delta = r.contribution - r.target_val; const ok = r.ca > 0 && delta >= 0; const ratio = r.target_val > 0 ? Math.min(140, r.contribution / r.target_val * 100) : 0;
        return `<tr class="${isTot ? 'tot' : ''}"><td>${esc(r.name)}</td><td class="num">${r.ca ? eurK(r.ca) : '—'}</td><td class="num"><b>${r.ca ? eurK(r.contribution) : '—'}</b><small>${r.pct != null ? pct(r.pct, 1) : '—'}</small></td><td class="num">${r.ca ? eurK(r.target_val) : '—'}<small>${r.target_pct != null ? pct(r.target_pct, isTot ? 1 : 0) : '—'}</small></td><td class="num ${!r.ca ? '' : ok ? 'good' : 'bad'}"><b>${r.ca ? (delta >= 0 ? '+' : '−') + eurK(Math.abs(delta)) : '—'}</b><small>${r.ca && r.pct != null ? (r.pct - r.target_pct >= 0 ? '+' : '−') + Math.abs(r.pct - r.target_pct).toFixed(1).replace('.', ',') + ' pt' : ''}</small></td><td class="bar"><div class="consol-bar"><i class="${ok ? 'good' : 'bad'}" style="width:${Math.min(100, ratio / 1.4)}%"></i><em style="left:${100 / 1.4}%"></em></div></td></tr>`; };
      return `<div class="consol-block"><div class="consol-head"><b>${esc(label)}</b><span>${days}</span></div><table class="consol-table"><thead><tr><th>Moteur</th><th class="num">CA HT</th><th class="num">Contribution</th><th class="num">Objectif</th><th class="num">Écart</th><th class="bar">vs objectif</th></tr></thead><tbody>${rows.map(r => line(r, false)).join('')}${line(tot, true)}</tbody></table></div>`;
    };
    $('ckConsol').innerHTML = consol(d.mtd, `Mois en cours · ${esc(d.month.period)}`, `J${d.month.daysElapsed} / ${d.month.daysInMonth}`) + consol(d.qtd, `Trimestre · ${esc(d.quarter.label)}`, `J${d.quarter.daysElapsed} / ${d.quarter.daysTotal}`);
    // total
    const tot = d.mtd.total;
    $('ckTotalLine').innerHTML = `Mois en cours, tous moteurs : CA <b>${eur(tot.ca)}</b> · contribution <b>${eur(tot.contribution)}</b> (${pct(tot.contribution_pct, 1)}) · trimestre ${esc(d.quarter.label)} : CA <b>${eur(d.qtd.total.ca)}</b>${d.targets.ecom.caQ ? ` sur ${eurK((d.targets.ecom.caQ || 0) + (d.targets.amazon.caQ || 0) + (d.targets.b2b.caQ || 0))} visés` : ''}`;
    // podium
    const pod = d.products.podium || [];
    $('ckPodium').innerHTML = pod.length ? pod.map((p, i) => `<div class="ck-podium-item p${i + 1}"><div class="ck-podium-rank"><i>${i + 1}</i>${i === 0 ? 'Meilleure marge du mois' : i === 1 ? 'Deuxième' : 'Troisième'}</div><div class="ck-podium-name">${esc(p.title)}</div><div class="ck-podium-val">${eurK(p.margin)}</div><div class="ck-podium-sub">${pct(p.margin_pct, 0)} de marge · ${num(p.units)} unités · CA ${eurK(p.ca)}</div>${p.image ? `<div class="ck-podium-img"><img src="${esc(p.image)}" alt="" loading="lazy"></div>` : ''}</div>`).join('') : '<p class="muted">Pas encore de ventes ce mois-ci.</p>';
    // mouvements
    const mv = (d.products.moves || []).filter(m => m.delta_pct != null && m.type && m.type !== 'Non défini').sort((a, b) => Math.abs(b.delta_pct) - Math.abs(a.delta_pct)).slice(0, 7);
    $('ckMoves').innerHTML = mv.length ? mv.map(m => `<li><span class="name">${esc(m.type)}</span><span class="amt">${eurK(m.this_week)} <small>vs ${eurK(m.last_week)}</small></span><span class="ck-delta ${m.delta_pct > 3 ? 'up' : m.delta_pct < -3 ? 'down' : 'flat'}">${m.delta_pct > 0 ? '+' : ''}${m.delta_pct.toFixed(0)} %</span></li>`).join('') : '<li class="muted">Semaine en cours vs semaine précédente : pas encore assez de données.</li>';
    // alertes
    const al = d.alerts || [];
    $('ckAlerts').innerHTML = al.length ? al.map(a => `<li class="ck-alert ${esc(a.level)}"><div><b>${esc(a.title)}</b><small>${esc(a.detail || '')}</small></div>${a.href ? `<a href="${esc(a.href)}">${esc(a.action || 'Voir')}</a>` : ''}</li>`).join('') : '<li class="ck-alerts-empty">Rien à signaler. Tout roule.</li>';
    $('ckAlertCount').textContent = al.length ? `${al.length}` : '0';
    // commandes fournisseurs (suivi BDC)
    const cmd = (d.commandes && d.commandes.items) || [];
    const cmdBox = $('ckCommandes');
    if (cmdBox) {
      const dateFr = (s) => s ? new Date(s + 'T12:00:00').toLocaleDateString('fr-FR', { day: '2-digit', month: 'short' }) : '—';
      $('ckCmdCount').textContent = String(cmd.length);
      $('ckCmdCount').className = 'ck-badge ' + (cmd.some(c => c.severite === 2) ? 'off-track' : cmd.some(c => c.severite === 1) ? 'warn' : '');
      cmdBox.innerHTML = cmd.length ? `<table class="ck-cmd"><thead><tr><th>Commande</th><th>Phase</th><th>Prochaine action</th><th>Bloquant</th><th>ETA</th></tr></thead><tbody>${cmd.map(c => `<tr class="sev${c.severite}">
        <td><a href="/stock.html#bdc/${c.id}"><b>${esc(c.reference || c.numero)}</b></a><small>${esc(c.fournisseur_nom || '')}${c.montant_total ? ' · ' + eurK(c.montant_eur ?? c.montant_total) : ''}</small></td>
        <td><span class="ck-cmd-phase p${c.phase_index}">${esc(c.phase_label)}</span><small>${c.jours_dans_phase != null ? c.jours_dans_phase + ' j' : ''}</small></td>
        <td>${esc(c.prochaine_action || '—')}</td>
        <td>${c.bloquants.length ? c.bloquants.map(b => `<span class="ck-cmd-chip ${esc(b.level)}">${esc(b.message)}</span>`).join('') : '<span class="muted">—</span>'}</td>
        <td>${dateFr(c.eta)}</td></tr>`).join('')}</tbody></table>` : '<p class="muted" style="margin:0">Aucune commande fournisseur en cours.</p>';
      const dates = (d.commandes && d.commandes.prochaines_dates) || [];
      $('ckCmdDates').innerHTML = dates.length ? dates.map(x => { const dj = Math.round((new Date(x.date + 'T12:00:00') - new Date()) / 86400000); return `<li><time>${dateFr(x.date)}</time><span>${esc(x.label)}</span><small class="${dj < 0 ? 'late' : dj <= 7 ? 'soon' : ''}">${dj < 0 ? 'il y a ' + (-dj) + ' j' : dj === 0 ? "aujourd'hui" : 'dans ' + dj + ' j'}</small></li>`; }).join('') : '<li class="muted">Aucune échéance à venir.</li>';
    }
    // bande de chaleur 30 jours
    const max = Math.max(1, ...last.map(x => x.ca));
    $('ckHeat').innerHTML = last.map(x => { const r = dayTarget ? x.ca / dayTarget : x.ca / max; const l = r >= 1.5 ? 5 : r >= 1.15 ? 4 : r >= 0.9 ? 3 : r >= 0.6 ? 2 : r > 0 ? 1 : 0; return `<i data-l="${l}" data-tip="${new Date(x.day + 'T12:00:00').toLocaleDateString('fr-FR', { weekday: 'short', day: '2-digit', month: 'short' })} · ${eur(x.ca)} · contribution ${pct(x.ca ? x.contribution / x.ca * 100 : 0, 0)}"></i>`; }).join('');
    const scale = dayTarget ? [[1, '< 60 %'], [2, '60 à 90 %'], [3, '90 à 115 %'], [4, '115 à 150 %'], [5, '> 150 %']] : [[1, 'faible'], [3, 'moyen'], [5, 'fort']];
    $('ckHeatLegend').innerHTML = `<span>${last.length ? 'du ' + new Date(last[0].day + 'T12:00:00').toLocaleDateString('fr-FR', { day: 'numeric', month: 'short' }) + ' à hier' : ''}</span><span class="ck-heat-scale">${dayTarget ? 'CA du jour en % de l\'objectif journalier (' + eurK(dayTarget) + ') : ' : 'CA relatif : '}${scale.map(([l, lab]) => `<i data-l="${l}"></i>${lab}`).join('')}</span>`;
    // abonnés (snapshot existant du reporting)
    const s = d.subscribers;
    const cats = s && s.byCategory ? Object.entries(s.byCategory).filter(([, v]) => v > 0).sort((a, b) => b[1] - a[1]) : [];
    const catMax = Math.max(1, ...cats.map(c => c[1])); const catTot = cats.reduce((a, c) => a + c[1], 0) || 1;
    $('ckSubs').innerHTML = s ? `<div class="ck-mini-kpis"><div><b>${num(s.activeSubscriptions || s.active || 0)}</b><span>abonnés actifs</span></div><div><b>${num(s.newLast30d || 0)}</b><span>nouveaux 30 j</span></div></div>
      ${cats.length ? `<ul class="ck-cats">${cats.map(([name, v]) => `<li><span class="name">${esc(name)}</span><div class="ck-cat-bar"><i style="width:${v / catMax * 100}%"></i></div><b>${num(v)}</b><small>${Math.round(v / catTot * 100)} %</small></li>`).join('')}</ul>` : ''}
      <button class="btn btn-ghost btn-sm" data-goto-tab="abonnes" style="align-self:flex-start">Ouvrir l'onglet Abonnés</button>` : `<p class="muted" style="margin:0">Snapshot Recharge indisponible pour le moment.</p><button class="btn btn-ghost btn-sm" data-goto-tab="abonnes" style="align-self:flex-start;margin-top:8px">Ouvrir l'onglet Abonnés</button>`;
    // couverture coût produit
    const cov = d.mtd.ecom.coverage || 0; const cs = d.costs || {};
    $('ckCosts').innerHTML = `<div class="ck-mini-kpis"><div><b>${Math.round(cov * 100)} %</b><span>unités vendues avec coût connu</span></div><div><b>${num(cs.withCost || 0)}</b><span>variantes avec coût / ${num(cs.variants || 0)}</span></div></div><div class="ck-coverage"><i style="width:${Math.round(cov * 100)}%"></i></div>${(d.products.missingCost || []).length ? `<ul class="ck-missing">${d.products.missingCost.slice(0, 5).map(m => `<li><span><code>${esc(m.sku || '—')}</code> ${esc((m.title || '').slice(0, 38))}</span><b>${num(m.units)} u.</b></li>`).join('')}</ul>` : ''}`;
    $('ckGenerated').textContent = 'actualisé ' + new Date(d.generated_at).toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' });
  }

  function renderFeed(events, reset) {
    const list = $('ckFeed'); if (!list) return;
    if (reset) list.innerHTML = '';
    const sorted = events.slice().sort((a, b) => b.ts - a.ts);
    if (!sorted.length && reset) { list.innerHTML = '<li class="ck-feed-empty">Aucune commande récente (48 h).</li>'; return; }
    const empty = list.querySelector('.ck-feed-empty'); if (empty && sorted.length) empty.remove();
    const frag = document.createDocumentFragment();
    for (const e of sorted.reverse()) {
      if (e.id > lastEventId) lastEventId = e.id;
      const li = document.createElement('li'); li.className = 'ck-feed-item';
      const time = new Date(e.ts).toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' });
      const dayTag = new Date(e.ts).toDateString() !== new Date().toDateString() ? 'hier ' : '';
      const tag = e.kind === 'subscription' ? '<span class="tag sub">abo</span>' : e.isNew ? '<span class="tag new">nouveau</span>' : '<span class="tag">fidèle</span>';
      li.innerHTML = `<span class="ck-feed-time">${dayTag}${time}</span><span class="ck-feed-text">${tag}${esc((e.items || []).slice(0, 2).join(', ') || e.name || 'Commande')}${e.country && e.country !== 'FR' ? ` <small>· ${esc(e.country)}</small>` : ''}</span><span class="ck-feed-amount">${eur(e.amount || 0)}</span>`;
      frag.prepend(li);
    }
    list.prepend(frag);
    while (list.children.length > 40) list.removeChild(list.lastChild);
  }

  async function pollFeed() {
    try {
      const j = await api(`/api/events?since=${lastEventId}&limit=20`);
      const ev = j.events || j;
      if (Array.isArray(ev) && ev.length) { renderFeed(ev, false); const pulse = $('ckFeedPulse'); if (pulse) pulse.textContent = `+${ev.length} à ${new Date().toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' })}`; }
    } catch (e) { /* silencieux */ }
  }

  function startCockpit() {
    if (!clockTimer) clockTimer = setInterval(() => { const c = $('ckClock'); if (c) c.firstChild.textContent = new Date().toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' }); }, 1000 * 15);
    const c = $('ckClock'); if (c) { c.firstChild.textContent = new Date().toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' }); c.querySelector('small').textContent = new Date().toLocaleDateString('fr-FR', { weekday: 'long', day: 'numeric', month: 'long' }); }
    loadCockpit();
    if (!ckTimer) ckTimer = setInterval(() => { if ($('tab-cockpit').classList.contains('active')) loadCockpit(); }, 3 * 60 * 1000);
    if (!feedTimer) feedTimer = setInterval(() => { if ($('tab-cockpit').classList.contains('active')) pollFeed(); }, 25 * 1000);
  }

  // ------------------------------------------------------------
  // CONTRIBUTION dans Reporting / Amazon / B2B
  // ------------------------------------------------------------
  async function loadEcomContribution() {
    const box = $('ecomContribution'); if (!box) return;
    const dates = (typeof getSelectedDates === 'function') ? getSelectedDates() : null; if (!dates) return;
    try {
      const j = await api(`/api/contribution?start=${dates.start}&end=${dates.end}`);
      const c = j.ecom;
      renderContribution($('ecomContributionBox'), c, 'ecom', { title: 'Contribution e-commerce' });
      const days = c.daily || [];
      chart('ecomContributionChart', { type: 'bar', data: { labels: days.map(x => x.day.slice(5)), datasets: [
        { type: 'line', label: 'Contribution %', data: days.map(x => x.ca > 0 ? x.contribution_pct : null), yAxisID: 'y1', borderColor: '#1C1C1C', backgroundColor: '#1C1C1C', borderWidth: 2, pointRadius: 2, tension: .3 },
        { type: 'line', label: 'Cible', data: days.map(() => c.target_pct), yAxisID: 'y1', borderColor: '#0000FF', borderDash: [4, 4], borderWidth: 1.5, pointRadius: 0 },
        { label: 'Contribution €', data: days.map(x => x.contribution), backgroundColor: days.map(x => x.contribution >= 0 ? '#FADB7F' : '#E32C2B'), borderWidth: 0 },
      ] }, options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { display: true, labels: { boxWidth: 10, font: { size: 10 } } }, tooltip: { callbacks: { label: ctx => ctx.dataset.yAxisID === 'y1' ? `${ctx.dataset.label} ${pct(ctx.raw, 1)}` : `${ctx.dataset.label} ${eur(ctx.raw)}` } } }, scales: { x: { grid: { display: false }, ticks: { maxTicksLimit: 12, font: { size: 10 } } }, y: { beginAtZero: true, ticks: { callback: v => eurK(v), font: { size: 10 } }, grid: { color: 'rgba(28,28,28,.06)' } }, y1: { position: 'right', beginAtZero: true, suggestedMax: 60, ticks: { callback: v => v + ' %', font: { size: 10 } }, grid: { display: false } } } } });
      $('ecomContribution').style.display = '';
    } catch (e) { console.error('[Contribution ecom]', e); }
  }

  async function loadAmazonContribution() {
    const box = $('amazonContribution'); if (!box) return;
    let start, end; const today = new Date();
    const fmt = d => (typeof formatDateISO === 'function') ? formatDateISO(d) : d.toISOString().slice(0, 10);
    if (typeof amazonDateRange !== 'undefined' && amazonDateRange) { start = amazonDateRange.start; end = amazonDateRange.end; }
    else if (typeof amazonKpiDays !== 'undefined' && amazonKpiDays > 0) { const s = new Date(today); s.setDate(s.getDate() - amazonKpiDays + 1); start = fmt(s); end = fmt(today); }
    else { start = fmt(new Date(today.getFullYear(), today.getMonth(), 1)); end = fmt(today); }
    try {
      amzRange = { start, end };
      const j = await api(`/api/contribution?start=${start}&end=${end}`);
      renderContribution(box, j.amazon, 'amazon', { title: `Contribution Amazon · ${start} → ${end}` });
      const hint = $('amzDetailHint'); if (hint) hint.textContent = j.amazon.ca ? `coût produit retenu ${eur(j.amazon.cogs)} soit ${pct(j.amazon.cogs / j.amazon.ca * 100, 0)} du CA · couverture ${pct((j.amazon.coverage || 0) * 100, 0)} des unités` : '';
      if ($('amazonCogsDetail') && $('amazonCogsDetail').style.display !== 'none') loadAmazonCogsDetail();
    } catch (e) { console.error('[Contribution amazon]', e); }
  }

  let amzRange = null;
  async function loadAmazonCogsDetail() {
    const box = $('amazonCogsDetail'); if (!box || !amzRange) return;
    box.style.display = ''; box.innerHTML = '<p class="muted">Chargement…</p>';
    try {
      const d = await api(`/api/contribution/amazon/detail?start=${amzRange.start}&end=${amzRange.end}`);
      const t = d.totals, p = d.period;
      const flag = r => !r.cost ? '<span class="badge warn">sans coût</span>' : r.ratio_pct > 60 ? '<span class="badge err">à vérifier</span>' : '';
      box.innerHTML = `
        <div class="card-header"><h3>Coût produit Amazon · comment il est calculé</h3></div>
        <ol style="margin:0 0 12px 18px;padding:0;font-size:13px;line-height:1.6">
          <li>Pour chaque ASIN vendu sur le(s) mois ${esc(d.start.slice(0, 7))}${d.end.slice(0, 7) !== d.start.slice(0, 7) ? ' → ' + esc(d.end.slice(0, 7)) : ''} : unités et CA Amazon (TTC ÷ 1,2 = HT), coût unitaire cherché par SKU dans Shopify (puis référentiel stock).</li>
          <li>Références appariées : <b>${num(t.units_costed)}</b> unités sur ${num(t.units)} (${pct(t.coverage * 100, 0)}), CA HT ${eur(t.ca_matched)}, coût ${eur(t.cogs_matched)} → <b>ratio coût / CA = ${pct(t.cogs_ratio * 100, 1)}</b>.</li>
          <li>Ce ratio est appliqué au CA HT de la période (${eur(p.ca)}, API ventes Amazon) → coût produit retenu <b>${eur(p.cogs)}</b>. Les références sans coût sont donc supposées avoir le même ratio que les appariées.</li>
        </ol>
        <table class="ui-table"><thead><tr><th>ASIN</th><th>SKU Amazon</th><th>Produit</th><th class="num">Unités</th><th class="num">CA HT</th><th class="num">Coût unit.</th><th>Appariement</th><th class="num">Coût total</th><th class="num">Coût / CA</th><th></th></tr></thead>
        <tbody>${d.rows.map(r => `<tr><td><code>${esc(r.asin)}</code></td><td><code>${esc(r.sku || '—')}</code></td><td>${esc(r.name.slice(0, 60))}</td><td class="num">${num(r.units)}</td><td class="num">${eur(r.ca_ht)}</td><td class="num">${r.cost != null ? r.cost.toLocaleString('fr-FR', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) + ' €' : '—'}</td><td class="muted">${esc(r.match === 'none' ? 'aucun' : r.match)}${r.source ? ' · ' + esc(r.source) : ''}</td><td class="num">${eur(r.cogs)}</td><td class="num">${r.ratio_pct != null ? pct(r.ratio_pct, 0) : '—'}</td><td>${flag(r)}</td></tr>`).join('')}</tbody></table>`;
    } catch (e) { box.innerHTML = `<p class="ck-error">${esc(e.message)}</p>`; }
  }

  async function loadB2BContribution() {
    const box = $('b2bContribution'); if (!box) return;
    const start = $('b2bDateStart') && $('b2bDateStart').value, end = $('b2bDateEnd') && $('b2bDateEnd').value;
    if (!start || !end) return;
    try {
      const j = await api(`/api/contribution?start=${start}&end=${end}`);
      renderContribution(box, j.b2b, 'b2b', { title: `Contribution B2B · ${start} → ${end}` });
    } catch (e) { console.error('[Contribution b2b]', e); }
  }

  // ------------------------------------------------------------
  // MARGE PRODUITS (Data produits)
  // ------------------------------------------------------------
  async function loadMarginProducts() {
    const sec = $('marginSection'); if (!sec) return;
    const start = $('productDateStart') && $('productDateStart').value, end = $('productDateEnd') && $('productDateEnd').value;
    if (!start || !end) return;
    try {
      const d = await api(`/api/margin/products?start=${start}&end=${end}&limit=12`);
      sec.style.display = '';
      const pod = (d.products || []).slice().sort((a, b) => b.margin - a.margin).slice(0, 3);
      $('marginPodium').innerHTML = pod.map((p, i) => `<div class="ck-podium-item p${i + 1}"><div class="ck-podium-rank"><i>${i + 1}</i>${i === 0 ? 'Meilleure marge' : i === 1 ? 'Deuxième' : 'Troisième'}</div><div class="ck-podium-name">${esc(p.title)}</div><div class="ck-podium-val">${eurK(p.margin)}</div><div class="ck-podium-sub">${pct(p.margin_pct, 0)} · ${num(p.units)} u. · CA ${eurK(p.ca)}</div></div>`).join('') || '<p class="muted">Pas de ventes.</p>';
      const types = (d.types || []).slice().sort((a, b) => b.margin - a.margin);
      const maxM = Math.max(1, ...types.map(t => t.margin));
      $('marginTypes').innerHTML = `<table class="ui-table margin-types"><thead><tr><th>Type</th><th class="num">CA</th><th class="num">Coût</th><th class="num">Marge</th><th class="num">%</th><th class="bar"></th></tr></thead><tbody>${types.map(t => `<tr><td>${esc(t.type || 'Sans type')}${t.coverage < 0.95 ? ` <span class="badge warn" title="coût connu sur ${Math.round(t.coverage * 100)} % des unités">${Math.round(t.coverage * 100)} %</span>` : ''}</td><td class="num">${eurK(t.ca)}</td><td class="num">${eurK(t.cogs)}</td><td class="num"><b>${eurK(t.margin)}</b></td><td class="num">${pct(t.margin_pct, 0)}</td><td class="bar"><div class="margin-mini"><i style="width:${Math.max(0, t.margin / maxM * 100)}%"></i></div></td></tr>`).join('')}</tbody></table>`;
      // chaleur hebdo par type
      const weeks = Array.from(new Set(Object.values(d.weekly || {}).flatMap(w => Object.keys(w)))).sort();
      const topTypes = types.slice(0, 10).map(t => t.type);
      const allVals = topTypes.flatMap(t => weeks.map(w => ((d.weekly[t] || {})[w] || {}).ca || 0));
      const maxW = Math.max(1, ...allVals);
      $('marginHeat').innerHTML = weeks.length ? `<table class="heat-table"><thead><tr><th>Type · CA / semaine</th>${weeks.map(w => `<th>${w.slice(5)}</th>`).join('')}</tr></thead><tbody>${topTypes.map(t => `<tr><td title="${esc(t)}">${esc(t || 'Sans type')}</td>${weeks.map(w => { const v = ((d.weekly[t] || {})[w] || {}).ca || 0; const r = v / maxW; const l = r >= .8 ? 5 : r >= .55 ? 4 : r >= .3 ? 3 : r >= .12 ? 2 : r > 0 ? 1 : 0; return `<td><span class="heat-cell" data-l="${l}" title="${eur(v)}">${v ? eurK(v).replace(' k€', 'k').replace(/\s€/, '') : ''}</span></td>`; }).join('')}</tr>`).join('')}</tbody></table>` : '<p class="muted">Pas assez de semaines.</p>';
      const miss = d.missingCost || [];
      $('marginMissing').innerHTML = miss.length ? `<p class="muted">Ces références n'ont pas de coût unitaire dans Shopify ni dans le référentiel stock. Leur coût est extrapolé au ratio de la catégorie.</p><table class="ui-table"><thead><tr><th>SKU</th><th>Produit</th><th class="num">Unités</th><th class="num">CA</th></tr></thead><tbody>${miss.slice(0, 15).map(m => `<tr><td>${esc(m.sku || '—')}</td><td>${esc(m.title || '')}</td><td class="num">${num(m.units)}</td><td class="num">${eur(m.ca || 0)}</td></tr>`).join('')}</tbody></table>` : '<p class="muted">Toutes les références vendues ont un coût connu.</p>';
    } catch (e) { console.error('[Marge produits]', e); }
  }

  // ------------------------------------------------------------
  // ABONNÉS
  // ------------------------------------------------------------
  let subsLoaded = false;
  async function loadSubscribers(mode) {
    const page = $('subsPage'); if (!page) return;
    const loader = $('subsLoading'); if (loader) loader.style.display = 'flex';
    try {
      const qs = mode === 'full' ? '?full=1' : mode === 'refresh' ? '?refresh=1' : '';
      const s = await api('/api/subscribers' + qs);
      subsLoaded = true;
      $('subsEmpty').style.display = s.synced ? 'none' : '';
      $('subsContent').style.display = s.synced ? '' : 'none';
      $('subsSync').textContent = s.last_sync ? 'Synchronisé ' + new Date(s.last_sync).toLocaleString('fr-FR', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' }) : 'Jamais synchronisé';
      if (!s.synced) return;
      const cur = s.monthly[s.monthly.length - 1] || {};
      const prev = s.monthly[s.monthly.length - 2] || {};
      $('subsKpis').innerHTML = [
        ['hero', 'Abonnés actifs', num(s.active), `${cur.net >= 0 ? '+' : ''}${num(cur.net || 0)} net ce mois`],
        ['', 'MRR (HT)', eur(s.mrr), `ARR ${eurK(s.arr)}`],
        ['', 'Nouveaux ce mois', num(cur.created || 0), `${num(prev.created || 0)} le mois dernier`],
        ['', 'Résiliés ce mois', num(cur.cancelled || 0), `churn ${pct(cur.churn_pct, 1)} · ${pct(prev.churn_pct, 1)} le mois dernier`],
        ['', 'Paiements en échec', num(s.failed.length), `${eur(s.failed_mrr)} HT à récupérer`],
      ].map(([cls, l, v, sub]) => `<div class="subs-kpi card ${cls}"><div class="lbl">${l}</div><div class="val">${v}</div><div class="sub">${sub}</div></div>`).join('');
      chart('subsMonthlyChart', { type: 'bar', data: { labels: s.monthly.map(m => m.month.slice(2).replace('-', '/')), datasets: [
        { label: 'Nouveaux', data: s.monthly.map(m => m.created), backgroundColor: '#FADB7F', borderWidth: 0 },
        { label: 'Résiliés', data: s.monthly.map(m => -m.cancelled), backgroundColor: '#1C1C1C', borderWidth: 0 },
        { type: 'line', label: 'Actifs fin de mois', data: s.monthly.map(m => m.active_end), yAxisID: 'y1', borderColor: '#0000FF', borderWidth: 2, pointRadius: 2, tension: .3 },
      ] }, options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { labels: { boxWidth: 10, font: { size: 10 } } }, tooltip: { callbacks: { label: c => `${c.dataset.label} ${num(Math.abs(c.raw))}` } } }, scales: { x: { stacked: true, grid: { display: false } }, y: { stacked: true, ticks: { callback: v => num(Math.abs(v)) }, grid: { color: 'rgba(28,28,28,.06)' } }, y1: { position: 'right', beginAtZero: true, grid: { display: false } } } } });
      const cats = Object.entries(s.byCategory).sort((a, b) => b[1].count - a[1].count);
      chart('subsCategoryChart', { type: 'doughnut', data: { labels: cats.map(c => c[0]), datasets: [{ data: cats.map(c => c[1].count), backgroundColor: CK.palette, borderColor: '#fff', borderWidth: 2 }] }, options: { responsive: true, maintainAspectRatio: false, cutout: '62%', plugins: { legend: { position: 'bottom', labels: { boxWidth: 10, font: { size: 11 } } }, tooltip: { callbacks: { label: c => `${c.label} : ${num(c.raw)} abonnés · MRR ${eur(cats[c.dataIndex][1].mrr)}` } } } } });
      $('subsCohorts').innerHTML = `<table class="cohort-table"><thead><tr><th>Cohorte</th><th>Taille</th>${[0, 1, 2, 3, 4, 5, 6].map(k => `<th>M${k}</th>`).join('')}</tr></thead><tbody>${s.cohorts.map(c => `<tr><td>${c.month.slice(2).replace('-', '/')}</td><td style="text-align:center">${num(c.size)}</td>${c.retention.map(r => r == null ? '<td><span class="cohort-cell empty">·</span></td>' : `<td><span class="cohort-cell" data-l="${r >= 90 ? 5 : r >= 75 ? 4 : r >= 60 ? 3 : r >= 40 ? 2 : 1}">${Math.round(r)}</span></td>`).join('')}</tr>`).join('')}</tbody></table><p class="muted" style="margin-top:8px">% d'abonnements encore actifs à la fin du k-ième mois après la souscription.</p>`;
      const r6 = Object.entries(s.retention6ByCategory).filter(([, v]) => v != null).sort((a, b) => b[1] - a[1]);
      $('subsRetentionCat').innerHTML = r6.length ? `<ul class="subs-list">${r6.map(([c, v]) => `<li><span>${esc(c)}</span><div class="subs-bar"><i style="width:${v}%"></i></div><b>${v} %</b></li>`).join('')}</ul>` : '<p class="muted">Pas encore 6 mois d\'historique.</p>';
      $('subsProducts').innerHTML = `<ul class="subs-list">${s.byProduct.map(p => `<li><span>${esc(p.product)}</span><b>${num(p.count)}</b></li>`).join('')}</ul>`;
      $('subsReasons').innerHTML = s.reasons.length ? `<ul class="subs-list">${s.reasons.map(r => `<li><span>${esc(r.reason)}</span><b>${num(r.count)}</b></li>`).join('')}</ul>` : '<p class="muted">Aucune résiliation sur 3 mois.</p>';
      $('subsFailed').innerHTML = s.failed.length ? `<table class="ui-table"><thead><tr><th>Date</th><th>Client</th><th>Produit</th><th>Erreur</th><th class="num">Montant</th></tr></thead><tbody>${s.failed.slice(0, 25).map(f => `<tr><td>${f.scheduled_at ? new Date(f.scheduled_at).toLocaleDateString('fr-FR') : '—'}</td><td><a href="https://admin.rechargeapps.com/merchant/customers/${esc(f.customer_id)}" target="_blank" rel="noopener">#${esc(f.customer_id)}</a></td><td>${esc(f.product_title || '—')}</td><td class="muted">${esc((f.error || '').slice(0, 60))}</td><td class="num">${eur(f.total)}</td></tr>`).join('')}</tbody></table>` : '<p class="muted">Aucun paiement en échec.</p>';
    } catch (e) {
      console.error('[Abonnés]', e);
      $('subsEmpty').style.display = ''; $('subsEmpty').querySelector('p').textContent = 'Recharge indisponible : ' + e.message;
    } finally { if (loader) loader.style.display = 'none'; }
  }

  // ------------------------------------------------------------
  // PARAMÈTRES & OBJECTIFS
  // ------------------------------------------------------------
  let paramsData = null;
  async function openParams() {
    const m = $('paramsModal'); if (!m) return;
    m.classList.add('active');
    $('paramsStatus').textContent = 'Chargement…';
    try {
      const [p, o] = await Promise.all([api('/api/params'), api('/api/objectives/all')]);
      paramsData = { params: p.params, labels: p.labels, objectives: o.objectives };
      renderParams();
      $('paramsStatus').textContent = '';
    } catch (e) { $('paramsStatus').textContent = 'Erreur : ' + e.message; }
  }
  function renderParams() {
    const { params, labels, objectives } = paramsData;
    $('paramsFields').innerHTML = Object.keys(labels).map(k => `<div class="params-field"><label for="prm-${k}">${esc(labels[k])}</label><input type="number" step="any" id="prm-${k}" data-param="${k}" value="${params[k]}"></div>`).join('');
    const year = new Date().getFullYear();
    const rows = objectives.filter(o => o.period.startsWith(String(year)) || o.period.startsWith(String(year + 1))).sort((a, b) => a.period.localeCompare(b.period) || a.scope.localeCompare(b.scope) || a.metric.localeCompare(b.metric));
    const metricLabel = { ca: 'CA (€)', ratio: 'Ratio marketing (%)', tacos: 'TACOS (%)' };
    const scopeLabel = { ecom: 'E-commerce', amazon: 'Amazon', b2b: 'B2B' };
    $('objTable').innerHTML = `<table class="obj-table"><thead><tr><th>Période</th><th>Moteur</th><th>Métrique</th><th style="text-align:right">Objectif</th></tr></thead><tbody>${rows.map(o => `<tr><td>${esc(o.period)}</td><td><span class="scope">${esc(scopeLabel[o.scope] || o.scope)}</span></td><td>${esc(metricLabel[o.metric] || o.metric)}</td><td style="text-align:right"><input type="number" step="any" data-obj="${esc(o.scope)}|${esc(o.period)}|${esc(o.metric)}" value="${o.target}"></td></tr>`).join('')}</tbody></table>`;
  }
  async function saveParams() {
    const status = $('paramsStatus'); status.textContent = 'Enregistrement…';
    try {
      const params = {}; document.querySelectorAll('[data-param]').forEach(i => { params[i.dataset.param] = parseFloat(i.value); });
      const objectives = []; document.querySelectorAll('[data-obj]').forEach(i => { const [scope, period, metric] = i.dataset.obj.split('|'); objectives.push({ scope, period, metric, target: parseFloat(i.value) }); });
      const add = { scope: $('objAddScope').value, period: $('objAddPeriod').value.trim(), metric: $('objAddMetric').value, target: parseFloat($('objAddTarget').value) };
      if (add.period && isFinite(add.target)) objectives.push(add);
      await Promise.all([api('/api/params', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(params) }), api('/api/objectives/all', { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ objectives }) })]);
      status.textContent = 'Enregistré. Les objectifs sont pris en compte immédiatement.';
      $('objAddPeriod').value = ''; $('objAddTarget').value = '';
      ckData = null; if ($('tab-cockpit').classList.contains('active')) loadCockpit();
      if (typeof loadObjectives === 'function') loadObjectives();
      await openParams();
      status.textContent = 'Enregistré.';
    } catch (e) { status.textContent = 'Erreur : ' + e.message; }
  }
  async function syncCosts() {
    const status = $('paramsStatus'); status.textContent = 'Synchronisation des coûts Shopify en cours (1 à 2 min)…';
    try { const r = await api('/api/margin/costs/sync', { method: 'POST' }); status.textContent = `Coûts synchronisés : ${num(r.withCost || r.with_cost || 0)} variantes avec coût sur ${num(r.variants || r.total || 0)}.`; ckData = null; }
    catch (e) { status.textContent = 'Erreur : ' + e.message; }
  }

  // ------------------------------------------------------------
  // Branchements
  // ------------------------------------------------------------
  window.Cockpit = { start: startCockpit, load: loadCockpit, loadEcomContribution, loadAmazonContribution, loadB2BContribution, loadMarginProducts, loadSubscribers, openParams, isSubsLoaded: () => subsLoaded, renderContribution };

  document.addEventListener('DOMContentLoaded', () => {
    const page = $('cockpitPage');
    if (page && (localStorage.getItem('ck-night') === '1' || /[?&]night=1/.test(location.search))) page.classList.add('night');
    const night = $('ckNight'); if (night) night.addEventListener('click', () => { page.classList.toggle('night'); localStorage.setItem('ck-night', page.classList.contains('night') ? '1' : '0'); night.textContent = page.classList.contains('night') ? 'Mode jour' : 'Mode nuit'; });
    if (night && page.classList.contains('night')) night.textContent = 'Mode jour';
    const rf = $('ckRefresh'); if (rf) rf.addEventListener('click', () => loadCockpit(true));
    document.querySelectorAll('[data-open-params]').forEach(b => b.addEventListener('click', openParams));
    const close = $('paramsClose'); if (close) close.addEventListener('click', () => $('paramsModal').classList.remove('active'));
    const modal = $('paramsModal'); if (modal) modal.addEventListener('click', e => { if (e.target === modal) modal.classList.remove('active'); });
    const save = $('paramsSave'); if (save) save.addEventListener('click', saveParams);
    const sync = $('paramsSyncCosts'); if (sync) sync.addEventListener('click', syncCosts);
    document.querySelectorAll('.params-tabs .btn').forEach(b => b.addEventListener('click', () => { document.querySelectorAll('.params-tabs .btn').forEach(x => x.classList.remove('active')); b.classList.add('active'); document.querySelectorAll('.params-pane').forEach(p => p.classList.toggle('active', p.id === b.dataset.pane)); }));
    const ad = $('amzDetailBtn'); if (ad) ad.addEventListener('click', () => { const b = $('amazonCogsDetail'); if (b.style.display !== 'none') { b.style.display = 'none'; return; } loadAmazonCogsDetail(); });
    const sr = $('subsRefresh'); if (sr) sr.addEventListener('click', () => loadSubscribers('refresh'));
    const sf = $('subsFull'); if (sf) sf.addEventListener('click', () => loadSubscribers('full'));
    document.addEventListener('click', e => { const b = e.target.closest('[data-goto-tab]'); if (b && typeof switchTab === 'function') switchTab(b.dataset.gotoTab); });
    // clic sur une alerte avec ancre interne : navigation par onglets
    document.addEventListener('click', e => {
      const a = e.target.closest('.ck-alert a[href^="#"]'); if (!a) return;
      e.preventDefault();
      const [tab, sub] = a.getAttribute('href').slice(1).split('/');
      if (typeof switchTab === 'function') switchTab(tab);
      if (sub && typeof switchSubTab === 'function') setTimeout(() => switchSubTab(sub), 30);
    });
  });
})();
