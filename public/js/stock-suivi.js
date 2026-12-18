// ============================================================
// Suivi de commande fournisseur — liste (#suivi) et page dossier (#bdc/<id>).
// S'appuie sur /api/stock/bdc/suivi et /api/stock/bdc/:id/* (voir stock/suivi.js).
// Réutilise les globaux de stock.html : openReceptionModal, downloadBdcXlsx.
// ============================================================
(function () {
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const money = (v, dev) => v == null ? '—' : new Intl.NumberFormat('fr-FR', { style: 'currency', currency: dev || 'EUR', maximumFractionDigits: 0 }).format(v);
  const money2 = (v, dev) => v == null ? '—' : new Intl.NumberFormat('fr-FR', { style: 'currency', currency: dev || 'EUR', minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(v);
  const SYM = { EUR: '€', USD: '$' };
  const tauxFr = (t) => t == null ? '—' : Number(t).toLocaleString('fr-FR', { minimumFractionDigits: 4, maximumFractionDigits: 4 });
  const TAUX_SRC = { bce: 'taux BCE', manuel: 'saisi à la main', paiement: 'taux réel payé', fixe: '' };
  const dateFr = (d) => d ? new Date(/^\d{4}-\d{2}-\d{2}$/.test(d) ? d + 'T12:00:00' : d).toLocaleDateString('fr-FR', { day: '2-digit', month: 'short', year: '2-digit' }) : '—';
  const dateInput = (ms) => ms ? new Date(ms).toISOString().slice(0, 10) : '';
  const dateTime = (ms) => new Date(ms).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });
  const timeFr = (ms) => new Date(ms).toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit' });
  const SUBTABS = ['suivi', 'suivi-detail', 'nouveau', 'en-cours', 'historique', 'assignations'];
  const AIDE = { comparatif_prix: ['Voir les prix', 'lignes'], commande_distributeur: ['Commandes distributeur', null], receptionner: ['Saisir la réception', null], valider: ['Valider la commande', null], archiver: ['Archiver', null] };
  const CHAMP_LABELS = { acompte_montant: 'montant', acompte_date: 'date', complement_montant: 'montant', complement_date: 'date', numero_reception_vs: 'n° de réception', mode_transport: 'mode', date_eta: 'ETA', distributeur_numero: 'n° de commande ELVETIS', date_fin_production_prevue: 'date de fin de production' };
  AIDE.distributeur = ['Renseigner la commande ELVETIS', 'transport'];
  // Lot 3 : génération du modèle PL + invoice et mails pré-remplis (le 2e élément = modèle de mail).
  AIDE.generer_pl_invoice = ['Générer packing list + invoice (template transitaire)', null];
  AIDE.generer_carton_marks = ['Générer les carton marks (Word par SKU)', null];
  AIDE.mail_transitaire = ['Envoyer la demande de devis', 'demande_devis_transitaire'];
  AIDE.mail_arnaud = ['Demander le n° de réception', 'numero_reception_vs'];
  const MAIL_AIDES = new Set(['mail_transitaire', 'mail_arnaud']);
  const MAIL_LABELS = { carton_marks_fournisseur: 'Envoyer au fournisseur', demande_devis_transitaire: 'Envoyer au transitaire', numero_reception_vs: 'Envoyer à l\'entrepôt', avis_livraison_distributeur: 'Prévenir le distributeur' };

  async function api(method, url, body, isForm) {
    const r = await fetch(url, { method, credentials: 'same-origin', headers: isForm || !body ? undefined : { 'Content-Type': 'application/json' }, body: isForm ? body : (body ? JSON.stringify(body) : undefined) });
    const j = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(j.error || `HTTP ${r.status}`);
    return j;
  }
  function toast(msg, kind, ms) {
    let t = $('svToast');
    if (!t) { t = document.createElement('div'); t.id = 'svToast'; t.className = 'sv-toast'; document.body.appendChild(t); t.addEventListener('click', () => { t.className = 'sv-toast'; }); }
    t.textContent = msg; t.className = `sv-toast show ${kind || ''}`;
    clearTimeout(t._h); t._h = setTimeout(() => { t.className = 'sv-toast'; }, ms || 3000);
  }
  // Résumé de la lecture IA de la packing list fournisseur (génération PL + invoice / carton marks)
  function plInfo(p) {
    if (!p) return '';
    if (!p.documents.length) return 'aucune packing list fournisseur dans le dossier (dépose-la pour remplir cartons, poids et dimensions)';
    if (!p.skus.length) return `packing list non exploitée${p.indisponible ? ' : ' + p.indisponible : ''}`;
    const unmatched = p.documents.flatMap(d => d.unmatched);
    return `packing list fournisseur lue : ${p.skus.length} SKU repris${unmatched.length ? `, ${unmatched.length} ligne(s) non rapprochée(s) (${unmatched.slice(0, 3).join(', ')})` : ''}`;
  }
  const run = async (fn, okMsg) => { try { const r = await fn(); if (okMsg) toast(okMsg, 'ok'); return r; } catch (e) { toast(e.message, 'err'); throw e; } };

  // ---------- navigation ----------
  function showSub(sub) {
    const active = sub === 'suivi-detail' ? 'suivi' : sub;
    document.querySelectorAll('#tab-bdc .subtab-btn').forEach(x => x.classList.toggle('active', x.dataset.subtab === active));
    SUBTABS.forEach(t => { const el = $(`subtab-${t}`); if (el) el.hidden = (t !== sub); });
  }
  function activateBdcTab() {
    const b = document.querySelector('nav.tabs button[data-tab="bdc"]');
    if (b && !b.classList.contains('active')) b.click();
  }
  function route() {
    const m = location.hash.match(/^#bdc\/(\d+)$/);
    if (m) { activateBdcTab(); showSub('suivi-detail'); openDetail(Number(m[1])); }
    else if (location.hash === '#suivi') { activateBdcTab(); showSub('suivi'); loadList(); }
  }
  window.addEventListener('hashchange', route);

  // ---------- liste ----------
  let listCache = [];
  async function loadList() {
    const box = $('suiviList'); if (!box) return;
    box.innerHTML = '<div class="loading">Chargement…</div>';
    const archived = $('suiviArchived').checked;
    try {
      const d = await api('GET', `/api/stock/bdc/suivi?archived=${archived ? 1 : 0}`);
      listCache = archived ? d.items.filter(i => i.phase === 'archive') : d.items;
      renderList();
    } catch (e) { box.innerHTML = `<div class="empty-state">${esc(e.message)}</div>`; }
  }
  function renderList() {
    const box = $('suiviList');
    box.classList.remove('loading'); // la classe .loading centre et grise tout le contenu
    const q = ($('suiviSearch').value || '').trim().toLowerCase();
    const items = q ? listCache.filter(i => [i.reference, i.numero, i.nom, i.fournisseur_nom].some(v => (v || '').toLowerCase().includes(q))) : listCache;
    const enCours = listCache.filter(i => i.phase !== 'archive');
    const bloquees = enCours.filter(i => i.bloquants.length);
    const eta = enCours.map(i => i.eta).filter(Boolean).sort()[0];
    $('suiviKpis').innerHTML = `
      <div class="card kpi"><div class="label">Commandes en cours</div><div class="value">${enCours.length}</div><div class="sub">${enCours.filter(i => i.phase === 'validation').length} à valider</div></div>
      <div class="card kpi ${bloquees.length ? 'rupture' : 'ok'}"><div class="label">Points bloquants</div><div class="value">${bloquees.length}</div><div class="sub">${bloquees.filter(i => i.severite === 2).length} critique${bloquees.filter(i => i.severite === 2).length > 1 ? 's' : ''}</div></div>
      <div class="card kpi"><div class="label">Montant en cours</div><div class="value">${money(enCours.reduce((s, i) => s + (i.montant_eur ?? i.montant_total ?? 0), 0))}</div><div class="sub">commandes en $ converties en €</div></div>
      <div class="card kpi"><div class="label">Prochaine ETA</div><div class="value">${eta ? dateFr(eta) : '—'}</div><div class="sub">${eta ? esc((enCours.find(i => i.eta === eta) || {}).fournisseur_nom || '') : 'aucune commande en transit'}</div></div>`;
    if (!items.length) { box.innerHTML = '<div class="empty-state">Aucune commande.</div>'; return; }
    box.innerHTML = `<div class="group card"><table class="sv-table"><thead><tr>
      <th>Commande</th><th>Phase</th><th>Prochaine action</th><th>Point bloquant</th><th>ETA</th><th class="num">Montant</th><th></th></tr></thead><tbody>
      ${items.map(i => `<tr class="sv-row sev${i.severite}" data-id="${i.id}">
        <td><div class="sv-ref">${esc(i.reference || i.numero)}${i.has_notes ? ' <span class="sv-note-ico" title="Notes">✎</span>' : ''}</div><div class="sv-sub">${esc(i.fournisseur_nom || '—')}${i.nom ? ' · ' + esc(i.nom) : ''}${i.reference ? ' · ' + esc(i.numero) : ''}</div></td>
        <td><span class="sv-phase p${i.phase_index}">${esc(i.phase_label)}</span><div class="sv-sub">${i.jours_dans_phase != null ? i.jours_dans_phase + ' j · ' : ''}${i.progression.done}/${i.progression.total}${i.type_commande === 'distributeur' ? ' · <span class="sv-type-mini">drop-ship</span>' : ''}${i.transport_role === 'suiveuse' ? ` · ⇄ ${esc(i.transport_leader)}` : i.transport_role === 'porteuse' ? ` · ⇄ porteuse (${i.transport_suiveuses})` : ''}</div></td>
        <td class="sv-next">${i.prochaine_action ? esc(i.prochaine_action) : '<span class="sv-sub">—</span>'}</td>
        <td>${i.bloquants.length ? `<span class="sv-chip ${i.bloquants[0].level}">${esc(i.bloquants[0].message)}</span>${i.bloquants.length > 1 ? `<span class="sv-sub"> +${i.bloquants.length - 1}</span>` : ''}` : '<span class="sv-sub">—</span>'}</td>
        <td>${dateFr(i.eta)}</td>
        <td class="num">${money(i.montant_total, i.devise)}${i.devise && i.devise !== 'EUR' && i.montant_eur != null ? `<div class="sv-sub">≈ ${money(i.montant_eur)}</div>` : ''}</td>
        <td><a class="action-btn" href="#bdc/${i.id}">Ouvrir</a></td></tr>`).join('')}
    </tbody></table></div>`;
    box.querySelectorAll('tr.sv-row').forEach(tr => tr.addEventListener('click', (e) => { if (e.target.closest('a,button')) return; location.hash = `#bdc/${tr.dataset.id}`; }));
  }

  // ---------- dossier ----------
  let current = null;
  let activePane = 'lignes';
  let notesTimer = null;
  async function openDetail(id) {
    const box = $('suiviDetail'); if (!box) return;
    if (!current || current.bdc.id !== id) { box.innerHTML = '<div class="loading">Chargement…</div>'; activePane = 'lignes'; }
    try { current = await api('GET', `/api/stock/bdc/${id}/suivi`); renderDetail(); }
    catch (e) { box.innerHTML = `<div class="empty-state">${esc(e.message)} <a href="#suivi">Retour à la liste</a></div>`; }
  }
  function refresh(s) { current = s; renderDetail(); }

  // Stepper en flèche : chevrons SVG — atteint = charbon, en cours = jaune, à venir = pointillé.
  const PHASE_SHORT = { validation: 'Validation', acompte: 'Acompte payé', production_en_cours: 'Production', production: 'Prod. terminée', devis_transit: 'Devis transit.', transit: 'En transit', reception: 'Réception', archive: 'Archivée' };
  function stepperSvg(phases, jours) {
    const n = phases.length, W = 1000, H = 44, k = 11, w = W / n;
    const chev = (i) => { const x = i * w, l = i === 0 ? x : x + k, r = x + w - k; return `M${x},1 L${r},1 L${x + w},${H / 2} L${r},${H - 1} L${x},${H - 1} L${l},${H / 2} Z`; };
    return `<svg class="sv-stepper" viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid meet" role="list" aria-label="Phases">${phases.map((p, i) => {
      const x = i * w + (i === 0 ? 10 : 20);
      const label = PHASE_SHORT[p.code] || p.label;
      return `<g class="step ${p.etat}" role="listitem"><title>${esc(p.label)}</title><path d="${chev(i)}"/><text x="${x}" y="${H / 2 + 4.5}"><tspan class="num">${i + 1}</tspan><tspan dx="6">${esc(label)}</tspan>${p.etat === 'current' && jours != null ? `<tspan class="days" dx="6">${jours} j</tspan>` : ''}</text></g>`;
    }).join('')}</svg>`;
  }

  function docChip(d) {
    const dr = current.drive || {};
    const cloud = !dr.connected ? '' : d.drive_file_id ? `<a class="sv-cloud ok" href="${esc(d.drive_url || dr.folder_url || '#')}" target="_blank" rel="noopener" title="Sur Drive · ${dateTime(d.drive_synced_at || d.uploaded_at)}">☁</a>`
      : d.drive_error ? `<span class="sv-cloud err" title="Drive : ${esc(d.drive_error)}">☁</span>` : `<span class="sv-cloud wait" title="Envoi vers Drive en attente">☁</span>`;
    const del = d.shared ? `<a class="sv-shared" href="#bdc/${d.shared_with.id}" title="Document d'expédition porté par ${esc(d.shared_with.reference)} — se supprime depuis cette commande">⇄</a>` : `<button class="sv-x" data-act="deldoc" data-id="${d.id}" title="Supprimer">×</button>`;
    return `<span class="sv-file"><a href="/api/stock/bdc/${current.bdc.id}/documents/${d.id}" target="_blank" rel="noopener" title="${esc(d.nom)} · ${dateTime(d.uploaded_at)}">${esc(d.nom)}</a>${cloud}${del}</span>`;
  }
  // Une tâche d'une phase déjà passée : la rouvrir ramène la commande à cette phase.
  const PHASE_DONE_TASK = (t) => { const p = current.phases.find(x => x.taches.some(y => y.code === t.code)); return p && p.etat === 'done'; };
  function tacheRow(t) {
    const docs = t.doc ? current.documents.filter(d => d.type === t.doc) : [];
    let state = '';
    if (t.statut === 'na') state = '<span class="sv-state muted">non applicable</span>';
    else if (t.statut === 'done') {
      state = docs.length ? docs.map(docChip).join('') : (t.auto ? '<span class="sv-state muted">auto</span>' : '');
      if (docs.length && t.mail && MAIL_LABELS[t.mail]) state += ` <a href="#" class="sv-state link" data-act="compose" data-template="${t.mail}">${MAIL_LABELS[t.mail]}</a>`;
      if (docs.length && t.code === 'packing_list') state += ` <a href="#" class="sv-state link" data-act="lirepl" title="Claude lit la packing list : cartons, poids, dimensions par SKU (complète le référentiel)">lire avec l'IA</a>`;
      if (docs.length && t.aide && /^generer_/.test(t.aide)) state += ` <a href="#" class="sv-state link muted" data-act="aide" data-aide="${t.aide}" title="${AIDE[t.aide][0]} — remplace les fichiers générés">régénérer</a>`;
    }
    else if (t.type === 'doc') {
      const manque = (t.champs || []).filter(c => current.bdc[c] == null || current.bdc[c] === '').map(c => CHAMP_LABELS[c] || c);
      const aideLink = t.aide && AIDE[t.aide] ? ` <a href="#" class="sv-state link" data-act="aide" data-aide="${t.aide}">${AIDE[t.aide][0]}</a>` : '';
      state = docs.length && manque.length ? `${docs.map(docChip).join('')}<span class="sv-state warn">${esc(manque.join(' + '))} → <a href="#" data-act="pane" data-pane="transport">Paiements</a></span>` : `<span class="sv-state attendu">attendu</span>${aideLink}`;
    } else if (t.type === 'saisie') {
      const manque = t.champs ? t.champs.filter(c => current.bdc[c] == null || current.bdc[c] === '').map(c => CHAMP_LABELS[c] || c) : ['contact'];
      const aideLink = t.aide && AIDE[t.aide] ? ` · <a href="#" class="sv-state link" data-act="aide" data-aide="${t.aide}">${AIDE[t.aide][0]}</a>` : '';
      state = `<span class="sv-state warn">${esc(manque.join(', '))} → <a href="#" data-act="pane" data-pane="${t.champs ? 'transport' : 'contacts'}">${t.champs ? 'Transport & paiements' : 'Contacts'}</a>${aideLink}</span>`;
    } else if (t.aide && AIDE[t.aide]) state = `<a href="#" class="sv-state link" data-act="aide" data-aide="${t.aide}">${AIDE[t.aide][0]}</a>`;
    const side = (t.shared ? `<a class="sv-shared" href="#bdc/${t.shared_with.id}" title="Élément d'expédition porté par ${esc(t.shared_with.reference)}">⇄ ${esc(t.shared_with.reference)}</a> ` : '') + (t.statut === 'todo' ? `<button class="sv-link" data-act="tache" data-code="${t.code}" data-statut="na">N/A</button>`
      : t.auto && t.statut === 'done' ? (t.champs || t.type === 'saisie' ? `<button class="sv-link" data-act="pane" data-pane="${t.champs ? 'transport' : 'contacts'}" title="Cochée automatiquement : modifie ou efface la donnée pour la rouvrir">modifier</button>` : '')
      : `<button class="sv-link" data-act="tache" data-code="${t.code}" data-statut="todo">${PHASE_DONE_TASK(t) ? 'rouvrir' : 'annuler'}</button>`);
    return `<li class="sv-task ${t.statut}">
      <button class="sv-box" data-act="box" data-code="${t.code}" data-type="${t.type}" data-doc="${t.doc || t.doc_optionnel || ''}" data-statut="${t.statut}" data-auto="${t.auto && t.statut === 'done' ? 1 : ''}" data-champs="${t.champs ? 'transport' : (t.contacts ? 'contacts' : '')}" title="${t.statut === 'todo' ? 'Marquer fait' : 'Annuler'}">${t.statut === 'done' ? '✓' : t.statut === 'na' ? '–' : ''}</button>
      <div class="sv-task-main"><span class="sv-task-label">${esc(t.label)}</span>${t.note ? `<span class="sv-sub">${esc(t.note)}</span>` : ''}<span class="sv-task-state">${state}</span></div>
      <div class="sv-task-side">${side}</div></li>`;
  }

  function renderDetail() {
    const s = current, b = s.bdc;
    const ref = b.reference || b.numero;
    const act = s.prochaine_action;
    const cur = s.phases.find(p => p.etat === 'current');
    const attendus = new Set(cur ? cur.taches.filter(t => t.type === 'doc' && t.statut === 'todo').map(t => t.doc) : []);
    const actBtn = !act ? '' : act.code === 'valider' ? `<button class="btn btn-primary" data-act="valider">Valider la commande</button>`
      : act.code === 'archiver' ? `<button class="btn btn-primary" data-act="archiver">Archiver la commande</button>`
      : act.type === 'doc' ? `<button class="btn btn-primary" data-act="pick" data-type="${act.doc}">Déposer le document</button>`
      : act.type === 'saisie' ? `<button class="btn btn-primary" data-act="pane" data-pane="${act.champs ? 'transport' : 'contacts'}">Renseigner</button>`
      : act.aide && AIDE[act.aide] ? `<button class="btn btn-primary" data-act="aide" data-aide="${act.aide}">${AIDE[act.aide][0]}</button>`
      : `<button class="btn btn-primary" data-act="tache" data-code="${act.code}" data-statut="done">Marquer fait</button>`;
    const datesCles = [['Validée', s.dates.validation], ['Acompte payé', dateInput(b.acompte_date)], ['Fin de production prévue', s.dates.fin_production], ['Devis demandé', s.dates.demande_devis], ['Complément dû', s.dates.complement_echeance], ['Complément payé', dateInput(b.complement_date)], ['Départ (ETD)', s.dates.etd], ['ETA', s.dates.eta], ['Réception', s.dates.reception], ['Archivée', s.dates.archive]].filter(x => x[1]);

    const nbDocs = s.doc_types.filter(d => d.nb).length;
    const etaDj = s.dates.eta ? Math.round((new Date(s.dates.eta + 'T12:00:00') - new Date()) / 86400000) : null;
    const box0 = $('suiviDetail');
    box0.classList.remove('loading'); // la classe .loading centre et grise tout le contenu
    box0.innerHTML = `
      <input type="file" id="svFile" class="sv-hidden-file" aria-hidden="true">
      <header class="sv-head card">
        <div class="sv-head-top">
          <div class="sv-head-main">
            <div class="ui-kicker">Commande fournisseur${b.nom ? ' · ' + esc(b.nom) : ''}${b.reference ? ' · ' + esc(b.numero) : ''}</div>
            <div class="sv-pills">
              <label class="sv-type ${esc(b.type_commande)}" title="Type de commande"><select data-act="settype">${Object.entries(s.types || {}).map(([k, l]) => `<option value="${k}" ${b.type_commande === k ? 'selected' : ''}>${esc(l)}</option>`).join('')}</select></label>
              ${s.transport.role === 'suiveuse' ? `<a class="sv-group" href="#bdc/${s.transport.leader.id}" title="Transport porté par cette commande">⇄ expédition avec ${esc(s.transport.leader.reference)}</a>` : ''}
              ${s.transport.role === 'porteuse' ? `<span class="sv-group" title="Commandes qui suivent cette expédition">⇄ porteuse · ${s.transport.suiveuses.map(f => `<a href="#bdc/${f.id}">${esc(f.reference)}</a>`).join(', ')}</span>` : ''}
            </div>
            <h2 class="sv-title"><mark class="hl">${esc(ref)}</mark> <span class="sv-title-four">${esc(b.fournisseur_nom || '?')}</span></h2>
          </div>
          <div class="sv-head-actions">
            <a class="btn btn-ghost btn-sm" href="#suivi">← Liste</a>
            ${b.drive_url ? `<a class="btn btn-ghost btn-sm" href="${esc(b.drive_url)}" target="_blank" rel="noopener">Drive ↗</a>` : ''}
            ${s.drive && s.drive.connected && b.reference && (s.drive.pending || s.drive.errors || !b.drive_folder_id) ? `<button class="btn btn-ghost btn-sm" data-act="drivesync" title="${s.drive.errors ? s.drive.errors + ' fichier(s) en erreur' : (s.drive.pending || 0) + ' fichier(s) en attente'}">Synchroniser Drive${s.drive.errors ? ' ⚠' : ''}</button>` : ''}
            ${b.statut !== 'brouillon' ? `<button class="btn btn-ghost btn-sm" data-act="excel">Excel</button>` : ''}
            ${['transit', 'reception'].includes(s.phase) ? `<button class="btn btn-ghost btn-sm" data-act="aide" data-aide="receptionner">Réceptionner</button>` : ''}
            ${s.phase === 'reception' && act && act.code !== 'archiver' ? `<button class="btn btn-ghost btn-sm" data-act="archiver">Archiver</button>` : ''}
          </div>
        </div>
        <div class="sv-facts">
          <div class="sv-fact"><b>${money(b.montant_total, s.devise.code)}</b><span>Montant${s.devise.code !== 'EUR' ? (s.devise.montant_eur != null ? ` · ≈ ${money(s.devise.montant_eur)}` : ' · taux inconnu') : ''}</span></div>
          <div class="sv-fact"><b>${esc(s.phase_label)}</b><span>Phase${s.jours_dans_phase != null ? ` · depuis ${s.jours_dans_phase} j` : ''}</span></div>
          <div class="sv-fact ${etaDj != null && etaDj < 0 && !s.dates.reception ? 'bad' : ''}"><b>${s.dates.eta ? dateFr(s.dates.eta) : '—'}</b><span>ETA${etaDj != null ? (etaDj < 0 ? ` · dépassée de ${-etaDj} j` : etaDj === 0 ? " · aujourd'hui" : ` · dans ${etaDj} j`) : ''}</span></div>
          <div class="sv-fact"><b>${nbDocs}<small>/${s.doc_types.length}</small></b><span>Documents</span></div>
          <div class="sv-fact"><b>${s.progression.pct}<small>%</small></b><span>${s.progression.done}/${s.progression.total} tâches</span></div>
          <div class="sv-fact"><b>${dateFr(dateInput(b.date_creation))}</b><span>Créée${s.dates.validation ? ` · validée ${dateFr(s.dates.validation)}` : ''}</span></div>
        </div>
        ${stepperSvg(s.phases, s.jours_dans_phase)}
      </header>

      <div class="sv-main">
        <div class="card sv-progress-card">
          <div class="sv-card-head"><span class="ui-kicker">Avancement</span><span class="sv-sub">${s.progression.done}/${s.progression.total} tâches · ${s.progression.pct} %</span></div>
          <div class="sv-bar"><i style="width:${s.progression.pct}%"></i></div>
          ${s.phases.filter(p => p.taches.length).map(p => `<details class="sv-phase-block ${p.etat}" ${p.etat === 'current' ? 'open' : ''}><summary><span class="sv-phase p${s.phases.indexOf(p)}">${esc(p.label)}</span><span class="sv-sub">${p.taches.filter(t => t.statut !== 'todo').length}/${p.taches.length}</span></summary><ul class="sv-tasks">${p.taches.map(tacheRow).join('')}</ul></details>`).join('')}
        </div>

        <aside class="sv-aside">
          <div class="card sv-action ${s.bloquants.some(x => x.level === 'crit') ? 'crit' : ''}">
            <span class="ui-kicker">Prochaine action</span>
            <div class="sv-action-label">${act ? esc(act.label) : (s.phase === 'archive' ? 'Commande archivée' : 'Rien à faire pour le moment')}</div>
            ${actBtn ? `<div class="sv-action-btn">${actBtn}</div>` : ''}
            <div class="sv-bloquants">${s.bloquants.length ? s.bloquants.map(x => `<span class="sv-chip ${x.level}">${esc(x.message)}${x.relance ? (x.relance_envoyee ? `<a href="#" class="sv-relance done" data-act="compose" data-template="${x.relance}" title="Relance envoyée le ${dateTime(x.relance_envoyee)} — cliquer pour relancer à nouveau">relancé ${dateFr(dateInput(x.relance_envoyee))}</a>` : `<a href="#" class="sv-relance" data-act="compose" data-template="${x.relance}">Relancer</a>`) : ''}</span>`).join('') : '<span class="sv-sub">aucun point bloquant</span>'}</div>
          </div>

          <div class="card" id="svDocs">
            <div class="sv-card-head"><span class="ui-kicker">Documents</span><span class="sv-sub">${s.doc_types.filter(d => d.nb).length} / ${s.doc_types.length}${s.drive && s.drive.connected && s.drive.folder_url ? ` · <a href="${esc(s.drive.folder_url)}" target="_blank" rel="noopener" title="${esc(s.drive.folder_name || '')}">☁ Drive ↗</a>` : ''}</span></div>
            ${s.drive && s.drive.reason && s.documents.length ? `<div class="sv-drive-reason">☁ ${esc(s.drive.reason)}</div>` : ''}
            <ul class="sv-docs">${s.doc_types.map(dt => { const files = s.documents.filter(d => d.type === dt.type); const cls = files.length ? 'has' : attendus.has(dt.type) ? 'attendu' : ''; return `<li class="sv-docrow ${cls}" data-type="${dt.type}"><i class="sv-dot"></i><span class="sv-doclabel">${esc(dt.label)}</span><span class="sv-docfiles">${files.length ? files.map(docChip).join('') : (cls === 'attendu' ? '<span class="sv-state attendu">attendu</span>' : '')}</span><button class="sv-plus" data-act="pick" data-type="${dt.type}" title="Ajouter un fichier">+</button></li>`; }).join('')}</ul>
            <div class="sv-sub sv-dochint">Glisse un fichier sur la ligne voulue, ou clique sur +.</div>
          </div>

          <div class="card" id="svNotes">
            <div class="sv-card-head"><span class="ui-kicker">Notes</span><span class="sv-sub" id="svNotesState">${b.notes ? 'enregistré' : ''}</span></div>
            <textarea id="svNotesText" class="sv-notes" rows="5" placeholder="Infos utiles sur cette commande : conditions négociées, échanges en cours, à ne pas oublier…">${esc(b.notes || '')}</textarea>
          </div>

          ${datesCles.length ? `<div class="card"><div class="sv-card-head"><span class="ui-kicker">Dates clés</span></div><dl class="sv-dates">${datesCles.map(([l, v]) => `<div><dt>${l}</dt><dd>${dateFr(v)}</dd></div>`).join('')}</dl></div>` : ''}
        </aside>
      </div>

      <div class="card sv-tabs-card">
        <div class="sv-tabs">${[['lignes', `Lignes & prix${s.prix.nb_alertes ? ` <i class="sv-tab-badge">${s.prix.nb_alertes}</i>` : ''}`], ['transport', 'Transport & paiements'], ['contacts', `Contacts${s.contacts.length ? ` <i class="sv-tab-badge n">${s.contacts.length}</i>` : ''}`], ['journal', 'Journal']].map(([k, l]) => `<button class="sv-tab ${activePane === k ? 'active' : ''}" data-act="pane" data-pane="${k}">${l}</button>`).join('')}</div>

        <div class="sv-pane" id="svPane-lignes" ${activePane !== 'lignes' ? 'hidden' : ''}>
          <div class="sv-pane-head"><span class="sv-sub">${s.prix.lignes.length} SKU · écart signalé au-delà de ${s.prix.seuil_pct} % du prix de référence</span>${s.phase === 'validation' && s.phases[0].taches[0].statut === 'todo' ? `<button class="btn btn-ghost btn-sm" data-act="tache" data-code="prix_verifies" data-statut="done">Marquer les prix vérifiés</button>` : ''}</div>
          ${s.devise.code !== 'EUR' ? `<div class="sv-sub sv-devise-note">Prix en ${SYM[s.devise.code]} ${s.devise.code}. Prix de référence du référentiel (€) convertis ${s.devise.taux ? `au taux 1 ${SYM[s.devise.code]} = ${tauxFr(s.devise.taux)} € (${TAUX_SRC[s.devise.taux_source] || ''})` : '<b>— taux inconnu : renseigne-le dans Transport & paiements</b>'}.</div>` : ''}
          <table class="sv-table"><thead><tr><th>SKU</th><th>Produit</th><th class="num">Qté</th><th class="num">Reçue</th><th class="num">PA (${SYM[s.devise.code]})</th><th class="num">Prix réf. (${SYM[s.devise.code]})</th><th class="num">Écart</th></tr></thead><tbody>
            ${s.prix.lignes.map(l => `<tr class="${l.alerte ? 'sv-alert' : ''}"><td><code>${esc(l.sku)}</code></td><td>${esc(l.nom_court || '')}</td><td class="num">${l.qte_commandee}</td><td class="num">${l.qte_recue || 0}</td><td class="num">${l.pa_unitaire != null ? money2(l.pa_unitaire, s.devise.code) : '—'}${s.devise.code !== 'EUR' && l.pa_unitaire_eur != null ? `<div class="sv-sub">≈ ${money2(l.pa_unitaire_eur)}</div>` : ''}</td><td class="num">${l.prix_reference != null ? money2(l.prix_reference, s.devise.code) + ` <small>${l.source_prix}</small>` : (l.prix_reference_eur != null ? `<span class="sv-sub">${money2(l.prix_reference_eur)} (taux inconnu)</span>` : '<span class="sv-sub">aucun</span>')}${s.devise.code !== 'EUR' && l.prix_reference_eur != null && l.prix_reference != null ? `<div class="sv-sub">${money2(l.prix_reference_eur)}</div>` : ''}</td><td class="num ${l.alerte ? 'bad' : ''}">${l.ecart_pct != null ? (l.ecart_pct > 0 ? '+' : '') + l.ecart_pct + ' %' : '—'}</td></tr>`).join('')}
          </tbody></table>
        </div>

        <form class="sv-pane" id="svPane-transport" ${activePane !== 'transport' ? 'hidden' : ''}>
          <div class="sv-form">
            <fieldset><legend>Production</legend>
              <label>Fin de production annoncée par le fournisseur<input type="date" name="date_fin_production_prevue" value="${dateInput(b.date_fin_production_prevue)}"></label>
            </fieldset>
            <fieldset><legend>Transport</legend>
              <label>Mode<select name="mode_transport"><option value="">—</option><option value="avion" ${b.mode_transport === 'avion' ? 'selected' : ''}>Avion</option><option value="mer" ${b.mode_transport === 'mer' ? 'selected' : ''}>Mer</option></select></label>
              <label>Navire / vol<input name="transport_infos" value="${esc(b.transport_infos || '')}" placeholder="MSC Anna, AF1234…"></label>
              <label>Départ (ETD)<input type="date" name="etd" value="${dateInput(b.etd)}"></label>
              <label>Date théorique de réception (ETA)<input type="date" name="date_eta" value="${dateInput(b.date_eta)}"></label>
              <label>Devis transitaire demandé le<input type="date" name="date_demande_devis" value="${dateInput(b.date_demande_devis)}"></label>
              <label>N° de réception VS<input name="numero_reception_vs" value="${esc(b.numero_reception_vs || '')}"></label>
            </fieldset>
            <fieldset><legend>Devise &amp; taux</legend>
              <label>Devise de la commande<select data-act="setdevise" ${s.devise.modifiable ? '' : 'disabled title="Devise figée : la commande est validée"'}><option value="EUR" ${s.devise.code === 'EUR' ? 'selected' : ''}>€ EUR</option><option value="USD" ${s.devise.code === 'USD' ? 'selected' : ''}>$ USD</option></select></label>
              ${s.devise.code !== 'EUR' ? `<label>Taux : € pour 1 ${SYM[s.devise.code]}<input type="number" step="0.0001" min="0" name="taux_change" value="${s.devise.taux_commande ?? ''}" data-initial="${s.devise.taux_commande ?? ''}"></label>
              <div class="sv-taux-info">${s.devise.taux_commande ? `${TAUX_SRC[s.devise.taux_commande_source] || ''}${s.devise.taux_date ? ` du ${dateFr(s.devise.taux_date)}` : ''}${s.devise.taux_fige ? ' · <b>figé à la validation</b>' : ' · figé à la validation'}` : '<b>aucun taux</b>'}${s.devise.taux_reel ? `<br>Taux réel payé : <b>${tauxFr(s.devise.taux_reel)}</b> (montants débités en €) — utilisé pour les équivalents €` : ''}
                <br><a href="#" data-act="tauxbce">${s.devise.taux_commande ? 'Remplacer par le taux BCE du jour' : 'Récupérer le taux BCE du jour'}</a></div>` : '<div class="sv-taux-info">Commande en euros : pas de conversion.</div>'}
            </fieldset>
            <fieldset><legend>Paiements (${SYM[s.devise.code]} ${s.devise.code})</legend>
              <label>Acompte — montant (${SYM[s.devise.code]})<input type="number" step="0.01" name="acompte_montant" value="${b.acompte_montant ?? ''}"></label>
              ${s.devise.code !== 'EUR' ? `<label>Acompte — débité en €<input type="number" step="0.01" name="acompte_montant_eur" value="${b.acompte_montant_eur ?? ''}" placeholder="montant sur le relevé bancaire"></label>` : ''}
              <label>Acompte payé le<input type="date" name="acompte_date" value="${dateInput(b.acompte_date)}"></label>
              <label>Complément — montant (${SYM[s.devise.code]})<input type="number" step="0.01" name="complement_montant" value="${b.complement_montant ?? ''}"></label>
              ${s.devise.code !== 'EUR' ? `<label>Complément — débité en €<input type="number" step="0.01" name="complement_montant_eur" value="${b.complement_montant_eur ?? ''}" placeholder="montant sur le relevé bancaire"></label>` : ''}
              <label>Complément à payer avant le<input type="date" name="complement_echeance" value="${dateInput(b.complement_echeance)}"></label>
              <label>Complément payé le<input type="date" name="complement_date" value="${dateInput(b.complement_date)}"></label>
            </fieldset>
            ${b.type_commande === 'distributeur' ? `<fieldset><legend>Distributeur (drop-ship)</legend>
              <label>Distributeur<input name="distributeur_nom" value="${esc(b.distributeur_nom || 'ELVETIS')}"></label>
              <label>N° de commande ELVETIS<input name="distributeur_numero" value="${esc(b.distributeur_numero || '')}" placeholder="bon de commande distributeur"></label>
              <label>Livraison prévue chez le distributeur<input type="date" name="distributeur_date_livraison" value="${dateInput(b.distributeur_date_livraison)}"></label>
            </fieldset>` : ''}
            <fieldset><legend>Liens</legend>
              <label>Dossier Drive<input name="drive_url" value="${esc(b.drive_url || '')}" placeholder="https://drive.google.com/…"></label>
            </fieldset>
          </div>
          ${s.transport.role === 'suiveuse' ? `<div class="sv-shared-note">Les champs de transport (mode, navire, ETD, ETA, devis, n° de réception VS) sont ceux de l'expédition portée par <a href="#bdc/${s.transport.leader.id}">${esc(s.transport.leader.reference)}</a> : les modifier ici les modifie pour toutes les commandes de l'expédition.</div>` : ''}
          <div class="sv-form-foot"><button class="btn btn-ghost btn-sm" type="submit">Enregistrer</button></div>
        </form>
        <div class="sv-pane sv-group-pane" id="svPane-transport-group" ${activePane !== 'transport' ? 'hidden' : ''}>
          <fieldset class="sv-fieldset"><legend>Expédition groupée</legend>
            ${s.transport.role === 'suiveuse' ? `<p class="sv-sub">Cette commande voyage avec <a href="#bdc/${s.transport.leader.id}"><b>${esc(s.transport.leader.reference)}</b></a>${s.transport.leader.fournisseur_nom ? ' (' + esc(s.transport.leader.fournisseur_nom) + ')' : ''}, qui porte le devis, le transport, le n° de réception VS, la facture transitaire et l'IMA.</p><button class="btn btn-ghost btn-sm" data-act="degrouper">Dégrouper</button>`
            : s.transport.role === 'porteuse' ? `<p class="sv-sub">Cette commande porte l'expédition de : ${s.transport.suiveuses.map(f => `<a href="#bdc/${f.id}"><b>${esc(f.reference)}</b></a>`).join(', ')}. Pour dégrouper, ouvre la commande suiveuse.</p>`
            : `<p class="sv-sub">Deux commandes (même fournisseur ou non) peuvent voyager ensemble : devis transitaire, transport, n° de réception VS, facture transitaire et IMA sont alors partagés, et l'ETA est commune.</p>
               <div class="sv-group-form"><select id="svGroupWith"><option value="">— Regrouper le transport avec… —</option></select><button class="btn btn-ghost btn-sm" data-act="grouper">Regrouper</button></div>`}
          </fieldset>
          <fieldset class="sv-fieldset" style="margin-top:12px">
            <legend>Mails envoyés depuis le dossier</legend>
            <div class="sv-mails-head"><span class="sv-sub">${(s.mails || []).length ? `${s.mails.length} mail${s.mails.length > 1 ? 's' : ''}${s.transport.role === 'suiveuse' ? ' (dont ceux de l\'expédition)' : ''}` : 'Aucun mail envoyé pour cette commande.'}</span>
              <div class="sv-mail-tpls">${(s.mails_disponibles || []).map(m => `<button class="btn btn-ghost btn-sm" data-act="compose" data-template="${m.code}">${esc(m.label)}</button>`).join('')}</div></div>
            ${(s.mails || []).length ? `<ul class="sv-mails">${s.mails.map(m => `<li><time>${dateTime(m.sent_at)}</time><span><b>${esc(m.label)}</b>${m.nb_pj ? ` · ${m.nb_pj} PJ` : ''}${m.shared ? ' <span class="sv-shared" title="Mail de l\'expédition, porté par la commande porteuse">⇄</span>' : ''}<br><span class="sv-mail-to">${esc(m.sujet)} → ${esc(m.to.join(', '))}${m.cc.length ? ` (cc ${esc(m.cc.join(', '))})` : ''}</span></span><button class="sv-link" data-act="compose" data-template="${m.template}" title="Nouveau mail du même type">renvoyer</button></li>`).join('')}</ul>` : ''}
          </fieldset>
        </div>

        <div class="sv-pane" id="svPane-contacts" ${activePane !== 'contacts' ? 'hidden' : ''}>
          <div class="sv-contacts">${s.contacts.map(c => contactRow(c)).join('')}${s.contacts.length ? '' : contactRow({ role: 'transitaire' }, true)}</div>
          <div class="sv-form-foot"><button class="btn btn-ghost btn-sm" data-act="addcontact">+ Contact</button><button class="btn btn-ghost btn-sm" data-act="savecontacts">Enregistrer</button></div>
        </div>

        <div class="sv-pane" id="svPane-journal" ${activePane !== 'journal' ? 'hidden' : ''}>
          <ul class="sv-journal">${s.journal.length ? s.journal.map(j => `<li><time>${dateTime(j.ts)}</time><span class="sv-kind ${esc(j.kind)}">${esc(j.kind)}</span><span>${esc(j.message)}</span></li>`).join('') : '<li class="sv-sub">Aucune activité.</li>'}</ul>
        </div>
      </div>`;
    bindDetail();
  }
  const contactRow = (c, blank) => `<div class="sv-contact ${blank ? 'blank' : ''}"><select name="role"><option value="transitaire" ${c.role === 'transitaire' ? 'selected' : ''}>Transitaire</option><option value="fournisseur" ${c.role === 'fournisseur' ? 'selected' : ''}>Fournisseur</option><option value="entrepot" ${c.role === 'entrepot' ? 'selected' : ''}>Entrepôt</option></select><input name="nom" placeholder="Nom" value="${esc(c.nom || '')}"><input name="email" placeholder="Email" value="${esc(c.email || '')}"><input name="tel" placeholder="Téléphone" value="${esc(c.tel || '')}"><button class="sv-x" data-act="rmcontact" title="Retirer">×</button></div>`;

  function showPane(k) {
    activePane = k;
    document.querySelectorAll('#suiviDetail .sv-tab').forEach(b => b.classList.toggle('active', b.dataset.pane === k));
    document.querySelectorAll('#suiviDetail .sv-pane').forEach(p => { p.hidden = !(p.id === `svPane-${k}` || p.id === `svPane-${k}-group`); });
    const card = document.querySelector('#suiviDetail .sv-tabs-card');
    if (card) { card.scrollIntoView({ behavior: 'smooth', block: 'start' }); card.classList.add('sv-flash'); setTimeout(() => card.classList.remove('sv-flash'), 1200); }
  }
  function pick(type) { const f = $('svFile'); f.dataset.type = type; f.value = ''; f.click(); }

  function bindDetail() {
    const box = $('suiviDetail');
    const id = current.bdc.id;
    box.addEventListener('click', async (e) => {
      const el = e.target.closest('[data-act]'); if (!el) return;
      const act = el.dataset.act;
      if (act === 'tache') {
        e.preventDefault();
        const avant = current.phase;
        const r = await run(() => api('POST', `/api/stock/bdc/${id}/taches/${el.dataset.code}`, { statut: el.dataset.statut }), null);
        toast(el.dataset.statut === 'done' ? 'Tâche cochée' : el.dataset.statut === 'na' ? 'Marquée non applicable' : r.phase !== avant ? `Tâche réouverte — commande ramenée en « ${r.phase_label} »` : 'Tâche réouverte', 'ok', 4000);
        refresh(r);
      }
      else if (act === 'box') {
        e.preventDefault();
        const { code, type, doc, statut, champs, auto } = el.dataset;
        if (auto) { if (type === 'saisie') showPane(champs || 'transport'); else toast(type === 'doc' ? 'Cochée par le document déposé : supprime-le (×) pour rouvrir la tâche' : 'Cochée automatiquement à partir des données de la commande', null, 5000); }
        else if (statut !== 'todo') refresh(await run(() => api('POST', `/api/stock/bdc/${id}/taches/${code}`, { statut: 'todo' }), 'Tâche réouverte'));
        else if (type === 'doc') pick(doc);
        else if (type === 'saisie') showPane(champs || 'transport');
        else refresh(await run(() => api('POST', `/api/stock/bdc/${id}/taches/${code}`, { statut: 'done' }), 'Tâche cochée'));
      }
      else if (act === 'pick') { e.preventDefault(); pick(el.dataset.type); }
      else if (act === 'pane') { e.preventDefault(); showPane(el.dataset.pane); }
      else if (act === 'valider') { e.preventDefault(); if (current.prix.nb_alertes && !confirm(`${current.prix.nb_alertes} ligne(s) avec un écart de prix. Valider quand même ?`)) return; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/valider`, { force: false }), 'Commande validée')); }
      else if (act === 'archiver') { e.preventDefault(); if (!confirm('Archiver cette commande ? Elle sortira des commandes en cours.')) return; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/archiver`, {}), 'Commande archivée')); }
      else if (act === 'excel') { e.preventDefault(); if (window.downloadBdcXlsx) window.downloadBdcXlsx(id); }
      else if (act === 'grouper') { e.preventDefault(); const sel = $('svGroupWith'); const avec = sel && sel.value; if (!avec) { toast('Choisis une commande', 'err'); return; } activePane = 'transport'; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/transport/grouper`, { avec_bdc_id: Number(avec) }), 'Transport regroupé')); }
      else if (act === 'degrouper') { e.preventDefault(); if (!confirm('Dégrouper cette commande de l\'expédition ? Elle gardera ses propres champs de transport (vides).')) return; activePane = 'transport'; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/transport/degrouper`, {}), 'Transport dégroupé')); }
      else if (act === 'drivesync') { e.preventDefault(); el.disabled = true; el.textContent = 'Synchronisation…'; try { const r = await run(() => api('POST', `/api/stock/bdc/${id}/drive/sync`, {}), null); toast(r.errors ? `${r.uploaded} envoyé(s), ${r.errors} erreur(s)` : `${r.uploaded} fichier(s) envoyé(s) sur Drive`, r.errors ? 'err' : 'ok'); refresh(r.suivi); } catch { renderDetail(); } }
      else if (act === 'aide') { e.preventDefault(); aide(el.dataset.aide); }
      else if (act === 'compose') { e.preventDefault(); openCompose(el.dataset.template); }
      else if (act === 'tauxbce') { e.preventDefault(); activePane = 'transport'; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/taux/bce`, {}), 'Taux BCE du jour appliqué')); }
      else if (act === 'lirepl') {
        e.preventDefault(); toast('Lecture de la packing list par Claude…', null, 60000);
        try {
          const r = await run(() => api('POST', `/api/stock/bdc/${id}/packing-list/extraire?force=1`), null);
          const lignes = Object.entries(r.parSku).map(([sku, x]) => `${sku} : ${x.cartons ?? '?'} ctn × ${x.pcs_per_carton ?? '?'} pcs, ${x.gross_weight_carton_kg ?? '?'} kg, ${[x.carton_length_cm, x.carton_width_cm, x.carton_height_cm].map(v => v ?? '?').join('×')} cm`);
          const unm = r.documents.flatMap(d => d.unmatched);
          toast(lignes.length ? `Packing list lue — ${lignes.join(' · ')}${unm.length ? ` · non rapprochées : ${unm.join(', ')}` : ''}` : `Rien d'exploitable : ${r.indisponible || 'aucune ligne rapprochée des SKU de la commande'}`, lignes.length ? 'ok' : 'err', 15000);
          openDetail(id);
        } catch { /* toast déjà affiché */ }
      }
      else if (act === 'deldoc') { e.preventDefault(); if (!confirm('Supprimer ce document ?')) return; refresh(await run(() => api('DELETE', `/api/stock/bdc/${id}/documents/${el.dataset.id}`), 'Document supprimé')); }
      else if (act === 'addcontact') { e.preventDefault(); box.querySelector('.sv-contacts').insertAdjacentHTML('beforeend', contactRow({ role: 'transitaire' }, true)); }
      else if (act === 'rmcontact') { e.preventDefault(); el.closest('.sv-contact').remove(); }
      else if (act === 'savecontacts') { e.preventDefault(); const contacts = [...box.querySelectorAll('.sv-contact')].map(r => ({ role: r.querySelector('[name=role]').value, nom: r.querySelector('[name=nom]').value.trim(), email: r.querySelector('[name=email]').value.trim(), tel: r.querySelector('[name=tel]').value.trim() })).filter(c => c.nom || c.email); activePane = 'contacts'; refresh(await run(() => api('PUT', `/api/stock/bdc/${id}/contacts`, { contacts }), 'Contacts enregistrés')); }
    });
    $('svFile').addEventListener('change', (e) => { const f = e.target.files[0]; if (f) upload(e.target.dataset.type, f); });
    // Devise de la commande (avant validation) : conversion des prix proposée.
    const devSel = box.querySelector('[data-act=setdevise]');
    if (devSel) devSel.addEventListener('change', async () => {
      const to = devSel.value, from = current.devise.code;
      const nb = current.prix.lignes.filter(l => l.pa_unitaire != null).length;
      const convertir = nb ? confirm(`Passer la commande de ${SYM[from]} en ${SYM[to]}.\n\nOK : convertir les ${nb} prix au taux BCE du jour.\nAnnuler : garder les montants tels quels (ils étaient déjà en ${SYM[to]}).`) : false;
      activePane = 'transport';
      try { refresh(await run(() => api('PUT', `/api/stock/bdc/${id}/devise`, { devise: to, convertir }), `Devise : ${to}${convertir ? ' — prix convertis' : ''}`)); }
      catch { devSel.value = from; }
    });
    // Type de commande (select dans l'en-tête) — change les tâches attendues.
    const typeSel = box.querySelector('[data-act=settype]');
    if (typeSel) typeSel.addEventListener('change', async () => {
      const type = typeSel.value;
      if (!confirm(`Passer cette commande en « ${typeSel.options[typeSel.selectedIndex].text} » ? Les tâches attendues changent (VS ↔ ELVETIS).`)) { typeSel.value = current.bdc.type_commande; return; }
      refresh(await run(() => api('PUT', `/api/stock/bdc/${id}/infos`, { type_commande: type }), 'Type de commande modifié'));
    });
    // Regroupement : liste des autres commandes en cours (toutes phases sauf archivée).
    const gsel = $('svGroupWith');
    if (gsel) api('GET', '/api/stock/bdc/suivi').then(d => {
      (d.items || []).filter(i => i.id !== id && i.phase !== 'archive' && i.transport_role !== 'suiveuse').forEach(i => {
        const o = document.createElement('option'); o.value = i.id; o.textContent = `${i.reference || i.numero} · ${i.fournisseur_nom || '?'} · ${i.phase_label}${i.transport_role === 'porteuse' ? ' · porteuse' : ''}`; gsel.appendChild(o);
      });
    }).catch(() => {});
    box.querySelectorAll('.sv-docrow').forEach(z => {
      z.addEventListener('dragover', (e) => { e.preventDefault(); z.classList.add('over'); });
      z.addEventListener('dragleave', () => z.classList.remove('over'));
      z.addEventListener('drop', (e) => { e.preventDefault(); z.classList.remove('over'); const f = e.dataTransfer.files && e.dataTransfer.files[0]; if (f) upload(z.dataset.type, f); });
    });
    $('svPane-transport').addEventListener('submit', async (e) => {
      e.preventDefault();
      const fd = new FormData(e.target); const patch = {};
      for (const [k, v] of fd.entries()) patch[k] = v === '' ? null : v;
      const tx = e.target.querySelector('[name=taux_change]');
      if (tx && String(tx.value) === String(tx.dataset.initial)) delete patch.taux_change; // inchangé : reste « taux BCE »
      activePane = 'transport';
      refresh(await run(() => api('PUT', `/api/stock/bdc/${id}/infos`, patch), 'Infos enregistrées'));
    });
    // Notes : sauvegarde automatique sans re-rendu (le curseur reste en place).
    const ta = $('svNotesText'), st = $('svNotesState');
    ta.addEventListener('input', () => {
      st.textContent = 'modification…';
      clearTimeout(notesTimer);
      notesTimer = setTimeout(async () => {
        try { const r = await api('PUT', `/api/stock/bdc/${id}/infos`, { notes: ta.value }); current.bdc.notes = r.bdc.notes; st.textContent = `enregistré à ${timeFr(Date.now())}`; }
        catch (err) { st.textContent = 'erreur : ' + err.message; }
      }, 900);
    });
  }
  async function upload(type, file) {
    const fd = new FormData(); fd.append('type', type); fd.append('file', file);
    toast(`Envoi de ${file.name}…`);
    const id = current.bdc.id;
    refresh(await run(() => api('POST', `/api/stock/bdc/${id}/documents`, fd, true), 'Document déposé'));
    // L'envoi vers Drive est asynchrone : on recharge l'état tant que des fichiers sont en attente.
    [1500, 4000, 9000].forEach(ms => setTimeout(async () => {
      if (!current || current.bdc.id !== id || !current.drive || !current.drive.pending) return;
      try { const s = await api('GET', `/api/stock/bdc/${id}/suivi`); if (document.activeElement && document.activeElement.id === 'svNotesText') { current = s; return; } refresh(s); } catch { /* silencieux */ }
    }, ms));
  }
  async function aide(code) {
    const id = current.bdc.id;
    if (code === 'generer_pl_invoice') {
      toast('Lecture de la packing list fournisseur et remplissage du template transitaire…', null, 60000);
      try {
        const r = await run(() => api('POST', `/api/stock/bdc/${id}/documents/generer/pl-invoice`), null);
        const nbF = r.fichiers ? r.fichiers.length : 1;
        toast(`${nbF} classeur(s) généré(s), ${r.nb_lignes} lignes, livraison ${r.site} · ${plInfo(r.packing_list)}${r.manques.length ? ` · ${r.manques.length} SKU incomplet(s) : ${r.manques.map(m => m.sku + ' (' + m.champs.join(', ') + ')').join(' ; ')}` : ''}`, r.manques.length ? 'err' : 'ok', r.manques.length ? 12000 : 6000);
        refresh(r.suivi);
      } catch { /* toast déjà affiché */ }
    }
    else if (code === 'generer_carton_marks') {
      toast('Lecture de la packing list fournisseur et génération des carton marks…', null, 60000);
      try {
        const r = await run(() => api('POST', `/api/stock/bdc/${id}/documents/generer/carton-marks`), null);
        toast(`${r.nb_documents} document(s) Word, ${r.pages} page(s) carton · ${plInfo(r.packing_list)}${r.manques.length ? ` · ${r.manques.length} SKU incomplet(s) : ${r.manques.map(m => m.sku + ' (' + m.champs.join(', ') + ')').join(' ; ')}` : ''}`, r.manques.length ? 'err' : 'ok', r.manques.length ? 12000 : 6000);
        refresh(r.suivi);
      } catch { /* toast déjà affiché */ }
    }
    else if (MAIL_AIDES.has(code)) openCompose(AIDE[code][1]);
    else if (code === 'comparatif_prix') showPane('lignes');
    else if (code === 'distributeur') showPane('transport');
    else if (code === 'receptionner') { if (window.openReceptionModal) window.openReceptionModal(id); }
    else if (code === 'commande_distributeur') { history.replaceState(null, '', location.pathname); document.querySelector('#tab-bdc .subtab-btn[data-subtab="distributeurs"]').click(); }
    else if (code === 'valider' || code === 'archiver') { const b = $('suiviDetail').querySelector(`[data-act=${code}]`); if (b) b.click(); }
  }

  document.addEventListener('bdc:reception', () => { if (current) openDetail(current.bdc.id); });

  window.StockSuivi = { loadList, openDetail, route };
  document.addEventListener('DOMContentLoaded', () => {
    const s = $('suiviSearch'), a = $('suiviArchived'), r = $('suiviReload');
    if (s) s.addEventListener('input', renderList);
    if (a) a.addEventListener('change', loadList);
    if (r) r.addEventListener('click', loadList);
    const tabBtn = document.querySelector('nav.tabs button[data-tab="bdc"]');
    if (tabBtn) tabBtn.addEventListener('click', () => { const sec = $('subtab-suivi'); if (sec && !sec.hidden && !listCache.length) loadList(); });
    initDriveSettings();
    route();
  });

  // ---------- Composeur de mail (dans #modal, partagé avec stock.html) ----------
  async function openCompose(template) {
    const id = current.bdc.id;
    const modal = $('modal'), body = $('modalBody'), title = $('modalTitle');
    if (!modal || !body) { toast('Composeur indisponible', 'err'); return; }
    const ref = current.bdc.reference || current.bdc.numero;
    title.textContent = `Mail — ${ref}`;
    body.innerHTML = '<div class="loading">Préparation du mail…</div>';
    modal.classList.add('active');
    let pv;
    try { pv = await api('GET', `/api/stock/bdc/${id}/mails/preview?template=${encodeURIComponent(template)}`); }
    catch (e) { body.innerHTML = `<div class="sv-compose-warn err">${esc(e.message)}</div>`; return; }
    title.textContent = `${pv.label} — ${ref}`;
    const tacheLabel = pv.tache ? ((current.phases.flatMap(p => p.taches).find(t => t.code === pv.tache) || {}).label || pv.tache) : null;
    body.innerHTML = `
      <form class="sv-compose" id="svCompose">
        ${pv.warnings.length ? `<div class="sv-compose-warn ${pv.configured ? '' : 'err'}">${pv.warnings.map(w => `<div>${esc(w)}</div>`).join('')}</div>` : ''}
        <div class="sv-compose-row">
          <label>À<input name="to" value="${esc(pv.to.join(', '))}" placeholder="adresse@exemple.fr, …" required></label>
          <label>Cc<input name="cc" value="${esc(pv.cc.join(', '))}" placeholder="optionnel"></label>
        </div>
        <label>Sujet<input name="subject" value="${esc(pv.subject)}" required></label>
        <label>Message<textarea name="body">${esc(pv.body)}</textarea></label>
        <div class="sv-signature">${esc(pv.signature)}</div>
        <div class="sv-attach">${pv.attachments.length ? `<span class="sv-sub">Pièces jointes (documents du dossier) :</span>` + pv.attachments.map(a => `<label><input type="checkbox" name="doc" value="${a.doc_id}" ${a.selected ? 'checked' : ''}> ${esc(a.nom)} <span class="sv-sub">· ${esc(a.type_label)}${a.shared ? ' ⇄' : ''}</span></label>`).join('') : '<span class="sv-sub">Aucun document dans le dossier : rien à joindre.</span>'}</div>
        <div class="sv-compose-meta"><span>De <b>${esc(pv.from || '—')}</b></span>${pv.reply_to ? `<span>Réponses vers <b>${esc(pv.reply_to)}</b></span>` : ''}${pv.copie ? `<span>Copie cachée <b>${esc(pv.copie)}</b></span>` : ''}${tacheLabel ? `<span>À l'envoi, coche « <b>${esc(tacheLabel)}</b> »</span>` : ''}</div>
        <div class="sv-compose-foot"><span class="sv-sub">${pv.lang === 'en' ? 'Rédigé en anglais (fournisseur).' : 'Relis et ajuste avant d\'envoyer.'}</span><span><button type="button" class="btn btn-ghost btn-sm" data-close>Annuler</button> <button type="submit" class="btn btn-primary" ${pv.configured ? '' : 'disabled'}>Envoyer</button></span></div>
      </form>`;
    const form = $('svCompose');
    form.querySelector('[data-close]').addEventListener('click', () => modal.classList.remove('active'));
    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      const fd = new FormData(form);
      const split = (v) => String(v || '').split(/[,;\s]+/).filter(Boolean);
      const payload = { template, to: split(fd.get('to')), cc: split(fd.get('cc')), subject: fd.get('subject'), body: fd.get('body'), doc_ids: fd.getAll('doc').map(Number) };
      const btn = form.querySelector('[type=submit]'); btn.disabled = true; btn.textContent = 'Envoi…';
      try {
        const r = await api('POST', `/api/stock/bdc/${id}/mails/send`, payload);
        modal.classList.remove('active');
        toast(`Mail envoyé à ${r.mail.to.join(', ')}${r.mail.attachments ? ` (${r.mail.attachments} PJ)` : ''}`, 'ok');
        activePane = 'transport';
        refresh(r.suivi);
      } catch (err) { toast(err.message, 'err'); btn.disabled = false; btn.textContent = 'Envoyer'; }
    });
  }

  // ---------- Paramètres › Documents & mails ----------
  async function loadMailsStatus() {
    const box = $('mailsStatus'); if (!box) return;
    try {
      const s = await api('GET', '/api/stock/mails/status');
      box.innerHTML = s.configured
        ? `<span class="badge ok">SendGrid prêt</span> expéditeur <b>${esc(s.from)}</b>${s.reply_to ? ` · réponses vers <b>${esc(s.reply_to)}</b>` : ''}${s.copie ? ` · copie cachée <b>${esc(s.copie)}</b>` : ''} · ${s.templates.length} modèles de mail.`
        : `<b>Envoi désactivé.</b> Variables manquantes sur Railway : <code>${esc(s.missing.join(', '))}</code>. Les aperçus restent disponibles.`;
    } catch (e) { box.textContent = 'Erreur : ' + e.message; }
  }

  // ---------- Paramètres › Sorties B2B (drafts Shopify) ----------
  async function loadB2bDraftsStatus() {
    const box = $('b2bDraftsStatus'); if (!box) return;
    try {
      const s = await api('GET', '/api/stock/b2b-drafts/status');
      if (!s.configured) { box.innerHTML = '<b>Shopify non configuré</b> : la synchro des drafts est inactive.'; return; }
      const last = s.last ? `Dernière synchro ${dateTime(s.last.at)} : ${s.last.b2b} draft(s) B2B sur ${s.last.fetched} ouvert(s) · +${s.last.created} créée(s), ${s.last.updated} mise(s) à jour, ${s.last.livrees} livrée(s), ${s.last.annulees} annulée(s)${s.last.skipped ? `, ${s.last.skipped} ligne(s) sans SKU ignorée(s)` : ''}.` : 'Aucune synchro encore effectuée (automatique toutes les 2 h).';
      const rows = s.a_livrer.length ? `<table class="sv-table" style="margin-top:10px"><thead><tr><th>Draft</th><th>Client B2B</th><th>Reçu le</th><th>Livraison prévue</th><th class="num">Lignes</th><th class="num">Pièces restantes</th></tr></thead><tbody>${s.a_livrer.map(c => `<tr><td><b>${esc(c.numero_externe || c.numero_interne)}</b> <span class="sv-sub">${esc(c.numero_interne)}</span></td><td>${esc(c.distributeur_nom)}</td><td>${dateFr(dateInput(c.date_reception_commande))}</td><td>${dateFr(dateInput(c.date_livraison_prevue))}</td><td class="num">${c.nb_lignes}</td><td class="num">${c.qte_restante}</td></tr>`).join('')}</tbody></table>` : '<div class="sv-sub" style="margin-top:6px">Aucun draft B2B ouvert : pas de sortie B2B planifiée.</div>';
      box.innerHTML = `${last}${s.manuelles_a_livrer ? `<div class="sv-sub" style="margin-top:4px">${s.manuelles_a_livrer} commande(s) distributeur saisie(s) à la main encore « à livrer » (hors Shopify).</div>` : ''}${rows}`;
    } catch (e) { box.textContent = 'Erreur : ' + e.message; }
  }
  function initB2bDrafts() {
    const run2 = async (btn, dry) => {
      const label = btn.textContent; btn.disabled = true; btn.textContent = dry ? 'Simulation…' : 'Synchronisation…';
      try {
        const r = await run(() => api('POST', `/api/stock/b2b-drafts/sync${dry ? '?dry=1' : ''}`, {}), null);
        if (!r.ok) toast(r.reason, 'err');
        else toast(`${dry ? 'Simulation' : 'Synchro'} : ${r.b2b} draft(s) B2B · +${r.created} ~${r.updated} livrée(s) ${r.livrees} annulée(s) ${r.annulees}${r.details.length ? ' — ' + r.details.slice(0, 4).map(d => `${d.draft} ${d.action}`).join(', ') : ''}`, r.ok ? 'ok' : 'err');
      } catch { /* toast déjà affiché */ }
      btn.disabled = false; btn.textContent = label; loadB2bDraftsStatus();
    };
    const d = $('b2bDraftsDryBtn'), s = $('b2bDraftsSyncBtn');
    if (d) d.addEventListener('click', () => run2(d, true));
    if (s) s.addEventListener('click', () => run2(s, false));
  }

  // ---------- Paramètres › Google Drive ----------
  async function loadDriveStatus() {
    const box = $('driveStatus'); if (!box) return;
    try {
      const s = await api('GET', '/api/drive/status');
      $('driveConnectBtn').hidden = !(s.configured && !s.connected);
      $('driveDisconnectBtn').hidden = !s.connected;
      $('driveDedupeBtn').hidden = !s.connected;
      if (!s.configured) box.innerHTML = `<b>Non configuré.</b> Variables manquantes sur Railway : <code>${esc(s.missing.join(', '))}</code>.`;
      else if (!s.connected) box.innerHTML = `Configuré, <b>pas encore connecté</b>. Clique sur « Connecter Google Drive » (compte Workspace french-bandit.com). Dossier racine : <a href="${esc(s.root_folder_url)}" target="_blank" rel="noopener">ouvrir ↗</a>${s.last_error ? `<div class="sv-sub" style="color:var(--red)">Dernière erreur : ${esc(s.last_error)}</div>` : ''}`;
      else box.innerHTML = `<span class="badge ok">Connecté</span> en tant que <b>${esc(s.email || '?')}</b> depuis le ${dateFr(dateInput(s.connected_at))}. Dossier racine : <a href="${esc(s.root_folder_url)}" target="_blank" rel="noopener">ouvrir ↗</a>${s.last_error ? `<div class="sv-sub" style="color:var(--red);margin-top:6px">Dernière erreur Drive : ${esc(s.last_error)}</div>` : ''}`;
    } catch (e) { box.textContent = 'Erreur : ' + e.message; }
  }
  function initDriveSettings() {
    const btn = document.querySelector('nav.tabs button[data-tab="parametres"]');
    if (btn) btn.addEventListener('click', () => { loadDriveStatus(); loadMailsStatus(); loadB2bDraftsStatus(); });
    initB2bDrafts();
    const dis = $('driveDisconnectBtn');
    if (dis) dis.addEventListener('click', async () => { if (!confirm('Déconnecter Google Drive ? Les fichiers déjà envoyés restent sur Drive.')) return; await run(() => api('POST', '/api/drive/disconnect', {}), 'Google Drive déconnecté'); loadDriveStatus(); });
    const ded = $('driveDedupeBtn');
    if (ded) ded.addEventListener('click', async () => {
      if (!confirm('Fusionner les dossiers en double sous la racine Drive ? Le plus ancien de chaque nom est conservé, le contenu des autres y est déplacé, les doublons vidés vont à la corbeille.')) return;
      ded.disabled = true; ded.textContent = 'Fusion…';
      try { const r = await run(() => api('POST', '/api/drive/dedupe', {}), null); toast(r.merged ? `${r.merged} doublon(s) fusionné(s), ${r.moved} élément(s) déplacé(s)` : 'Aucun doublon trouvé', 'ok'); }
      catch { /* toast déjà affiché */ }
      ded.disabled = false; ded.textContent = 'Fusionner les doublons'; loadDriveStatus();
    });
    // Retour de Google : #parametres?drive=ok → ouvre l'onglet Paramètres et affiche l'état.
    if (location.hash.startsWith('#parametres')) {
      const ok = /drive=ok/.test(location.hash);
      history.replaceState(null, '', location.pathname);
      if (btn) btn.click();
      loadDriveStatus();
      if (ok) toast('Google Drive connecté', 'ok');
    }
  }
})();
