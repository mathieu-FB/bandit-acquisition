// ============================================================
// Suivi de commande fournisseur — liste (#suivi) et page dossier (#bdc/<id>).
// S'appuie sur /api/stock/bdc/suivi et /api/stock/bdc/:id/* (voir stock/suivi.js).
// Réutilise les globaux de stock.html : openReceptionModal, downloadBdcXlsx.
// ============================================================
(function () {
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const money = (v, dev) => v == null ? '—' : new Intl.NumberFormat('fr-FR', { style: 'currency', currency: dev || 'EUR', maximumFractionDigits: 0 }).format(v);
  const dateFr = (d) => d ? new Date(/^\d{4}-\d{2}-\d{2}$/.test(d) ? d + 'T12:00:00' : d).toLocaleDateString('fr-FR', { day: '2-digit', month: 'short', year: '2-digit' }) : '—';
  const dateInput = (ms) => ms ? new Date(ms).toISOString().slice(0, 10) : '';
  const dateTime = (ms) => new Date(ms).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });
  const SUBTABS = ['suivi', 'suivi-detail', 'nouveau', 'en-cours', 'historique', 'distributeurs', 'assignations'];
  const AIDE_LABELS = { comparatif_prix: 'Voir le comparatif des prix', commande_distributeur: 'Ouvrir les commandes distributeur', receptionner: 'Saisir la réception', valider: 'Valider la commande', archiver: 'Archiver la commande' };

  async function api(method, url, body, isForm) {
    const r = await fetch(url, { method, credentials: 'same-origin', headers: isForm || !body ? undefined : { 'Content-Type': 'application/json' }, body: isForm ? body : (body ? JSON.stringify(body) : undefined) });
    const j = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(j.error || `HTTP ${r.status}`);
    return j;
  }
  function toast(msg, kind) {
    let t = $('svToast');
    if (!t) { t = document.createElement('div'); t.id = 'svToast'; t.className = 'sv-toast'; document.body.appendChild(t); }
    t.textContent = msg; t.className = `sv-toast show ${kind || ''}`;
    clearTimeout(t._h); t._h = setTimeout(() => { t.className = 'sv-toast'; }, 3200);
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
  document.addEventListener('DOMContentLoaded', () => { route(); });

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
    const q = ($('suiviSearch').value || '').trim().toLowerCase();
    const items = q ? listCache.filter(i => [i.reference, i.numero, i.nom, i.fournisseur_nom].some(v => (v || '').toLowerCase().includes(q))) : listCache;
    const enCours = listCache.filter(i => i.phase !== 'archive');
    const bloquees = enCours.filter(i => i.bloquants.length);
    const eta = enCours.map(i => i.eta).filter(Boolean).sort()[0];
    $('suiviKpis').innerHTML = `
      <div class="card kpi"><div class="label">Commandes en cours</div><div class="value">${enCours.length}</div><div class="sub">${enCours.filter(i => i.phase === 'validation').length} à valider</div></div>
      <div class="card kpi ${bloquees.length ? 'rupture' : 'ok'}"><div class="label">Points bloquants</div><div class="value">${bloquees.length}</div><div class="sub">${bloquees.filter(i => i.severite === 2).length} critiques</div></div>
      <div class="card kpi"><div class="label">Montant en cours</div><div class="value">${money(enCours.reduce((s, i) => s + (i.montant_total || 0), 0))}</div><div class="sub">toutes devises confondues</div></div>
      <div class="card kpi"><div class="label">Prochaine ETA</div><div class="value">${eta ? dateFr(eta) : '—'}</div><div class="sub">${eta ? (enCours.find(i => i.eta === eta) || {}).fournisseur_nom || '' : 'aucune commande en transit'}</div></div>`;
    if (!items.length) { box.innerHTML = '<div class="empty-state">Aucune commande.</div>'; return; }
    box.innerHTML = `<div class="group card"><table class="sv-table"><thead><tr>
      <th>Référence</th><th>Fournisseur</th><th>Phase</th><th>Prochaine action</th><th class="num">Jours</th><th>Point bloquant</th><th>ETA</th><th class="num">Montant</th><th></th></tr></thead><tbody>
      ${items.map(i => `<tr class="sv-row sev${i.severite}" data-id="${i.id}">
        <td><strong>${esc(i.reference || i.numero)}</strong>${i.reference ? `<div class="sv-sub">${esc(i.numero)}</div>` : ''}${i.nom ? `<div class="sv-sub">${esc(i.nom)}</div>` : ''}</td>
        <td>${esc(i.fournisseur_nom || '—')}</td>
        <td><span class="sv-phase p${i.phase_index}">${esc(i.phase_label)}</span><div class="sv-progress" title="${i.progression.done}/${i.progression.total} tâches"><i style="width:${i.progression.pct}%"></i></div></td>
        <td class="sv-next">${i.prochaine_action ? esc(i.prochaine_action) : '<span class="sv-sub">—</span>'}</td>
        <td class="num">${i.jours_dans_phase != null ? i.jours_dans_phase : '—'}</td>
        <td>${i.bloquants.length ? i.bloquants.map(b => `<span class="sv-chip ${b.level}">${esc(b.message)}</span>`).join(' ') : '<span class="sv-sub">—</span>'}</td>
        <td>${dateFr(i.eta)}</td>
        <td class="num">${money(i.montant_total, i.devise)}</td>
        <td><a class="action-btn" href="#bdc/${i.id}">Ouvrir</a></td></tr>`).join('')}
    </tbody></table></div>`;
    box.querySelectorAll('tr.sv-row').forEach(tr => tr.addEventListener('click', (e) => { if (e.target.closest('a,button')) return; location.hash = `#bdc/${tr.dataset.id}`; }));
  }

  // ---------- dossier ----------
  let current = null;
  async function openDetail(id) {
    const box = $('suiviDetail'); if (!box) return;
    box.innerHTML = '<div class="loading">Chargement…</div>';
    try { current = await api('GET', `/api/stock/bdc/${id}/suivi`); renderDetail(); }
    catch (e) { box.innerHTML = `<div class="empty-state">${esc(e.message)} <a href="#suivi">Retour à la liste</a></div>`; }
  }
  function refresh(s) { current = s; renderDetail(); }

  function tacheRow(t) {
    const icon = t.statut === 'done' ? '✓' : t.statut === 'na' ? '–' : '';
    const docs = t.doc ? (current.documents.filter(d => d.type === t.doc)) : [];
    let ctl = '';
    if (t.statut === 'todo') {
      if (t.type === 'doc') ctl += dropzone(t.doc, 'Déposer le document');
      if (t.type === 'saisie' && t.champs) ctl += `<button class="btn btn-ghost btn-sm" data-act="goto" data-target="svInfos">Renseigner</button>`;
      if (t.type === 'saisie' && !t.champs) ctl += `<button class="btn btn-ghost btn-sm" data-act="goto" data-target="svContacts">Ajouter un contact</button>`;
      if (t.aide && AIDE_LABELS[t.aide]) ctl += `<button class="btn btn-ghost btn-sm" data-act="aide" data-aide="${t.aide}">${AIDE_LABELS[t.aide]}</button>`;
      if (t.type !== 'doc' || t.doc_optionnel) ctl += `<button class="btn btn-ghost btn-sm" data-act="tache" data-code="${t.code}" data-statut="done">Fait</button>`;
      ctl += `<button class="sv-link" data-act="tache" data-code="${t.code}" data-statut="na">N/A</button>`;
    } else {
      ctl += `<button class="sv-link" data-act="tache" data-code="${t.code}" data-statut="todo">Annuler</button>`;
    }
    return `<li class="sv-task ${t.statut}">
      <span class="sv-check">${icon}</span>
      <div class="sv-task-body"><div class="sv-task-label">${esc(t.label)}${t.auto && t.statut !== 'todo' ? ' <small>auto</small>' : ''}${t.note ? `<div class="sv-sub">${esc(t.note)}</div>` : ''}</div>
        ${docs.length ? `<div class="sv-task-docs">${docs.map(d => docLink(d)).join('')}</div>` : ''}
        <div class="sv-task-ctl">${ctl}</div></div></li>`;
  }
  const docLink = (d) => `<span class="sv-doc"><a href="/api/stock/bdc/${current.bdc.id}/documents/${d.id}" target="_blank" rel="noopener">${esc(d.nom)}</a><small>${dateTime(d.uploaded_at)}</small><button class="sv-x" data-act="deldoc" data-id="${d.id}" title="Supprimer">×</button></span>`;
  const dropzone = (type, label) => `<label class="sv-drop" data-type="${type}"><input type="file" hidden data-act="upload" data-type="${type}"><span>${esc(label)}</span><small>ou glisser ici</small></label>`;

  function renderDetail() {
    const s = current, b = s.bdc;
    const ref = b.reference || b.numero;
    const act = s.prochaine_action;
    const canReception = ['transit', 'reception'].includes(s.phase);
    const actBtn = act ? (act.code === 'valider' ? `<button class="btn btn-primary" data-act="valider">Valider la commande</button>`
      : act.code === 'archiver' ? `<button class="btn btn-primary" data-act="archiver">Archiver la commande</button>`
      : act.aide && AIDE_LABELS[act.aide] ? `<button class="btn btn-primary" data-act="aide" data-aide="${act.aide}">${AIDE_LABELS[act.aide]}</button>`
      : act.type === 'doc' ? dropzone(act.doc, 'Déposer le document attendu')
      : act.type === 'saisie' ? `<button class="btn btn-primary" data-act="goto" data-target="${act.champs ? 'svInfos' : 'svContacts'}">Renseigner</button>`
      : `<button class="btn btn-primary" data-act="tache" data-code="${act.code}" data-statut="done">Marquer fait</button>`) : '';
    $('suiviDetail').innerHTML = `
      <div class="sv-head card">
        <div>
          <div class="ui-kicker">Commande fournisseur${b.nom ? ' · ' + esc(b.nom) : ''}</div>
          <h2 class="sv-title">${esc(b.fournisseur_nom || '?')} <mark class="hl">${esc(ref)}</mark></h2>
          <div class="sv-meta">${b.reference ? `<span>${esc(b.numero)}</span>` : ''}<span>${money(b.montant_total, b.devise)}</span><span>créée le ${dateFr(dateInput(b.date_creation))}</span>${s.dates.validation ? `<span>validée le ${dateFr(s.dates.validation)}</span>` : ''}${s.dates.eta ? `<span>ETA ${dateFr(s.dates.eta)}</span>` : ''}${b.drive_url ? `<a href="${esc(b.drive_url)}" target="_blank" rel="noopener">Dossier Drive ↗</a>` : ''}</div>
        </div>
        <div class="sv-head-actions">
          <a class="btn btn-ghost btn-sm" href="#suivi">← Liste</a>
          ${b.statut !== 'brouillon' ? `<button class="btn btn-ghost btn-sm" data-act="excel">Excel</button>` : ''}
          ${canReception ? `<button class="btn btn-ghost btn-sm" data-act="aide" data-aide="receptionner">Réceptionner</button>` : ''}
          ${s.phase === 'reception' ? `<button class="btn btn-ghost btn-sm" data-act="archiver">Archiver</button>` : ''}
        </div>
      </div>
      <ol class="sv-stepper">${s.phases.map((p, i) => `<li class="${p.etat}"><i>${i + 1}</i><span>${esc(p.label)}</span>${p.etat === 'current' && s.jours_dans_phase != null ? `<small>${s.jours_dans_phase} j</small>` : ''}</li>`).join('')}</ol>
      <div class="sv-action card">
        <div><div class="ui-kicker">Prochaine action</div><div class="sv-action-label">${act ? esc(act.label) : (s.phase === 'archive' ? 'Commande archivée' : 'Rien à faire pour le moment')}</div>
          ${s.bloquants.length ? `<div class="sv-bloquants">${s.bloquants.map(x => `<span class="sv-chip ${x.level}">⚠ ${esc(x.message)}</span>`).join('')}</div>` : ''}</div>
        <div class="sv-action-btn">${actBtn}<div class="sv-sub">${s.progression.done}/${s.progression.total} tâches · ${s.progression.pct} %</div></div>
      </div>
      <div class="sv-cols">
        <div class="card sv-col">
          <div class="ui-kicker">Checklist</div>
          ${s.phases.filter(p => p.taches.length).map(p => `<details class="sv-phase-block ${p.etat}" ${p.etat === 'current' ? 'open' : ''}><summary><span class="sv-phase p${s.phases.indexOf(p)}">${esc(p.label)}</span><small>${p.taches.filter(t => t.statut !== 'todo').length}/${p.taches.length}</small></summary><ul class="sv-tasks">${p.taches.map(tacheRow).join('')}</ul></details>`).join('')}
        </div>
        <div class="card sv-col" id="svDocs">
          <div class="ui-kicker">Documents <small>${s.documents.length} fichier${s.documents.length > 1 ? 's' : ''}</small></div>
          <div class="sv-docgrid">${s.doc_types.map(dt => `<div class="sv-slot ${dt.nb ? 'has' : ''}" data-type="${dt.type}"><div class="sv-slot-head"><b>${esc(dt.label)}</b><span class="badge">${dt.nb ? dt.nb : 'manquant'}</span></div>
            ${s.documents.filter(d => d.type === dt.type).map(docLink).join('')}
            ${dropzone(dt.type, dt.nb ? 'Ajouter un fichier' : 'Déposer')}</div>`).join('')}</div>
        </div>
      </div>
      <div class="card sv-section" id="svPrix">
        <div class="sv-section-head"><div class="ui-kicker">Lignes et prix <small>${s.prix.lignes.length} SKU · écart signalé au-delà de ${s.prix.seuil_pct} %</small></div>
          ${s.phase === 'validation' && s.phases[0].taches[0].statut === 'todo' ? `<button class="btn btn-ghost btn-sm" data-act="tache" data-code="prix_verifies" data-statut="done">Marquer les prix vérifiés</button>` : ''}</div>
        <table class="sv-table"><thead><tr><th>SKU</th><th>Produit</th><th class="num">Qté</th><th class="num">Reçue</th><th class="num">PA</th><th class="num">Prix réf.</th><th class="num">Écart</th></tr></thead><tbody>
          ${s.prix.lignes.map(l => `<tr class="${l.alerte ? 'sv-alert' : ''}"><td><code>${esc(l.sku)}</code></td><td>${esc(l.nom_court || '')}</td><td class="num">${l.qte_commandee}</td><td class="num">${l.qte_recue || 0}</td><td class="num">${l.pa_unitaire != null ? l.pa_unitaire.toFixed(2) : '—'}</td><td class="num">${l.prix_reference != null ? l.prix_reference.toFixed(2) + ` <small>${l.source_prix}</small>` : '<span class="sv-sub">aucun</span>'}</td><td class="num ${l.alerte ? 'bad' : ''}">${l.ecart_pct != null ? (l.ecart_pct > 0 ? '+' : '') + l.ecart_pct + ' %' : '—'}</td></tr>`).join('')}
        </tbody></table>
      </div>
      <div class="sv-cols">
        <form class="card sv-section" id="svInfos">
          <div class="ui-kicker">Transport et paiements</div>
          <div class="sv-form">
            <label>Mode de transport<select name="mode_transport"><option value="">—</option><option value="avion" ${b.mode_transport === 'avion' ? 'selected' : ''}>Avion</option><option value="mer" ${b.mode_transport === 'mer' ? 'selected' : ''}>Mer</option></select></label>
            <label>Navire / vol<input name="transport_infos" value="${esc(b.transport_infos || '')}" placeholder="MSC Anna, AF1234…"></label>
            <label>Départ (ETD)<input type="date" name="etd" value="${dateInput(b.etd)}"></label>
            <label>Date théorique de réception (ETA)<input type="date" name="date_eta" value="${dateInput(b.date_eta)}"></label>
            <label>Devis transitaire demandé le<input type="date" name="date_demande_devis" value="${dateInput(b.date_demande_devis)}"></label>
            <label>N° de réception VS<input name="numero_reception_vs" value="${esc(b.numero_reception_vs || '')}"></label>
            <label>Commande distributeur liée (id)<input type="number" name="commande_distributeur_id" value="${b.commande_distributeur_id || ''}" placeholder="ELVETIS"></label>
            <label>Acompte (montant)<input type="number" step="0.01" name="acompte_montant" value="${b.acompte_montant ?? ''}"></label>
            <label>Acompte payé le<input type="date" name="acompte_date" value="${dateInput(b.acompte_date)}"></label>
            <label>Complément (montant)<input type="number" step="0.01" name="complement_montant" value="${b.complement_montant ?? ''}"></label>
            <label>Complément à payer avant le<input type="date" name="complement_echeance" value="${dateInput(b.complement_echeance)}"></label>
            <label>Complément payé le<input type="date" name="complement_date" value="${dateInput(b.complement_date)}"></label>
            <label class="wide">Dossier Drive (lien)<input name="drive_url" value="${esc(b.drive_url || '')}" placeholder="https://drive.google.com/…"></label>
          </div>
          <div class="sv-form-foot"><button class="btn btn-ghost btn-sm" type="submit">Enregistrer</button></div>
        </form>
        <div class="card sv-section" id="svContacts">
          <div class="ui-kicker">Contacts</div>
          <div class="sv-contacts">${s.contacts.map(c => contactRow(c)).join('')}${contactRow({ role: 'transitaire' }, true)}</div>
          <div class="sv-form-foot"><button class="btn btn-ghost btn-sm" data-act="addcontact">+ Ligne</button><button class="btn btn-ghost btn-sm" data-act="savecontacts">Enregistrer les contacts</button></div>
        </div>
      </div>
      <div class="card sv-section">
        <div class="ui-kicker">Journal</div>
        <ul class="sv-journal">${s.journal.length ? s.journal.map(j => `<li><time>${dateTime(j.ts)}</time><span class="sv-kind ${esc(j.kind)}">${esc(j.kind)}</span><span>${esc(j.message)}</span></li>`).join('') : '<li class="sv-sub">Aucune activité.</li>'}</ul>
      </div>`;
    bindDetail();
  }
  const contactRow = (c, blank) => `<div class="sv-contact ${blank ? 'blank' : ''}"><select name="role"><option value="transitaire" ${c.role === 'transitaire' ? 'selected' : ''}>Transitaire</option><option value="fournisseur" ${c.role === 'fournisseur' ? 'selected' : ''}>Fournisseur</option><option value="entrepot" ${c.role === 'entrepot' ? 'selected' : ''}>Entrepôt</option></select><input name="nom" placeholder="Nom" value="${esc(c.nom || '')}"><input name="email" placeholder="Email" value="${esc(c.email || '')}"><input name="tel" placeholder="Téléphone" value="${esc(c.tel || '')}"><button class="sv-x" data-act="rmcontact" title="Retirer">×</button></div>`;

  function bindDetail() {
    const box = $('suiviDetail');
    const id = current.bdc.id;
    box.addEventListener('click', async (e) => {
      const el = e.target.closest('[data-act]'); if (!el) return;
      const act = el.dataset.act;
      if (act === 'tache') { e.preventDefault(); refresh(await run(() => api('POST', `/api/stock/bdc/${id}/taches/${el.dataset.code}`, { statut: el.dataset.statut }), el.dataset.statut === 'done' ? 'Tâche cochée' : el.dataset.statut === 'na' ? 'Marquée non applicable' : 'Tâche réouverte')); }
      else if (act === 'valider') { e.preventDefault(); if (current.prix.nb_alertes && !confirm(`${current.prix.nb_alertes} ligne(s) avec un écart de prix. Valider quand même ?`)) return; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/valider`, { force: false }), 'Commande validée')); }
      else if (act === 'archiver') { e.preventDefault(); if (!confirm('Archiver cette commande ? Elle sortira des commandes en cours.')) return; refresh(await run(() => api('POST', `/api/stock/bdc/${id}/archiver`, {}), 'Commande archivée')); }
      else if (act === 'excel') { e.preventDefault(); if (window.downloadBdcXlsx) window.downloadBdcXlsx(id); }
      else if (act === 'aide') { e.preventDefault(); aide(el.dataset.aide); }
      else if (act === 'goto') { e.preventDefault(); const t = $(el.dataset.target); if (t) { t.scrollIntoView({ behavior: 'smooth', block: 'start' }); t.classList.add('sv-flash'); setTimeout(() => t.classList.remove('sv-flash'), 1500); } }
      else if (act === 'deldoc') { e.preventDefault(); if (!confirm('Supprimer ce document ?')) return; refresh(await run(() => api('DELETE', `/api/stock/bdc/${id}/documents/${el.dataset.id}`), 'Document supprimé')); }
      else if (act === 'addcontact') { e.preventDefault(); $('svContacts').querySelector('.sv-contacts').insertAdjacentHTML('beforeend', contactRow({ role: 'transitaire' }, true)); }
      else if (act === 'rmcontact') { e.preventDefault(); el.closest('.sv-contact').remove(); }
      else if (act === 'savecontacts') { e.preventDefault(); const contacts = [...$('svContacts').querySelectorAll('.sv-contact')].map(r => ({ role: r.querySelector('[name=role]').value, nom: r.querySelector('[name=nom]').value.trim(), email: r.querySelector('[name=email]').value.trim(), tel: r.querySelector('[name=tel]').value.trim() })).filter(c => c.nom || c.email); refresh(await run(() => api('PUT', `/api/stock/bdc/${id}/contacts`, { contacts }), 'Contacts enregistrés')); }
    });
    box.querySelectorAll('input[type=file][data-act=upload]').forEach(inp => inp.addEventListener('change', () => { if (inp.files[0]) upload(inp.dataset.type, inp.files[0]); }));
    box.querySelectorAll('.sv-drop, .sv-slot').forEach(z => {
      z.addEventListener('dragover', (e) => { e.preventDefault(); z.classList.add('over'); });
      z.addEventListener('dragleave', () => z.classList.remove('over'));
      z.addEventListener('drop', (e) => { e.preventDefault(); z.classList.remove('over'); const f = e.dataTransfer.files && e.dataTransfer.files[0]; if (f) upload(z.dataset.type, f); });
    });
    $('svInfos').addEventListener('submit', async (e) => {
      e.preventDefault();
      const fd = new FormData(e.target); const patch = {};
      for (const [k, v] of fd.entries()) patch[k] = v === '' ? null : v;
      refresh(await run(() => api('PUT', `/api/stock/bdc/${id}/infos`, patch), 'Infos enregistrées'));
    });
  }
  async function upload(type, file) {
    const fd = new FormData(); fd.append('type', type); fd.append('file', file);
    toast(`Envoi de ${file.name}…`);
    refresh(await run(() => api('POST', `/api/stock/bdc/${current.bdc.id}/documents`, fd, true), 'Document déposé'));
  }
  function aide(code) {
    const id = current.bdc.id;
    if (code === 'comparatif_prix') { const t = $('svPrix'); t.scrollIntoView({ behavior: 'smooth' }); t.classList.add('sv-flash'); setTimeout(() => t.classList.remove('sv-flash'), 1500); }
    else if (code === 'receptionner') { if (window.openReceptionModal) window.openReceptionModal(id); }
    else if (code === 'commande_distributeur') { location.hash = ''; showSub('distributeurs'); document.querySelector('#tab-bdc .subtab-btn[data-subtab="distributeurs"]').click(); }
    else if (code === 'valider') { $('suiviDetail').querySelector('[data-act=valider]').click(); }
    else if (code === 'archiver') { $('suiviDetail').querySelector('[data-act=archiver]').click(); }
  }

  // Après une réception saisie via la modale existante, la page se rafraîchit.
  document.addEventListener('bdc:reception', () => { if (current) openDetail(current.bdc.id); });

  window.StockSuivi = { loadList, openDetail, route };
  document.addEventListener('DOMContentLoaded', () => {
    const s = $('suiviSearch'), a = $('suiviArchived'), r = $('suiviReload');
    if (s) s.addEventListener('input', renderList);
    if (a) a.addEventListener('change', loadList);
    if (r) r.addEventListener('click', loadList);
    // Onglet « Commandes » ouvert avec le sous-onglet Suivi (défaut) → charger la liste.
    const tabBtn = document.querySelector('nav.tabs button[data-tab="bdc"]');
    if (tabBtn) tabBtn.addEventListener('click', () => { const sec = $('subtab-suivi'); if (sec && !sec.hidden && !listCache.length) loadList(); });
  });
})();
