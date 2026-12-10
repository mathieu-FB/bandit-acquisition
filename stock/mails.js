// ============================================================
// Mails du suivi de commande (SendGrid) : modèles pré-remplis, pièces jointes
// (documents du dossier), relances sur points bloquants, digest quotidien.
// Les mails d'expédition (devis, n° de réception) sont rattachés à la commande
// porteuse quand la commande fait partie d'une expédition groupée.
// ============================================================
'use strict';
const fs = require('fs');
const path = require('path');
const sgMail = require('@sendgrid/mail');
const stockDb = require('./db');

let db, st, docsDir;
let suiviMod = null;
const suivi = () => suiviMod || (suiviMod = require('./suivi')); // dépendance circulaire → chargement différé
let transport = async (msg) => { sgMail.setApiKey(process.env.SENDGRID_API_KEY); return sgMail.send(msg); };

const now = () => Date.now();
const P = (k) => (stockDb.getParametreGlobal(k) || '').trim();
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const dateFr = (d) => d ? new Date(/^\d{4}-\d{2}-\d{2}$/.test(d) ? d + 'T12:00:00' : d).toLocaleDateString('fr-FR', { day: 'numeric', month: 'long', year: 'numeric' }) : '';
const dateEn = (d) => d ? new Date(/^\d{4}-\d{2}-\d{2}$/.test(d) ? d + 'T12:00:00' : d).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric' }) : '';
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const uniqEmails = (arr) => [...new Set(arr.flat().map(e => String(e || '').trim().toLowerCase()).filter(e => EMAIL_RE.test(e)))];

function init({ db: d, docsDir: dir }) {
  db = d; docsDir = dir;
  db.exec(`CREATE TABLE IF NOT EXISTS stock_bdc_mails (
    id INTEGER PRIMARY KEY AUTOINCREMENT, bdc_id INTEGER NOT NULL, via_bdc_id INTEGER, template TEXT NOT NULL,
    destinataires TEXT NOT NULL, cc TEXT, sujet TEXT NOT NULL, corps TEXT NOT NULL, doc_ids TEXT, message_id TEXT, sent_at INTEGER NOT NULL)`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_stock_bdc_mails_bdc ON stock_bdc_mails(bdc_id, sent_at)`);
  st = {
    ins: db.prepare(`INSERT INTO stock_bdc_mails (bdc_id, via_bdc_id, template, destinataires, cc, sujet, corps, doc_ids, message_id, sent_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
    list: db.prepare(`SELECT * FROM stock_bdc_mails WHERE bdc_id IN (?, ?) ORDER BY sent_at DESC`),
    doc: db.prepare(`SELECT id, bdc_id, type, nom, mime, chemin FROM stock_bdc_documents WHERE id = ? AND bdc_id IN (?, ?)`),
  };
}

// ---------- Configuration ----------
function config() {
  const copie = P('mail_copie') || process.env.REPORT_EMAIL_TO || '';
  return {
    configured: !!(process.env.SENDGRID_API_KEY && process.env.REPORT_EMAIL_FROM),
    from: process.env.REPORT_EMAIL_FROM || null,
    reply_to: P('mail_reply_to') || process.env.REPORT_EMAIL_TO || null,
    copie: copie || null,
    missing: [!process.env.SENDGRID_API_KEY && 'SENDGRID_API_KEY', !process.env.REPORT_EMAIL_FROM && 'REPORT_EMAIL_FROM'].filter(Boolean),
  };
}
function status() { return { ...config(), templates: Object.entries(TEMPLATES).map(([code, t]) => ({ code, label: t.label, lang: t.lang })), signature: signature() }; }
function signature() { return P('mail_signature') || `${P('societe_nom') || 'French Bandit'}`; }

// ---------- Contexte d'un mail ----------
// Vue « expédition » : depuis une suiveuse, les références et fournisseurs sont ceux du groupe entier.
function shipmentOf(s) {
  const L = s.transport.role === 'suiveuse' ? suivi().getSuivi(s.transport.leader.id, { journalLimit: 1 }) : s;
  const refs = [L.bdc.reference || L.bdc.numero, ...L.transport.suiveuses.map(f => f.reference)];
  const fournisseurs = [...new Set([L.bdc.fournisseur_nom, ...L.transport.suiveuses.map(f => f.fournisseur_nom)].filter(Boolean))];
  return { L, refs, fournisseurs };
}
function ctxOf(s) {
  const { L, refs, fournisseurs } = shipmentOf(s);
  const contacts = (role) => s.contacts.filter(c => c.role === role);
  const prenom = (c) => (c && c.nom ? ' ' + c.nom.split(/\s+/)[0] : '');
  // Quantité de l'expédition entière (porteuse + suiveuses), nette des annulations fournisseur.
  const qte = [L.bdc.id, ...L.transport.suiveuses.map(f => f.id)].flatMap(bid => stockDb.getBdcLignes(bid)).reduce((a, l) => a + Math.max(0, (l.qte_commandee || 0) - (l.qte_annulee_fournisseur || 0)), 0);
  return {
    s, L, refs, refStr: refs.join(' + '), fournisseurs, fourStr: fournisseurs.join(', '), contacts, prenom, qte,
    eta: L.dates.eta, etd: L.dates.etd, mode: L.bdc.mode_transport, navire: L.bdc.transport_infos,
    ville: P('adresse_livraison_ville'), entrepot: P('adresse_livraison_nom'), numRec: L.bdc.numero_reception_vs,
    distribNom: s.bdc.distributeur_nom || P('distributeur_nom') || 'ELVETIS', distribNum: s.bdc.distributeur_numero,
    transitaireNom: (contacts('transitaire')[0] || {}).nom || '',
  };
}
const isDistrib = (s) => (s.bdc.type_commande || 'stock') === 'distributeur';
const emailsOf = (c, role) => c.contacts(role).map(x => x.email);

// ---------- Modèles ----------
const TEMPLATES = {
  demande_devis_transitaire: {
    label: 'Demande de devis au transitaire', lang: 'fr', shipment: true, tache: 'envoye_transitaire', attach: ['modele_pl_invoice', 'packing_list'],
    phases: ['production_en_cours', 'production', 'devis_transit'], aide: 'mail_transitaire',
    to: (c) => emailsOf(c, 'transitaire').length ? emailsOf(c, 'transitaire') : [P('transitaire_email')], cc: () => [],
    manque_to: 'Aucun contact transitaire : ajoute-le dans l\'onglet Contacts (ou renseigne « Transitaire par défaut » dans Paramètres).',
    subject: (c) => `Demande de devis transport — ${c.refStr} · ${c.fourStr}`,
    body: (c) => `Bonjour${c.prenom(c.contacts('transitaire')[0])},

Nous préparons une nouvelle expédition depuis ${c.fourStr} vers notre entrepôt${c.ville ? ` de ${c.ville}` : ''} (${c.refStr}, ${c.qte} pièces).
Vous trouverez en pièce jointe le packing list et l'invoice correspondants.
${c.mode ? `Mode de transport souhaité : ${c.mode === 'mer' ? 'maritime' : 'aérien'}.` : 'Merci de nous proposer les options maritime et aérienne.'}

Pouvez-vous nous adresser votre meilleure offre (pré-acheminement, fret, dédouanement, livraison) ainsi qu'un délai estimatif de livraison ?

Merci d'avance,`,
  },
  relance_devis_transitaire: {
    label: 'Relance devis transitaire', lang: 'fr', shipment: true, attach: [], bloquant: 'devis_transitaire', relance_de: 'demande_devis_transitaire',
    to: (c) => emailsOf(c, 'transitaire').length ? emailsOf(c, 'transitaire') : [P('transitaire_email')], cc: () => [],
    manque_to: 'Aucun contact transitaire : ajoute-le dans l\'onglet Contacts.',
    subject: (c) => `Relance — demande de devis transport ${c.refStr}`,
    body: (c, dernier) => `Bonjour${c.prenom(c.contacts('transitaire')[0])},

Nous revenons vers vous au sujet de notre demande de devis${dernier ? ` du ${dateFr(dernier)}` : (c.L.dates.demande_devis ? ` du ${dateFr(c.L.dates.demande_devis)}` : '')} pour l'expédition ${c.refStr} (${c.fourStr}).
Pourriez-vous nous indiquer quand nous pourrons recevoir votre offre ? La marchandise est prête à partir.

Merci d'avance,`,
  },
  numero_reception_vs: {
    label: 'Demande de n° de réception à l\'entrepôt (VS)', lang: 'fr', shipment: true, attach: ['packing_list', 'modele_pl_invoice'],
    phases: ['devis_transit', 'transit'], aide: 'mail_arnaud', applies: (s) => !isDistrib(s),
    to: (c) => [P('entrepot_vs_email'), ...emailsOf(c, 'entrepot')], cc: (c) => emailsOf(c, 'transitaire'),
    manque_to: 'Aucun destinataire entrepôt : renseigne « Email entrepôt VS » dans Paramètres ou un contact de rôle Entrepôt.',
    subject: (c) => `Réception à prévoir — ${c.refStr} · ${c.fourStr}${c.eta ? ` · arrivée estimée ${dateFr(c.eta)}` : ''}`,
    body: (c) => `Bonjour${c.prenom(c.contacts('entrepot')[0]) || (P('entrepot_vs_contact') ? ' ' + P('entrepot_vs_contact') : '')},

Une réception est à prévoir à l'entrepôt : commande${c.refs.length > 1 ? 's' : ''} ${c.refStr} (${c.fourStr}), ${c.qte} pièces.
${c.eta ? `Arrivée estimée le ${dateFr(c.eta)}${c.mode ? ` (${c.mode === 'mer' ? 'maritime' : 'aérien'}${c.navire ? ', ' + c.navire : ''})` : ''}.` : 'La date d\'arrivée vous sera confirmée dès que le transitaire nous l\'aura communiquée.'}
${c.transitaireNom ? `Notre transitaire (${c.transitaireNom}, en copie) prendra contact avec vous pour la livraison.` : 'Notre transitaire prendra contact avec vous pour la livraison.'}

Pouvez-vous nous communiquer le numéro de réception à transmettre au transitaire ? Le packing list est en pièce jointe.

Merci d'avance,`,
  },
  carton_marks_fournisseur: {
    label: 'Carton marks au fournisseur', lang: 'en', attach: ['carton_marks'], phases: ['production_en_cours', 'production', 'devis_transit'], aide: 'carton_marks',
    to: (c) => [...emailsOf(c, 'fournisseur'), (c.s.fournisseur || {}).email], cc: () => [],
    manque_to: 'Aucun email fournisseur : renseigne-le dans la fiche fournisseur (Paramètres) ou dans Contacts.',
    subject: (c) => `Carton marks — PO ${c.s.bdc.reference || c.s.bdc.numero}`,
    body: (c) => `Hello${c.prenom(c.contacts('fournisseur')[0])},

Please find attached the carton marks for PO ${c.s.bdc.reference || c.s.bdc.numero}.
Kindly apply them on every carton and send us a photo of a marked carton before the goods are collected by our forwarder.

Thank you,`,
  },
  relance_photo_carton_marks: {
    label: 'Relance photo des carton marks', lang: 'en', attach: [], bloquant: 'photo_carton_marks', relance_de: 'carton_marks_fournisseur',
    to: (c) => [...emailsOf(c, 'fournisseur'), (c.s.fournisseur || {}).email], cc: () => [],
    manque_to: 'Aucun email fournisseur : renseigne-le dans la fiche fournisseur ou dans Contacts.',
    subject: (c) => `Reminder — photo of marked cartons, PO ${c.s.bdc.reference || c.s.bdc.numero}`,
    body: (c) => `Hello${c.prenom(c.contacts('fournisseur')[0])},

Could you please send us a photo of the marked cartons for PO ${c.s.bdc.reference || c.s.bdc.numero}?
We need it to release the shipment to our forwarder.

Thank you,`,
  },
  avis_livraison_distributeur: {
    label: 'Avis de livraison au distributeur', lang: 'fr', attach: ['packing_list'], phases: ['transit', 'reception'], applies: (s) => isDistrib(s),
    to: (c) => [P('distributeur_email'), ...emailsOf(c, 'entrepot')], cc: () => [],
    manque_to: 'Aucun email distributeur : renseigne « Email distributeur » dans Paramètres.',
    subject: (c) => `Livraison à prévoir — ${c.distribNum ? `votre commande ${c.distribNum} · ` : ''}${c.s.bdc.reference || c.s.bdc.numero}`,
    body: (c) => `Bonjour,

${c.distribNum ? `Votre commande ${c.distribNum} (notre référence ${c.s.bdc.reference || c.s.bdc.numero})` : `La commande ${c.s.bdc.reference || c.s.bdc.numero}`} est en cours d'acheminement${c.eta ? `, livraison estimée le ${dateFr(c.eta)}` : ''}.
Le packing list est en pièce jointe (${c.qte} pièces).

Merci de nous confirmer la bonne réception et les quantités à l'arrivée.

Bien cordialement,`,
  },
  libre: {
    label: 'Mail libre', lang: 'fr', attach: [], to: () => [], cc: () => [],
    subject: (c) => `${c.s.bdc.reference || c.s.bdc.numero} — `, body: () => `Bonjour,\n\n\n\nBien cordialement,`,
  },
};

// ---------- Aperçu ----------
function preview(id, code) {
  const tpl = TEMPLATES[code];
  if (!tpl) throw new Error(`modèle de mail inconnu: ${code}`);
  const s = suivi().getSuivi(id, { journalLimit: 1 });
  const c = ctxOf(s);
  const leaderId = s.transport.leader ? s.transport.leader.id : null;
  const mails = st.list.all(id, leaderId || id);
  const dernierMeme = mails.find(m => m.template === code);
  const dernierOrigine = tpl.relance_de ? mails.find(m => m.template === tpl.relance_de) : null;
  const dernier = dernierOrigine ? dernierOrigine.sent_at : null;
  const to = uniqEmails(tpl.to(c));
  const cc = uniqEmails(tpl.cc(c)).filter(e => !to.includes(e));
  const warnings = [];
  const cfg = config();
  if (!cfg.configured) warnings.push(`Envoi impossible : SendGrid non configuré (${cfg.missing.join(', ')}).`);
  if (!to.length && tpl.manque_to) warnings.push(tpl.manque_to);
  if (tpl.applies && !tpl.applies(s)) warnings.push('Ce modèle ne correspond pas au type de cette commande.');
  const attachments = s.documents.map(d => ({ doc_id: d.id, nom: d.nom, type: d.type, type_label: d.type_label || d.type, selected: tpl.attach.includes(d.type), shared: !!d.shared }));
  for (const t of tpl.attach) if (!s.documents.some(d => d.type === t)) warnings.push(t === 'modele_pl_invoice' ? 'Le modèle packing list + invoice n\'est pas encore généré (bouton « Générer » sur la tâche).' : `Document « ${(s.doc_types.find(x => x.type === t) || {}).label || t} » absent du dossier : il ne sera pas joint.`);
  if (dernierMeme) warnings.push(`Un mail de ce type a déjà été envoyé le ${dateFr(dernierMeme.sent_at)} à ${JSON.parse(dernierMeme.destinataires).join(', ')}.`);
  return {
    template: code, label: tpl.label, lang: tpl.lang, to, cc, subject: tpl.subject(c, dernier), body: tpl.body(c, dernier), signature: signature(),
    attachments, warnings, configured: cfg.configured, from: cfg.from, reply_to: cfg.reply_to, copie: cfg.copie,
    tache: tpl.tache || null, dernier_envoi: dernierMeme ? dernierMeme.sent_at : null,
  };
}

// ---------- Envoi ----------
function htmlOf(body, sig) {
  const paras = String(body).split(/\n{2,}/).map(p => `<p style="margin:0 0 14px">${esc(p).replace(/\n/g, '<br>')}</p>`).join('');
  return `<div style="font-family:Lato,Arial,Helvetica,sans-serif;color:#1C1C1C;font-size:15px;line-height:1.55;max-width:640px">
<div style="height:4px;background:#FADB7F;margin:0 0 18px"></div>
${paras}
<p style="margin:18px 0 0;white-space:pre-line">${esc(sig)}</p>
</div>`;
}
async function send(id, { template, to, cc, subject, body, doc_ids }) {
  const tpl = TEMPLATES[template];
  if (!tpl) throw new Error(`modèle de mail inconnu: ${template}`);
  const cfg = config();
  if (!cfg.configured) throw new Error(`SendGrid non configuré (${cfg.missing.join(', ')})`);
  const toL = uniqEmails([].concat(to || []).flatMap(x => String(x).split(/[,;\s]+/)));
  const ccL = uniqEmails([].concat(cc || []).flatMap(x => String(x).split(/[,;\s]+/))).filter(e => !toL.includes(e));
  if (!toL.length) throw new Error('aucun destinataire valide');
  if (!subject || !String(subject).trim()) throw new Error('sujet vide');
  if (!body || !String(body).trim()) throw new Error('corps du mail vide');
  const s = suivi().getSuivi(id, { journalLimit: 1 });
  const leaderId = s.transport.leader ? s.transport.leader.id : null;
  const attachments = [];
  for (const docId of (doc_ids || []).map(Number).filter(Boolean)) {
    const d = st.doc.get(docId, id, leaderId || id);
    if (!d) throw new Error(`document #${docId} introuvable sur cette commande`);
    const abs = path.join(docsDir, d.chemin);
    if (!fs.existsSync(abs)) throw new Error(`fichier manquant pour le document #${docId}`);
    attachments.push({ content: fs.readFileSync(abs).toString('base64'), filename: d.nom, type: d.mime || 'application/octet-stream', disposition: 'attachment' });
  }
  const sig = signature();
  const msg = { to: toL, from: cfg.from, subject: String(subject).trim(), text: `${body}\n\n${sig}`, html: htmlOf(body, sig) };
  if (ccL.length) msg.cc = ccL;
  if (cfg.reply_to) msg.replyTo = cfg.reply_to;
  if (cfg.copie && EMAIL_RE.test(cfg.copie) && !toL.includes(cfg.copie.toLowerCase()) && !ccL.includes(cfg.copie.toLowerCase())) msg.bcc = cfg.copie;
  if (attachments.length) msg.attachments = attachments;
  const res = await transport(msg);
  const messageId = (Array.isArray(res) && res[0] && res[0].headers && (res[0].headers['x-message-id'] || res[0].headers['X-Message-Id'])) || null;
  const target = tpl.shipment && leaderId ? leaderId : id;
  const r = st.ins.run(target, target !== id ? id : null, template, JSON.stringify(toL), ccL.length ? JSON.stringify(ccL) : null, msg.subject, String(body), JSON.stringify(attachments.length ? (doc_ids || []).map(Number) : []), messageId, now());
  const resume = `Mail envoyé : ${tpl.label} → ${toL.join(', ')}${attachments.length ? ` (${attachments.length} PJ)` : ''}`;
  suivi().journalExt(target, 'mail', resume + (target !== id ? ` (via ${s.bdc.reference || s.bdc.numero})` : ''), { mail_id: r.lastInsertRowid, template, to: toL, cc: ccL });
  if (target !== id) suivi().journalExt(id, 'mail', resume + ` — rattaché à la commande porteuse ${s.transport.leader.reference}`, { mail_id: r.lastInsertRowid, template });
  if (tpl.tache) {
    const t = s.phases.flatMap(p => p.taches).find(x => x.code === tpl.tache);
    if (t && t.statut === 'todo') suivi().setTache(id, tpl.tache, 'done', `mail envoyé à ${toL.join(', ')}`);
  }
  return { mail: { id: r.lastInsertRowid, template, to: toL, cc: ccL, subject: msg.subject, attachments: attachments.length, message_id: messageId, sent_at: now() }, suivi: suivi().getSuivi(id) };
}

// ---------- Décoration du dossier (appelée par getSuivi) ----------
function decorate(s) {
  if (!st) return s;
  const leaderId = s.transport.leader ? s.transport.leader.id : null;
  s.mails = st.list.all(s.bdc.id, leaderId || s.bdc.id).map(m => ({ id: m.id, template: m.template, label: (TEMPLATES[m.template] || {}).label || m.template, to: JSON.parse(m.destinataires), cc: m.cc ? JSON.parse(m.cc) : [], sujet: m.sujet, nb_pj: m.doc_ids ? JSON.parse(m.doc_ids).length : 0, sent_at: m.sent_at, shared: m.bdc_id !== s.bdc.id, via: m.via_bdc_id }));
  s.mails_disponibles = Object.entries(TEMPLATES)
    .filter(([, t]) => !t.bloquant && (!t.applies || t.applies(s)) && (!t.phases || t.phases.includes(s.phase)))
    .map(([code, t]) => ({ code, label: t.label, lang: t.lang, aide: t.aide || null }));
  for (const b of s.bloquants) {
    const e = Object.entries(TEMPLATES).find(([, t]) => t.bloquant === b.code);
    if (e) { b.relance = e[0]; b.relance_label = e[1].label; const last = s.mails.find(m => m.template === e[0]); if (last) b.relance_envoyee = last.sent_at; }
  }
  return s;
}

// ---------- Digest quotidien des points bloquants ----------
async function digest({ dryRun = false, publicUrl = '' } = {}) {
  const block = suivi().cockpitBlock();
  const rows = block.commandes.filter(r => r.bloquants && r.bloquants.length);
  const to = P('alerte_email_destinataire') || process.env.REPORT_EMAIL_TO || null;
  if (!rows.length) return { sent: false, reason: 'Aucun point bloquant sur les commandes en cours', count: 0, dryRun };
  const nCrit = rows.reduce((a, r) => a + r.bloquants.filter(b => b.level === 'crit').length, 0);
  const nTot = rows.reduce((a, r) => a + r.bloquants.length, 0);
  const subject = `[Bandit Commandes] ${nTot} point${nTot > 1 ? 's' : ''} bloquant${nTot > 1 ? 's' : ''}${nCrit ? ` (${nCrit} critique${nCrit > 1 ? 's' : ''})` : ''} — ${new Date().toLocaleDateString('fr-FR')}`;
  const link = (r) => `${publicUrl || ''}/stock.html#bdc/${r.id}`;
  const html = `<div style="font-family:Lato,Arial,Helvetica,sans-serif;color:#1C1C1C;font-size:14px;line-height:1.5;max-width:720px">
<div style="height:4px;background:#FADB7F;margin:0 0 18px"></div>
<h2 style="font:800 18px Poppins,Arial Black,Arial,sans-serif;margin:0 0 14px;text-transform:uppercase">Commandes fournisseurs — points bloquants</h2>
<table style="border-collapse:collapse;width:100%">
${rows.map(r => `<tr><td style="padding:10px 8px;border-top:1px solid #E6E6E6;vertical-align:top;white-space:nowrap"><a href="${esc(link(r))}" style="color:#1C1C1C;font-weight:700">${esc(r.reference || r.numero)}</a><br><span style="color:#666;font-size:12px">${esc(r.fournisseur_nom || '?')} · ${esc(r.phase_label)}</span></td>
<td style="padding:10px 8px;border-top:1px solid #E6E6E6;vertical-align:top">${r.bloquants.map(b => `<div style="margin:0 0 4px"><span style="display:inline-block;padding:1px 6px;font-size:11px;font-weight:700;background:${b.level === 'crit' ? '#F6C7C7' : '#FADB7F'}">${b.level === 'crit' ? 'CRITIQUE' : 'ATTENTION'}</span> ${esc(b.message)}</div>`).join('')}${r.prochaine_action ? `<div style="color:#666;font-size:12px;margin-top:4px">Prochaine action : ${esc(r.prochaine_action)}</div>` : ''}</td></tr>`).join('')}
</table>
<p style="margin:18px 0 0;color:#666;font-size:12px">Envoyé chaque matin tant qu'il reste des points bloquants · <a href="${esc((publicUrl || '') + '/stock.html#suivi')}" style="color:#1C1C1C">Ouvrir le suivi des commandes</a></p>
</div>`;
  if (dryRun) return { dryRun: true, subject, html, count: nTot, to, commandes: rows.map(r => ({ id: r.id, reference: r.reference || r.numero, bloquants: r.bloquants })) };
  const cfg = config();
  if (!cfg.configured) return { sent: false, reason: `SendGrid non configuré (${cfg.missing.join(', ')})`, count: nTot };
  if (!to) return { sent: false, reason: 'Aucun destinataire (alerte_email_destinataire / REPORT_EMAIL_TO)', count: nTot };
  await transport({ to, from: cfg.from, subject, html, text: rows.map(r => `${r.reference || r.numero} (${r.fournisseur_nom || '?'}) : ${r.bloquants.map(b => b.message).join(' ; ')}`).join('\n') });
  return { sent: true, to, subject, count: nTot };
}

module.exports = { init, TEMPLATES, status, config, preview, send, decorate, digest, _setTransport: (fn) => { transport = fn; } };
