// ============================================================
// GOOGLE DRIVE — synchronisation des dossiers de commande fournisseur.
//
// Arborescence : RACINE / NOM FOURNISSEUR / COMMANDES / AAAA-MM-DD - REF
// Connexion OAuth (compte de l'utilisateur, app Workspace « interne ») :
// le refresh token est stocké dans la base (table google_oauth).
// Appels Drive v3 en fetch direct (pas de SDK). Tolérant aux pannes : un
// échec laisse le fichier sur le serveur avec drive_error ; syncPending()
// retente périodiquement.
//
// Ce module ne connaît pas suivi.js : il reçoit ses accès via configure().
// ============================================================

const crypto = require('crypto');
const fs = require('fs');

const SCOPES = 'https://www.googleapis.com/auth/drive openid email';
const FOLDER_MIME = 'application/vnd.google-apps.folder';
const TOKEN_URL = 'https://oauth2.googleapis.com/token';
const DRIVE = 'https://www.googleapis.com/drive/v3';
const UPLOAD = 'https://www.googleapis.com/upload/drive/v3';
const ALL_DRIVES = 'supportsAllDrives=true';

let db = null, st = null, deps = null, cfg = {};
let access = { token: null, exp: 0 };
let lastError = null;
const inflight = new Map();
// File unique : une seule opération Drive à la fois (sinon deux commandes du
// même fournisseur créent chacune le dossier fournisseur en parallèle).
let queue = Promise.resolve();
function queued(fn) { const p = queue.then(fn, fn); queue = p.catch(() => {}); return p; }

function init({ db: database, publicUrl, authSecret, clientId, clientSecret, rootFolderId, fetchImpl }) {
  db = database;
  cfg = { publicUrl: (publicUrl || '').replace(/\/$/, ''), authSecret, clientId, clientSecret, rootFolderId, fetch: fetchImpl || globalThis.fetch };
  db.exec(`CREATE TABLE IF NOT EXISTS google_oauth (id INTEGER PRIMARY KEY CHECK (id = 1), refresh_token TEXT NOT NULL, email TEXT, updated_at INTEGER NOT NULL)`);
  st = {
    get: db.prepare(`SELECT refresh_token, email, updated_at FROM google_oauth WHERE id = 1`),
    set: db.prepare(`INSERT INTO google_oauth (id, refresh_token, email, updated_at) VALUES (1, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET refresh_token = excluded.refresh_token, email = excluded.email, updated_at = excluded.updated_at`),
    del: db.prepare(`DELETE FROM google_oauth WHERE id = 1`),
  };
  access = { token: null, exp: 0 };
}
// Accès aux données de commande (fournis par suivi.js) :
// getBdcContext(id) → { bdc, fournisseur, documents:[{id,type,nom,mime,abspath,drive_file_id,drive_error}] }
// setBdcDrive(id, {folder_id, url}) ; setDocDrive(docId, {file_id, url, error}) ; listPendingBdcIds() → [id]
function configure(d) { deps = d; }

const isConfigured = () => !!(cfg.clientId && cfg.clientSecret && cfg.rootFolderId && cfg.publicUrl);
const isConnected = () => isConfigured() && !!st.get.get();
const redirectUri = () => `${cfg.publicUrl}/api/drive/callback`;
const folderUrl = (id) => `https://drive.google.com/drive/folders/${id}`;

function status() {
  const row = st ? st.get.get() : null;
  return {
    configured: isConfigured(), connected: !!row, email: row ? row.email : null, connected_at: row ? row.updated_at : null,
    root_folder_id: cfg.rootFolderId || null, root_folder_url: cfg.rootFolderId ? folderUrl(cfg.rootFolderId) : null,
    redirect_uri: cfg.publicUrl ? redirectUri() : null, last_error: lastError,
    missing: ['clientId', 'clientSecret', 'rootFolderId', 'publicUrl'].filter(k => !cfg[k]).map(k => ({ clientId: 'GOOGLE_CLIENT_ID', clientSecret: 'GOOGLE_CLIENT_SECRET', rootFolderId: 'DRIVE_ROOT_FOLDER_ID', publicUrl: 'PUBLIC_URL' }[k])),
  };
}

// ---------- OAuth ----------
function signState() {
  const body = Buffer.from(String(Date.now())).toString('base64url');
  return `${body}.${crypto.createHmac('sha256', cfg.authSecret).update(body).digest('base64url')}`;
}
function verifyState(state) {
  const [body, sig] = String(state || '').split('.');
  if (!body || !sig) return false;
  const expected = crypto.createHmac('sha256', cfg.authSecret).update(body).digest('base64url');
  if (sig.length !== expected.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected))) return false;
  const ts = parseInt(Buffer.from(body, 'base64url').toString(), 10);
  return Number.isFinite(ts) && Date.now() - ts < 10 * 60 * 1000;
}
function authUrl() {
  const p = new URLSearchParams({ client_id: cfg.clientId, redirect_uri: redirectUri(), response_type: 'code', scope: SCOPES, access_type: 'offline', prompt: 'consent', include_granted_scopes: 'true', state: signState() });
  return `https://accounts.google.com/o/oauth2/v2/auth?${p}`;
}
async function tokenRequest(params) {
  const r = await cfg.fetch(TOKEN_URL, { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ client_id: cfg.clientId, client_secret: cfg.clientSecret, ...params }) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(`Google token ${r.status}: ${j.error_description || j.error || 'erreur'}`);
  return j;
}
async function handleCallback({ code, state }) {
  if (!verifyState(state)) throw new Error('state invalide ou expiré — relance la connexion');
  const t = await tokenRequest({ code, grant_type: 'authorization_code', redirect_uri: redirectUri() });
  if (!t.refresh_token) throw new Error('Google n\'a pas renvoyé de refresh token (révoque l\'accès dans ton compte Google puis réessaie)');
  let email = null;
  try {
    const u = await cfg.fetch('https://www.googleapis.com/oauth2/v3/userinfo', { headers: { Authorization: `Bearer ${t.access_token}` } });
    if (u.ok) email = (await u.json()).email || null;
  } catch { /* email facultatif */ }
  st.set.run(t.refresh_token, email, Date.now());
  access = { token: t.access_token, exp: Date.now() + (t.expires_in || 3600) * 1000 - 60000 };
  lastError = null;
  console.log(`[Drive] connecté${email ? ' en tant que ' + email : ''}`);
  return { email };
}
function disconnect() { st.del.run(); access = { token: null, exp: 0 }; }

async function accessToken() {
  if (access.token && Date.now() < access.exp) return access.token;
  const row = st.get.get();
  if (!row) throw new Error('Google Drive non connecté');
  const t = await tokenRequest({ refresh_token: row.refresh_token, grant_type: 'refresh_token' });
  access = { token: t.access_token, exp: Date.now() + (t.expires_in || 3600) * 1000 - 60000 };
  return access.token;
}

// ---------- Drive v3 ----------
async function api(method, url, { json, body, headers } = {}) {
  const token = await accessToken();
  const r = await cfg.fetch(url, { method, headers: { Authorization: `Bearer ${token}`, ...(json ? { 'Content-Type': 'application/json' } : {}), ...(headers || {}) }, body: json ? JSON.stringify(json) : body });
  const text = await r.text();
  let j; try { j = text ? JSON.parse(text) : {}; } catch { j = { raw: text.slice(0, 200) }; }
  if (!r.ok) throw new Error(`Drive ${r.status} ${method} ${url.replace(/\?.*$/, '')}: ${(j.error && j.error.message) || j.raw || 'erreur'}`);
  return j;
}
const q = (s) => String(s).replace(/\\/g, '\\\\').replace(/'/g, "\\'");

async function findChild(parentId, name, mimeType) {
  const query = `'${q(parentId)}' in parents and name = '${q(name)}' and trashed = false${mimeType ? ` and mimeType = '${mimeType}'` : ''}`;
  const j = await api('GET', `${DRIVE}/files?q=${encodeURIComponent(query)}&fields=files(id,name,mimeType,webViewLink,createdTime)&pageSize=10&orderBy=createdTime&${ALL_DRIVES}&includeItemsFromAllDrives=true`);
  return (j.files || [])[0] || null; // le plus ancien si plusieurs homonymes
}
async function listChildren(parentId, mimeType) {
  const query = `'${q(parentId)}' in parents and trashed = false${mimeType ? ` and mimeType = '${mimeType}'` : ''}`;
  const out = []; let pageToken = null;
  do {
    const j = await api('GET', `${DRIVE}/files?q=${encodeURIComponent(query)}&fields=nextPageToken,files(id,name,mimeType,createdTime)&pageSize=1000&orderBy=createdTime&${ALL_DRIVES}&includeItemsFromAllDrives=true${pageToken ? `&pageToken=${pageToken}` : ''}`);
    out.push(...(j.files || [])); pageToken = j.nextPageToken || null;
  } while (pageToken);
  return out;
}
async function createFolder(parentId, name) {
  return api('POST', `${DRIVE}/files?${ALL_DRIVES}&fields=id,name,webViewLink`, { json: { name, mimeType: FOLDER_MIME, parents: [parentId] } });
}
async function moveFile(fileId, fromParent, toParent) {
  return api('PATCH', `${DRIVE}/files/${encodeURIComponent(fileId)}?addParents=${encodeURIComponent(toParent)}&removeParents=${encodeURIComponent(fromParent)}&${ALL_DRIVES}&fields=id,parents`, { json: {} });
}
// Cache parent/nom → id : les dossiers qu'on vient de créer n'apparaissent pas
// toujours immédiatement dans files.list (indexation Drive), ce qui créait des doublons.
const folderCache = new Map();
async function ensureFolderPath(rootId, names) {
  let parent = rootId;
  for (const name of names) {
    const key = `${parent}/${name}`;
    let id = folderCache.get(key);
    if (!id) {
      const found = await findChild(parent, name, FOLDER_MIME);
      id = found ? found.id : (await createFolder(parent, name)).id;
      folderCache.set(key, id);
    }
    parent = id;
  }
  return parent;
}

// Fusion des dossiers homonymes (créés en doublon) : on garde le plus ancien,
// on y déplace le contenu des autres (récursif pour les sous-dossiers de même
// nom), puis on met les doublons vidés à la corbeille. Les ids des dossiers
// de commande ne changent pas lors d'un déplacement.
async function mergeDuplicateFolders(parentId, depth = 0, report = { merged: 0, moved: 0, trashed: 0, details: [] }) {
  if (depth > 3) return report;
  const folders = await listChildren(parentId, FOLDER_MIME);
  const byName = new Map();
  for (const f of folders) { const k = f.name.trim(); if (!byName.has(k)) byName.set(k, []); byName.get(k).push(f); }
  for (const [name, group] of byName) {
    group.sort((a, b) => String(a.createdTime).localeCompare(String(b.createdTime)));
    const keep = group[0];
    for (const dup of group.slice(1)) {
      const children = await listChildren(dup.id);
      for (const c of children) {
        if (c.mimeType === FOLDER_MIME) {
          const existing = await findChild(keep.id, c.name, FOLDER_MIME);
          if (existing && existing.id !== c.id) { await mergeInto(c.id, existing.id, report); continue; }
        }
        await moveFile(c.id, dup.id, keep.id); report.moved++;
      }
      await trashFile(dup.id); report.trashed++; report.merged++;
      report.details.push(`${name} : doublon ${dup.id} fusionné dans ${keep.id}`);
    }
    folderCache.set(`${parentId}/${name}`, keep.id);
    await mergeDuplicateFolders(keep.id, depth + 1, report);
  }
  return report;
}
async function mergeInto(fromFolderId, toFolderId, report) {
  for (const c of await listChildren(fromFolderId)) {
    if (c.mimeType === FOLDER_MIME) {
      const existing = await findChild(toFolderId, c.name, FOLDER_MIME);
      if (existing && existing.id !== c.id) { await mergeInto(c.id, existing.id, report); continue; }
    }
    await moveFile(c.id, fromFolderId, toFolderId); report.moved++;
  }
  await trashFile(fromFolderId); report.trashed++;
}
async function dedupe() {
  if (!isConnected()) throw new Error('Google Drive non connecté');
  return queued(() => mergeDuplicateFolders(cfg.rootFolderId));
}
async function uploadFile(folderId, { name, mime, buffer }) {
  const boundary = `bandit${crypto.randomBytes(8).toString('hex')}`;
  const meta = Buffer.from(JSON.stringify({ name, parents: [folderId] }));
  const body = Buffer.concat([
    Buffer.from(`--${boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n`), meta,
    Buffer.from(`\r\n--${boundary}\r\nContent-Type: ${mime || 'application/octet-stream'}\r\n\r\n`), buffer,
    Buffer.from(`\r\n--${boundary}--`),
  ]);
  return api('POST', `${UPLOAD}/files?uploadType=multipart&${ALL_DRIVES}&fields=id,name,webViewLink`, { body, headers: { 'Content-Type': `multipart/related; boundary=${boundary}`, 'Content-Length': String(body.length) } });
}
async function trashFile(fileId) {
  return api('PATCH', `${DRIVE}/files/${encodeURIComponent(fileId)}?${ALL_DRIVES}`, { json: { trashed: true } });
}

// ---------- Synchronisation d'une commande ----------
const dayOf = (ms) => new Date(ms).toISOString().slice(0, 10);
function folderNameFor(bdc) { return `${dayOf(bdc.date_validation || bdc.date_creation || Date.now())} - ${bdc.reference}`; }

async function syncBdc(id) {
  if (!deps) throw new Error('drive non configuré (deps)');
  if (!isConnected()) return { skipped: 'not_connected' };
  if (inflight.has(id)) return inflight.get(id);
  const p = queued(async () => {
    const ctx = deps.getBdcContext(id);
    if (!ctx || !ctx.bdc) throw new Error(`BDC introuvable: ${id}`);
    const { bdc, fournisseur } = ctx;
    if (!bdc.reference) { console.log(`[Drive] BDC #${id} ignoré : pas de référence (commande non validée)`); return { skipped: 'not_validated' }; }
    let folderId = bdc.drive_folder_id;
    try {
      if (!folderId) {
        folderId = await ensureFolderPath(cfg.rootFolderId, [fournisseur ? fournisseur.nom : 'Fournisseur inconnu', 'COMMANDES', folderNameFor(bdc)]);
        deps.setBdcDrive(id, { folder_id: folderId, url: folderUrl(folderId) });
        console.log(`[Drive] dossier créé/retrouvé pour BDC #${id} (${bdc.reference})`);
      }
    } catch (e) { lastError = e.message; throw e; }
    let uploaded = 0, errors = 0;
    for (const d of ctx.documents.filter(x => !x.drive_file_id)) {
      try {
        if (!fs.existsSync(d.abspath)) throw new Error('fichier absent du serveur');
        const f = await uploadFile(folderId, { name: d.nom, mime: d.mime, buffer: fs.readFileSync(d.abspath) });
        deps.setDocDrive(d.id, { file_id: f.id, url: f.webViewLink || null, error: null });
        uploaded++;
      } catch (e) { errors++; lastError = e.message; deps.setDocDrive(d.id, { error: e.message }); console.error(`[Drive] upload doc #${d.id}:`, e.message); }
    }
    if (!errors) lastError = null;
    return { folder_id: folderId, folder_url: folderUrl(folderId), uploaded, errors };
  }).finally(() => inflight.delete(id));
  inflight.set(id, p);
  return p;
}
function syncBdcSoon(id) {
  if (!isConnected() || inflight.has(id)) return;
  setTimeout(() => syncBdc(id).catch(e => console.error(`[Drive] sync BDC #${id}:`, e.message)), 50);
}
function trashFileSoon(fileId) {
  if (!fileId || !isConnected()) return;
  setTimeout(() => trashFile(fileId).catch(e => console.error('[Drive] corbeille:', e.message)), 50);
}
async function syncPending() {
  if (!deps || !isConnected()) return { skipped: true };
  const ids = deps.listPendingBdcIds();
  let done = 0;
  for (const id of ids) { try { await syncBdc(id); done++; } catch (e) { console.error(`[Drive] syncPending BDC #${id}:`, e.message); } }
  return { bdcs: ids.length, done };
}

module.exports = { init, configure, status, isConfigured, isConnected, authUrl, handleCallback, disconnect, syncBdc, syncBdcSoon, trashFileSoon, syncPending, dedupe, folderUrl, folderNameFor, _internals: { ensureFolderPath, uploadFile, findChild, listChildren, q, folderCache } };
