// ============================================================
// OAuth 2.1 pour le serveur MCP — permet à claude.ai (web, mobile,
// Desktop via connecteurs) de se brancher sur /mcp.
//
// Le SDK fournit : découverte (/.well-known/*), DCR (/register), PKCE S256
// obligatoire, /token, /revoke, rate-limit. Ce module implémente le
// "provider" : stockage SQLite (clients, codes, tokens hashés) et la page
// de login (mot de passe admin du dashboard).
//
// Tokens : access 1 h, refresh 30 j avec rotation. Les tokens ne sont
// jamais stockés en clair (SHA-256).
// ============================================================

const crypto = require('crypto');
const express = require('express');
const { rateLimit } = require('express-rate-limit');
const { mcpAuthRouter, getOAuthProtectedResourceMetadataUrl, createOAuthMetadata } = require('@modelcontextprotocol/sdk/server/auth/router.js');
const { requireBearerAuth } = require('@modelcontextprotocol/sdk/server/auth/middleware/bearerAuth.js');
const { InvalidGrantError, InvalidTokenError, InvalidRequestError } = require('@modelcontextprotocol/sdk/server/auth/errors.js');

const ACCESS_TTL_S = 60 * 60;
const REFRESH_TTL_S = 30 * 24 * 60 * 60;
const CODE_TTL_S = 60;
const TXN_TTL_S = 5 * 60;

const now = () => Math.floor(Date.now() / 1000);
const sha256 = (s) => crypto.createHash('sha256').update(String(s)).digest('hex');
const rand = (n = 32) => crypto.randomBytes(n).toString('base64url');
const b64u = (s) => Buffer.from(s).toString('base64url');
const unb64u = (s) => Buffer.from(s, 'base64url').toString('utf8');
function safeEqual(a, b) {
  const ba = Buffer.from(String(a)), bb = Buffer.from(String(b));
  return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
}
const stripSlash = (u) => String(u).replace(/#.*$/, '').replace(/\/$/, '');
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function install(app, { db, publicUrl, resourcePath = '/mcp', adminPassword, authSecret }) {
  const issuerUrl = new URL(publicUrl);
  const resourceUrl = new URL(resourcePath, issuerUrl);

  // ---------- schéma ----------
  db.exec(`CREATE TABLE IF NOT EXISTS oauth_clients (
    client_id TEXT PRIMARY KEY, client_secret TEXT, client_name TEXT,
    redirect_uris TEXT NOT NULL, info TEXT NOT NULL, created_at INTEGER NOT NULL)`);
  db.exec(`CREATE TABLE IF NOT EXISTS oauth_codes (
    code_hash TEXT PRIMARY KEY, client_id TEXT NOT NULL, code_challenge TEXT NOT NULL,
    redirect_uri TEXT NOT NULL, resource TEXT, scopes TEXT, expires_at INTEGER NOT NULL,
    used INTEGER NOT NULL DEFAULT 0)`);
  db.exec(`CREATE TABLE IF NOT EXISTS oauth_tokens (
    token_hash TEXT PRIMARY KEY, type TEXT NOT NULL, client_id TEXT NOT NULL,
    scopes TEXT, resource TEXT, family TEXT NOT NULL,
    expires_at INTEGER NOT NULL, created_at INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0)`);
  db.exec(`CREATE INDEX IF NOT EXISTS idx_oauth_tokens_family ON oauth_tokens(family)`);
  // Nettoyage : codes expirés et tokens expirés depuis plus de 7 jours.
  db.prepare(`DELETE FROM oauth_codes WHERE expires_at < ?`).run(now());
  db.prepare(`DELETE FROM oauth_tokens WHERE expires_at < ?`).run(now() - 7 * 86400);

  const st = {
    getClient: db.prepare(`SELECT info FROM oauth_clients WHERE client_id = ?`),
    insertClient: db.prepare(`INSERT INTO oauth_clients(client_id, client_secret, client_name, redirect_uris, info, created_at) VALUES (?, ?, ?, ?, ?, ?)`),
    insertCode: db.prepare(`INSERT INTO oauth_codes(code_hash, client_id, code_challenge, redirect_uri, resource, scopes, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)`),
    getCode: db.prepare(`SELECT * FROM oauth_codes WHERE code_hash = ?`),
    useCode: db.prepare(`UPDATE oauth_codes SET used = 1 WHERE code_hash = ?`),
    insertToken: db.prepare(`INSERT INTO oauth_tokens(token_hash, type, client_id, scopes, resource, family, expires_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`),
    getToken: db.prepare(`SELECT * FROM oauth_tokens WHERE token_hash = ?`),
    revokeToken: db.prepare(`UPDATE oauth_tokens SET revoked = 1 WHERE token_hash = ?`),
    revokeFamily: db.prepare(`UPDATE oauth_tokens SET revoked = 1 WHERE family = ?`),
  };

  // ---------- clients (DCR) ----------
  const clientsStore = {
    getClient(clientId) {
      const row = st.getClient.get(clientId);
      return row ? JSON.parse(row.info) : undefined;
    },
    registerClient(info) {
      st.insertClient.run(info.client_id, info.client_secret || null, info.client_name || null,
        JSON.stringify(info.redirect_uris || []), JSON.stringify(info), now());
      console.log(`[MCP OAuth] client enregistré: ${info.client_name || '?'} (${info.client_id})`);
      return info;
    },
  };

  // ---------- jeton de transaction (authorize → login) ----------
  function signTxn(payload) {
    const body = b64u(JSON.stringify({ ...payload, exp: now() + TXN_TTL_S }));
    const sig = crypto.createHmac('sha256', authSecret).update(body).digest('base64url');
    return `${body}.${sig}`;
  }
  function verifyTxn(txn) {
    const [body, sig] = String(txn || '').split('.');
    if (!body || !sig) return null;
    const expected = crypto.createHmac('sha256', authSecret).update(body).digest('base64url');
    if (!safeEqual(sig, expected)) return null;
    try {
      const p = JSON.parse(unb64u(body));
      return p.exp > now() ? p : null;
    } catch { return null; }
  }

  // ---------- émission de tokens ----------
  function issueTokens(clientId, scopes, resource, family) {
    const access = rand(32), refresh = rand(32), t = now();
    st.insertToken.run(sha256(access), 'access', clientId, scopes.join(' '), resource, family, t + ACCESS_TTL_S, t);
    st.insertToken.run(sha256(refresh), 'refresh', clientId, scopes.join(' '), resource, family, t + REFRESH_TTL_S, t);
    return { access_token: access, token_type: 'bearer', expires_in: ACCESS_TTL_S, refresh_token: refresh, scope: scopes.join(' ') || undefined };
  }
  function checkResource(resource) {
    // RFC 8707 : si le client précise une ressource, elle doit être ce serveur.
    if (resource && stripSlash(resource) !== stripSlash(resourceUrl)) throw new InvalidRequestError('resource inconnue');
    return resourceUrl.href;
  }

  // ---------- provider ----------
  const provider = {
    get clientsStore() { return clientsStore; },

    async authorize(client, params, res) {
      checkResource(params.resource);
      const txn = signTxn({
        cid: client.client_id, ru: params.redirectUri, cc: params.codeChallenge,
        st: params.state || '', sc: (params.scopes || []).join(' '),
      });
      res.status(200).type('html').send(loginPage({ client, redirectUri: params.redirectUri, txn }));
    },

    async challengeForAuthorizationCode(client, code) {
      const row = st.getCode.get(sha256(code));
      if (!row || row.client_id !== client.client_id || row.used || row.expires_at < now()) throw new InvalidGrantError('code invalide ou expiré');
      return row.code_challenge;
    },

    async exchangeAuthorizationCode(client, code, _codeVerifier, redirectUri, resource) {
      const hash = sha256(code);
      const row = st.getCode.get(hash);
      if (!row || row.client_id !== client.client_id || row.used || row.expires_at < now()) throw new InvalidGrantError('code invalide ou expiré');
      if (redirectUri && stripSlash(redirectUri) !== stripSlash(row.redirect_uri)) throw new InvalidGrantError('redirect_uri différent');
      const res = checkResource(resource);
      st.useCode.run(hash);
      const scopes = row.scopes ? row.scopes.split(' ').filter(Boolean) : [];
      console.log(`[MCP OAuth] tokens émis pour ${client.client_name || client.client_id}`);
      return issueTokens(client.client_id, scopes, res, rand(16));
    },

    async exchangeRefreshToken(client, refreshToken, scopes, resource) {
      const hash = sha256(refreshToken);
      const row = st.getToken.get(hash);
      if (!row || row.type !== 'refresh' || row.client_id !== client.client_id || row.expires_at < now()) throw new InvalidGrantError('refresh token invalide');
      if (row.revoked) {
        // Réutilisation d'un refresh token déjà tourné → compromission probable : on révoque toute la famille.
        st.revokeFamily.run(row.family);
        throw new InvalidGrantError('refresh token réutilisé — session révoquée');
      }
      const res = checkResource(resource);
      st.revokeToken.run(hash);
      const sc = (scopes && scopes.length) ? scopes : (row.scopes ? row.scopes.split(' ').filter(Boolean) : []);
      return issueTokens(client.client_id, sc, res, row.family);
    },

    async verifyAccessToken(token) {
      const row = st.getToken.get(sha256(token));
      if (!row || row.type !== 'access' || row.revoked) throw new InvalidTokenError('token invalide');
      if (row.expires_at < now()) throw new InvalidTokenError('token expiré');
      return {
        token, clientId: row.client_id,
        scopes: row.scopes ? row.scopes.split(' ').filter(Boolean) : [],
        expiresAt: row.expires_at,
        resource: row.resource ? new URL(row.resource) : undefined,
      };
    },

    async revokeToken(client, { token }) {
      const row = st.getToken.get(sha256(token));
      if (!row || row.client_id !== client.client_id) return;
      if (row.type === 'refresh') st.revokeFamily.run(row.family); else st.revokeToken.run(row.token_hash);
    },
  };

  // ---------- montage ----------
  const routerOpts = {
    provider,
    issuerUrl,
    resourceServerUrl: resourceUrl,
    resourceName: 'Bandit Acquisition Dashboard',
    scopesSupported: ['dashboard'],
  };
  app.use(mcpAuthRouter(routerOpts));

  // Alias de découverte : le SDK ne sert que /.well-known/oauth-authorization-server
  // (racine) et /.well-known/oauth-protected-resource/mcp. Certains clients
  // (dont claude.ai) essaient d'abord la forme path-aware RFC 8414 ou OIDC.
  const asMetadata = createOAuthMetadata(routerOpts);
  const prMetadata = { resource: resourceUrl.href, authorization_servers: [issuerUrl.href], scopes_supported: ['dashboard'], resource_name: routerOpts.resourceName };
  const serveJson = (obj) => (req, res) => { res.set('Access-Control-Allow-Origin', '*'); res.json(obj); };
  app.get(`/.well-known/oauth-authorization-server${resourceUrl.pathname}`, serveJson(asMetadata));
  app.get('/.well-known/openid-configuration', serveJson(asMetadata));
  app.get(`/.well-known/openid-configuration${resourceUrl.pathname}`, serveJson(asMetadata));
  app.get('/.well-known/oauth-protected-resource', serveJson(prMetadata));

  const loginLimiter = rateLimit({
    windowMs: 15 * 60 * 1000, limit: 5, standardHeaders: true, legacyHeaders: false,
    handler: (req, res) => res.status(429).type('html').send(messagePage('Trop de tentatives', 'Réessaie dans 15 minutes.')),
  });
  // Hors du préfixe /authorize : le routeur SDK y est monté en `use` et
  // consommerait le body du formulaire avant nous.
  app.post('/oauth/login', loginLimiter, express.urlencoded({ extended: false }), (req, res) => {
    const { txn, password } = req.body || {};
    const t = verifyTxn(txn);
    if (!t) return res.status(400).type('html').send(messagePage('Session expirée', 'Relance la connexion depuis Claude.'));
    const client = clientsStore.getClient(t.cid);
    if (!client) return res.status(400).type('html').send(messagePage('Client inconnu', 'Relance la connexion depuis Claude.'));
    if (!adminPassword || !safeEqual(password || '', adminPassword)) {
      console.warn(`[MCP OAuth] mot de passe incorrect depuis ${req.ip}`);
      return res.status(401).type('html').send(loginPage({ client, redirectUri: t.ru, txn, error: 'Mot de passe incorrect.' }));
    }
    const code = rand(32);
    st.insertCode.run(sha256(code), t.cid, t.cc, t.ru, resourceUrl.href, t.sc || '', now() + CODE_TTL_S);
    const redirect = new URL(t.ru);
    redirect.searchParams.set('code', code);
    if (t.st) redirect.searchParams.set('state', t.st);
    console.log(`[MCP OAuth] login OK → ${redirect.host}`);
    res.redirect(302, redirect.href);
  });

  // ---------- entretien + administration ----------
  // Clients DCR sans aucun token émis depuis > 24 h : flow abandonné ou test → purge.
  const stAdmin = {
    purgeStale: db.prepare(`DELETE FROM oauth_clients WHERE created_at < ? AND client_id NOT IN (SELECT DISTINCT client_id FROM oauth_tokens)`),
    listClients: db.prepare(`SELECT c.client_id, c.client_name, c.created_at,
      (SELECT COUNT(*) FROM oauth_tokens t WHERE t.client_id = c.client_id AND t.type = 'refresh' AND t.revoked = 0 AND t.expires_at > ?) AS sessions_actives,
      (SELECT MAX(created_at) FROM oauth_tokens t WHERE t.client_id = c.client_id) AS dernier_token
      FROM oauth_clients c ORDER BY c.created_at DESC`),
    revokeAll: db.prepare(`UPDATE oauth_tokens SET revoked = 1 WHERE revoked = 0`),
  };
  const purgeStaleClients = () => {
    const n = stAdmin.purgeStale.run(now() - 86400).changes;
    if (n) console.log(`[MCP OAuth] ${n} client(s) DCR sans token purgé(s)`);
  };
  purgeStaleClients();
  setInterval(purgeStaleClients, 24 * 3600 * 1000).unref();

  // Routes admin — à monter APRÈS le middleware d'auth du dashboard (qui pose
  // req.userRole), contrairement aux endpoints OAuth publics ci-dessus.
  function registerAdminRoutes(target) {
    const adminOnly = (req, res, next) => (req.userRole === 'admin' ? next() : res.status(403).json({ error: 'Accès admin requis' }));
    target.get('/api/mcp/oauth/clients', adminOnly, (req, res) => {
      res.json({ clients: stAdmin.listClients.all(now()).map(c => ({ ...c, sessions_actives: Number(c.sessions_actives) })) });
    });
    // Révoque toutes les sessions OAuth (ex. après changement d'ADMIN_PASSWORD).
    // GET accepté pour déclenchement depuis le navigateur, comme les autres actions admin.
    const revokeAll = (req, res) => { const n = stAdmin.revokeAll.run().changes; console.log(`[MCP OAuth] revoke-all : ${n} token(s)`); res.json({ ok: true, revoked: n }); };
    target.get('/api/mcp/oauth/revoke-all', adminOnly, revokeAll);
    target.post('/api/mcp/oauth/revoke-all', adminOnly, revokeAll);
  }

  const bearer = requireBearerAuth({
    verifier: provider,
    resourceMetadataUrl: getOAuthProtectedResourceMetadataUrl(resourceUrl),
    expectedResource: resourceUrl,
  });

  console.log(`[MCP OAuth] actif — issuer ${issuerUrl.href}, resource ${resourceUrl.href}`);
  return { bearer, provider, registerAdminRoutes };
}

// ---------- pages HTML ----------
function shell(title, body) {
  return `<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${esc(title)}</title>
<style>
  :root{--ink:#111;--muted:#6b6b6b;--yellow:#ffd300;--bg:#f6f5f0}
  body{margin:0;background:var(--bg);font:16px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,sans-serif;color:var(--ink);display:flex;min-height:100vh;align-items:center;justify-content:center;padding:16px;box-sizing:border-box}
  .card{background:#fff;border:1px solid #e6e4dc;border-radius:12px;padding:28px;max-width:400px;width:100%;box-shadow:0 8px 30px rgba(0,0,0,.06)}
  h1{font-size:20px;margin:0 0 6px}.mark{background:linear-gradient(transparent 55%,var(--yellow) 55%);padding:0 2px}
  p{margin:6px 0;color:var(--muted);font-size:14px}
  label{display:block;font-size:13px;margin:18px 0 6px;font-weight:600}
  input[type=password]{width:100%;box-sizing:border-box;padding:12px;border:1px solid #cfcdc4;border-radius:8px;font-size:16px}
  input:focus{outline:2px solid var(--yellow);border-color:transparent}
  button{margin-top:16px;width:100%;padding:12px;border:0;border-radius:8px;background:var(--ink);color:#fff;font-size:15px;font-weight:600;cursor:pointer}
  .err{color:#b00020;font-weight:600}.host{font-family:ui-monospace,Menlo,monospace;font-size:13px}
</style></head><body><div class="card">${body}</div></body></html>`;
}
function loginPage({ client, redirectUri, txn, error }) {
  let host = ''; try { host = new URL(redirectUri).host; } catch { host = '?'; }
  return shell('Connexion — Bandit', `
    <h1><span class="mark">Bandit</span> Acquisition</h1>
    <p><b>${esc(client.client_name || 'Un client MCP')}</b> demande l'accès au dashboard (lecture + saisie stock).</p>
    <p>Après connexion tu seras renvoyé vers <span class="host">${esc(host)}</span>.</p>
    <form method="post" action="/oauth/login" autocomplete="off">
      <input type="hidden" name="txn" value="${esc(txn)}">
      <label for="pw">Mot de passe admin du dashboard</label>
      <input id="pw" type="password" name="password" required autofocus autocomplete="current-password">
      ${error ? `<p class="err">${esc(error)}</p>` : ''}
      <button type="submit">Autoriser l'accès</button>
    </form>`);
}
function messagePage(title, text) {
  return shell(title, `<h1>${esc(title)}</h1><p>${esc(text)}</p>`);
}

module.exports = { install };
