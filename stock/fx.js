// ============================================================
// Devises des commandes fournisseurs (€ / $) et taux de change BCE.
// Convention : taux = nombre d'€ pour 1 unité de la devise (ex. USD : 1 $ = 0,93 €).
// Source : taux de référence quotidiens de la BCE (XML officiel), repli Frankfurter
// (même données BCE). Cache 6 h dans les paramètres globaux ; le dernier taux connu
// sert de secours si la BCE ne répond pas.
// ============================================================
'use strict';
const stockDb = require('./db');

const DEVISES = { EUR: { code: 'EUR', symbole: '€', label: '€ EUR' }, USD: { code: 'USD', symbole: '$', label: '$ USD' } };
const CACHE_MS = 6 * 3600 * 1000;
const ECB_XML = 'https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml';
const FRANKFURTER = (d) => `https://api.frankfurter.app/latest?from=${d}&to=EUR`;
let fetcher = null; // injectable (tests) : async (url) → { ok, text(), json() }

const normDevise = (d) => { const c = String(d || '').trim().toUpperCase(); return DEVISES[c] ? c : null; };
const r6 = (v) => Math.round(v * 1e6) / 1e6;
const r2 = (v) => Math.round(v * 100) / 100;

async function get(url) {
  if (fetcher) return fetcher(url);
  return fetch(url, { signal: AbortSignal.timeout(8000) });
}
async function fetchBce(devise) {
  // 1. XML BCE : <Cube currency='USD' rate='1.0734'/> = 1 € en devise → 1 devise = 1/rate €
  try {
    const r = await get(ECB_XML);
    if (r.ok) {
      const xml = await r.text();
      const date = (xml.match(/time=['"](\d{4}-\d{2}-\d{2})['"]/) || [])[1] || null;
      const m = xml.match(new RegExp(`currency=['"]${devise}['"]\\s+rate=['"]([0-9.]+)['"]`));
      if (m && Number(m[1]) > 0) return { taux: r6(1 / Number(m[1])), date, source: 'bce' };
    }
  } catch { /* repli */ }
  // 2. Frankfurter (taux BCE)
  const r = await get(FRANKFURTER(devise));
  if (!r.ok) throw new Error(`taux ${devise} indisponible (HTTP ${r.status})`);
  const j = await r.json();
  const v = j && j.rates && Number(j.rates.EUR);
  if (!(v > 0)) throw new Error(`taux ${devise} indisponible`);
  return { taux: r6(v), date: j.date || null, source: 'bce' };
}

/**
 * Taux BCE du jour (€ pour 1 unité de devise). EUR → 1.
 * @returns {Promise<{taux:number, date:string|null, source:string, stale?:boolean}|null>}
 */
async function tauxBce(devise, { force = false } = {}) {
  const d = normDevise(devise);
  if (!d) return null;
  if (d === 'EUR') return { taux: 1, date: null, source: 'fixe' };
  const key = `fx_${d}_EUR`;
  let cached = null;
  try { cached = JSON.parse(stockDb.getParametreGlobal(key) || 'null'); } catch { /* ignore */ }
  if (cached && !force && Date.now() - cached.fetched_at < CACHE_MS) return { taux: cached.taux, date: cached.date, source: 'bce' };
  try {
    const t = await fetchBce(d);
    stockDb.setParametreGlobal(key, JSON.stringify({ ...t, fetched_at: Date.now() }));
    return t;
  } catch (e) {
    if (cached) return { taux: cached.taux, date: cached.date, source: 'bce', stale: true };
    console.error(`[FX] ${e.message}`);
    return null;
  }
}
// Dernier taux BCE connu, sans appel réseau (pour les fonctions synchrones).
function tauxBceCache(devise) {
  const d = normDevise(devise);
  if (d === 'EUR') return { taux: 1, date: null, source: 'fixe' };
  try { const c = JSON.parse(stockDb.getParametreGlobal(`fx_${d}_EUR`) || 'null'); return c ? { taux: c.taux, date: c.date, source: 'bce' } : null; } catch { return null; }
}

/**
 * Taux effectif d'une commande : 1 en €, sinon taux réellement payé (montants débités en €
 * de l'acompte / du complément) s'il est connu, sinon le taux de la commande.
 */
function tauxCommande(bdc) {
  const d = normDevise(bdc.devise) || 'EUR';
  if (d === 'EUR') return { taux: 1, source: 'fixe', reel: null };
  let dev = 0, eur = 0;
  for (const [m, e] of [[bdc.acompte_montant, bdc.acompte_montant_eur], [bdc.complement_montant, bdc.complement_montant_eur]]) {
    if (Number(m) > 0 && Number(e) > 0) { dev += Number(m); eur += Number(e); }
  }
  const reel = dev > 0 ? r6(eur / dev) : null;
  if (reel) return { taux: reel, source: 'paiement', reel };
  return { taux: Number(bdc.taux_change) > 0 ? Number(bdc.taux_change) : null, source: bdc.taux_source || null, reel: null };
}
const versEur = (montant, taux) => (montant == null || !(taux > 0) ? null : r2(Number(montant) * taux));
const depuisEur = (montantEur, taux) => (montantEur == null || !(taux > 0) ? null : Math.round(Number(montantEur) / taux * 10000) / 10000);

module.exports = { DEVISES, normDevise, tauxBce, tauxBceCache, tauxCommande, versEur, depuisEur, _setFetcher: (fn) => { fetcher = fn; } };
