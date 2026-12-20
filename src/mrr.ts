// mrr.ts — MiningRigRentals API v2 client for HashMax Solo's one-click rent.
//
// The user's API key + secret live ONLY on this box (a file on the app-data volume) and are
// never sent anywhere but MiningRigRentals itself. All signing happens here, server-side —
// the browser never sees the secret.
//
// Auth (per MRR docs): each call sends headers
//   x-api-key:   the API key
//   x-api-nonce: a unique, strictly-increasing integer
//   x-api-sign:  SHA1 HMAC of (key + nonce + endpoint-path) signed with the API secret
// The endpoint path is signed WITHOUT its query string and without a trailing slash.

import crypto from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'

const MRR_BASE = 'https://www.miningrigrentals.com/api/v2'
export const MRR_REF = '2755749'
// BCH is SHA-256 with version-rolling (ASICBoost): rent from MRR's "sha256ab" market, not plain
// "sha256". The saved pool + profile must be the same algo so the rented ASICBoost rigs connect.
const RIG_ALGO = 'sha256ab'

const STATE_DIR = process.env.HM_STATE_DIR || '/state'
const CRED_FILE = path.join(STATE_DIR, 'mrr.json')

export interface MrrCreds {
  key: string
  secret: string
  stratumHost?: string   // public host rented rigs connect to (where this node is reachable)
  stratumPort?: number
  profileId?: number     // cached MRR pool-profile id pointed at this node
  poolId?: number        // cached MRR saved-pool id
  profileAlgo?: string   // algo the cached profile was built for (so an algo change rebuilds it)
  profileWorker?: string // worker name the cached profile was built with (rebuild if it changes)
  workerName?: string    // the stratum worker name rented rigs connect as (user-chosen)
}

// ---- credential storage (local only) --------------------------------------
export function loadCreds(): MrrCreds | null {
  try { return JSON.parse(fs.readFileSync(CRED_FILE, 'utf8')) as MrrCreds } catch { return null }
}
export function saveCreds(c: MrrCreds): void {
  try { fs.mkdirSync(STATE_DIR, { recursive: true }) } catch {}
  fs.writeFileSync(CRED_FILE, JSON.stringify(c), { mode: 0o600 })
}
export function clearCreds(): void { try { fs.unlinkSync(CRED_FILE) } catch {} }

// ---- signing + transport --------------------------------------------------
// MRR expects a strictly-increasing, microtime-scale nonce (~16–17 digits — PHP's
// round(microtime(true)*1e7)). Date.now() in ms (~13 digits) is ~10000x too small and gets
// rejected as "Bad Nonce". Date.now()*10000 matches the scale; BigInt avoids 2^53 precision loss.
let nonceCounter = 0n
function nextNonce(): string {
  const base = BigInt(Date.now()) * 10000n
  nonceCounter = nonceCounter >= base ? nonceCounter + 1n : base
  return nonceCounter.toString()
}

export function sign(key: string, secret: string, nonce: number | string, endpoint: string): string {
  return crypto.createHmac('sha1', secret).update(String(key) + String(nonce) + String(endpoint)).digest('hex')
}

// flatten nested params to MRR's bracket notation, e.g. {hash:{min:1,type:'th'}} -> hash[min]=1&hash[type]=th
function flatten(obj: Record<string, unknown>, prefix = ''): Record<string, string> {
  const out: Record<string, string> = {}
  for (const k of Object.keys(obj)) {
    const v = obj[k]
    const key = prefix ? `${prefix}[${k}]` : k
    if (v == null) continue
    if (typeof v === 'object' && !Array.isArray(v)) Object.assign(out, flatten(v as Record<string, unknown>, key))
    else out[key] = String(v)
  }
  return out
}

export async function mrrCall(creds: MrrCreds, method: string, endpoint: string, params?: Record<string, unknown>): Promise<any> {
  const nonce = nextNonce()
  const sig = sign(creds.key, creds.secret, nonce, endpoint)   // path only, no query string
  const qs = params && Object.keys(params).length ? '?' + new URLSearchParams(flatten(params)).toString() : ''
  const r = await fetch(MRR_BASE + endpoint + qs, {
    method,
    headers: { 'x-api-key': creds.key, 'x-api-nonce': String(nonce), 'x-api-sign': sig },
    signal: AbortSignal.timeout(20000),
  })
  const txt = await r.text()
  let json: any
  try { json = JSON.parse(txt) } catch { json = { success: false, message: txt.slice(0, 300) } }
  if (!r.ok || json?.success === false) {
    throw new Error(json?.data?.message || json?.message || `MRR HTTP ${r.status}`)
  }
  return json?.data !== undefined ? json.data : json
}

// ---- high-level helpers ---------------------------------------------------
export async function whoami(creds: MrrCreds) { return mrrCall(creds, 'GET', '/whoami') }
export async function getBalance(creds: MrrCreds) { return mrrCall(creds, 'GET', '/account/balance') }

// Search available sha256 ASICBoost rigs, cheapest first. Rig DISCOVERY is public on MRR, so we
// use the UNAUTHENTICATED endpoint: an authenticated search applies the account's default region
// exclusions, which hide most of the market (e.g. all US rigs). The public search returns the whole
// market across every region; we filter by region/online/hours ourselves. Only the rental itself
// (createRental / ensureProfile) needs the key. `creds` is kept for signature compatibility.
// MRR's public /rig returns at most 100 rigs per call, and WHICH 100 you get depends on the sort
// (orderby). Any single sorted page is a lopsided slice of the market: the cheapest page is almost
// all offline/rented dead listings, and a US renter never sees US rigs in it (they sit lower in that
// one ordering). Region[] filter params are ignored on the public endpoint, so the only way to see
// the whole live market is to pull several differently-sorted pages and merge them by rig id. This
// surfaces hundreds of rigs across every region (incl. us-west) instead of one skewed window.
const RIG_SORTS: Array<[string, string]> = [
  ['hashrate', 'desc'], ['hashrate', 'asc'],
  ['price', 'desc'], ['price', 'asc'],
  ['rpi', 'desc'], ['rpi', 'asc'],
  ['name', 'asc'],
]
export async function searchRigs(_creds: MrrCreds, opts: { minTh?: number; count?: number; minhours?: number; regions?: string[] } = {}) {
  const fetchPage = async (orderby?: string, orderdir?: string): Promise<any[]> => {
    const qs = new URLSearchParams()
    qs.set('type', RIG_ALGO); qs.set('count', '100')
    qs.set('rented', 'false'); qs.set('offline', 'false')
    if (orderby) { qs.set('orderby', orderby); qs.set('orderdir', orderdir || 'desc') }
    if (opts.minhours) qs.set('minhours', String(opts.minhours))
    try {
      const r = await fetch(`${MRR_BASE}/rig?${qs.toString()}`, { signal: AbortSignal.timeout(20000) })
      const txt = await r.text()
      let json: any; try { json = JSON.parse(txt) } catch { json = {} }
      const data = json?.data ?? json
      return Array.isArray(data) ? data : (data?.records || data?.rigs || [])
    } catch { return [] }
  }
  // default page (no orderby) + one page per sort, all in parallel, then dedupe by id
  const pages = await Promise.all([fetchPage(), ...RIG_SORTS.map(([ob, od]) => fetchPage(ob, od))])
  const byId = new Map<string, any>()
  for (const page of pages) for (const rig of page) {
    const id = String(rig?.id ?? rig?.rigid ?? '')
    if (id && !byId.has(id)) byId.set(id, rig)
  }
  return [...byId.values()]
}

// Normalize one rig record into {id, name, th, priceBtcPerThDay, minhours, maxhours}.
// MRR field shapes vary by endpoint/version, so probe the common ones.
export function normRig(r: any): { id: number; name: string; th: number; btcPerThDay: number; minhours: number; maxhours: number; online: boolean; rented: boolean; available: boolean; region: string } | null {
  if (!r) return null
  const id = Number(r.id ?? r.rigid)
  if (!id) return null
  const name = String(r.name ?? ('rig ' + id))
  // advertised hashrate -> TH
  let hash = r.hashrate?.advertised ?? r.hashrate ?? r.hash
  let hv = Number(hash?.hash ?? hash?.advertised ?? hash) || 0
  let ht = String(hash?.type ?? r.hashrate?.type ?? 'th').toLowerCase()
  const toTh: Record<string, number> = { h: 1e-12, kh: 1e-9, mh: 1e-6, gh: 1e-3, th: 1, ph: 1e3, eh: 1e6 }
  const th = hv * (toTh[ht] ?? 1)
  // price (BTC) per advertised unit per day -> per TH per day
  const pb = r.price?.BTC ?? r.price?.btc ?? r.price ?? {}
  let perUnit = Number(pb?.price ?? pb?.hour ?? pb ?? 0)
  // price is typically per the rig's hash unit per day; convert to per-TH/day
  const unitTh = (toTh[ht] ?? 1)
  const btcPerThDay = unitTh > 0 && hv > 0 ? perUnit / unitTh : perUnit
  // availability: MRR nests it under status {online, rented, status:'available'}; fall back to top-level.
  const st = r.status || {}
  const online = (typeof st.online !== 'undefined') ? !!st.online : !!r.online
  const rented = !!st.rented
  const available = (typeof st.status !== 'undefined') ? (String(st.status).toLowerCase() === 'available') : true
  return {
    id, name, th,
    btcPerThDay: isFinite(btcPerThDay) ? btcPerThDay : 0,
    minhours: Number(r.minhours ?? r.minhrs ?? 0) || 0,
    maxhours: Number(r.maxhours ?? r.maxhrs ?? 0) || 0,
    online, rented, available,
    region: String(r.region ?? '').toLowerCase(),
  }
}

const TO_TH: Record<string, number> = { h: 1e-12, kh: 1e-9, mh: 1e-6, gh: 1e-3, th: 1, ph: 1e3, eh: 1e6 }

// List the account's rentals as a renter (the rigs we are renting), active only.
export async function listRentals(creds: MrrCreds) {
  return mrrCall(creds, 'GET', '/rental', { type: 'renter', history: false, limit: 100 })
}

// Normalize one rental record for the dashboard: how hard it is actually hashing + when it ends.
export function normRental(r: any): { id: number; name: string; advTh: number; avgTh: number; percent: number; status: string; endUnix: number; region: string } | null {
  if (!r) return null
  const id = Number(r.id ?? r.rentalid); if (!id) return null
  const name = String(r.rig?.name ?? r.name ?? ('rental ' + id))
  const adv = r.hashrate?.advertised || {}
  const avg = r.hashrate?.average || {}
  const advTh = (Number(adv.hash) || 0) * (TO_TH[String(adv.type || 'th').toLowerCase()] ?? 1)
  const avgTh = (Number(avg.hash) || 0) * (TO_TH[String(avg.type || 'th').toLowerCase()] ?? 1)
  const percent = Number(avg.percent) || (advTh > 0 ? (avgTh / advTh) * 100 : 0)
  const status = (r.status && typeof r.status === 'object') ? String(r.status.status ?? r.status.rental ?? '') : String(r.status ?? '')
  let endUnix = Number(r.end_unix) || 0
  if (!endUnix && r.end) { const ms = Date.parse(String(r.end).replace(' UTC', 'Z').replace(' ', 'T')); if (isFinite(ms)) endUnix = Math.round(ms / 1000) }
  return { id, name, advTh, avgTh, percent, status, endUnix, region: String(r.region ?? '').toLowerCase() }
}

// Ensure a saved pool + profile pointed at THIS node exist on the MRR account; cache ids on creds.
// Returns the profile id to attach to a rental. Pool worker = the BCH payout address, so a found
// block pays the node operator (minus the app fee).
export async function ensureProfile(creds: MrrCreds, payoutAddr: string): Promise<number> {
  // worker = the stratum username rented rigs connect as. User-chosen name if set, else the
  // payout address. HashMax Solo pays a block to this name if it is a BCH address, else to the
  // node's default address — either way the rented hashrate shows under this label on the dashboard.
  const worker = (creds.workerName && creds.workerName.trim()) || payoutAddr
  if (creds.profileId && creds.profileAlgo === RIG_ALGO && creds.profileWorker === worker) return creds.profileId
  const host = creds.stratumHost
  const port = creds.stratumPort
  if (!host || !port) throw new Error('set your public stratum endpoint first')
  // 1) saved pool pointing at this node
  const pool = await mrrCall(creds, 'PUT', '/account/pool', {
    type: RIG_ALGO, name: 'HashMax Solo', host, port, user: worker, pass: 'x',
    notes: 'HashMax Solo — solo BCH',
  })
  const poolId = Number(pool?.id ?? pool?.poolid ?? pool?.poolId)
  // 2) profile
  const prof = await mrrCall(creds, 'PUT', '/account/profile', { name: 'HashMax Solo', algo: RIG_ALGO })
  const profileId = Number(prof?.id ?? prof?.profileid ?? prof?.profileId)
  if (!profileId) throw new Error('could not create MRR pool profile')
  // 3) attach pool to profile at priority 0
  if (poolId) {
    try { await mrrCall(creds, 'PUT', `/account/profile/${profileId}`, { poolid: poolId, priority: 0, algo: RIG_ALGO, name: 'HashMax Solo' }) } catch {}
  }
  creds.poolId = poolId || undefined
  creds.profileId = profileId
  creds.profileAlgo = RIG_ALGO
  creds.profileWorker = worker
  saveCreds(creds)
  return profileId
}

// Place a rental: rig for N hours, pointed at our profile. Paid from the account's BTC balance.
export async function createRental(creds: MrrCreds, rigId: number, hours: number, profileId: number): Promise<any> {
  return mrrCall(creds, 'PUT', '/rental', {
    rig: rigId, length: hours, profile: profileId, currency: 'BTC',
  })
}
