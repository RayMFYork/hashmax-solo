// pipeline-sim.ts — prove the durable reporting round-trip without a node or Next.js:
//   running instance → minerStats() → POST payload → HM store (mirror of /api/bch/report)
//   → GET → seedWorker() on a FRESH instance restores best-diff / accepted / rejected.
// Uses the REAL StratumServer.seedWorker + minerStats so the data contract can't drift.
import { StratumServer } from '../src/stratum.js'

const stub: any = {
  rpc: {}, jm: { current: null }, port: 0,
  defaultScript: Buffer.alloc(0), defaultAddr: 'x',
  resolvePayout: async () => ({ addr: 'x', script: Buffer.alloc(0), fallback: true }),
}

// ---- in-memory mirror of HM's /api/bch/report (upsert keyed on instance_id,worker) ----
const db = new Map<string, any>()
function hmPost(body: any) {
  const rows = (body.workers ?? []).slice(0, 500).map((w: any) => ({
    instance_id: String(body.instance_id).slice(0, 64),
    worker: String(w.worker ?? '').slice(0, 120),
    address: w.address ? String(w.address).slice(0, 120) : null,
    best_diff: Math.max(0, Number(w.best_diff) || 0),
    accepted: Math.max(0, Math.round(Number(w.accepted) || 0)),
    rejected: Math.max(0, Math.round(Number(w.rejected) || 0)),
    hashrate: Math.max(0, Number(w.hashrate) || 0),
    blocks_found: Math.max(0, Math.round(Number(body.blocks_found) || 0)),
  })).filter((r: any) => r.worker)
  for (const r of rows) db.set(r.instance_id + '|' + r.worker, r)
  return { ok: true, rows: rows.length }
}
function hmGet(instance: string) {
  const workers = [...db.values()].filter(r => r.instance_id === instance)
    .map(r => ({ worker: r.worker, address: r.address, best_diff: r.best_diff, accepted: r.accepted, rejected: r.rejected }))
  return { ok: true, workers }
}

// mirror of server.ts's reporter payload builder
const buildReport = (s: StratumServer, instance: string) => ({
  instance_id: instance, blocks_found: s.blocksFound,
  workers: s.minerStats().map(w => ({
    worker: w.worker, address: w.addr, best_diff: w.bestDiff,
    accepted: w.accepted, rejected: w.rejected, hashrate: w.hashrate['1h'] ?? 0,
  })),
})

let ok = 0, fail = 0
const check = (label: string, cond: boolean, extra = '') => { cond ? ok++ : fail++; console.log(`  ${cond ? 'PASS' : 'FAIL'}  ${label}${extra ? ' — ' + extra : ''}`) }

// --- instance #1 accrues some stats, then reports ---
const s1 = new StratumServer(stub)
s1.seedWorker('bitcoincash:qADDR1.S21XP', { bestDiff: 40_600_000, accepted: 247, rejected: 0, addr: 'bitcoincash:qADDR1' })
s1.seedWorker('bitcoincash:qADDR2.S21_2', { bestDiff: 74_280_000, accepted: 1532, rejected: 177, addr: 'bitcoincash:qADDR2' })
const payload = buildReport(s1, 'hashmax-solo-1')
check('report carries both workers', payload.workers.length === 2, JSON.stringify(payload.workers.map(w => w.worker)))
const post = hmPost(payload)
check('HM ingest upserts 2 rows', post.rows === 2)

// --- instance restarts: fresh server, boot-seed from HM GET ---
const got = hmGet('hashmax-solo-1')
check('HM GET returns 2 rows', got.workers.length === 2)
const s2 = new StratumServer(stub)
for (const w of got.workers) s2.seedWorker(w.worker, { bestDiff: w.best_diff, accepted: w.accepted, rejected: w.rejected, addr: w.address })
const after = Object.fromEntries(s2.minerStats().map(w => [w.worker, w]))
check('best-diff restored for S21XP', after['bitcoincash:qADDR1.S21XP']?.bestDiff === 40_600_000)
check('best-diff restored for S21_2', after['bitcoincash:qADDR2.S21_2']?.bestDiff === 74_280_000)
check('accepted restored', after['bitcoincash:qADDR2.S21_2']?.accepted === 1532)
check('rejected restored', after['bitcoincash:qADDR2.S21_2']?.rejected === 177)
check('global bestDiff reflects max', s2.bestDifficulty === 74_280_000)

// --- raise-only: a stale lower report must never lower a live counter ---
s2.seedWorker('bitcoincash:qADDR1.S21XP', { bestDiff: 10, accepted: 1 })
const s2b = Object.fromEntries(s2.minerStats().map(w => [w.worker, w]))
check('seed never lowers best-diff', s2b['bitcoincash:qADDR1.S21XP']?.bestDiff === 40_600_000)
check('seed never lowers accepted', s2b['bitcoincash:qADDR1.S21XP']?.accepted === 247)

// --- a new all-time high DOES raise ---
s2.seedWorker('bitcoincash:qADDR1.S21XP', { bestDiff: 99_000_000 })
check('seed raises to a new high', Object.fromEntries(s2.minerStats().map(w => [w.worker, w]))['bitcoincash:qADDR1.S21XP']?.bestDiff === 99_000_000)

console.log(`\n${ok} passed, ${fail} failed`)
process.exit(fail ? 1 : 0)
