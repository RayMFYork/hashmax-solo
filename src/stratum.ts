// stratum.ts — continuous multi-miner Stratum v1 server, ckpool-solo style.
//
// Each connection's worker username is resolved to a payout address (valid CashAddr
// → pay it, otherwise the node's default), so every miner's coinbase pays their own
// address with our 0.5% fee split.
//
// Difficulty has two jobs here, kept separate:
//   1. ACCEPTANCE (solo): a share is just a heartbeat — only the network target makes a
//      block. So we never reject a genuine share for being "too easy": acceptShare()
//      grades against the miner's own observed floor, not an escalating target. Reject
//      rate → ~0; a real protocol mismatch (garbage header) still shows up as rejects.
//   2. ADVERTISED difficulty (set_difficulty): this is what the miner mines against and
//      what a proxy like MiningRigRentals reads to estimate hashrate. If it's far below
//      the rig (e.g. the default for a 250 TH/s ASIC), the rig floods tiny shares and the
//      proxy throttles the stream, so its hashrate estimate collapses. So we AUTO-RAMP it:
//      a rate-based retarget nudges the advertised difficulty toward ~1 share every
//      TARGET_SHARE_SEC, off whatever start (`d=` password, suggest_difficulty, or the
//      default). Any rig — a fridge nano or a rented S21 XP — self-tunes in seconds, the
//      share flood stops, and the proxy's hashrate reads true. `d=` is honored as the
//      starting point; the ramp only corrects it if the rig wants a different cadence.
//
// Stats are aggregated per WORKER (keyed by username) and survive disconnects, so the
// dashboard can show rolling 5m / 10m / 1h / 24h hashrate and mark a rig online/offline
// instead of flickering a row in and out on every reconnect.

import net from 'node:net'
import { randomBytes } from 'node:crypto'
import type { RpcClient } from './rpc.js'
import { serializeBlock, blockHash } from './block.js'
import { validateShare, type Job } from './validator.js'
import { JobManager, EXTRANONCE2_SIZE, type Template } from './jobmanager.js'
import { prevhashToStratum, difficultyFromTarget, VERSION_ROLLING_MASK } from './stratum-encoding.js'

const MAX_TARGET = (1n << 256n) - 1n             // so validateShare always returns the hash + isBlock
const ACCEPT_FRACTION = 0.1                      // accept shares down to 10% of the miner's own difficulty
const BUCKET_MS = 60_000                         // one stats bucket per minute
const KEEP_MIN = 1500                            // keep ~25h of buckets
const TARGET_SHARE_SEC = 12                      // auto-ramp aim: ~1 share every 12s per conn
const RETARGET_SHARES = 8                        // retarget after this many shares in a window…
const RETARGET_MS = 45_000                       // …or this long with ≥2 shares (slow rigs)
const RETARGET_UP = 16                           // max per-step difficulty increase (ramp off a flood)
const RETARGET_DOWN = 0.25                       // max per-step difficulty decrease
const VARDIFF_MIN = 1
const VARDIFF_MAX = 1e12
const PROBE_WINDOW = 8                            // shares to watch after each raise…
const PROBE_PIN = 6                               // …this many landing far below ⇒ miner ignores us
const PROBE_BELOW_FRAC = 0.6                      // "far below" = achieved < this × advertised diff
export const WINDOWS: { key: string; sec: number }[] = [
  { key: '5m', sec: 300 }, { key: '10m', sec: 600 }, { key: '1h', sec: 3600 }, { key: '24h', sec: 86400 },
]

/** Follow-the-miner acceptance: accept any block, and any share at/above a floor that
 *  tracks the miner's own working difficulty (the minimum achieved difficulty of its
 *  recent shares). Before any share has landed the floor is ~0, so a genuine share is
 *  accepted and a garbage (mismatched-header) share — far below the miner's norm — is
 *  rejected. */
export function acceptShare(recentAchieved: number[], achieved: number, isBlock: boolean): boolean {
  if (isBlock) return true
  let obs = Infinity
  for (const d of recentAchieved) if (d < obs) obs = d
  const floor = recentAchieved.length ? obs * ACCEPT_FRACTION : 1e-9
  return achieved >= floor
}

export interface PayoutResolution { addr: string; script: Buffer; fallback: boolean }

export interface StratumOpts {
  rpc: RpcClient
  jm: JobManager
  port: number
  host?: string
  initialDiff?: number
  vardiff?: boolean                 // kept for callers; difficulty now auto-ramps either way
  targetShareSec?: number           // auto-ramp target: ~1 advertised share this often (default 12s)
  pollMs?: number
  defaultScript: Buffer             // payout when a worker name isn't a valid address
  defaultAddr: string
  resolvePayout: (username: string) => Promise<PayoutResolution>
  onBlock?: (hash: string, height: number, addr: string) => void
  log?: (...a: unknown[]) => void
}

export interface MinerStat {
  worker: string; label: string; addr: string; fallback: boolean; online: boolean
  accepted: number; rejected: number; bestDiff: number
  agent: string                      // stratum user-agent from mining.subscribe (miner-type tag)
  hashrate: Record<string, number>  // keyed by WINDOWS[].key
}

// Per-worker aggregate, keyed by worker username; survives reconnects.
interface WorkerAgg {
  worker: string; label: string; addr: string; fallback: boolean
  live: number                       // number of live authorized connections
  accepted: number; rejected: number; bestDiff: number
  agent: string                      // last-seen stratum user-agent (mining.subscribe param 0)
  firstShareAt: number; lastShareAt: number
  buckets: Map<number, number>       // minute index → summed credited difficulty
}

const hex4 = (n: number) => Buffer.from([(n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff]).toString('hex')

interface Conn {
  sock: net.Socket
  extranonce1: Buffer
  diff: number                      // reported difficulty (tracks the miner's own)
  versionMask: number
  authorized: boolean
  worker: string
  label: string
  payoutAddr: string
  payoutScript: Buffer
  fallback: boolean
  recentAchieved: number[]          // achieved difficulty of recent accepted shares (for acceptance)
  winStart: number                  // ms: start of the current auto-ramp measurement window
  winCount: number                  // shares counted in the current window
  pinned: boolean                   // miner ignores set_difficulty → advertise its real floor
  probe: number                     // shares seen since the last raise (compliance probe)
  probeBelow: number                // of those, how many landed well below the advertised diff
  jobCache: { jobId: string; job: Job } | null
  lastDiffSent: number
  agent: string                     // user-agent string from mining.subscribe (param 0)
  send: (o: unknown) => void
}

export class StratumServer {
  private server: net.Server
  private conns = new Set<Conn>()
  private recent = new Map<string, Template>() // jobId → template (small window)
  private workers = new Map<string, WorkerAgg>() // worker username → aggregate
  private timer: NodeJS.Timeout | null = null
  private tipTimer: NodeJS.Timeout | null = null
  private ticking = false
  bestDiff = 0
  blocksFound = 0
  constructor(private o: StratumOpts) {
    this.server = net.createServer(s => this.onConn(s))
  }
  private log(...a: unknown[]) { (this.o.log ?? console.log)(...a) }
  get minerCount(): number { return [...this.conns].filter(c => c.authorized).length }
  get currentHeight(): number | null { return this.o.jm.current?.height ?? null }
  get bestDifficulty(): number { return this.bestDiff }

  async start(): Promise<void> {
    await new Promise<void>(r => this.server.listen(this.o.port, this.o.host ?? '0.0.0.0', () => r()))
    try { const { template } = await this.o.jm.refresh(); this.remember(template) }
    catch (e) { this.log('node not ready for templates yet (syncing?):', (e as Error).message) }
    this.timer = setInterval(() => this.tick().catch(e => this.log('waiting for node:', (e as Error).message)), this.o.pollMs ?? 3000)
    // Fast new-block notify. getblocktemplate polling (above, ~3s) leaves a window where rigs
    // keep hashing the old block after the network moves on — wasted work and a small orphan
    // risk on a win. getbestblockhash is a tiny RPC, so we poll the tip a few times a second
    // and push a fresh clean job the instant it changes, shrinking that window from ~3s to a
    // few hundred ms — with no node reconfig and no extra dependency. The 3s tick stays as the
    // safety-net (and runs the vardiff sweep); tick() is reentrancy-guarded so they never race.
    const tipMs = Number(process.env.HM_TIP_WATCH_MS ?? 300)
    if (tipMs > 0) {
      this.tipTimer = setInterval(async () => {
        try {
          const tip = await this.o.rpc.call('getbestblockhash', [])
          if (typeof tip === 'string' && this.o.jm.current && tip !== this.o.jm.current.prevHashBE) {
            await this.tick()
          }
        } catch { /* node momentarily busy — the 3s tick still covers it */ }
      }, tipMs)
    }
  }
  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer)
    if (this.tipTimer) clearInterval(this.tipTimer)
    for (const c of this.conns) c.sock.destroy()
    await new Promise<void>(r => this.server.close(() => r()))
  }

  private remember(t: Template) {
    this.recent.set(t.jobId, t)
    if (this.recent.size > 8) this.recent.delete(this.recent.keys().next().value as string)
  }

  // Rescue a connection whose advertised diff is set so high (e.g. a mistyped d=) that the
  // rig can't produce a second share to measure a rate from. If a single share has sat alone
  // past the retarget window, ease the diff down a step; repeat until shares flow and the
  // normal rate-based ramp takes over. Runs on the poll timer, independent of the node.
  private sweepDifficulty() {
    const now = Date.now()
    for (const c of this.conns) {
      if (!c.authorized) continue
      const idle = now - c.winStart
      // one lone share past the window, OR no share at all for a long while (diff set too
      // high, or the rig is idle — easing down is harmless and recovers a mistyped d=).
      const trigger = (c.winCount === 1 && idle >= RETARGET_MS) || (c.winCount === 0 && idle >= 3 * RETARGET_MS)
      if (!trigger) continue
      c.winStart = now
      const next = Math.max(VARDIFF_MIN, c.diff * RETARGET_DOWN)
      if (next < c.diff) this.applyDiff(c, next, false)
    }
  }

  private async tick() {
    if (this.ticking) return            // the fast tip-watch and the 3s poll share this; never race
    this.ticking = true
    try {
      this.sweepDifficulty()
      const { template, newTip } = await this.o.jm.refresh()
      this.remember(template)
      if (newTip) {
        this.log(`new tip → job ${template.jobId} @ height ${template.height} (${this.minerCount} miners)`)
        for (const c of this.conns) if (c.authorized) this.sendJob(c, template, true)
      }
    } finally { this.ticking = false }
  }

  private agg(c: Conn): WorkerAgg {
    let a = this.workers.get(c.worker)
    if (!a) {
      a = { worker: c.worker, label: c.label, addr: c.payoutAddr, fallback: c.fallback, live: 0, accepted: 0, rejected: 0, bestDiff: 0, agent: '', firstShareAt: 0, lastShareAt: 0, buckets: new Map() }
      this.workers.set(c.worker, a)
    }
    a.label = c.label; a.addr = c.payoutAddr; a.fallback = c.fallback
    if (c.agent) a.agent = c.agent
    return a
  }

  private jobForConn(c: Conn, t: Template): Job {
    if (c.jobCache?.jobId === t.jobId) return c.jobCache.job
    const job = this.o.jm.jobFor(t, c.payoutScript ?? this.o.defaultScript)
    c.jobCache = { jobId: t.jobId, job }
    return job
  }

  private sendDifficulty(c: Conn) {
    if (c.diff !== c.lastDiffSent) { c.send({ id: null, method: 'mining.set_difficulty', params: [c.diff] }); c.lastDiffSent = c.diff }
  }

  private sendJob(c: Conn, t: Template, clean: boolean) {
    const job = this.jobForConn(c, t)
    this.sendDifficulty(c)
    c.send({ id: null, method: 'mining.notify', params: [
      job.jobId, prevhashToStratum(job.prevHashBE), job.coinb1.toString('hex'), job.coinb2.toString('hex'),
      job.merkleBranch.map(b => b.toString('hex')), hex4(job.versionBE), job.bits, hex4(job.ntime), clean,
    ] })
  }

  private floorOf(c: Conn): number {
    let f = Infinity
    for (const d of c.recentAchieved) if (d < f) f = d
    return f
  }

  // Set the advertised difficulty and push it to the miner. `raise` arms a fresh compliance
  // probe (see onShare): we only trust a higher advertised diff once the miner's shares
  // actually climb to meet it.
  private applyDiff(c: Conn, d: number, raise: boolean) {
    d = Math.min(VARDIFF_MAX, Math.max(VARDIFF_MIN, Number(d.toPrecision(4))))
    if (d === c.diff) return
    c.diff = d
    if (raise) { c.probe = 0; c.probeBelow = 0 }
    if (this.o.jm.current) this.sendJob(c, this.o.jm.current, false)
    else this.sendDifficulty(c)
  }

  // Auto-ramp the ADVERTISED difficulty toward ~1 share every targetShareSec.
  //   • A miner that HONORS set_difficulty: its shares climb to meet each raise, so a
  //     rate-based retarget walks the diff to the target cadence and stops. MRR, which reads
  //     the advertised diff × share rate, then estimates the true hashrate.
  //   • A miner that IGNORES it (fixed-diff firmware, or a proxy like MRR that doesn't pass
  //     our diff through to the rig): onShare detects that shares keep landing far below what
  //     we advertise, flags the conn `pinned`, and from then on we advertise the miner's own
  //     working difficulty (the floor of its achieved shares) — never a runaway value — so
  //     neither our dashboard nor MRR can be inflated.
  private retarget(c: Conn) {
    const now = Date.now()
    if (c.pinned) {                                   // follow the miner's real working diff
      const floor = this.floorOf(c)
      if (floor !== Infinity && Math.abs(floor - c.diff) / c.diff > 0.2) this.applyDiff(c, floor, false)
      return
    }
    if (c.winCount === 0) { c.winStart = now; c.winCount = 1; return }
    c.winCount++
    const span = (now - c.winStart) / 1000
    const enough = c.winCount >= RETARGET_SHARES || (c.winCount >= 2 && span >= RETARGET_MS / 1000)
    if (!enough) return
    const target = this.o.targetShareSec ?? TARGET_SHARE_SEC
    const measured = Math.max(1e-6, span / Math.max(1, c.winCount - 1))   // seconds per share
    const ratio = Math.min(RETARGET_UP, Math.max(RETARGET_DOWN, target / measured))
    const next = Math.min(VARDIFF_MAX, Math.max(VARDIFF_MIN, c.diff * ratio))
    c.winStart = now; c.winCount = 0
    if (Math.abs(next - c.diff) / c.diff > 0.15) this.applyDiff(c, next, next > c.diff)
  }

  // Compliance probe, run per accepted share. After a raise we watch the next PROBE_WINDOW
  // shares; if most land far below the advertised diff, the miner isn't honoring it — pin the
  // conn and drop the advertised diff to the miner's real floor.
  private onShare(c: Conn, achieved: number) {
    if (c.pinned || c.probe >= PROBE_WINDOW) return
    c.probe++
    if (achieved < c.diff * PROBE_BELOW_FRAC) c.probeBelow++
    if (c.probe >= PROBE_WINDOW && c.probeBelow >= PROBE_PIN) {
      c.pinned = true
      const floor = this.floorOf(c)
      if (floor !== Infinity) this.applyDiff(c, floor, false)
    }
  }

  private hashrateOver(a: WorkerAgg, windowSec: number): number {
    if (!a.firstShareAt) return 0
    const now = Date.now()
    const nowMin = Math.floor(now / BUCKET_MS)
    const minMinute = nowMin - Math.ceil(windowSec / 60) + 1
    let sum = 0
    for (const [k, v] of a.buckets) if (k >= minMinute) sum += v
    const elapsed = Math.min(windowSec, Math.max(30, (now - a.firstShareAt) / 1000))
    return sum * 2 ** 32 / elapsed
  }

  /** Current total pool hashrate over a window (sum across workers). */
  totalHashrate(windowSec: number): number {
    let s = 0
    for (const a of this.workers.values()) s += this.hashrateOver(a, windowSec)
    return s
  }

  /** Total pool hashrate sampled into `count` buckets of `bucketSec` each, oldest→newest,
   *  for the 24h line graph. */
  hashrateSeries(bucketSec: number, count: number): number[] {
    const nowMin = Math.floor(Date.now() / BUCKET_MS)
    const per = Math.max(1, Math.round(bucketSec / 60))
    const out: number[] = []
    for (let b = count - 1; b >= 0; b--) {
      const endMin = nowMin - b * per
      const startMin = endMin - per + 1
      let sum = 0
      for (const a of this.workers.values()) for (const [k, v] of a.buckets) if (k >= startMin && k <= endMin) sum += v
      out.push(sum * 2 ** 32 / bucketSec)
    }
    return out
  }

  /** Seed a worker's durable counters on boot (from HM), so best-diff and accepted
   *  totals survive a restart. Only raises values — never lowers a live counter. */
  seedWorker(worker: string, data: { bestDiff?: number; accepted?: number; rejected?: number; addr?: string }): void {
    if (!worker) return
    let a = this.workers.get(worker)
    if (!a) {
      a = { worker, label: '', addr: data.addr ?? '', fallback: true, live: 0, accepted: 0, rejected: 0, bestDiff: 0, firstShareAt: 0, lastShareAt: 0, buckets: new Map() }
      this.workers.set(worker, a)
    }
    if (data.bestDiff && data.bestDiff > a.bestDiff) a.bestDiff = data.bestDiff
    if (data.accepted && data.accepted > a.accepted) a.accepted = data.accepted
    if (data.rejected && data.rejected > a.rejected) a.rejected = data.rejected
    if (data.addr && !a.addr) a.addr = data.addr
    if (data.bestDiff && data.bestDiff > this.bestDiff) this.bestDiff = data.bestDiff
  }

  minerStats(): MinerStat[] {
    const now = Date.now()
    const out: MinerStat[] = []
    for (const a of this.workers.values()) {
      if (a.live === 0 && a.lastShareAt && now - a.lastShareAt > 86400_000) continue // drop >24h idle
      const hashrate: Record<string, number> = {}
      for (const w of WINDOWS) hashrate[w.key] = this.hashrateOver(a, w.sec)
      out.push({ worker: a.worker, label: a.label, addr: a.addr, fallback: a.fallback, online: a.live > 0, accepted: a.accepted, rejected: a.rejected, bestDiff: a.bestDiff, agent: a.agent || '', hashrate })
    }
    return out.sort((x, y) => (Number(y.online) - Number(x.online)) || (y.hashrate['5m'] - x.hashrate['5m']))
  }

  private onConn(sock: net.Socket) {
    const c: Conn = {
      sock, extranonce1: randomBytes(4), diff: this.o.initialDiff ?? 1,
      versionMask: 0, authorized: false, worker: 'anon', label: '',
      payoutAddr: this.o.defaultAddr, payoutScript: this.o.defaultScript, fallback: true,
      recentAchieved: [], winStart: 0, winCount: 0, pinned: false, probe: 0, probeBelow: 0,
      jobCache: null, lastDiffSent: -1, agent: '',
      send: (o: unknown) => { try { sock.write(JSON.stringify(o) + '\n') } catch {} },
    }
    this.conns.add(c)
    let buf = ''

    const handle = async (msg: any) => {
      if (msg.method === 'mining.configure') {
        const feats: string[] = msg.params?.[0] ?? []
        const result: Record<string, unknown> = {}
        if (feats.includes('version-rolling')) {
          const clientMask = parseInt(msg.params?.[1]?.['version-rolling.mask'] ?? 'ffffffff', 16) >>> 0
          c.versionMask = (clientMask & VERSION_ROLLING_MASK) >>> 0
          result['version-rolling'] = true
          result['version-rolling.mask'] = c.versionMask.toString(16).padStart(8, '0')
        }
        c.send({ id: msg.id, result, error: null })
      } else if (msg.method === 'mining.subscribe') {
        // param 0 is the miner's user-agent (e.g. "bosminer", "cgminer/4.12.0", "NiceHash/1.0").
        // Kept for the leaderboard miner-type tag; purely informational, never trusted for logic.
        c.agent = String(msg.params?.[0] ?? '').slice(0, 80)
        c.send({ id: msg.id, result: [[['mining.set_difficulty', 'hm'], ['mining.notify', 'hm']], c.extranonce1.toString('hex'), EXTRANONCE2_SIZE], error: null })
      } else if (msg.method === 'mining.authorize') {
        c.worker = String(msg.params?.[0] ?? 'anon')
        // Honor a "d=<diff>" password (MRR/cgminer convention) as the starting difficulty,
        // so a big ASIC isn't stuck submitting thousands of tiny shares at the default.
        const dm = /d=(\d+(?:\.\d+)?)/i.exec(String(msg.params?.[1] ?? ''))
        if (dm) { const d = Number(dm[1]); if (d >= 1) c.diff = d }
        try {
          const r = await this.o.resolvePayout(c.worker)
          c.payoutScript = r.script; c.payoutAddr = r.addr; c.fallback = r.fallback
        } catch { c.payoutScript = this.o.defaultScript; c.payoutAddr = this.o.defaultAddr; c.fallback = true }
        c.label = c.fallback ? c.worker : (c.worker.includes('.') ? c.worker.split('.').slice(1).join('.') : '')
        c.authorized = true
        c.jobCache = null
        c.winStart = Date.now()           // start the idle clock so a too-high diff can ease down
        this.agg(c).live++
        c.send({ id: msg.id, result: true, error: null })
        if (this.o.jm.current) this.sendJob(c, this.o.jm.current, true)
      } else if (msg.method === 'mining.suggest_difficulty') {
        const d = Number(msg.params?.[0]); if (d > 0) this.applyDiff(c, d, d > c.diff)
      } else if (msg.method === 'mining.submit') {
        const [, jobId, en2, ntimeHex, nonceHex, versionBitsHex] = msg.params
        const template = this.recent.get(jobId)
        if (!template) { if (c.authorized) this.agg(c).rejected++; c.send({ id: msg.id, result: false, error: [21, 'job not found', null] }); return }
        const job = this.jobForConn(c, template)
        const rolled = versionBitsHex != null
          ? (((job.versionBE & ~c.versionMask) >>> 0) | ((parseInt(versionBitsHex, 16) & c.versionMask) >>> 0)) >>> 0
          : undefined
        const res = validateShare(job, c.extranonce1, en2, parseInt(ntimeHex, 16), parseInt(nonceHex, 16), MAX_TARGET, rolled)
        const achieved = res.hashInt > 0n ? difficultyFromTarget(res.hashInt) : Number.MAX_VALUE
        const accept = acceptShare(c.recentAchieved, achieved, res.isBlock)
        const a = this.agg(c)
        if (accept) {
          a.accepted++
          c.recentAchieved.push(achieved)
          if (c.recentAchieved.length > 40) c.recentAchieved.shift()
          if (achieved > a.bestDiff) a.bestDiff = achieved
          if (achieved > this.bestDiff) this.bestDiff = achieved
          const now = Date.now()
          if (!a.firstShareAt) a.firstShareAt = now
          a.lastShareAt = now
          // Credit this share's PROVEN work, capped by the advertised diff: min(c.diff,
          // achieved). A rig honoring set_difficulty always proves ≥ c.diff, so it credits
          // exactly c.diff — the textbook Σ diff · 2³² / T estimate. A rig ignoring it gets
          // pinned (onShare) so c.diff tracks its real floor, and crediting the proven work
          // means a runaway advertised diff can never inflate the hashrate into PH/EH nonsense.
          const credit = Math.min(c.diff, achieved)
          const minute = Math.floor(now / BUCKET_MS)
          a.buckets.set(minute, (a.buckets.get(minute) ?? 0) + credit)
          for (const k of a.buckets.keys()) if (k < minute - KEEP_MIN) a.buckets.delete(k)
          this.onShare(c, achieved)
          this.retarget(c)
        } else a.rejected++
        c.send({ id: msg.id, result: accept, error: accept ? null : [20, res.reason ?? 'low difficulty share', null] })
        if (accept && res.isBlock && res.header && res.coinbaseRaw) {
          const hex = serializeBlock(res.header, res.coinbaseRaw, job.txsHex)
          const sub = await this.o.rpc.call('submitblock', [hex])
          const hash = blockHash(res.header)
          this.log(`  ★ BLOCK ${hash} @ height ${job.height} → ${c.payoutAddr} → submitblock=${sub === null ? 'ACCEPTED' : JSON.stringify(sub)}`)
          if (sub === null) { this.blocksFound++; this.o.onBlock?.(hash, job.height, c.payoutAddr) }
        }
      }
    }

    sock.on('data', d => {
      buf += d.toString()
      if (buf.length > 1_000_000) buf = buf.slice(-1_000_000) // guard against a runaway peer
      let i
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1)
        if (!line) continue
        let msg: any
        try { msg = JSON.parse(line) }
        catch { this.log('ignoring non-JSON line from', c.worker || 'peer', '→', line.slice(0, 60)); continue }
        handle(msg).catch(e => this.log('handler error:', (e as Error).message))
      }
    })
    sock.on('close', () => {
      this.conns.delete(c)
      if (c.authorized) { const a = this.workers.get(c.worker); if (a) a.live = Math.max(0, a.live - 1) }
    })
    sock.on('error', () => {})
  }
}
