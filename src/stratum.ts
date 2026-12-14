// stratum.ts — continuous multi-miner Stratum v1 server, ckpool-solo style.
//
// Each connection's worker username is resolved to a payout address (valid CashAddr
// → pay it, otherwise the node's default), so every miner's coinbase pays their own
// address with our 0.5% fee split.
//
// Difficulty: for SOLO mining a share is just a heartbeat — only the network target
// matters for a block. So instead of a vardiff that fights the miner (and rejects
// everything it submits below an ever-rising target), we FOLLOW the miner: we accept
// any genuine share and read the miner's own working difficulty off the shares it
// sends. Reject rate → ~0, hashrate estimate accurate, and a real protocol mismatch
// still shows up as rejects (garbage shares).
//
// Stats are aggregated per WORKER (keyed by username) and survive disconnects, so the
// dashboard can show rolling 5m / 10m / 1h / 24h hashrate and mark a rig online/offline
// instead of flickering a row in and out on every reconnect.

import net from 'node:net'
import { randomBytes } from 'node:crypto'
import type { RpcClient } from './rpc.js'
import { serializeBlock, blockHash } from './block.js'
import { validateShare, type Job } from './validator.js'
import { JobManager, type Template } from './jobmanager.js'
import { prevhashToStratum, difficultyFromTarget, VERSION_ROLLING_MASK } from './stratum-encoding.js'

const MAX_TARGET = (1n << 256n) - 1n             // so validateShare always returns the hash + isBlock
const ACCEPT_FRACTION = 0.1                      // accept shares down to 10% of the miner's own difficulty
const BUCKET_MS = 60_000                         // one stats bucket per minute
const KEEP_MIN = 1500                            // keep ~25h of buckets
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
  vardiff?: boolean                 // kept for callers; difficulty now follows the miner either way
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
  hashrate: Record<string, number>  // keyed by WINDOWS[].key
}

// Per-worker aggregate, keyed by worker username; survives reconnects.
interface WorkerAgg {
  worker: string; label: string; addr: string; fallback: boolean
  live: number                       // number of live authorized connections
  accepted: number; rejected: number; bestDiff: number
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
  jobCache: { jobId: string; job: Job } | null
  lastDiffSent: number
  send: (o: unknown) => void
}

export class StratumServer {
  private server: net.Server
  private conns = new Set<Conn>()
  private recent = new Map<string, Template>() // jobId → template (small window)
  private workers = new Map<string, WorkerAgg>() // worker username → aggregate
  private timer: NodeJS.Timeout | null = null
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
  }
  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer)
    for (const c of this.conns) c.sock.destroy()
    await new Promise<void>(r => this.server.close(() => r()))
  }

  private remember(t: Template) {
    this.recent.set(t.jobId, t)
    if (this.recent.size > 8) this.recent.delete(this.recent.keys().next().value as string)
  }

  private async tick() {
    const { template, newTip } = await this.o.jm.refresh()
    this.remember(template)
    if (newTip) {
      this.log(`new tip → job ${template.jobId} @ height ${template.height} (${this.minerCount} miners)`)
      for (const c of this.conns) if (c.authorized) this.sendJob(c, template, true)
    }
  }

  private agg(c: Conn): WorkerAgg {
    let a = this.workers.get(c.worker)
    if (!a) {
      a = { worker: c.worker, label: c.label, addr: c.payoutAddr, fallback: c.fallback, live: 0, accepted: 0, rejected: 0, bestDiff: 0, firstShareAt: 0, lastShareAt: 0, buckets: new Map() }
      this.workers.set(c.worker, a)
    }
    a.label = c.label; a.addr = c.payoutAddr; a.fallback = c.fallback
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

  // The miner's own working difficulty ≈ the minimum achieved difficulty of its shares.
  private observedDiff(c: Conn): number {
    if (!c.recentAchieved.length) return 0
    let m = Infinity
    for (const d of c.recentAchieved) if (d < m) m = d
    return m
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

  minerStats(): MinerStat[] {
    const now = Date.now()
    const out: MinerStat[] = []
    for (const a of this.workers.values()) {
      if (a.live === 0 && a.lastShareAt && now - a.lastShareAt > 86400_000) continue // drop >24h idle
      const hashrate: Record<string, number> = {}
      for (const w of WINDOWS) hashrate[w.key] = this.hashrateOver(a, w.sec)
      out.push({ worker: a.worker, label: a.label, addr: a.addr, fallback: a.fallback, online: a.live > 0, accepted: a.accepted, rejected: a.rejected, bestDiff: a.bestDiff, hashrate })
    }
    return out.sort((x, y) => (Number(y.online) - Number(x.online)) || (y.hashrate['5m'] - x.hashrate['5m']))
  }

  private onConn(sock: net.Socket) {
    const c: Conn = {
      sock, extranonce1: randomBytes(4), diff: this.o.initialDiff ?? 1,
      versionMask: 0, authorized: false, worker: 'anon', label: '',
      payoutAddr: this.o.defaultAddr, payoutScript: this.o.defaultScript, fallback: true,
      recentAchieved: [], jobCache: null, lastDiffSent: -1,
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
        c.send({ id: msg.id, result: [[['mining.set_difficulty', 'hm'], ['mining.notify', 'hm']], c.extranonce1.toString('hex'), 4], error: null })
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
        this.agg(c).live++
        c.send({ id: msg.id, result: true, error: null })
        if (this.o.jm.current) this.sendJob(c, this.o.jm.current, true)
      } else if (msg.method === 'mining.suggest_difficulty') {
        const d = Number(msg.params?.[0]); if (d > 0) { c.diff = d; this.sendDifficulty(c) }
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
          const credit = this.observedDiff(c) || achieved
          const minute = Math.floor(now / BUCKET_MS)
          a.buckets.set(minute, (a.buckets.get(minute) ?? 0) + credit)
          for (const k of a.buckets.keys()) if (k < minute - KEEP_MIN) a.buckets.delete(k)
          const tracked = Number((this.observedDiff(c) || c.diff).toPrecision(3))
          if (tracked > 0 && Math.abs(tracked - c.diff) / c.diff > 0.3) { c.diff = tracked; this.sendDifficulty(c) }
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
