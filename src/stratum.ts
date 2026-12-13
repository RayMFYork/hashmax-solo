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
// sends. That drives the reject rate to ~0 and makes the hashrate estimate accurate,
// while a real protocol mismatch still shows up as rejects (garbage shares).

import net from 'node:net'
import { randomBytes } from 'node:crypto'
import type { RpcClient } from './rpc.js'
import { serializeBlock, blockHash } from './block.js'
import { validateShare, type Job } from './validator.js'
import { JobManager, type Template } from './jobmanager.js'
import { prevhashToStratum, difficultyFromTarget, VERSION_ROLLING_MASK } from './stratum-encoding.js'

const WINDOW_MS = 600_000                        // hashrate / difficulty-tracking window
const MAX_TARGET = (1n << 256n) - 1n             // so validateShare always returns the hash + isBlock
const ACCEPT_FRACTION = 0.1                      // accept shares down to 10% of the miner's own difficulty

/** Follow-the-miner acceptance: accept any block, and any share at/above a floor that
 *  tracks the miner's own working difficulty (the minimum achieved difficulty of its
 *  recent shares). Before any share has landed the floor is ~0, so a genuine share is
 *  accepted and a garbage (mismatched-header) share — whose achieved difficulty is far
 *  below the miner's norm — is rejected. */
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
  worker: string; label: string; addr: string; fallback: boolean
  accepted: number; rejected: number; bestDiff: number; diff: number; hashrate: number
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
  accepted: number
  rejected: number
  bestDiff: number
  recentAchieved: number[]          // achieved difficulty of recent accepted shares
  recent: { t: number; d: number }[]// (time, credited difficulty) for the hashrate estimate
  connectedAt: number
  jobCache: { jobId: string; job: Job } | null
  lastDiffSent: number
  send: (o: unknown) => void
}

export class StratumServer {
  private server: net.Server
  private conns = new Set<Conn>()
  private recent = new Map<string, Template>() // jobId → template (small window)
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

  // Read the miner's own working difficulty from its recent shares (their minimum
  // achieved difficulty ≈ the threshold the miner submits at) and report that.
  private observedDiff(c: Conn): number {
    if (!c.recentAchieved.length) return 0
    let m = Infinity
    for (const d of c.recentAchieved) if (d < m) m = d
    return m
  }

  minerStats(): MinerStat[] {
    const now = Date.now()
    return [...this.conns].filter(c => c.authorized).map(c => {
      const cut = now - WINDOW_MS
      const recent = c.recent.filter(s => s.t >= cut)
      const windowStart = Math.max(cut, c.connectedAt)
      const elapsed = Math.max(1, (now - windowStart) / 1000)
      const hashrate = recent.reduce((a, s) => a + s.d, 0) * 2 ** 32 / elapsed
      return {
        worker: c.worker, label: c.label, addr: c.payoutAddr, fallback: c.fallback,
        accepted: c.accepted, rejected: c.rejected, bestDiff: c.bestDiff, diff: c.diff, hashrate,
      }
    })
  }

  private onConn(sock: net.Socket) {
    const c: Conn = {
      sock, extranonce1: randomBytes(4), diff: this.o.initialDiff ?? 1,
      versionMask: 0, authorized: false, worker: 'anon', label: '',
      payoutAddr: this.o.defaultAddr, payoutScript: this.o.defaultScript, fallback: true,
      accepted: 0, rejected: 0, bestDiff: 0, recentAchieved: [], recent: [], connectedAt: Date.now(),
      jobCache: null, lastDiffSent: -1,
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
        try {
          const r = await this.o.resolvePayout(c.worker)
          c.payoutScript = r.script; c.payoutAddr = r.addr; c.fallback = r.fallback
        } catch { c.payoutScript = this.o.defaultScript; c.payoutAddr = this.o.defaultAddr; c.fallback = true }
        c.label = c.fallback ? c.worker : (c.worker.includes('.') ? c.worker.split('.').slice(1).join('.') : '')
        c.authorized = true
        c.jobCache = null
        c.send({ id: msg.id, result: true, error: null })
        if (this.o.jm.current) this.sendJob(c, this.o.jm.current, true)
      } else if (msg.method === 'mining.suggest_difficulty') {
        const d = Number(msg.params?.[0]); if (d > 0) { c.diff = d; this.sendDifficulty(c) }
      } else if (msg.method === 'mining.submit') {
        const [, jobId, en2, ntimeHex, nonceHex, versionBitsHex] = msg.params
        const template = this.recent.get(jobId)
        if (!template) { c.rejected++; c.send({ id: msg.id, result: false, error: [21, 'job not found', null] }); return }
        const job = this.jobForConn(c, template)
        const rolled = versionBitsHex != null
          ? (((job.versionBE & ~c.versionMask) >>> 0) | ((parseInt(versionBitsHex, 16) & c.versionMask) >>> 0)) >>> 0
          : undefined
        // MAX_TARGET → validateShare always returns the hash + whether it's a block
        const res = validateShare(job, c.extranonce1, en2, parseInt(ntimeHex, 16), parseInt(nonceHex, 16), MAX_TARGET, rolled)
        const achieved = res.hashInt > 0n ? difficultyFromTarget(res.hashInt) : Number.MAX_VALUE
        // Accept any block, and any share at/above a floor that tracks the miner's own
        // difficulty. Before any share has landed the floor is tiny, so a genuine share
        // is accepted and a garbage (mismatched-header) share is not.
        const accept = acceptShare(c.recentAchieved, achieved, res.isBlock)
        if (accept) {
          c.accepted++
          c.recentAchieved.push(achieved)
          if (c.recentAchieved.length > 40) c.recentAchieved.shift()
          if (achieved > c.bestDiff) c.bestDiff = achieved
          if (achieved > this.bestDiff) this.bestDiff = achieved
          const now = Date.now()
          const credit = this.observedDiff(c) || achieved
          c.recent.push({ t: now, d: credit })
          const cut = now - WINDOW_MS
          while (c.recent.length && c.recent[0].t < cut) c.recent.shift()
          const tracked = Number((this.observedDiff(c) || c.diff).toPrecision(3))
          if (tracked > 0 && Math.abs(tracked - c.diff) / c.diff > 0.3) { c.diff = tracked; this.sendDifficulty(c) }
        } else c.rejected++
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
    sock.on('close', () => this.conns.delete(c))
    sock.on('error', () => {})
  }
}
