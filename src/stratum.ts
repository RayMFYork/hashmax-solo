// stratum.ts — continuous multi-miner Stratum v1 server, ckpool-solo style.
//
// Each connection's worker username is resolved to a payout address (valid CashAddr
// → pay it, otherwise the node's default), so every miner's coinbase pays their own
// address with our 0.5% fee split. Keeps per-connection extranonce1 + difficulty
// (vardiff), tracks per-worker accepted/rejected/best-share, broadcasts fresh jobs
// with clean_jobs on a new tip, and on a winning submit assembles + submits the block.

import net from 'node:net'
import { randomBytes } from 'node:crypto'
import type { RpcClient } from './rpc.js'
import { serializeBlock, blockHash } from './block.js'
import { validateShare, type Job } from './validator.js'
import { JobManager, type Template } from './jobmanager.js'
import { prevhashToStratum, targetFromDifficulty, difficultyFromTarget, VERSION_ROLLING_MASK } from './stratum-encoding.js'

const WINDOW_MS = 600_000 // hashrate estimate window

export interface PayoutResolution { addr: string; script: Buffer; fallback: boolean }

export interface StratumOpts {
  rpc: RpcClient
  jm: JobManager
  port: number
  host?: string
  initialDiff?: number
  vardiff?: boolean                 // false → share target = network target (regtest)
  pollMs?: number
  targetShareSec?: number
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
  diff: number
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
  recent: { t: number; d: number }[]
  connectedAt: number
  jobCache: { jobId: string; job: Job } | null
  lastDiffSent: number
  sentShareTarget: bigint   // share target the miner was last told (its current diff)
  prevShareTarget: bigint   // one step back, to absorb a diff change in flight
  shareTimes: number[]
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

  private shareTargetFor(c: Conn, job: Job): bigint {
    return this.o.vardiff === false ? job.networkTarget : targetFromDifficulty(c.diff)
  }

  // Tell the miner its current difficulty (if changed) and record the target we are
  // now grading against — keeping the previous one so a share found in the brief
  // window before the miner applies a new diff is still accepted.
  private tellDifficulty(c: Conn, networkTarget?: bigint) {
    const target = this.o.vardiff === false ? (networkTarget ?? c.sentShareTarget) : targetFromDifficulty(c.diff)
    if (target !== c.sentShareTarget) { c.prevShareTarget = c.sentShareTarget || target; c.sentShareTarget = target }
    if (c.diff !== c.lastDiffSent) { c.send({ id: null, method: 'mining.set_difficulty', params: [c.diff] }); c.lastDiffSent = c.diff }
  }

  private sendJob(c: Conn, t: Template, clean: boolean) {
    const job = this.jobForConn(c, t)
    this.tellDifficulty(c, job.networkTarget)
    c.send({ id: null, method: 'mining.notify', params: [
      job.jobId, prevhashToStratum(job.prevHashBE), job.coinb1.toString('hex'), job.coinb2.toString('hex'),
      job.merkleBranch.map(b => b.toString('hex')), hex4(job.versionBE), job.bits, hex4(job.ntime), clean,
    ] })
  }

  private vardiff(c: Conn) {
    if (this.o.vardiff === false) return
    const N = 10
    c.shareTimes.push(Date.now())
    if (c.shareTimes.length < N) return
    const span = (c.shareTimes[c.shareTimes.length - 1] - c.shareTimes[0]) / 1000
    c.shareTimes = []
    const targetSpan = (this.o.targetShareSec ?? 8) * (N - 1)
    if (span <= 0) return
    const next = Math.max(0.001, Math.min(c.diff * (targetSpan / span), c.diff * 4, 1e12))
    if (Math.abs(next - c.diff) / c.diff > 0.2) { c.diff = Number(next.toPrecision(4)); this.tellDifficulty(c); this.log(`vardiff ${c.worker} → ${c.diff}`) }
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
      accepted: 0, rejected: 0, bestDiff: 0, recent: [], connectedAt: Date.now(),
      jobCache: null, lastDiffSent: -1, sentShareTarget: 0n, prevShareTarget: 0n, shareTimes: [],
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
        const d = Number(msg.params?.[0]); if (d > 0) { c.diff = d; this.tellDifficulty(c) }
      } else if (msg.method === 'mining.submit') {
        const [, jobId, en2, ntimeHex, nonceHex, versionBitsHex] = msg.params
        const template = this.recent.get(jobId)
        if (!template) { c.rejected++; c.send({ id: msg.id, result: false, error: [21, 'job not found', null] }); return }
        const job = this.jobForConn(c, template)
        // grade against the difficulty the miner was actually told, and also accept
        // the previous one so an in-flight share during a diff change isn't rejected
        const sent = c.sentShareTarget > 0n ? c.sentShareTarget : this.shareTargetFor(c, job)
        const graded = c.prevShareTarget > sent ? c.prevShareTarget : sent
        const rolled = versionBitsHex != null
          ? (((job.versionBE & ~c.versionMask) >>> 0) | ((parseInt(versionBitsHex, 16) & c.versionMask) >>> 0)) >>> 0
          : undefined
        const r = validateShare(job, c.extranonce1, en2, parseInt(ntimeHex, 16), parseInt(nonceHex, 16), graded, rolled)
        if (r.valid) {
          c.accepted++
          const achieved = difficultyFromTarget(r.hashInt)
          if (achieved > c.bestDiff) c.bestDiff = achieved
          if (achieved > this.bestDiff) this.bestDiff = achieved
          const now = Date.now()
          c.recent.push({ t: now, d: c.diff })
          const cut = now - WINDOW_MS
          while (c.recent.length && c.recent[0].t < cut) c.recent.shift()
          this.vardiff(c)
        } else c.rejected++
        c.send({ id: msg.id, result: r.valid, error: r.valid ? null : [20, r.reason ?? 'rejected', null] })
        if (r.valid && r.isBlock && r.header && r.coinbaseRaw) {
          const hex = serializeBlock(r.header, r.coinbaseRaw, job.txsHex)
          const sub = await this.o.rpc.call('submitblock', [hex])
          const hash = blockHash(r.header)
          this.log(`  ★ BLOCK ${hash} @ height ${job.height} → ${c.payoutAddr} → submitblock=${sub === null ? 'ACCEPTED' : JSON.stringify(sub)}`)
          if (sub === null) { this.blocksFound++; this.o.onBlock?.(hash, job.height, c.payoutAddr) }
        }
      }
    }

    sock.on('data', d => {
      buf += d.toString()
      let i
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1)
        if (line) handle(JSON.parse(line)).catch(e => this.log('handler error:', (e as Error).message))
      }
    })
    sock.on('close', () => this.conns.delete(c))
    sock.on('error', () => {})
  }
}
