// stratum.ts — continuous multi-miner Stratum v1 server.
//
// Starts a job-refresh loop against the node, keeps per-connection extranonce1 +
// difficulty (vardiff), broadcasts fresh jobs with clean_jobs on a new tip, and on
// a winning submit assembles the full block and submitblock's it.

import net from 'node:net'
import { randomBytes } from 'node:crypto'
import type { RpcClient } from './rpc.js'
import { serializeBlock, blockHash } from './block.js'
import { validateShare, type Job } from './validator.js'
import { JobManager, EXTRANONCE2_SIZE } from './jobmanager.js'
import { prevhashToStratum, targetFromDifficulty, VERSION_ROLLING_MASK } from './stratum-encoding.js'

export interface StratumOpts {
  rpc: RpcClient
  jm: JobManager
  port: number
  host?: string
  initialDiff?: number
  vardiff?: boolean          // false → share target = network target (regtest)
  pollMs?: number
  targetShareSec?: number
  onBlock?: (hash: string, height: number) => void
  log?: (...a: unknown[]) => void
}

const hex4 = (n: number) => Buffer.from([(n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff]).toString('hex')

interface Conn {
  sock: net.Socket
  extranonce1: Buffer
  diff: number
  shareTarget: bigint
  versionMask: number
  authorized: boolean
  lastDiffSent: number
  shareTimes: number[]
  send: (o: unknown) => void
}

export class StratumServer {
  private server: net.Server
  private conns = new Set<Conn>()
  private recent = new Map<string, Job>() // jobId → job (small window)
  private timer: NodeJS.Timeout | null = null
  constructor(private o: StratumOpts) {
    this.server = net.createServer(s => this.onConn(s))
  }
  blocksFound = 0
  private log(...a: unknown[]) { (this.o.log ?? console.log)(...a) }
  get minerCount(): number { return this.conns.size }
  get currentHeight(): number | null { return this.o.jm.current?.height ?? null }

  async start(): Promise<void> {
    await new Promise<void>(r => this.server.listen(this.o.port, this.o.host ?? '0.0.0.0', () => r()))
    try { const { job } = await this.o.jm.refresh(); this.remember(job) }
    catch (e) { this.log('node not ready for templates yet (syncing?):', (e as Error).message) }
    this.timer = setInterval(() => this.tick().catch(e => this.log('waiting for node:', (e as Error).message)), this.o.pollMs ?? 3000)
  }
  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer)
    for (const c of this.conns) c.sock.destroy()
    await new Promise<void>(r => this.server.close(() => r()))
  }

  private remember(job: Job) {
    this.recent.set(job.jobId, job)
    if (this.recent.size > 8) this.recent.delete(this.recent.keys().next().value as string)
  }

  private async tick() {
    const { job, newTip } = await this.o.jm.refresh()
    this.remember(job)
    if (newTip) { this.log(`new tip → job ${job.jobId} @ height ${job.height} (${this.conns.size} miners)`); for (const c of this.conns) if (c.authorized) this.sendJob(c, job, true) }
  }

  private shareTargetFor(c: Conn, job: Job): bigint {
    return this.o.vardiff === false ? job.networkTarget : targetFromDifficulty(c.diff)
  }

  private sendJob(c: Conn, job: Job, clean: boolean) {
    c.shareTarget = this.shareTargetFor(c, job)
    if (c.diff !== c.lastDiffSent) { c.send({ id: null, method: 'mining.set_difficulty', params: [c.diff] }); c.lastDiffSent = c.diff }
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
    if (Math.abs(next - c.diff) / c.diff > 0.2) { c.diff = Number(next.toPrecision(4)); this.log(`vardiff → ${c.diff}`) }
  }

  private onConn(sock: net.Socket) {
    const c: Conn = {
      sock, extranonce1: randomBytes(4), diff: this.o.initialDiff ?? 1, shareTarget: 0n,
      versionMask: 0, authorized: false, lastDiffSent: -1, shareTimes: [],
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
        c.send({ id: msg.id, result: [[['mining.set_difficulty', 'hm'], ['mining.notify', 'hm']], c.extranonce1.toString('hex'), EXTRANONCE2_SIZE], error: null })
      } else if (msg.method === 'mining.authorize') {
        c.authorized = true
        c.send({ id: msg.id, result: true, error: null })
        if (this.o.jm.current) this.sendJob(c, this.o.jm.current, true)
      } else if (msg.method === 'mining.suggest_difficulty') {
        const d = Number(msg.params?.[0]); if (d > 0) c.diff = d
      } else if (msg.method === 'mining.submit') {
        const [, jobId, en2, ntimeHex, nonceHex, versionBitsHex] = msg.params
        const job = this.recent.get(jobId)
        if (!job) { c.send({ id: msg.id, result: false, error: [21, 'job not found', null] }); return }
        const rolled = versionBitsHex != null
          ? (((job.versionBE & ~c.versionMask) >>> 0) | ((parseInt(versionBitsHex, 16) & c.versionMask) >>> 0)) >>> 0
          : undefined
        const r = validateShare(job, c.extranonce1, en2, parseInt(ntimeHex, 16), parseInt(nonceHex, 16), c.shareTarget, rolled)
        c.send({ id: msg.id, result: r.valid, error: r.valid ? null : [20, r.reason ?? 'rejected', null] })
        if (r.valid) this.vardiff(c)
        if (r.valid && r.isBlock && r.header && r.coinbaseRaw) {
          const hex = serializeBlock(r.header, r.coinbaseRaw, job.txsHex)
          const sub = await this.o.rpc.call('submitblock', [hex])
          const hash = blockHash(r.header)
          this.log(`  ★ BLOCK ${hash} @ height ${job.height} → submitblock=${sub === null ? 'ACCEPTED' : JSON.stringify(sub)}`)
          if (sub === null) { this.blocksFound++; this.o.onBlock?.(hash, job.height) }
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
