// jobmanager.ts — turns the node's getblocktemplate into a shareable Stratum job
// and tracks tip changes so the server knows when to push clean_jobs.

import type { RpcClient } from './rpc.js'
import { buildCoinbaseParts } from './coinbase.js'
import { coinbaseMerkleBranch } from './merkle.js'
import { targetFromBits } from './block.js'
import type { Job } from './validator.js'

export const EXTRANONCE2_SIZE = 4

export class JobManager {
  current: Job | null = null
  private seq = 0
  constructor(
    private rpc: RpcClient,
    private minerScript: Buffer,
    private feeScript: Buffer,
    private feeBps: number,
    private extranonce1Size = 4,
    private tag = '/HashMax Solo/',
  ) {}

  /** Pull a fresh template and build the shared job. Returns whether the tip changed. */
  async refresh(): Promise<{ job: Job; newTip: boolean }> {
    const t = await this.rpc.call('getblocktemplate', [{ rules: [] }])
    const newTip = !this.current || this.current.prevHashBE !== t.previousblockhash
    const parts = buildCoinbaseParts({
      height: t.height, coinbaseValue: BigInt(t.coinbasevalue),
      minerScript: this.minerScript, feeScript: this.feeScript, feeRateBps: this.feeBps,
      extranonce1Size: this.extranonce1Size, extranonce2Size: EXTRANONCE2_SIZE, tag: Buffer.from(this.tag),
    })
    const txHashesLE = t.transactions.map((x: any) => Buffer.from(x.txid ?? x.hash, 'hex').reverse())
    const branch = coinbaseMerkleBranch([Buffer.alloc(32), ...txHashesLE]) // branch is coinbase-independent
    const job: Job = {
      jobId: (++this.seq).toString(16),
      height: t.height,
      coinb1: parts.coinb1, coinb2: parts.coinb2, merkleBranch: branch,
      versionBE: t.version, prevHashBE: t.previousblockhash, bits: t.bits, ntime: t.curtime,
      networkTarget: targetFromBits(t.bits), txsHex: t.transactions.map((x: any) => x.data),
    }
    this.current = job
    return { job, newTip }
  }
}
