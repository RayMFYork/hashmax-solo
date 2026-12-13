// jobmanager.ts — turns the node's getblocktemplate into a shareable template and
// tracks tip changes. The coinbase is NOT baked in here: it depends on the miner's
// payout address (ckpool-solo style, username = address), so the server asks for a
// per-address job via jobFor(). The merkle branch is coinbase-independent, so it is
// shared across every address on the same template.

import type { RpcClient } from './rpc.js'
import { buildCoinbaseParts } from './coinbase.js'
import { coinbaseMerkleBranch } from './merkle.js'
import { targetFromBits } from './block.js'
import type { Job } from './validator.js'

export const EXTRANONCE2_SIZE = 4

export interface Template {
  jobId: string
  height: number
  coinbaseValue: bigint
  prevHashBE: string
  bits: string
  ntime: number
  versionBE: number
  networkTarget: bigint
  txsHex: string[]
  merkleBranch: Buffer[]
}

export class JobManager {
  current: Template | null = null
  private seq = 0
  constructor(
    private rpc: RpcClient,
    private feeScript: Buffer,
    private feeBps: number,
    private extranonce1Size = 4,
    private tag = '/HashMax Solo/',
  ) {}

  /** Pull a fresh template and note whether the tip changed. We only mint a NEW job
   *  (new jobId) when the tip actually changes — otherwise a miner's in-flight job
   *  would be rotated out from under it and its shares rejected as "job not found". */
  async refresh(): Promise<{ template: Template; newTip: boolean }> {
    const t = await this.rpc.call('getblocktemplate', [{ rules: [] }])
    const newTip = !this.current || this.current.prevHashBE !== t.previousblockhash
    if (!newTip && this.current) return { template: this.current, newTip: false }
    const txHashesLE = t.transactions.map((x: any) => Buffer.from(x.txid ?? x.hash, 'hex').reverse())
    const branch = coinbaseMerkleBranch([Buffer.alloc(32), ...txHashesLE]) // coinbase-independent
    const template: Template = {
      jobId: (++this.seq).toString(16),
      height: t.height,
      coinbaseValue: BigInt(t.coinbasevalue),
      prevHashBE: t.previousblockhash,
      bits: t.bits,
      ntime: t.curtime,
      versionBE: t.version,
      networkTarget: targetFromBits(t.bits),
      txsHex: t.transactions.map((x: any) => x.data),
      merkleBranch: branch,
    }
    this.current = template
    return { template, newTip }
  }

  /** Build a Job whose coinbase pays `payoutScript` 99.5% + our fee 0.5%. */
  jobFor(template: Template, payoutScript: Buffer): Job {
    const parts = buildCoinbaseParts({
      height: template.height, coinbaseValue: template.coinbaseValue,
      minerScript: payoutScript, feeScript: this.feeScript, feeRateBps: this.feeBps,
      extranonce1Size: this.extranonce1Size, extranonce2Size: EXTRANONCE2_SIZE, tag: Buffer.from(this.tag),
    })
    return {
      jobId: template.jobId, height: template.height,
      coinb1: parts.coinb1, coinb2: parts.coinb2, merkleBranch: template.merkleBranch,
      versionBE: template.versionBE, prevHashBE: template.prevHashBE, bits: template.bits, ntime: template.ntime,
      networkTarget: template.networkTarget, txsHex: template.txsHex,
    }
  }
}
