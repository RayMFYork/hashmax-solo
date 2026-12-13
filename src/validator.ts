// validator.ts — reconstruct a submitted share and decide: valid share? block?
// The Job here is SHARED across connections (coinb1/coinb2/branch depend only on
// the template + payout, not on the per-connection extranonce1), so extranonce1
// and the per-connection share target are passed in at validation time.

import { dsha256 } from './bytes.js'
import { applyCoinbaseBranch } from './merkle.js'
import { buildHeader, headerHashInt, type HeaderBase } from './block.js'

export interface Job {
  jobId: string
  height: number
  coinb1: Buffer
  coinb2: Buffer
  merkleBranch: Buffer[]
  versionBE: number
  prevHashBE: string
  bits: string
  ntime: number
  networkTarget: bigint
  txsHex: string[]
}

export interface ShareResult {
  valid: boolean
  isBlock: boolean
  hashInt: bigint      // PoW value of the submitted header (for best-share tracking)
  header?: Buffer
  coinbaseRaw?: Buffer
  reason?: string
}

export function validateShare(
  job: Job,
  extranonce1: Buffer,
  extranonce2Hex: string,
  ntime: number,
  nonce: number,
  shareTarget: bigint,
  versionOverride?: number,
): ShareResult {
  const coinbaseRaw = Buffer.concat([job.coinb1, extranonce1, Buffer.from(extranonce2Hex, 'hex'), job.coinb2])
  const root = applyCoinbaseBranch(dsha256(coinbaseRaw), job.merkleBranch)
  const base: HeaderBase = { version: versionOverride ?? job.versionBE, prevHashBE: job.prevHashBE, merkleRootLE: root, ntime, bits: job.bits }
  const header = buildHeader(base, nonce)
  const h = headerHashInt(header)
  if (h > shareTarget) return { valid: false, isBlock: false, hashInt: h, reason: 'hash above share target' }
  return { valid: true, isBlock: h <= job.networkTarget, hashInt: h, header, coinbaseRaw }
}
