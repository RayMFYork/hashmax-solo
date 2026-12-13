// coinbase.ts — BCH coinbase transaction builder (clean-room).
//
// Builds the coinbase split into Stratum coinb1/coinb2 halves, with the
// extranonce inserted between them:
//
//     full coinbase = coinb1 + extranonce1 + extranonce2 + coinb2
//
// scriptSig layout = <BIP34 height push> + extranonce1 + extranonce2 + <tag>
//
// BCH specifics: NO SegWit — no witness data and no witness-commitment output.
// Our one addition over a plain solo coinbase is the fee split: two outputs,
// (coinbaseValue - fee) to the miner and `fee` to our fee address, where
// fee = floor(coinbaseValue * feeRateBps / 10000). Integer math only — no floats
// touch satoshi values — so not a single sat is lost or conjured.

import { u32le, u64le, varint, dsha256, bip34Height } from './bytes.js'

export interface CoinbaseParams {
  height: number
  coinbaseValue: bigint          // satoshis (subsidy + fees), from getblocktemplate
  minerScript: Buffer            // scriptPubKey paying the miner (their address)
  feeScript?: Buffer | null      // scriptPubKey paying our fee address (omit → no fee)
  feeRateBps?: number            // fee in basis points; 50 = 0.50%
  extranonce1Size: number
  extranonce2Size: number
  tag?: Buffer                   // optional coinbase tag bytes (after the extranonce)
  txVersion?: number
}

export interface CoinbaseParts {
  coinb1: Buffer
  coinb2: Buffer
  minerValue: bigint
  feeValue: bigint
}

/** Compute the fee split with integer (floor) math, miner-favorable on rounding. */
export function splitValue(coinbaseValue: bigint, feeRateBps: number, hasFeeScript: boolean): { minerValue: bigint; feeValue: bigint } {
  const feeValue = hasFeeScript && feeRateBps > 0
    ? (coinbaseValue * BigInt(feeRateBps)) / 10000n
    : 0n
  return { minerValue: coinbaseValue - feeValue, feeValue }
}

/** Build the Stratum coinb1/coinb2 halves for mining.notify. */
export function buildCoinbaseParts(p: CoinbaseParams): CoinbaseParts {
  const txVersion = p.txVersion ?? 2
  const tag = p.tag ?? Buffer.alloc(0)
  const feeBps = p.feeRateBps ?? 0
  const { minerValue, feeValue } = splitValue(p.coinbaseValue, feeBps, !!p.feeScript)

  const heightPush = bip34Height(p.height)
  const scriptSigLen = heightPush.length + p.extranonce1Size + p.extranonce2Size + tag.length

  // coinb1: up to (and including) the BIP34 height push. The extranonce follows.
  const coinb1 = Buffer.concat([
    u32le(txVersion),
    varint(1),                              // input count
    Buffer.alloc(32, 0),                    // prevout hash (null)
    Buffer.from([0xff, 0xff, 0xff, 0xff]),  // prevout index
    varint(scriptSigLen),                   // scriptSig length
    heightPush,
  ])

  // outputs: miner, then fee (if any)
  const outs: Buffer[] = [
    Buffer.concat([u64le(minerValue), varint(p.minerScript.length), p.minerScript]),
  ]
  if (feeValue > 0n && p.feeScript) {
    outs.push(Buffer.concat([u64le(feeValue), varint(p.feeScript.length), p.feeScript]))
  }

  // coinb2: rest of scriptSig (tag) + sequence + outputs + locktime.
  const coinb2 = Buffer.concat([
    tag,
    Buffer.from([0xff, 0xff, 0xff, 0xff]),  // sequence
    varint(outs.length),                    // output count
    ...outs,
    Buffer.alloc(4, 0),                     // locktime
  ])

  return { coinb1, coinb2, minerValue, feeValue }
}

export function assembleCoinbase(coinb1: Buffer, en1: Buffer, en2: Buffer, coinb2: Buffer): Buffer {
  return Buffer.concat([coinb1, en1, en2, coinb2])
}

/** txid in internal (little-endian) byte order — the form used by the merkle tree. */
export function txidLE(rawTx: Buffer): Buffer {
  return dsha256(rawTx)
}
