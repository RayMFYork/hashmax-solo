// block.ts — block header assembly, proof-of-work search, full-block serialization.
// Clean-room, from the 80-byte header format and the double-SHA256 PoW rule.

import { u32le, varint, dsha256 } from './bytes.js'

/** Big-endian display hex → internal little-endian bytes. */
export function hexLE(bigEndianHex: string): Buffer {
  return Buffer.from(bigEndianHex, 'hex').reverse()
}

export interface HeaderBase {
  version: number
  prevHashBE: string   // getblocktemplate.previousblockhash (big-endian hex)
  merkleRootLE: Buffer // internal LE, coinbase-first merkle root
  ntime: number
  bits: string         // compact nBits, big-endian hex (e.g. "207fffff")
}

export function buildHeader(b: HeaderBase, nonce: number): Buffer {
  return Buffer.concat([
    u32le(b.version),
    hexLE(b.prevHashBE),
    b.merkleRootLE,
    u32le(b.ntime),
    u32le(parseInt(b.bits, 16) >>> 0), // nBits stored little-endian
    u32le(nonce),
  ])
}

/** PoW value: dsha256(header) read as a little-endian 256-bit integer. */
export function headerHashInt(header: Buffer): bigint {
  return BigInt('0x' + Buffer.from(dsha256(header)).reverse().toString('hex'))
}

/** Display block hash (big-endian hex). */
export function blockHash(header: Buffer): string {
  return Buffer.from(dsha256(header)).reverse().toString('hex')
}

export function mineHeader(base: HeaderBase, target: bigint, maxNonce = 0xffffffff): { nonce: number; header: Buffer } | null {
  for (let nonce = 0; nonce <= maxNonce; nonce++) {
    const header = buildHeader(base, nonce)
    if (headerHashInt(header) <= target) return { nonce, header }
  }
  return null
}

/** Decode a compact nBits value (big-endian hex) to a 256-bit target. */
export function targetFromBits(bitsHex: string): bigint {
  const bits = parseInt(bitsHex, 16) >>> 0
  const exp = bits >>> 24
  const mant = BigInt(bits & 0x007fffff)
  return exp <= 3 ? mant >> BigInt(8 * (3 - exp)) : mant << BigInt(8 * (exp - 3))
}

/** Full serialized block: header + tx count + coinbase + the template's txs. */
export function serializeBlock(header: Buffer, coinbaseRaw: Buffer, txHex: string[]): string {
  return Buffer.concat([
    header,
    varint(1 + txHex.length),
    coinbaseRaw,
    ...txHex.map(h => Buffer.from(h, 'hex')),
  ]).toString('hex')
}
