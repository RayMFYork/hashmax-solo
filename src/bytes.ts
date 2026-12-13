// bytes.ts — low-level Bitcoin/BCH wire-format serialization.
// Clean-room: implemented from the consensus serialization rules, not from any
// other project's source.

import { createHash } from 'node:crypto'

export function u32le(n: number): Buffer {
  const b = Buffer.alloc(4)
  b.writeUInt32LE(n >>> 0, 0)
  return b
}

export function u64le(n: bigint): Buffer {
  const b = Buffer.alloc(8)
  b.writeBigUInt64LE(n, 0)
  return b
}

/** CompactSize / varint encoding. */
export function varint(n: number | bigint): Buffer {
  const v = BigInt(n)
  if (v < 0n) throw new Error('varint: negative')
  if (v < 0xfdn) return Buffer.from([Number(v)])
  if (v <= 0xffffn) { const b = Buffer.alloc(3); b[0] = 0xfd; b.writeUInt16LE(Number(v), 1); return b }
  if (v <= 0xffffffffn) { const b = Buffer.alloc(5); b[0] = 0xfe; b.writeUInt32LE(Number(v), 1); return b }
  const b = Buffer.alloc(9); b[0] = 0xff; b.writeBigUInt64LE(v, 1); return b
}

export function sha256(b: Buffer): Buffer {
  return createHash('sha256').update(b).digest()
}

/** Double SHA-256, as used for txids, block hashes and the merkle tree. */
export function dsha256(b: Buffer): Buffer {
  return sha256(sha256(b))
}

/** Minimal CScript number encoding for a non-negative integer (BIP34 height). */
export function scriptNum(n: number): Buffer {
  if (n < 0) throw new Error('scriptNum: negative')
  if (n === 0) return Buffer.alloc(0)
  const out: number[] = []
  let v = n
  while (v > 0) { out.push(v & 0xff); v = Math.floor(v / 256) }
  if (out[out.length - 1] & 0x80) out.push(0x00) // keep unambiguously positive
  return Buffer.from(out)
}

/** BIP34 coinbase height push: <push-length><scriptNum(height)>. */
export function bip34Height(height: number): Buffer {
  const enc = scriptNum(height)
  return Buffer.concat([Buffer.from([enc.length]), enc])
}
