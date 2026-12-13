// merkle.ts — Bitcoin/BCH merkle tree over txids (clean-room).
//
// Leaves are txids in internal (little-endian) 32-byte order. The tree pairs
// adjacent nodes and double-SHA256s the concatenation; an odd node at any level
// is paired with a duplicate of itself. (No SegWit → one plain txid tree.)

import { dsha256 } from './bytes.js'

export function merkleRoot(leavesLE: Buffer[]): Buffer {
  if (leavesLE.length === 0) throw new Error('merkleRoot: no leaves')
  let level = leavesLE.slice()
  while (level.length > 1) {
    const next: Buffer[] = []
    for (let i = 0; i < level.length; i += 2) {
      const a = level[i]
      const b = i + 1 < level.length ? level[i + 1] : level[i] // duplicate last if odd
      next.push(dsha256(Buffer.concat([a, b])))
    }
    level = next
  }
  return level[0]
}

/**
 * Stratum merkle branch for the coinbase (leaf index 0): the sibling hashes a
 * miner needs to fold its reconstructed coinbase txid up to the root. Because the
 * coinbase is always the left-most leaf, it is always the left input at every
 * level, so the fold is unambiguous.
 */
export function coinbaseMerkleBranch(leavesLE: Buffer[]): Buffer[] {
  const branch: Buffer[] = []
  let level = leavesLE.slice()
  let index = 0
  while (level.length > 1) {
    const sibling = (index ^ 1) < level.length ? level[index ^ 1] : level[index]
    branch.push(sibling)
    const next: Buffer[] = []
    for (let i = 0; i < level.length; i += 2) {
      const a = level[i]
      const b = i + 1 < level.length ? level[i + 1] : level[i]
      next.push(dsha256(Buffer.concat([a, b])))
    }
    level = next
    index >>= 1
  }
  return branch
}

/** Fold a coinbase txid up through a branch to reproduce the root (what a miner does). */
export function applyCoinbaseBranch(coinbaseLE: Buffer, branch: Buffer[]): Buffer {
  let h = coinbaseLE
  for (const sib of branch) h = dsha256(Buffer.concat([h, sib])) // coinbase is always left
  return h
}
