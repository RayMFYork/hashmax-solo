// stratum-encoding.ts — the fiddly Stratum v1 conventions real ASICs expect.

/** Reverse bytes within each 4-byte word (involutive). Used for the notify
 *  prevhash: pools send prevhash with each 32-bit word byte-swapped, and the
 *  miner swaps it back. Applying it twice is the identity, so one function
 *  serves both encode (server) and decode (miner). */
export function perWordByteSwap(buf: Buffer): Buffer {
  const out = Buffer.from(buf)
  for (let i = 0; i + 4 <= out.length; i += 4) out.subarray(i, i + 4).reverse()
  return out
}

// mining.notify prevhash: pools reverse each 4-byte word AND then reverse the
// whole 32 bytes (cgminer's per-word swab32 mapping header<->notify; NOMP's
// reverseByteOrder). The earlier version did only the per-word swap, which left
// the 8 words in reversed order — a real ASIC then hashes the wrong header and
// ~all its shares are rejected. Both steps are involutions, so decode is the
// same two steps in the opposite order.
export const prevhashToStratum = (prevHashBE: string) =>
  Buffer.from(perWordByteSwap(Buffer.from(prevHashBE, 'hex'))).reverse().toString('hex')
export const stratumToPrevhashBE = (stratumHex: string) =>
  perWordByteSwap(Buffer.from(stratumHex, 'hex').reverse()).toString('hex')

/** Difficulty-1 target (Bitcoin convention). shareTarget = DIFF1 / difficulty. */
export const DIFF1_TARGET = 0x00000000ffff0000000000000000000000000000000000000000000000000000n

export function targetFromDifficulty(diff: number): bigint {
  const SCALE = 1_000_000_000n
  const d = BigInt(Math.max(1, Math.round(diff * Number(SCALE))))
  return (DIFF1_TARGET * SCALE) / d
}

export function difficultyFromTarget(target: bigint): number {
  const SCALE = 1_000_000_000n
  return Number((DIFF1_TARGET * SCALE) / target) / Number(SCALE)
}

/** BIP320: the version bits a miner may roll for ASICBoost. */
export const VERSION_ROLLING_MASK = 0x1fffe000
