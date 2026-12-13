// selftest.ts — offline self-test for the coinbase + merkle core.
// Run: npx tsx src/selftest.ts   (exit 0 = all passed)
//
// This proves internal consistency and the fee-split arithmetic. The real
// correctness gate (M1) is `submitblock` returning null on regtest — that comes
// next, once the template manager + RPC are wired.

import { bip34Height, dsha256 } from './bytes.js'
import { buildCoinbaseParts, assembleCoinbase, txidLE, splitValue } from './coinbase.js'
import { merkleRoot, coinbaseMerkleBranch, applyCoinbaseBranch } from './merkle.js'

let ok = 0, fail = 0
function check(label: string, cond: boolean) {
  if (cond) ok++
  else { fail++; console.log(`FAIL  ${label}`) }
}

// ── BIP34 height vectors ──────────────────────────────────────────────────────
check('height 1 -> 0101', bip34Height(1).toString('hex') === '0101')
check('height 800000 -> 0300350c', bip34Height(800000).toString('hex') === '0300350c')
check('height 129 -> 028100 (positive sign pad)', bip34Height(129).toString('hex') === '028100')

// ── Fee split (integer math, miner-favorable) ─────────────────────────────────
{
  const v = 312_500_000n // 3.125 BCH subsidy, sats
  const s = splitValue(v, 50, true)
  check('fee 0.50% of 3.125 BCH = 1,562,500 sat', s.feeValue === 1_562_500n)
  check('miner = value - fee', s.minerValue === 310_937_500n)
  check('miner + fee == value (no sats lost)', s.minerValue + s.feeValue === v)
  // odd value → floor favors miner, still conserves
  const o = splitValue(312_500_123n, 50, true)
  check('odd value conserves exactly', o.minerValue + o.feeValue === 312_500_123n)
  check('no fee when feeScript absent', splitValue(v, 50, false).feeValue === 0n)
}

// ── Coinbase build + round-trip parse ─────────────────────────────────────────
const minerScript = Buffer.from('76a914cb481232299cd5743151ac4b2d63ae198e7bb0a988ac', 'hex')
const feeScript = Buffer.from('76a914000000000000000000000000000000000000000088ac', 'hex')
const value = 312_500_000n
const tag = Buffer.from('/HashMax/')
const parts = buildCoinbaseParts({
  height: 800123, coinbaseValue: value, minerScript, feeScript, feeRateBps: 50,
  extranonce1Size: 4, extranonce2Size: 4, tag,
})
check('parts.feeValue = 1,562,500', parts.feeValue === 1_562_500n)
check('parts.minerValue = 310,937,500', parts.minerValue === 310_937_500n)

const en1 = Buffer.from('deadbeef', 'hex')
const en2 = Buffer.from('01020304', 'hex')
const raw = assembleCoinbase(parts.coinb1, en1, en2, parts.coinb2)

let i = 0
check('tx version 2', raw.readUInt32LE(i) === 2); i += 4
check('single input', raw[i] === 1); i += 1
check('null prevout', raw.subarray(i, i + 32).equals(Buffer.alloc(32, 0))); i += 32
check('prevout index ffffffff', raw.subarray(i, i + 4).toString('hex') === 'ffffffff'); i += 4
const ssLen = raw[i]; i += 1
const ss = raw.subarray(i, i + ssLen); i += ssLen
check('scriptSig = height+en1+en2+tag',
  ss.equals(Buffer.concat([bip34Height(800123), en1, en2, tag])))
check('scriptSig starts with BIP34 height',
  ss.subarray(0, bip34Height(800123).length).equals(bip34Height(800123)))
check('sequence ffffffff', raw.subarray(i, i + 4).toString('hex') === 'ffffffff'); i += 4
check('two outputs (miner + fee)', raw[i] === 2); i += 1
const o1v = raw.readBigUInt64LE(i); i += 8
const o1l = raw[i]; i += 1; const o1s = raw.subarray(i, i + o1l); i += o1l
check('output0 value == miner', o1v === 310_937_500n)
check('output0 script == minerScript', o1s.equals(minerScript))
const o2v = raw.readBigUInt64LE(i); i += 8
const o2l = raw[i]; i += 1; const o2s = raw.subarray(i, i + o2l); i += o2l
check('output1 value == fee', o2v === 1_562_500n)
check('output1 script == feeScript', o2s.equals(feeScript))
check('locktime 0', raw.subarray(i, i + 4).toString('hex') === '00000000'); i += 4
check('fully consumed (no trailing bytes)', i === raw.length)
check('extranonce sits between the halves',
  raw.subarray(parts.coinb1.length, parts.coinb1.length + 8).toString('hex') === 'deadbeef01020304')

// ── Merkle tree + coinbase branch ─────────────────────────────────────────────
const cbTxid = txidLE(raw)
check('single-tx root == coinbase txid', merkleRoot([cbTxid]).equals(cbTxid))
const t1 = dsha256(Buffer.from('aa', 'hex'))
const t2 = dsha256(Buffer.from('bb', 'hex'))
const t3 = dsha256(Buffer.from('cc', 'hex'))
check('two-leaf root == dsha256(a||b)',
  merkleRoot([t1, t2]).equals(dsha256(Buffer.concat([t1, t2]))))
const man3 = dsha256(Buffer.concat([
  dsha256(Buffer.concat([t1, t2])),
  dsha256(Buffer.concat([t3, t3])), // odd → duplicate last
]))
check('three-leaf root (odd duplicates last)', merkleRoot([t1, t2, t3]).equals(man3))

for (const extra of [[], [t1], [t1, t2], [t1, t2, t3]]) {
  const leaves = [cbTxid, ...extra]
  const branch = coinbaseMerkleBranch(leaves)
  check(`coinbase branch folds to root (${leaves.length} txs)`,
    applyCoinbaseBranch(cbTxid, branch).equals(merkleRoot(leaves)))
}

console.log(`\n${ok} passed, ${fail} failed`)
process.exit(fail === 0 ? 0 : 1)
