// accept-sim.ts — validates the follow-the-miner acceptance rule against realistic
// share streams (regtest can't reproduce the mainnet share-vs-network gap).
// A miner at threshold T submits shares with achieved difficulty T/U, U~Uniform(0,1],
// so achieved ≥ T with a heavy tail — exactly what a real ASIC sends.
import { acceptShare } from '../src/stratum.js'

let ok = 0, fail = 0
const check = (l: string, c: boolean) => { c ? ok++ : (fail++, console.log('  FAIL', l)) }

function runStream(threshold: (i: number) => number, n: number) {
  const window: number[] = []
  let accepted = 0, rejected = 0
  for (let i = 0; i < n; i++) {
    const achieved = threshold(i) / Math.max(1e-12, Math.random()) // Pareto, min ≈ T
    if (acceptShare(window, achieved, false)) { accepted++; window.push(achieved); if (window.length > 40) window.shift() }
    else rejected++
  }
  return { accepted, rejected, rate: rejected / (accepted + rejected) }
}

// 1. steady miner — reject rate must be ~0 (this was 50–65% with the old vardiff)
const s1 = runStream(() => 3000, 5000)
check(`steady miner reject rate ${(s1.rate * 100).toFixed(2)}% < 1%`, s1.rate < 0.01)

// 2. miner that steps its difficulty DOWN partway (5000 → 800)
const s2 = runStream(i => (i < 2000 ? 5000 : 800), 5000)
check(`stepping-down miner reject rate ${(s2.rate * 100).toFixed(2)}% < 2%`, s2.rate < 0.02)

// 3. miner that steps UP (800 → 6000)
const s3 = runStream(i => (i < 2000 ? 800 : 6000), 5000)
check(`stepping-up miner reject rate ${(s3.rate * 100).toFixed(2)}% < 1%`, s3.rate < 0.01)

// 4. once the miner's difficulty is established, garbage (mismatched-header) shares
//    — achieved far below its norm — are rejected (this is the signal a protocol bug gives)
const w: number[] = []
for (let i = 0; i < 40; i++) { const a = 3000 / Math.max(1e-12, Math.random()); if (acceptShare(w, a, false)) { w.push(a); if (w.length > 40) w.shift() } }
let gRej = 0; const gN = 500
for (let i = 0; i < gN; i++) if (!acceptShare(w, Math.random(), false)) gRej++
check(`garbage shares rejected ${(gRej / gN * 100).toFixed(1)}% > 95%`, gRej / gN > 0.95)

// 5. a found block is always accepted, even with an odd achieved value
check('block always accepted', acceptShare([3000, 3000], 0.0001, true) === true)

// 6. the very first share (no history) is accepted — bootstrap
check('first legit share accepted', acceptShare([], 3000, false) === true)

console.log(`\n${ok} passed, ${fail} failed`)
process.exit(fail === 0 ? 0 : 1)
