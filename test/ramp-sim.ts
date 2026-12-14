// ramp-sim.ts — prove the auto-ramp converges the advertised difficulty to the target
// share cadence for rigs spanning 4 TH/s → 400 PH/s, off any starting diff, with no live
// node or sockets. We drive a tiny stand-in that mirrors StratumServer.retarget()'s math
// and model the miner as a Poisson share source at hashrate H against the advertised diff.

const TARGET_SHARE_SEC = 12
const RETARGET_SHARES = 8
const RETARGET_MS = 45_000
const RETARGET_UP = 16
const RETARGET_DOWN = 0.25
const VARDIFF_MIN = 1
const VARDIFF_MAX = 1e12
const TWO32 = 2 ** 32

// mirror of StratumServer.retarget(), operating on a plain conn-like object + a clock
interface C { diff: number; winStart: number; winCount: number; now: number }
function retarget(c: C) {
  const now = c.now
  if (c.winCount === 0) { c.winStart = now; c.winCount = 1; return }
  c.winCount++
  const span = (now - c.winStart) / 1000
  const enough = c.winCount >= RETARGET_SHARES || (c.winCount >= 2 && span >= RETARGET_MS / 1000)
  if (!enough) return
  const measured = Math.max(1e-6, span / Math.max(1, c.winCount - 1))
  const ratio = Math.min(RETARGET_UP, Math.max(RETARGET_DOWN, TARGET_SHARE_SEC / measured))
  const next = Math.min(VARDIFF_MAX, Math.max(VARDIFF_MIN, c.diff * ratio))
  c.winStart = now; c.winCount = 0
  if (Math.abs(next - c.diff) / c.diff > 0.15) c.diff = Number(next.toPrecision(4))
}

// mean seconds between shares for hashrate H (H/s) at difficulty d
const interval = (H: number, d: number) => (d * TWO32) / H

// deterministic exponential draw (fixed seed) so the test is reproducible
let seed = 1234567
const rand = () => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return (seed + 1) / 0x80000000 }
const expDraw = (mean: number) => -Math.log(rand()) * mean

// mirror of StratumServer.sweepDifficulty() for a single conn: ease a stuck-high diff down
function sweep(c: C) {
  const idle = c.now - c.winStart
  const trigger = (c.winCount === 1 && idle >= RETARGET_MS) || (c.winCount === 0 && idle >= 3 * RETARGET_MS)
  if (!trigger) return
  const next = Math.max(VARDIFF_MIN, c.diff * RETARGET_DOWN)
  c.winStart = c.now
  if (next < c.diff) c.diff = Number(next.toPrecision(4))
}

function simulate(name: string, H: number, startDiff: number): { ok: boolean; finalDiff: number; cadence: number; wallSec: number; maxRate: number } {
  const c: C = { diff: startDiff, winStart: 0, winCount: 0, now: 0 }
  let t = 0                               // ms
  let maxRate = 0                         // highest instantaneous shares/sec = flood proxy
  let nextShare = t + expDraw(interval(H, c.diff)) * 1000
  let nextSweep = t + RETARGET_MS         // poll-timer sweep (memoryless redraw on diff change)
  const END = 60 * 60_000                 // 1h cap
  let guard = 0
  while (t < END && guard++ < 500000) {
    if (nextShare <= nextSweep) {
      const dt = nextShare - t; if (dt > 0) maxRate = Math.max(maxRate, 1000 / dt)
      t = nextShare; c.now = t
      const before = c.diff
      retarget(c)
      nextShare = t + expDraw(interval(H, c.diff)) * 1000
      if (c.diff !== before) nextSweep = t + RETARGET_MS
    } else {
      t = nextSweep; c.now = t
      const before = c.diff
      sweep(c)
      nextSweep = t + RETARGET_MS
      if (c.diff !== before) nextShare = t + expDraw(interval(H, c.diff)) * 1000
    }
  }
  const cadence = interval(H, c.diff)                // final seconds/share
  const ok = cadence >= TARGET_SHARE_SEC / 3 && cadence <= TARGET_SHARE_SEC * 3
  return { ok, finalDiff: c.diff, cadence, wallSec: t / 1000, maxRate }
}

const fd = (d: number) => { const u = ['', 'k', 'M', 'G', 'T']; let i = 0; while (d >= 1000 && i < 4) { d /= 1000; i++ } return d.toFixed(2) + u[i] }
const fh = (h: number) => { const u = ['H', 'kH', 'MH', 'GH', 'TH', 'PH', 'EH']; let i = 0; while (h >= 1000 && i < 6) { h /= 1000; i++ } return h.toFixed(0) + ' ' + u[i] + '/s' }

const cases: { name: string; H: number; start: number }[] = [
  { name: 'Avalon nano 4 TH/s, default start', H: 4e12, start: 8192 },
  { name: 'S19 ~100 TH/s, default start', H: 100e12, start: 8192 },
  { name: 'S21 XP 250 TH/s, default start', H: 250e12, start: 8192 },
  { name: 'S21 XP 250 TH/s, diff-1 flood', H: 250e12, start: 1 },
  { name: 'S21 XP 250 TH/s, d=210000 (MRR)', H: 250e12, start: 210000 },
  { name: 'Rented 5 PH/s block-hunt, default', H: 5e15, start: 8192 },
  { name: 'Rented 400 PH/s, default start', H: 400e15, start: 8192 },
  { name: 'Overshot start: 50 TH/s at d=5e8', H: 50e12, start: 5e8 },
]

let pass = 0
for (const t of cases) {
  const r = simulate(t.name, t.H, t.start)
  const status = r.ok ? 'PASS' : 'FAIL'
  if (r.ok) pass++
  console.log(`[${status}] ${t.name}`)
  console.log(`         H=${fh(t.H)}  start diff=${fd(t.start)} → final diff=${fd(r.finalDiff)}  cadence=${r.cadence.toFixed(1)}s/share  settled≈${r.wallSec.toFixed(0)}s  peak≈${r.maxRate < 1 ? r.maxRate.toFixed(2) : r.maxRate.toFixed(0)} sh/s`)
}
console.log(`\n${pass}/${cases.length} passed`)
process.exit(pass === cases.length ? 0 : 1)
