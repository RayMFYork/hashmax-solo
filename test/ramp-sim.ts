// ramp-sim.ts — behavioral proof of the difficulty auto-ramp + compliance detector.
//
// It ports the exact logic from stratum.ts (applyDiff / retarget / onShare / sweep + the
// per-share credit) onto a plain conn object and drives it with a share generator, so we can
// check two things no unit test of the math alone can:
//   • OUR hashrate estimate (Σ credit · 2³² / T) stays ≈ true H, and
//   • the MRR-style estimate (advertised diff × share rate) stays ≈ true H,
// for miners that HONOR set_difficulty and miners that IGNORE it (fixed-diff firmware / a
// proxy that doesn't pass our diff through). The second is what blew up to EH/s in prod.

const TARGET_SHARE_SEC = 12
const RETARGET_SHARES = 8
const RETARGET_MS = 45_000
const RETARGET_UP = 16
const RETARGET_DOWN = 0.25
const VARDIFF_MIN = 1
const VARDIFF_MAX = 1e12
const PROBE_WINDOW = 8
const PROBE_PIN = 6
const PROBE_BELOW_FRAC = 0.6
const TWO32 = 2 ** 32
const ADOPT_LAG_MS = 150            // how long a compliant miner takes to pick up a new diff

interface Conn {
  diff: number; winStart: number; winCount: number
  pinned: boolean; probe: number; probeBelow: number; recentAchieved: number[]
}
const floorOf = (c: Conn) => { let f = Infinity; for (const d of c.recentAchieved) if (d < f) f = d; return f }

// returns true when the advertised diff actually changed (miner must re-pick-up)
function applyDiff(c: Conn, d: number, raise: boolean): boolean {
  d = Math.min(VARDIFF_MAX, Math.max(VARDIFF_MIN, Number(d.toPrecision(4))))
  if (d === c.diff) return false
  c.diff = d
  if (raise) { c.probe = 0; c.probeBelow = 0 }
  return true
}
function onShare(c: Conn, achieved: number): boolean {
  if (c.pinned || c.probe >= PROBE_WINDOW) return false
  c.probe++
  if (achieved < c.diff * PROBE_BELOW_FRAC) c.probeBelow++
  if (c.probe >= PROBE_WINDOW && c.probeBelow >= PROBE_PIN) {
    c.pinned = true
    const floor = floorOf(c)
    if (floor !== Infinity) return applyDiff(c, floor, false)
  }
  return false
}
function retarget(c: Conn, now: number): boolean {
  if (c.pinned) {
    const floor = floorOf(c)
    if (floor !== Infinity && Math.abs(floor - c.diff) / c.diff > 0.2) return applyDiff(c, floor, false)
    return false
  }
  if (c.winCount === 0) { c.winStart = now; c.winCount = 1; return false }
  c.winCount++
  const span = (now - c.winStart) / 1000
  const enough = c.winCount >= RETARGET_SHARES || (c.winCount >= 2 && span >= RETARGET_MS / 1000)
  if (!enough) return false
  const measured = Math.max(1e-6, span / Math.max(1, c.winCount - 1))
  const ratio = Math.min(RETARGET_UP, Math.max(RETARGET_DOWN, TARGET_SHARE_SEC / measured))
  const next = Math.min(VARDIFF_MAX, Math.max(VARDIFF_MIN, c.diff * ratio))
  c.winStart = now; c.winCount = 0
  if (Math.abs(next - c.diff) / c.diff > 0.15) return applyDiff(c, next, next > c.diff)
  return false
}
function sweep(c: Conn, now: number): boolean {
  const idle = now - c.winStart
  const trigger = (c.winCount === 1 && idle >= RETARGET_MS) || (c.winCount === 0 && idle >= 3 * RETARGET_MS)
  if (!trigger) return false
  c.winStart = now
  const next = Math.max(VARDIFF_MIN, c.diff * RETARGET_DOWN)
  return next < c.diff ? applyDiff(c, next, false) : false
}

let seed = 987654321
const rand = () => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return (seed + 1) / 0x80000000 }
const expDraw = (mean: number) => -Math.log(rand()) * mean
const pareto = (d: number) => d / Math.max(1e-9, rand())        // achieved ≥ d, P(≥x)=d/x

interface Res { ok: boolean; pinned: boolean; finalDiff: number; ourH: number; mrrH: number }
// honors=true: miner mines at the advertised diff (after a short adoption lag).
// honors=false: miner ignores set_difficulty and mines at fixed fixedDiff forever.
function simulate(H: number, startDiff: number, honors: boolean, fixedDiff: number): Res {
  const c: Conn = { diff: startDiff, winStart: 0, winCount: 0, pinned: false, probe: 0, probeBelow: 0, recentAchieved: [] }
  let t = 0
  let workDiff = honors ? startDiff : fixedDiff        // diff the miner is actually mining at
  let pendingWork = 0, pendingAt = Infinity
  const onDiffChange = () => { if (honors) { pendingWork = c.diff; pendingAt = t + ADOPT_LAG_MS } }
  let nextShare = t + expDraw(workDiff * TWO32 / H) * 1000
  let nextSweep = t + RETARGET_MS
  const END = 30 * 60_000
  let creditSum = 0
  const hist: { t: number }[] = []
  let guard = 0
  while (t < END && guard++ < 2_000_000) {
    const nxt = Math.min(nextShare, nextSweep, pendingAt)
    t = nxt
    if (t === pendingAt) { workDiff = pendingWork; pendingAt = Infinity; nextShare = t + expDraw(workDiff * TWO32 / H) * 1000; continue }
    if (t === nextSweep) { if (sweep(c, t)) { onDiffChange(); nextShare = t + expDraw(workDiff * TWO32 / H) * 1000 } nextSweep = t + RETARGET_MS; continue }
    // share event
    const achieved = pareto(workDiff)
    c.recentAchieved.push(achieved); if (c.recentAchieved.length > 40) c.recentAchieved.shift()
    creditSum += Math.min(c.diff, achieved)
    hist.push({ t })
    const ch1 = onShare(c, achieved)
    const ch2 = retarget(c, t)
    if (ch1 || ch2) { onDiffChange(); nextShare = t + expDraw(workDiff * TWO32 / H) * 1000 }
    else nextShare = t + expDraw(workDiff * TWO32 / H) * 1000
  }
  const elapsed = t / 1000
  const ourH = creditSum * TWO32 / elapsed
  // MRR reads the advertised diff × the recent share rate. Use the last 10 min.
  const wStart = t - 10 * 60_000
  const wShares = hist.filter(h => h.t >= wStart).length
  const wSec = Math.min(elapsed, 600)
  const mrrH = (wShares / wSec) * c.diff * TWO32
  return { ok: false, pinned: c.pinned, finalDiff: c.diff, ourH, mrrH }
}

const fh = (h: number) => { const u = ['H', 'kH', 'MH', 'GH', 'TH', 'PH', 'EH']; let i = 0; while (h >= 1000 && i < 6) { h /= 1000; i++ } return h.toFixed(1) + ' ' + u[i] + '/s' }
const within = (x: number, H: number, lo: number, hi: number) => x >= H * lo && x <= H * hi

interface Case { name: string; H: number; start: number; honors: boolean; fixed?: number; wantPinned: boolean }
const cases: Case[] = [
  { name: 'S21XP 250TH honors set_difficulty', H: 250e12, start: 65536, honors: true, wantPinned: false },
  { name: 'Avalon nano 6.5TH honors', H: 6.5e12, start: 65536, honors: true, wantPinned: false },
  { name: 'S19 100TH honors', H: 100e12, start: 65536, honors: true, wantPinned: false },
  { name: 'Rented 5PH honors', H: 5e15, start: 65536, honors: true, wantPinned: false },
  { name: 'S21 200TH IGNORES diff, fixed 60k (MRR proxy)', H: 200e12, start: 65536, honors: false, fixed: 60000, wantPinned: true },
  { name: 'Nano 6.5TH IGNORES diff, fixed 1024', H: 6.5e12, start: 65536, honors: false, fixed: 1024, wantPinned: true },
  { name: 'Desk 90TH IGNORES diff, fixed 16384', H: 90e12, start: 65536, honors: false, fixed: 16384, wantPinned: true },
]

let pass = 0
for (const t of cases) {
  const r = simulate(t.H, t.start, t.honors, t.fixed ?? 0)
  const okOur = within(r.ourH, t.H, 0.4, 2.2)
  const okMrr = within(r.mrrH, t.H, 0.35, 2.6)
  const okPin = r.pinned === t.wantPinned
  const ok = okOur && okMrr && okPin
  if (ok) pass++
  console.log(`[${ok ? 'PASS' : 'FAIL'}] ${t.name}`)
  console.log(`         true=${fh(t.H)}  ours=${fh(r.ourH)}${okOur ? '' : ' ✗'}  mrr=${fh(r.mrrH)}${okMrr ? '' : ' ✗'}  advDiff=${r.finalDiff.toExponential(2)}  pinned=${r.pinned}${okPin ? '' : ' ✗(want ' + t.wantPinned + ')'}`)
}
console.log(`\n${pass}/${cases.length} passed`)
process.exit(pass === cases.length ? 0 : 1)
