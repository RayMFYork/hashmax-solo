// server.ts — HashMax Solo stratum server entrypoint. Start it next to a BCH node
// and point miners at it. It tolerates a node that is still syncing: it keeps
// serving a small status page and starts handing out work as soon as the node is
// ready. Config via env (see below).
//
//   HM_NODE_RPC     http://127.0.0.1:8332    node JSON-RPC url
//   HM_RPC_USER / HM_RPC_PASS                node RPC credentials
//   HM_RPC_WALLET                            wallet name (only for getaddressinfo fallback)
//   HM_PAYOUT       bitcoincash:q...         miner payout address (gets 99.5%)
//   HM_FEE_ADDR     bitcoincash:q...         our fee address (gets 0.5%)
//   HM_FEE_BPS      50                       fee basis points (50 = 0.50%)
//   HM_STRATUM_PORT 3334                     stratum listen port
//   HM_STATUS_PORT  3335                     status web page port
//   HM_INITIAL_DIFF 1000                     starting share difficulty (vardiff tunes)
//   HM_VARDIFF      1                        1=on, 0=off
//   HM_POLL_MS      3000                     template refresh interval

import http from 'node:http'
import { RpcClient } from './rpc.js'
import { JobManager } from './jobmanager.js'
import { StratumServer } from './stratum.js'

const env = (k: string, d?: string) => process.env[k] ?? d
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms))

async function scriptForAddress(rpc: RpcClient, addr: string): Promise<Buffer> {
  const v = await rpc.call('validateaddress', [addr])
  if (!v.isvalid) throw new Error(`invalid address: ${addr}`)
  if (v.scriptPubKey) return Buffer.from(v.scriptPubKey, 'hex')
  const info = await rpc.call('getaddressinfo', [addr], true)
  return Buffer.from(info.scriptPubKey, 'hex')
}

async function retry<T>(label: string, fn: () => Promise<T>): Promise<T> {
  for (let i = 1; ; i++) {
    try { return await fn() }
    catch (e) { console.log(`${label}: ${(e as Error).message} — retrying (${i})…`); await sleep(Math.min(5000, 1000 * i)) }
  }
}

async function main() {
  const payout = env('HM_PAYOUT'); const feeAddr = env('HM_FEE_ADDR')
  if (!payout || !feeAddr) throw new Error('set HM_PAYOUT and HM_FEE_ADDR')
  const nodeRpc = env('HM_NODE_RPC', 'http://127.0.0.1:8332')!
  const rpc = new RpcClient(nodeRpc, env('HM_RPC_USER', 'bchn')!, env('HM_RPC_PASS', '')!, env('HM_RPC_WALLET'))
  const feeBps = Number(env('HM_FEE_BPS', '50'))
  const stratumPort = Number(env('HM_STRATUM_PORT', '3334'))
  const statusPort = Number(env('HM_STATUS_PORT', '3335'))

  console.log(`HashMax Solo — connecting to node ${nodeRpc} …`)
  const minerScript = await retry('resolve payout', () => scriptForAddress(rpc, payout))
  const feeScript = await retry('resolve fee', () => scriptForAddress(rpc, feeAddr))

  // ckpool-solo style: a worker's username is the BCH address to pay. Resolve it via
  // the node (cached); anything that isn't a valid address falls back to HM_PAYOUT.
  const scriptCache = new Map<string, Buffer>()
  async function resolvePayout(username: string): Promise<{ addr: string; script: Buffer; fallback: boolean }> {
    const candidate = (username || '').split('.')[0].trim()
    if (candidate) {
      const cached = scriptCache.get(candidate)
      if (cached) return { addr: candidate, script: cached, fallback: false }
      try {
        const v = await rpc.call('validateaddress', [candidate])
        if (v.isvalid && v.scriptPubKey) {
          const s = Buffer.from(v.scriptPubKey, 'hex')
          scriptCache.set(candidate, s)
          return { addr: candidate, script: s, fallback: false }
        }
      } catch {}
    }
    return { addr: payout!, script: minerScript, fallback: true }
  }

  const jm = new JobManager(rpc, feeScript, feeBps)
  const server = new StratumServer({
    rpc, jm, port: stratumPort,
    initialDiff: Number(env('HM_INITIAL_DIFF', '1000')),
    vardiff: env('HM_VARDIFF', '1') !== '0',
    pollMs: Number(env('HM_POLL_MS', '3000')),
    defaultScript: minerScript, defaultAddr: payout!, resolvePayout,
    onBlock: (h, height, addr) => console.log(`\n  ★★★ BLOCK FOUND @ height ${height} → ${addr}: ${h}\n`),
  })
  await server.start()

  // status page for the Umbrel tile
  const esc = (s: unknown) => String(s).replace(/[&<>"]/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[ch]!))
  const fmtHash = (h: number) => { if (!h || !isFinite(h)) return '—'; const u = ['H/s', 'kH/s', 'MH/s', 'GH/s', 'TH/s', 'PH/s', 'EH/s']; let i = 0; while (h >= 1000 && i < u.length - 1) { h /= 1000; i++ } return `${h.toFixed(2)} ${u[i]}` }
  const fmtDiff = (d: number) => { if (!d || !isFinite(d)) return '—'; const u = ['', 'k', 'M', 'G', 'T', 'P', 'E']; let i = 0; while (d >= 1000 && i < u.length - 1) { d /= 1000; i++ } return `${d.toFixed(2)}${u[i]}` }
  const shortAddr = (a: string) => { const b = a.replace(/^bitcoincash:/, ''); return b.length > 22 ? b.slice(0, 12) + '…' + b.slice(-6) : b }

  http.createServer(async (req, res) => {
    let node = 'unreachable', synced = false, height = 0
    try {
      const i = await rpc.call('getblockchaininfo')
      node = i.chain; height = i.blocks; synced = i.initialblockdownload === false && i.verificationprogress > 0.9999
    } catch {}
    const ready = synced && server.currentHeight != null
    const host = (req.headers.host || '').split(':')[0] || '&lt;this-umbrel-ip&gt;'
    const stats = server.minerStats().sort((a, b) => b.hashrate - a.hashrate)
    const rows = stats.length
      ? stats.map(s => `<tr><td title="${esc(s.addr)}">${esc(shortAddr(s.addr))}${s.fallback ? ' <span class=tag>default</span>' : ''}</td><td>${esc(s.label || '—')}</td><td class=n>${fmtHash(s.hashrate)}</td><td class=n>${s.accepted}</td><td class=n>${s.rejected}</td><td class=n>${fmtDiff(s.bestDiff)}</td></tr>`).join('')
      : `<tr><td colspan=6 class=k style="text-align:center;padding:16px 0">no workers connected yet</td></tr>`
    res.writeHead(200, { 'content-type': 'text/html' })
    res.end(`<!doctype html><html><head><meta charset=utf-8><meta http-equiv=refresh content=5><meta name=viewport content="width=device-width,initial-scale=1">
<title>HashMax Solo</title><style>body{font-family:system-ui;background:#0b0b0f;color:#e8e8ea;max-width:760px;margin:40px auto;padding:0 16px}
h1{color:#f7931a}.k{color:#888}.v{color:#fff;font-weight:600}.row{display:flex;justify-content:space-between;padding:8px 0;border-bottom:1px solid #222}
.pill{border-radius:999px;padding:2px 10px;font-size:13px}.ok{background:#16351f;color:#4ade80}.wait{background:#3a2f16;color:#fbbf24}
h2{color:#aaa;font-size:15px;margin:28px 0 8px}table{width:100%;border-collapse:collapse;font-size:14px}
th{text-align:left;color:#777;font-weight:500;padding:6px 8px;border-bottom:1px solid #222}td{padding:8px;border-bottom:1px solid #161616}
td.n{text-align:right;font-variant-numeric:tabular-nums}td:first-child{font-family:ui-monospace,monospace;color:#e8e8ea}
.tag{background:#222;color:#999;border-radius:4px;padding:1px 5px;font-size:11px}.hint{color:#666;font-size:13px;margin-top:10px}</style></head>
<body><h1>⛏ HashMax Solo</h1>
<div class=row><span class=k>Status</span><span class="pill ${ready ? 'ok' : 'wait'}">${ready ? 'mining-ready' : (synced ? 'starting' : 'node syncing')}</span></div>
<div class=row><span class=k>Node</span><span class=v>${esc(node)} · height ${height}${synced ? '' : ' (syncing…)'}</span></div>
<div class=row><span class=k>Miners connected</span><span class=v>${server.minerCount}</span></div>
<div class=row><span class=k>Current job height</span><span class=v>${server.currentHeight ?? '—'}</span></div>
<div class=row><span class=k>Best share difficulty</span><span class=v>${fmtDiff(server.bestDifficulty)}</span></div>
<div class=row><span class=k>Blocks found</span><span class=v>${server.blocksFound}</span></div>
<div class=row><span class=k>Fee</span><span class=v>${feeBps / 100}%</span></div>
<h2>Workers</h2>
<table><thead><tr><th>Address</th><th>Worker</th><th>Hashrate</th><th>Accepted</th><th>Rejected</th><th>Best diff</th></tr></thead><tbody>${rows}</tbody></table>
<p class=hint>Point miners at <b>stratum+tcp://${host}:${stratumPort}</b> — set the worker username to a BCH address to be paid there (minus the ${feeBps / 100}% fee); anything else is paid to the node's default address.</p>
</body></html>`)
  }).listen(statusPort, '0.0.0.0')

  console.log(`HashMax Solo running · stratum :${stratumPort} · status :${statusPort}`)
  console.log(`  fee ${feeBps / 100}% → ${feeAddr} · payout ${payout}`)
}

// Safety net: a single bad peer or unexpected error must never take mining down.
process.on('uncaughtException', e => console.error('uncaughtException (continuing):', e))
process.on('unhandledRejection', e => console.error('unhandledRejection (continuing):', e))

main().catch(e => { console.error('fatal:', e.message); process.exit(1) })
