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

  const jm = new JobManager(rpc, minerScript, feeScript, feeBps)
  const server = new StratumServer({
    rpc, jm, port: stratumPort,
    initialDiff: Number(env('HM_INITIAL_DIFF', '1000')),
    vardiff: env('HM_VARDIFF', '1') !== '0',
    pollMs: Number(env('HM_POLL_MS', '3000')),
    onBlock: (h, height) => console.log(`\n  ★★★ BLOCK FOUND @ height ${height}: ${h}\n`),
  })
  await server.start()

  // status page for the Umbrel tile
  http.createServer(async (_req, res) => {
    let node = 'unreachable', synced = false, height = 0
    try {
      const i = await rpc.call('getblockchaininfo')
      node = i.chain; height = i.blocks; synced = i.initialblockdownload === false && i.verificationprogress > 0.9999
    } catch {}
    const ready = synced && server.currentHeight != null
    res.writeHead(200, { 'content-type': 'text/html' })
    res.end(`<!doctype html><html><head><meta charset=utf-8><meta http-equiv=refresh content=5>
<title>HashMax Solo</title><style>body{font-family:system-ui;background:#0b0b0f;color:#e8e8ea;max-width:620px;margin:40px auto;padding:0 16px}
h1{color:#f7931a}.k{color:#888}.v{color:#fff;font-weight:600}.row{display:flex;justify-content:space-between;padding:8px 0;border-bottom:1px solid #222}
.pill{border-radius:999px;padding:2px 10px;font-size:13px}.ok{background:#16351f;color:#4ade80}.wait{background:#3a2f16;color:#fbbf24}</style></head>
<body><h1>⛏ HashMax Solo</h1>
<div class=row><span class=k>Status</span><span class="pill ${ready ? 'ok' : 'wait'}">${ready ? 'mining-ready' : (synced ? 'starting' : 'node syncing')}</span></div>
<div class=row><span class=k>Node</span><span class=v>${node} · height ${height}${synced ? '' : ' (syncing…)'}</span></div>
<div class=row><span class=k>Miners connected</span><span class=v>${server.minerCount}</span></div>
<div class=row><span class=k>Current job height</span><span class=v>${server.currentHeight ?? '—'}</span></div>
<div class=row><span class=k>Blocks found</span><span class=v>${server.blocksFound}</span></div>
<div class=row><span class=k>Fee</span><span class=v>${feeBps / 100}% → ${feeAddr}</span></div>
<div class=row><span class=k>Payout</span><span class=v>${payout}</span></div>
<p class=k>Point miners at <b>stratum+tcp://&lt;this-umbrel-ip&gt;:${stratumPort}</b></p>
</body></html>`)
  }).listen(statusPort, '0.0.0.0')

  console.log(`HashMax Solo running · stratum :${stratumPort} · status :${statusPort}`)
  console.log(`  fee ${feeBps / 100}% → ${feeAddr} · payout ${payout}`)
}

main().catch(e => { console.error('fatal:', e.message); process.exit(1) })
