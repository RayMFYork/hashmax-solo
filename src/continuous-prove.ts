// continuous-prove.ts — proves the running service: one connection stays up and
// mines block after block as the server pushes fresh jobs on each new tip.
//   npx tsx src/continuous-prove.ts

import { RpcClient } from './rpc.js'
import { JobManager } from './jobmanager.js'
import { StratumServer } from './stratum.js'
import { runMinerFor } from '../test/mock-miner.js'

const rpc = new RpcClient('http://127.0.0.1:18443', 'hm', 'hmpass', 'hm')
const FEE_BPS = 50, PORT = 3334

async function main() {
  try { await rpc.call('createwallet', ['hm']) } catch { try { await rpc.call('loadwallet', ['hm']) } catch {} }
  const minerAddr = await rpc.call('getnewaddress', [], true)
  const feeAddr = await rpc.call('getnewaddress', [], true)
  const minerScript = Buffer.from((await rpc.call('getaddressinfo', [minerAddr], true)).scriptPubKey, 'hex')
  const feeScript = Buffer.from((await rpc.call('getaddressinfo', [feeAddr], true)).scriptPubKey, 'hex')
  const info = await rpc.call('getblockchaininfo')
  if (info.blocks < 200) await rpc.call('generatetoaddress', [200 - info.blocks, minerAddr], true)
  const startHeight = await rpc.call('getblockcount')

  const scriptCache = new Map<string, Buffer>()
  const resolvePayout = async (username: string) => {
    const candidate = (username || '').split('.')[0].trim()
    if (candidate) {
      const cached = scriptCache.get(candidate)
      if (cached) return { addr: candidate, script: cached, fallback: false }
      try { const v = await rpc.call('validateaddress', [candidate]); if (v.isvalid && v.scriptPubKey) { const s = Buffer.from(v.scriptPubKey, 'hex'); scriptCache.set(candidate, s); return { addr: candidate, script: s, fallback: false } } } catch {}
    }
    return { addr: minerAddr, script: minerScript, fallback: true }
  }
  const jm = new JobManager(rpc, feeScript, FEE_BPS)
  let blocks = 0
  const server = new StratumServer({ rpc, jm, port: PORT, vardiff: false, pollMs: 1200, defaultScript: minerScript, defaultAddr: minerAddr, resolvePayout, onBlock: () => { blocks++ }, log: () => {} })
  await server.start()
  console.log(`continuous service on :${PORT} · starting height ${startHeight} · mining 8s…`)

  const res = await runMinerFor(PORT, minerAddr, 8000)
  await server.stop()

  const endHeight = await rpc.call('getblockcount')
  let ok = 0, fail = 0
  const check = (l: string, c: boolean) => { c ? ok++ : (fail++, console.log('  FAIL', l)) }
  console.log(`  miner: ${res.accepted} accepted / ${res.rejected} rejected · blocks via service: ${blocks} · height ${startHeight}→${endHeight}`)
  check('multiple blocks mined through the running service', blocks >= 2)
  check('chain advanced by exactly the blocks found', endHeight === startHeight + blocks)
  check('version-rolling exercised', res.rolledVersion)
  check('no rejected shares', res.rejected === 0)

  const tip = await rpc.call('getbestblockhash')
  const cb = (await rpc.call('getblock', [tip, 2])).tx[0]
  const sats = (b: number) => BigInt(Math.round(b * 1e8))
  const value = sats(cb.vout.reduce((s: number, o: any) => s + o.value, 0))
  check('latest mined block pays the exact 0.5% split', cb.vout.length === 2 && sats(cb.vout[1].value) === value * BigInt(FEE_BPS) / 10000n)

  console.log(`\n${ok} passed, ${fail} failed`)
  process.exit(fail === 0 ? 0 : 1)
}
main().catch(e => { console.error('ERROR:', e.message); process.exit(1) })
