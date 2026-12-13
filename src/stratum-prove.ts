// stratum-prove.ts — the M2 gate, now proving ckpool-solo per-address payout.
//
// Start our Stratum server against a live regtest node, point TWO mock miners at it
// whose worker usernames are two DIFFERENT addresses, and prove each miner's block is
// found, accepted, and pays THAT miner's address — with the exact 0.5% fee split.
//   npx tsx src/stratum-prove.ts

import { RpcClient } from './rpc.js'
import { JobManager } from './jobmanager.js'
import { StratumServer } from './stratum.js'
import { runMiner } from '../test/mock-miner.js'

const rpc = new RpcClient('http://127.0.0.1:18443', 'hm', 'hmpass', 'hm')
const FEE_BPS = 50
const PORT = 3334

let ok = 0, fail = 0
const check = (label: string, cond: boolean) => { cond ? ok++ : (fail++, console.log(`  FAIL  ${label}`)) }
const scriptFor = async (a: string) => Buffer.from((await rpc.call('getaddressinfo', [a], true)).scriptPubKey, 'hex')

async function main() {
  try { await rpc.call('createwallet', ['hm']) } catch { try { await rpc.call('loadwallet', ['hm']) } catch {} }
  const defaultAddr = await rpc.call('getnewaddress', [], true)   // node default payout (fallback)
  const feeAddr = await rpc.call('getnewaddress', [], true)
  const minerA = await rpc.call('getnewaddress', [], true)        // miner A's own address
  const minerB = await rpc.call('getnewaddress', [], true)        // miner B's own address
  const defaultScript = await scriptFor(defaultAddr)
  const feeScript = await scriptFor(feeAddr)
  const scriptA = await scriptFor(minerA)
  const scriptB = await scriptFor(minerB)

  const info = await rpc.call('getblockchaininfo')
  if (info.blocks < 200) await rpc.call('generatetoaddress', [200 - info.blocks, defaultAddr], true)
  await rpc.call('sendtoaddress', [await rpc.call('getnewaddress', [], true), 0.5], true) // a real tx in the block

  const scriptCache = new Map<string, Buffer>()
  async function resolvePayout(username: string) {
    const candidate = (username || '').split('.')[0].trim()
    if (candidate) {
      const cached = scriptCache.get(candidate)
      if (cached) return { addr: candidate, script: cached, fallback: false }
      try {
        const v = await rpc.call('validateaddress', [candidate])
        if (v.isvalid && v.scriptPubKey) { const s = Buffer.from(v.scriptPubKey, 'hex'); scriptCache.set(candidate, s); return { addr: candidate, script: s, fallback: false } }
      } catch {}
    }
    return { addr: defaultAddr, script: defaultScript, fallback: true }
  }

  let seen = ''
  const jm = new JobManager(rpc, feeScript, FEE_BPS)
  const server = new StratumServer({
    rpc, jm, port: PORT, vardiff: false, pollMs: 1500,
    defaultScript, defaultAddr, resolvePayout,
    onBlock: h => { seen = h },
  })
  await server.start()

  const sleep = (ms: number) => new Promise(r => setTimeout(r, ms))
  // Wait until the server has refreshed its template to the current tip, so a fresh
  // miner mines on the real tip rather than a competing (stale) block.
  async function waitFreshTip() {
    for (let i = 0; i < 50; i++) { if (server.currentHeight === (await rpc.call('getblockcount')) + 1) return; await sleep(100) }
  }

  // Mine one block per miner, each authorizing with its OWN address as the username.
  async function mineAs(workerAddr: string, expectScript: Buffer, label: string) {
    seen = ''
    await waitFreshTip()
    const before = await rpc.call('getblockcount')
    const res = await runMiner(PORT, workerAddr, () => {})
    check(`${label}: share accepted`, res.submitted)
    await new Promise(r => setTimeout(r, 400))
    check(`${label}: height +1`, (await rpc.call('getblockcount')) === before + 1)
    check(`${label}: server reported block`, seen !== '')
    if (!seen) return
    const blk = await rpc.call('getblock', [seen, 2])
    const cb = blk.tx[0]
    const sats = (btc: number) => BigInt(Math.round(btc * 1e8))
    const value = sats(cb.vout.reduce((s: number, o: any) => s + o.value, 0))
    const minerOut = sats(cb.vout[0].value)
    const feeOut = cb.vout[1] ? sats(cb.vout[1].value) : 0n
    const out0Script = Buffer.from(cb.vout[0].scriptPubKey.hex, 'hex')
    const feeOutScript = cb.vout[1] ? Buffer.from(cb.vout[1].scriptPubKey.hex, 'hex') : Buffer.alloc(0)
    check(`${label}: coinbase has 2 outputs`, cb.vout.length === 2)
    check(`${label}: output 0 pays THIS miner's address`, out0Script.equals(expectScript))
    check(`${label}: output 1 is our fee address`, feeOutScript.equals(feeScript))
    check(`${label}: fee == floor(0.5%)`, feeOut === (value * BigInt(FEE_BPS)) / 10000n)
    check(`${label}: miner + fee == coinbase value`, minerOut + feeOut === value)
    console.log(`  ${label} block ${seen.slice(0, 12)}… → ${minerOut} to miner + ${feeOut} fee`)
  }

  await mineAs(minerA, scriptA, 'miner A (addr-as-username)')
  await mineAs(minerB, scriptB, 'miner B (addr-as-username)')
  check('A and B were paid to different scripts', !scriptA.equals(scriptB))

  await server.stop()
  console.log(`\n${ok} passed, ${fail} failed`)
  process.exit(fail === 0 ? 0 : 1)
}

main().catch(e => { console.error('ERROR:', e.message); process.exit(1) })
