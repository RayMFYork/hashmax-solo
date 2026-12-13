// stratum-prove.ts — the M2 gate.
//
// Start our Stratum server against a live regtest node, point a mock miner at it,
// and prove a block is found and accepted THROUGH the stratum path — then verify
// the on-chain coinbase still pays the exact 0.5% split.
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

async function main() {
  try { await rpc.call('createwallet', ['hm']) } catch { try { await rpc.call('loadwallet', ['hm']) } catch {} }
  const minerAddr = await rpc.call('getnewaddress', [], true)
  const feeAddr = await rpc.call('getnewaddress', [], true)
  const minerScript = Buffer.from((await rpc.call('getaddressinfo', [minerAddr], true)).scriptPubKey, 'hex')
  const feeScript = Buffer.from((await rpc.call('getaddressinfo', [feeAddr], true)).scriptPubKey, 'hex')

  const info = await rpc.call('getblockchaininfo')
  if (info.blocks < 200) await rpc.call('generatetoaddress', [200 - info.blocks, minerAddr], true)

  // put a tx in the mempool so the mined block carries a real transaction too
  const dest = await rpc.call('getnewaddress', [], true)
  await rpc.call('sendtoaddress', [dest, 0.5], true)

  const startHeight = await rpc.call('getblockcount')
  console.log('chain: regtest · starting height:', startHeight)

  let blockHashSeen: string | null = null
  const jm = new JobManager(rpc, minerScript, feeScript, FEE_BPS)
  const server = new StratumServer({
    rpc, jm, port: PORT, vardiff: false, pollMs: 1500,
    onBlock: h => { blockHashSeen = h },
  })
  await server.start()
  console.log(`stratum listening on 127.0.0.1:${PORT} — connecting mock miner…`)

  const res = await runMiner(PORT, minerAddr, console.log)
  check('server ACCEPTED the miner\'s share', res.submitted)
  check('version-rolling negotiated & applied by the miner', res.rolledVersion)

  // give the block submission a moment to land
  await new Promise(r => setTimeout(r, 400))
  const endHeight = await rpc.call('getblockcount')
  check('a new block was mined through stratum (height +1)', endHeight === startHeight + 1)
  check('server reported the accepted block hash', blockHashSeen !== null)

  if (blockHashSeen) {
    const blk = await rpc.call('getblock', [blockHashSeen, 2])
    const cb = blk.tx[0]
    const sats = (btc: number) => BigInt(Math.round(btc * 1e8))
    const value = sats(cb.vout.reduce((s: number, o: any) => s + o.value, 0))
    const minerOut = sats(cb.vout[0].value)
    const feeOut = cb.vout[1] ? sats(cb.vout[1].value) : 0n
    const expectedFee = (value * BigInt(FEE_BPS)) / 10000n
    check('block was mined by stratum (hash matches tip)', (await rpc.call('getbestblockhash')) === blockHashSeen)
    check('accepted block carries the rolled version bit', (blk.version & 0x2000) === 0x2000)
    check('coinbase has miner + fee outputs', cb.vout.length === 2)
    check('fee output == floor(0.5%)', feeOut === expectedFee)
    check('miner + fee == coinbase value', minerOut + feeOut === value)
    console.log(`  block ${blockHashSeen.slice(0, 16)}… · ${blk.tx.length} txs · value ${value} = miner ${minerOut} + fee ${feeOut}`)
  }

  await server.stop()
  console.log(`\n${ok} passed, ${fail} failed`)
  process.exit(fail === 0 ? 0 : 1)
}

main().catch(e => { console.error('ERROR:', e.message); process.exit(1) })
