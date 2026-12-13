// regtest-prove.ts — the M1 gate.
//
// Build a full block with OUR engine from a real getblocktemplate, submit it to a
// live Bitcoin Cash Node on regtest, and assert the node ACCEPTS it and the
// coinbase pays the exact 99.5 / 0.5 split. Run against a regtest node:
//   npx tsx src/regtest-prove.ts

import { RpcClient } from './rpc.js'
import { buildCoinbaseParts, assembleCoinbase, txidLE } from './coinbase.js'
import { merkleRoot } from './merkle.js'
import { mineHeader, serializeBlock, blockHash } from './block.js'

const rpc = new RpcClient('http://127.0.0.1:18443', 'hm', 'hmpass', 'hm')
const FEE_BPS = 50 // 0.50%

let ok = 0, fail = 0
const check = (label: string, cond: boolean) => { cond ? ok++ : (fail++, console.log(`  FAIL  ${label}`)) }

async function scriptFor(addr: string): Promise<Buffer> {
  const info = await rpc.call('getaddressinfo', [addr], true)
  return Buffer.from(info.scriptPubKey, 'hex')
}

async function proveBlock(minerScript: Buffer, feeScript: Buffer, label: string): Promise<void> {
  const tmpl = await rpc.call('getblocktemplate', [{ rules: [] }])
  const coinbaseValue = BigInt(tmpl.coinbasevalue)

  const en1 = Buffer.from('a1b2c3d4', 'hex')  // server extranonce1
  const en2 = Buffer.from('00000000', 'hex')  // miner extranonce2 (fixed for the test)
  const parts = buildCoinbaseParts({
    height: tmpl.height, coinbaseValue, minerScript, feeScript, feeRateBps: FEE_BPS,
    extranonce1Size: en1.length, extranonce2Size: en2.length, tag: Buffer.from('/HashMax Solo/'),
  })
  const coinbaseRaw = assembleCoinbase(parts.coinb1, en1, en2, parts.coinb2)

  const txids = [txidLE(coinbaseRaw), ...tmpl.transactions.map((t: any) => Buffer.from(t.txid ?? t.hash, 'hex').reverse())]
  const root = merkleRoot(txids)

  const target = BigInt('0x' + tmpl.target)
  const mined = mineHeader({ version: tmpl.version, prevHashBE: tmpl.previousblockhash, merkleRootLE: root, ntime: tmpl.curtime, bits: tmpl.bits }, target)
  if (!mined) throw new Error('no nonce found')
  const ourHash = blockHash(mined.header)

  const blockHex = serializeBlock(mined.header, coinbaseRaw, tmpl.transactions.map((t: any) => t.data))
  const result = await rpc.call('submitblock', [blockHex])

  console.log(`\n[${label}] height ${tmpl.height}, ${tmpl.transactions.length} mempool tx, nonce ${mined.nonce}`)
  check('node ACCEPTED the block (submitblock → null)', result === null)

  const best = await rpc.call('getbestblockhash')
  check('our block is now the chain tip', best === ourHash)

  // Decode the coinbase from the on-chain block and verify the split exactly.
  const blk = await rpc.call('getblock', [ourHash, 2])
  const cb = blk.tx[0]
  const sats = (btc: number) => BigInt(Math.round(btc * 1e8))
  const minerOut = sats(cb.vout[0].value)
  const feeOut = cb.vout[1] ? sats(cb.vout[1].value) : 0n
  const expectedFee = (coinbaseValue * BigInt(FEE_BPS)) / 10000n
  check('on-chain coinbase has 2 outputs (miner + fee)', cb.vout.length === 2)
  check(`fee output == floor(0.5%) = ${expectedFee} sat`, feeOut === expectedFee)
  check('miner output == value - fee', minerOut === coinbaseValue - expectedFee)
  check('outputs sum to exactly coinbaseValue', minerOut + feeOut === coinbaseValue)
  console.log(`  value ${coinbaseValue} = miner ${minerOut} + fee ${feeOut}  (${Number(expectedFee * 10000n / coinbaseValue) / 100}% to us)`)
}

async function main() {
  // wallet
  try { await rpc.call('createwallet', ['hm']) } catch { try { await rpc.call('loadwallet', ['hm']) } catch {} }

  const minerAddr = await rpc.call('getnewaddress', [], true)
  const feeAddr = await rpc.call('getnewaddress', [], true)
  const minerScript = await scriptFor(minerAddr)
  const feeScript = await scriptFor(feeAddr)

  const info = await rpc.call('getblockchaininfo')
  if (info.blocks < 200) await rpc.call('generatetoaddress', [200 - info.blocks, minerAddr], true)
  console.log('chain:', info.chain, '· starting height:', (await rpc.call('getblockcount')))

  // Case 1: empty block (no mempool txs)
  await proveBlock(minerScript, feeScript, 'empty block')

  // Case 2: block WITH a transaction in it
  const dest = await rpc.call('getnewaddress', [], true)
  await rpc.call('sendtoaddress', [dest, 1.25], true)
  await proveBlock(minerScript, feeScript, 'block with a tx')

  console.log(`\n${ok} passed, ${fail} failed`)
  process.exit(fail === 0 ? 0 : 1)
}

main().catch(e => { console.error('ERROR:', e.message); process.exit(1) })
