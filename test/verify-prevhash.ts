// Independent check that prevhashToStratum matches the cgminer/NOMP standard,
// derived from first principles (NOT from our own mock miner).
import { prevhashToStratum, stratumToPrevhashBE } from '../src/stratum-encoding.js'

// Standard, derived independently: the block header stores prevhash little-endian
// (= reverse of the big-endian display hash). cgminer maps header<->notify by
// byte-swapping each 32-bit word (swab32). So notify prevhash = for each 4-byte
// word of the LE header prevhash, reverse that word.
function standardNotify(prevHashBE: string): string {
  const be = Buffer.from(prevHashBE, 'hex')
  const le = Buffer.from(be).reverse()            // header byte order
  const out = Buffer.alloc(32)
  for (let i = 0; i < 32; i += 4) {               // reverse each 4-byte word
    for (let j = 0; j < 4; j++) out[i + j] = le[i + (3 - j)]
  }
  return out.toString('hex')
}

const samples = [
  '0000000000000000000a1b2c3d4e5f60718293a4b5c6d7e8f9001122334455667',
  '00000000000000000002a7c4f0e8d1b3569f2e7a8c4d0b6e1f3a5c7901234abcd',
  '000000000000000001e2d3c4b5a697887766554433221100ffeeddccbbaa9988',
].map(s => s.slice(0, 64))

let ok = true
for (const be of samples) {
  const ours = prevhashToStratum(be)
  const std = standardNotify(be)
  const roundTrip = stratumToPrevhashBE(ours)
  const matchStd = ours === std
  const matchRT = roundTrip === be
  if (!matchStd || !matchRT) ok = false
  console.log(`BE   ${be}`)
  console.log(`  ours   ${ours}`)
  console.log(`  std    ${std}   ${matchStd ? 'MATCH' : 'MISMATCH'}`)
  console.log(`  decode ${matchRT ? 'round-trips OK' : 'ROUND-TRIP BROKEN: ' + roundTrip}`)
}
console.log(ok ? '\nALL GOOD — notify prevhash now matches the cgminer/NOMP standard.' : '\nFAIL')
process.exit(ok ? 0 : 1)
