# HashMax Solo — clean-room protocol notes

These are the wire-format rules the engine is built from. Everything here is
public protocol / consensus serialization; the implementation in `src/` is our
own, written from these rules — **not** derived from any other project's source.

## Coinbase transaction (BCH, no SegWit)

```
tx_version        4 bytes  LE (we use 2)
input_count       varint   (1)
  prevout_hash   32 bytes  (all zero)
  prevout_index   4 bytes  (0xffffffff)
  scriptSig_len   varint
  scriptSig        …       <BIP34 height push> + extranonce1 + extranonce2 + <tag>
  sequence        4 bytes  (0xffffffff)
output_count      varint   (2: miner + fee)
  value           8 bytes  LE (satoshis)
  spk_len         varint
  scriptPubKey     …
locktime          4 bytes  (0)
```

- **BIP34** requires the coinbase scriptSig to begin with a push of the block
  height as a minimally-encoded CScriptNum.
- **Stratum** splits this into `coinb1` (through the height push) and `coinb2`
  (tag, sequence, outputs, locktime); the server's `extranonce1` and the miner's
  `extranonce2` are concatenated between them. `scriptSig_len` is fixed up front
  because both extranonce sizes are known.
- **Fee split:** `fee = floor(coinbaseValue * feeRateBps / 10000)`, `miner =
  coinbaseValue - fee`. Integer (BigInt) math only — satoshis never touch a
  float — so the two outputs always sum to exactly `coinbaseValue`.
- **No SegWit on BCH:** there is no witness data and no witness-commitment
  output. (On BTC, later, a third output carrying GBT's
  `default_witness_commitment` is required — deliberately out of scope for v1.)

## Merkle root

Leaves are txids in internal (little-endian) byte order, coinbase first. Pair
adjacent nodes, `dsha256(a || b)`; an odd node is paired with a copy of itself.
The coinbase is always the left-most leaf, so its Stratum **merkle branch** (the
sibling at each level) folds up unambiguously to the root.

## Block header (next milestone)

```
version  4 | prev_block 32 | merkle_root 32 | ntime 4 | nbits 4 | nonce 4   = 80 bytes
```
`dsha256(header)` ≤ network target ⇒ a block. The share validator reconstructs
this from the miner's submit, checks the share target, and detects blocks.

## References (built from, not copied)

Stratum v1; BIP 22 / 23 (`getblocktemplate`); BIP 34 (height in coinbase);
Bitcoin/BCH consensus serialization.
