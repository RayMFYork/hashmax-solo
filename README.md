# HashMax Solo — engine (working name)

Clean-room BCH solo-mining engine. Built independently from the public protocol
(Stratum v1, BIP 22/23, BCH consensus rules) — see `docs/PROTOCOL.md`.

## Status — M1 + M2 gates PASSED ✅

**M2 — stratum end-to-end, proven.** A conforming Stratum v1 miner connects to our
server, mines the job, and submits; the server reconstructs the share, detects a
block, assembles it, and the node accepts it — with the exact 0.5% split, for a
block carrying a real transaction. 7/7 checks.

```
BLOCK via stratum → … submitblock=ACCEPTED
block · 2 txs · value 2,500,000,225 = miner 2,487,500,224 + fee 12,500,001
```

Added: `src/stratum.ts` (server), `src/validator.ts` (share → block), `test/mock-miner.ts`,
`src/stratum-prove.ts` (the M2 gate). Run: `npx tsx src/stratum-prove.ts`.

**Real-ASIC stratum conformance — done & verified.** The server now speaks the
conventions a real ASIC expects, and the node accepts the resulting blocks:
- `mining.notify` prevhash sent with the per-word byte-swap (`stratum-encoding.ts`)
- **version-rolling / ASICBoost** negotiated via `mining.configure` (BIP310/320);
  the miner rolls a version bit and the accepted block carries it (`0x20002000`)
- difficulty → target share semantics (`targetFromDifficulty`), real `set_difficulty`

Verified end-to-end (9/9) with a miner that configures, word-swaps, rolls version,
and submits — node accepts.

**Continuous service — done.** `src/server.ts` runs a persistent multi-miner
stratum server: live template refresh, `clean_jobs` on each new tip, and per-miner
vardiff. Proven on regtest — one connection mined **7 blocks in 8 s, 0 rejects**,
each with the exact split (`src/continuous-prove.ts`).

### Run it (point a real miner at it)

Start a BCH node (regtest / chipnet / testnet4 / mainnet) with RPC enabled, then:

```bash
HM_NODE_RPC=http://127.0.0.1:8332 HM_RPC_USER=you HM_RPC_PASS=pass \
HM_PAYOUT=bitcoincash:qYOUR_PAYOUT HM_FEE_ADDR=bitcoincash:qFEE_ADDR \
HM_FEE_BPS=50 HM_STRATUM_PORT=3334 HM_INITIAL_DIFF=1000 \
npx tsx src/server.ts
```

Then set the miner's pool to `stratum+tcp://<this-host>:3334` (user/pass anything).

> Left for M5: ZMQ for instant (vs polled) tip detection, CashAddr decode so the
> stratum username can BE the payout address, Umbrel packaging, and the real-Bitaxe
> test on testnet4.

---

## M1 gate PASSED ✅

The highest-risk piece (coinbase assembly + fee split + merkle + full block) is
implemented clean-room **and proven against a real Bitcoin Cash Node on regtest**:
our engine builds the block, the node accepts it, and the coinbase pays the exact
0.5% split — verified for an empty block and one containing a real transaction.

```
[empty block]     height 201  → node ACCEPTED · 2,500,000,000 = 2,487,500,000 + 12,500,000 (0.5%)
[block with a tx] height 202  → node ACCEPTED · 2,500,000,225 = 2,487,500,224 + 12,500,001
12 passed, 0 failed
```

Modules:
- `src/bytes.ts` — wire-format serialization (varint, LE, double-SHA256, BIP34 height)
- `src/coinbase.ts` — BCH coinbase builder with the 0.5% fee split, Stratum coinb1/coinb2
- `src/merkle.ts` — merkle root + coinbase branch
- `src/block.ts` — header assembly, PoW search, full-block serialization
- `src/rpc.ts` — BCHN JSON-RPC client
- `src/selftest.ts` — offline self-test (32 checks)
- `src/regtest-prove.ts` — the M1 gate: build → submit → verify acceptance + split

```bash
npm run selftest                 # offline logic: 32 passed
npx tsx src/regtest-prove.ts     # against a BCHN regtest node: builds, submits, verifies
```

Reproduce the gate: run a BCHN regtest node (RPC 18443, user `hm`/`hmpass`) with a
peer so `getblocktemplate` is served (two connected `-regtest` daemons is enough),
then run `regtest-prove.ts`.

## Next — M2 (stratum, end-to-end)

1. `template.ts` — cache GBT, refresh on ZMQ `hashblock`, emit jobs with `clean_jobs`.
2. `stratum.ts` — Stratum v1 server (subscribe/authorize/notify/submit), vardiff,
   `mining.suggest_difficulty`, version-rolling.
3. `validator.ts` — reconstruct the coinbase from a submit, fold the merkle branch,
   build the header, check share + network target, detect blocks.
4. Drive with a real/mock miner on regtest → mine a block *through stratum*.
   Then: dashboard + webhooks (M3), HM reporter + tracker (M4), Umbrel packaging (M5).
