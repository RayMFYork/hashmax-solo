// mock-miner.ts — a tiny Stratum v1 client that mines like a real ASIC:
// it negotiates version-rolling (mining.configure), decodes the word-swapped
// notify prevhash, rolls a version bit within the granted mask, finds a nonce,
// and submits with the version-bits param. Uses the same engine primitives as
// the server, so a passing run exercises the real reconstruction.

import net from 'node:net'
import { dsha256 } from '../src/bytes.js'
import { applyCoinbaseBranch } from '../src/merkle.js'
import { buildHeader, headerHashInt, targetFromBits } from '../src/block.js'
import { stratumToPrevhashBE } from '../src/stratum-encoding.js'

export function runMiner(port: number, worker: string, log: (...a: unknown[]) => void = () => {}): Promise<{ submitted: boolean; rolledVersion: boolean }> {
  return new Promise((resolve, reject) => {
    const sock = net.connect(port, '127.0.0.1')
    let extranonce1 = ''
    let en2Size = 4
    let versionMask = 0
    let buf = ''
    let done = false
    let rolledVersion = false
    const send = (o: unknown) => sock.write(JSON.stringify(o) + '\n')

    sock.on('connect', () => {
      send({ id: 0, method: 'mining.configure', params: [['version-rolling'], { 'version-rolling.mask': 'ffffffff' }] })
      send({ id: 1, method: 'mining.subscribe', params: ['hm-mock-miner/1.0'] })
      send({ id: 2, method: 'mining.authorize', params: [worker, 'x'] })
    })

    const onNotify = (params: any[]) => {
      const [jobId, prevhashStratum, coinb1, coinb2, branchHex, versionHex, bits, ntimeHex] = params
      const prevHashBE = stratumToPrevhashBE(prevhashStratum) // undo the word-swap
      const branch = (branchHex as string[]).map(h => Buffer.from(h, 'hex'))
      const target = targetFromBits(bits)
      const jobVersion = parseInt(versionHex, 16)
      const ntime = parseInt(ntimeHex, 16)

      // roll a version bit inside the granted mask (ASICBoost)
      const versionBits = versionMask ? (versionMask & 0x00002000 ? 0x00002000 : (versionMask & -versionMask)) : 0
      const version = ((jobVersion & ~versionMask) >>> 0 | versionBits) >>> 0
      rolledVersion = versionBits !== 0

      for (let e = 0; e < 0x10000 && !done; e++) {
        const en2 = Buffer.alloc(en2Size)
        en2.writeUInt32BE(e, en2Size - 4)
        const coinbase = Buffer.concat([Buffer.from(coinb1, 'hex'), Buffer.from(extranonce1, 'hex'), en2, Buffer.from(coinb2, 'hex')])
        const root = applyCoinbaseBranch(dsha256(coinbase), branch)
        for (let nonce = 0; nonce <= 0xffffffff; nonce++) {
          const header = buildHeader({ version, prevHashBE, merkleRootLE: root, ntime, bits }, nonce)
          if (headerHashInt(header) <= target) {
            log(`  mock miner solved job ${jobId}: en2=${en2.toString('hex')} nonce=${nonce} version=0x${version.toString(16)} (rolled 0x${versionBits.toString(16)})`)
            send({ id: 3, method: 'mining.submit', params: [worker, jobId, en2.toString('hex'), ntimeHex, nonce.toString(16).padStart(8, '0'), versionBits.toString(16).padStart(8, '0')] })
            return
          }
        }
      }
    }

    sock.on('data', d => {
      buf += d.toString()
      let i
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1)
        if (!line) continue
        const msg = JSON.parse(line)
        if (msg.id === 0 && msg.result) { versionMask = parseInt(msg.result['version-rolling.mask'] ?? '0', 16) >>> 0 }
        else if (msg.id === 1 && msg.result) { extranonce1 = msg.result[1]; en2Size = msg.result[2] }
        else if (msg.method === 'mining.notify') onNotify(msg.params)
        else if (msg.id === 3) { done = true; sock.end(); resolve({ submitted: msg.result === true, rolledVersion }) }
      }
    })
    sock.on('error', reject)
    setTimeout(() => { if (!done) { sock.destroy(); reject(new Error('miner timeout')) } }, 20000)
  })
}

/** Continuous variant: mines every new job once and keeps going for durationMs. */
export function runMinerFor(port: number, worker: string, durationMs: number, log: (...a: unknown[]) => void = () => {}): Promise<{ accepted: number; rejected: number; rolledVersion: boolean }> {
  return new Promise((resolve, reject) => {
    const sock = net.connect(port, '127.0.0.1')
    let extranonce1 = '', en2Size = 4, versionMask = 0, buf = ''
    let accepted = 0, rejected = 0, rolledVersion = false
    const minedJobs = new Set<string>()
    const send = (o: unknown) => sock.write(JSON.stringify(o) + '\n')

    sock.on('connect', () => {
      send({ id: 0, method: 'mining.configure', params: [['version-rolling'], { 'version-rolling.mask': 'ffffffff' }] })
      send({ id: 1, method: 'mining.subscribe', params: ['hm-mock-miner/1.0'] })
      send({ id: 2, method: 'mining.authorize', params: [worker, 'x'] })
    })

    const onNotify = (params: any[]) => {
      const [jobId, prevhashStratum, coinb1, coinb2, branchHex, versionHex, bits, ntimeHex] = params
      if (minedJobs.has(jobId)) return
      minedJobs.add(jobId)
      const prevHashBE = stratumToPrevhashBE(prevhashStratum)
      const branch = (branchHex as string[]).map(h => Buffer.from(h, 'hex'))
      const target = targetFromBits(bits)
      const jobVersion = parseInt(versionHex, 16)
      const ntime = parseInt(ntimeHex, 16)
      const versionBits = versionMask ? (versionMask & 0x00002000 ? 0x00002000 : (versionMask & -versionMask)) : 0
      const version = ((jobVersion & ~versionMask) >>> 0 | versionBits) >>> 0
      rolledVersion = rolledVersion || versionBits !== 0
      for (let e = 0; e < 0x10000; e++) {
        const en2 = Buffer.alloc(en2Size); en2.writeUInt32BE(e, en2Size - 4)
        const coinbase = Buffer.concat([Buffer.from(coinb1, 'hex'), Buffer.from(extranonce1, 'hex'), en2, Buffer.from(coinb2, 'hex')])
        const root = applyCoinbaseBranch(dsha256(coinbase), branch)
        for (let nonce = 0; nonce <= 0xffffffff; nonce++) {
          const header = buildHeader({ version, prevHashBE, merkleRootLE: root, ntime, bits }, nonce)
          if (headerHashInt(header) <= target) {
            send({ id: 100 + accepted + rejected, method: 'mining.submit', params: [worker, jobId, en2.toString('hex'), ntimeHex, nonce.toString(16).padStart(8, '0'), versionBits.toString(16).padStart(8, '0')] })
            return
          }
        }
      }
    }

    sock.on('data', d => {
      buf += d.toString()
      let i
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1)
        if (!line) continue
        const msg = JSON.parse(line)
        if (msg.id === 0 && msg.result) versionMask = parseInt(msg.result['version-rolling.mask'] ?? '0', 16) >>> 0
        else if (msg.id === 1 && msg.result) { extranonce1 = msg.result[1]; en2Size = msg.result[2] }
        else if (msg.method === 'mining.notify') onNotify(msg.params)
        else if (typeof msg.id === 'number' && msg.id >= 100) { msg.result === true ? accepted++ : rejected++ }
      }
    })
    sock.on('error', reject)
    setTimeout(() => { sock.destroy(); resolve({ accepted, rejected, rolledVersion }) }, durationMs)
  })
}
