// @ts-nocheck — Playwright harness (global install via require at runtime, tsx).
// mining-view.ts — render STATUS_PAGE with a mock /stats.json carrying a `mining` object and
// confirm the Network trend chart + Recent-blocks table render, then screenshot for eyeballing.
import http from 'node:http'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
const require = createRequire(import.meta.url)
const { chromium } = require('/opt/npm-tools/node_modules/playwright/index.js')

const src = readFileSync(new URL('../src/server.ts', import.meta.url), 'utf8')
const start = src.indexOf('const STATUS_PAGE = `') + 'const STATUS_PAGE = `'.length
const PAGE = src.slice(start, src.indexOf('`', start))

// synthetic but realistic network data: 100-block difficulty wiggle ~545-560G
const TWO32 = 2 ** 32, SPACING = 600
const diff: number[] = []
for (let i = 0; i < 100; i++) diff.push(545e9 + Math.sin(i / 7) * 8e9 + (i % 5) * 1.2e9)
const hashrate_series = diff.map(d => d * TWO32 / SPACING)
const now = Math.floor(Date.now() / 1000)
const pools = ['ViaBTC', 'AntPool', 'Unknown', 'NiceHash', 'JCBCH', 'SoloPool']
const blocks = Array.from({ length: 14 }, (_, i) => ({
  height: 981693 - i, time: now - i * 620, pool: pools[i % pools.length],
  txs: 20 + (i * 7) % 60, size: 20000, reward_bch: 3.125 + (i % 3) * 0.001, fee_bch: 0.0004, difficulty: diff[99 - i],
}))

const mock = {
  status: 'mining-ready', chain: 'main', height: 981693, synced: true, jobHeight: 981693,
  difficulty: 5.4657e11, netHashrate: 3.91e18, poolHashrate: 2.4e14, series: [1, 2, 3, 2, 4, 3, 5],
  miners: 2, bestDiff: 7.4e7, blocks: 0, feePct: 0.5, stratumPort: 3334, rentSignal: null,
  workers: [{ worker: 'XP', label: 'RayYork_S21XP', addr: 'bitcoincash:qz77ccc', fallback: true, online: true, accepted: 247, rejected: 0, bestDiff: 4.06e7, hashrate: { '5m': 2.39e14, '10m': 2.3e14, '1h': 2.4e14, '24h': 2.4e14 } }],
  mining: {
    ok: true, height: 981693, difficulty: 5.4657e11, hashrate: 3.95e18, bch_usd: 185.96,
    avg_block_sec: 632, window: 100, diff_series: diff, hashrate_series, blocks,
    pools: [{ pool: 'ViaBTC', blocks: 16, pct: 16 }, { pool: 'AntPool', blocks: 14, pct: 14 }, { pool: 'Unknown', blocks: 70, pct: 70 }],
  },
}

const server = http.createServer((req, res) => {
  if ((req.url || '').indexOf('stats.json') >= 0) { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify(mock)); return }
  res.writeHead(200, { 'content-type': 'text/html' }); res.end(PAGE)
})
await new Promise<void>(r => server.listen(0, r))
const port = (server.address() as any).port

const browser = await chromium.launch()
const page = await browser.newPage({ viewport: { width: 1000, height: 1400 }, deviceScaleFactor: 2 })
const errors: string[] = []
page.on('pageerror', e => errors.push(String(e)))
await page.goto(`http://127.0.0.1:${port}/`, { waitUntil: 'networkidle' })
await page.waitForTimeout(500)

let ok = 0, fail = 0
const check = (l: string, c: boolean, x = '') => { c ? ok++ : fail++; console.log(`  ${c ? 'PASS' : 'FAIL'}  ${l}${x ? ' — ' + x : ''}`) }

const diffTxt = await page.textContent('#mdiff')
const hrTxt = await page.textContent('#mhr')
const blkTxt = await page.textContent('#mblk')
check('difficulty headline', !!diffTxt && diffTxt.includes('G'), diffTxt || '')
check('hashrate headline', !!hrTxt && /EH\/s/.test(hrTxt), hrTxt || '')
check('avg block time', !!blkTxt && blkTxt.includes('min'), blkTxt || '')
const mline = await page.getAttribute('#mline', 'd')
check('trend line drawn', !!mline && mline.length > 50)
const blkRows = await page.$$eval('#blkrows tr', trs => trs.length)
check('recent blocks rows rendered', blkRows >= 12, blkRows + ' rows')
const firstBlk = await page.$$eval('#blkrows tr:first-child td', tds => tds.map(t => t.textContent!.trim()))
check('first block row shape (height/pool/txs/reward/age)', firstBlk.length === 5 && firstBlk[0] === '981693' && /BCH/.test(firstBlk[3]) && /ago/.test(firstBlk[4]), firstBlk.join(' | '))
check('no page errors', errors.length === 0, errors.join('; '))

await page.screenshot({ path: '/home/claude/hashmax-solo/test/mining-shot.png', fullPage: true })
await browser.close(); server.close()
console.log(`\n${ok} passed, ${fail} failed`)
process.exit(fail ? 1 : 0)
