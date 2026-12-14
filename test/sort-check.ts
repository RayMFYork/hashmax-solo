// @ts-nocheck — Playwright harness: loaded from the global install via require at runtime (tsx).
// sort-check.ts — render the real STATUS_PAGE with mock stats, click column headers, and
// confirm the Workers table re-sorts. No node/miners needed: we serve the page + a mock
// /stats.json and drive it with Playwright.
import http from 'node:http'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
const require = createRequire(import.meta.url)
const { chromium } = require('/opt/npm-tools/node_modules/playwright/index.js') as typeof import('playwright')

const src = readFileSync(new URL('../src/server.ts', import.meta.url), 'utf8')
const start = src.indexOf('const STATUS_PAGE = `') + 'const STATUS_PAGE = `'.length
const end = src.indexOf('`', start)
const PAGE = src.slice(start, end)

const mock = {
  status: 'mining-ready', chain: 'main', height: 981600, synced: true, jobHeight: 981600,
  difficulty: 5.57e11, netHashrate: 3.99e18, poolHashrate: 4.6e14, series: [1, 2, 3, 2, 4, 3, 5],
  miners: 4, bestDiff: 7.4e7, blocks: 0, feePct: 0.5, stratumPort: 3334, rentSignal: null,
  workers: [
    { worker: 'Desk', label: 'RayYork_Desk', addr: 'bitcoincash:qz77aaa', fallback: true, online: true, accepted: 710, rejected: 0, bestDiff: 1.39e6, hashrate: { '5m': 9.1e13, '10m': 9e13, '1h': 9e13, '24h': 9e13 } },
    { worker: 'S21_2', label: 'RayYork_S21_2', addr: 'bitcoincash:qz77bbb', fallback: true, online: true, accepted: 1532, rejected: 177, bestDiff: 7.4e7, hashrate: { '5m': 2.1e14, '10m': 2e14, '1h': 2e14, '24h': 2e14 } },
    { worker: 'XP', label: 'RayYork_S21XP', addr: 'bitcoincash:qz77ccc', fallback: true, online: true, accepted: 247, rejected: 0, bestDiff: 4.06e7, hashrate: { '5m': 2.39e14, '10m': 2.3e14, '1h': 2.4e14, '24h': 2.4e14 } },
    { worker: 'Fridge', label: 'RayYork_Fridge', addr: 'bitcoincash:qz77ddd', fallback: true, online: false, accepted: 1016, rejected: 0, bestDiff: 3.88e6, hashrate: { '5m': 0, '10m': 6.5e12, '1h': 6.5e12, '24h': 6.5e12 } },
  ],
}

const server = http.createServer((req, res) => {
  if ((req.url || '').indexOf('stats.json') >= 0) { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify(mock)); return }
  res.writeHead(200, { 'content-type': 'text/html' }); res.end(PAGE)
})
await new Promise<void>(r => server.listen(0, r))
const port = (server.address() as any).port

const browser = await chromium.launch()
const page = await browser.newPage({ viewport: { width: 1000, height: 820 } })
const errors: string[] = []
page.on('pageerror', e => errors.push(String(e)))
await page.goto(`http://127.0.0.1:${port}/`, { waitUntil: 'networkidle' })
await page.waitForTimeout(400)

const order = () => page.$$eval('#rows tr td.worker', tds => tds.map(t => t.textContent!.trim()))
let ok = 0, fail = 0
const check = (label: string, cond: boolean, extra = '') => { cond ? ok++ : fail++; console.log(`  ${cond ? 'PASS' : 'FAIL'}  ${label}${extra ? ' — ' + extra : ''}`) }

const def = await order()
check('default: online first, by 5m desc', def[0].includes('S21XP') && def[def.length - 1].includes('Fridge'), def.join(' | '))

// click Acc header (7th col) → desc by accepted → S21_2 (1532) first
await page.click('th[data-sort=accepted]')
await page.waitForTimeout(150)
const byAcc = await order()
check('sort Acc desc: S21_2 (1532) first', byAcc[0].includes('S21_2'), byAcc.join(' | '))

// click Acc again → asc → S21XP (247) first
await page.click('th[data-sort=accepted]')
await page.waitForTimeout(150)
const byAccAsc = await order()
check('sort Acc asc: S21XP (247) first', byAccAsc[0].includes('S21XP'), byAccAsc.join(' | '))

// click Worker header → asc by label → RayYork_Desk first
await page.click('th[data-sort=label]')
await page.waitForTimeout(150)
const byName = await order()
check('sort Worker asc: Desk first', byName[0].includes('Desk'), byName.join(' | '))

// data survives a refresh tick (3s) keeping the chosen sort
await page.waitForTimeout(3200)
const afterTick = await order()
check('sort persists across refresh', afterTick[0].includes('Desk'), afterTick.join(' | '))

check('no page errors', errors.length === 0, errors.join('; '))

await page.screenshot({ path: '/home/claude/hashmax-solo/test/sort-shot.png', fullPage: true })
await browser.close(); server.close()
console.log(`\n${ok} passed, ${fail} failed`)
process.exit(fail ? 1 : 0)
