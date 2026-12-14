// shot.ts — point two mock miners at an already-running server, then screenshot the
// live sonar status page while they are online.
import { runMinerFor } from './mock-miner.js'
import { createRequire } from 'node:module'
const { chromium } = createRequire(import.meta.url)('playwright')

const A = process.env.MINER_A!, B = process.env.MINER_B!
const running = Promise.all([runMinerFor(3334, A, 16000), runMinerFor(3334, B, 16000)])
await new Promise(r => setTimeout(r, 6500)) // let shares accumulate while connected
const browser = await chromium.launch()
const page = await browser.newPage({ viewport: { width: 900, height: 860 }, deviceScaleFactor: 2 })
await page.goto('http://127.0.0.1:3335', { waitUntil: 'load' })
await page.waitForTimeout(4000) // let it poll stats.json a couple of times
await page.screenshot({ path: '/tmp/sonar.png' })
await browser.close()
await running.catch(() => {})
process.exit(0)
