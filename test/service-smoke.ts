// service-smoke.ts — point the continuous miner at an already-running server.ts.
import { runMinerFor } from './mock-miner.js'
const port = Number(process.argv[2] ?? 3334)
const r = await runMinerFor(port, process.argv[3] ?? 'smoke', Number(process.argv[4] ?? 6000))
console.log('miner result:', r)
process.exit(0)
