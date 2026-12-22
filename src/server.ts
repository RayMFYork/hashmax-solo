// server.ts — HashMax Solo stratum server entrypoint. Start it next to a BCH node
// and point miners at it. It tolerates a node that is still syncing: it keeps
// serving a small status page and starts handing out work as soon as the node is
// ready. Config via env (see below).
//
//   HM_NODE_RPC     http://127.0.0.1:8332    node JSON-RPC url
//   HM_RPC_USER / HM_RPC_PASS                node RPC credentials
//   HM_RPC_WALLET                            wallet name (only for getaddressinfo fallback)
//   HM_PAYOUT       bitcoincash:q...         miner payout address (gets 99.5%)
//   HM_FEE_ADDR     bitcoincash:q...         our fee address (gets 0.5%)
//   HM_FEE_BPS      50                       fee basis points (50 = 0.50%)
//   HM_STRATUM_PORT 3334                     stratum listen port
//   HM_STATUS_PORT  3335                     status web page port
//   HM_INITIAL_DIFF 65536                    starting share difficulty (auto-ramp tunes it)
//   HM_VARDIFF      1                        1=on, 0=off
//   HM_TARGET_SHARE_SEC 12                   auto-ramp aim: ~1 advertised share this often
//   HM_POLL_MS      3000                     template refresh interval
//   HM_REPORT_URL   https://www.rayyork.com/api/bch/report   durable stats ingest (HM)
//   HM_REPORT_SECRET                         shared bearer secret; set = reporting ON
//   HM_INSTANCE_ID  hashmax-solo-1           stable id for this instance's rows
//   HM_MINING_URL   https://www.rayyork.com/api/bch/mining   network mining stats (trends+blocks)
//   HM_GEO_URL      http://ip-api.com        peer-geolocation base (set empty to turn off the globe map)
//   HM_CHAIN_BLOCKS 15                       how many recent blocks to show in the chain strip

import http from 'node:http'
import fs from 'node:fs'
import crypto from 'node:crypto'
import { RpcClient } from './rpc.js'
import { JobManager } from './jobmanager.js'
import { StratumServer } from './stratum.js'
import { loadCreds, saveCreds, clearCreds, whoami, getBalance, searchRigs, normRig, ensureProfile, createRental, listRentals, normRental } from './mrr.js'

const env = (k: string, d?: string) => process.env[k] ?? d
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms))

async function scriptForAddress(rpc: RpcClient, addr: string): Promise<Buffer> {
  const v = await rpc.call('validateaddress', [addr])
  if (!v.isvalid) throw new Error(`invalid address: ${addr}`)
  if (v.scriptPubKey) return Buffer.from(v.scriptPubKey, 'hex')
  const info = await rpc.call('getaddressinfo', [addr], true)
  return Buffer.from(info.scriptPubKey, 'hex')
}

async function retry<T>(label: string, fn: () => Promise<T>): Promise<T> {
  for (let i = 1; ; i++) {
    try { return await fn() }
    catch (e) { console.log(`${label}: ${(e as Error).message} — retrying (${i})…`); await sleep(Math.min(5000, 1000 * i)) }
  }
}

function readBody(req: http.IncomingMessage): Promise<any> {
  return new Promise((resolve) => {
    let b = ''
    req.on('data', c => { b += c; if (b.length > 100000) req.destroy() })
    req.on('end', () => { try { resolve(JSON.parse(b || '{}')) } catch { resolve({}) } })
    req.on('error', () => resolve({}))
  })
}

const STATUS_PAGE = `<!doctype html><html lang=en><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>HashMax Solo</title><link rel="icon" type="image/svg+xml" href="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNTYgMjU2IiB3aWR0aD0iMjU2IiBoZWlnaHQ9IjI1NiIgcm9sZT0iaW1nIiBhcmlhLWxhYmVsPSJIYXNoTWF4IFNvbG8iPgogIDxkZWZzPgogICAgPGxpbmVhckdyYWRpZW50IGlkPSJ0aWxlIiB4MT0iMCIgeTE9IjAiIHgyPSIwIiB5Mj0iMSI+CiAgICAgIDxzdG9wIG9mZnNldD0iMCIgc3RvcC1jb2xvcj0iIzFiMjAyNyIvPgogICAgICA8c3RvcCBvZmZzZXQ9IjEiIHN0b3AtY29sb3I9IiMwZDEwMTMiLz4KICAgIDwvbGluZWFyR3JhZGllbnQ+CiAgICA8bGluZWFyR3JhZGllbnQgaWQ9ImdvbGQiIHgxPSIwIiB5MT0iMSIgeDI9IjEiIHkyPSIwIj4KICAgICAgPHN0b3Agb2Zmc2V0PSIwIiBzdG9wLWNvbG9yPSIjRTg5NTFCIi8+CiAgICAgIDxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iI0ZGQzI0QiIvPgogICAgPC9saW5lYXJHcmFkaWVudD4KICAgIDxmaWx0ZXIgaWQ9Imdsb3ciIHg9Ii0yMCUiIHk9Ii0yMCUiIHdpZHRoPSIxNDAlIiBoZWlnaHQ9IjE0MCUiPgogICAgICA8ZmVHYXVzc2lhbkJsdXIgc3RkRGV2aWF0aW9uPSI0IiByZXN1bHQ9ImIiLz4KICAgICAgPGZlTWVyZ2U+PGZlTWVyZ2VOb2RlIGluPSJiIi8+PGZlTWVyZ2VOb2RlIGluPSJTb3VyY2VHcmFwaGljIi8+PC9mZU1lcmdlPgogICAgPC9maWx0ZXI+CiAgPC9kZWZzPgogIDxyZWN0IHdpZHRoPSIyNTYiIGhlaWdodD0iMjU2IiByeD0iNTYiIGZpbGw9InVybCgjdGlsZSkiLz4KICA8cmVjdCB4PSIxIiB5PSIxIiB3aWR0aD0iMjU0IiBoZWlnaHQ9IjI1NCIgcng9IjU1IiBmaWxsPSJub25lIiBzdHJva2U9IiMyYTMyM2MiIHN0cm9rZS13aWR0aD0iMiIvPgogIDxnIGZpbHRlcj0idXJsKCNnbG93KSI+CiAgICA8cmVjdCB4PSI0NiIgIHk9IjE1MCIgd2lkdGg9IjM4IiBoZWlnaHQ9IjYwIiAgcng9IjkiIGZpbGw9InVybCgjZ29sZCkiLz4KICAgIDxyZWN0IHg9IjEwOSIgeT0iMTEwIiB3aWR0aD0iMzgiIGhlaWdodD0iMTAwIiByeD0iOSIgZmlsbD0idXJsKCNnb2xkKSIvPgogICAgPHJlY3QgeD0iMTcyIiB5PSI2NCIgIHdpZHRoPSIzOCIgaGVpZ2h0PSIxNDYiIHJ4PSI5IiBmaWxsPSJ1cmwoI2dvbGQpIi8+CiAgPC9nPgogIDxyZWN0IHg9IjQwIiB5PSIyMDgiIHdpZHRoPSIxNzYiIGhlaWdodD0iNSIgcng9IjIuNSIgZmlsbD0iIzM1ZmZiMCIgb3BhY2l0eT0iMC45Ii8+Cjwvc3ZnPgo="><link rel="apple-touch-icon" href="data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAALQAAAC0CAIAAACyr5FlAAAQAElEQVR4Aey8+69l2XHf9629zzn31befM9MzzcikLUuxItkmI0VSBAmhxYccyqGsSBoOZ0hGiWMngI3YojjkNEBIQ1EUZUr+MfkPEgHJbwaSIIaR/GJDRmwgiSzYcRI9HFimIIvkeB79uPecU/58a+19zrn9mOnHHdrTfTb3qVXru2pV1aqqvfbj9rC78u5vf9d7/u3xXPNbvMXkcY5DFxFaH2s+Ys1Laz5izW9xDcc6JhFrXu/wuHWZKWlLtxG4PQJt58gI6r1RRaz4hjS6xR+7OLSdI6pqGm27SOM36RZv0XiM4sDO4dVGBE2Ruj4SCgDd4o9vHNg5fL/wzhFcGVs+CUGaEA03jzPf+fkic0vvJwK1l9RT/KM9q0txqahoFN3y2zgMNdDJVwDEVwNNptrV0PiiWXSLP3ZxoDh8T6FCqAmKAJraRBpflbHF9XjFgeLwLsqqfV1QI+LYRBqvGm38Jt3iLRqPZhw6bieUA1XBnrHijXCDqWaLOwyqHXSMiZGRf4Tj04mPG2Jf4ArIFU+trHjuMit+izsCoh7WsXqE49N2jnqnZ82+Gra8v/tJ2zgEO4e4Gmr74Gp4OF651cMl9sjE019IXREp1RdSsbItTwS2cYhoX0jVrnjfS3PL5zYOrR7GL6QpcauFQLf8Ng5VA+POUbvocMVs+W0EKgLsHLWL1rMkb2Wujy1PBIgOlH0U+rjyHTto1QRvbhLvb47FlvdXnyAa7K7QxzUmFAc7R4uFuEIcEcdiy3+zYuJo/xtqi+KwZ64FcZlseaKwjQMRcByGL6QUB3tG/W0ltvw2Dq0GOt5gKxauFPO03F2gFIm/psPlFidYPJk9bnFg55DXnPJxC3V9GKZA3KxGtzjhIBqPehzazqGhPtpqt3QbgYoAf1vJVWXUv0Gvmwzv99xTSoLRLe69c4wJgVnF5NHG+UJaXzWqDoJ3+sz6rs7yt7gfviomw85a/GMUn/pCuromxMqpCe8lPH9RJcOe8a8DpzzLh60/+tcVh7Zz5HBNtJ1jS7cRqAjUzgGnjPAXMFfJlicC25hEdPKNNQOaOfK1k4M4RjyfbvHHND4ujvBVoqA0BB32D6nxUHGEZYhRjPwWJwLECkpIoPCPWnxcHDzvsD7vD7VbFO/eFh8j0KJBYHQSecRxvpB6hSzae0LdWbY8t9JWCI95TDoFL7JSEW35b0ocgiMdbAnqF4FwGb4Fr3vw7XRlaufAs2HPwGVuLSkOkC1+enHgIZ8KIL/+eKDsOnUB5Vz2ffbdsu+KnuS7btkkeXMgVU0DdNzbkmp4+/jVzoHbWIJKGHdlbHkicAoxCQ5ldPxPfac+lpOJJl1Cp11O+5j2mk6gWbSfTibTvoNO+n7aTybdIN/3ntt1EaQI+vbnaPW3FUehfQ91JbLV2XbtIluebDgaXPxE6T5iQiTJJCVGKrtYskNMqIapyP3OrN+ddLs7k90ZtN+bdnvwptqb5d5O7EJn2p0mMrNJN5tRKN2EUumsx7tIZ7fQjxWu57cjd7bQtEOxBsUSdMs/ZBwoJTLHldWxW3TLaU9NLHdmk91Jf7Cj/Vme2YszO3m4q8Pd7nC/h56F7nWHe/3hXne2qPGd7sxujzwVszPJnb6fdF0/EdXWkhdB+fEWPVTtKeauS4koVN3Flj/NOJC6EJXRRd1BJv3ebMqucGYvDvf682f68/tx8Ux/8Ux38VBF+0tnukuHPTz0wpnu4tkeev6wP3fQnTvoD3a7g91+Z4ddJCbURx9o7qg+pTMombYdTjoVvgsXnOuOuMC3umv8Jt3iLRr3GIdODmsf2Yunipz1/f7Uu8W5vY6auHQmqYMnz/ZPnu0un+ueOjuBXj4fl8/TjacvdE+dj6fPgwf4k2fjybPdxTMTiuaQfWU3uAftTDShPjpqYNnJtshd87DRe/RzNeuO8l1KloC6BsVhpPgtHg8ch2DbZ7Z4zphOJnuz2N/tz+135w/ErvDEWYqgI/3PXOyeuTB918XuysXuXRf7Zy7ATK8YmV65CD595uIUgcsXpk+d6y8dTi4e9of77B/d7qyfTaPv+64T+Qv2ELda5U4UjIQHRjZ4bfBvmd/aOSTLsSO1mdCsveTRwStq36x1SXLKYtl3mvQ8ZIi7yeFunt0TG8aH/9TsL//IwReePfyl5w+/+LHzLz979uefPf9zP3X+55499/MfO//zz53/uefOv/zcxZc/fvGLn7j4pU8++ZX/7Mlf/OTFv/pjF//D7zlz8bC7cDA53NPBrnYm3aRXR4XwOJDZsTqdch7ZOaoOqhrQH/yK5zvxigdb8Vu87dtvHgcixmXXd8tZr9k0D3a6w73uW5+a/tWPHDz7/bPvuDLlmVQ+FuQzcwmbXONMSwD2+GX4KdO8kifW6Xd8y87H33/+sz/xxLc+PT273+3PYnem2YR7lvirV4dwnH4eKbhISbV/0mx5R4B4Sw8ek1B0zFbP14pe3AL2d8Tl/p++f/dbn+rkClhAybrEM4nCHdN1fZDsVjGyZKse5fLb3rXzFz9y/ux+f7DX70y7aT+JTl03wd/gh55TzSMvzBWNdN3pJMXWLUgA5VZ+iBXBuGN8iBLvsdxTeCCdTbQ7yYNZ//4/sfMtlyp0EoXgKLoCKvfywVgwMxcmdIwhWI3ryQyz3vPUzgfee3Aw6/bazkFxyPcUPGkSTIffpA+Md8IjbLriEj43eGwYocIZ3eL3FocI51xdRHSTPvjqtTON3Vm+993ky/tEpUpRUkCpVg3jnSX6tATl4Iaou5HlJVk+9T3ftre3G6idTv1E2lOD4TxSkSJT9+Ynkm+Z39o5mqeyvxGmdgO/NviILe4IRJi+eXyCykh2F1q+iPezPnem4t2EOqgYiyMTViloXzyJgKcmvJeIw4VA4wzSZLvLpJ9Fnr4w3Z3GbOrKozJwKDhQFrClMjNizWuDj7gPnIrDITQW9cSU3Rpp+QWSOSJtdIu/aRwY5O2y69QHLyz9tOcRkigS5IWzI/NjRBd0UuPOIWT4jVQMuj5C/KFDEaYHuzzLaNqxM4mdIshh00V9iInO1Knky8bEUlCKnZR5U29R5iVt8fuNT8eF67gxz/XRaUqNVNaktk+Q76oSQi0GFFBOX5xyp/ChYrjvGPeekewc8kG1sWd00aGfudFB0hMZPLV8ldZWcPiLhS3/8HGIJEVkKkmZ948QFIzwZi5EMbjjKkGILidXPpTgs6+oyYjBunQHefxqu4tpR11E9uFXlJAlisKdJt/hJ17cSjGBIQr2FrrFW0zeKg6E1GmWgj0/1AlABDnIYZpvFWBIHAsgdgW4ViUpAFfDhjwIahiop5NQRy8U7jFUmppvm/St/MQQk9f0pDzFbSB0koopJ5EsZIvfVxyiruxw1IasZ/Fqx8INiPwWEzxPSMgi2SgdVwzJbntJes8QNBgZssMuVSlcI5RJaBilXfO5IaMN/u44G1fKqm6j+LjFicBDxIHZxBYaThHtkBJAh7ueP8yPuUcKawibegD5YWcAoUPiDXuyH2vcWqvbtATjxdOeBt4Fzy/KcIljnUI0jwdbnJg8ZBxUUYVqPJw6+CTUZM/PpPQCNhdFlww4y+wWDBhfukXew2b5wUZpDgQqdwbfhjx65wgsJTUhqq/xGFvxgQceDZAtHhWre4wDAY0ShaxOP5OS+zSQjUrBt69UtCcIEfG648DcKula4S0mXROoV9yPP2TwvuSHnQMjtlfVp6Jt5xDO4UchKrrF7z0OJekMkxUlDFkHI6m1T0gBUPhYMc692pFVH6lASCoC5WJWOypfS6jetrxgjD3DJRBVg1B8h7IeKEuCjrwlR16PL573GoeKJKlMOVr0xJFJx9/Ig8rgG4YhEHdgN8561wXmCRQq10rmklkkBbF4+/PV4VeWv1WDLMC+D8gWbxFolJxwETV+k94dp4gQJJGEVTlnD0gRb3q1c9Bx1sVR7C2dQSaAs80STda3VAHe3a7FMHyLt/cv74dhnGYi9qADb4808AzgXCEqusXvLw4EMLjuJ5UvYiwC2Hh3GK1z887CKFhqlHSaReyRD3800XCkUAUoxlY8Yyv+4fC2c6DPpYiN5lazt+VPMQ6Zc6LcQjpQ+pzrZwvfR8gmGHSQqTRn+lnEf7cjS8XbsdTbnS8/c2BDHM0jaPGJdyPPPriS2eKEh2jcaxwsLeTbJd6ofLCXuGGISBet+0hhzjvBz0LoFLgilqdjATFRHLW1rPjTylcXqGzW7ARGMEV9gsIbcpHSKxZ+K+8AJRF5k/hYhFgJKdWRzhe9FumC/FXUDKpKUxD1oRpqn0iJ91vVAU/bqBSICml+a2qsabcYGofRELyhwZ9i4e8F528riPvb10oZC4EvusUJ4wPEp82qKDp9vqHQ4ZkUijrTXKyzlrBMUVANxdMJCy0gPumk2yH7WW+wBiRSLx81fsr5qp1DPFY3+5ga+MDsFh8j0KIhYpL3Eh/kQj6gZM1RdY9fMuR68dWfC2gmqPcVi+aC4QKM1ICJGiQGjYfIWl28QhX+uGE6nSgRQRM8VkiAWIs9afwmvZt8PXPwxlwzfR99CB4b5XI89nqIpvPZ4kCG0rlxXmkzxVG0nkCD8XWVMBMAgUHS2XQv6w2WZ9Kqp2HnKCXsFggQ86LMJ4MeAMcSeNEHwjsb01hluGIeM7nFK0kPFgcy69kthiI7/FLu5pyBlEzZJyiM6jibGo6BTyGvXCDJQLR/CTbKh0ISAqk0Bx1yRy9PC2fnUKxqDYfMS0UfVby9vrM6pYp3BEY+74ZvxER6i/iwSaQqkU2bsDB0seMOw6SQTogBfquz7iz1vtqqBEnGMpfIgzT5hGNeoiqKNQ17lTI9HXzcOai7TJtX0UeOJ5JdCNp3Inp9L/4i0U/EI+Bkoq7zf+vc9UU3+OjSkl12nYgQlLnoITdBX3eLlTyaRUUj7CaERsKLrI6plaiOhalxv8UEhqUm2SidzGVRSxpEwNPv5sMp4OwcaUupWs8jyJNLkgJlgZNeXSynffaR00lOYjnrctLlDN7/dRp8N5t0ky5mfdd3XdGSR6zPLpgojq5D5b3GSskMEWQaqGsCLgtJZzrp3ue/7WBKqbpXHzAaVFLenzyr9I6Ep2mD5ksL/pp/R+NkhbWwkq4L8jrpSS01EdO+35n1O9PJ7s50dzbZ25nsTid7s6npbuzOYm+3g+7vxO40wGeTfjbrJ30/mfTeY3qHOILsCPKWcZMFudH4hbaE8cinedU+QS8XViXLJrxrr+0ThsiMGuJGSFYrOJTQhdIxdQXAOncPj1MciRZ8X9HMQlS08UXfWThRis7R63v17BYTTfolpbA77Q92dTDT4W6e2Vme3cvD3Ti73x3uxdmD7uxunNs3bcjhfndmN87s9fsz7VM3E+1M/d8RTSbcaDhFyjpy/6bxIbbIRUw0JNlVAiJczEVR9zJhLRLc6sz7z141sDDlZ3mapk+YhSNrb19eOnEXxa81iaGylAAAEABJREFUldZ8bvDSOwsnbOJGoE7cF9gt2Btm+7M83KMs/P+Fcv6gu3hmcuGgv3gmLp7pLh1OLhVt/MUzvUfPdBcOe8rl3H5Plezv9tTWzrSbdF3fWXPHk4talKS7xweRzLEmtKoSRShzQZqtgkKjMV2IOtBSqyMXZlNhXMjT5T1FtiiZ5m1Uemic4rBeXIrAKLw2eCMRpqDvIJycEUZoH9xHxH1hb1r7xH5PTVw6jCfOdk+d7Z86110+zzl5+kL/9IW4fL6/fD7gL5sHN4LMk2f7S2cnF85Mznkj0d5OUB/TSdd1QW2YkHwHiL22xcqUMSImURPZ8pmWQXRO19cjwwnbp6DgrhIaJkPFKD9OhtdPJEtGqScEwtXjMQRHWx4cec8c+QfEKQ5r0VBlwpIeAV7kSV0sJ733jN2ZDna5cUzO7+elM/2TZ7unz1EH3ZUL3TMXp1cuTmCuXOyvXOyuXJxd8f93yuxdl6bwz1ycPn2Bc/LUuQlby4UzHbebgx0/l0z7mPTUhxyxKHp73Jw7fn4CULoCRjqPgDXiTKMi0WAEqFggWNNqXDfUE3ZMaRiBGyahvyYZGXkre1i+FUe0Pcq2WGHpfefyxC0UXWTfRd/3OxP//y2d2eNhIi8d9j/y3p2/8mcPv/CxM7/8ifO/+PylX3ju/Beeu/DzH7v4Mudz/r9Mefn5i5y/8MITv/ipJ778n1z+1b/w9C/99OW/9ucvfeR7Dy+d7c+f6c8M//cY3ZTiiK4Lpw/ypjEUQll3FmdQJ/5thyqzmzS5j1A9vLuymBqFhBE1StcaxfE25q4VRwZWRu8eAZ7dniC2/++UnVnu7/Rnd7tvvTz9mR898+y/v/sd75oe7PYs0zlw9Jci7o4AnWoq9sSjZHRmt/+Ob9l94f0XPvuTl//40zvn9ruDvY7diJfhaR98ksAW1xTCq/nFH1lXttjy7KiICYoZynWVGLdY+1ETMIlkfVmHl0peHGkc+SU84ElbCQhyujjfOay2dLMLPRJ8KDikvptOJuIFlXeNw339hffvf+vlPghhDru0OFIg1IHZFB1yIMs4B6u/ZQTVk8tvf9fOX/rRi4f7/cEOG1I/82OHOl5DJJQwm3aYLo4xnm3AOudNDG1YbBQ51b8PNRPkXujK5qF8MLskN3xGlUdG/W8b32HY5m0gHw2ezTC07Ht1nXb63J0m+8Sf+Y6df+tSLbJWS/TdqV9Lp1JefssKPAlID1syyFnVSi7fc3nnQ+87PNjt9nZE5U2wErwTWUeUuJVIm7zqQBlgrvYM66wBE3/tcJvydKitt2podiXeb1VHmlqVsqigiAcKdco8O0fZ8OoIgbXz3iys5TsS75rnwUL6aadJnzsT7U313vd0Icb4NdpXkFmy3xJzvLsjkykHGoqs6TpzIgGp7/62vb2ZdiYx67s+gicbqQ8LZ5Hb4gYqIcBwxOo9dq7mCDSbDwD4s5Ic7yxpRCWjlDs83eAlE1uv8Xmb3UQahQ+Od8H9OTXSsn4CCUwEQcGPbyr+4HY7nkWTbSMiNJ1MphPtzvKZc0M1eIUiru26FDmjB13VBxBLBky/KxJcZ86zLMSgrlyY7c662ZS3FZ9IBiUZijE+y6V5pkSLGxKJHhroXGHGP8KOI1Ajgz/gWAfIqoakXzJu6XjAbKAl+WFEMdr1xIE/Hbx2DtaQGY3alZFvSKPvKLyr4PFHE3/n6Ptp13MXcFDr7p5pFhosyiw5EzwRLTpWA0ODpJGxepYHe91soknfcVshFz2VkclECmCIYUUMjTngKKqztGGFTsJbDClbF18yJKYrF1CPauMoSTVqn+vfc9BV2c2sKScpYg+Ns7LwGlhl2t9Hgac0HLUgun0XfZc8GbjD+giZFvBeK3xDcuG4Iz0iKkQ1ChxkLhHhQlKloSqjj058QbeyiIESPfHekuSJ1GXxYgzFagcYTIoZmXNTCYHEIkLpTkI1Ho1PIYlXJSloQBKZwGK8bbmjOLySZgP3miXoO5fnSsR/ItZ1DmEfAdMiDg0WJoUbV8lQAQ50G2C2VNVAk+OdJRjM9nUSWNQc9y4o0hEeDOylI4lg45uNoEg8A5kyRTd9Z8kU0EAlxBgGgWo8XDGWXwIgaSpLwucgZ4tvX+46sRqsPVqU1bAuTgc9iCAseRTRr7Wap+PoM5L8aoaHgRl13SBpICs3WiCUxcuUNxQD1q8sMWtJ5qDpBEWM09lETKnga0eCwAqkZGVKHRhmvm0xHOFn4eBDSqpJNupOk0TWM5meAHey/lC4iwO9nBGYpvUZ8Y7nawEOTRdhPkVTkSSiQ/RFPlJFjaSzTlJUkkN9qA5rKKZp6DoDiNVpvgaZeGdeMt7mZs7dKaghmDRy250lB2SJFSQHKvznd+KMsIIGRZwavy6OxH5Tj/VHi3e0Wh2wQKpBviJhnZXCESATRWufKBkThKpZxaNkHKBVCu4lbp4gF0gp40KfawXBNb68stoUNKWy1Wp0Saf5AK7bjnvx4QFk1sVxm8VHCZgr1/mgDljbEOts0ZfzkSIfVAyjGu4jAlpJiizK1zHMfZ1oQHMKZVbBnWWwUl6JI6iYBcNI0oMO8nz7SmDPAld5dZKp3kBOuXlMiqOilvNVBfi7OAFPcH9rIvzkg46BVUPdBDljsNGSHGYhdM9nKc3crE7zNX/1TUzlW1Wq5MoYZlXFaOPIhTs1aubt/PF61uyYDjtPxWngq8IH/p2Fl+ekUlqwtvJ9/FtorqOvdD6abKbjnu3JIx11ZlWevFswCo+kqbRkzDL1g0e8aBYVcvw8ODZMG7qI1rBbV0mbAQ3eklS+afCKSStRcVjDUKPu8b3DDejipF2Qwe7D4F1E+LqwS4ooHqqRl92LeAfieO4Qlf9Jh1WOmajVaDyyaoIcxLiHp8S0yhaz3MlWMVpVzzIQQQLK+F3jUxliVDAqWfnIYrOxtZ+ZxVbT704NgpjHNzdAQVt10/ShGR+gUkRblSUiioc+HF47R72jC3tlKaGPAE9ECVRbC8sR4atGA+XOYrYiXlJkwnEvAF412wiakDxB0cGct46bRIaQVB2oZiKsczdUalkRFP3ImiJQkrQMuHYtv6TbNDHIWd1MfKj9w1mDT4+cFu+dA124VTSKEhqMvsN5x1UmFS+RFceNBtaUfBB3Ft7y0aSMMDjsE0iOezhzPQHEZ0VpiA/BispKOIW3xI3BxAdM+GRq60H52qEaSXHYuqfDDoK6bT9jzC6UPAw3trir3SgPbf1hZLxz1HwVbWt7JHiCTAhTwf+cb2LLOae3ykRwj09xsItEIMQgAQVYnRv7/FAxRjR+Iy9VLRNQxZCtFa+wJOI+k2fSqoDAVM5NgauJogKvOxcMM60cJL17lZssCRjIT1G61dbp585vK6sqw6dHiW+x9LdJieC7KyI7JxPEHSTTmYY3XOEvggzASFW5SWtAcpyVSLRYtWpqPHSFD7zIGap4lxZvsIMGhMByTguiqhh4JezJbzACwULzoe4skqLHDVBZifUPtvKUeRdHlHNQjEETF21cbxNPCLpQSNB75x/AN9tIh1UUyCoTDmiNtGUmioGKFhkrpjJRo5AhFAjS4WuVJZcGkQp3zKegdKDrGLYpJZM5p00JysIVq/fYqhKJgcwT9Yqk5ccnZWaBKHk3sbDEDBcJFiVB13ZPI6cuDjSqreFto7Ukew/DGji7TvxZs+sF0/7V1u2U0QgLSFVJsgYCpHvzU2QOSaTrdJTp0jRa4auRIpUVlGPRd5mSiaIMO0SWbxqdP8B6EHRu4C2wKbziGeOkOqEGqw7wwarnMm0DxaawLvaquEXtQiBNMKuBFFPkFmHGTgfpcNjKpHKr2TpNnkWhmZPc89dzzkmf054/oy+nXXLOJjntl9Me6v9mddrHtPc/7J5OumkXCHNOJ9n3y75ziVBM3G2JqqRw81Y+i8MyyLYUKudAMkYQF/ANX9GoZxGUN0Q5bD9iMcyyIt0hbimm3AFHVmISFmO9W8hHigFbKc3ImB+t264h+UDSjQZ5CeaOtu7mwwPgFAf2xVFuwduLkQcmfNAHwZlT4YguRE3wN+5JJ9K8M5nMppPd2XR3NtnbmexOJ3uz6d6s35sBTvZ2ur2d4PR/pwo/63emk9lkMu0nk77r++w6/iIarg8M2FkacYw+Gyq+KqDily2QrSYQ5Ux+HgtnxbkHQFFNZMkLZmQ9gbIERNtuD488FERIyEdN8VQ6Iw+LEuiIY6oMJD6AMcIJUhSd4MAAprkwXJ0snq5PEJoU8rTlBuLFJvQW3tBd/fHgW8tTHBZsS2EJkqMlHw+FB3qUwbXeJZUx6dgVtDOlAqiDPNjRmZ083NXhbh7ud3X2h3vd2TphDne7s/vdmT3/d6oHO7G/o70dUS6zvp9QId2y6whRYgR3y9k0FRQASs80CU+1HqnlecDIsGLGo3DTdJUgCQ9F0uegb3inzaqYpsCjxQ0K0LWC1vwwH1ebzjbieR5xBYNgEWSg1UBKvrdKfrlAw2AdUeYAlsSwklt5a7fIQ+AUB26kCLW1nB4fVEZ0sexD3DJm0+nurCfNZ3bz7MHk/EF34czkwmF38XBy6YwuHcalw+6Js/2ls92lw/6Jw+7S2f7iYcfohTPdhcPJuYPucK/f3/WOsjPVlH2ka3eZ0fO7+a8YMkeckKXTqOrZMEGH2LZo87QB1HjHY5QXzwHFr0ebZtRbjib15j4kU31aNAVlXtTXDtCUkWbXNBiUD2qCZhhWjP+2Q+ycFrEaeFyT4FN38+GBcH/nsN7yKItWtOJheDSEolP2EbVnTOs/VY3Dve7CAdWQTxz2T57tLp/rL5/rLp+fXT43eeb85Onz3dPnJ5fPd5cvjPy57qlzkycOu4uHM+rp3P7kzA43nd6PKZNpF7y5EcXEFhZZxeCzHxTD/497iiFqDKQ4MqsmNAyII807ziWq4U0EfQsP5jIGHGSQBEEelQJIyV8yaOzJnXmkkVzpOVGX9kfysGOvlVCzLgYaPtJlNDv0M8oHpth68W2s4afAdxhbrXvkWX6OvDA+8veMd15U14lnydl04v9yZE/cJi6ySZzpnjzbUwHPXOjrv1CdXrnYvetS8Zcmxc/edXH6rkuzKxenVy7Nnrkwffoi1dM9ea5nFzl7pjvY4RbTzfrkOaQL7i/CQ+xBm5/N9cYzBg616zR0ctjJq2dCnKtpOiorMp/pu0ym31CaDEmQNRhB4ZvFDTk1R5iErF9X3GRpVtEUR678YZg+p3F/7aglCArAYGb5hj90OAf9ssTAp9Y4PJ3RB9i1DJ17wJXsHNY+LD4b78YIexesw3EfOJaVojK64JVkOptof4cnjP7cvi6c6f/s+/b+q4+c/eJz5/76Jy986YUnv/j8xS88x/nEy88/8YWPX/rC85d/4YUnfuETT3zxk0996VNP/fWffuZv/MVnfvmnn/5rP/7UR773/BNnJ+f3+7P73f4sdmY9e1LfTfAxgjt0fsQAABAASURBVKtEHKPPOM3VIzGm4TAEm2Bv+XWhakJIrrKvOpwblla8h5CwxbeKD+PKED5inU6jEl4LPk74Iw5LLmRKx4aCWVJEVYzcGe0uZbGUdy9IrZpxA/BuLEkcYO8fH3YOHEULFF9uoQ+AUxn4POnFm+reTAczV8Yfe2r6s3/u7Md+YPdPXOnP7NbzHZdCsjpsLlWuR1FCNl6vC/CD3fjOd/s/Vf3cs5e/7cru4V5/sNftTjSbatKp2QruYaiq+c3/prcAdPhkIYBZVyomCqpdvSYmzpT1qDdJFV/ysHQaXYAUt2hWoKiFsoZb6Aq3fHLUjiUryPIBATqNVzuymhSqMhd2XjJNcYDQKZaeV4AYTdFcUdSu+E2vHgBn50ibhJBPK0ChCgEyjyVWVsi94Z2IJTnrYjKdameSB7v+b5H/8x/e++OXqyYYtm4rt2jxXqTxRUOgIFBHxLir59uuzP7SRy6dO+DBttvd6aZ91/cKvn1gESV39F+y/0IFv4EmubEwiP+FB43X7SSUcNqHZt3UkraOTJOEcrrroTYF87UcIwNvuwiBIB0KTaq1Sjo0QT/5wY4U4YZkEymarhKE1vJpebr3lxcrTzTiVNGBX/uZugXvonakIG7JEHsR1OuMB8VZBsnC5LRn59DubLI3yz/zndM/conK8DrtnOoDsI06E4XYqDgqFtxYxZ8d7dKAZ0HvuTz74PsOD3Z4jtFsEn2nnk1DGbJY3M3nRC8SA+UpGYthwDsHPAOmDh8sA/ZK46xQB2v5HIKDMF0EoMW/ddxckShO+YBiyxyQdTZVyjlxq0Evh3GUMwwy8G6ETLUK/pf8LAyPcKDPSJwKz7ITYzwvnQrFN/SQo76b8Mwxm5DC3N+ZvO/ds5W7LIxYQEGKOhMt9yOyWrCXLS2afKPf8+0HezvJMwff0yZ9V9/EevzvgvETa0ELuOOFW1m7emIQnXODyTi8EWa6yeaJGBg9KUTLQR4T6fpmjSkf1g/IC4jpCesl0xDBc45WPLHxVsLEE75pZavJDJRJllww3GIVXDyMBb9m5fSpL/IKBLWGq1B7kYYekCcRwQqkvgtyN5sEd5ZnzqO8ZWLIdFaUsRNMyAVWs/YGELGv0Dfu/ZzV0yscSFcu9rsz3mY16bFARFCg8DMXJm7zmfc9JtfpYRTQmM4VzZ8agxSOrSgcpQCmK98Kb4IrZ8R14M5tdld4WwFF1NSpDnjaxAX7EJqkBl72TXSsVeNRPpRv7L4MGkelYD2EdSuoKafJUxxJCHApsKRT4/vgWYA/lwTPpNMJLyzru7swlmUsfRXWkoCAB9qQkTq6YyWZ399xZcx6+W0lgv0pPDUjaJMfWkJRlIHk105DjWtY0dQcbLQF27IFPeEbc9Xki7prWX5UH7072I21D+Ys2nYIONfZHBS7gaOqnUyqFQxUxn3NwMjyboc4mAWrqeaxbp4fk4IRgTAAjUIekKc41Gqw6GnwkVFaowv2fJ4ZJ36VmNvBiiwrXPPLWn/h2AaHekHLdW68o+BcWtK8NOnVsSl1EZ0cUCyyczCTSJgG4qgqijLYZt2Ujs/RIsOZc5QAFN+sSGM+VAdZdJuKkPiLuTu2JHaIaputovQR3/Ah5ykf7BCMlRX0+Gox7xFq0b4xTSu7Cet3V4/DgwsESUcGPc2WV3wXHxBvMkU3/LlnefImYbT5ZQ4v0i3kgfBglkTiIl25XXB/qSWk18+qRG/INCyrbbSysvTekGkVmUMUarhIDrQP9RFoDg5xjD5Lwf+YbyqZ1hxhkt9oC9Yz7A+ywWAi6tFwx3zzE0FOPCk6+Abv0XTrOSUeUHSZglu74P1rvDi8S1UvbHFuqhJCVZz42gHAwGhXHOi2fCrq33YoCRcAI6VR0A1e9EHSLYQe86Hu3wfOpSdcrYlW4yqz0RyQxlviJPKmOIPoCXRHVgoxUedYHxbw8hzb4j3qWOD5WB9ARtwIZ3ggaZJQUshOYSp7xSQE7KN/RtwiV6PiSH4DRpQYMeXvGoXDM2yKog2kEjB4iEDN2qgP+g3FinXn4IPxkV/jgx6s4HYykaGKBognFl+aGCgghaTkK8QywIUMMcFKQ5kDfwtF+BakydwnzneO5ik0VubEzpPyYfogOAtjI4vSE1bk6NA2E1CDKeiw2mQQ37kgkFznAEkGcrlskkU9CggvFAwTpbIlDiObPhMndMqyWddrwoLMcZKxosMuIh8Lhm03kIFFxGhKQb2nyq6HxJH8WCgU56Gbdjf49Cx0MrdRlMa4W4Aw02dZRBSkSYovclJ5uICCqx1Js6H/rmt/KJkOkziqwFi+HXxnzcrlOvpeIRuLlyfztrwwAQEfrhVXQBsdaUMsiZ/W6l/5zOQVj5Jb+PTimDLq2fRkzljh3tVrHrpI85AJkBrFT9ttTzwNYaJFkVAWUSGJIeXtvDGhOOdFhXDCeyYsA/KRYjo4cEqm4/5KJ4tvipIxJcJqcnpbeHaOLMMpPGTdLt5T5OeJTutDOxagY3Rga7WMM8DKWS88lyEURMOslpUCuLW0WQzF0prdpUPyRnpH/2sc/WgZAgrnGcyHY3heQWg8dHhjzFx41oYkY0ia+m+/TPSYS/qOdnFxxK2HaTTMaBTj8NDCk1qBT6tPFU01bxGvaPTisEI+ISYs6uXu28V3EajHRNFT56UIL63WRijlI+dAlWiQMfcE2GsEsUiTNwWsDLWKgTLXEksF/4Mr/eZTEbUKFd3kQSruiKMBOpxZbcqyzSspLDl6ZU3m7YkY4Fc0JeZAZInYpOBJv/AVz6SUD2jQMcvPbCJshLtMAsFWYz/RAd8oQzl4gtZgUioi1OLQeKgCVyOKPjQ/7hxWSWKsnjRZLd7ZRCEPwh9bj5earIuTKyPchcWQadkE8pqxIL59lWxWFLLKp3DLM7fJN2TwkNnVX9sKpKwlwRsPhTeGtO36rQG2kMw5EOPoX1EQlQ/oggcvc83PJQhd+4TDSKB/kyK9Qla852Cymma3sVnXSUOKtya70oYbXWAOTQNFjVeb1S3qObhz+nwXfpbJWyimbkGINcib4tFklssT2lT6vTavasiEOJIf+kyVC9d6sl4jYckFA7muDzZSAEYrNxawFdpAv5gYmUYaRc74JiJk+ZkGXySbLTER2dErkpoaj5PfGLIkV89DmeLrda4t3tVuyYj8oTf41ZmlDYpFDbwQyjmdTEHVDnjZk3V85MFg1bm2zhpuQe7mz33h9bcVLKksQXlHFB751m97elC8dLIQqhw98sohrKLROU1iZwMP84uiDNJpdClUnJBceuIJPy0SZTFO4F6FCk/NCaonojjremXAPI2fRsWRcxN+xlt1usOsABEKhmcRs2qRQZWt3G43yq5Gf4SGYRVzURMJcTQCXIpquLMo5aM8MWPJwZMSqfh4SrOeMeonSFEWB3oaODsH/tij0o67GYPth8JJIHrQBEUzusxkuQ9loNZP3AmBKUIJiwOOBfJ0jNNINdd4Q+giB2VSUXEMfN7Bf0YtlgrHmh6z5zSZkgfMN4tQA2lYwz4hDkva5/IBBrkNWlPuYBccS1B8QwMM88oHW0zZSq7iEMgalw/qtfiU5ZsnUvBmm2oHOl2VeWe7tUNgbRhliuXx+X7keebAJHOh7MxQNEIHnoEgoQnyILhqrmfarVKSXGpEQT5yWD98ZsU9YRltfF0lA2JcJYO2VAkIhZEJFced/fQoUUenxRCuRgMtrwTlh1TSjJJmMdUaezJ2bBpbdKMGo9YYpSRGnpHGw6A1MuKE/o1/29EkRopwsUTG39fN5+BsYGKMAHiULZgUAm8Vhw2Ze5fnKybLFAeVhRFmnhZfqop4VazWcbeJEzUx4IHM0nF3/sbrY6iYZT1nNE1EB4YTL5mC7wSdW8aa98BywM1nHmEULld2bQzAc2BL1r7BN5nywUgJmSR2aW3XTwCJKtsFYnaiP83egTfsyHIly/XhPpqHVVdPwrDqyGKLptZX0dofSzpKSFvrvfmQSHutifa8H95/W7HFZKIVNN4aTiIPiKd1WhstAYW2RDc+bZSVo7xRomvhykQ9jBJHxyKrgwyjjVoy6ane5UQXJSvqgbTyAcFoGqNL0zQMCS4cnumw5A+ZRpFU8wSONDCMnRFBCVMszOhysAU7ILmBGHV3mCJt6BcH+EBtZagblKcGyZPyvThSCKxsAaz4U8THnQO3sDBSWIwnzYg0HuABcKn+G/N6R0ADsWAB5KPxawrHaUskYUFERslFyS89yGgQhzqN6h790Xg0nczn6W/woYYGvumHApp6n8BOyVOpoFDXK5zHy5mVD4Arvo0aqR92adfUSgFYKTOKoirh7+3fdiDM7JHCMjNpRqTxAA+Ds3NYDyu2orXvuHtqeCnCAtdEqxL4tTWNuwgJyHZd1gT4YOtMVjfII+Bp3H3S7YC+hc+WTB+N2dyr4Xnus/5B86AWP0s3gb7FHzKaomqtq/2W6fZNfKhxy6zmFpJt1ZJsZV4UgiN4BZWtpHl3yEY9ZonD8mK/hC0v9fbRTipr+ILTpilTSQ+NtyemtJ4WvWGd3gJYEgZqXa4AR6HJ5Cof4BWRhre5A3Wg79FP+QiOsmWzc5CmM3OOE40H9Jkm1GvYawaZ1fYt45YsfHCDvuUk0ywqqSSMwOKohqMefZjRuqGhLkEsy2z75kF7BZ8SfzdWHYlS72HuwKOVM6VhJhYlQVNGYDd4bfAeHWXuAfd3DvFObB/Lo5F3akaeCK1k7h2vWYSxvCndMp0XhTA+1IRXmkaQdrOqD8sXMCAuKzwtsbZm2Fz5hsYVP/rp6eDMwgod06RF9ZoOALUCXJ0mb1p2LFo49sxbi1a20L/iR7spZJY3hUJ+PmdtbppnxhwB60cgYT3IDDdVN5Zq/sDZB9/LkKcH5aw5zAy2RfgTdhkec/cweBdWzNVdPg68fXkoHH34Z22sxdroRbNgOgcFKTq3lJPuO04hEITqejVOHBGB+h+fZj2ZOoLMh08sWT/KkRCCa2TExTGOozjpjmfjk2k1m1Ft8OlOQjUeVaNlvZAl1pmDRLO1ScUXVFlZ/TznSBzpLjrX13CCYn1OA+5hHtHwt3DmmU0hL1VMEkEBMiTaxIdgfgy84E8LH3cOSdSaDfpGP/BGHhzHTYVM5aVlrcoWGsZAIaTYQONTzNhElOuIZLarZ5lM8F03xd9m0fjmflrY10+pbp3KBKyjWjya6KpEUj7Suxq64Ue7sBV5WnspRbh6oyKmoo039WhZLR1ksK3XFuXZOdBqVAGSjzTxnJJU0SYv3vClkmz/n2BIIX03u6eAs3Ow4MH3YAHa4HODv39cHA6e9WfWxsBaAItmyuaS/vBPLC2DAyAVEQYEb8Q1AV/yrpXwX7w8juoC7+xnG2WiRS3nli73+5V1w/gmZD1qH4DMDt+gLG9/bBd3GGQuICKZd7Z7EvcyrT5FXjMltMmHbdE2BArfzsanSt41mlLZdRyaBrpK/H/gAAAQAElEQVSDD9rwITf408DZOcqwfAxOmNXD8JSEvS89kpcH22KR6HWoDMJbLH3R2Z6FhuvY7LBPwJK5IS7IMyt1Tz4LQ/zqZBataaBtbd2qxn+R1XywjCfOsTHwCdunoMxdkLMmaWfkYxgy65E74szicxxDSJgiTMNMmKJFGBRmVrFqIqYpNNSwnUsNh4eKBTl1vnYOqek9XSqvAkJAfVr5iX8P5r1kjP685Irk3Btilkt3qg8LlWYrVBMr2vg7UakE0OnKEAffH00Tgm9zD5u1XqvNAvAEID2QJzxZ5chijHuK7soLJZzIaWYy8DTyHA2HlWQB0PE9ZYyPGDBvIXG4TVp7Yl6Mnz7P31a8F2HINvI0eckeE3vJTGKDgBT1OszPZQpBauDLDcWI88xRw0VqrvNUuui5jHR3n/PIMqWqXbU1j779EWOwt1BXz7CvYJLBdr022hBoOcmgdTTeVFbb7imMGUn7hhA8p3RUVByJhBt+jBc9UYv2gYGVXfgSWmCDucy2qqTnEfjb7aZqNO3Dg/Gd/PQ0zC9etiTpoXFpeGjEs+RHP2XlCUc1iJVnDjUBdJIHkNdNu5IHWMoauBEBpvULXnfyv3A1GYSZWxQEFYM/TBYDACt/6JunaTKmrhiAQZJ6tSbHpyYyciu/9md4eM6VznpnkSeqHWkeK46GBl6YIjLNLgumz5n8GBCSrGJpllaMe8Q+rO2CPDze4XUQx7Te4iErPlo9AgWurGXuDV+mr+wkMF4VLQ0VUKpqSazPED+0m65kWPTIgy/ga9aiqHLJ2jWCeHtnf8S6VD5o0C/P88QCTtRl0wxFpkUfGZEhmmHWcNUaYE3L0owTjCY+oNaUJrC7gRBD5XEtmKn+b4ZpmGSK/qqAwMEcRJp1vu7jCTLNh4QrSdrEepYtOuKVuXgjgS1UlQ+Qh8Vr58gUddcoHq34hjR6n/jSbvKi6Ya/qqKDhYx0nRW0gq8oCxtk6jF24LNEBrqgk4olBojLMgWP3MpndBWfjWYslq2WJPmqtSxsqmyVJ9rg050kZxqPxqfIWWZVZ9ld2q6NOVPYMuvcIMeaoUtbCugyeeNFqin0ncUj9Aadgw8Gyhajch0YB/SZ67tMyhHAOutC0rbsiXWZxxNQ6G3+DKP3g3cUmGrdEfZIMo0wVdGI4mUaYaqiEcXLNMJURQPPyhFygstkcZEkQnglSEKw6ZWzCjqZt/JI1pazxpXtCxjizBVxQSc1h8UyFVDsekyDJyBZUTNdorLmiuGSKk94p5XWyFqoRjXQ4Z0Wb1lGo8730p9jsCIUuLHdwYeKADgRIIum/s9u1urDsozbk5UP4rABGgybpolldPJvlihasJlSc15XoD+axbDeCFOVVxHFF40o/n7wThxecXiBA49D5djD4I7dEWuYLzVfpJa+almVl584iInK/RKTI5/mtVEr8E2eiam6aktmPheal0COkYiOFLf6j018yJjPc75oFovKByujyZUtzNDnLP2Ya5EEzlv2sIrw8WK+WIi/AC6dobK8TLQXR2rh7Q/YcuH/UvZ4Aci4sGudHjdvgysf3JGFVAcyTIJisfnQ4BQy8+WSqDqui+TS4wrEZ2tsVaI2EwDpxtsfYCCm3+Ln3fAqjiESuC2ZLyoVn6aSaRaVik9TyTSLSsXja3BNLdVxZc/JzUKE8tpRJH95an6O1OsRHX4DZSKddc6AU7iVI2X0jeuLo/nieEF+EGeLASN+SCAoOTpEIJakTTF3buJocfzGTRYG7l1dHMgmDQZM0U9ju6Wp8U3EdENSuXjjho7ncbxYUPdkJcUcCfVZFJURucC3bkllLYNSPl7EtePASmmzD42XPO8OcbAq4U/JyxRJoVrYeePG4vg4jxcLdtAlV8WSAUTkMetd8YVID4xXcaBRGMaj06BLqyNqS8cljxZx41hf/Zf2OMf6WFlrcfEEzaGsnKCuRkHWvEOAe/rqK/MbRzqasyEtlotcLgliXQkr6TRCYri42TOQvDmP33/VuSltwx4mPKoV44PZlK1DMZIIoqT2tuLd51f8V79x88ZRonZOfS7FSoETexaAlcYILIjAIonAzWP9PhFoVcTXjpJa+cu84Szc/iCZslcqmuKwfOFf/fqckJYDFIgtpw/JEsJvhE+F8oXUlv3DMH5ZsfCICAtD/O4HdwbDb5j4yYV1vNTN47x+pL/324umGxyVIx2i7ygkNocVlaQ/kZXkIFM8u7P+zj+6fu0ob7b6SC3yONP7B7srPidyuB3sHLlY6mihm3NdP8q/91uLMuDhLCHTwOIcHH7tAyLuAPuv6vRSc2g7kfy7//fR9WPdOE6nZ8li50NhIBF0rX3JBS0xcLwoB4716xWBUnyEaq+xOkzK0u9pcdIfDYLVDM+kkv7OPzm6drRgXUdzr3GZ87Q5XLNWhIkDYj5RWFjSGXnYlcyb43whdWTxEyVhG5674oNeosoysPeCc+lHBrdDcnM8P7oxjzeO4u//7vK3/kWH+yiEoseULG7ccRM+bcS/xiSmHa9hlvSP/tnNX/9/bl67ubx+nMdzsWNn8i7gGeiM8j9TTlEG1TlfHLHNXLvZ/e848Adtm2w6R0rIsCusWIl9oEUDSOWs1NJxfQD/49+b//o/ucnGfvOYu5vYnNi6pBM+UCuRAl8uuaMdcZVfu7mOgDjYQQOdcD79TJqb/hj0KhAp3/BB4zfTf/x7N3Hg2k3dOJofz4OtEXMljE0rQThkvrSAmA86NmEediXz5rh3DiQScVwRl58enl8S6qX6D/7pnV/73PJ//fIr/+OXf+u//+XP/OUvfuqTX/rECz//yRde/sTzL3/i4y+/8JzP5z/2+Rc+9vnnf8rnx3/ypY//xNXn/mOfH/vzL3I++9EXP/ZjL/7URz/97Ec//ZM/+umf+dRn/t//7gtf+5tfXPztX9z7u1++9Pe/fOX/+JU/8htfec8//Mof/U2ff+w3v/Ke3/zKt/zDr1z5P3/liX/wq/u//jeW/9uXv/E/ffm3/4dffvGvfPGTn/wS5ydeeBkfXvi4fXj+Yy9/4rmXcYBz8OEnrn78J+zAcz9+FQc4n/3oi8/+2Is/9R99+qf+XDnway9/7W/+4vxvf3l/dOBbfuMrf3R0oLnRHLj0D371wA780sqBT33qS5/8BOcvOQLPv4wPBMEReO7zzz/7+Ree/fzHf/Lzz/+kHbAPP37VPvyYI/DsR3/GEbADn/v/fs0RwIHZf/vpyQe+c7FMioPfqeexC1cZNUFNNdpqrfGb9D5wZbCJH/wXP9K/+ynqdEnZpajxV6+Ly4gLOkHHMxgd+Wo3Bw2w8vmCe1O+en3puYSB+kWK0+Nv+kPS+plz0oGNueh/UxVCFuevHy1fve6H0EweXwa9bzKRWR51w77yZg74Wceiq5/nrDow9MsBItAcsLZM9e9+cv+//LCSJ9/NTDX+PvIVroE7yLPVN11FE0osoF5/zVnx94pLwTMa0nJW2EPcLCEpNkDulNdu5ms3hvP1YhodQY2MZV69nq9dzzdu5s3j5XKJtsyEortZGKj7mz9kqktYkfAUJmU5cCw7cNPKMYTp10ee7u3nhgMqB6yoFKLYNpoJc5s/o+7TIqyMZXJoHYGbawcwihvQ8VxH4NUbFESLwLIiEDx/opAT7ShX8tRFa/0Pli/PSrKMJmik+UiZ7yiYxkHNj2PmS+LB8OUyX/lv/tbx7/wBjqd/jguhIb4DXRppjyY8nWycPGRxit2Sc5nm0eZZSWQ8y/r4UXBEiLN42lvOBkPTuSF8nlt6ZDfewgHbHR1Iyzfry0xHhBK5xdodupgGhdaU0YGlWLUVnnAgbosADgx27YaF0cATnVhC00l4X/mv/xZZsk88PMHJeXXu0tlNpXlt8PeD84WU6UO9CFWxwWOpdN0vnklM4vX/+f/66o/96j/705/56vte/IN/9zOvfN9nXvv+T9/8wavHP/SS3n+1++GXZh+8OvvAS7sfurr7oZf2Pnx198Mv7X/46t6HX9r7EfjP7Xz46vSDL00+eDV++HOL91+98YMvvfEDV1/53pf+8HuufvW9n/m99774T/8k52d/59958Xe+67O//Z23UvB/+ic/iwyS//x9n/nD7/7MN/69n339+38WPfMfuqr3v9R/4Or0Ay/tfLCsf6joh8t6oz9ydedDn5t96Gr/gZfiA1fn/8Hnbv7Q1dd/4KVXvu/qH3z3S7//vhdZ1///pz77O9/14u9+5x2s4w/4737Xi8ggSQT+BRH43s+89n2fvvGDV+d3iMDn9j7Mql+C7n3IlGhUBD5XEXipIvA5IvCN711H4J9/9Ffe+F9+gytH5DD5beTuNPJYOwfJpO5Om6KPkl8s+V6UNxe6flPXj+PV60ev3Th+5doR59dez69fk+kb+tpr+fU39Iev59feGPivv57fuCboK9f0L6/l6zf0+o3j68fzm8fHvCFzD+ZW5bjc3fPlwtfZfC6EedbhvenaETv2MT68cv34G2/c/Pq1I6zb4uu2vuKNvGbfsI4Pr7yer97Qa9e4u82vHx0fLeZ+h+S5askS2UKcluHaBdjwh95imesIHOn6PF67vhmBmyci8Lqj8bUxJs06dDMCN+4nAokHG/5QPveFeOdgTtsboKfFs5FZG/v5kl2UNy5KJG4cRWUorh91r9/oXr95/Nr149dvzl+9fvzqzeNXrx2/dmMOffWG+ddvzNvoGzdIyeL60ZwKOzrWYtktFmywIvN1v/Rlg60IwrDmCQtrqb/JsGPHPIPPEjfn3Y3j4GPltRvxxs3u9evx2k378FrzoeyufHjt2jE+vH59/sbR/NqN+Y35gm9ZfDiZz7He8e08Jd6ZddIunihU1P7ghu8g2c0XwVwigA/Xbsa1o6gIdKwRH4jA7T5wFTH6xs05Ebh2RBDmR4sgAvNlEIHMIAK4kKkI21LZjTg1vkN7rUSuKTopbJwKT31waeE6ceQ2OV+KAPFqTpJuzPPGXETqxjyu3dR1ioZzTtGI5IFzhV07EsyNI1ETN4+TiWRlkdRZoo244Cn6xQFHQLB0kgewD8t0ehZi7vHcX75xAJ3X/SHL9Xr92D40u/hz/Ujw148CH66bV6sJZ2URZGWRWizTypdCv7mTdjX6Q2sxacEetmRWzJeB9aOFdd5YiNXZ1s3Ah7Jlf5oPhYRHj8RTPNaPF4H/7EOLhWuSXdPKsRGnn7tWAxRHwqHelEW6+gphiWteHsUXkPvEE9V4v0wy6rCm5gsdL8mxKauFZ9lHC18TpnM+a8bxsQA5ieZ8Lij5YDp3iuSyTJEVFNsrpeng2x38RDKZIjF3ITKUaDteWOfxImx9bk8qZysfwkP4sAy8RR4fsL5Y1sPgEmNYzTe361EJSvXYh6wILBM980UcZ6DT1hcynXvVR/NwBI7NOzKI1dqRxwcqjLmuCQld6BQHGcEdKB5BB17Y1cDfq5+3y1McgVorS/kw3UQajzsMXRFnBwAAApBJREFUNn6T3iuefra1dV/EGez2y2V4RxkomdNJJGp0xJdaMmuJp8GScQVOBCClE/Su/jAr8WFpPcul8h7tLrRskhlLZqWantus39XuStLWPd16ljArzU3/QFWrjtuosL7MSHxgFSkNq35ru6Nky9r9yfsLqXxkmUuzLMiq3kaeqmeZGCBK98Kfum/3aHflm4N6qjG597U3H745ebklzv5C6pUbxg1vTNryRIArBJqPdUzazlFfTtivKiKZlPVJZIu3CDT6eMSHPYKdQ+wctWNwlbD6rFehBNni3H0e5zjwtxWKw89Zwc6R7KRrngEuki3+2MahoxxcAe1pC0p9QNlBoFv+8Y6Dv5D6PkId+ALRlo9tHNq+IA07h6q/pdsIbEaAnaM2jUz2jPa4Ad3yxGgbh06EIamPgAx8PZkOvP/yKzWZLf6YxYHicGVwlbBw3l1Vm4ZCA0/JrPh6OnvsccJBxB6L+FAc7XGDpKcoCqpBW34bE9fA8IWUehB3DfYG6kMSd5MVv8XFbiE9fnEYvpDKR1YM2D9cNWteW7xi8vjFYf2FlPIYYlDN+vZCqTAG3eKPWRw6P4BKUFJfu4V5aU23uORoPIZxYOdg1cPLSv091ry8T2xxwkA0Ht84sHP4C8ewc/AcmrnBj1fMFuf1RUSDWD1G8fHO4WqgJmq3iFYHA+/rhnsNO8pb42gggtBhbsVx4Ld6KgLvtPi0nSO5KKiAgfLORo6rSgak8Vv8MYtD2zlc0uwNlLcp72wVBfNVJVt8iECLxmMTH76QsvBU7f8j9R1h5DdHt3iLxuMSBxcH9w5KoZ3eLZQDEjxvNBgAfos/XnGo4sgcSmDcP7hAjGzxFoFGHRECU7FqSKOPLv6vAAAA///LXf/hAAAABklEQVQDANnhL9dPtVjwAAAAAElFTkSuQmCC"><meta name="apple-mobile-web-app-title" content="HashMax Solo"><meta name="apple-mobile-web-app-capable" content="yes"><meta name="theme-color" content="#07120d"><style>
:root{--bg:#03110c;--grid:rgba(53,255,176,.08);--line:rgba(53,255,176,.2);--ph:#35ffb0;--ph2:#27e0ff;--dim:#5e9281;--txt:#c6ffe9;--warn:#ffcf5c}
*{box-sizing:border-box}
body{margin:0;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;min-height:100vh;color:var(--txt);background:radial-gradient(1200px 600px at 82% -12%,rgba(39,224,255,.09),transparent 60%),radial-gradient(900px 520px at 8% 112%,rgba(53,255,176,.09),transparent 60%),var(--bg);background-attachment:fixed}
.app{display:flex;min-height:100vh}
.side{width:212px;flex:none;border-right:1px solid var(--line);padding:22px 14px;display:flex;flex-direction:column;gap:5px;position:sticky;top:0;height:100vh;background:linear-gradient(180deg,rgba(53,255,176,.04),transparent)}
.brand{display:flex;align-items:center;gap:12px;margin-bottom:18px;padding:0 4px}
.bname{font-size:15px;letter-spacing:.11em;color:var(--ph);text-transform:uppercase;text-shadow:0 0 14px rgba(53,255,176,.4);line-height:1.15}
.bsub{color:var(--dim);font-size:9px;letter-spacing:.18em;text-transform:uppercase;margin-top:3px}
.nav{display:flex;flex-direction:column;gap:3px}
.navitem{appearance:none;background:none;border:1px solid transparent;border-radius:9px;color:var(--dim);font:inherit;font-size:13px;letter-spacing:.05em;text-align:left;padding:10px 13px;cursor:pointer;transition:.15s;text-transform:uppercase}
.navitem:hover{color:var(--txt);background:rgba(53,255,176,.05)}
.navitem.active{color:var(--ph);border-color:var(--line);background:linear-gradient(180deg,rgba(53,255,176,.12),rgba(53,255,176,.03));box-shadow:inset 0 0 20px rgba(53,255,176,.06)}
.radar{position:relative;width:42px;height:42px;border-radius:50%;flex:none;border:1px solid var(--line);overflow:hidden;background:radial-gradient(circle,rgba(53,255,176,.08),transparent 72%)}
.radar::before,.radar::after{content:"";position:absolute;border-radius:50%;border:1px solid var(--grid)}
.radar::before{inset:7px}.radar::after{inset:15px}
.sweep{position:absolute;inset:0;border-radius:50%;background:conic-gradient(from 0deg,rgba(53,255,176,.6),rgba(53,255,176,0) 38%);animation:spin 3.4s linear infinite}
.cross{position:absolute;background:var(--grid)}.cross.h{left:0;right:0;top:50%;height:1px}.cross.v{top:0;bottom:0;left:50%;width:1px}
@keyframes spin{to{transform:rotate(360deg)}}
.sidefoot{margin-top:auto;padding:6px 4px}
.main{flex:1;min-width:0;max-width:1000px;padding:28px 30px 70px}
.section{display:none}.section.on{display:block}
.secttitle{font-size:18px;letter-spacing:.14em;color:var(--ph);text-transform:uppercase;text-shadow:0 0 14px rgba(53,255,176,.4);margin:0}
.stats2{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin:18px 0}
.stats3{display:grid;grid-template-columns:repeat(3,1fr);gap:14px;margin:18px 0}
.tile{border:1px solid var(--line);border-radius:12px;padding:16px 18px;background:linear-gradient(180deg,rgba(53,255,176,.04),transparent)}
.tile.hot{border-color:rgba(53,255,176,.5);box-shadow:0 0 22px rgba(53,255,176,.12),inset 0 0 30px rgba(53,255,176,.05)}
.panel{border:1px solid var(--line);border-radius:12px;background:linear-gradient(180deg,rgba(53,255,176,.035),transparent);box-shadow:inset 0 0 50px rgba(53,255,176,.04);padding:2px 18px;margin:18px 0}
.row{display:flex;justify-content:space-between;align-items:center;padding:11px 0;border-bottom:1px solid var(--grid)}
.row:last-child{border-bottom:none}
.k{color:var(--dim);letter-spacing:.07em;font-size:13px}
.v{color:#eafff6;font-weight:600;font-variant-numeric:tabular-nums}
.pill{border:1px solid;border-radius:999px;padding:3px 12px;font-size:12px;letter-spacing:.12em;text-transform:uppercase;white-space:nowrap}
.ok{color:var(--ph);border-color:var(--ph);box-shadow:0 0 12px rgba(53,255,176,.3)}
.wait{color:var(--warn);border-color:var(--warn)}
h2{color:var(--ph2);font-size:12px;letter-spacing:.2em;text-transform:uppercase;margin:0 0 8px;opacity:.85}
.tbl{width:100%;overflow-x:auto}
table{width:100%;border-collapse:collapse;font-size:13px;min-width:660px}
th{text-align:right;color:var(--dim);font-weight:500;letter-spacing:.05em;padding:8px;border-bottom:1px solid var(--line);font-size:11px;text-transform:uppercase}
th:first-child,th:nth-child(2){text-align:left}
th{cursor:pointer;user-select:none;transition:color .15s}th:hover{color:var(--ph2)}th.sorted{color:var(--ph)}th .ar{font-size:9px;margin-left:4px}
td{padding:10px 8px;border-bottom:1px solid var(--grid);text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}
td:first-child,td:nth-child(2){text-align:left}
td.worker{color:#eafff6}td.addr{color:var(--dim);font-size:12px}
tr.off{opacity:.45}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:9px;vertical-align:middle}
.live{background:var(--ph);box-shadow:0 0 9px var(--ph);animation:pulse 1.7s ease-in-out infinite}
.dead{background:#374a43}
@keyframes pulse{50%{opacity:.35}}
.tag{border:1px solid var(--grid);color:var(--dim);border-radius:4px;padding:0 5px;font-size:10px}
.hint{color:var(--dim);font-size:12px;margin-top:16px;line-height:1.7}.hint b{color:var(--ph)}
.empty{text-align:center;color:var(--dim);padding:20px}
.hero{display:flex;flex-direction:column;gap:12px}
.herotop{display:flex;justify-content:space-between;align-items:flex-end}
.big{font-size:30px;color:#eafff6;font-weight:700;letter-spacing:.02em;text-shadow:0 0 18px rgba(53,255,176,.35)}
.big2{font-size:40px;color:var(--ph);text-shadow:0 0 24px rgba(53,255,176,.55)}
.biglbl{color:var(--dim);font-size:11px;letter-spacing:.14em;text-transform:uppercase;margin-top:3px}
.tilesub{color:var(--ph2);font-size:11px;letter-spacing:.06em;margin-top:7px}
.g24lbl{color:var(--ph2);font-size:11px;letter-spacing:.24em}
.graph{width:100%;height:120px;display:block;cursor:crosshair;filter:drop-shadow(0 0 6px rgba(53,255,176,.22))}
#hovtip{position:fixed;left:0;top:0;pointer-events:none;z-index:60;background:var(--panel);border:1px solid var(--line);border-radius:7px;padding:3px 9px;font:12px ui-monospace,Menlo,Consolas,monospace;color:var(--txt);white-space:nowrap;box-shadow:0 6px 16px rgba(0,0,0,.45);opacity:0;transition:opacity .07s}
#hovtip.on{opacity:1}
.hvline{stroke:var(--dim);stroke-width:1;opacity:0}
.hvdot{opacity:0}
.gbase{stroke:var(--grid);stroke-width:1}
.btn{display:inline-block;margin-top:10px;background:linear-gradient(180deg,rgba(53,255,176,.2),rgba(53,255,176,.06));border:1px solid var(--ph);color:var(--ph);border-radius:10px;padding:9px 16px;font:inherit;font-size:13px;letter-spacing:.06em;text-transform:uppercase;text-decoration:none;text-shadow:0 0 8px rgba(53,255,176,.4)}
.btn:hover{background:linear-gradient(180deg,rgba(53,255,176,.32),rgba(53,255,176,.1))}
.calc{display:grid;grid-template-columns:1fr 1fr;gap:12px 16px;margin-bottom:6px}
@media(max-width:560px){.calc{grid-template-columns:1fr}}
.calc label{display:flex;flex-direction:column;gap:6px;font-size:11px;letter-spacing:.1em;text-transform:uppercase;color:var(--dim)}
.inrow{display:flex;gap:6px}
.calc input,.calc select{background:rgba(0,0,0,.35);border:1px solid var(--line);color:var(--txt);border-radius:8px;padding:9px 10px;font:inherit;font-size:15px;font-variant-numeric:tabular-nums;width:100%;min-width:0}
.calc input:focus,.calc select:focus{outline:none;border-color:var(--ph);box-shadow:0 0 10px rgba(53,255,176,.25)}
.calc select{flex:0 0 auto;width:auto}
.verdict{margin:16px 0 4px;padding:13px 15px;border:1px solid var(--line);border-radius:10px;background:linear-gradient(180deg,rgba(53,255,176,.07),transparent);font-size:15px;line-height:1.55;color:#eafff6}
.verdict b{color:var(--ph);font-variant-numeric:tabular-nums}
.globe{position:relative;width:100%;height:380px;margin:14px 0 6px}
.globe canvas{display:block;outline:none}
.gloading{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;color:var(--dim);font-size:12px;letter-spacing:.14em;text-transform:uppercase;pointer-events:none}
.legend{display:flex;gap:18px;flex-wrap:wrap;font-size:11px;color:var(--dim);letter-spacing:.08em;padding:2px 2px 10px}
.legend span{display:inline-flex;align-items:center;gap:7px}
.legend i{width:9px;height:9px;border-radius:50%;display:inline-block}
#chain{display:flex;align-items:center;overflow-x:auto;padding:18px 2px 14px}
#chain::-webkit-scrollbar{height:6px}#chain::-webkit-scrollbar-thumb{background:var(--line);border-radius:3px}
.blk{flex:none;width:78px;text-align:center;border:1px solid var(--line);border-radius:10px;padding:10px 6px;background:linear-gradient(180deg,rgba(53,255,176,.08),transparent);box-shadow:inset 0 0 20px rgba(53,255,176,.05)}
.blk.tip{border-color:var(--ph);box-shadow:0 0 14px rgba(53,255,176,.35);animation:pulse 1.7s ease-in-out infinite}
.bh{color:#eafff6;font-weight:600;font-size:13px;font-variant-numeric:tabular-nums}
.bt{color:var(--dim);font-size:10px;margin-top:3px}
.ba{color:var(--ph2);font-size:10px;margin-top:4px}
.clink{flex:none;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:5px;width:64px}
.clink .cline{width:100%;height:2px;border-radius:2px}
.clink .clbl{font-size:10px;letter-spacing:.03em;white-space:nowrap}
.clink.fast .cline{background:var(--ph)}.clink.fast .clbl{color:var(--ph)}
.clink.norm .cline{background:#2aa17e}.clink.norm .clbl{color:var(--dim)}
.clink.slow .cline{background:var(--warn)}.clink.slow .clbl{color:var(--warn)}
.clink.vslow .cline{background:#ff6b6b}.clink.vslow .clbl{color:#ff6b6b}
@media(max-width:760px){.app{flex-direction:column}.side{width:auto;height:auto;position:static;border-right:none;border-bottom:1px solid var(--line);flex-direction:row;flex-wrap:wrap;align-items:center;gap:8px;padding:12px 14px}.brand{margin:0 10px 0 0}.nav{flex-direction:row;flex-wrap:wrap}.navitem{padding:7px 11px}.sidefoot{margin:0 0 0 auto;padding:0}.main{padding:20px 16px 60px}.stats2,.stats3{grid-template-columns:1fr}}
</style></head><body>
<div class=app>
<aside class=side>
<div class=brand><div class=radar><div class=cross h></div><div class=cross v></div><div class=sweep></div></div>
<div><div class=bname>HashMax Solo</div><div class=bsub>solo bitcoin cash</div></div></div>
<nav class=nav>
<button class=navitem data-sec=overview>Overview</button>
<button class=navitem data-sec=miners>Miners</button>
<button class=navitem data-sec=node>Node</button>
<button class=navitem data-sec=rent>Rent to mine</button>
<button class=navitem data-sec=network>Network</button>
</nav>
<div class=sidefoot><span id=status class="pill wait">booting</span></div>
</aside>
<main class=main>
<section class="section on" id=sec-overview>
<div class=secttitle>Overview</div>
<div class=stats2>
<div class=tile><div class=big><span class=j-poolhr>&mdash;</span></div><div class=biglbl>Pool hashrate &middot; 10m</div></div>
<div class="tile hot"><div class="big big2"><span class=j-best>&mdash;</span></div><div class=biglbl>Best share difficulty</div><div class=tilesub id=bestsub>&mdash;</div></div>
</div>
<div class="panel hero">
<div class=herotop><div class=biglbl>Pool hashrate trend</div><div class=g24lbl>24H</div></div>
<svg class=graph id=graph viewBox="0 0 640 120" preserveAspectRatio=none>
<defs><linearGradient id=gfill x1=0 y1=0 x2=0 y2=1><stop offset=0 stop-color="#35ffb0" stop-opacity=.35></stop><stop offset=1 stop-color="#35ffb0" stop-opacity=0></stop></linearGradient></defs>
<line class=gbase x1=0 y1=119 x2=640 y2=119></line>
<path id=garea fill="url(#gfill)"></path><path id=gline fill=none stroke="#35ffb0" stroke-width=1.6 stroke-linejoin=round></path>
</svg></div>
<div class=panel>
<div class=row><span class=k>Node</span><span class="v j-node">&mdash;</span></div>
<div class=row><span class=k>Current job height</span><span class=v id=job>&mdash;</span></div>
<div class=row><span class=k>Miners online</span><span class="v j-miners">&mdash;</span></div>
<div class=row><span class=k>Network difficulty</span><span class=v id=netdiff>&mdash;</span></div>
<div class=row><span class=k>Network hashrate</span><span class=v id=nethr>&mdash;</span></div>
<div class=row><span class=k>Blocks found</span><span class=v id=blocks>&mdash;</span></div>
<div class=row><span class=k>Fee</span><span class=v id=fee>&mdash;</span></div>
</div>
</section>
<section class=section id=sec-miners>
<div class=secttitle>Miners</div>
<div class=stats3>
<div class=tile><div class=big><span class=j-miners>&mdash;</span></div><div class=biglbl>Miners online</div></div>
<div class=tile><div class=big><span class=j-poolhr>&mdash;</span></div><div class=biglbl>Pool hashrate</div></div>
<div class="tile hot"><div class="big big2"><span class=j-best>&mdash;</span></div><div class=biglbl>Best share difficulty</div></div>
</div>
<div class=panel style="padding:6px 16px 14px">
<div class=tbl><table><thead><tr><th data-sort=label>Worker</th><th data-sort=addr>Address</th><th data-sort=h5>5m</th><th data-sort=h10>10m</th><th data-sort=h1h>1h</th><th data-sort=h24>24h</th><th data-sort=accepted>Acc</th><th data-sort=rejected>Rej</th><th data-sort=bestDiff>Best</th></tr></thead>
<tbody id=rows><tr><td class=empty colspan=9>scanning for miners&hellip;</td></tr></tbody></table></div>
</div>
<p class=hint id=hint>&mdash;</p>
</section>
<section class=section id=sec-node>
<div class=secttitle>Node</div>
<div class=panel>
<div class=herotop><div><div class=big id=peern>&mdash;</div><div class=biglbl>Live connections</div></div>
<div style="text-align:right"><div class=big id=peerio style="color:var(--ph2)">&mdash;</div><div class=biglbl>Out / in</div></div></div>
<div class=globe id=globe><div class=gloading id=gloading>mapping the network&hellip;</div></div>
<div class=legend><span><i style="background:var(--ph2);box-shadow:0 0 8px var(--ph2)"></i>this node</span><span><i style="background:var(--ph)"></i>outbound peer</span><span><i style="background:var(--warn)"></i>inbound peer</span></div>
<div class=row style="border-top:1px solid var(--grid)"><span class=k>Node</span><span class="v j-node">&mdash;</span></div>
<div class=row><span class=k>Node version</span><span class=v id=peerver>&mdash;</span></div>
<div class=row><span class=k>Peers mapped</span><span class=v id=peerloc>&mdash;</span></div>
</div>
<h2 style="margin-top:22px">Block chain</h2>
<div class=panel>
<div class=row style="border-bottom:1px solid var(--grid)"><span class=k>Latest blocks &middot; time between</span><span class=v id=chainavg style="color:var(--dim);font-weight:400">&mdash;</span></div>
<div id=chain><div class=empty style="padding:14px">waiting for blocks&hellip;</div></div>
<p class=hint style="margin:2px 2px 12px">Each gap is how long that block took to find. Target is ~10 min &mdash; <b style="color:var(--ph)">green</b> faster, <span style="color:var(--warn)">amber</span>/<span style="color:#ff6b6b">red</span> slower.</p>
</div>
<h2 style="margin-top:22px">Leaderboard reporting</h2>
<div class=panel>
<div class=row><span class=k>Status</span><span id=repstat class="pill wait">&mdash;</span></div>
<p class=hint id=repmsg style="margin:4px 0 10px">&mdash;</p>
<div id=repsecretbox style="display:none">
<label style="display:block;margin:4px 0 2px;color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.08em">Report secret &mdash; set this on rayyork.com</label>
<div class=inrow><input id=repsecret type=text readonly spellcheck=false style="font-size:12px"><button class=btn id=repcopy type=button style="margin:0 0 0 8px;padding:8px 12px;white-space:nowrap">Copy</button></div>
<p class=hint style="margin:6px 0 0;font-size:11px">Paste this into your rayyork.com project on Vercel &rarr; Settings &rarr; Environment Variables &rarr; <b>HM_REPORT_SECRET</b>, then redeploy. Your miners appear on the leaderboard once it matches.</p>
</div>
</div>
</section>
<section class=section id=sec-rent>
<div class=secttitle>Rent to mine</div>
<div class=panel>
<div class=row><span class=k>MiningRigRentals</span><span id=mrrstat class="pill wait">not connected</span></div>
<div id=mrrconn>
<p class=hint style="margin:4px 0 12px">Connect your MiningRigRentals account to rent hashrate and point it at this node in one click. Your API key stays on this device &mdash; it is never sent anywhere but MiningRigRentals.</p>
<div class=calc>
<label>API key<div class=inrow><input id=mrrkey type=text autocomplete=off spellcheck=false></div></label>
<label>API secret<div class=inrow><input id=mrrsecret type=password autocomplete=off></div></label>
<label style="grid-column:1/-1">Public stratum endpoint &mdash; where rented rigs connect<div class=inrow><input id=mrrstratum type=text autocomplete=off spellcheck=false placeholder="your-public-ip-or-domain:3334"></div></label>
</div>
<button class=btn id=mrrconnect type=button>Connect MiningRigRentals</button>
<p class=hint id=mrrconnmsg style="margin-top:10px"></p>
</div>
<div id=mrracct style="display:none">
<div class=row><span class=k>Account</span><span class=v id=mrruser>&mdash;</span></div>
<div class=row><span class=k>BTC balance</span><span class=v id=mrrbal>&mdash;</span></div>
<div class=row><span class=k>Rigs connect to</span><span class=v id=mrrep>&mdash;</span></div>
<label style="display:block;margin:10px 0 2px;color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.08em">BCH payout address</label>
<input id=mrraddr type=text autocomplete=off spellcheck=false placeholder="bitcoincash:q&#8230; (blank = node default)" value="">
<label style="display:block;margin:10px 0 2px;color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.08em">Worker name <span style="text-transform:none;letter-spacing:0;color:var(--dim)">&mdash; optional label</span></label>
<div class=inrow><input id=mrrworker type=text autocomplete=off spellcheck=false placeholder="e.g. RayYork_MRR" value=""><button class=btn id=mrrworkersave type=button style="margin:0;padding:8px 12px;white-space:nowrap">Save</button></div>
<p class=hint id=mrrworkermsg style="margin:4px 0 12px;font-size:11px">A found block pays straight to the <b>BCH address</b> &mdash; leave it blank to use your node&#8217;s default address. The <b>worker name</b> is just a label so you can tell rentals apart on your dashboard. Rented rigs connect as <b>address.worker</b>.</p>
<button class=btn id=mrrdisc type=button style="border-color:var(--warn);color:var(--warn);text-shadow:none">Disconnect</button>
</div>
</div>
<div class=panel>
<div class=row><span class=k>Right now</span><span id=rentverdict class="pill wait">&mdash;</span></div>
<p class=hint style="margin:4px 0 10px">Pick how sure you want to be and how long you will run it &mdash; or set a budget and we work out the hashrate it buys. We size the rental to the live BCH difficulty and send you straight to MiningRigRentals to rent it.</p>
<div style="display:flex;gap:8px;margin:0 0 12px">
<button type=button id=modeOdds class=btn style="flex:1;padding:8px;margin:0">By odds</button>
<button type=button id=modeBudget class=btn style="flex:1;padding:8px;margin:0;opacity:.5">By budget</button>
</div>
<div class=calc>
<label id=lblProb>Chance of a block<div class=inrow><select id=cProb><option value="0.5">50% &mdash; coin flip</option><option value="0.6321">63%</option><option value="0.9" selected>90% &mdash; high</option><option value="0.95">95%</option><option value="0.99">99% &mdash; near&#8209;certain</option></select></div></label>
<label id=lblBudget style="display:none">Budget<div class=inrow><input id=cBudget type=number min=0 step=any placeholder="0.00"><select id=cBudgetU><option value="btc" selected>BTC</option><option value="usd">USD</option></select></div></label>
<label>Run it for<div class=inrow><input id=cDur type=number min=0 step=any value=3><select id=cDurU><option value="60">minutes</option><option value="3600" selected>hours</option><option value="86400">days</option></select></div><span class=hint style="font-size:11px">MiningRigRentals minimum is 3 hours.</span></label>
<label>Network difficulty<div class=inrow><input id=cDiff type=number min=0 step=any></div></label>
<label style="grid-column:1/-1">Rig region <span style="color:var(--dim);font-weight:400;font-size:11px;text-transform:none;letter-spacing:0">&mdash; tick one or more to rent only near you, or leave all blank for anywhere</span><div id=cRegion style="display:flex;flex-wrap:wrap;gap:7px 16px;margin-top:8px;min-height:18px"><span class=hint style="margin:0">Connect to load regions&hellip;</span></div></label>
</div>
<div class=hint id=balhint style="margin:-4px 0 10px"></div>
<div class=verdict id=cVerdict>&mdash;</div>
<div class=row><span class=k>Hashrate to rent</span><span class=v id=oHr>&mdash;</span></div>
<div class=row><span class=k>Est. rental cost</span><span class=v id=oCost>&mdash;</span></div>
<div class=row><span class=k>A block pays</span><span class=v id=oPrize>&mdash;</span></div>
<div class=row><span class=k>Net expected value</span><span class=v id=oEv>&mdash;</span></div>
<div class=row><span class=k>Discounted hashrate on MRR now</span><span class=v id=oAvail>&mdash;</span></div>
<button class=btn id=rentbtn type=button>Rent hashrate &rarr;</button>
<p class=hint id=oNote style="margin-top:12px">&mdash;</p>
</div>
<div class=panel id=onerent style="display:none">
<div class=row><span class=k>One&#8209;click rent</span><span class=v style="color:var(--dim);font-weight:400">sized from your target above</span></div>
<p class=hint style="margin:4px 0 12px">Rents enough hashrate to match the target you set above and points it straight at this node. Review the plan, then confirm.</p>
<button class=btn id=planbtn type=button>Get rental plan</button>
<div id=planout style="display:none;margin-top:4px">
<div class=row><span class=k>Rigs</span><span class=v id=plrigs>&mdash;</span></div>
<div class=row><span class=k>Total hashrate</span><span class=v id=plth>&mdash;</span></div>
<div class=row><span class=k>Duration</span><span class=v id=plhours>&mdash;</span></div>
<div class=row><span class=k>Total cost</span><span class=v id=plcost>&mdash;</span></div>
<div class=row><span class=k>Chance of a block</span><span class=v id=plprob style="color:var(--ph)">&mdash;</span></div>
<div class=row><span class=k>Worth it?</span><span class=v id=plev>&mdash;</span></div>
<p class=hint id=planmsg style="margin:10px 0"></p>
<button class=btn id=confirmbtn type=button style="border-color:var(--warn);color:var(--warn);text-shadow:none">Confirm &amp; rent &mdash; spends your BTC</button>
</div>
<div id=rentresult style="display:none;margin-top:4px"></div>
</div>
<div class=panel id=rentalspanel style="display:none">
<div class=row><span class=k>Your rented miners</span><span class=v id=rentalssum style="color:var(--dim);font-weight:400">&mdash;</span></div>
<p class=hint style="margin:4px 0 10px">Live status of the hashrate you have rented and pointed at this node &mdash; whether it is actually hashing.</p>
<div id=rentalsrows><p class=hint style="margin:0">No active rentals.</p></div>
</div>
</section>
<section class=section id=sec-network>
<div class=secttitle>Network</div>
<div class=panel>
<div class=row><span class=k>Rent window</span><span id=rentwin class="pill wait" style="font-size:14px;padding:5px 16px">&mdash;</span></div>
<p class=hint id=rentwinmsg style="margin:4px 2px 12px">&mdash;</p>
<button class=btn id=alertbtn type=button>&#128276;&nbsp; Alert me when the window opens</button>
<p class=hint id=alertmsg style="margin-top:8px"></p>
</div>
<div class=panel>
<div class=herotop><div><div class=big id=mblk style="color:var(--warn)">&mdash;</div><div class=biglbl>Block time &middot; recent</div></div><div style="text-align:right"><div class=biglbl>target 10:00</div><div class=v id=mwin style="color:var(--dim);font-weight:400">last 100 blocks</div></div></div>
<svg class=graph id=btgraph viewBox="0 0 640 120" preserveAspectRatio=none>
<defs><linearGradient id=btfill x1=0 y1=0 x2=0 y2=1><stop offset=0 stop-color="#ffcf5c" stop-opacity=.18></stop><stop offset=1 stop-color="#ffcf5c" stop-opacity=0></stop></linearGradient></defs>
<line class=gbase x1=0 y1=119 x2=640 y2=119></line>
<line id=btref x1=0 y1=-1 x2=640 y2=-1 stroke="#ffcf5c" stroke-width=1 stroke-dasharray="5 5" opacity=.65></line>
<path id=btarea fill="url(#btfill)"></path><path id=btline fill=none stroke="#35ffb0" stroke-width=1.7 stroke-linejoin=round></path>
</svg>
<p class=hint style="margin:2px 2px 10px">Dashed line is the 10&#8209;min target. Below it (<b style="color:var(--ph)">green</b>) blocks are fast &mdash; a good time to rent. Above it (<span style="color:#ff6b6b">red</span>) they are slow &mdash; hold.</p>
</div>
<div class=panel>
<div class=herotop><div><div class=big id=mdiff>&mdash;</div><div class=biglbl>Difficulty</div></div></div>
<svg class=graph id=dgraph viewBox="0 0 640 120" preserveAspectRatio=none>
<defs><linearGradient id=dfill x1=0 y1=0 x2=0 y2=1><stop offset=0 stop-color="#35ffb0" stop-opacity=.3></stop><stop offset=1 stop-color="#35ffb0" stop-opacity=0></stop></linearGradient></defs>
<line class=gbase x1=0 y1=119 x2=640 y2=119></line>
<path id=darea fill="url(#dfill)"></path><path id=dline fill=none stroke="#35ffb0" stroke-width=1.6 stroke-linejoin=round></path>
</svg></div>
<div class=panel>
<div class=herotop><div><div class=big id=mhr style="color:var(--ph2)">&mdash;</div><div class=biglbl>Network hashrate</div></div></div>
<svg class=graph id=hgraph viewBox="0 0 640 120" preserveAspectRatio=none>
<defs><linearGradient id=hfill x1=0 y1=0 x2=0 y2=1><stop offset=0 stop-color="#27e0ff" stop-opacity=.3></stop><stop offset=1 stop-color="#27e0ff" stop-opacity=0></stop></linearGradient></defs>
<line class=gbase x1=0 y1=119 x2=640 y2=119></line>
<path id=harea fill="url(#hfill)"></path><path id=hline fill=none stroke="#27e0ff" stroke-width=1.6 stroke-linejoin=round></path>
</svg></div>
<h2 style="margin-top:22px">Recent blocks</h2>
<div class=tbl><table><thead><tr><th>Height</th><th>Pool</th><th>Txs</th><th>Reward</th><th>Age</th></tr></thead>
<tbody id=blkrows><tr><td class=empty colspan=5>loading network blocks&hellip;</td></tr></tbody></table></div>
</section>
</main>
</div>
<script defer src="https://cdn.jsdelivr.net/npm/globe.gl@2.46.2/dist/globe.gl.min.js"></script>
<script defer src="https://cdn.jsdelivr.net/npm/topojson-client@3.1.0/dist/topojson-client.min.js"></script>
<script>
(function(){
function fh(h){if(!h||!isFinite(h))return '—';var u=['H/s','kH/s','MH/s','GH/s','TH/s','PH/s','EH/s'],i=0;while(h>=1000&&i<u.length-1){h/=1000;i++}return h.toFixed(2)+' '+u[i]}
function fd(d){if(!d||!isFinite(d))return '—';var u=['','k','M','G','T','P','E'],i=0;while(d>=1000&&i<u.length-1){d/=1000;i++}return d.toFixed(2)+u[i]}
function esc(s){return String(s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function sa(a){var b=String(a).replace(/^bitcoincash:/,'');return b.length>20?b.slice(0,10)+'…'+b.slice(-6):b}
function t(id,v){var e=document.getElementById(id);if(e)e.textContent=v}
function ta(cls,v){var e=document.querySelectorAll(cls);for(var i=0;i<e.length;i++)e[i].textContent=v}
function g(id){return document.getElementById(id)}
function fdur(s){if(!isFinite(s)||s<=0)return '—';if(s<90)return s.toFixed(0)+' sec';var m=s/60;if(m<90)return m.toFixed(1)+' min';var h=m/60;if(h<48)return h.toFixed(1)+' hours';var dd=h/24;if(dd<60)return dd.toFixed(1)+' days';return (dd/365).toFixed(1)+' years'}
var GLOBE=null,GLOBE_READY=false;
function initGlobe(){
if(GLOBE||typeof Globe==='undefined')return;
var el=document.getElementById('globe');if(!el||!el.clientWidth)return;
try{
GLOBE=Globe()(el).width(el.clientWidth).height(el.clientHeight).backgroundColor('rgba(0,0,0,0)')
.showGlobe(true).showAtmosphere(true).atmosphereColor('#35ffb0').atmosphereAltitude(.17)
.pointLat('lat').pointLng('lon').pointColor('color').pointAltitude('alt').pointRadius('r').pointsMerge(false)
.arcColor('color').arcStroke(.45).arcAltitudeAutoScale(.4).arcDashLength(.45).arcDashGap(.25).arcDashInitialGap(function(){return Math.random()}).arcDashAnimateTime(2600)
.ringColor(function(){return function(q){return 'rgba(39,224,255,'+(1-q)+')'}}).ringMaxRadius(5).ringPropagationSpeed(3.2).ringRepeatPeriod(1200);
var mat=GLOBE.globeMaterial();if(mat){if(mat.color)mat.color.set('#07140f');if(mat.emissive)mat.emissive.set('#06281e');mat.emissiveIntensity=.5;mat.shininess=4;mat.transparent=true;mat.opacity=.95}
var c=GLOBE.controls();c.autoRotate=true;c.autoRotateSpeed=.75;c.enableZoom=false;
GLOBE.pointOfView({lat:22,lng:-20,altitude:2.5});
GLOBE_READY=true;
if(typeof topojson!=='undefined'){fetch('https://cdn.jsdelivr.net/npm/world-atlas@2.0.2/countries-110m.json',{cache:'force-cache'}).then(function(r){return r.json()}).then(function(l){var f=topojson.feature(l,l.objects.countries);GLOBE.hexPolygonsData(f.features).hexPolygonResolution(3).hexPolygonMargin(.3).hexPolygonUseDots(true).hexPolygonColor(function(){return 'rgba(53,255,176,.75)'}).hexPolygonAltitude(.01)}).catch(function(){})}
window.addEventListener('resize',function(){if(GLOBE){var e=document.getElementById('globe');if(e&&e.clientWidth)GLOBE.width(e.clientWidth).height(e.clientHeight)}});
}catch(e){GLOBE=null}
}
function updateGlobe(pi){
if(!GLOBE_READY)initGlobe();
if(!GLOBE||!pi)return;
var home=pi.home,pts=[],arcs=[];
(pi.peers||[]).forEach(function(p){
if(p.lat==null||p.lon==null)return;
pts.push({lat:p.lat,lon:p.lon,color:p.inbound?'#ffcf5c':'#35ffb0',alt:.008,r:.26});
if(home)arcs.push({startLat:home.lat,startLng:home.lon,endLat:p.lat,endLng:p.lon,color:[p.inbound?'rgba(255,207,92,0)':'rgba(53,255,176,0)',p.inbound?'rgba(255,207,92,.8)':'rgba(39,224,255,.85)']});
});
if(home)pts.push({lat:home.lat,lon:home.lon,color:'#27e0ff',alt:.02,r:.5});
GLOBE.pointsData(pts).arcsData(arcs);
if(home)GLOBE.ringsData([{lat:home.lat,lng:home.lon}]);
}
function fgap(s){s=Math.max(0,Math.round(s));if(s<60)return s+'s';var m=Math.floor(s/60),r=s%60;if(m<60)return m+'m'+(r?(' '+(r<10?'0':'')+r+'s'):'');var h=Math.floor(m/60);m=m%60;return h+'h'+(m?(' '+m+'m'):'')}
function ivClass(s){if(s<300)return 'fast';if(s<900)return 'norm';if(s<1800)return 'slow';return 'vslow'}
function renderChain(cb){
var el=document.getElementById('chain');if(!el)return;
if(!cb||!cb.length){el.innerHTML='<div class=empty style="padding:14px">waiting for blocks…</div>';return}
var a=cb.slice().sort(function(x,y){return x.height-y.height}),h='';
for(var i=0;i<a.length;i++){var b=a[i];
if(i>0){var iv=b.time-a[i-1].time;if(iv<0)iv=0;h+='<div class="clink '+ivClass(iv)+'"><span class=clbl>'+fgap(iv)+'</span><span class=cline></span></div>'}
h+='<div class="blk'+(i===a.length-1?' tip':'')+'"><div class=bh>#'+b.height+'</div><div class=bt>'+(b.ntx||0)+' tx</div><div class=ba>'+age(b.time)+'</div></div>'}
el.innerHTML=h;el.scrollLeft=el.scrollWidth;
if(a.length>1)t('chainavg','avg '+fgap((a[a.length-1].time-a[0].time)/(a.length-1))+' / block')}
function showSec(name){var s=document.querySelectorAll('.section');for(var i=0;i<s.length;i++)s[i].classList.toggle('on',s[i].id==='sec-'+name);var n=document.querySelectorAll('.navitem');for(var j=0;j<n.length;j++)n[j].classList.toggle('active',n[j].getAttribute('data-sec')===name);if(name==='node'){initGlobe();if(LAST&&LAST.peers)updateGlobe(LAST.peers);setTimeout(function(){if(GLOBE){var e=document.getElementById('globe');if(e&&e.clientWidth)GLOBE.width(e.clientWidth).height(e.clientHeight)}},60)}try{history.replaceState(null,'','#'+name)}catch(e){}}
function setupNav(){var n=document.querySelectorAll('.navitem');for(var i=0;i<n.length;i++){(function(b){b.addEventListener('click',function(){showSec(b.getAttribute('data-sec'))})})(n[i])}var hsh=(location.hash||'').replace('#','');var ok=['overview','miners','node','rent','network'];showSec(ok.indexOf(hsh)>=0?hsh:'overview')}
function mrrStatus(){fetch('mrr/status',{cache:'no-store'}).then(function(r){return r.json()}).then(function(s){var st=g('mrrstat');if(!st)return;
if(s.connected){MRRCONN=true;MRRPERM=s.permissions||null;st.textContent=s.authError?'auth error':'connected';st.className='pill '+(s.authError?'wait':'ok');g('mrrconn').style.display='none';g('mrracct').style.display='';g('onerent').style.display='';
if(REC_PENDING&&g('planbtn')){REC_PENDING=false;setTimeout(getPlan,400)}
t('mrruser',s.username||(s.authError?s.authError:'—'));
var bal=null;MRRBAL=null;if(s.balance){var bb=s.balance.BTC||s.balance.btc;if(bb!=null){var cv=(bb&&typeof bb==='object')?(bb.confirmed!=null?bb.confirmed:bb.balance):bb;if(cv!=null){bal=cv+' BTC';var nv=Number(cv);if(isFinite(nv))MRRBAL=nv}}}
var permBad=MRRPERM&&MRRPERM.rent==='no';
t('mrrbal',bal!=null?bal:(permBad?'— key needs permissions':'—'));updateBalHint();maybeFillBudget();
t('mrrep',s.stratum||'not set — add it to rent');
if(s.worker)mrrSetWorker(s.worker);
if(g('cRegion')&&g('cRegion').querySelectorAll('input').length===0)loadRegions();
loadRentals();
}else{MRRCONN=false;MRRPERM=null;st.textContent='not connected';st.className='pill wait';g('mrrconn').style.display='';g('mrracct').style.display='none';g('onerent').style.display='none';if(g('rentalspanel'))g('rentalspanel').style.display='none'}
}).catch(function(){})}
function mrrConnect(){var k=g('mrrkey').value.trim(),s=g('mrrsecret').value.trim(),ep=g('mrrstratum').value.trim();if(!k||!s){g('mrrconnmsg').textContent='Enter your API key and secret.';return}
var btn=g('mrrconnect');btn.disabled=true;g('mrrconnmsg').textContent='Connecting…';
fetch('mrr/connect',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({key:k,secret:s,stratum:ep,worker:mrrFullWorker()})}).then(function(r){return r.json()}).then(function(res){btn.disabled=false;
if(res.connected){g('mrrkey').value='';g('mrrsecret').value='';g('mrrconnmsg').textContent='';mrrStatus()}else g('mrrconnmsg').textContent='Could not connect: '+(res.error||'unknown');
}).catch(function(){btn.disabled=false;g('mrrconnmsg').textContent='Connection failed.'})}
function mrrDisconnect(){fetch('mrr/disconnect',{method:'POST'}).then(function(){mrrStatus()}).catch(function(){})}
var PLAN=null,REC_PENDING=false;
function applyEmailParams(){try{var q=new URLSearchParams(location.search);if(q.get('go')!=='rent')return;
var pp=q.get('p'),dur=q.get('dur');
if(pp&&g('cProb')){var o=g('cProb').options;for(var i=0;i<o.length;i++){if(o[i].value===pp){g('cProb').value=pp;break}}}
if(dur&&g('cDur')&&g('cDurU')){var ds=parseFloat(dur);if(ds>0){if(ds>=86400&&ds%86400===0){g('cDurU').value='86400';g('cDur').value=String(ds/86400)}else if(ds>=3600){g('cDurU').value='3600';g('cDur').value=String(ds/3600)}else{g('cDurU').value='60';g('cDur').value=String(Math.round(ds/60))}}}
CDIRTY.diff=false;showSec('rent');if(typeof calc==='function')calc();
if(q.get('rec')==='1')REC_PENDING=true;
}catch(e){}}
function getPlan(){g('planout').style.display='';g('rentresult').style.display='none';
if(!SIZED||!(SIZED.ph>0)||!(SIZED.hours>0)){g('planmsg').textContent='Set a target (odds or budget) and duration above first.';PLAN=null;return}
var ph=SIZED.ph,hours=SIZED.hours;
g('planmsg').textContent='Finding rigs…';
var regs=[];try{[].slice.call(document.querySelectorAll('#cRegion input:checked')).forEach(function(c){regs.push(c.value)})}catch(e){}
fetch('mrr/quote',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({ph:ph,hours:hours,regions:regs})}).then(function(r){return r.json()}).then(function(q){
if(q.error){g('planmsg').textContent='Quote failed: '+q.error;PLAN=null;return}
PLAN={rigIds:q.rigs.map(function(r){return r.id}),hours:q.hours};
t('plrigs',q.rigs.length+' rig'+(q.rigs.length===1?'':'s'));t('plth',fh(q.gotTh*1e12));t('plhours',fdur(q.hours*3600));t('plcost',Number(q.totalBtc).toFixed(6)+' BTC');
(function(){var pp=g('plprob'),pe=g('plev');if(!pp||!pe)return;
if(!q.rigs||!q.rigs.length||!(q.gotTh>0)||!(DIFF>0)){pp.textContent='\u2014';pe.textContent='\u2014';pe.style.color='';return}
// chance of >=1 block: P = 1 - e^(-E), E = hashes_tried / hashes_per_block = H*t / (D * 2^32)
var E=(q.gotTh*1e12*q.hours*3600)/(DIFF*4294967296),P=1-Math.exp(-E);
pp.textContent='~'+(P>=0.995?'99+':Math.round(P*100))+'%'+(E>=1.3?'  ('+E.toFixed(1)+' blocks expected)':'');
var costUsd=BTCUSD>0?Number(q.totalBtc)*BTCUSD:null,blockUsd=BCHUSD>0?REWARDBCH*BCHUSD:0;
if(blockUsd>0&&costUsd!=null){var ev=E*blockUsd-costUsd,pos=ev>=0;
pe.innerHTML=(pos?'+':'\u2212')+'$'+Math.abs(Math.round(ev)).toLocaleString()+' <span style="font-size:11px;color:var(--dim);font-weight:400">expected '+(pos?'profit':'loss')+' vs '+(blockUsd?'$'+Math.round(blockUsd).toLocaleString()+' block':'reward')+'</span>';
pe.style.color=pos?'var(--ph)':'#ff6b6b';}
else{pe.textContent='\u2014';pe.style.color='';}
})();
if(!q.rigs||!q.rigs.length){g('planmsg').innerHTML=q.minHours?'No rigs rent for under <b>'+q.minHours+'h</b> \u2014 that is MiningRigRentals\u2019 minimum. Raise \u201cRun it for\u201d to '+q.minHours+'h or more.':'No rigs available to match right now \u2014 try a longer duration or a bigger budget.';}
else g('planmsg').innerHTML=q.enough?'Covers your target. <b>Confirm</b> below places the rental and charges your MRR BTC balance.':'Only '+fh(q.gotTh*1e12)+' available right now \u2014 a partial fill for a smaller shot. Confirm to rent it, or raise the duration or budget.';
}).catch(function(){g('planmsg').textContent='Quote failed.';PLAN=null})}
function doRent(){if(!PLAN||!PLAN.rigIds.length)return;var b=g('confirmbtn');b.disabled=true;b.textContent='Placing…';
fetch('mrr/rent',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({rigIds:PLAN.rigIds,hours:PLAN.hours,worker:mrrFullWorker()})}).then(function(r){return r.json()}).then(function(res){b.disabled=false;b.textContent='Confirm & rent — spends your BTC';var rr=g('rentresult');rr.style.display='';
if(res.error){rr.innerHTML='<p class=hint style="color:var(--warn)">Rent failed: '+esc(res.error)+'</p>';return}
rr.innerHTML='<p class=hint style="color:var(--ph)">Placed '+res.placed+' rental'+(res.placed===1?'':'s')+'. The rented hashrate will connect to this node; any block it finds pays you minus the 0.5% fee.</p>';mrrStatus();
}).catch(function(){b.disabled=false;b.textContent='Confirm & rent — spends your BTC';var rr=g('rentresult');rr.style.display='';rr.innerHTML='<p class=hint style="color:var(--warn)">Rent request failed.</p>'})}
function rentNow(){var oneRent=g('onerent');var connected=oneRent&&oneRent.style.display!=='none';
if(connected){if(!SIZED||!(SIZED.ph>0)){t('oNote','Set a target (odds or budget) and a duration first.');return}getPlan();if(oneRent.scrollIntoView)oneRent.scrollIntoView({behavior:'smooth',block:'start'});}
else{t('oNote','Connect your MiningRigRentals account at the top of this section to rent in one click — your API key stays on this box.');var cn=g('mrrconnect');if(cn&&cn.scrollIntoView)cn.scrollIntoView({behavior:'smooth',block:'center'});}}
var REGION_LABELS={'us-east':'US \u2014 East','us-central':'US \u2014 Central','us-west':'US \u2014 West','us-tx':'US \u2014 Texas','us-south':'US \u2014 South','us-se':'US \u2014 Southeast','us-ne':'US \u2014 Northeast','us-nw':'US \u2014 Northwest','ca':'Canada','eu':'Europe','eu-de':'Germany','eu-ru':'Russia','eu-fi':'Finland','eu-pl':'Poland','eu-gb':'United Kingdom','eu-fr':'France','eu-nl':'Netherlands','eu-no':'Norway','eu-se':'Sweden','eu-ua':'Ukraine','ap-sg':'Singapore','ap-jp':'Japan','ap-kr':'South Korea','ap-in':'India','ap':'Asia Pacific','jp':'Japan','hk':'Hong Kong','eu-uk':'United Kingdom','sa-br':'Brazil','sa':'South America','oc-au':'Australia','af':'Africa','af-za':'South Africa'};
function regLabel(c){return REGION_LABELS[c]||String(c).toUpperCase()}
function loadRegions(){fetch('mrr/regions',{cache:'no-store'}).then(function(r){return r.json()}).then(function(d){var box=g('cRegion');if(!box||!d.regions)return;var sel={};[].slice.call(box.querySelectorAll('input:checked')).forEach(function(c){sel[c.value]=1});if(!d.regions.length){box.innerHTML='<span class=hint style="margin:0">No rigs available right now.</span>';return}box.innerHTML=d.regions.map(function(r){return '<label style="display:inline-flex;align-items:center;gap:5px;font-size:12px;text-transform:none;letter-spacing:0;color:var(--txt);cursor:pointer;font-weight:400"><input type=checkbox value="'+esc(r.code)+'"'+(sel[r.code]?' checked':'')+' style="accent-color:var(--ph);width:14px;height:14px;margin:0"> '+esc(regLabel(r.code))+' ('+r.count+')</label>'}).join('')}).catch(function(){})}
// Rented rigs connect under one stratum username. We build it from two fields: the BCH payout
// address and an optional worker label, joined as "address.worker" (stratum reads the part before
// the first dot as the payout address, the rest as the label). Either may be blank.
function mrrFullWorker(){var a=((g('mrraddr')||{}).value||'').trim(),w=((g('mrrworker')||{}).value||'').trim();return w?(a?a+'.'+w:w):a}
// Split a stored username back into the two boxes (unless the user is editing one). A value with a
// dot splits there; a dotless value goes in the address box if it looks like an address (has a
// colon, or a long address-like token), otherwise it is treated as a plain label.
function mrrSetWorker(full){var a=g('mrraddr'),w=g('mrrworker');if(!a||!w)return;if(document.activeElement===a||document.activeElement===w)return;full=String(full||'').trim();var i=full.indexOf('.');if(i>=0){a.value=full.slice(0,i);w.value=full.slice(i+1);return}if(full.indexOf(':')>=0||/^[a-z0-9]{26,}$/i.test(full)){a.value=full;w.value=''}else{a.value='';w.value=full}}
function mrrWorkerSave(){var b=g('mrrworkersave');if(b){b.disabled=true;b.textContent='Saving…'}fetch('mrr/worker',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({worker:mrrFullWorker()})}).then(function(r){return r.json()}).then(function(){if(b){b.disabled=false;b.textContent='Saved'}setTimeout(function(){if(b)b.textContent='Save'},1500)}).catch(function(){if(b){b.disabled=false;b.textContent='Save'}})}
function fmtLeft(u){if(!u)return '\u2014';var s=u-Date.now()/1000;if(s<=0)return 'ending';var h=Math.floor(s/3600),m=Math.floor((s%3600)/60);return h>0?h+'h '+m+'m':m+'m'}
function loadRentals(){fetch('mrr/rentals',{cache:'no-store'}).then(function(r){return r.json()}).then(function(d){var box=g('rentalsrows'),pan=g('rentalspanel');if(!box)return;var list=d.rentals||[];if(!list.length){box.innerHTML='<p class=hint style="margin:0">No active rentals.</p>';t('rentalssum','none active');if(pan)pan.style.display=MRRCONN?'':'none';return}if(pan)pan.style.display='';var tot=0;list.forEach(function(r){tot+=r.avgTh||0});t('rentalssum',list.length+' rental'+(list.length===1?'':'s')+' \u00b7 '+fh(tot*1e12)+' now');box.innerHTML=list.map(function(r){var pct=Math.round(r.percent||0),live=pct>=50,col=live?'var(--ph)':(pct>=15?'var(--warn)':'#ff6b6b');return '<div style="padding:8px 0;border-top:1px solid var(--line)"><div class=row style="border:0;padding:0"><span class=k><span class="dot '+(live?'live':'dead')+'"></span>'+esc(r.name)+'</span><span class=v style="color:'+col+'">'+pct+'% of hired</span></div><div class=row style="border:0;padding:2px 0 0"><span class=k style="font-size:11px;color:var(--dim)">'+fh((r.avgTh||0)*1e12)+' now \u00b7 '+esc(r.status||'active')+'</span><span class=v style="font-size:11px;color:var(--dim)">ends in '+fmtLeft(r.endUnix)+'</span></div></div>'}).join('')}).catch(function(){})}
function setupMrr(){var a=g('mrrconnect');if(a)a.addEventListener('click',mrrConnect);var b=g('mrrdisc');if(b)b.addEventListener('click',mrrDisconnect);var c=g('planbtn');if(c)c.addEventListener('click',getPlan);var d=g('confirmbtn');if(d)d.addEventListener('click',doRent);var rb=g('rentbtn');if(rb)rb.addEventListener('click',rentNow);var ws=g('mrrworkersave');if(ws)ws.addEventListener('click',mrrWorkerSave);mrrStatus();setInterval(mrrStatus,30000)}
var CDIRTY={diff:false};
var BCHUSD=0,RENTPRICE=0,AVAILPH=null,BTCUSD=0,MRRBAL=null,RENTMODE='odds',SIZED=null,MRRCONN=false,MRRPERM=null,BUDGET_TOUCHED=false,DIFF=0,REWARDBCH=3.125;
function updateBalHint(){var e=g('balhint');if(!e)return;if(RENTMODE!=='budget'){e.textContent='';return}
if(MRRBAL!=null){var usd=BTCUSD>0?' (~$'+Math.round(MRRBAL*BTCUSD).toLocaleString()+')':'';e.innerHTML='You have about <b>'+MRRBAL+' BTC</b>'+usd+' to work with — filled in below.';}
else if(MRRCONN){e.innerHTML='Connected, but this API key can’t read your balance or place rentals. On MiningRigRentals, edit this API key and turn on the <b>Rentals</b> and account permissions, then Disconnect and reconnect here.';}
else e.textContent='Connect your MiningRigRentals account above to see how much BTC you have to work with.';}
function maybeFillBudget(){if(RENTMODE!=='budget'||BUDGET_TOUCHED)return;if(MRRBAL!=null&&MRRBAL>0){var cur=parseFloat(g('cBudget').value)||0;if(cur<=0){g('cBudgetU').value='btc';g('cBudget').value=String(MRRBAL);calc();}}}
function setMode(m){RENTMODE=m;var ob=g('modeOdds'),bb=g('modeBudget');if(ob)ob.style.opacity=m==='odds'?'1':'.5';if(bb)bb.style.opacity=m==='budget'?'1':'.5';
var lp=g('lblProb'),lb=g('lblBudget');if(lp)lp.style.display=m==='budget'?'none':'';if(lb)lb.style.display=m==='budget'?'':'none';
maybeFillBudget();updateBalHint();calc();}
function calc(){
var t2=(parseFloat(g('cDur').value)||0)*parseFloat(g('cDurU').value);
var D=parseFloat(g('cDiff').value)||0;
var ids=['oHr','oCost','oPrize','oEv','oAvail'];
var p,Hneed,ph,cost;
if(RENTMODE==='budget'){
var bRaw=parseFloat(g('cBudget').value)||0,usd=g('cBudgetU').value==='usd',priceReady=RENTPRICE>0&&(usd||BTCUSD>0);
if(t2<=0||D<=0||bRaw<=0||!priceReady){g('cVerdict').textContent=priceReady?'Set a budget and a duration to size the rental.':'Waiting for the live rent price…';ids.forEach(function(i){t(i,'—')});t('oNote','—');SIZED=null;updateBalHint();return}
var bUsd=usd?bRaw:bRaw*BTCUSD;ph=bUsd/((t2/86400)*RENTPRICE);Hneed=ph*1e15;p=1-Math.exp(-Hneed*t2/(D*4294967296));cost=bUsd;
}else{
p=parseFloat(g('cProb').value)||0.9;
if(t2<=0||D<=0||!(p>0&&p<1)){g('cVerdict').textContent='Set a target chance and a duration to size the rental.';ids.forEach(function(i){t(i,'—')});t('oNote','—');SIZED=null;return}
Hneed=-Math.log(1-p)*D*4294967296/t2;ph=Hneed/1e15;cost=RENTPRICE>0?ph*(t2/86400)*RENTPRICE:null;
}
t('oHr',fh(Hneed));
t('oCost',cost!=null?'$'+Math.round(cost).toLocaleString():'—');
t('oPrize','3.125 BCH'+(BCHUSD?' · $'+Math.round(3.125*BCHUSD).toLocaleString():''));
var lam=-Math.log(1-Math.min(p,0.999999));var ev=(BCHUSD&&cost!=null)?(lam*3.125*BCHUSD-cost):null;
t('oEv',ev!=null?(ev>=0?'+$'+Math.round(ev).toLocaleString():'−$'+Math.round(-ev).toLocaleString()):'—');
t('oAvail',AVAILPH!=null?fh(AVAILPH*1e15):'—');
if(RENTMODE==='budget'){var bR=parseFloat(g('cBudget').value)||0,uu=(g('cBudgetU').value==='usd')?'$'+bR.toLocaleString():bR+' BTC';g('cVerdict').innerHTML='With <b>'+uu+'</b> over <b>'+fdur(t2)+'</b> you can rent about <b>'+fh(Hneed)+'</b> &mdash; a <b>'+Math.round(p*100)+'%</b> shot at a block.';}
else g('cVerdict').innerHTML='For a <b>'+Math.round(p*100)+'%</b> shot at a block within <b>'+fdur(t2)+'</b>, rent about <b>'+fh(Hneed)+'</b>.';
var btn=g('rentbtn');if(btn)btn.textContent='Rent ~'+fh(Hneed)+' now →';
SIZED={ph:ph,hours:t2/3600,prob:p};updateBalHint();
var note='';
if(AVAILPH!=null){if(ph>AVAILPH)note='That is more than the ~'+fh(AVAILPH*1e15)+' listed under break-even right now — the button rents what is available for a smaller shot; or stretch the window, or wait for more supply or a lower difficulty.';else note='Enough discounted hashrate is available right now to cover this — the button finds the rigs and points them at this node automatically; you pay any block minus the 0.5% fee.';}
else note='The button sizes and places the rental here and points the rented hashrate at this node automatically — you pay any block it finds minus the 0.5% fee.';
if(t2>0&&t2<10800){note='MiningRigRentals\u2019 minimum rental is 3 hours — set at least 3h or the plan finds no rigs. '+note;}
t('oNote',note);
}
function setupCalc(){['cProb','cDur','cDurU','cDiff','cBudget','cBudgetU'].forEach(function(id){var e=g(id);if(!e)return;e.addEventListener('input',function(){if(id==='cDiff')CDIRTY.diff=true;if(id==='cBudget')BUDGET_TOUCHED=true;calc()});e.addEventListener('change',calc)});var mo=g('modeOdds');if(mo)mo.addEventListener('click',function(){setMode('odds')});var mb=g('modeBudget');if(mb)mb.addEventListener('click',function(){setMode('budget')})}
var HOVER={};
var HVCOLORS={graph:'#35ffb0',btgraph:'#35ffb0',dgraph:'#35ffb0',hgraph:'#27e0ff'};
function setupHover(){var NS='http://www.w3.org/2000/svg';var tip=document.getElementById('hovtip');if(!tip){tip=document.createElement('div');tip.id='hovtip';document.body.appendChild(tip)}
['graph','btgraph','dgraph','hgraph'].forEach(function(id){var svg=document.getElementById(id);if(!svg)return;
var ln=document.createElementNS(NS,'line');ln.setAttribute('class','hvline');ln.setAttribute('y1','0');ln.setAttribute('y2','120');ln.setAttribute('x1','-9');ln.setAttribute('x2','-9');svg.appendChild(ln);
var dot=document.createElementNS(NS,'circle');dot.setAttribute('class','hvdot');dot.setAttribute('r','3');dot.setAttribute('cx','-9');dot.setAttribute('cy','-9');dot.setAttribute('fill',HVCOLORS[id]||'#35ffb0');svg.appendChild(dot);
svg.addEventListener('mousemove',function(e){var Hd=HOVER[id];if(!Hd||!Hd.pts||!Hd.pts.length){tip.classList.remove('on');ln.style.opacity='0';dot.style.opacity='0';return}
var rect=svg.getBoundingClientRect();if(!rect.width)return;var vx=(e.clientX-rect.left)/rect.width*640;
var best=0,bd=1e9;for(var i=0;i<Hd.pts.length;i++){var dd=Math.abs(Hd.pts[i][0]-vx);if(dd<bd){bd=dd;best=i}}
var pt=Hd.pts[best];ln.setAttribute('x1',pt[0]);ln.setAttribute('x2',pt[0]);ln.style.opacity='.5';dot.setAttribute('cx',pt[0]);dot.setAttribute('cy',pt[1]);dot.style.opacity='1';
tip.textContent=Hd.fmt(Hd.vals[best]);var tx=e.clientX+13,ty=e.clientY-12;if(tx+tip.offsetWidth>window.innerWidth-6)tx=e.clientX-tip.offsetWidth-13;tip.style.left=tx+'px';tip.style.top=ty+'px';tip.classList.add('on')});
svg.addEventListener('mouseleave',function(){tip.classList.remove('on');ln.style.opacity='0';dot.style.opacity='0'})})}
function drawPath(areaId,lineId,s,fit,hv){var area=document.getElementById(areaId),line=document.getElementById(lineId);if(!area||!line)return;if(!s||s.length<2){area.setAttribute('d','');line.setAttribute('d','');if(hv)HOVER[hv.svg]=null;return}var W=640,H=120,p=5,min=Infinity,max=-Infinity,i;for(i=0;i<s.length;i++){if(s[i]<min)min=s[i];if(s[i]>max)max=s[i]}if(!fit)min=0;var rng=max-min;if(rng<=0){min=0;rng=max||1}var n=s.length,step=(W-p*2)/(n-1),pts=[];for(i=0;i<n;i++)pts.push([p+i*step,H-p-((s[i]-min)/rng)*(H-p*2)]);var d='M'+pts.map(function(q){return q[0].toFixed(1)+' '+q[1].toFixed(1)}).join(' L');line.setAttribute('d',d);area.setAttribute('d',d+' L'+(W-p).toFixed(1)+' '+(H-p)+' L'+p+' '+(H-p)+' Z');if(hv)HOVER[hv.svg]={pts:pts,vals:s,fmt:hv.fmt}}
function drawGraph(s){drawPath('garea','gline',s,false,{svg:'graph',fmt:fh})}
function blockTimes(blocks){if(!blocks||blocks.length<2)return [];var a=blocks.slice().sort(function(x,y){return x.height-y.height}),out=[];for(var i=1;i<a.length;i++){var d=a[i].time-a[i-1].time;out.push(d<0?0:d)}return out}
function drawBlockTime(s){var line=g('btline'),area=g('btarea'),ref=g('btref');if(!line||!area)return;
if(!s||s.length<2){line.setAttribute('d','');area.setAttribute('d','');if(ref){ref.setAttribute('y1',-1);ref.setAttribute('y2',-1)}HOVER['btgraph']=null;return}
var W=640,H=120,p=5,min=Infinity,max=-Infinity,i;for(i=0;i<s.length;i++){if(s[i]<min)min=s[i];if(s[i]>max)max=s[i]}
if(600<min)min=600;if(600>max)max=600;var rng=max-min||1;
var n=s.length,step=(W-p*2)/(n-1),pts=[];for(i=0;i<n;i++)pts.push([p+i*step,H-p-((s[i]-min)/rng)*(H-p*2)]);
var d='M'+pts.map(function(q){return q[0].toFixed(1)+' '+q[1].toFixed(1)}).join(' L');line.setAttribute('d',d);area.setAttribute('d',d+' L'+(W-p).toFixed(1)+' '+(H-p)+' L'+p+' '+(H-p)+' Z');
HOVER['btgraph']={pts:pts,vals:s,fmt:fdur};
var ry=H-p-((600-min)/rng)*(H-p*2);if(ref){ref.setAttribute('y1',ry.toFixed(1));ref.setAttribute('y2',ry.toFixed(1))}
var rec=s.slice(-6),ra=rec.reduce(function(a,b){return a+b},0)/rec.length;line.setAttribute('stroke',ra<600?'#35ffb0':'#ff6b6b')}
var WINSTATE={open:null,lastNotify:0,on:false};
function fireAlert(sec){try{if('Notification'in window&&Notification.permission==='granted'){var n=new Notification('BCH rent window open',{body:'Blocks are under 10 min ('+fdur(sec)+'). Rent a burst of hashrate now and point it at your node.',tag:'hm-rentwin'});n.onclick=function(){try{window.focus()}catch(e){}showSec('rent');try{n.close()}catch(e){}}}}catch(e){}}
function updateAlertBtn(){var b=g('alertbtn');if(!b)return;b.textContent=(WINSTATE.on?'Alerts on — notify me when a window opens':'Alert me when the window opens');b.style.borderColor=WINSTATE.on?'var(--ph)':'';var am=g('alertmsg');if(am){if(WINSTATE.on&&'Notification'in window&&Notification.permission==='denied')am.textContent='Notifications are blocked for this page in your browser — allow them to get alerts.';else if(WINSTATE.on)am.textContent='Keep this dashboard open (a pinned or background tab is fine) and you will get a desktop alert the moment blocks drop under 10 min.';else am.textContent=''}}
function toggleAlert(){WINSTATE.on=!WINSTATE.on;try{localStorage.setItem('hmAlert',WINSTATE.on?'1':'0')}catch(e){}
if(WINSTATE.on&&'Notification'in window&&Notification.permission==='default'){Notification.requestPermission().then(function(){updateAlertBtn()})}updateAlertBtn()}
function setupAlert(){try{WINSTATE.on=localStorage.getItem('hmAlert')==='1'}catch(e){}var b=g('alertbtn');if(b)b.addEventListener('click',toggleAlert);updateAlertBtn()}
function setRentWindow(sec){var win=sec>0&&sec<600,rw=g('rentwin');
if(rw){rw.textContent=win?'RENT WINDOW':'HOLD';rw.className='pill '+(win?'ok':'wait')}
t('rentwinmsg',win?'Blocks are landing in under 10 min — difficulty is favorable right now. Good window to rent hashrate and point it at this node.':'Blocks are taking over 10 min — difficulty is high for the hashrate online. Hold off until block times drop back under 10 min.');
var rv=g('rentverdict');if(rv){rv.textContent=win?'RENT NOW':'HOLD';rv.className='pill '+(win?'ok':'wait')}
if(WINSTATE.on&&WINSTATE.open===false&&win){var wt=Date.now();if(wt-WINSTATE.lastNotify>1200000){fireAlert(sec);WINSTATE.lastNotify=wt}}WINSTATE.open=win;}
function age(ts){var s=Date.now()/1000-ts;if(s<0)s=0;if(s<90)return Math.round(s)+'s ago';var m=s/60;if(m<90)return Math.round(m)+'m ago';var h=m/60;if(h<36)return Math.round(h)+'h ago';return Math.round(h/24)+'d ago'}
function render(d){
var st=document.getElementById('status');st.textContent=d.status;st.className='pill '+(d.status==='mining-ready'?'ok':'wait');
ta('.j-node',d.chain+' · height '+d.height+(d.synced?'':' (syncing…)'));
t('job',d.jobHeight==null?'—':d.jobHeight);
ta('.j-miners',d.miners);ta('.j-best',fd(d.bestDiff));t('blocks',d.blocks);t('fee',d.feePct+'%');
var bs='no shares yet';if(d.bestDiff>0&&d.difficulty>0){var bp=d.bestDiff/d.difficulty*100;bs=(bp<0.01?bp.toFixed(4):bp.toFixed(2))+'% of a block'}t('bestsub',bs);
ta('.j-poolhr',fh(d.poolHashrate));t('netdiff',fd(d.difficulty));t('nethr',fh(d.netHashrate));drawGraph(d.series);
document.getElementById('hint').innerHTML='Point miners at <b>stratum+tcp://'+esc(location.hostname)+':'+d.stratumPort+'</b> — set the worker username to a BCH address to be paid there (minus the '+d.feePct+'% fee); anything else pays the node default address.';
var pi=d.peers;
if(pi&&pi.ok){t('peern',pi.total);t('peerio',pi.outbound+' / '+pi.inbound);t('peerver',pi.subversion?esc(String(pi.subversion).split('/').join('')):'—');t('peerloc',pi.located+' of '+pi.total+' mapped');
var gl=document.getElementById('gloading');if(gl)gl.style.display=(pi.located>0?'none':'flex');
updateGlobe(pi);}
if(d.chainBlocks)renderChain(d.chainBlocks);
var rs=d.rentSignal,rv=document.getElementById('rentverdict');
if(rs&&rs.ok){var green=rs.verdict==='rent';rv.textContent=green?'RENT NOW':(rs.verdict==='skip'?'HOLD':'MARGINAL');rv.className='pill '+(green?'ok':'wait');
RENTPRICE=Number(rs.cost_usd_per_ph_day)||Number(rs.cheapest_usd_per_ph_day)||0;
if(rs.bch_usd)BCHUSD=Number(rs.bch_usd);
if(rs.btc_usd)BTCUSD=Number(rs.btc_usd);
if(rs.difficulty)DIFF=Number(rs.difficulty);
if(rs.reward_bch)REWARDBCH=Number(rs.reward_bch);
if(rs.rigs&&rs.rigs.length){var av=0;for(var ri=0;ri<rs.rigs.length;ri++){av+=Number(rs.rigs[ri].advertised_ths)||0}AVAILPH=av/1000}else AVAILPH=green?0:null;
if(rs.difficulty&&!CDIRTY.diff)g('cDiff').value=Math.round(rs.difficulty);
}else if(rv){rv.textContent='—';rv.className='pill wait'}
var m=d.mining;
if(m&&m.ok){t('mdiff',fd(m.difficulty));t('mhr',fh(m.hashrate));t('mwin','last '+(m.window||(m.diff_series||[]).length)+' blocks');
drawPath('darea','dline',m.diff_series,true,{svg:'dgraph',fmt:fd});drawPath('harea','hline',m.hashrate_series,true,{svg:'hgraph',fmt:fh});
var bt=blockTimes(m.blocks);drawBlockTime(bt);
var rec=bt.length?bt.slice(-6):[];var ra=rec.length?rec.reduce(function(a,b){return a+b},0)/rec.length:(m.avg_block_sec||0);
t('mblk',fdur(ra));setRentWindow(ra);
var br=document.getElementById('blkrows');
if(m.blocks&&m.blocks.length){br.innerHTML=m.blocks.slice(0,12).map(function(b){
return '<tr><td class=worker>'+b.height+'</td><td>'+esc(b.pool)+'</td><td>'+b.txs+'</td><td>'+Number(b.reward_bch).toFixed(3)+' BCH</td><td>'+age(b.time)+'</td></tr>'}).join('')}}
var pd=(rs&&rs.ok&&rs.difficulty)||(m&&m.ok&&m.difficulty)||d.difficulty;if(pd&&!CDIRTY.diff)g('cDiff').value=Math.round(pd);if(pd)DIFF=Number(pd);if(!BCHUSD){var pu=(m&&m.ok&&m.bch_usd)||0;if(pu)BCHUSD=pu}calc();
renderReport(d.reporting);
LAST=d;renderRows()}
function renderReport(rep){if(!rep)return;var ok=rep.on&&rep.lastStatus===200;var rs=g('repstat');
if(rs){rs.textContent=ok?'LIVE':(rep.on?(rep.lastStatus===401?'SECRET MISMATCH':(rep.lastStatus?'ERROR '+rep.lastStatus:'STARTING…')):'OFF');rs.className='pill '+(ok?'ok':'wait')}
var rm=g('repmsg');
if(rm){if(ok)rm.textContent='Reporting to the leaderboard — your miners show on rayyork.com/leaderboard.';else if(rep.lastStatus===401)rm.innerHTML='rayyork.com rejected the report (401) — the secret below does not match <b>HM_REPORT_SECRET</b> there yet. Set it to the value below and redeploy.';else if(rep.on)rm.textContent='Secret is ready on this box. Set it on rayyork.com (below) so the leaderboard accepts the reports.';else rm.textContent='No report secret yet — restart the app to generate one.'}
var box=g('repsecretbox');
if(box){if(rep.secret&&!ok){box.style.display='';var i=g('repsecret');if(i&&document.activeElement!==i)i.value=rep.secret}else box.style.display='none'}}
function setupReport(){var c=g('repcopy');if(c)c.addEventListener('click',function(){var i=g('repsecret');if(!i)return;try{i.select()}catch(e){}try{navigator.clipboard.writeText(i.value)}catch(e){try{document.execCommand('copy')}catch(e2){}}c.textContent='Copied';setTimeout(function(){c.textContent='Copy'},1500)})}
var LAST=null,SKEY=null,SDIR=-1;
function hv(s,k){var h=s.hashrate||{};return k==='h5'?(h['5m']||0):k==='h10'?(h['10m']||0):k==='h1h'?(h['1h']||0):(h['24h']||0)}
function sval(s,k){if(k==='label')return String(s.label||s.addr||'').toLowerCase();if(k==='addr')return String(s.addr||'').toLowerCase();if(k==='accepted')return s.accepted||0;if(k==='rejected')return s.rejected||0;if(k==='bestDiff')return s.bestDiff||0;return hv(s,k)}
function sortW(w){if(!SKEY)return w.sort(function(x,y){return (Number(y.online)-Number(x.online))||(hv(y,'h5')-hv(x,'h5'))});
return w.sort(function(x,y){var a=sval(x,SKEY),b=sval(y,SKEY);if(typeof a==='string')return (a<b?-1:a>b?1:0)*SDIR;return (a-b)*SDIR})}
function renderRows(){if(!LAST)return;var rows=document.getElementById('rows');var w=(LAST.workers||[]).filter(function(s){return s.online;});
if(!w.length){rows.innerHTML='<tr><td class=empty colspan=9>scanning for miners…</td></tr>';return}
sortW(w);
rows.innerHTML=w.map(function(s){var h=s.hashrate||{};
return '<tr class="'+(s.online?'on':'off')+'"><td class=worker><span class="dot '+(s.online?'live':'dead')+'"></span>'+esc(s.label||sa(s.addr))+'</td>'
+'<td class=addr title="'+esc(s.addr)+'">'+esc(sa(s.addr))+(s.fallback?' <span class=tag>default</span>':'')+'</td>'
+'<td>'+fh(h['5m'])+'</td><td>'+fh(h['10m'])+'</td><td>'+fh(h['1h'])+'</td><td>'+fh(h['24h'])+'</td>'
+'<td>'+s.accepted+'</td><td>'+s.rejected+'</td><td>'+fd(s.bestDiff)+'</td></tr>'}).join('')}
function setupSort(){var ths=document.querySelectorAll('th[data-sort]');for(var i=0;i<ths.length;i++){(function(th){var k=th.getAttribute('data-sort');var isStr=(k==='label'||k==='addr');
th.addEventListener('click',function(){if(SKEY===k)SDIR=-SDIR;else{SKEY=k;SDIR=isStr?1:-1}
for(var j=0;j<ths.length;j++){ths[j].classList.remove('sorted');var a=ths[j].querySelector('.ar');if(a)a.remove()}
th.classList.add('sorted');var sp=document.createElement('span');sp.className='ar';sp.textContent=SDIR<0?'▼':'▲';th.appendChild(sp);renderRows()})})(ths[i])}}
function tick(){fetch('stats.json',{cache:'no-store'}).then(function(r){return r.json()}).then(render).catch(function(){})}
setupSort();setupCalc();setupNav();setupMrr();setupAlert();setupReport();setupHover();applyEmailParams();tick();setInterval(tick,3000)})();
</script></body></html>`

async function main() {
  const payout = env('HM_PAYOUT'); const feeAddr = env('HM_FEE_ADDR')
  if (!payout || !feeAddr) throw new Error('set HM_PAYOUT and HM_FEE_ADDR')
  const nodeRpc = env('HM_NODE_RPC', 'http://127.0.0.1:8332')!
  const rpc = new RpcClient(nodeRpc, env('HM_RPC_USER', 'bchn')!, env('HM_RPC_PASS', '')!, env('HM_RPC_WALLET'))
  const feeBps = Number(env('HM_FEE_BPS', '50'))
  const stratumPort = Number(env('HM_STRATUM_PORT', '3334'))
  const statusPort = Number(env('HM_STATUS_PORT', '3335'))

  console.log(`HashMax Solo — connecting to node ${nodeRpc} …`)
  const minerScript = await retry('resolve payout', () => scriptForAddress(rpc, payout))
  const feeScript = await retry('resolve fee', () => scriptForAddress(rpc, feeAddr))

  // ckpool-solo style: a worker's username is the BCH address to pay. Resolve it via
  // the node (cached); anything that isn't a valid address falls back to HM_PAYOUT.
  const scriptCache = new Map<string, Buffer>()
  async function resolvePayout(username: string): Promise<{ addr: string; script: Buffer; fallback: boolean }> {
    const candidate = (username || '').split('.')[0].trim()
    if (candidate) {
      const cached = scriptCache.get(candidate)
      if (cached) return { addr: candidate, script: cached, fallback: false }
      try {
        const v = await rpc.call('validateaddress', [candidate])
        if (v.isvalid && v.scriptPubKey) {
          const s = Buffer.from(v.scriptPubKey, 'hex')
          scriptCache.set(candidate, s)
          return { addr: candidate, script: s, fallback: false }
        }
      } catch {}
    }
    return { addr: payout!, script: minerScript, fallback: true }
  }

  const jm = new JobManager(rpc, feeScript, feeBps)
  const server = new StratumServer({
    rpc, jm, port: stratumPort,
    initialDiff: Number(env('HM_INITIAL_DIFF', '65536')),
    vardiff: env('HM_VARDIFF', '1') !== '0',
    targetShareSec: Number(env('HM_TARGET_SHARE_SEC', '12')),
    pollMs: Number(env('HM_POLL_MS', '3000')),
    defaultScript: minerScript, defaultAddr: payout!, resolvePayout,
    onBlock: (h, height, addr) => console.log(`\n  ★★★ BLOCK FOUND @ height ${height} → ${addr}: ${h}\n`),
  })
  await server.start()

  // One source of truth: pull HM's BCH rent-to-block signal every minute (cached) so the
  // dashboard shows the exact same verdict HM computes for the RentToMine board.
  let rentSignal: unknown = null
  const signalUrl = env('HM_SIGNAL_URL', 'https://www.rayyork.com/api/bch/rent-signal')!
  const pullSignal = async () => {
    try { const r = await fetch(signalUrl, { signal: AbortSignal.timeout(8000) }); if (r.ok) rentSignal = await r.json() } catch {}
  }
  pullSignal(); setInterval(pullSignal, 60_000)

  // Durable reporting → HM. In-memory per-worker stats reset on restart, which made best
  // share diff appear to "go down" every deploy and left nothing for the gamified tracker to
  // read. So we (a) seed our counters from HM on boot and (b) POST per-worker stats every
  // minute. Opt-in: runs when a report secret is present — either the HM_REPORT_SECRET env, or a
  // file at <HM_STATE_DIR>/report-secret on the persistent volume. The file is the tidy way to
  // carry the secret on Umbrel: it stays out of the public compose and survives app updates.
  const reportUrl = env('HM_REPORT_URL', 'https://www.rayyork.com/api/bch/report')!
  // Node country code (ISO-2), filled in by pullPeers once the node's own IP is geolocated.
  // Declared here (ahead of the reporting closure) so the report never hits a TDZ on first run.
  let homeCc: string | null = null
  const stateDir = env('HM_STATE_DIR', '/state')!
  const secretFile = `${stateDir}/report-secret`
  const readStateSecret = (): string | undefined => {
    try { const v = fs.readFileSync(secretFile, 'utf8').trim(); return v || undefined } catch { return undefined }
  }
  let reportSecret = env('HM_REPORT_SECRET') || readStateSecret()
  let secretSource = env('HM_REPORT_SECRET') ? 'env' : (reportSecret ? 'file' : 'none')
  // No secret yet? Generate one and persist it to the state volume. The app container runs as root,
  // so it can write the state dir even though that dir is root-owned (a manual `echo >` as the
  // umbrel user is denied). This means the box always has a stable secret with zero manual file
  // edits — the operator just copies it (shown on the dashboard) into HM's HM_REPORT_SECRET once.
  if (!reportSecret) {
    try {
      fs.mkdirSync(stateDir, { recursive: true })
      reportSecret = crypto.randomBytes(24).toString('hex')
      fs.writeFileSync(secretFile, reportSecret)
      secretSource = 'generated'
      console.log(`generated report secret at ${secretFile}`)
    } catch (e) { reportSecret = undefined; console.log('could not generate report secret:', (e as Error).message) }
  }
  const instanceId = env('HM_INSTANCE_ID', 'hashmax-solo-1')!
  // Reporting status, surfaced in /stats.json so the leaderboard link can be set up and diagnosed
  // from the dashboard: whether reporting is on, where the secret came from, the secret itself (to
  // copy into HM), and the HTTP status of the last POST (200 = accepted, 401 = secret mismatch).
  const reportStatus: any = {
    on: !!reportSecret,
    source: secretSource,
    secret: reportSecret || null,
  }
  if (reportSecret) {
    const auth = { Authorization: `Bearer ${reportSecret}` }
    // boot-seed: restore best-diff / accepted / rejected so a restart never loses them
    try {
      const r = await fetch(`${reportUrl}?instance=${encodeURIComponent(instanceId)}`, { headers: auth, signal: AbortSignal.timeout(8000) })
      reportStatus.seedStatus = r.status
      if (r.ok) {
        const j = await r.json() as { workers?: Array<{ worker: string; address?: string; best_diff?: number; accepted?: number; rejected?: number }> }
        for (const w of j.workers ?? []) server.seedWorker(w.worker, { bestDiff: w.best_diff, accepted: w.accepted, rejected: w.rejected, addr: w.address })
        console.log(`seeded ${j.workers?.length ?? 0} worker(s) from HM`)
      }
    } catch (e) { reportStatus.seedError = (e as Error).message; console.log('boot-seed skipped:', (e as Error).message) }
    // Map a stratum user-agent to a short, friendly miner-type label for the leaderboard tag.
    // Purely cosmetic; unknown agents fall back to their first token, or 'Unknown'.
    const minerType = (ua: string): string | null => {
      const s = (ua || '').toLowerCase()
      if (!s) return null
      if (s.includes('bosminer') || s.includes('braiins')) return 'Braiins OS'
      if (s.includes('nicehash')) return 'NiceHash'
      if (s.includes('miningrigrentals') || s.includes('mrr')) return 'MiningRigRentals'
      if (s.includes('luxor')) return 'Luxor'
      if (s.includes('antminer') || s.includes('bmminer')) return 'Antminer'
      if (s.includes('whatsminer') || s.includes('btminer')) return 'Whatsminer'
      if (s.includes('avalon')) return 'Avalon'
      if (s.includes('cgminer')) return 'CGMiner'
      if (s.includes('bfgminer')) return 'BFGMiner'
      if (s.includes('cpuminer')) return 'CPUMiner'
      const tok = ua.split(/[\/\s]/)[0]?.slice(0, 24).trim()
      return tok || 'Unknown'
    }
    const report = async () => {
      try {
        const workers = server.minerStats().map(s => ({
          worker: s.worker, address: s.addr, best_diff: s.bestDiff,
          accepted: s.accepted, rejected: s.rejected, hashrate: s.hashrate['1h'] ?? 0,
          miner_type: minerType(s.agent),
        }))
        const r = await fetch(reportUrl, {
          method: 'POST', headers: { ...auth, 'content-type': 'application/json' },
          body: JSON.stringify({ instance_id: instanceId, blocks_found: server.blocksFound, country: homeCc, workers }),
          signal: AbortSignal.timeout(8000),
        })
        reportStatus.lastStatus = r.status; reportStatus.lastAt = Date.now(); reportStatus.workers = workers.length; delete reportStatus.lastError
        if (!r.ok) { try { reportStatus.lastBody = (await r.text()).slice(0, 140) } catch {} } else delete reportStatus.lastBody
      } catch (e) { reportStatus.lastError = (e as Error).message; reportStatus.lastAt = Date.now() }
    }
    report(); setInterval(report, 60_000)
  }

  // Network mining stats (difficulty trend, hashrate trend, recent blocks) — pulled from HM's
  // one-source-of-truth endpoint every minute so the app and the site show identical numbers.
  let mining: unknown = null
  const miningUrl = env('HM_MINING_URL', 'https://www.rayyork.com/api/bch/mining')!
  const pullMining = async () => {
    try { const r = await fetch(miningUrl, { signal: AbortSignal.timeout(10000) }); if (r.ok) mining = await r.json() } catch {}
  }
  pullMining(); setInterval(pullMining, 60_000)

  // Node peers → the globe. Pull the node's live P2P connections (getpeerinfo), geolocate each
  // peer's IP once (cached — IPs don't move) and expose only coarse location, never the raw peer
  // IPs, so the dashboard can draw who this node is wired to across the world.
  let peerInfo: unknown = null
  const geoCache = new Map<string, { lat: number; lon: number; city?: string; country?: string; cc?: string } | null>()
  let homeGeo: { lat: number; lon: number; city?: string; country?: string; cc?: string } | null = null
  const geoBase = (env('HM_GEO_URL', 'http://ip-api.com') || '').replace(/\/$/, '')  // free, no key; empty = off
  const peerHost = (addr: string): string | null => {
    if (!addr) return null
    const m6 = addr.match(/^\[(.+)\]:\d+$/)
    let h = addr
    if (m6) h = m6[1]
    else { const parts = addr.split(':'); h = parts.length === 2 ? parts[0] : addr.replace(/:\d+$/, '') }
    if (!h || h.endsWith('.onion') || h.endsWith('.i2p')) return null
    return h
  }
  const geolocate = async (ips: string[]) => {
    if (!geoBase) return
    const miss = ips.filter(ip => ip && !geoCache.has(ip))
    for (let i = 0; i < miss.length; i += 100) {
      const batch = miss.slice(i, i + 100)
      try {
        const r = await fetch(`${geoBase}/batch?fields=status,lat,lon,city,country,countryCode,query`, {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify(batch), signal: AbortSignal.timeout(9000),
        })
        if (r.ok) {
          const arr = await r.json() as any[]
          for (const q of batch) geoCache.set(q, null)
          for (const g of arr) if (g && g.status === 'success') geoCache.set(g.query, { lat: g.lat, lon: g.lon, city: g.city, country: g.country, cc: g.countryCode })
        }
      } catch {}
    }
  }
  const pullPeers = async () => {
    try {
      const peers = await rpc.call('getpeerinfo') as any[]
      let subversion: string | null = null
      try { const n = await rpc.call('getnetworkinfo'); subversion = n?.subversion ?? null } catch {}
      if (!homeGeo && geoBase) {
        try {
          const r = await fetch(`${geoBase}/json/?fields=status,lat,lon,city,country,countryCode`, { signal: AbortSignal.timeout(9000) })
          if (r.ok) { const g = await r.json() as any; if (g.status === 'success') { homeGeo = { lat: g.lat, lon: g.lon, city: g.city, country: g.country, cc: g.countryCode }; homeCc = g.countryCode ?? null } }
        } catch {}
      }
      const hosts = [...new Set(peers.map(p => peerHost(p.addr)).filter(Boolean) as string[])]
      await geolocate(hosts)
      let inbound = 0, outbound = 0, located = 0
      const pts = peers.map(p => {
        if (p.inbound) inbound++; else outbound++
        const h = peerHost(p.addr); const geo = h ? geoCache.get(h) : null
        if (geo) located++
        return {
          inbound: !!p.inbound,
          subver: String(p.subver || '').replace(/\//g, '') || null,
          ping: p.pingtime != null ? Math.round(p.pingtime * 1000) : null,
          lat: geo ? geo.lat : null, lon: geo ? geo.lon : null,
          city: geo ? geo.city : null, country: geo ? geo.country : null, cc: geo ? geo.cc : null,
        }
      })
      peerInfo = { ok: true, total: peers.length, inbound, outbound, located, subversion, home: homeGeo, peers: pts }
    } catch { /* keep last good */ }
  }
  pullPeers(); setInterval(pullPeers, 60_000)

  // Recent chain → the block-train under the globe. Pull the last N block headers straight from
  // our own node so the inter-block times are real (BCH's ASERT retarget makes them swing a lot).
  let chainBlocks: unknown = null
  const chainN = Math.max(2, Math.min(40, Number(env('HM_CHAIN_BLOCKS', '15'))))
  const pullChain = async () => {
    try {
      const info = await rpc.call('getblockchaininfo')
      const tip = Number(info.blocks)
      if (!tip) return
      const out: Array<{ height: number; time: number; ntx: number }> = []
      for (let h = Math.max(0, tip - chainN + 1); h <= tip; h++) {
        try {
          const hash = await rpc.call('getblockhash', [h])
          const hdr = await rpc.call('getblockheader', [hash])
          out.push({ height: h, time: Number(hdr.time), ntx: Number(hdr.nTx ?? 0) })
        } catch {}
      }
      if (out.length) chainBlocks = out
    } catch {}
  }
  pullChain(); setInterval(pullChain, 30_000)

  // status page — a live, sonar-styled dashboard. The HTML shell is static; it polls
  // /stats.json and re-renders, so rigs don't flicker on every reload.
  http.createServer(async (req, res) => {
    const path = (req.url || '/').split('?')[0]
    if (path.endsWith('/stats.json')) {
      let chain = 'unreachable', synced = false, height = 0, difficulty = 0
      try {
        const i = await rpc.call('getblockchaininfo')
        chain = i.chain; height = i.blocks; difficulty = Number(i.difficulty) || 0
        synced = i.initialblockdownload === false && i.verificationprogress > 0.9999
      } catch {}
      const ready = synced && server.currentHeight != null
      const data = {
        status: ready ? 'mining-ready' : (synced ? 'starting' : 'node syncing'),
        chain, height, synced,
        jobHeight: server.currentHeight,
        difficulty,
        netHashrate: difficulty * 2 ** 32 / 600,      // BCH 10-min target spacing
        poolHashrate: server.totalHashrate(600),
        series: server.hashrateSeries(1800, 48),       // 24h at 30-min resolution
        miners: server.minerCount,
        bestDiff: server.bestDifficulty,
        blocks: server.blocksFound,
        feePct: feeBps / 100,
        stratumPort,
        workers: server.minerStats(),
        rentSignal,
        mining,
        peers: peerInfo,
        chainBlocks,
        reporting: reportStatus,
      }
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' })
      res.end(JSON.stringify(data))
      return
    }
    // ---- MiningRigRentals one-click rent (Option A) ----
    const jres = (code: number, obj: unknown) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(obj)) }
    if (path.endsWith('/mrr/status')) {
      const c = loadCreds()
      const out: any = { connected: !!c }
      if (c) {
        out.stratum = c.stratumHost ? `${c.stratumHost}:${c.stratumPort}` : null
        out.hasProfile = !!c.profileId
        out.worker = c.workerName || null
        out.keyHint = c.key ? `${String(c.key).slice(0, 8)}…${String(c.key).slice(-4)}` : null
        try { const w = await whoami(c); out.username = w?.username ?? w?.user ?? null; out.userid = w?.userid ?? null; out.permissions = w?.permissions ?? null } catch (e) { out.authError = (e as Error).message }
        try { out.balance = await getBalance(c) } catch (e) { out.balanceError = (e as Error).message }
      }
      return jres(200, out)
    }
    if (path.endsWith('/mrr/connect') && req.method === 'POST') {
      const body = await readBody(req)
      const key = String(body.key || '').trim(), secret = String(body.secret || '').trim()
      if (!key || !secret) return jres(400, { error: 'API key and secret are required' })
      const creds: any = { key, secret }
      const sh = String(body.stratum || '').trim().replace(/^stratum\+tcp:\/\//, '')
      if (sh) { const parts = sh.split(':'); creds.stratumHost = parts[0]; creds.stratumPort = Number(parts[1]) || stratumPort }
      const wk = String(body.worker || '').trim().slice(0, 64); if (wk) creds.workerName = wk
      try { const w = await whoami(creds); saveCreds(creds); return jres(200, { connected: true, username: w?.username ?? w?.user ?? null, permissions: w?.permissions ?? null }) }
      catch (e) { return jres(400, { error: (e as Error).message }) }
    }
    if (path.endsWith('/mrr/disconnect') && req.method === 'POST') { clearCreds(); return jres(200, { connected: false }) }
    if (path.endsWith('/mrr/regions')) {
      const c = loadCreds(); if (!c) return jres(200, { regions: [] })
      try {
        const rigs = (await searchRigs(c, { count: 100 })).map(normRig).filter(Boolean) as any[]
        const counts: Record<string, number> = {}
        for (const r of rigs) { if (r && r.th > 0 && r.online && !r.rented && r.available !== false && r.region) counts[r.region] = (counts[r.region] || 0) + 1 }
        const regions = Object.keys(counts).map(code => ({ code, count: counts[code] })).sort((a, b) => b.count - a.count)
        return jres(200, { regions })
      } catch (e) { return jres(200, { regions: [], error: (e as Error).message }) }
    }
    if (path.endsWith('/mrr/rentals')) {
      const c = loadCreds(); if (!c) return jres(200, { rentals: [] })
      try {
        const data = await listRentals(c)
        const list: any[] = Array.isArray(data) ? data : (data?.rentals || data?.records || [])
        const rentals = list.map(normRental).filter(Boolean)
        return jres(200, { rentals })
      } catch (e) { return jres(200, { rentals: [], error: (e as Error).message }) }
    }
    if (path.endsWith('/mrr/worker') && req.method === 'POST') {
      const c = loadCreds(); if (!c) return jres(400, { error: 'not connected' })
      const body = await readBody(req)
      const wk = String(body.worker || '').trim().slice(0, 64)
      c.workerName = wk || undefined
      // worker changed -> drop the cached pool/profile so the next rent rebuilds it with this name
      c.profileId = undefined; c.poolId = undefined; c.profileWorker = undefined
      saveCreds(c)
      return jres(200, { ok: true, worker: c.workerName || null })
    }
    if (path.endsWith('/mrr/quote') && req.method === 'POST') {
      const c = loadCreds(); if (!c) return jres(400, { error: 'not connected' })
      const body = await readBody(req)
      const ph = Number(body.ph) || 0, hours = Number(body.hours) || 0
      const regions = (Array.isArray(body.regions) ? body.regions : []).map((x: unknown) => String(x).trim().toLowerCase()).filter(Boolean)
      if (ph <= 0 || hours <= 0) return jres(400, { error: 'need a positive hashrate and duration' })
      const needTh = ph * 1000
      try {
        const rigs = (await searchRigs(c, { count: 100, regions })).map(normRig).filter(Boolean) as Array<ReturnType<typeof normRig> & object>
        const withTh = (rigs as any[]).filter(r => r && r.th > 0)
        // cheapest-first: we merge several sort windows from MRR, so order the pool by price ourselves
        withTh.sort((a, b) => (a.btcPerThDay || Infinity) - (b.btcPerThDay || Infinity))
        const minHours = withTh.reduce((m, r) => (r.minhours ? Math.min(m, r.minhours) : m), Infinity)
        const chosen: any[] = []; let gotTh = 0
        for (const r of withTh) { if (!r.online || r.rented || r.available === false) continue; if (regions.length && regions.indexOf(r.region) < 0) continue; if (r.maxhours && hours > r.maxhours) continue; if (r.minhours && hours < r.minhours) continue; chosen.push(r); gotTh += r.th; if (gotTh >= needTh) break }
        const out = chosen.map(r => ({ id: r.id, name: r.name, th: r.th, btc: r.btcPerThDay * r.th * (hours / 24) }))
        const totalBtc = out.reduce((s, r) => s + r.btc, 0)
        return jres(200, { needTh, gotTh, hours, enough: gotTh >= needTh, totalBtc, rigs: out, minHours: isFinite(minHours) ? minHours : null })
      } catch (e) { return jres(400, { error: (e as Error).message }) }
    }
    if (path.endsWith('/mrr/rent') && req.method === 'POST') {
      const c = loadCreds(); if (!c) return jres(400, { error: 'not connected' })
      const body = await readBody(req)
      const rigIds = (Array.isArray(body.rigIds) ? body.rigIds : []).map(Number).filter(Boolean)
      const hours = Number(body.hours) || 0
      if (!rigIds.length || hours <= 0) return jres(400, { error: 'nothing to rent' })
      const wk = String(body.worker || '').trim().slice(0, 64); if (wk) { c.workerName = wk; saveCreds(c) }
      try {
        const profileId = await ensureProfile(c, payout!)
        const results: any[] = []
        for (const rid of rigIds) {
          try { const r = await createRental(c, rid, hours, profileId); results.push({ rig: rid, ok: true, rental: r?.id ?? r?.rental ?? null }) }
          catch (e) { results.push({ rig: rid, ok: false, error: (e as Error).message }) }
        }
        return jres(200, { placed: results.filter(r => r.ok).length, results })
      } catch (e) { return jres(400, { error: (e as Error).message }) }
    }
    res.writeHead(200, { 'content-type': 'text/html' })
    res.end(STATUS_PAGE)
  }).listen(statusPort, '0.0.0.0')

  console.log(`HashMax Solo running · stratum :${stratumPort} · status :${statusPort}`)
  console.log(`  fee ${feeBps / 100}% → ${feeAddr} · payout ${payout}`)
}

// Safety net: a single bad peer or unexpected error must never take mining down.
process.on('uncaughtException', e => console.error('uncaughtException (continuing):', e))
process.on('unhandledRejection', e => console.error('unhandledRejection (continuing):', e))

main().catch(e => { console.error('fatal:', e.message); process.exit(1) })
