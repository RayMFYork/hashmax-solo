// rpc.ts — minimal Bitcoin Cash Node JSON-RPC client.

export class RpcClient {
  constructor(private url: string, private user: string, private pass: string, private wallet?: string) {}

  async call(method: string, params: unknown[] = [], useWallet = false): Promise<any> {
    const url = useWallet && this.wallet ? `${this.url}/wallet/${this.wallet}` : this.url
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Basic ' + Buffer.from(`${this.user}:${this.pass}`).toString('base64'),
      },
      body: JSON.stringify({ jsonrpc: '1.0', id: 'hm', method, params }),
    })
    const text = await res.text()
    let j: any
    try { j = JSON.parse(text) } catch { throw new Error(`RPC ${method}: non-JSON ${res.status}: ${text.slice(0, 200)}`) }
    if (j.error) throw new Error(`RPC ${method}: ${JSON.stringify(j.error)}`)
    return j.result
  }
}
