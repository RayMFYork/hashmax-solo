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
//   HM_REPORT_URL   https://rayyork.com/api/bch/report   durable stats ingest (HM)
//   HM_REPORT_SECRET                         shared bearer secret; set = reporting ON
//   HM_INSTANCE_ID  hashmax-solo-1           stable id for this instance's rows
//   HM_MINING_URL   https://rayyork.com/api/bch/mining   network mining stats (trends+blocks)

import http from 'node:http'
import { RpcClient } from './rpc.js'
import { JobManager } from './jobmanager.js'
import { StratumServer } from './stratum.js'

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

const STATUS_PAGE = `<!doctype html><html lang=en><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>HashMax Solo</title><style>
:root{--bg:#03110c;--grid:rgba(53,255,176,.08);--line:rgba(53,255,176,.2);--ph:#35ffb0;--ph2:#27e0ff;--dim:#5e9281;--txt:#c6ffe9;--warn:#ffcf5c}
*{box-sizing:border-box}
body{margin:0;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;min-height:100vh;color:var(--txt);
background:radial-gradient(1200px 600px at 82% -12%,rgba(39,224,255,.09),transparent 60%),radial-gradient(900px 520px at 8% 112%,rgba(53,255,176,.09),transparent 60%),var(--bg);background-attachment:fixed}
.wrap{max-width:920px;margin:0 auto;padding:26px 16px 70px}
.top{display:flex;align-items:center;gap:18px;margin-bottom:6px}
h1{font-size:21px;letter-spacing:.16em;color:var(--ph);text-shadow:0 0 16px rgba(53,255,176,.45);margin:0;text-transform:uppercase}
.sub{color:var(--dim);font-size:11px;letter-spacing:.26em;text-transform:uppercase;margin-top:3px}
.radar{position:relative;width:56px;height:56px;border-radius:50%;flex:none;border:1px solid var(--line);overflow:hidden;background:radial-gradient(circle,rgba(53,255,176,.08),transparent 72%)}
.radar::before,.radar::after{content:"";position:absolute;border-radius:50%;border:1px solid var(--grid)}
.radar::before{inset:9px}.radar::after{inset:20px}
.sweep{position:absolute;inset:0;border-radius:50%;background:conic-gradient(from 0deg,rgba(53,255,176,.6),rgba(53,255,176,0) 38%);animation:spin 3.4s linear infinite}
.cross{position:absolute;background:var(--grid)}.cross.h{left:0;right:0;top:50%;height:1px}.cross.v{top:0;bottom:0;left:50%;width:1px}
@keyframes spin{to{transform:rotate(360deg)}}
.panel{border:1px solid var(--line);border-radius:12px;background:linear-gradient(180deg,rgba(53,255,176,.035),transparent);box-shadow:inset 0 0 50px rgba(53,255,176,.04);padding:2px 18px;margin:20px 0}
.row{display:flex;justify-content:space-between;align-items:center;padding:11px 0;border-bottom:1px solid var(--grid)}
.row:last-child{border-bottom:none}
.k{color:var(--dim);letter-spacing:.07em;font-size:13px}
.v{color:#eafff6;font-weight:600;font-variant-numeric:tabular-nums}
.pill{border:1px solid;border-radius:999px;padding:3px 12px;font-size:12px;letter-spacing:.12em;text-transform:uppercase}
.ok{color:var(--ph);border-color:var(--ph);box-shadow:0 0 12px rgba(53,255,176,.3)}
.wait{color:var(--warn);border-color:var(--warn)}
h2{color:var(--ph2);font-size:12px;letter-spacing:.2em;text-transform:uppercase;margin:26px 0 8px;opacity:.85}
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
.biglbl{color:var(--dim);font-size:11px;letter-spacing:.14em;text-transform:uppercase;margin-top:3px}
.g24lbl{color:var(--ph2);font-size:11px;letter-spacing:.24em}
.graph{width:100%;height:120px;display:block;filter:drop-shadow(0 0 6px rgba(53,255,176,.22))}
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
</style></head><body><div class=wrap>
<div class=top><div class=radar><div class=cross h></div><div class=cross v></div><div class=sweep></div></div>
<div><h1>HashMax Solo</h1><div class=sub id=sub>solo bitcoin cash &middot; live</div></div></div>
<div class="panel hero">
<div class=herotop><div><div class=big id=poolhr>&mdash;</div><div class=biglbl>Pool hashrate &middot; 10m avg</div></div><div class=g24lbl>24H</div></div>
<svg class=graph id=graph viewBox="0 0 640 120" preserveAspectRatio=none>
<defs><linearGradient id=gfill x1=0 y1=0 x2=0 y2=1><stop offset=0 stop-color="#35ffb0" stop-opacity=.35></stop><stop offset=1 stop-color="#35ffb0" stop-opacity=0></stop></linearGradient></defs>
<line class=gbase x1=0 y1=119 x2=640 y2=119></line>
<path id=garea fill="url(#gfill)"></path><path id=gline fill=none stroke="#35ffb0" stroke-width=1.6 stroke-linejoin=round></path>
</svg></div>
<div class=panel>
<div class=row><span class=k>Status</span><span id=status class="pill wait">booting</span></div>
<div class=row><span class=k>Node</span><span class=v id=node>&mdash;</span></div>
<div class=row><span class=k>Current job height</span><span class=v id=job>&mdash;</span></div>
<div class=row><span class=k>Network difficulty</span><span class=v id=netdiff>&mdash;</span></div>
<div class=row><span class=k>Network hashrate</span><span class=v id=nethr>&mdash;</span></div>
<div class=row><span class=k>Miners online</span><span class=v id=miners>&mdash;</span></div>
<div class=row><span class=k>Best share difficulty</span><span class=v id=best>&mdash;</span></div>
<div class=row><span class=k>Blocks found</span><span class=v id=blocks>&mdash;</span></div>
<div class=row><span class=k>Fee</span><span class=v id=fee>&mdash;</span></div>
</div>
<h2>Block odds</h2>
<div class=panel>
<p class=hint style="margin:2px 0 14px">The HashMax Solo edge: at the current network difficulty, what would it actually take to solve a block? Enter the hashrate you would run and for how long.</p>
<div class=calc>
<label>Hashrate<div class=inrow><input id=cHr type=number min=0 step=any value=10><select id=cHrU><option value="1000000000000">TH/s</option><option value="1000000000000000" selected>PH/s</option><option value="1000000000000000000">EH/s</option></select></div></label>
<label>For how long<div class=inrow><input id=cDur type=number min=0 step=any value=2><select id=cDurU><option value="60">minutes</option><option value="3600" selected>hours</option><option value="86400">days</option></select></div></label>
<label>Network difficulty<div class=inrow><input id=cDiff type=number min=0 step=any></div></label>
<label>BCH price (USD)<div class=inrow><input id=cUsd type=number min=0 step=any></div></label>
</div>
<div class=verdict id=cVerdict>Enter a hashrate and duration to see your odds.</div>
<div class=row><span class=k>Expected blocks</span><span class=v id=oBlocks>&mdash;</span></div>
<div class=row><span class=k>Chance of at least one block</span><span class=v id=oChance>&mdash;</span></div>
<div class=row><span class=k>A block pays</span><span class=v id=oPrize>&mdash;</span></div>
<div class=row><span class=k>Expected value (odds&#8209;weighted)</span><span class=v id=oEv>&mdash;</span></div>
<div class=row><span class=k>Typical time to a block at this rate</span><span class=v id=oTime>&mdash;</span></div>
<p class=hint id=oNeed style="margin-top:12px">&mdash;</p>
</div>
<h2>Rent to block</h2>
<div class=panel>
<div class=row><span class=k>Signal</span><span id=rentverdict class="pill wait">&mdash;</span></div>
<div class=row><span class=k>Solo ROI vs MRR rent</span><span class=v id=rentroi>&mdash;</span></div>
<div class=row><span class=k>Rent for ~63% block (1h)</span><span class=v id=rent63>&mdash;</span></div>
<div class=row><span class=k>Break&#8209;even rent</span><span class=v id=rentbe>&mdash;</span></div>
<a class=btn id=rentbtn href="https://www.miningrigrentals.com/rigs/sha256ab?ref=2755749" target=_blank rel=noopener>SHA&#8209;256 ASICBoost rigs via MRR &rarr;</a>
<p class=hint id=rentnote style="margin-top:12px">&mdash;</p>
</div>
<h2>Network</h2>
<div class="panel hero">
<div class=herotop><div><div class=big id=mdiff>&mdash;</div><div class=biglbl>Difficulty</div></div>
<div style="text-align:right"><div class=big id=mhr style="color:var(--ph2)">&mdash;</div><div class=biglbl>Network hashrate</div></div></div>
<svg class=graph id=mgraph viewBox="0 0 640 120" preserveAspectRatio=none>
<defs><linearGradient id=mfill x1=0 y1=0 x2=0 y2=1><stop offset=0 stop-color="#27e0ff" stop-opacity=.3></stop><stop offset=1 stop-color="#27e0ff" stop-opacity=0></stop></linearGradient></defs>
<line class=gbase x1=0 y1=119 x2=640 y2=119></line>
<path id=marea fill="url(#mfill)"></path><path id=mline fill=none stroke="#27e0ff" stroke-width=1.6 stroke-linejoin=round></path>
</svg>
<div class=row style="border-top:1px solid var(--grid)"><span class=k>Difficulty &amp; hashrate trend</span><span class=v style="color:var(--dim);font-weight:400" id=mwin>last 100 blocks</span></div>
<div class=row><span class=k>Avg block time</span><span class=v id=mblk>&mdash;</span></div>
</div>
<h2>Recent blocks</h2>
<div class=tbl><table><thead><tr><th>Height</th><th>Pool</th><th>Txs</th><th>Reward</th><th>Age</th></tr></thead>
<tbody id=blkrows><tr><td class=empty colspan=5>loading network blocks&hellip;</td></tr></tbody></table></div>
<h2>Workers</h2>
<div class=tbl><table><thead><tr><th data-sort=label>Worker</th><th data-sort=addr>Address</th><th data-sort=h5>5m</th><th data-sort=h10>10m</th><th data-sort=h1h>1h</th><th data-sort=h24>24h</th><th data-sort=accepted>Acc</th><th data-sort=rejected>Rej</th><th data-sort=bestDiff>Best</th></tr></thead>
<tbody id=rows><tr><td class=empty colspan=9>scanning for miners&hellip;</td></tr></tbody></table></div>
<p class=hint id=hint>&mdash;</p>
</div><script>
(function(){
function fh(h){if(!h||!isFinite(h))return '—';var u=['H/s','kH/s','MH/s','GH/s','TH/s','PH/s','EH/s'],i=0;while(h>=1000&&i<u.length-1){h/=1000;i++}return h.toFixed(2)+' '+u[i]}
function fd(d){if(!d||!isFinite(d))return '—';var u=['','k','M','G','T','P','E'],i=0;while(d>=1000&&i<u.length-1){d/=1000;i++}return d.toFixed(2)+u[i]}
function esc(s){return String(s).replace(/[&<>"]/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function sa(a){var b=String(a).replace(/^bitcoincash:/,'');return b.length>20?b.slice(0,10)+'…'+b.slice(-6):b}
function t(id,v){var e=document.getElementById(id);if(e)e.textContent=v}
function g(id){return document.getElementById(id)}
function fdur(s){if(!isFinite(s)||s<=0)return '—';if(s<90)return s.toFixed(0)+' sec';var m=s/60;if(m<90)return m.toFixed(1)+' min';var h=m/60;if(h<48)return h.toFixed(1)+' hours';var dd=h/24;if(dd<60)return dd.toFixed(1)+' days';return (dd/365).toFixed(1)+' years'}
var CDIRTY={diff:false,usd:false};
function calc(){
var H=(parseFloat(g('cHr').value)||0)*parseFloat(g('cHrU').value);
var t2=(parseFloat(g('cDur').value)||0)*parseFloat(g('cDurU').value);
var D=parseFloat(g('cDiff').value)||0;var usd=parseFloat(g('cUsd').value)||0;
var out=['oBlocks','oChance','oPrize','oEv','oTime'];
if(H<=0||t2<=0||D<=0){g('cVerdict').textContent='Enter a hashrate and duration to see your odds.';out.forEach(function(i){t(i,'—')});t('oNeed','—');return}
var lam=H*t2/(D*4294967296);var p=1-Math.exp(-lam);var prize=3.125;var pct=p*100;var oneIn=p>0?Math.round(1/p):0;
t('oBlocks',lam<1?lam.toFixed(4):lam.toFixed(2));
t('oChance',(pct<0.1?pct.toFixed(3)+'%':pct.toFixed(1)+'%')+(oneIn>1&&pct<100?' (≈1 in '+oneIn.toLocaleString()+')':''));
t('oPrize',prize.toFixed(3)+' BCH'+(usd?' · $'+Math.round(prize*usd).toLocaleString():''));
t('oEv',(lam*prize).toFixed(4)+' BCH'+(usd?' · $'+(lam*prize*usd).toFixed(2):''));
t('oTime',fdur(D*4294967296/H));
var h50=-Math.log(0.5)*D*4294967296/t2,h90=-Math.log(0.1)*D*4294967296/t2;
t('oNeed','For a coin-flip (50%) chance in this time you would need about '+fh(h50)+'; for 90%, about '+fh(h90)+'.');
g('cVerdict').innerHTML='At <b>'+fd(D)+'</b> difficulty, running <b>'+fh(H)+'</b> for <b>'+fdur(t2)+'</b> is about <b>'+(lam<1?lam.toFixed(3):lam.toFixed(2))+'</b> expected blocks — a <b>'+(pct<0.1?pct.toFixed(3):pct.toFixed(1))+'%</b> shot at hitting at least one.';
}
function setupCalc(){['cHr','cHrU','cDur','cDurU','cDiff','cUsd'].forEach(function(id){var e=g(id);if(!e)return;e.addEventListener('input',function(){if(id==='cDiff')CDIRTY.diff=true;if(id==='cUsd')CDIRTY.usd=true;calc()});e.addEventListener('change',calc)})}
function drawPath(areaId,lineId,s,fit){var area=document.getElementById(areaId),line=document.getElementById(lineId);if(!area||!line)return;if(!s||s.length<2){area.setAttribute('d','');line.setAttribute('d','');return}var W=640,H=120,p=5,min=Infinity,max=-Infinity,i;for(i=0;i<s.length;i++){if(s[i]<min)min=s[i];if(s[i]>max)max=s[i]}if(!fit)min=0;var rng=max-min;if(rng<=0){min=0;rng=max||1}var n=s.length,step=(W-p*2)/(n-1),pts=[];for(i=0;i<n;i++)pts.push([p+i*step,H-p-((s[i]-min)/rng)*(H-p*2)]);var d='M'+pts.map(function(q){return q[0].toFixed(1)+' '+q[1].toFixed(1)}).join(' L');line.setAttribute('d',d);area.setAttribute('d',d+' L'+(W-p).toFixed(1)+' '+(H-p)+' L'+p+' '+(H-p)+' Z')}
function drawGraph(s){drawPath('garea','gline',s,false)}
function age(ts){var s=Date.now()/1000-ts;if(s<0)s=0;if(s<90)return Math.round(s)+'s ago';var m=s/60;if(m<90)return Math.round(m)+'m ago';var h=m/60;if(h<36)return Math.round(h)+'h ago';return Math.round(h/24)+'d ago'}
function render(d){
var st=document.getElementById('status');st.textContent=d.status;st.className='pill '+(d.status==='mining-ready'?'ok':'wait');
t('node',d.chain+' · height '+d.height+(d.synced?'':' (syncing…)'));
t('job',d.jobHeight==null?'—':d.jobHeight);
t('miners',d.miners);t('best',fd(d.bestDiff));t('blocks',d.blocks);t('fee',d.feePct+'%');
t('poolhr',fh(d.poolHashrate));t('netdiff',fd(d.difficulty));t('nethr',fh(d.netHashrate));drawGraph(d.series);
document.getElementById('hint').innerHTML='Point miners at <b>stratum+tcp://'+esc(location.hostname)+':'+d.stratumPort+'</b> — set the worker username to a BCH address to be paid there (minus the '+d.feePct+'% fee); anything else pays the node default address.';
var rs=d.rentSignal,rv=document.getElementById('rentverdict');
if(rs&&rs.ok){var green=rs.verdict==='rent';rv.textContent=green?'RENT NOW':(rs.verdict==='skip'?'HOLD':'MARGINAL');rv.className='pill '+(green?'ok':'wait');
t('rentroi',rs.roi_pct==null?'—':(rs.roi_pct>0?'+':'')+Number(rs.roi_pct).toFixed(1)+'%');
var r1=rs.rent_hashrate_ph&&rs.rent_hashrate_ph['1h']?rs.rent_hashrate_ph['1h'].p63:null;t('rent63',r1?fh(r1*1e15):'—');
t('rentbe',rs.breakeven_btc_per_ph_day==null?'—':Number(rs.breakeven_btc_per_ph_day).toFixed(6)+' BTC/PH·day');
document.getElementById('rentnote').textContent=green?'BCH is +EV to rent right now — rent SHA-256 and point a rig at your node for a real block shot.':'Not +EV at the current MRR rate. The alert fires the moment BCH difficulty dips into profit.';
}else if(rv){rv.textContent='—';rv.className='pill wait'}
var m=d.mining;
if(m&&m.ok){t('mdiff',fd(m.difficulty));t('mhr',fh(m.hashrate));t('mblk',(m.avg_block_sec/60).toFixed(1)+' min ('+m.avg_block_sec+'s)');t('mwin','last '+(m.window||(m.diff_series||[]).length)+' blocks');
drawPath('marea','mline',m.hashrate_series||m.diff_series,true);
var br=document.getElementById('blkrows');
if(m.blocks&&m.blocks.length){br.innerHTML=m.blocks.slice(0,12).map(function(b){
return '<tr><td class=worker>'+b.height+'</td><td>'+esc(b.pool)+'</td><td>'+b.txs+'</td><td>'+Number(b.reward_bch).toFixed(3)+' BCH</td><td>'+age(b.time)+'</td></tr>'}).join('')}}
var pd=(m&&m.ok&&m.difficulty)||d.difficulty;if(pd&&!CDIRTY.diff)g('cDiff').value=Math.round(pd);var pu=(m&&m.ok&&m.bch_usd)||0;if(pu&&!CDIRTY.usd)g('cUsd').value=pu.toFixed(2);calc();
LAST=d;renderRows()}
var LAST=null,SKEY=null,SDIR=-1;
function hv(s,k){var h=s.hashrate||{};return k==='h5'?(h['5m']||0):k==='h10'?(h['10m']||0):k==='h1h'?(h['1h']||0):(h['24h']||0)}
function sval(s,k){if(k==='label')return String(s.label||s.addr||'').toLowerCase();if(k==='addr')return String(s.addr||'').toLowerCase();if(k==='accepted')return s.accepted||0;if(k==='rejected')return s.rejected||0;if(k==='bestDiff')return s.bestDiff||0;return hv(s,k)}
function sortW(w){if(!SKEY)return w.sort(function(x,y){return (Number(y.online)-Number(x.online))||(hv(y,'h5')-hv(x,'h5'))});
return w.sort(function(x,y){var a=sval(x,SKEY),b=sval(y,SKEY);if(typeof a==='string')return (a<b?-1:a>b?1:0)*SDIR;return (a-b)*SDIR})}
function renderRows(){if(!LAST)return;var rows=document.getElementById('rows');var w=(LAST.workers||[]).slice();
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
setupSort();setupCalc();tick();setInterval(tick,3000)})();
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
  const signalUrl = env('HM_SIGNAL_URL', 'https://rayyork.com/api/bch/rent-signal')!
  const pullSignal = async () => {
    try { const r = await fetch(signalUrl, { signal: AbortSignal.timeout(8000) }); if (r.ok) rentSignal = await r.json() } catch {}
  }
  pullSignal(); setInterval(pullSignal, 60_000)

  // Durable reporting → HM. In-memory per-worker stats reset on restart, which made best
  // share diff appear to "go down" every deploy and left nothing for the gamified tracker to
  // read. So we (a) seed our counters from HM on boot and (b) POST per-worker stats every
  // minute. Opt-in: only runs when HM_REPORT_SECRET is set (shared with HM's /api/bch/report).
  const reportUrl = env('HM_REPORT_URL', 'https://rayyork.com/api/bch/report')!
  const reportSecret = env('HM_REPORT_SECRET')
  const instanceId = env('HM_INSTANCE_ID', 'hashmax-solo-1')!
  if (reportSecret) {
    const auth = { Authorization: `Bearer ${reportSecret}` }
    // boot-seed: restore best-diff / accepted / rejected so a restart never loses them
    try {
      const r = await fetch(`${reportUrl}?instance=${encodeURIComponent(instanceId)}`, { headers: auth, signal: AbortSignal.timeout(8000) })
      if (r.ok) {
        const j = await r.json() as { workers?: Array<{ worker: string; address?: string; best_diff?: number; accepted?: number; rejected?: number }> }
        for (const w of j.workers ?? []) server.seedWorker(w.worker, { bestDiff: w.best_diff, accepted: w.accepted, rejected: w.rejected, addr: w.address })
        console.log(`seeded ${j.workers?.length ?? 0} worker(s) from HM`)
      }
    } catch (e) { console.log('boot-seed skipped:', (e as Error).message) }
    const report = async () => {
      try {
        const workers = server.minerStats().map(s => ({
          worker: s.worker, address: s.addr, best_diff: s.bestDiff,
          accepted: s.accepted, rejected: s.rejected, hashrate: s.hashrate['1h'] ?? 0,
        }))
        await fetch(reportUrl, {
          method: 'POST', headers: { ...auth, 'content-type': 'application/json' },
          body: JSON.stringify({ instance_id: instanceId, blocks_found: server.blocksFound, workers }),
          signal: AbortSignal.timeout(8000),
        })
      } catch {}
    }
    setInterval(report, 60_000)
  }

  // Network mining stats (difficulty trend, hashrate trend, recent blocks) — pulled from HM's
  // one-source-of-truth endpoint every minute so the app and the site show identical numbers.
  let mining: unknown = null
  const miningUrl = env('HM_MINING_URL', 'https://rayyork.com/api/bch/mining')!
  const pullMining = async () => {
    try { const r = await fetch(miningUrl, { signal: AbortSignal.timeout(10000) }); if (r.ok) mining = await r.json() } catch {}
  }
  pullMining(); setInterval(pullMining, 60_000)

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
      }
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' })
      res.end(JSON.stringify(data))
      return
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
