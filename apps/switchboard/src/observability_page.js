/* Application-owned UI: passive projection plus explicitly authorized samples. */
'use strict';
(() => {
  function topologyScene(producers) {
    const nodes = new Map(), edges = new Map();
    const peer = id => { if (!nodes.has(id)) nodes.set(id, {id, kind:'peer'}); };
    for (const {node:from,stream,wire} of producers) {
      peer(from);
      for (const row of wire.rows || []) {
        const {connected,peer:to,path_kind,active_relay_url,paths} = row.observation;
        if (!connected) continue;
        peer(to);
        const relay = path_kind === 'relay' ? active_relay_url : null;
        if (path_kind !== 'direct' && !relay) continue;
        const selected = !relay && paths?.find(path => path.selected);
        const addresses = selected?.local_addr && selected.remote_addr
          ? [selected.local_addr, selected.remote_addr] : null;
        const id = JSON.stringify([from,to,relay,addresses]);
        if (!edges.has(id)) edges.set(id,{id,from,to,relay,observations:[]});
        edges.get(id).observations.push({stream,id:row.id,source:from,row});
        if (relay) nodes.set('relay:'+relay,{id:'relay:'+relay,kind:'relay',label:relay});
      }
    }
    const paths = [...edges.values()].sort((a,b)=>a.id.localeCompare(b.id));
    const bundles = new Map();
    for (const edge of paths) {
      const pair = JSON.stringify([edge.from,edge.to].sort());
      if (!bundles.has(pair)) bundles.set(pair,[]);
      bundles.get(pair).push(edge);
    }
    const sortedNodes = [...nodes.values()].sort((a,b)=>a.id.localeCompare(b.id));
    const peers = sortedNodes.filter(n=>n.kind==='peer'), relays = sortedNodes.filter(n=>n.kind==='relay');
    const root = peers.find(n=>producers.some(p=>p.node===n.id&&p.wire.capabilities?.echo)) || peers[0];
    const others = peers.filter(n=>n!==root);
    const nodeHeight=Math.max(42,...[...bundles.values()].map(rows=>rows.length*24+6));
    const rowHeight=nodeHeight+58, directGutter=relays.length?paths.filter(p=>!p.relay).length*24:0;
    const height=Math.max(160,Math.max(others.length,relays.length)*rowHeight+40)+directGutter, positions=new Map();
    if(root)positions.set(root.id,{x:120,y:(height+directGutter)/2});
    others.forEach((n,i)=>positions.set(n.id,{x:780,y:directGutter+(height-directGutter)*(i+.5)/others.length}));
    relays.forEach((n,i)=>positions.set(n.id,{x:450,y:directGutter+(height-directGutter)*(i+.5)/relays.length}));
    const route=(from,to,offset,gutter)=>{
      const a=positions.get(from),b=positions.get(to),sign=Math.sign(b.x-a.x);
      const x1=a.x+(sign||-1)*100,x2=b.x-(sign||1)*100,y1=a.y+offset,y2=b.y+offset;
      if(gutter!=null)return {d:`M ${x1} ${y1} H ${x1+sign*24} V ${gutter} H ${x2-sign*24} V ${y2} H ${x2}`,x:(x1+x2)/2,y:gutter};
      const bend=sign?(x1+x2)/2+offset:x1-32-Math.abs(offset);
      return {d:`M ${x1} ${y1} H ${bend} V ${y2} H ${x2}`,x:sign?(x1+bend)/2:bend,y:y1};
    };
    let directLane=0;
    for(const rows of bundles.values())rows.forEach((path,i)=>{
      const offset=(i-(rows.length-1)/2)*24;
      path.segments=path.relay
        ? [route(path.from,'relay:'+path.relay,offset),route('relay:'+path.relay,path.to,offset)]
        : [route(path.from,path.to,offset,relays.length?20+directLane++*24:null)];
    });
    return {nodes:sortedNodes,paths,positions,nodeHeight,width:900,height};
  }
  function samePathEcho(row) {
    const wire=row.observation, echo=wire.echo;
    return echo?.status==='ok' && echo.rtt_ns!=null && echo.generation===wire.generation && echo.path_epoch===wire.path_epoch;
  }
  function wireProjection(producers, target) {
    const rank = ({source,row}) => {
      const paired=samePathEcho(row), swim=row.observation.service_alpn==='swactor/swim/1';
      const freshEcho=paired && row.observation.echo.age_ns!=null && row.observation.echo.age_ns/1e6+(row.sample_age_ms || 0)<=8000;
      return (source.wire.stale || row.stale ? 0 : 16) + (freshEcho ? 8 : 0)
        + (swim && freshEcho ? 4 : 0) + (paired ? 2 : 0) + (swim ? 1 : 0);
    };
    const compare = (a,b) => rank(b)-rank(a) || a.source.stream.localeCompare(b.source.stream) || a.row.id.localeCompare(b.row.id);
    const operators=[];
    for(const source of producers) {
      if(source===target || source.wire.capabilities?.echo!==true)continue;
      for(const row of source.wire.rows || [])if(row.observation.connected && row.observation.peer===target.node)operators.push({source,row});
    }
    operators.sort(compare);
    const source=operators[0]?.source || target;
    const rows=(source.wire.rows || []).filter(row=>row.observation.connected && (source===target || row.observation.peer===target.node));
    const selected=rows.map(row=>({source,row})).sort(compare)[0]?.row || null;
    return {source,rows,selected,operator:source.wire.capabilities?.echo===true};
  }
  function sessionRows(producers, target) {
    const rows=[], seen=new Set();
    const ownOperator=target.wire.capabilities?.echo===true;
    for(const source of producers) {
      if(source.wire.capabilities?.echo!==true || (ownOperator && source.stream!==target.stream))continue;
      for(const row of source.sessions.rows || []) {
        if(row.observation.perspective!=='operator' || (!ownOperator && row.observation.target!==target.node))continue;
        const key=JSON.stringify([source.stream,row.id]);
        if(!seen.has(key)){seen.add(key);rows.push({source,row});}
      }
    }
    return rows;
  }
  function sessionSummary(rows) {
    const totals={}, rates={};
    for(const key of ['stdin_bytes','stdout_bytes','stderr_bytes']) {
      totals[key]=rows.length && rows.every(({row})=>Number.isFinite(row.observation[key]))
        ? rows.reduce((sum,{row})=>sum+row.observation[key],0) : null;
      rates[key]=rows.length && rows.every(({source,row})=>source.sessions.available && !source.sessions.stale && !row.stale && Number.isFinite(row.rates?.[key]))
        ? rows.reduce((sum,{row})=>sum+row.rates[key],0) : null;
    }
    return {totals,rates};
  }
  function fleetNames(snapshot) {
    const names=new Map();
    const nodes=snapshot.nodes || [...(snapshot.provisioning || []),...(snapshot.stale || []),...(snapshot.live || [])];
    for(const node of nodes)if(node.stream?.label)names.set(node.stream.node,node.stream.label);
    return names;
  }
  function familyWarnings(f) {
    return [
      !f.available?'Unavailable':f.stale?'Stale':null,
      f.incomplete?'Incomplete snapshot':null,
      f.coverage?.omitted?`${f.coverage.omitted} omitted`:null,
      f.coverage?.retention_omitted?`${f.coverage.retention_omitted} retention omissions`:null,
      f.coverage?.complete===false?'Partial coverage':null,
      f.publication_drops?`${f.publication_drops} drops`:null,
      f.error,
    ].filter(Boolean).join(' · ');
  }
  function trendPath(values) {
    const valid=values.filter(v=>v!=null && Number.isFinite(v));
    if(!valid.length)return '';
    const max=Math.max(...valid,1);
    let connected=false;
    return values.map((value,index)=>{
      if(value==null || !Number.isFinite(value)){connected=false;return '';}
      const point=`${index*300/Math.max(1,values.length-1)},${38-value/max*34}`;
      const command=connected?'L':'M';connected=true;return command+point;
    }).join(' ');
  }
  // Patch values in place: live updates must not replace controls, disclosures or reading position.
  function patchChildren(parent, next) {
    let cursor=parent.firstChild;
    for(const desired of [...next.childNodes]) {
      const key=desired.nodeType===1?desired.getAttribute('data-sb-key'):null;
      const matches=node=>node && node.nodeType===desired.nodeType && node.nodeName===desired.nodeName
        && (node.nodeType!==1 || node.getAttribute('data-sb-key')===key);
      let current=matches(cursor)?cursor:null;
      if(!current && key)current=[...parent.childNodes].find(matches);
      if(!current){current=desired.cloneNode(true);parent.insertBefore(current,cursor);}
      else {
        if(current!==cursor)parent.insertBefore(current,cursor);
        if(current.nodeType===1) {
          for(const attr of [...current.attributes])if(!desired.hasAttribute(attr.name) && attr.name!=='open')current.removeAttribute(attr.name);
          for(const attr of [...desired.attributes])if(attr.name!=='open' && !['value','checked','selected'].includes(attr.name) && current.getAttribute(attr.name)!==attr.value)current.setAttribute(attr.name,attr.value);
          if(!['INPUT','TEXTAREA','SELECT'].includes(current.nodeName))patchChildren(current,desired);
        } else if(current.nodeValue!==desired.nodeValue)current.nodeValue=desired.nodeValue;
      }
      cursor=current.nextSibling;
    }
    while(cursor){const nextSibling=cursor.nextSibling;cursor.remove();cursor=nextSibling;}
  }
  if (typeof module !== 'undefined' && module.exports) module.exports = {topologyScene,wireProjection,sessionRows,sessionSummary,fleetNames,familyWarnings,trendPath};
  if (typeof document === 'undefined') return;
  if (!['/', '/view/fleet', '/view/switchboard/topology'].includes(location.pathname)) return;
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const number = (value, digits=1) => value == null ? '—' : Number(value).toLocaleString(undefined,{maximumFractionDigits:digits});
  const ms = ns => ns == null ? '—' : number(ns/1e6,2) + ' ms';
  const rate = n => n == null ? '—' : number(n/1024) + ' KiB/s';
  const age = n => n == null ? 'unknown age' : number(n/1000) + 's ago';
  const bytes = n => n == null ? '—' : n<1024 ? number(n,0)+' B' : n<1048576 ? number(n/1024)+' KiB' : number(n/1048576)+' MiB';
  let data = {producers:[]}, fleet = null, selector = null, csrf = null, busy = false, detailBusy = false, names = new Map();
  let visit = null;
  const nodeLabel = id => names.get(id) || data.producers.find(p=>p.node===id)?.label || (id?.length>24?id.slice(0,8)+'…'+id.slice(-6):id || 'Unknown node');
  const nodeText = id => `<span title="${esc(id)}">${esc(nodeLabel(id))}</span>`;
  const metric = (label,value,note='') => `<div class="sb-metric" data-sb-key="${esc(label)}"><span>${esc(label)}</span><strong>${esc(value)}</strong>${note?`<small>${esc(note)}</small>`:''}</div>`;
  const warnings = (f,key='health') => `<div class="sb-warning" data-sb-key="${key}">${esc(familyWarnings(f))}</div>`;
  function updateMarkup(slot,html) {
    const template=document.createElement('template');template.innerHTML=html;
    const top=slot.scrollTop,left=slot.scrollLeft,dialogTop=dialog.scrollTop,focused=document.activeElement;
    patchChildren(slot,template.content);
    if(focused?.isConnected && document.activeElement!==focused)focused.focus({preventScroll:true});
    slot.scrollTop=top;slot.scrollLeft=left;dialog.scrollTop=dialogTop;
  }
  let authorization = {available:false, authorized:false};
  const activeSamples = new Map();
  const style = document.createElement('style');
  style.textContent = `.sb-vitals{margin-top:12px;padding-top:12px;border-top:1px solid var(--border);font:12px var(--mono)}
    .sb-vitals [role=button]{cursor:pointer;color:var(--cyan)}
    .sb-heading{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:0 0 10px}
    .sb-heading h2,.sb-heading h3{margin:0}
    .sb-panel{border:1px solid var(--border);padding:16px;margin-top:14px;border-radius:var(--r);background:var(--panel);color:var(--text);min-width:0}
    .sb-panel button,.sb-panel input,.sb-panel select,#sb-dialog>button{font:inherit;padding:7px 10px;background:var(--inset);color:var(--text);border:1px solid var(--border);border-radius:var(--r)}
    .sb-panel button,.sb-panel summary{cursor:pointer}.sb-panel button:disabled{opacity:.5;cursor:default}
    .sb-panel button:hover,#sb-dialog>button:hover{background:var(--panel-hover);border-color:var(--amber)}
    .sb-metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:8px;margin:10px 0}
    .sb-metric{padding:10px;background:var(--inset);border:1px solid var(--divider);min-width:0}
    .sb-metric>span,.sb-metric small{display:block;color:var(--muted);font-size:11px}
    .sb-metric strong{display:block;font:600 17px var(--mono);color:var(--amber);margin-top:5px}
    .sb-vitals .sb-metrics{grid-template-columns:repeat(2,minmax(0,1fr));gap:5px}
    .sb-vitals .sb-metric{padding:7px}.sb-vitals .sb-metric strong{font-size:13px}
    .sb-context{color:var(--muted);font-size:12px;margin:8px 0}.sb-warning{color:var(--amber);font-size:12px;margin:8px 0}.sb-warning:empty{display:none}
    .sb-panel details{margin-top:12px}.sb-panel summary{color:var(--muted);padding:6px 0}
    .sb-panel form{display:flex;align-items:end;gap:10px;flex-wrap:wrap;margin:12px 0}.sb-panel form label{display:grid;gap:4px;font-size:12px;color:var(--muted)}.sb-panel input{width:110px}
    .sb-table-wrap{overflow:auto}.sb-panel table{width:100%;font:12px var(--mono);border-collapse:collapse}
    .sb-panel th{color:var(--muted);font-weight:400}.sb-panel th,.sb-panel td{text-align:left;padding:10px 8px;border-bottom:1px solid var(--divider);white-space:nowrap}
    .sb-panel td small{display:block;color:var(--muted);margin-top:4px}.sb-panel pre{white-space:pre-wrap;overflow-wrap:anywhere}
    .sb-panel dl{display:grid;grid-template-columns:minmax(110px,1fr) 3fr;gap:6px;font:12px var(--mono);overflow-wrap:anywhere}.sb-panel dd{margin:0}.sb-panel dt,.sb-panel .muted{color:var(--muted)}
    .sb-connection{border-top:1px solid var(--divider);padding:14px 0}.sb-connection h3{font-size:14px}
    .sb-trend{width:100%;height:42px;display:block;color:var(--cyan)}.sb-trend path{fill:none;stroke:currentColor;stroke-width:2;vector-effect:non-scaling-stroke}
    #sb-dialog{max-width:1100px;width:90vw;max-height:85vh;overflow:auto;background:var(--panel);color:var(--text);border:1px solid var(--border)}
    #sb-dialog::backdrop{background:rgba(0,0,0,.65)}#sb-dialog>button{position:sticky;top:0;z-index:1;float:right}
    #sb-graph{display:block;width:100%;max-width:900px;height:auto;margin:0 auto}
    #sb-graph text{fill:var(--text);font:12px var(--mono)}#sb-graph [role=button]{cursor:pointer}
    #sb-graph .sb-edge{stroke:var(--cyan);stroke-width:1.25;fill:none;pointer-events:none;vector-effect:non-scaling-stroke;marker-end:url(#sb-arrow)}
    #sb-graph .sb-edge-hit{stroke:transparent;stroke-width:12;fill:none;pointer-events:stroke}
    #sb-graph .sb-arrow{fill:var(--cyan)}
    #sb-graph .sb-node-box{fill:var(--panel);stroke:var(--border);stroke-width:1}
    #sb-graph .sb-relay-box{stroke:var(--amber)}
    #sb-graph .sb-edge-label{fill:var(--muted);font-size:10px}
    #sb-graph .sb-edge-label-bg{fill:var(--panel)}
    :is(.sb-panel,#sb-dialog) :is(button,input,select,summary,[role=button]):focus-visible,#sb-graph [role=button]:focus-visible{outline:2px solid var(--cyan);outline-offset:2px}`;
  document.head.append(style);
  const dialog = document.createElement('dialog'); dialog.id = 'sb-dialog';
  dialog.innerHTML = '<button data-sb-close>Close</button><div id="sb-detail-error" class="sb-warning" role="status"></div><div id="sb-detail" class="sb-panel"></div>';
  document.body.append(dialog);
  dialog.addEventListener('close', () => { selector = null; });
  const producer = stream => data.producers.find(p => p.stream === stream);
  function chosenRows(selection) {
    const rows = [];
    for (const p of data.producers) for (const row of p.wire.rows || []) {
      const wire = row.observation;
      if (selection.stream && selection.stream !== p.stream) continue;
      if (selection.peer && selection.peer !== p.node && selection.peer !== wire.peer) continue;
      if (selection.relay && selection.relay !== wire.active_relay_url) continue;
      if (selection.ids && !selection.ids.some(ref => ref.stream === p.stream && ref.id === row.id)) continue;
      rows.push({source:p,row});
    }
    return selection.preferredSource ? rows.sort((a,b)=>Number(b.source.stream===selection.preferredSource)-Number(a.source.stream===selection.preferredSource)) : rows;
  }
  function wireSummary(projection) {
    const {source,rows,selected,operator}=projection;
    // One source perspective only: never add both endpoint reports or average RTTs.
    const total = key => source.wire.available && !source.wire.stale && rows.length && rows.every(r => !r.stale && r.rates?.[key] != null) ? rows.reduce((sum,r) => sum+r.rates[key],0) : null;
    const wire=selected?.observation, echo=wire?.echo;
    return `<div class="sb-metrics">${metric('Path RTT',ms(wire?.path_rtt_ns))}${metric('Echo RTT',ms(selected&&samePathEcho(selected)?echo.rtt_ns:null),echo?.age_ns==null?'':age(echo.age_ns/1e6+(selected.sample_age_ms||0)))}${metric('Download',rate(total('rx_bytes')))}${metric('Upload',rate(total('tx_bytes')))}</div><div class="sb-context">${operator?'Operator':'Local'} · ${nodeText(source.node)}${wire?' · '+esc(wire.path_kind):''} · ${rows.length} connections</div>${warnings({...source.wire,stale:source.wire.stale || selected?.stale},'wire-health')}`;
  }
  const expandedFleetWire=new Set();
  function decorateFleet() {
    if (!fleet) return;
    for(const stream of expandedFleetWire)if(!producer(stream))expandedFleetWire.delete(stream);
    for (const card of document.querySelectorAll('a.node-card[data-stream]')) {
      const p = producer(card.dataset.stream); if (!p) continue;
      let slot = card.querySelector('.sb-vitals');
      if (!slot) { slot = document.createElement('div'); slot.className='sb-vitals'; card.append(slot); }
      const projection=wireProjection(data.producers,p), sessions=sessionRows(data.producers,p);
      const html = `<details data-sb-key="fleet-wire"><summary data-sb-toggle>Wire vitals</summary>${wireSummary(projection)}<div class="sb-heading"><span role="button" tabindex="0" data-sb-wire="${esc(p.stream)}">Connections</span><span role="button" tabindex="0" data-sb-sessions="${esc(p.stream)}">Sessions ${sessions.length}</span></div></details>`;
      updateMarkup(slot,html);
      slot.querySelector('details').open=expandedFleetWire.has(p.stream);
    }
    const p = producer(fleet.stream);
    if (p) {
      const host = document.querySelector('.node-view');
      if (host) {
        let slot = host.querySelector('#sb-node');
        if (!slot) { slot=document.createElement('section');slot.id='sb-node';slot.className='sb-panel';host.append(slot); }
        const sessions=sessionRows(data.producers,p),summary=sessionSummary(sessions);
        const sources=[...new Map(sessions.map(({source})=>[source.stream,source])).values()];
        const trafficHtml=sessions.length?`<div class="sb-context">Observed sessions · retained roster</div><div class="sb-metrics">${metric('Session in',rate(summary.rates.stdin_bytes),bytes(summary.totals.stdin_bytes)+' observed')}${metric('Session out',rate(summary.rates.stdout_bytes),bytes(summary.totals.stdout_bytes)+' observed')}${metric('Stderr',rate(summary.rates.stderr_bytes),bytes(summary.totals.stderr_bytes)+' observed')}</div><div class="sb-warning">${sessions.some(({row})=>row.stale)?'Stale session observations':''}</div>${sources.map(source=>`<div data-sb-key="${esc(source.stream)}">${familyWarnings(source.sessions)?`<div class="sb-context">${nodeText(source.node)}</div>${warnings(source.sessions)}`:''}</div>`).join('')}`:'<div class="sb-context">No observed sessions</div>';
        const projection=wireProjection(data.producers,p);
        const operators=p.wire.capabilities?.echo===true?[p]:sources;
        const html = `<div class="sb-heading"><h2>Wire vitals</h2><button data-sb-wire="${esc(p.stream)}">Connections</button></div>${wireSummary(projection)}<div class="sb-heading"><h3>Session I/O</h3><button data-sb-sessions="${esc(p.stream)}">Sessions ${sessions.length}</button></div>${trafficHtml}<details data-sb-key="node-details"><summary>Details</summary><p>Session totals cover the retained operator-observed roster, not lifetime traffic. Session in is sent to the target; session out is received from it.</p><p>${esc(data.traffic_semantics)}</p>${fields({source:projection.source.node,wire:projection.source.wire})}${operators.map(source=>`<h3>${nodeText(source.node)} · lifetime traffic, all targets</h3>${fields(source.traffic)}`).join('')}</details>`;
        if (slot.dataset.stream !== p.stream || !slot.querySelector('#sb-node-sample')) {
          slot.innerHTML='<div data-sb-node-numbers></div><div id="sb-node-sample"></div>';
          slot.dataset.stream=p.stream;renderSampleControls(slot.querySelector('#sb-node-sample'),p.node);
        }
        const numbers=slot.querySelector('[data-sb-node-numbers]');
        updateMarkup(numbers,html);
      }
    }
  }
  function renderSampleControls(slot, peer) {
    if (!slot) return;
    slot.innerHTML = `<h3>Wire sample</h3><div data-sb-auth></div><form data-sb-sample="${esc(peer)}"><label>Kind <select name="kind"><option>echo</option><option>upload</option><option>download</option></select></label><label>Duration (ms) <input name="duration_ms" type="number" min="1" max="5000" value="2000"></label><label>Bytes <input name="bytes" type="number" min="0" max="1048576" value="262144"></label><button type="submit">Run sample</button></form><details><summary>Details</summary><p>Explicit daemon measurement; no shell command or trace. At most 5 seconds / 1 MiB, one per peer, two globally. Leaving the browser does not extend the deadline.</p></details><div data-sb-result="${esc(peer)}" aria-live="polite"></div>`;
    renderAuthorization(); renderResults();
  }
  function renderAuthorization() {
    for (const slot of document.querySelectorAll('[data-sb-auth]')) {
      const html = !authorization.available ? `<div class="sb-warning">${esc(authorization.reason || 'Sample authorization unavailable')}</div>` : authorization.authorized ? '<div class="sb-context">Samples enabled</div>' : '<button type="button" data-sb-authorize>Enable samples</button>';
      updateMarkup(slot,html);
    }
    for (const form of document.querySelectorAll('[data-sb-sample]')) form.querySelector('button').disabled = !authorization.authorized;
  }
  async function auth(signal) {
    try { const response=await fetch('/api/switchboard/authorization',{signal}); authorization=await response.json();csrf=authorization.csrf_token || null; }
    catch { if(signal.aborted)return;authorization={available:false,authorized:false,reason:'Authorization endpoint unreachable'};csrf=null; }
    renderAuthorization();
  }
  async function request(url, method, body, headers={}, signal) {
    const response=await fetch(url,{method,signal,credentials:'same-origin',headers:{'Content-Type':'application/json',...(csrf?{'X-Switchboard-CSRF':csrf}:{}),...headers},...(body?{body:JSON.stringify(body)}:{})});
    const text=await response.text();
    let value; try {value=JSON.parse(text);} catch {value={error:text};}
    if (!response.ok) throw new Error(value.error || value.message || `${response.status} ${response.statusText}`);
    return value;
  }
  function renderResults() {
    for (const slot of document.querySelectorAll('[data-sb-result]')) {
      const samples=[...activeSamples.values()].filter(s=>s.peer===slot.dataset.sbResult);
      updateMarkup(slot,samples.map(s=>`<section data-sb-key="${esc(s.id)}"><div class="sb-heading"><strong>${esc(s.kind)} · ${esc(s.state)}</strong>${s.state==='running'?`<button data-sb-cancel="${esc(s.id)}">Cancel</button>`:''}</div><div class="sb-metrics">${metric('Transferred',bytes(s.completed_bytes))}${metric('Elapsed',ms(s.elapsed_ns))}${s.kind==='echo'?metric('Echo RTT',ms(s.rtt_ns)):metric(s.kind==='download'?'Download':'Upload',s.elapsed_ns>0?rate(s.completed_bytes*1e9/s.elapsed_ns):'—')}</div>${s.error?`<div class="sb-warning">${esc(s.error)}</div>`:''}</section>`).join(''));
    }
  }
  function fields(value) { return `<dl>${Object.entries(value || {}).map(([key,v])=>`<dt>${esc(key)}</dt><dd>${v == null?'unavailable':typeof v==='object'?`<pre>${esc(JSON.stringify(v,null,2))}</pre>`:esc(v)}</dd>`).join('')}</dl>`; }
  function trend(row) {
    const values=(row.trend || []).map(point=>point.path_rtt_ns);
    const path=trendPath(values);
    return `<div class="sb-context">Path RTT history</div>${path?`<svg class="sb-trend" viewBox="0 0 300 42" preserveAspectRatio="none" role="img" aria-label="Path RTT history, ${values.length} samples"><title>Path RTT over the retained observation window; gaps mean unavailable data</title><path d="${path}"/></svg>`:'<div class="sb-context">No history yet</div>'}`;
  }
  async function show(selection) {
    selector=selection;document.getElementById('sb-detail').replaceChildren();document.getElementById('sb-detail-error').textContent='';
    if (!dialog.open) dialog.showModal();dialog.scrollTop=0;await refreshDetail();
  }
  async function fetchDetails(signal, family, references, id) {
    const sources = new Map();
    for (const {source,row} of references) {
      if (!source) continue;
      if (!sources.has(source)) sources.set(source,new Set());
      sources.get(source).add(row.id);
    }
    return Promise.all([...sources].map(async ([source,ids])=>{
      const query = new URLSearchParams({stream:source.stream,family});
      if (id) query.set('id',id);
      const response = await window.dashboardSnapshot('/api/view/switchboard/observability/detail?'+query,signal);
      if (!response.ok) throw new Error(family==='sessions'?'Session observation expired':'Wire observations unavailable');
      const detail = await response.json();
      detail.rows = detail.rows.filter(row=>ids.has(row.id));
      return {source,detail};
    }));
  }
  async function refreshDetail(signal = visit) {
    if (!signal || signal.aborted || !selector || detailBusy) return;
    detailBusy=true;
    const selection=selector;
    try {
      const slot=document.getElementById('sb-detail');
      if (selection.family==='sessions') {
        let references;
        if(selection.id)references=[{source:producer(selection.stream),row:{id:selection.id}}];
        else {
          const target=producer(selection.ownerStream);
          references=target?sessionRows(data.producers,target):[];
        }
        const details=await fetchDetails(signal,'sessions',references,selection.id);
        if(signal.aborted||selector!==selection)return;
        const sessionTable=details.map(({source,detail})=>detail.rows.map(r=>{
          const s=r.observation;
          return `<tr data-sb-key="${esc(JSON.stringify([source.stream,r.id]))}"><td><button data-sb-session="${esc(r.id)}" data-sb-stream="${esc(source.stream)}" title="${esc(s.target)}">${esc(nodeLabel(s.target))}</button><small>${esc(s.mode)} · via ${nodeText(source.node)}</small></td><td>${esc(s.state)}${r.stale?' <span class="sb-warning">Stale</span>':''}</td><td>${rate(r.rates?.stdin_bytes)}<small>${bytes(s.stdin_bytes)} total</small></td><td>${rate(r.rates?.stdout_bytes)}<small>${bytes(s.stdout_bytes)} total</small></td><td>${rate(r.rates?.stderr_bytes)}<small>${bytes(s.stderr_bytes)} total</small></td><td>${ms(s.idle_ns)}</td></tr>`;
        }).join('')).join('');
        const selected=selection.id?details[0]?.detail.rows[0]:null;
        updateMarkup(slot,`<h2>Session I/O</h2><div class="sb-context">Session in → target · Session out ← target</div><div data-sb-key="session-health">${details.map(({source,detail})=>`<div data-sb-key="${esc(source.stream)}">${familyWarnings(detail)?`<div class="sb-context">${nodeText(source.node)}</div>${warnings(detail)}`:''}</div>`).join('')}</div><div class="sb-table-wrap"><table><thead><tr><th>Target</th><th>State</th><th>Session in</th><th>Session out</th><th>Stderr</th><th>Idle</th></tr></thead><tbody>${sessionTable}</tbody></table></div>${sessionTable?'':'<div class="sb-context">No operator-observed sessions</div>'}${selected?`<div class="sb-metrics">${metric('Startup',ms(selected.observation.startup_ready_ns))}${metric('Response latency',ms(selected.observation.last_response_latency_ns))}</div>`:''}<details data-sb-key="session-details"><summary>Details</summary><p>Only operator forwarding observations are listed, once per source/session. Uncorrelated terminal output has no invented response latency.</p>${details.map(({source,detail})=>`<h3>${nodeText(source.node)}</h3>${fields(detail)}`).join('')}</details>`);
      } else {
        const rows=chosenRows(selection);
        const details=await fetchDetails(signal,'wire',rows);
        if(signal.aborted||selector!==selection)return;
        let numbers=slot.querySelector('[data-sb-numbers]');
        if(!numbers){slot.innerHTML='<div data-sb-numbers></div><div data-sb-sample-host></div>';numbers=slot.querySelector('[data-sb-numbers]');}
        updateMarkup(numbers,`<h2>${selection.relay?'Relay paths':'Wire vitals'}</h2><div class="sb-context">${selection.relay?esc(selection.relay):selection.peer?nodeText(selection.peer):''}</div>${details.some(({detail})=>detail.rows.length)?'':'<div class="sb-context">No current observed paths</div>'}${details.map(({source:p,detail})=>`<section data-sb-key="${esc(p.stream)}">${warnings(detail)}${detail.rows.map(r=>{
          const w=r.observation,e=w.echo||{},paired=samePathEcho(r);
          const delta=paired&&w.path_rtt_ns!=null?(e.rtt_ns-w.path_rtt_ns)/1e6:null;
          const service=w.service_alpn==='swactor/swim/1'?'Daemon':w.service_alpn==='swactor/shell/1'||w.service_alpn==='swactor/shell/2'?'Shell':w.service_alpn==='swactor/telemetry/1'?'Telemetry':'Connection';
          return `<section class="sb-connection" data-sb-key="${esc(r.id)}"><div class="sb-heading"><h3>${nodeText(p.node)} → ${nodeText(w.peer)}</h3><span class="sb-context">${esc(service)} · ${esc(w.path_kind)}</span></div><div class="sb-warning" data-sb-key="row-health">${r.stale?'Stale observation · ':''}${!w.connected?'Disconnected · ':''}${e.status && e.status!=='ok'?'Echo '+esc(e.status):''}${e.status==='ok'&&!paired?'Echo belongs to a previous path':''}${r.rates?.loss_ratio>0?' · Loss '+number(100*r.rates.loss_ratio,3)+'%':''}</div><div class="sb-metrics">${metric('Path RTT',ms(w.path_rtt_ns))}${metric('Echo RTT',ms(paired?e.rtt_ns:null),paired?age(e.age_ns==null?null:e.age_ns/1e6+(r.sample_age_ms||0)):'')}${metric('Download',rate(r.rates?.rx_bytes),'to '+nodeLabel(p.node))}${metric('Upload',rate(r.rates?.tx_bytes),'from '+nodeLabel(p.node))}</div>${trend(r)}<details data-sb-key="connection-details"><summary>Details</summary><div class="sb-metrics">${metric('Echo − path',delta==null?'—':number(delta,2)+' ms')}${metric('Interval loss',r.rates?.loss_ratio==null?'—':number(100*r.rates.loss_ratio,3)+'%')}</div><p>The signed RTT gap compares the same connection generation and path epoch, is not daemon CPU time, and may be negative. End-to-end RTT is not assigned to relay hops. Download/upload are measured at ${nodeText(p.node)}.</p>${fields(r)}</details></section>`;
        }).join('')}</section>`).join('')}`);
        const target=selection.peer || rows[0]?.row.observation.peer;
        const host=slot.querySelector('[data-sb-sample-host]');
        if(target && host.dataset.peer!==target){host.dataset.peer=target;renderSampleControls(host,target);}
      }
      document.getElementById('sb-detail-error').textContent='';
    } catch(error) { if(!signal.aborted && selector===selection) document.getElementById('sb-detail-error').textContent=error.message; }
    finally {detailBusy=false;}
  }
  function drawTopology() {
    const slot=document.getElementById('sb-topology');if(!slot)return;
    const graph=topologyScene(data.producers);
    const pathMarkup=segment=>`<path class="sb-edge-hit" d="${segment.d}"/><path class="sb-edge" d="${segment.d}"/>`;
    const html=`<div class="sb-heading"><strong>${graph.nodes.filter(n=>n.kind==='peer').length} nodes</strong><span class="sb-context">Arrows show observation direction · click for details</span></div><div class="sb-warning">${data.retention_evictions?`${data.retention_evictions} retention evictions`:''}</div><svg id="sb-graph" viewBox="0 0 ${graph.width} ${graph.height}" role="img" aria-label="Directed observed transport topology"><defs><marker id="sb-arrow" viewBox="0 0 8 8" refX="8" refY="4" markerWidth="7" markerHeight="7" markerUnits="userSpaceOnUse" orient="auto"><path class="sb-arrow" d="M 0 0 L 8 4 L 0 8 Z"/></marker></defs>${graph.paths.map((path,index)=>{
      const segment=path.segments[0],observation=path.observations[0].row;
      const label=`${ms(observation.observation.path_rtt_ns)}${path.observations.some(o=>o.row.stale)?' · stale':''}`,labelWidth=label.length*6+12;
      return `<g role="button" tabindex="0" data-sb-key="${esc(path.id)}" data-sb-path="${index}" aria-label="${esc(nodeLabel(path.from))} to ${esc(nodeLabel(path.to))} path details">${path.segments.map(pathMarkup).join('')}<rect class="sb-edge-label-bg" x="${segment.x-labelWidth/2}" y="${segment.y-18}" width="${labelWidth}" height="14"/><text class="sb-edge-label" x="${segment.x}" y="${segment.y-7}" text-anchor="middle">${esc(label)}</text><title>${esc(nodeLabel(path.from))} → ${esc(nodeLabel(path.to))} · end-to-end RTT, measured at source</title></g>`;
    }).join('')}${graph.nodes.map((node,index)=>{
      const p=graph.positions.get(node.id),label=node.kind==='relay'?node.label:nodeLabel(node.id);
      return `<g role="button" tabindex="0" data-sb-key="${esc(node.id)}" data-sb-graph-node="${index}" aria-label="${esc(label)} details"><rect class="sb-node-box${node.kind==='relay'?' sb-relay-box':''}" x="${p.x-100}" y="${p.y-graph.nodeHeight/2}" width="200" height="${graph.nodeHeight}"/><text x="${p.x}" y="${p.y+4}" text-anchor="middle">${esc(label.length>25?label.slice(0,22)+'…':label)}</text><title>${esc(label)} · ${esc(node.id)}</title></g>`;
    }).join('')}</svg><details data-sb-key="topology-details"><summary>Details</summary><p>Each arrow represents a source's observation of a path to its peer, not one-way latency. Reverse observations stay separate. Labels are end-to-end RTT; relay hops receive no invented RTT. Only observed active paths are shown.</p></details>`;
    updateMarkup(slot,html);
    slot.graph=graph;
  }
  async function refresh(signal) {
    if(busy)return;busy=true;
    try {
      const response=await window.dashboardSnapshot('/api/view/switchboard/observability',signal);if(!response.ok)throw new Error('Observations unavailable');
      data=await response.json();if(signal.aborted)return;decorateFleet();drawTopology();await refreshDetail(signal);
      for(const [id,sample] of activeSamples)if(sample.state==='running'){
        if(signal.aborted)return;
        try{activeSamples.set(id,await request('/api/switchboard/wire-samples/'+encodeURIComponent(id),'GET',undefined,{},signal));}catch(error){if(signal.aborted)return;activeSamples.set(id,{...sample,state:'unavailable',error:error.message});}
      }
      renderResults();
      const status=document.getElementById('sb-status');if(status)status.textContent='Live';
    }catch(error){if(!signal.aborted){const status=document.getElementById('sb-status');if(status)status.textContent=error.message;}}
    finally{busy=false;}
  }
  document.addEventListener('click',async event=>{
    const disclosure=event.target.closest('[data-sb-toggle]');
    if(disclosure){
      event.preventDefault();event.stopPropagation();
      const details=disclosure.parentElement,stream=disclosure.closest('[data-stream]').dataset.stream;
      details.open=!details.open;
      if(details.open)expandedFleetWire.add(stream);else expandedFleetWire.delete(stream);
      return;
    }
    const target=event.target.closest('[data-sb-wire],[data-sb-sessions],[data-sb-session],[data-sb-graph-node],[data-sb-path],[data-sb-close],[data-sb-cancel],[data-sb-authorize]');if(!target)return;
    event.preventDefault();event.stopPropagation();
    if(target.hasAttribute('data-sb-close')){dialog.close();return;}
    if(target.hasAttribute('data-sb-authorize')){
      target.disabled=true;
      try{authorization=await request('/api/switchboard/authorization','POST',{}, {'X-Switchboard-Authorize':'1'});csrf=authorization.csrf_token||null;renderAuthorization();}
      catch(error){let errorSlot=target.parentElement.querySelector('[data-sb-error]');if(!errorSlot){errorSlot=document.createElement('div');errorSlot.dataset.sbError='';errorSlot.className='sb-warning';target.after(errorSlot);}errorSlot.textContent=error.message;target.disabled=false;}
      return;
    }
    if(target.hasAttribute('data-sb-wire')){
      const node=producer(target.dataset.sbWire);
      if(node)return show({peer:node.node,preferredSource:wireProjection(data.producers,node).source.stream});
      return;
    }
    if(target.hasAttribute('data-sb-sessions'))return show({family:'sessions',ownerStream:target.dataset.sbSessions});
    if(target.hasAttribute('data-sb-session'))return show({family:'sessions',stream:target.dataset.sbStream,id:target.dataset.sbSession});
    const graph=document.getElementById('sb-topology')?.graph;
    if(target.hasAttribute('data-sb-graph-node')){const node=graph.nodes[Number(target.dataset.sbGraphNode)];return show(node.kind==='relay'?{relay:node.label}:{peer:node.id});}
    if(target.hasAttribute('data-sb-path'))return show({ids:graph.paths[Number(target.dataset.sbPath)].observations.map(o=>({stream:o.stream,id:o.id}))});
    if(target.hasAttribute('data-sb-cancel')){try{const sample=await request('/api/switchboard/wire-samples/'+encodeURIComponent(target.dataset.sbCancel),'DELETE');activeSamples.set(sample.id,sample);renderResults();}catch(error){target.insertAdjacentText('afterend',error.message);}}
  },true);
  document.addEventListener('keydown',event=>{if((event.key==='Enter'||event.key===' ')&&event.target.matches('[role=button][data-sb-wire],[role=button][data-sb-sessions],[data-sb-graph-node],[data-sb-path]')){event.preventDefault();event.target.dispatchEvent(new MouseEvent('click',{bubbles:true}));}});
  document.addEventListener('submit',async event=>{
    const form=event.target;if(!form.matches('[data-sb-sample]'))return;event.preventDefault();
    const button=form.querySelector('button');button.disabled=true;
    try{
      const values=new FormData(form);
      const sample=await request('/api/switchboard/wire-samples','POST',{peer:form.dataset.sbSample,kind:String(values.get('kind')),duration_ms:Number(values.get('duration_ms')),bytes:Number(values.get('bytes'))});
      activeSamples.set(sample.id,sample);while(activeSamples.size>32)activeSamples.delete(activeSamples.keys().next().value);renderResults();
    }catch(error){let errorSlot=form.querySelector('[data-sb-error]');if(!errorSlot){errorSlot=document.createElement('p');errorSlot.dataset.sbError='';form.append(errorSlot);}errorSlot.textContent=error.message;}
    finally{button.disabled=false;renderAuthorization();}
  });
  window.addEventListener('dashboard-fleet-render',event=>{fleet=event.detail;names=fleetNames(fleet.snapshot || fleet);decorateFleet();});
  if(location.pathname==='/'||location.pathname==='/view/fleet')fleet={stream:new URLSearchParams(location.search).get('stream')};
  window.dashboardWhileVisible(signal=>{
    visit=signal;auth(signal);refresh(signal);
    const observations=setInterval(()=>refresh(signal),1000), authorization=setInterval(()=>auth(signal),30000);
    signal.addEventListener('abort',()=>{visit=null;clearInterval(observations);clearInterval(authorization);},{once:true});
  });
})();
