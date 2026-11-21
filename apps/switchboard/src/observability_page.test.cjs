const test = require('node:test');
const assert = require('node:assert/strict');
const {topologyScene,wireProjection,sessionRows,sessionSummary,fleetNames,familyWarnings,trendPath} = require('./observability_page.js');
const observation = (peer, kind, relay, id='connection') => ({id,observation:{peer,connected:true,path_kind:kind,active_relay_url:relay}});
const producer = (node, rows) => ({node,stream:node+'#1',wire:{rows}});
test('unknown paths never use advertised relays; migration replaces current relay entity', () => {
  assert.equal(topologyScene([producer('a',[observation('b','unknown','https://home.example/')])]).paths.length,0);
  const graph=topologyScene([producer('a',[observation('b','direct',null)])]);
  assert.equal(graph.nodes.filter(n=>n.kind==='relay').length,0);
  assert.equal(graph.paths[0].relay,null);
});
test('multiple relays remain distinct while multiple local connections remain in path detail', () => {
  const graph=topologyScene([producer('a',[observation('b','relay','https://one/','1'),observation('b','relay','https://two/','2'),observation('b','relay','https://one/','3')])]);
  assert.equal(graph.paths.length,2);
  assert.equal(graph.nodes.filter(n=>n.kind==='relay').length,2);
  assert.equal(graph.paths[0].observations.length,2);
});
test('distinct selected addresses keep same-direction connections on separate edges', () => {
  const direct = (peer,local,remote,id) => {
    const row=observation(peer,'direct',null,id);
    row.observation.paths=[{selected:true,local_addr:local,remote_addr:remote}];
    return row;
  };
  const graph=topologyScene([producer('a',[direct('b','a:1','b:1','one'),direct('b','a:2','b:2','two'),direct('b','a:1','b:1','three')])]);
  assert.deepEqual(graph.paths.map(p=>p.observations.map(o=>o.id)),[['one','three'],['two']]);
});
test('directed scene keeps reverse reports separate and routes to node boundaries', () => {
  const a=producer('a',[observation('b','direct',null,'one'),observation('b','direct',null,'two')]);
  const b=producer('b',[observation('a','direct',null,'reverse')]);
  const scene=topologyScene([a,b]);
  assert.deepEqual(scene.paths.map(p=>[p.from,p.to,p.observations.length]),[['a','b',2],['b','a',1]]);
  const forward=scene.paths.find(p=>p.from==='a'),reverse=scene.paths.find(p=>p.from==='b');
  assert.notEqual(forward.segments[0].y,reverse.segments[0].y);
  assert.match(forward.segments[0].d,/^M 220 .* H 680$/);
  assert.match(reverse.segments[0].d,/^M 680 .* H 220$/);
  for(const path of scene.paths)assert.ok(path.observations.every(ref=>ref.source===path.from));
  assert.deepEqual(topologyScene([b,a]).paths.map(p=>p.segments),scene.paths.map(p=>p.segments));
  assert.deepEqual(topologyScene([a]).paths.map(p=>[p.from,p.to]),[['a','b']]);
});
test('relay routes stay directional and direct routes bypass relay labels', () => {
  const scene=topologyScene([producer('a',[observation('b','relay','https://relay/'),observation('b','direct',null,'direct')]),producer('b',[observation('a','relay','https://relay/')])]);
  const relayed=scene.paths.filter(p=>p.relay),direct=scene.paths.find(p=>!p.relay);
  assert.equal(relayed.length,2);
  assert.equal(scene.nodes.filter(n=>n.kind==='relay').length,1);
  for(const path of relayed)assert.equal(path.segments.length,2);
  const relay=scene.positions.get('relay:https://relay/');
  assert.ok(direct.segments[0].y<relay.y-scene.nodeHeight/2);
  assert.ok(relayed.every(p=>p.observations.every(ref=>ref.source===p.from)));
});
const source = (node,operator,connections=[],sessions=[]) => ({
  node,stream:node+'#1',wire:{available:true,stale:false,capabilities:{echo:operator},rows:connections},
  sessions:{rows:sessions},
});
const connection = (id,peer,service,rate,paired=false) => ({
  id,stale:false,sample_age_ms:0,rates:{rx_bytes:rate,tx_bytes:rate},
  observation:{peer,connected:true,service_alpn:service,generation:1,path_epoch:2,path_kind:'direct',path_rtt_ns:10,
    echo:{status:paired?'ok':'unavailable',generation:1,path_epoch:2,age_ns:1_000_000,rtt_ns:paired?20:null}},
});
test('member glance selects one operator daemon RTT pair without summing endpoint reports', () => {
  const local=source('member',false,[connection('reverse','operator','swactor/swim/1',900)]);
  const daemon=connection('daemon','member','swactor/swim/1',10,true);
  const shell=connection('shell','member','swactor/shell/1',20);
  const operator=source('operator',true,[shell,daemon,connection('other','unrelated','swactor/swim/1',400,true)]);
  const projection=wireProjection([local,operator],local);
  assert.equal(projection.source,operator);
  assert.equal(projection.selected,daemon);
  assert.equal(projection.operator,true);
  assert.deepEqual(projection.rows,[shell,daemon]);
  assert.equal(projection.rows.reduce((sum,row)=>sum+row.rates.rx_bytes,0),30);
});
test('missing operator evidence falls back explicitly to local source; stale operators stay labeled', () => {
  const member=source('member',false,[connection('local','operator','daemon',1)]);
  const unauthenticated=source('other',false,[connection('wrong','member','daemon',100,true)]);
  assert.equal(wireProjection([member,unauthenticated],member).source,member);
  const stale=source('operator',true,[connection('old','member','daemon',2,true)]);
  stale.wire.stale=true;stale.wire.rows[0].stale=true;
  const projection=wireProjection([member,stale],member);
  assert.equal(projection.source,stale);
  assert.equal(projection.source.wire.stale,true);
});
test('member session roster joins target rows and retains owning stream for detail without endpoint duplication', () => {
  const session=(id,target,perspective='operator')=>({id,observation:{target,perspective,stdin_bytes:10}});
  const one=session('one','member'), two=session('two','other');
  const operator=source('operator',true,[],[one,two,one]);
  const member=source('member',false,[],[session('one','member','target')]);
  const all=[member,operator];
  assert.deepEqual(sessionRows(all,member),[{source:operator,row:one}]);
  assert.deepEqual(sessionRows(all,operator),[{source:operator,row:one},{source:operator,row:two}]);
  assert.equal(sessionRows(all,member)[0].source.stream,'operator#1');
});
test('fresh same-epoch swim echo wins, with other same-path daemon service as fallback', () => {
  const member=source('member',false);
  const swim=connection('swim','member','swactor/swim/1',1,true);
  const telemetry=connection('telemetry','member','swactor/telemetry/1',2,true);
  const operator=source('operator',true,[telemetry,swim]);
  assert.equal(wireProjection([operator,member],member).selected,swim);
  swim.observation.echo.path_epoch=1;
  assert.equal(wireProjection([operator,member],member).selected,telemetry);
  swim.observation.echo.path_epoch=2;swim.observation.echo.age_ns=20_000_000_000;
  assert.equal(wireProjection([operator,member],member).selected,telemetry);
});
test('fleet names come from labels, with live labels taking precedence over old lifetimes', () => {
  const old={stream:{node:'public-key',label:'old-name'}};
  const live={stream:{node:'public-key',label:'thinkpad'}};
  assert.equal(fleetNames({stale:[old],live:[live]}).get('public-key'),'thinkpad');
  assert.equal(fleetNames({nodes:[live]}).get('public-key'),'thinkpad');
  assert.equal(fleetNames({nodes:[{stream:{node:'unnamed'}}]}).has('unnamed'),false);
});
test('healthy observations omit zero counters, exceptional coverage and drops stay visible', () => {
  const healthy={available:true,stale:false,incomplete:false,publication_drops:0,coverage:{omitted:0,retention_omitted:0,complete:true}};
  assert.equal(familyWarnings(healthy),'');
  assert.equal(familyWarnings({...healthy,stale:true,incomplete:true,publication_drops:2,coverage:{omitted:3,retention_omitted:4,complete:false},error:'connection lost'}),
    'Stale · Incomplete snapshot · 3 omitted · 4 retention omissions · Partial coverage · 2 drops · connection lost');
  assert.equal(familyWarnings({...healthy,available:false}),'Unavailable');
});
test('RTT history preserves unavailable gaps instead of drawing invented measurements', () => {
  assert.equal(trendPath([null,undefined,NaN]),'');
  assert.equal(trendPath([0,10,null,20]),'M0,38 L100,21  M300,4');
  assert.equal(trendPath([0,0]),'M0,38 L300,38');
});
test('member I/O totals and rates sum only its retained operator sessions, not other targets or lifetime traffic', () => {
  const session=(id,target,input,output,error)=>({
    id:String(id),stale:false,
    observation:{id,target,perspective:'operator',mode:'exec',state:'running',stdin_bytes:input*10,stdout_bytes:output*10,stderr_bytes:error*10},
    rates:{stdin_bytes:input,stdout_bytes:output,stderr_bytes:error},
  });
  const one=session(1,'member',2,7,1),two=session(2,'member',3,11,0),other=session(3,'other',100,200,300);
  const operator=source('operator',true,[],[one,two,other,one]);
  operator.sessions.available=true;
  operator.traffic={rows:[{observation:{stdin_bytes:99999,stdout_bytes:88888,stderr_bytes:77777}}]};
  const member=source('member',false,[],[{...one,observation:{...one.observation,perspective:'target'}}]);
  member.traffic={rows:[{observation:{stdin_bytes:0,stdout_bytes:0,stderr_bytes:0}}]};
  const rows=sessionRows([member,operator],member);
  assert.equal(rows.length,2);
  assert.deepEqual(sessionSummary(rows),{
    totals:{stdin_bytes:50,stdout_bytes:180,stderr_bytes:10},
    rates:{stdin_bytes:5,stdout_bytes:18,stderr_bytes:1},
  });
  two.rates.stdout_bytes=null;
  assert.equal(sessionSummary(rows).rates.stdout_bytes,null);
  assert.equal(sessionSummary(rows).rates.stdin_bytes,5);
  two.stale=true;
  assert.deepEqual(sessionSummary(rows).rates,{stdin_bytes:null,stdout_bytes:null,stderr_bytes:null});
  two.stale=false;operator.sessions.stale=true;
  assert.equal(sessionSummary(rows).rates.stdin_bytes,null);
  operator.sessions.stale=false;operator.sessions.available=false;
  assert.equal(sessionSummary(rows).rates.stdin_bytes,null);
  assert.deepEqual(sessionSummary([]),{
    totals:{stdin_bytes:null,stdout_bytes:null,stderr_bytes:null},
    rates:{stdin_bytes:null,stdout_bytes:null,stderr_bytes:null},
  });
});
