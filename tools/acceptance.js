import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync,readFileSync,rmSync,writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const root=mkdtempSync(join(tmpdir(),'market-uplink-'));
function cli(action,args,exit=0) {
  const formatted=Object.entries(args).flatMap(([name,value])=>['--'+name,String(value)]);
  const p=spawnSync(process.execPath,['cli.js',action,...formatted],{encoding:'utf8'});
  if(p.error) throw p.error;
  assert.equal(p.status,exit,action+' '+p.stderr);
  return JSON.parse(exit===0?p.stdout:p.stderr.split('\n').find(line=>line.startsWith('{')));
}
function json(name,value) {
  const path=join(root,name+'.json');
  writeFileSync(path,JSON.stringify(value));
  return path;
}
function main() {
  const people={};
  for(const name of ['relay','sink','duty','stall-a','stall-b']) {
    const pair=cli('keygen',{path:join(root,name)});
    people[name]={key:pair.privatePath,publicKey:JSON.parse(readFileSync(pair.publicPath)).publicKey};
  }
  const config=json('config',{
    market:'sample-market',relayKey:people.relay.publicKey,sinkKey:people.sink.publicKey,
    capacity:1400,dutyReserve:400,queueBytes:3500,bufferBytes:8192,
    peers:['duty','stall-a','stall-b'].map(id=>({id,key:people[id].publicKey,
      lane:id==='duty'?'duty':'trader',areas:['north'],weight:1})),
    shifts:[{id:'morning',opens:1,closes:90},{id:'midday',opens:100,closes:200}]
  });
  const {trust}=cli('trust',{config});
  const db=join(root,'gate.sqlite'),sink=join(root,'sink.sqlite');
  cli('gateway-bind',{db,config,trust});
  cli('sink-bind',{db:sink,config,trust});
  function sign(peer,request,lane,issued,expires,shift='morning') {
    return cli('sign',{config,key:people[peer].key,input:json(request,{
      peer,request,lane,area:'north',action:lane==='duty'?'aisle-check':'stall-ready',
      issued,expires,shift,note:'sample'
    })});
  }
  const first=sign('stall-a','first','trader',2,80);
  const second=sign('stall-b','second','trader',2,80);
  const duty=sign('duty','inspection','duty',2,80);
  const data=join(root,'sample.bin');
  cli('encode',{input:json('first-wire',first),output:data});
  const bytes=readFileSync(data);
  const a=join(root,'a.bin'),b=join(root,'b.bin');
  writeFileSync(a,bytes.subarray(0,11));
  writeFileSync(b,bytes.subarray(11));
  const partial=cli('feed',{db,file:a,stream:'a',peer:'stall-a',now:2});
  assert.equal(partial.buffered,11);
  const parsed=cli('feed',{db,file:b,stream:'a',peer:'stall-a',now:3,final:'true'});
  assert.equal(parsed.outcomes[0].state,'queued');
  cli('submit',{db,input:json('second-wire',second),peer:'stall-b',now:3});
  cli('submit',{db,input:json('duty-wire',duty),peer:'duty',now:3});
  assert.equal(cli('submit',{db,input:json('replay',first),peer:'stall-a',now:3}).replayed,true);
  const round=cli('step',{db,now:4,duration:10,key:people.relay.key});
  assert.ok(round.duty>0&&round.trader>0&&round.duty+round.trader<=round.capacity);
  const sent=round.bundles.find(item=>item.message.body.peer==='duty');
  const recorded=cli('deliver',{db:sink,input:json('outbound',sent),now:5,key:people.sink.key});
  assert.equal(recorded.replayed,false);
  const next=cli('step',{db,now:15,duration:10,key:people.relay.key});
  const retry=next.bundles.find(item=>item.message.body.peer==='duty');
  assert.ok(retry);
  const recovered=cli('deliver',{db:sink,input:json('retry',retry),now:16,key:people.sink.key});
  assert.equal(recovered.replayed,true);
  assert.deepEqual(recovered.receipt,recorded.receipt);
  const settled=cli('settle',{db,input:json('receipt',recovered.receipt),now:16});
  const proof=cli('evidence',{db,digest:settled.digest});
  assert.equal(cli('verify',{config,trust,input:json('proof',proof)}).attempts,2);
  const close=cli('step',{db,now:100,duration:10,key:people.relay.key});
  assert.equal(close.bundles.length,0);
  assert.equal(cli('gateway-audit',{db}).ok,true);
  assert.equal(cli('sink-audit',{db:sink}).ok,true);
  console.log(JSON.stringify({rounds:3,splitFrame:parsed.outcomes[0].state,
    receipts:cli('sink-history',{db:sink}).entries.length,originalReceiptRecovered:recovered.replayed,
    expiry:close.bundles.length===0,audit:'ok'}));
}
try { main(); } finally { rmSync(root,{recursive:true,force:true}); }
