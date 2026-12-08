import test from 'node:test';
import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { spawn } from 'node:child_process';
import { hash } from '../wire/values.js';
import { frame } from '../wire/frames.js';
import { seal } from '../wire/auth.js';
import { bind,connect } from '../market/store.js';
import { status,jobs,history } from '../ops/status.js';
import { accounting } from '../ops/billing.js';
import { estimateAdmission,routeInventory } from '../ops/preflight.js';
import { auditGateway } from '../ops/audit.js';
import { scenario } from './scenario.js';

test('binding is repeatable and cannot be silently changed or reused as a different store role',t=>{
  const s=scenario(t);
  assert.equal(bind(s.gateway,s.config,s.trust).replayed,true);
  assert.throws(()=>bind(s.gateway,{...s.config,market:'new-market'},s.trust),{code:'trust'});
  assert.throws(()=>connect(s.files.gateway,'sink'),{code:'storage'});
  assert.equal(status(s.gateway).market,'demo-market');
});
test('signed input cannot transfer its permission to a different lane or area',t=>{
  const s=scenario(t);
  const source=s.instruction();
  const body={...source.body,lane:'duty',action:'aisle-check'};
  const signed=seal('instruction',body,s.keys['vendor-a'].privateKey,s.keys['vendor-a'].publicKey);
  assert.throws(()=>s.submit(signed,2),{code:'permission'});
  assert.throws(()=>s.instruction('vendor-c','bad',{area:'north'}),{code:'permission'});
  assert.equal(status(s.gateway).occupancy.bytes,0);
  assert.equal(s.submit(source,3).state,'queued');
});
test('different request contents are a conflict, while exact replay preserves original ordinal',t=>{
  const s=scenario(t);
  const a=s.instruction();
  const b=s.instruction('vendor-a','request-a',{note:'other'});
  const first=s.submit(a,2);
  const retry=s.submit(a,5);
  assert.equal(retry.ordinal,first.ordinal);
  assert.equal(retry.replayed,true);
  assert.throws(()=>s.submit(b,6),{code:'request_conflict'});
  assert.equal(jobs(s.gateway).entries.length,1);
  const stat=accounting(s.gateway,{peer:'vendor-a'}).entries[0];
  assert.equal(stat.accepted,1);
  assert.equal(stat.acceptedBytes,frame(a).length);
});
test('time windows use signed expiration and never admit new morning work after closure',t=>{
  const s=scenario(t);
  const one=s.instruction('vendor-a','morning');
  const future=s.instruction('vendor-a','midday',{shift:'midday',issued:100,expires:150});
  assert.throws(()=>s.submit(future,5),{code:'window'});
  s.submit(one,6);
  assert.equal(s.step(101).bundles.length,0);
  assert.equal(s.submit(one,102).state,'expired');
  assert.throws(()=>s.submit(s.instruction('vendor-a','new-morning'),103),{code:'window'});
  assert.equal(s.submit(future,103).state,'queued');
  assert.equal(routeInventory(s.gateway,95).shift,null);
  assert.equal(routeInventory(s.gateway,95).nextShift,'midday');
  assert.equal(auditGateway(s.gateway).ok,true);
});
test('bounded trader occupancy leaves reserved queue space for duty and admission is consistent with measured bytes',t=>{
  const s=scenario(t,{queueBytes:2200,capacity:1600,dutyReserve:500});
  let accepted=0;
  for(let n=0;n<12;n++) {
    const value=s.instruction('vendor-a','r-'+n,{note:'b'.repeat(100)});
    const preview=estimateAdmission(s.gateway,value,'vendor-a',2);
    if(preview.result==='eligible') {
      s.submit(value,2);
      accepted++;
    } else {
      assert.equal(preview.result,'queue_limit');
      assert.throws(()=>s.submit(value,2),{code:'queue_limit'});
    }
  }
  assert.ok(accepted>0&&accepted<12);
  const before=status(s.gateway).occupancy;
  const duty=s.instruction('duty','inspect');
  assert.ok(before.trader.bytes<=1700);
  assert.equal(s.submit(duty,2).state,'queued');
  assert.equal(status(s.gateway).occupancy.duty.bytes,frame(duty).length);
  assert.equal(auditGateway(s.gateway).ok,true);
});
test('a single frame too large for its lane cannot monopolize every round',t=>{
  const s=scenario(t,{capacity:1500,dutyReserve:500,queueBytes:4000});
  const oversized=s.instruction('vendor-a','large',{note:'a'.repeat(1100)});
  assert.ok(frame(oversized).length>1000);
  assert.throws(()=>s.submit(oversized),{code:'too_large'});
  const duty=s.instruction('duty','checked',{note:'a'.repeat(500)});
  assert.ok(frame(duty).length<=1500);
  s.submit(duty);
  const output=s.step(3);
  assert.equal(output.duty,frame(duty).length);
  assert.equal(output.trader,0);
});
test('separate peer pagination and history preserve originals without increasing accepted count',t=>{
  const s=scenario(t);
  const values=[s.instruction('vendor-a','one'),s.instruction('vendor-b','two'),s.instruction('vendor-a','three')];
  for(const value of values) s.submit(value,2);
  const one=jobs(s.gateway,{peer:'vendor-a',limit:1});
  assert.equal(one.entries[0].request,'one');
  const two=jobs(s.gateway,{peer:'vendor-a',after:one.next,limit:1});
  assert.equal(two.entries[0].request,'three');
  assert.equal(two.next,null);
  const first=history(s.gateway,{limit:2});
  assert.equal(first.entries.length,2);
  assert.equal(history(s.gateway,{after:first.next}).entries.length,1);
});
function cli(path,params) {
  return new Promise((resolve,reject)=>{
    const p=spawn(process.execPath,['cli.js','submit','--db',path,...params],{stdio:['ignore','pipe','pipe']});
    let out='',err='';
    p.stdout.on('data',chunk=>out+=chunk);
    p.stderr.on('data',chunk=>err+=chunk);
    p.on('error',reject);
    p.on('close',code=>{
      try {resolve({code,result:JSON.parse((code?err:out).split('\n').find(x=>x.startsWith('{')))});}
      catch(error){reject(error);}
    });
  });
}
test('concurrent same requests reserve one durable queue entry with exact original response',async t=>{
  const s=scenario(t);
  const input=join(s.root,'signed.json');
  writeFileSync(input,JSON.stringify(s.instruction()));
  const calls=await Promise.all(Array.from({length:4},()=>cli(s.files.gateway,[
    '--input',input,'--peer','vendor-a','--now','2'
  ])));
  assert.ok(calls.every(call=>call.code===0));
  assert.equal(calls.filter(call=>!call.result.replayed).length,1);
  assert.equal(new Set(calls.map(call=>call.result.ordinal)).size,1);
  assert.equal(status(s.gateway).occupancy.trader.items,1);
  assert.equal(auditGateway(s.gateway).ok,true);
});
